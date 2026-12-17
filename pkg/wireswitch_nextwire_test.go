// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build quicraft_nextwire

package quicraft

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// ---------------------------------------------------------------------------
// Two builds on one wire: a rolling upgrade to the next wire version.
//
// The next build is this build with its window moved one version ahead
// (current = WireVersion+1, previous = WireVersion), which is exactly the
// window the release that bumps the wire version will ship. Three real hosts
// on QUIC start on this build's window and are restarted one at a time onto
// the next build's, on their own directories, address and leaf. While any
// replica runs the old build the shard must stay on the previous version;
// once all three run the new build the leader must commit the switch, and
// the shard must keep committing afterwards.
// ---------------------------------------------------------------------------

const nextWireShard uint64 = 1

func nextBuildWire() transport.WireWindow {
	return transport.WireWindow{
		Proto:         proto.WireWindow{Current: proto.WireVersion + 1, Previous: proto.WireVersion},
		FrameCurrent:  transport.WireVersion + 1,
		FramePrevious: transport.WireVersion,
	}
}

type nextWireNode struct {
	walDir, nodeHostDir, addr string
	leaf                      *config.MTLSConfig
	syncWAL                   bool
	host                      *Host
}

type nextWireCluster struct {
	t      *testing.T
	nodes  []*nextWireNode
	ids    map[uint64]string
	create func(shardID, replicaID uint64) interface{}

	// checkpoints are the keys rollingUpgrade proposed and saw acknowledged.
	checkpoints []string
	// afterUpgrade, when set, runs after replica i restarts on the next build.
	afterUpgrade func(i int)

	// mu guards every node's host field and phase against the background
	// writer; only the test goroutine writes them.
	mu sync.RWMutex
	// phase counts the replicas restarted on the next build so far.
	phase int
}

func nextWireHostConfig(n *nextWireNode) config.HostConfig {
	return config.HostConfig{
		WALDir:         n.walDir,
		NodeHostDir:    n.nodeHostDir,
		RaftAddress:    n.addr,
		ListenAddress:  n.addr,
		RTTMillisecond: 5,
		DeploymentID:   1,
		NoSyncWAL:      !n.syncWAL,
		TransportConfig: config.TransportConfig{
			MTLSConfig: n.leaf,
		},
	}
}

func newNextWireCluster(t *testing.T) *nextWireCluster {
	t.Helper()
	return newNextWireClusterWith(t, false, testCreateFunc)
}

// newNextWireClusterWith builds the three hosts with the WAL fsync setting
// and state machine factory the scenario needs.
func newNextWireClusterWith(t *testing.T, syncWAL bool, create func(shardID, replicaID uint64) interface{}) *nextWireCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &nextWireCluster{t: t, ids: make(map[uint64]string, 3), create: create}
	for i := range 3 {
		n := &nextWireNode{walDir: t.TempDir(), nodeHostDir: t.TempDir(), addr: "127.0.0.1:0", leaf: leaves[i], syncWAL: syncWAL}
		h, err := NewHost(nextWireHostConfig(n), WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		n.addr, n.host = h.RaftAddress(), h
		c.ids[uint64(i+1)] = h.NodeIdentity()
		c.nodes = append(c.nodes, n)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n.host != nil {
				n.host.Close()
			}
		}
	})
	return c
}

func (c *nextWireCluster) members() map[uint64]string {
	m := make(map[uint64]string, len(c.nodes))
	for i, n := range c.nodes {
		m[uint64(i+1)] = n.addr
	}
	return m
}

func (c *nextWireCluster) startShard(i int) {
	c.t.Helper()
	scfg := testShardConfig(nextWireShard, uint64(i+1))
	scfg.MemberIdentities = c.ids
	if err := c.nodes[i].host.StartShard(c.members(), false, c.create, scfg); err != nil {
		c.t.Fatalf("StartShard[%d]: %v", i, err)
	}
}

// upgrade restarts node i on the next build's window.
func (c *nextWireCluster) upgrade(i int) {
	c.t.Helper()
	n := c.nodes[i]
	c.mu.Lock()
	old := n.host
	n.host = nil
	c.mu.Unlock()
	old.Close()
	h, err := NewHost(nextWireHostConfig(n), WithoutEncryption(), withWireWindow(nextBuildWire()))
	if err != nil {
		c.t.Fatalf("upgrade NewHost[%d]: %v", i, err)
	}
	c.mu.Lock()
	n.host = h
	c.phase++
	c.mu.Unlock()
	c.startShard(i)
}

// committed is the WireVersion every replica has applied, or false while the
// replicas disagree.
func (c *nextWireCluster) committed() (uint64, bool) {
	var v uint64
	for i, n := range c.nodes {
		eng := n.host.engine.GetNode(nextWireShard)
		if eng == nil || eng.Peer() == nil {
			return 0, false
		}
		got := eng.Peer().WireVersion()
		if i > 0 && got != v {
			return 0, false
		}
		v = got
	}
	return v, true
}

// propose commits one entry through whichever replica leads, retrying across
// an election.
func (c *nextWireCluster) propose(tag string) {
	c.t.Helper()
	var lastErr error
	if waitUntil(20*time.Second, func() bool {
		for _, n := range c.nodes {
			info, err := n.host.ShardInfo(nextWireShard)
			if err != nil || !info.IsLeader {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, lastErr = n.host.SyncPropose(ctx, nextWireShard, []byte(tag))
			cancel()
			if lastErr == nil {
				c.checkpoints = append(c.checkpoints, tag)
				return true
			}
		}
		return false
	}) {
		return
	}
	c.t.Fatalf("proposal %q never committed: %v", tag, lastErr)
}

func TestNextWire_RollingUpgradeSwitchesOnlyOnceEveryReplicaRunsIt(t *testing.T) {
	c := newNextWireCluster(t)
	for i := range c.nodes {
		c.startShard(i)
	}
	c.rollingUpgrade()
}

// TestNextWire_RollingUpgradeWithFsyncAndWritesDuringRestarts is the same
// rolling upgrade with the WAL fsynced and a writer proposing through every
// restart: each write the cluster acknowledged must be applied on all three
// replicas once the upgrade is done.
func TestNextWire_RollingUpgradeWithFsyncAndWritesDuringRestarts(t *testing.T) {
	c := newNextWireClusterWith(t, true, func(uint64, uint64) interface{} { return newNextWireKeySM() })
	for i := range c.nodes {
		c.startShard(i)
	}
	w := c.startWriter()
	w.awaitProgress(t, 0)
	c.afterUpgrade = func(i int) { w.awaitProgress(t, i+1) }
	c.rollingUpgrade()
	acked := w.stop()
	// Every acknowledged write: the checkpoints proposed before, between and
	// after the restarts, and every background write.
	keys := append(append([]string(nil), c.checkpoints...), acked...)
	for i, n := range c.nodes {
		var missing []string
		if !waitUntil(30*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			got, err := n.host.StaleRead(ctx, nextWireShard, keys)
			if err != nil {
				return false
			}
			missing = got.([]string)
			return len(missing) == 0
		}) {
			t.Fatalf("replica %d lacks %d of %d acknowledged writes (first %v)",
				i+1, len(missing), len(keys), missing[:min(len(missing), 5)])
		}
	}
}

// rollingUpgrade upgrades the replicas one at a time, checks the shard stays
// on the previous WireVersion until the last one runs the next build, then
// waits for the switch and commits through it.
func (c *nextWireCluster) rollingUpgrade() {
	t := c.t
	t.Helper()
	c.propose("before")

	previous := proto.WireVersion
	for i := range 2 {
		c.upgrade(i)
		if c.afterUpgrade != nil {
			c.afterUpgrade(i)
		}
		c.propose(fmt.Sprintf("mixed-%d", i))
		// Kept: the absence of a switch in this window is the behaviour under test.
		// Give an upgraded leader time to see every advertisement and, if it
		// wrongly would, propose: a switch while a replica runs the old build
		// would cut it off.
		time.Sleep(3 * wireSwitchRetryInterval)
		for j, n := range c.nodes {
			if v := n.host.engine.GetNode(nextWireShard).Peer().WireVersion(); v != previous {
				t.Fatalf("after upgrading %d of 3, replica %d committed WireVersion %d, want %d",
					i+1, j+1, v, previous)
			}
		}
	}

	c.upgrade(2)
	if c.afterUpgrade != nil {
		c.afterUpgrade(2)
	}
	target := proto.WireVersion + 1
	if !waitUntil(30*time.Second, func() bool {
		v, ok := c.committed()
		return ok && v == target
	}) {
		v, _ := c.committed()
		t.Fatalf("every replica runs the next build, yet the shard never switched to %d (at %d)", target, v)
	}
	for i := range 3 {
		c.propose(fmt.Sprintf("after-%d", i))
	}
}

// nextWireKeySM records every applied command as a key. Lookup takes the
// keys a caller expects and returns the ones not applied.
type nextWireKeySM struct {
	mu   sync.Mutex
	keys map[string]struct{}
}

func newNextWireKeySM() *nextWireKeySM {
	return &nextWireKeySM{keys: make(map[string]struct{})}
}

func (m *nextWireKeySM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range entries {
		m.keys[string(entries[i].Cmd)] = struct{}{}
		results[i] = sm.Result{Value: entries[i].Index}
	}
	return nil
}

func (m *nextWireKeySM) Lookup(_ context.Context, query interface{}) (interface{}, error) {
	want, ok := query.([]string)
	if !ok {
		return nil, fmt.Errorf("nextWireKeySM: query %T, want []string", query)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var missing []string
	for _, k := range want {
		if _, ok := m.keys[k]; !ok {
			missing = append(missing, k)
		}
	}
	return missing, nil
}

func (m *nextWireKeySM) SaveSnapshot(_ context.Context, w io.Writer, _ <-chan struct{}) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.keys {
		if _, err := fmt.Fprintln(w, k); err != nil {
			return err
		}
	}
	return nil
}

func (m *nextWireKeySM) RecoverFromSnapshot(_ context.Context, r io.Reader, _ <-chan struct{}) error {
	keys := make(map[string]struct{})
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		keys[sc.Text()] = struct{}{}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	m.keys = keys
	m.mu.Unlock()
	return nil
}

func (m *nextWireKeySM) Close(_ context.Context) error { return nil }

var _ sm.StateMachine = (*nextWireKeySM)(nil)

// nextWireWriter proposes unique keys through whichever replica leads until
// stopped, and keeps the ones the cluster acknowledged.
type nextWireWriter struct {
	done  chan struct{}
	ended chan struct{}

	mu      sync.Mutex
	acked   []string
	byPhase map[int]int // acknowledged writes per cluster phase
}

func (c *nextWireCluster) startWriter() *nextWireWriter {
	w := &nextWireWriter{done: make(chan struct{}), ended: make(chan struct{}), byPhase: make(map[int]int)}
	go func() {
		defer close(w.ended)
		for seq := 0; ; seq++ {
			select {
			case <-w.done:
				return
			default:
			}
			c.mu.RLock()
			hosts := make([]*Host, 0, len(c.nodes))
			for _, n := range c.nodes {
				if n.host != nil {
					hosts = append(hosts, n.host)
				}
			}
			c.mu.RUnlock()
			key := fmt.Sprintf("w-%d", seq)
			for _, h := range hosts {
				info, err := h.ShardInfo(nextWireShard)
				if err != nil || !info.IsLeader {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				_, err = h.SyncPropose(ctx, nextWireShard, []byte(key))
				cancel()
				if err == nil {
					c.mu.RLock()
					phase := c.phase
					c.mu.RUnlock()
					w.mu.Lock()
					w.acked = append(w.acked, key)
					w.byPhase[phase]++
					w.mu.Unlock()
				}
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	return w
}

// stop ends the writer and returns the acknowledged keys.
func (w *nextWireWriter) stop() []string {
	close(w.done)
	<-w.ended
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.acked
}

// ackedIn reports how many writes were acknowledged while phase replicas ran
// the next build.
func (w *nextWireWriter) ackedIn(phase int) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.byPhase[phase]
}

// awaitProgress fails the test unless the writer gets a write acknowledged in
// phase: a restart that stalls the shard for good must not pass.
func (w *nextWireWriter) awaitProgress(t *testing.T, phase int) {
	t.Helper()
	if !waitUntil(20*time.Second, func() bool { return w.ackedIn(phase) > 0 }) {
		t.Fatalf("the writer had no write acknowledged with %d of 3 replicas on the next build", phase)
	}
}
