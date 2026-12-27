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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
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
	// barrier, when set, encrypts the host; a restart reuses it.
	barrier *nextWireBarrier
	host    *Host
}

// nextWireBarrier is one host's barrier and the strategy that unseals it
// again after the host's Close sealed it, as a restarted process unseals its
// persisted barrier.
type nextWireBarrier struct {
	barrier  *seal.Barrier
	strategy seal.SealingStrategy
}

// newNextWireBarriers returns three initialised, unsealed barriers, one per
// host.
func newNextWireBarriers(t *testing.T) []*nextWireBarrier {
	t.Helper()
	t.Cleanup(seal.AllowWeakKDFParams())
	out := make([]*nextWireBarrier, 3)
	for i := range out {
		cfg := seal.DefaultBarrierConfig(1)
		cfg.StatePersister = func(*seal.SealedRootKey) error { return nil }
		b := seal.MustNewBarrier(cfg)
		strategy, err := newTestSealStrategy([]byte(fmt.Sprintf("next-wire-host-%d", i)))
		if err != nil {
			t.Fatalf("newTestSealStrategy[%d]: %v", i, err)
		}
		if err := b.Initialize(context.Background(), strategy, seal.Credentials{}); err != nil {
			t.Fatalf("barrier[%d].Initialize: %v", i, err)
		}
		out[i] = &nextWireBarrier{barrier: b, strategy: strategy}
	}
	return out
}

// nextWireHostOptions returns the options that open n's host: its barrier,
// unsealed again if a Close sealed it, or no encryption; with next, the next
// build's wire window.
func nextWireHostOptions(t *testing.T, n *nextWireNode, next bool) []HostOption {
	t.Helper()
	var opts []HostOption
	if n.barrier != nil {
		if n.barrier.barrier.IsSealed() {
			if err := n.barrier.barrier.Unseal(context.Background(), n.barrier.strategy, seal.Credentials{}); err != nil {
				t.Fatalf("unseal the barrier of %s: %v", n.addr, err)
			}
		}
		opts = append(opts, WithBarrier(n.barrier.barrier))
	} else {
		opts = append(opts, WithoutEncryption())
	}
	if next {
		opts = append(opts, withWireWindow(nextBuildWire()))
	}
	return opts
}

type nextWireCluster struct {
	t      *testing.T
	nodes  []*nextWireNode
	ids    map[uint64]string
	create func(shardID, replicaID uint64) interface{}

	// whileDown, when set, runs in upgrade after replica i's old host is
	// closed and before its replacement opens: the surviving quorum serves
	// alone.
	whileDown func(i int)

	// afterRestart, when set, runs in rollingUpgrade once replica i is back
	// on the next build, before the phase's checkpoint proposal.
	afterRestart func(i int)

	// mu guards every node's host field against the background writer; only
	// the test goroutine writes it.
	mu sync.RWMutex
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
	return newNextWireClusterWith(t, false, testCreateFunc, nil)
}

// newNextWireClusterWith builds three hosts on this build with the WAL fsync
// setting and state machine factory the scenario needs. barriers, when not
// nil, holds one barrier per host, reused when the host restarts; nil runs
// without encryption.
func newNextWireClusterWith(t *testing.T, syncWAL bool, create func(shardID, replicaID uint64) interface{},
	barriers []*nextWireBarrier,
) *nextWireCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &nextWireCluster{t: t, ids: make(map[uint64]string, 3), create: create}
	for i := range 3 {
		n := &nextWireNode{walDir: t.TempDir(), nodeHostDir: t.TempDir(), addr: "127.0.0.1:0", leaf: leaves[i], syncWAL: syncWAL}
		if barriers != nil {
			n.barrier = barriers[i]
		}
		h, err := NewHost(nextWireHostConfig(n), nextWireHostOptions(t, n, false)...)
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
	c.restart(i, true)
}

// downgrade takes replica i back to this build, on the same directories.
func (c *nextWireCluster) downgrade(i int) {
	c.t.Helper()
	c.restart(i, false)
}

// restart closes replica i's host and opens it again on the same directories
// and barrier, with the next build's wire window when next is set and this
// build's otherwise.
func (c *nextWireCluster) restart(i int, next bool) {
	c.t.Helper()
	n := c.nodes[i]
	c.mu.Lock()
	old := n.host
	n.host = nil
	c.mu.Unlock()
	old.Close()
	if c.whileDown != nil {
		c.whileDown(i)
	}
	h, err := NewHost(nextWireHostConfig(n), nextWireHostOptions(c.t, n, next)...)
	if err != nil {
		c.t.Fatalf("restart NewHost[%d] (next %v): %v", i, next, err)
	}
	c.mu.Lock()
	n.host = h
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

// leader is the index of the replica that reports itself leader, or -1.
func (c *nextWireCluster) leader() int {
	for i, n := range c.nodes {
		if info, err := n.host.ShardInfo(nextWireShard); err == nil && info.IsLeader {
			return i
		}
	}
	return -1
}

// leadOn moves leadership to replica i, asking whichever replica leads to
// transfer it, until replica i reports itself leader.
func (c *nextWireCluster) leadOn(i int) {
	c.t.Helper()
	var lastErr error
	if waitUntil(20*time.Second, func() bool {
		l := c.leader()
		if l == i {
			return true
		}
		if l >= 0 {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			lastErr = c.nodes[l].host.RequestLeaderTransfer(ctx, nextWireShard, uint64(i+1))
			cancel()
			time.Sleep(50 * time.Millisecond)
		}
		return c.leader() == i
	}) {
		return
	}
	c.t.Fatalf("replica %d never took leadership (leader %d): %v", i+1, c.leader()+1, lastErr)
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
	c := newNextWireClusterWith(t, true, func(uint64, uint64) interface{} { return newNextWireKeySM() }, nil)
	for i := range c.nodes {
		c.startShard(i)
	}
	w := c.startWriter()
	// The surviving quorum must acknowledge writes while each replica is
	// down, not only once it is back: an upgrade that stalls writes for the
	// whole restart would pass otherwise.
	c.whileDown = func(i int) {
		base := w.count()
		if !waitUntil(20*time.Second, func() bool { return w.count() > base }) {
			t.Fatalf("the writer had no write acknowledged while replica %d was down (%d before)", i+1, base)
		}
	}
	// The writer must make progress after every restart, not only before the
	// first: an upgrade that stalls writes until the end would pass otherwise.
	c.afterRestart = func(i int) {
		base := w.count()
		if !waitUntil(20*time.Second, func() bool { return w.count() > base }) {
			t.Fatalf("the writer had no write acknowledged after replica %d restarted on the next build (%d before)", i+1, base)
		}
	}
	c.rollingUpgrade()
	acked := w.stop()
	if len(acked) == 0 {
		t.Fatal("the writer had no write acknowledged during the upgrade")
	}
	// rollingUpgrade's checkpoint proposals were acknowledged too: every
	// replica must hold them as well as the writer's keys.
	c.requireAcked(append(acked, rollingUpgradeCheckpoints...))
}

// rollingUpgradeCheckpoints are the proposals rollingUpgrade has
// acknowledged when it returns.
var rollingUpgradeCheckpoints = []string{"before", "mixed-0", "mixed-1", "after-0", "after-1", "after-2"}

// requireAcked requires every key in acked on every replica, read through
// each replica's own state machine (nextWireKeySM).
func (c *nextWireCluster) requireAcked(acked []string) {
	c.t.Helper()
	for i, n := range c.nodes {
		var missing []string
		if !waitUntil(30*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			got, err := n.host.StaleRead(ctx, nextWireShard, acked)
			if err != nil {
				return false
			}
			missing = got.([]string)
			return len(missing) == 0
		}) {
			c.t.Fatalf("replica %d lacks %d of %d acknowledged writes (first %v)",
				i+1, len(missing), len(acked), missing[:min(len(missing), 5)])
		}
	}
}

// peerWire returns the wire version replica i's host has recorded for
// replica, the latest the peer advertised, read under the node's mutex.
func (c *nextWireCluster) peerWire(i int, replica uint64) (uint64, bool) {
	ns, err := c.nodes[i].host.getNode(nextWireShard)
	if err != nil {
		return 0, false
	}
	ns.peerWireMu.Lock()
	defer ns.peerWireMu.Unlock()
	v, ok := ns.peerWire[replica]
	return v, ok
}

// waitPeerWire waits until replica i's host has recorded replica at want.
func (c *nextWireCluster) waitPeerWire(i int, replica, want uint64) {
	c.t.Helper()
	if !waitUntil(20*time.Second, func() bool {
		v, ok := c.peerWire(i, replica)
		return ok && v == want
	}) {
		v, ok := c.peerWire(i, replica)
		c.t.Fatalf("replica %d never recorded replica %d at wire version %d (recorded %d, %v)",
			i+1, replica, want, v, ok)
	}
}

// requirePrevious requires every replica on this build's wire version.
func (c *nextWireCluster) requirePrevious(step string) {
	c.t.Helper()
	for j, n := range c.nodes {
		if v := n.host.engine.GetNode(nextWireShard).Peer().WireVersion(); v != proto.WireVersion {
			c.t.Fatalf("%s: replica %d committed WireVersion %d, want %d", step, j+1, v, proto.WireVersion)
		}
	}
}

// TestNextWire_DowngradeBeforeTheSwitch takes replicas back to the previous
// build while the shard has not switched: each restart on the old window must
// undo what the leader recorded for that replica, so the switch waits for it,
// and a shard whose replicas all went back keeps serving on the previous
// version and still switches after a full rolling upgrade.
//
// Both "builds" are this one with two wire windows, in one process. The test
// proves the switch logic; it does not prove that a real older binary opens
// the directories this tree wrote.
func TestNextWire_DowngradeBeforeTheSwitch(t *testing.T) {
	c := newNextWireClusterWith(t, true, func(uint64, uint64) interface{} { return newNextWireKeySM() }, nil)
	for i := range c.nodes {
		c.startShard(i)
	}
	var acked []string
	write := func(tag string) {
		t.Helper()
		c.propose(tag)
		acked = append(acked, tag)
	}
	next := proto.WireVersion + 1

	write("start")

	c.upgrade(0)
	c.upgrade(1)
	c.leadOn(0)
	write("upgraded-1-2")
	// Something to undo: the leader has seen replica 2 run the next build.
	c.leadOn(0)
	c.waitPeerWire(0, 2, next)

	c.downgrade(1)
	c.leadOn(0)
	c.waitPeerWire(0, 2, proto.WireVersion)
	write("downgraded-2")
	c.requirePrevious("after replica 2 went back")

	c.upgrade(2)
	c.leadOn(0)
	c.waitPeerWire(0, 3, next)
	c.leadOn(0)
	write("upgraded-3")
	// Replica 2 advertises the previous version, so an upgraded leader that
	// saw every other advertisement must not propose the switch. Only replica
	// 1's records of the others are checked, so a window counts only when
	// replica 1 led for all of it; any other window is repeated.
	step := "replica 2 went back and replicas 1 and 3 run the next build"
	running := []uint64{next, proto.WireVersion, next}
	c.upgradedWindows(step, 0, running, func(l int) bool { return l == 0 }, func(w int) {
		for replica, want := range map[uint64]uint64{2: proto.WireVersion, 3: next} {
			if v, ok := c.peerWire(0, replica); !ok || v != want {
				t.Fatalf("%s, window %d: replica 1 records replica %d at %d (recorded %v), want %d",
					step, w+1, replica, v, ok, want)
			}
		}
		c.requirePrevious(step)
	})

	c.downgrade(2)
	c.leadOn(0)
	c.waitPeerWire(0, 3, proto.WireVersion)
	write("downgraded-3")
	c.downgrade(0)
	c.leadOn(0)
	write("downgraded-1")
	c.requirePrevious("every replica went back")
	c.requireAcked(acked)

	c.rollingUpgrade()
	c.requireAcked(append(acked, rollingUpgradeCheckpoints...))
}

// TestNextWire_LeaderNeedsAgreement checks the rule by which the mixed-version
// windows decide that one replica leads, from one Raft peer report per
// replica.
func TestNextWire_LeaderNeedsAgreement(t *testing.T) {
	tests := []struct {
		name    string
		reports []leaderReport
		leader  uint64
		term    uint64
	}{
		{"every replica names the leader", []leaderReport{{2, 5}, {2, 5}, {2, 5}}, 2, 5},
		{"a follower in the term knows no leader yet", []leaderReport{{1, 5}, {1, 5}, {0, 5}}, 1, 5},
		{"two leaders in one term", []leaderReport{{1, 5}, {2, 5}, {2, 5}}, 0, 0},
		{"one replica in a higher term", []leaderReport{{1, 5}, {1, 5}, {0, 6}}, 0, 0},
		{"a replica names the leader of an earlier term", []leaderReport{{1, 4}, {2, 5}, {2, 5}}, 2, 5},
		{"the named leader knows no leader", []leaderReport{{2, 5}, {0, 5}, {2, 5}}, 0, 0},
		{"the named leader is in an earlier term", []leaderReport{{2, 5}, {1, 4}, {2, 5}}, 0, 0},
		{"no leader", []leaderReport{{0, 5}, {0, 5}, {0, 4}}, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leader, term := agreedLeader(tt.reports)
			if leader != tt.leader || term != tt.term {
				t.Fatalf("agreedLeader(%v) = leader %d term %d, want leader %d term %d",
					tt.reports, leader, term, tt.leader, tt.term)
			}
		})
	}
}

// TestNextWire_RollingUpgradeEncrypted runs one rolling upgrade with every
// host encrypted, each restart reusing its host's barrier, under writes; every
// acknowledged key is then read on every replica.
func TestNextWire_RollingUpgradeEncrypted(t *testing.T) {
	c := newNextWireClusterWith(t, true, func(uint64, uint64) interface{} { return newNextWireKeySM() },
		newNextWireBarriers(t))
	for i := range c.nodes {
		c.startShard(i)
	}
	w := c.startWriter()
	c.rollingUpgrade()
	acked := w.stop()
	if len(acked) == 0 {
		t.Fatal("the writer had no write acknowledged during the upgrade")
	}
	c.requireAcked(append(acked, rollingUpgradeCheckpoints...))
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
		if c.afterRestart != nil {
			c.afterRestart(i)
		}
		// An upgraded replica must lead while an old one is still present:
		// only an upgraded leader can propose the switch, so only then does
		// the window exercise the guard that refuses it early.
		c.leadOn(i)
		c.propose(fmt.Sprintf("mixed-%d", i))
		c.mixedWindows(i, previous)
	}

	c.upgrade(2)
	if c.afterRestart != nil {
		c.afterRestart(2)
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

// nextWireMaxWindows bounds how many observation windows one mixed step of
// rollingUpgrade runs before it gives up on an upgraded replica leading and
// checking the switch in one.
const nextWireMaxWindows = 5

// leaderReport is what one replica's Raft peer says: the replica ID of the
// leader it knows, 0 for none, and its current term.
type leaderReport struct {
	leader, term uint64
}

// agreedLeader decides from one report per replica, replica j+1 at index j,
// which replica leads and in which term. The term is the highest one in
// which some replica knows a leader. There is a leader only when every
// replica in that term that knows a leader names the same one, the named
// leader's own report is that term and itself, and no replica reports a
// higher term; otherwise it returns 0 and 0.
func agreedLeader(reports []leaderReport) (uint64, uint64) {
	var term uint64
	for _, r := range reports {
		if r.leader != 0 && r.term > term {
			term = r.term
		}
	}
	var leader uint64
	for _, r := range reports {
		if r.leader == 0 || r.term != term {
			continue
		}
		if leader != 0 && r.leader != leader {
			return 0, 0
		}
		leader = r.leader
	}
	if leader == 0 || leader > uint64(len(reports)) {
		return 0, 0
	}
	if own := reports[leader-1]; own.term != term || own.leader != leader {
		return 0, 0
	}
	for _, r := range reports {
		if r.term > term {
			return 0, 0
		}
	}
	return leader, term
}

// leaderTerm reads the leader and term straight from every replica's Raft
// peer, not from ShardInfo, whose leader and term are published later and
// may still describe an earlier term, and returns the index of the replica
// agreedLeader finds and that term, or -1 and 0. A replica whose host or
// shard is not open reports no leader in term 0.
func (c *nextWireCluster) leaderTerm() (int, uint64) {
	reports := make([]leaderReport, len(c.nodes))
	for i, n := range c.nodes {
		if n.host == nil {
			continue
		}
		if node := n.host.engine.GetNode(nextWireShard); node != nil && node.Peer() != nil {
			reports[i].leader, reports[i].term = node.Peer().LeaderAndTerm()
		}
	}
	leader, term := agreedLeader(reports)
	if leader == 0 {
		return -1, 0
	}
	return int(leader) - 1, term
}

// mixedWindows runs the observation window of the mixed step in which
// replicas 0..i run the next build. A window counts only when one upgraded
// replica led for all of it, the same leader in the same term at its start
// and its end: only an upgraded leader can propose the switch, so only then
// does the window exercise the guard that refuses it early. That leader must
// also have evaluated the switch during the window (upgradedWindows). An
// election on a slow machine can move leadership to an old replica; the
// window is then repeated, with leadership moved back, up to
// nextWireMaxWindows times.
// After every window, one that held or not, no replica may have committed a
// WireVersion other than previous.
func (c *nextWireCluster) mixedWindows(i int, previous uint64) {
	c.t.Helper()
	step := fmt.Sprintf("after upgrading %d of 3", i+1)
	running := make([]uint64, len(c.nodes))
	for j := range running {
		running[j] = previous
		if j <= i {
			running[j] = nextBuildWire().Proto.Current
		}
	}
	c.upgradedWindows(step, i, running, func(l int) bool { return l <= i }, func(w int) {
		for j, n := range c.nodes {
			if v := n.host.engine.GetNode(nextWireShard).Peer().WireVersion(); v != previous {
				c.t.Fatalf("%s, replica %d committed WireVersion %d, want %d (window %d)",
					step, j+1, v, previous, w+1)
			}
		}
	})
}

// switchCheckedAt is when replica i last evaluated the wire switch, its
// nodeState's wireSwitchAt, or 0 when it has no node. A replica stores it
// only after it found that it leads and that the shard has not switched,
// right before it compares the members' recorded versions.
func (c *nextWireCluster) switchCheckedAt(i int) int64 {
	ns, err := c.nodes[i].host.getNode(nextWireShard)
	if err != nil {
		return 0
	}
	return ns.wireSwitchAt.Load()
}

// wrongPeerWire names every other replica that replica i's host has not
// recorded at the version running holds for it, replica j+1 at index j.
func (c *nextWireCluster) wrongPeerWire(i int, running []uint64) []string {
	var wrong []string
	for j, want := range running {
		if j == i {
			continue
		}
		if v, ok := c.peerWire(i, uint64(j+1)); !ok {
			wrong = append(wrong, fmt.Sprintf("no version of replica %d recorded, want %d", j+1, want))
		} else if v != want {
			wrong = append(wrong, fmt.Sprintf("replica %d recorded at version %d, want %d", j+1, v, want))
		}
	}
	return wrong
}

// upgradedWindows runs observation windows until one counts. In a window
// that counts:
//   - a replica that upgraded accepts led for all of it, the same leader in
//     the same term at its start and its end, read by leaderTerm;
//   - that leader evaluated the switch during it (switchCheckedAt moved).
//     Leading alone does not show that: in a shard with several members only
//     an incoming batch prompts the check;
//   - that leader held, at its start and its end, the version each other
//     replica's build advertises, given in running, replica j+1 at index j.
//
// A shard that has switched never evaluates the switch again, so call it
// only on one that has not, as every caller does. A window that did not
// count is logged with what it lacked and repeated, with leadership moved
// back to replica lead, up to nextWireMaxWindows times. check runs after
// every window, one that counted or not.
func (c *nextWireCluster) upgradedWindows(step string, lead int, running []uint64,
	upgraded func(int) bool, check func(w int),
) {
	t := c.t
	t.Helper()
	var seen []string
	for w := range nextWireMaxWindows {
		if w > 0 {
			c.leadOn(lead)
		}
		startLeader, startTerm := c.leaderTerm()
		var lacks []string
		var startChecked, endChecked int64
		if startLeader >= 0 {
			for _, wrong := range c.wrongPeerWire(startLeader, running) {
				lacks = append(lacks, "at start "+wrong)
			}
			startChecked = c.switchCheckedAt(startLeader)
		}
		// Kept: the absence of a switch in this window is the behaviour under test.
		// Give an upgraded leader time to see every advertisement and, if it
		// wrongly would, propose: a switch while a replica runs the old build
		// would cut it off.
		time.Sleep(3 * wireSwitchRetryInterval)
		if startLeader >= 0 {
			endChecked = c.switchCheckedAt(startLeader)
			for _, wrong := range c.wrongPeerWire(startLeader, running) {
				lacks = append(lacks, "at end "+wrong)
			}
		}
		endLeader, endTerm := c.leaderTerm()
		check(w)
		if startLeader < 0 || !upgraded(startLeader) || endLeader != startLeader || endTerm != startTerm {
			lacks = append(lacks, "no upgraded replica led for all of it")
		}
		if startLeader >= 0 && endChecked == startChecked {
			lacks = append(lacks, "the leader never evaluated the switch")
		}
		if len(lacks) == 0 {
			return
		}
		held := fmt.Sprintf("window %d: leader %d term %d at start, leader %d term %d at end: %s",
			w+1, startLeader+1, startTerm, endLeader+1, endTerm, strings.Join(lacks, ", "))
		t.Logf("%s, %s (leader 0 = none): repeated", step, held)
		seen = append(seen, held)
	}
	t.Fatalf("%s, no window counted in %d windows (leader 0 = none): %s",
		step, nextWireMaxWindows, strings.Join(seen, "; "))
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
	done     chan struct{}
	ended    chan struct{}
	stopOnce sync.Once

	mu    sync.Mutex // guards acked while the writer runs
	acked []string
}

// count is the number of writes acknowledged so far.
func (w *nextWireWriter) count() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.acked)
}

// startWriter starts the writer and registers its stop and join with the
// test's cleanup, so a test that fails mid-upgrade does not leave it polling
// the hosts. The cleanup runs before the hosts close (cleanups run last
// registered first).
func (c *nextWireCluster) startWriter() *nextWireWriter {
	w := &nextWireWriter{done: make(chan struct{}), ended: make(chan struct{})}
	c.t.Cleanup(func() { w.stop() })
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
					w.mu.Lock()
					w.acked = append(w.acked, key)
					w.mu.Unlock()
				}
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	return w
}

// stop ends the writer, waits for it to return and returns the acknowledged
// keys. It is safe to call more than once.
func (w *nextWireWriter) stop() []string {
	w.stopOnce.Do(func() { close(w.done) })
	<-w.ended
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.acked)
}
