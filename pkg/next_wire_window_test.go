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

package quicraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// ---------------------------------------------------------------------------
// WithNextWireWindow: the exported option an embedder uses to run the next
// build's wire window in its own tests. It is refused outside a test binary,
// and a host on it is a real next-build peer: once a shard of such hosts has
// committed the next wire version, a host on this build's window refuses
// their traffic and names the sender.
// ---------------------------------------------------------------------------

func TestWithNextWireWindow_RefusedOutsideTests(t *testing.T) {
	prev := isTestBinary
	isTestBinary = func() bool { return false }
	t.Cleanup(func() { isTestBinary = prev })

	root := t.TempDir()
	cfg := config.HostConfig{
		WALDir:         filepath.Join(root, "wal"),
		NodeHostDir:    filepath.Join(root, "host"),
		RaftAddress:    "127.0.0.1:0",
		ListenAddress:  "127.0.0.1:0",
		RTTMillisecond: 5,
		DeploymentID:   1,
	}
	h, err := NewHost(cfg, WithoutEncryption(), WithoutTransport(), WithNextWireWindow())
	if err == nil {
		h.Close()
		t.Fatal("NewHost accepted WithNextWireWindow outside a test binary")
	}
	if !errors.Is(err, ErrNextWireWindowOutsideTest) {
		t.Fatalf("NewHost error = %v, want errors.Is ErrNextWireWindowOutsideTest", err)
	}
	var typed *NextWireWindowOutsideTestError
	if !errors.As(err, &typed) {
		t.Fatalf("NewHost error = %T, want *NextWireWindowOutsideTestError", err)
	}
	for _, dir := range []string{cfg.WALDir, cfg.NodeHostDir} {
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("refused NewHost touched %s (stat err %v)", dir, statErr)
		}
	}
}

// TestWithNextWireWindow_RefusedInOrdinaryBinary takes the release path with
// the real test-binary detector, which the test above replaces: it builds
// testdata/nextwirewindow, an ordinary executable that calls NewHost with
// WithNextWireWindow, and runs it. The executable checks the typed refusal
// and that neither data directory was created; the test checks the
// directories again from outside. A detector that reported every process as
// a test binary would let the executable's NewHost succeed, and fail here.
func TestWithNextWireWindow_RefusedInOrdinaryBinary(t *testing.T) {
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the go tool is needed to build an ordinary executable: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "nextwirewindow")
	build := exec.CommandContext(t.Context(), goTool, "build", "-o", bin, "./testdata/nextwirewindow")
	if out, buildErr := build.CombinedOutput(); buildErr != nil {
		t.Fatalf("go build ./testdata/nextwirewindow: %v\n%s", buildErr, out)
	}
	root := t.TempDir()
	out, runErr := exec.CommandContext(t.Context(), bin, root).CombinedOutput()
	if runErr != nil {
		t.Fatalf("ordinary executable: %v\n%s", runErr, out)
	}
	if got := strings.TrimSpace(string(out)); got != "refused" {
		t.Fatalf("ordinary executable printed %q, want %q", got, "refused")
	}
	for _, dir := range []string{filepath.Join(root, "wal"), filepath.Join(root, "host")} {
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("refused NewHost touched %s (stat err %v)", dir, statErr)
		}
	}
}

func nextWireWindowHostConfig(leaf *config.MTLSConfig, addr string, t *testing.T) config.HostConfig {
	return config.HostConfig{
		WALDir:          t.TempDir(),
		NodeHostDir:     t.TempDir(),
		RaftAddress:     addr,
		ListenAddress:   addr,
		RTTMillisecond:  5,
		DeploymentID:    1,
		NoSyncWAL:       true,
		TransportConfig: config.TransportConfig{MTLSConfig: leaf},
	}
}

// Scenario: one shard over two hosts on WithNextWireWindow and one on this
// build's window. Before the switch the mixed cluster replicates in both
// directions: with one next-build host stopped, every commit needs the
// next-build host and this build's host to hear each other. Replicas 2 and 3
// are then restarted, on their addresses, leaves and data, as next-window
// hosts, and the shard commits the switch to the next wire version. Replica 3
// is then replaced, on fresh directories, by a host on this build's window. That host cannot read the
// frames the shard now sends at the next frame version, and records a frame
// *WireVersionMismatchError naming the sending peer and that version; the two
// next-build replicas keep committing.
func TestWithNextWireWindow_PeerRefusedByName(t *testing.T) {
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	next := proto.WireWindow{Current: proto.WireVersion + 1, Previous: proto.WireVersion}

	all := make([]*wwNode, 3)
	t.Cleanup(func() {
		for _, n := range all {
			if n != nil && n.host != nil {
				n.host.Close()
			}
		}
	})
	// Each replica keeps its directories across a restart: a voter restarted
	// on wiped state could form a quorum with another and lose committed
	// entries. Only the last replacement, of one replica, starts fresh.
	cfgs := make([]config.HostConfig, 3)
	for i := range cfgs {
		cfgs[i] = nextWireWindowHostConfig(leaves[i], "127.0.0.1:0", t)
	}
	newHost := func(i int, addr string, nextWindow bool) *Host {
		cfgs[i].RaftAddress, cfgs[i].ListenAddress = addr, addr
		opts := []HostOption{WithoutEncryption()}
		want := proto.DefaultWireWindow()
		if nextWindow {
			opts = append(opts, WithNextWireWindow())
			want = next
		}
		h, err := NewHost(cfgs[i], opts...)
		if err != nil {
			t.Fatalf("NewHost[%d] (next window %v): %v", i, nextWindow, err)
		}
		if got := h.WireWindow(); got != want {
			t.Fatalf("Host[%d].WireWindow() = %+v, want %+v", i, got, want)
		}
		return h
	}
	ids := make(map[uint64]string, 3)
	for i := range 3 {
		h := newHost(i, "127.0.0.1:0", i < 2)
		all[i] = &wwNode{addr: h.RaftAddress(), host: h}
		ids[uint64(i+1)] = h.NodeIdentity()
	}
	members := make(map[uint64]string, 3)
	for i, n := range all {
		members[uint64(i+1)] = n.addr
	}
	startShard := func(i int) {
		scfg := testShardConfig(wwShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if err := all[i].host.StartShard(members, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	restart := func(i int, nextWindow, fresh bool) *Host {
		if all[i].host != nil {
			all[i].host.Close()
			all[i].host = nil
		}
		if fresh {
			cfgs[i] = nextWireWindowHostConfig(leaves[i], all[i].addr, t)
		}
		all[i].host = newHost(i, all[i].addr, nextWindow)
		startShard(i)
		return all[i].host
	}
	for i := range all {
		startShard(i)
	}
	c := &wwCluster{t: t, nodes: all}

	// Before the switch: traffic across both windows, in both directions.
	c.propose("mixed-window")
	all[1].host.Close()
	all[1].host = nil
	c.nodes = []*wwNode{all[0], all[2]}
	c.propose("mixed-window-needs-both")
	for i, n := range c.nodes {
		if r := n.host.msgHandler.receiveWireRefusal(); r != nil {
			t.Fatalf("host %d refused mixed-window traffic before the switch: %v", i+1, r)
		}
		if eng := n.host.engine.GetNode(wwShard); eng != nil && eng.Peer() != nil &&
			eng.Peer().WireVersion() == next.Current {
			t.Fatalf("host %d switched to wire version %d while a member reads only %+v",
				i+1, next.Current, proto.DefaultWireWindow())
		}
	}

	// Every replica on the next window: the shard commits the switch.
	restart(1, true, false)
	restart(2, true, false)
	c.nodes = all
	c.propose("next-window")
	if !waitUntil(30*time.Second, func() bool {
		for _, n := range all {
			eng := n.host.engine.GetNode(wwShard)
			if eng == nil || eng.Peer() == nil || eng.Peer().WireVersion() != next.Current {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("a shard of next-window hosts never committed wire version %d", next.Current)
	}

	// Replica 3 back on this build's window: the next-version frames are refused.
	h := restart(2, false, true)
	var refusal *WireVersionMismatchError
	if !waitUntil(15*time.Second, func() bool {
		refusal = h.msgHandler.receiveWireRefusal()
		return refusal != nil
	}) {
		t.Fatal("the host on this build's window recorded no refusal of the next-build peers")
	}
	var refusedErr error = refusal
	if !errors.Is(refusedErr, proto.ErrUnsupportedVersion) {
		t.Fatalf("errors.Is(%v, ErrUnsupportedVersion) = false", refusedErr)
	}
	if !refusal.Frame {
		t.Fatalf("refusal %v is of the batch, want the frame: a switched shard sends the next "+
			"frame version, which this build's frame window does not hold", refusal)
	}
	if refusal.PeerFrameVersion != transport.WireVersion+1 {
		t.Fatalf("refused frame version %d, want the next build's %d",
			refusal.PeerFrameVersion, transport.WireVersion+1)
	}
	if refusal.LocalFrameCurrent != transport.WireVersion || refusal.LocalFramePrevious != transport.PreviousWireVersion {
		t.Fatalf("refusal names frame window {%d, %d}, want this build's {%d, %d}",
			refusal.LocalFrameCurrent, refusal.LocalFramePrevious, transport.WireVersion, transport.PreviousWireVersion)
	}
	senders := []string{all[0].addr, all[1].addr}
	if refusal.Source != senders[0] && refusal.Source != senders[1] {
		t.Fatalf("refusal names source %q, want one of the next-build peers %v", refusal.Source, senders)
	}
	msg := refusedErr.Error()
	if !strings.Contains(msg, refusal.Source) {
		t.Fatalf("refusal %q does not name the peer %s", msg, refusal.Source)
	}
	if phrase := fmt.Sprintf("speaks frame version %d,", transport.WireVersion+1); !strings.Contains(msg, phrase) {
		t.Fatalf("refusal %q does not name the peer's version (%q)", msg, phrase)
	}

	// The two next-build replicas are a quorum and keep committing.
	c.nodes = all[:2]
	c.propose("after-refusal")
}

// Scenario: a snapshot artifact whose membership commits the next wire
// version (exported by a shard of next-build hosts) is imported into a host on
// this build's window. StartShard would refuse that shard, so the import
// refuses it first, by name, before the snapshot is recorded or a snapshot
// directory staged. The same artifact imports on a next-window host, and an
// artifact on this build's version imports on this build's host.
func TestImportSnapshot_RefusesWireVersionOutsideWindow(t *testing.T) {
	newImportHost := func(opts ...HostOption) (*Host, *mockLogDB, config.HostConfig) {
		cfg := testHostConfig(t)
		db := newMockLogDB()
		db.mu.Lock()
		db.nodeInfos = []logdb.NodeInfo{{ShardID: 1, ReplicaID: 1}}
		db.mu.Unlock()
		h, err := NewHost(cfg, append([]HostOption{WithLogDB(db), WithoutTransport(),
			WithoutEncryption()}, opts...)...)
		if err != nil {
			t.Fatalf("NewHost failed: %v", err)
		}
		t.Cleanup(func() { h.Close() })
		return h, db, cfg
	}
	artifactAt := func(v uint64) []byte {
		memb := proto.Membership{Addresses: map[uint64]string{1: "127.0.0.1:5000"}, WireVersion: v}
		return buildSnapshotArtifact(t, 500, 7, 0, memb, []byte("payload"))
	}
	next := proto.WireVersion + 1

	h, db, cfg := newImportHost()
	err := h.ImportSnapshot(context.Background(), 1, bytes.NewReader(artifactAt(next)), WithImportDataDir(""))
	if !errors.Is(err, proto.ErrUnsupportedVersion) {
		t.Fatalf("ImportSnapshot of a next-version artifact = %v, want errors.Is ErrUnsupportedVersion", err)
	}
	var typed *ImportWireVersionError
	if !errors.As(err, &typed) {
		t.Fatalf("ImportSnapshot error = %T, want *ImportWireVersionError", err)
	}
	if typed.WireVersion != next || typed.Local != proto.DefaultWireWindow() ||
		typed.ShardID != 1 || typed.ReplicaID != 1 {
		t.Fatalf("refusal = %+v, want version %d against window %+v on shard 1 replica 1",
			typed, next, proto.DefaultWireWindow())
	}
	if msg := err.Error(); !strings.Contains(msg, "wire version "+strconv.FormatUint(next, 10)) {
		t.Fatalf("refusal %q does not name the artifact's version %d", msg, next)
	}
	db.mu.Lock()
	_, saved := db.snapshots[mockNodeKey{1, 1}]
	db.mu.Unlock()
	if saved {
		t.Fatal("a refused import recorded the snapshot")
	}
	if _, statErr := os.Stat(shardSnapshotBaseDir(cfg.NodeHostDir, "", 1)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("a refused import staged a snapshot directory (stat err %v)", statErr)
	}

	// This build's version imports on this build's host.
	if err := h.ImportSnapshot(context.Background(), 1, bytes.NewReader(artifactAt(proto.WireVersion)),
		WithImportDataDir("")); err != nil {
		t.Fatalf("ImportSnapshot of a this-build artifact: %v", err)
	}

	// The next version imports on a next-window host.
	nh, _, _ := newImportHost(WithNextWireWindow())
	if err := nh.ImportSnapshot(context.Background(), 1, bytes.NewReader(artifactAt(next)),
		WithImportDataDir("")); err != nil {
		t.Fatalf("ImportSnapshot of a next-version artifact on a next-window host: %v", err)
	}
}
