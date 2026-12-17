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
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport"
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

// Scenario: three hosts on WithNextWireWindow run one shard and commit the
// switch to the next wire version. Replica 3 is then replaced, on its address
// and leaf, by a host on this build's window. That host cannot read what the
// shard now sends, and records a *WireVersionMismatchError that names the
// sending peer and its version; the two next-build replicas keep committing.
func TestWithNextWireWindow_PeerRefusedByName(t *testing.T) {
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	next := proto.WireWindow{Current: proto.WireVersion + 1, Previous: proto.WireVersion}

	c := &wwCluster{t: t}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n.host != nil {
				n.host.Close()
			}
		}
	})
	ids := make(map[uint64]string, 3)
	for i := range 3 {
		h, err := NewHost(nextWireWindowHostConfig(leaves[i], "127.0.0.1:0", t),
			WithoutEncryption(), WithNextWireWindow())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		if got := h.WireWindow(); got != next {
			t.Fatalf("Host.WireWindow() = %+v, want the next window %+v", got, next)
		}
		c.nodes = append(c.nodes, &wwNode{addr: h.RaftAddress(), host: h})
		ids[uint64(i+1)] = h.NodeIdentity()
	}
	members := make(map[uint64]string, 3)
	for i, n := range c.nodes {
		members[uint64(i+1)] = n.addr
	}
	startShard := func(i int) {
		scfg := testShardConfig(wwShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if err := c.nodes[i].host.StartShard(members, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	for i := range c.nodes {
		startShard(i)
	}
	c.propose("next-window")

	if !waitUntil(30*time.Second, func() bool {
		for _, n := range c.nodes {
			eng := n.host.engine.GetNode(wwShard)
			if eng == nil || eng.Peer() == nil || eng.Peer().WireVersion() != next.Current {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("a shard of next-window hosts never committed wire version %d", next.Current)
	}

	// Replace replica 3 with a host on this build's window.
	old := c.nodes[2]
	old.host.Close()
	old.host = nil
	h, err := NewHost(nextWireWindowHostConfig(leaves[2], old.addr, t), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost on this build's window: %v", err)
	}
	old.host = h
	if got := h.WireWindow(); got != proto.DefaultWireWindow() {
		t.Fatalf("Host.WireWindow() = %+v, want %+v", got, proto.DefaultWireWindow())
	}
	startShard(2)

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
	senders := []string{c.nodes[0].addr, c.nodes[1].addr}
	if refusal.Source != senders[0] && refusal.Source != senders[1] {
		t.Fatalf("refusal names source %q, want one of the next-build peers %v", refusal.Source, senders)
	}
	msg := refusedErr.Error()
	if !strings.Contains(msg, refusal.Source) {
		t.Fatalf("refusal %q does not name the peer %s", msg, refusal.Source)
	}
	var peerVersion uint64
	if refusal.Frame {
		if refusal.PeerFrameVersion != transport.WireVersion+1 {
			t.Fatalf("refused frame version %d, want the next build's %d",
				refusal.PeerFrameVersion, transport.WireVersion+1)
		}
		peerVersion = uint64(refusal.PeerFrameVersion)
	} else {
		if refusal.PeerBinVer != next.Current {
			t.Fatalf("refused batch version %d, want the next build's %d", refusal.PeerBinVer, next.Current)
		}
		if refusal.Local != proto.DefaultWireWindow() {
			t.Fatalf("refusal names window %+v, want %+v", refusal.Local, proto.DefaultWireWindow())
		}
		peerVersion = refusal.PeerBinVer
	}
	if !strings.Contains(msg, strconv.FormatUint(peerVersion, 10)) {
		t.Fatalf("refusal %q does not name the peer's version %d", msg, peerVersion)
	}

	// The two next-build replicas are a quorum and keep committing.
	c.nodes = c.nodes[:2]
	t.Cleanup(func() { h.Close() })
	c.propose("after-refusal")
}
