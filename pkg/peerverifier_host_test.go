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
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// pvHostConfig is a QUIC host configuration on a loopback port with leaf as
// its certificate and listener as its event listener.
func pvHostConfig(t *testing.T, leaf *config.MTLSConfig, listener *config.EventListener) config.HostConfig {
	t.Helper()
	return config.HostConfig{
		WALDir:          t.TempDir(),
		NodeHostDir:     t.TempDir(),
		RaftAddress:     "127.0.0.1:0",
		ListenAddress:   "127.0.0.1:0",
		RTTMillisecond:  5,
		DeploymentID:    1,
		NoSyncWAL:       true,
		EventListener:   listener,
		TransportConfig: config.TransportConfig{MTLSConfig: leaf},
	}
}

// refusingVerifier refuses every proof it is given. It proves with key when
// set, so a peer that checks under key accepts it, and with fixed bytes
// otherwise.
type refusingVerifier struct {
	key ed25519.PrivateKey
}

func (v refusingVerifier) Prove(_ context.Context, binding []byte) ([]byte, error) {
	if v.key == nil {
		return []byte("proof"), nil
	}
	return ed25519.Sign(v.key, binding), nil
}

func (refusingVerifier) Verify(context.Context, []*x509.Certificate, []byte, []byte) error {
	return errors.New("refused by the test hook")
}

// TestNewHost_NilPeerVerifierRefused: WithPeerVerifier(nil) is refused with
// ErrNilPeerVerifier before anything touches the disk, so a host meant to
// verify its peers never starts without a hook.
func TestNewHost_NilPeerVerifierRefused(t *testing.T) {
	leaf := testpki.NewCA(t).Leaves(t, 1)[0]
	cfg := pvHostConfig(t, leaf, nil)
	cfg.WALDir = t.TempDir() + "/wal"
	h, err := NewHost(cfg, WithoutEncryption(), WithPeerVerifier(nil))
	if h != nil {
		h.Close()
	}
	if !errors.Is(err, ErrNilPeerVerifier) {
		t.Fatalf("NewHost(WithPeerVerifier(nil)) = %v, want ErrNilPeerVerifier", err)
	}
	if _, statErr := os.Stat(cfg.WALDir); !os.IsNotExist(statErr) {
		t.Fatalf("a refused host created its WAL directory (stat: %v)", statErr)
	}
}

// TestNewHost_TypedNilPeerVerifierRefused: a nil pointer in the interface is
// no hook either; it is refused like a nil one, before anything touches the
// disk, and is never called.
func TestNewHost_TypedNilPeerVerifierRefused(t *testing.T) {
	leaf := testpki.NewCA(t).Leaves(t, 1)[0]
	cfg := pvHostConfig(t, leaf, nil)
	cfg.WALDir = t.TempDir() + "/wal"
	var v *refusingVerifier
	h, err := NewHost(cfg, WithoutEncryption(), WithPeerVerifier(v))
	if h != nil {
		h.Close()
	}
	if !errors.Is(err, ErrNilPeerVerifier) {
		t.Fatalf("NewHost(WithPeerVerifier((*refusingVerifier)(nil))) = %v, want ErrNilPeerVerifier", err)
	}
	if _, statErr := os.Stat(cfg.WALDir); !os.IsNotExist(statErr) {
		t.Fatalf("a refused host created its WAL directory (stat: %v)", statErr)
	}
}

// TestNewHost_PeerVerifierWithoutTransportRefused: a hook on a host without a
// transport would check nothing, so it is refused, whether the transport is
// off by WithoutTransport or by TransportConfig.TransportDisabled.
func TestNewHost_PeerVerifierWithoutTransportRefused(t *testing.T) {
	leaf := testpki.NewCA(t).Leaves(t, 1)[0]
	cases := []struct {
		name string
		cfg  func() config.HostConfig
		opts []HostOption
	}{
		{"WithoutTransport", func() config.HostConfig { return pvHostConfig(t, leaf, nil) },
			[]HostOption{WithoutTransport()}},
		{"TransportDisabled", func() config.HostConfig {
			c := pvHostConfig(t, leaf, nil)
			c.TransportConfig.TransportDisabled = true
			return c
		}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := append([]HostOption{WithoutEncryption(), WithPeerVerifier(refusingVerifier{})}, tc.opts...)
			h, err := NewHost(tc.cfg(), opts...)
			if h != nil {
				h.Close()
			}
			if !errors.Is(err, ErrPeerVerifierWithoutTransport) {
				t.Fatalf("NewHost = %v, want ErrPeerVerifierWithoutTransport", err)
			}
		})
	}
}

// pvEvents records a host's peer-verification and failed-connection events.
type pvEvents struct {
	mu       sync.Mutex
	refused  []*PeerVerificationError
	failures []error
}

func (e *pvEvents) listener() *config.EventListener {
	return &config.EventListener{
		OnPeerVerificationFailed: func(info config.ConnectionInfo) {
			var pe *PeerVerificationError
			if !errors.As(info.Err, &pe) || info.Address == "" {
				return
			}
			e.mu.Lock()
			e.refused = append(e.refused, pe)
			e.mu.Unlock()
		},
		OnConnectionFailed: func(info config.ConnectionInfo) {
			if info.Err == nil {
				return
			}
			e.mu.Lock()
			e.failures = append(e.failures, info.Err)
			e.mu.Unlock()
		},
	}
}

// saw reports whether a refusal with reason in the given direction, and
// (outbound only) a failed-connection event for a refused proof, arrived.
func (e *pvEvents) saw(reason PeerVerificationReason, inbound bool) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	found := false
	for _, pe := range e.refused {
		if pe.Reason == reason && pe.Inbound == inbound {
			found = true
		}
	}
	if !found || inbound {
		return found
	}
	for _, err := range e.failures {
		if errors.Is(err, ErrPeerVerification) {
			return true
		}
	}
	return false
}

// TestHost_PeerVerificationFailedEvent: a host whose hook proves validly but
// refuses its peer's proof reports each refusal through EventListener.OnPeerVerificationFailed,
// with a *PeerVerificationError naming the reason and the direction, in both
// directions; a refused dial also reaches OnConnectionFailed. The peer it
// refused reports being refused.
func TestHost_PeerVerificationFailedEvent(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaves := testpki.NewCA(t).Leaves(t, 2)
	var refuserEvents, peerEvents pvEvents
	refuser, err := NewHost(pvHostConfig(t, leaves[0], refuserEvents.listener()),
		WithoutEncryption(), WithPeerVerifier(refusingVerifier{key: key}))
	if err != nil {
		t.Fatalf("NewHost(refuser): %v", err)
	}
	defer refuser.Close()
	peer, err := NewHost(pvHostConfig(t, leaves[1], peerEvents.listener()),
		WithoutEncryption(), WithPeerVerifier(&clusterKeyVerifier{key: key}))
	if err != nil {
		t.Fatalf("NewHost(peer): %v", err)
	}
	defer peer.Close()

	members := map[uint64]string{1: refuser.RaftAddress(), 2: peer.RaftAddress()}
	ids := map[uint64]string{1: refuser.NodeIdentity(), 2: peer.NodeIdentity()}
	for i, h := range []*Host{refuser, peer} {
		scfg := testShardConfig(ppShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if err := h.StartShard(members, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}

	if !waitUntil(20*time.Second, func() bool {
		return refuserEvents.saw(PeerVerificationHookRefused, true) &&
			refuserEvents.saw(PeerVerificationHookRefused, false)
	}) {
		t.Fatalf("the refusing host did not report a hook refusal in both directions: %+v",
			snapshotRefusals(&refuserEvents))
	}
	if !waitUntil(20*time.Second, func() bool {
		peerEvents.mu.Lock()
		defer peerEvents.mu.Unlock()
		return len(peerEvents.refused) > 0
	}) {
		t.Fatal("the refused host reported no peer-verification refusal")
	}
	for i, h := range []*Host{refuser, peer} {
		if info, err := h.ShardInfo(ppShard); err == nil && info.LeaderID != 0 {
			t.Fatalf("host %d knows leader %d across a refused peer", i+1, info.LeaderID)
		}
	}
}

func snapshotRefusals(e *pvEvents) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]string, 0, len(e.refused))
	for _, pe := range e.refused {
		out = append(out, pe.Error())
	}
	return out
}

// bindingRecorder is the cluster key hook that also keeps every binding it
// proved over.
type bindingRecorder struct {
	clusterKeyVerifier
	mu       sync.Mutex
	bindings [][]byte
}

func (v *bindingRecorder) Prove(ctx context.Context, binding []byte) ([]byte, error) {
	v.mu.Lock()
	v.bindings = append(v.bindings, bytes.Clone(binding))
	v.mu.Unlock()
	return v.clusterKeyVerifier.Prove(ctx, binding)
}

func (v *bindingRecorder) proved() [][]byte {
	v.mu.Lock()
	defer v.mu.Unlock()
	return append([][]byte(nil), v.bindings...)
}

// TestReloadMTLS_NextConnectionProvesAgain: a proof belongs to one
// connection. After ReloadMTLS, a connection made to a new peer runs the
// exchange again, over a binding the host never proved over before, and the
// new pair elects; nothing is refused.
func TestReloadMTLS_NextConnectionProvesAgain(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaves := testpki.NewCA(t).Leaves(t, 3)
	hooks := make([]*bindingRecorder, 3)
	events := make([]*pvEvents, 3)
	hosts := make([]*Host, 3)
	for i := range hosts {
		hooks[i] = &bindingRecorder{clusterKeyVerifier: clusterKeyVerifier{key: key}}
		events[i] = &pvEvents{}
		h, err := NewHost(pvHostConfig(t, leaves[i], events[i].listener()),
			WithoutEncryption(), WithPeerVerifier(hooks[i]))
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		defer h.Close()
		hosts[i] = h
	}
	startPair := func(shard uint64, a, b int) {
		members := map[uint64]string{1: hosts[a].RaftAddress(), 2: hosts[b].RaftAddress()}
		ids := map[uint64]string{1: hosts[a].NodeIdentity(), 2: hosts[b].NodeIdentity()}
		for r, i := range []int{a, b} {
			scfg := testShardConfig(shard, uint64(r+1))
			scfg.MemberIdentities = ids
			if err := hosts[i].StartShard(members, false, testCreateFunc, scfg); err != nil {
				t.Fatalf("StartShard(shard %d, host %d): %v", shard, i, err)
			}
		}
		if !waitUntil(20*time.Second, func() bool {
			for _, i := range []int{a, b} {
				info, err := hosts[i].ShardInfo(shard)
				if err != nil || info.LeaderID == 0 {
					return false
				}
			}
			return true
		}) {
			t.Fatalf("shard %d on hosts %d and %d elected no leader", shard, a, b)
		}
	}

	startPair(1, 0, 1)
	before := hooks[0].proved()
	if len(before) == 0 {
		t.Fatal("host 0 made no proof for its first peer")
	}
	if err := hosts[0].ReloadMTLS(leaves[0]); err != nil {
		t.Fatalf("ReloadMTLS: %v", err)
	}
	startPair(2, 0, 2)

	after := hooks[0].proved()[len(before):]
	if len(after) == 0 {
		t.Fatal("host 0 made no proof for a connection made after the reload")
	}
	for _, b := range after {
		for _, old := range before {
			if bytes.Equal(b, old) {
				t.Fatal("a connection after the reload proved over a binding of an earlier connection")
			}
		}
	}
	if hooks[2].verifies.Load() == 0 {
		t.Fatal("the new peer never verified host 0's proof")
	}
	for i, e := range events {
		if r := snapshotRefusals(e); len(r) != 0 {
			t.Fatalf("host %d refused peers: %v", i, r)
		}
	}
}
