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
	"encoding/pem"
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

// leafDER returns the certificate of leaf in DER.
func leafDER(t *testing.T, leaf *config.MTLSConfig) []byte {
	t.Helper()
	block, _ := pem.Decode(leaf.Cert)
	if block == nil {
		t.Fatal("the leaf holds no PEM certificate")
	}
	return block.Bytes
}

// waitPairLeader returns once a and b both know a leader of shard.
func waitPairLeader(t *testing.T, shard uint64, a, b *Host) {
	t.Helper()
	if !waitUntil(20*time.Second, func() bool {
		for _, h := range []*Host{a, b} {
			info, err := h.ShardInfo(shard)
			if err != nil || info.LeaderID == 0 {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("shard %d elected no leader on its two hosts", shard)
	}
}

// restartSecondMember closes b, which runs replica 2 of shard beside a, and
// starts it again with hook on the directories of cfg and on its old address,
// with its replica. Every connection between a and b ends with the close.
func restartSecondMember(t *testing.T, shard uint64, cfg config.HostConfig, a, b *Host, hook HostOption) *Host {
	t.Helper()
	cfg.RaftAddress, cfg.ListenAddress = b.RaftAddress(), b.RaftAddress()
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	h, err := NewHost(cfg, WithoutEncryption(), hook)
	if err != nil {
		t.Fatalf("NewHost on the directories of a closed host: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	scfg := testShardConfig(shard, 2)
	scfg.MemberIdentities = map[uint64]string{1: a.NodeIdentity(), 2: h.NodeIdentity()}
	members := map[uint64]string{1: a.RaftAddress(), 2: h.RaftAddress()}
	if err := h.StartShard(members, false, testCreateFunc, scfg); err != nil {
		t.Fatalf("StartShard(shard %d) after the restart: %v", shard, err)
	}
	return h
}

// acceptedProof is one proof a hook accepted: the certificate of the peer that
// made it and the binding it is over.
type acceptedProof struct {
	leaf, binding []byte
}

// hookExchange is what one end's hook did on one connection: the binding it
// proved over and the peer's proof it accepted. Either is empty until then.
type hookExchange struct {
	proved   []byte
	accepted acceptedProof
}

// bindingRecorder is the cluster key hook that also keeps every binding it
// proved over and every proof it accepted, by connection. The two bindings of
// a connection are exporter values under different labels, so neither tells
// which the other is. The context does: the transport makes one for each
// connection and passes it to both calls.
type bindingRecorder struct {
	clusterKeyVerifier
	mu        sync.Mutex
	exchanges map[context.Context]hookExchange
}

func newBindingRecorder(key ed25519.PrivateKey) *bindingRecorder {
	return &bindingRecorder{
		clusterKeyVerifier: clusterKeyVerifier{key: key},
		exchanges:          make(map[context.Context]hookExchange),
	}
}

func (v *bindingRecorder) Prove(ctx context.Context, binding []byte) ([]byte, error) {
	v.mu.Lock()
	e := v.exchanges[ctx]
	e.proved = bytes.Clone(binding)
	v.exchanges[ctx] = e
	v.mu.Unlock()
	return v.clusterKeyVerifier.Prove(ctx, binding)
}

func (v *bindingRecorder) Verify(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error {
	if err := v.clusterKeyVerifier.Verify(ctx, chain, binding, proof); err != nil {
		return err
	}
	v.mu.Lock()
	e := v.exchanges[ctx]
	e.accepted = acceptedProof{leaf: chain[0].Raw, binding: bytes.Clone(binding)}
	v.exchanges[ctx] = e
	v.mu.Unlock()
	return nil
}

func (v *bindingRecorder) recorded() []hookExchange {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]hookExchange, 0, len(v.exchanges))
	for _, e := range v.exchanges {
		out = append(out, e)
	}
	return out
}

func (v *bindingRecorder) acceptedProofs() []acceptedProof {
	var out []acceptedProof
	for _, e := range v.recorded() {
		if len(e.accepted.binding) != 0 {
			out = append(out, e.accepted)
		}
	}
	return out
}

func (v *bindingRecorder) proved() [][]byte {
	var out [][]byte
	for _, e := range v.recorded() {
		if len(e.proved) != 0 {
			out = append(out, e.proved)
		}
	}
	return out
}

// sharesBinding reports whether two of the exchanges of one host proved over or
// accepted the same binding.
func sharesBinding(exchanges []hookExchange) bool {
	first := make(map[string]int)
	for i, e := range exchanges {
		for _, binding := range [][]byte{e.proved, e.accepted.binding} {
			if len(binding) == 0 {
				continue
			}
			if j, seen := first[string(binding)]; seen && j != i {
				return true
			}
			first[string(binding)] = i
		}
	}
	return false
}

// provedConnection returns the proofs v and peer accepted of each other on one
// connection, if there is a connection on which both did. Only the bindings
// join the two ends, so there is none when two connections of either host share
// one.
func (v *bindingRecorder) provedConnection(peer *bindingRecorder) (byV, byPeer acceptedProof, ok bool) {
	owns, others := v.recorded(), peer.recorded()
	if sharesBinding(owns) || sharesBinding(others) {
		return acceptedProof{}, acceptedProof{}, false
	}
	for _, own := range owns {
		if len(own.proved) == 0 || len(own.accepted.binding) == 0 {
			continue
		}
		for _, other := range others {
			if bytes.Equal(own.accepted.binding, other.proved) && bytes.Equal(other.accepted.binding, own.proved) {
				return own.accepted, other.accepted, true
			}
		}
	}
	return acceptedProof{}, acceptedProof{}, false
}

// TestReloadMTLS_RecorderRefusesSharedBinding: the two ends of a connection
// are matched by their bindings, so a binding two connections of one host
// share proves nothing about either, and the recorder matches no ends then.
func TestReloadMTLS_RecorderRefusesSharedBinding(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	dialer, acceptor, other := []byte("dialer"), []byte("acceptor"), []byte("other")
	// exchange runs the hook of one end on a connection of its own; an empty
	// binding leaves that call out.
	exchange := func(t *testing.T, v *bindingRecorder, prove, accept []byte) {
		t.Helper()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if len(prove) != 0 {
			if _, err := v.Prove(ctx, prove); err != nil {
				t.Fatalf("Prove: %v", err)
			}
		}
		if len(accept) != 0 {
			chain := []*x509.Certificate{{Raw: []byte("leaf")}}
			if err := v.Verify(ctx, chain, accept, ed25519.Sign(key, accept)); err != nil {
				t.Fatalf("Verify: %v", err)
			}
		}
	}
	for _, tc := range []struct {
		name          string
		onPeer        bool // the second connection is one of the peer's
		prove, accept []byte
		want          bool
	}{
		{name: "own bindings", prove: other, want: true},
		{name: "the pair on the host", prove: dialer, accept: acceptor},
		{name: "the pair on the peer", onPeer: true, prove: acceptor, accept: dialer},
		{name: "the proved binding only", prove: dialer},
		{name: "the accepted binding only", accept: acceptor},
		{name: "the accepted binding proved over", prove: acceptor},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host, peer := newBindingRecorder(key), newBindingRecorder(key)
			exchange(t, host, dialer, acceptor)
			exchange(t, peer, acceptor, dialer)
			if _, _, ok := host.provedConnection(peer); !ok {
				t.Fatal("the two ends of the only connection were not matched")
			}
			second := host
			if tc.onPeer {
				second = peer
			}
			exchange(t, second, tc.prove, tc.accept)
			if _, _, ok := host.provedConnection(peer); ok != tc.want {
				t.Fatalf("matched the ends = %v after a second connection, want %v", ok, tc.want)
			}
		})
	}
}

// TestReloadMTLS_NextConnectionProvesAgain: a proof belongs to one
// connection. After a host reloads a new certificate, a peer it never met and
// a peer it was already connected to each run the exchange with it under that
// certificate, over bindings no earlier connection had; nothing is refused.
// The known peer connects again because its host restarts: a live connection
// outlasts a reload.
func TestReloadMTLS_NextConnectionProvesAgain(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	hooks := make([]*bindingRecorder, 3)
	events := make([]*pvEvents, 3)
	configs := make([]config.HostConfig, 3)
	hosts := make([]*Host, 3)
	for i := range hosts {
		hooks[i] = newBindingRecorder(key)
		events[i] = &pvEvents{}
		configs[i] = pvHostConfig(t, leaves[i], events[i].listener())
		h, err := NewHost(configs[i], WithoutEncryption(), WithPeerVerifier(hooks[i]))
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		t.Cleanup(func() { h.Close() })
		hosts[i] = h
	}

	// ownBindings fails when two connections of the host of hook share a binding.
	ownBindings := func(name string, hook *bindingRecorder) {
		t.Helper()
		if sharesBinding(hook.recorded()) {
			t.Fatalf("two connections of %s share a binding", name)
		}
	}

	startAuthenticatedPair(t, 1, hosts[0], hosts[1])
	waitPairLeader(t, 1, hosts[0], hosts[1])
	ownBindings("host 0", hooks[0])
	ownBindings("the original peer", hooks[1])
	before := append(hooks[0].proved(), hooks[1].proved()...)
	if len(hooks[0].proved()) == 0 {
		t.Fatal("host 0 made no proof for its first peer")
	}
	renewed := ca.Reissue(t, leaves[0])
	second := leafDER(t, renewed)
	if bytes.Equal(leafDER(t, leaves[0]), second) {
		t.Fatal("fixture: the reissued certificate is the first one")
	}
	if err := hosts[0].ReloadMTLS(renewed); err != nil {
		t.Fatalf("ReloadMTLS: %v", err)
	}

	// wantProved fails unless host 0 and the host of hook accepted a proof of
	// each other on one connection made after the reload. peer is that host's
	// certificate.
	wantProved := func(name string, hook *bindingRecorder, peer []byte) {
		t.Helper()
		var byPeer, byHost acceptedProof
		shared := func() bool {
			return sharesBinding(hooks[0].recorded()) || sharesBinding(hook.recorded())
		}
		matched := false
		waitUntil(20*time.Second, func() bool {
			byHost, byPeer, matched = hooks[0].provedConnection(hook)
			return matched || shared()
		})
		if shared() {
			t.Fatalf("two connections of host 0 or of the %s peer share a binding", name)
		}
		if !matched {
			t.Fatalf("host 0 and the %s peer did not accept a proof of each other on one connection after the reload", name)
		}
		for _, old := range before {
			if bytes.Equal(byPeer.binding, old) || bytes.Equal(byHost.binding, old) {
				t.Fatalf("a proof for the %s peer is over a binding of an earlier connection", name)
			}
		}
		if !bytes.Equal(byHost.leaf, peer) {
			t.Fatalf("host 0 accepted the proof of the %s peer under another certificate", name)
		}
		for _, p := range hook.acceptedProofs() {
			if !bytes.Equal(p.leaf, second) {
				t.Fatalf("host 0 presented another certificate to the %s peer after the reload", name)
			}
		}
	}

	startAuthenticatedPair(t, 2, hosts[0], hosts[2])
	waitPairLeader(t, 2, hosts[0], hosts[2])
	wantProved("new", hooks[2], leafDER(t, leaves[2]))

	// The hook of the restarted host is a new one, so it holds proofs made
	// after the reload only.
	again := newBindingRecorder(key)
	hosts[1] = restartSecondMember(t, 1, configs[1], hosts[0], hosts[1], WithPeerVerifier(again))
	// The first host of the original peer has stopped and starts no more
	// exchanges, so this covers those between the election and the stop.
	ownBindings("the original peer", hooks[1])
	waitPairLeader(t, 1, hosts[0], hosts[1])
	wantProved("known", again, leafDER(t, leaves[1]))

	for i, e := range events {
		if r := snapshotRefusals(e); len(r) != 0 {
			t.Fatalf("host %d refused peers: %v", i, r)
		}
	}
}
