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
	"crypto/tls"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

func init() {
	hostOptionsNeutralToDurability["WithPeerAuthenticator"] =
		"refuses unauthenticated peers; it does not change what a quorum persists"
}

// keyAuthenticator is a hook of the second peer-verification version with the
// standard library only. A request is the role of its sender and a random
// context. An authenticator is a signature, under a key every host shares,
// over the request, the certificate its sender presented and the exporter
// value of the sender's role. It records what each connection it judged used.
type keyAuthenticator struct {
	key ed25519.PrivateKey
	// refuse makes Verify refuse every authenticator.
	refuse bool

	mu       sync.Mutex
	begun    []PeerConnection
	exported [][]byte
	accepted int
}

type keyAuthentication struct {
	a       *keyAuthenticator
	conn    PeerConnection
	request []byte
}

func authenticatorRole(dialer bool) byte {
	if dialer {
		return 'C'
	}
	return 'S'
}

// authenticatorExport is the exporter value of one role on conn, read as
// RFC 9261 section 5.1 says: an empty context and the length of the hash of
// the cipher suite.
func authenticatorExport(conn PeerConnection, dialer bool) ([]byte, error) {
	size := 32
	if conn.TLS.CipherSuite == tls.TLS_AES_256_GCM_SHA384 {
		size = 48
	}
	label := "EXPORTER-server authenticator handshake context"
	if dialer {
		label = "EXPORTER-client authenticator handshake context"
	}
	return conn.TLS.ExportKeyingMaterial(label, nil, size)
}

// authenticatorInput is what an authenticator signs.
func authenticatorInput(request, certificate, exported []byte) []byte {
	var signed []byte
	for _, part := range [][]byte{request, certificate, exported} {
		signed = binary.BigEndian.AppendUint32(signed, uint32(len(part)))
		signed = append(signed, part...)
	}
	return signed
}

func (a *keyAuthenticator) Begin(_ context.Context, conn PeerConnection) (PeerAuthentication, error) {
	exported, err := authenticatorExport(conn, conn.Dialer)
	if err != nil {
		return nil, err
	}
	a.mu.Lock()
	a.begun = append(a.begun, conn)
	a.exported = append(a.exported, exported)
	a.mu.Unlock()
	return &keyAuthentication{a: a, conn: conn}, nil
}

func (p *keyAuthentication) Request(context.Context) ([]byte, error) {
	p.request = make([]byte, 33)
	p.request[0] = authenticatorRole(p.conn.Dialer)
	if _, err := rand.Read(p.request[1:]); err != nil {
		return nil, err
	}
	return p.request, nil
}

func (p *keyAuthentication) Authenticate(_ context.Context, request []byte) ([]byte, error) {
	if len(request) != 33 || request[0] != authenticatorRole(!p.conn.Dialer) {
		return nil, errors.New("not a request of the peer")
	}
	exported, err := authenticatorExport(p.conn, p.conn.Dialer)
	if err != nil {
		return nil, err
	}
	return ed25519.Sign(p.a.key, authenticatorInput(request, p.conn.TLS.LocalCertificate[0], exported)), nil
}

func (p *keyAuthentication) Verify(_ context.Context, authenticator []byte) error {
	if p.a.refuse {
		return errors.New("refused by the test hook")
	}
	exported, err := authenticatorExport(p.conn, !p.conn.Dialer)
	if err != nil {
		return err
	}
	input := authenticatorInput(p.request, p.conn.TLS.VerifiedChains[0][0].Raw, exported)
	if !ed25519.Verify(p.a.key.Public().(ed25519.PublicKey), input, authenticator) {
		return errors.New("the authenticator does not verify under the shared key")
	}
	p.a.mu.Lock()
	p.a.accepted++
	p.a.mu.Unlock()
	return nil
}

// values returns the exporter value of every connection begun so far.
func (a *keyAuthenticator) values() [][]byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([][]byte(nil), a.exported...)
}

func (a *keyAuthenticator) acceptedPeers() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.accepted
}

// newHostRefusedUntouched starts a host with opts on directories that do not
// exist yet, and shows that NewHost refuses it with want and creates neither.
func newHostRefusedUntouched(t *testing.T, want error, disabled bool, opts ...HostOption) {
	t.Helper()
	cfg := pvHostConfig(t, testpki.NewCA(t).Leaves(t, 1)[0], nil)
	root := t.TempDir()
	cfg.WALDir = filepath.Join(root, "wal")
	cfg.NodeHostDir = filepath.Join(root, "host")
	cfg.TransportConfig.TransportDisabled = disabled
	h, err := NewHost(cfg, append([]HostOption{WithoutEncryption()}, opts...)...)
	if h != nil {
		h.Close()
	}
	if !errors.Is(err, want) {
		t.Fatalf("NewHost = %v, want %v", err, want)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("a refused host wrote %v to its data directory", entries)
	}
}

// TestNewHost_NilPeerAuthenticatorRefused: a nil hook, and a nil pointer in
// the interface, would authenticate nobody, so NewHost refuses both before it
// touches the disk.
func TestNewHost_NilPeerAuthenticatorRefused(t *testing.T) {
	var typedNil *keyAuthenticator
	for _, tc := range []struct {
		name string
		hook PeerAuthenticator
	}{
		{"nil", nil},
		{"typed nil", typedNil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newHostRefusedUntouched(t, ErrNilPeerAuthenticator, false, WithPeerAuthenticator(tc.hook))
		})
	}
}

// TestNewHost_PeerAuthenticatorWithoutTransportRefused: a host without a
// transport has no peer to authenticate, whichever way the transport is off.
func TestNewHost_PeerAuthenticatorWithoutTransportRefused(t *testing.T) {
	hook := WithPeerAuthenticator(&keyAuthenticator{})
	t.Run("WithoutTransport", func(t *testing.T) {
		newHostRefusedUntouched(t, ErrPeerAuthenticatorWithoutTransport, false, hook, WithoutTransport())
	})
	t.Run("TransportDisabled", func(t *testing.T) {
		newHostRefusedUntouched(t, ErrPeerAuthenticatorWithoutTransport, true, hook)
	})
}

// TestNewHost_BothPeerHooksRefused: a host runs one version of the exchange,
// so it takes one hook. A nil hook beside the other one is still reported as
// a nil hook.
func TestNewHost_BothPeerHooksRefused(t *testing.T) {
	verifier := WithPeerVerifier(refusingVerifier{})
	authenticator := WithPeerAuthenticator(&keyAuthenticator{})
	for _, tc := range []struct {
		name string
		want error
		opts []HostOption
	}{
		{"verifier first", ErrPeerHookConflict, []HostOption{verifier, authenticator}},
		{"authenticator first", ErrPeerHookConflict, []HostOption{authenticator, verifier}},
		{"without a transport", ErrPeerHookConflict, []HostOption{verifier, authenticator, WithoutTransport()}},
		{"nil verifier", ErrNilPeerVerifier, []HostOption{WithPeerVerifier(nil), authenticator}},
		{"nil authenticator", ErrNilPeerAuthenticator, []HostOption{verifier, WithPeerAuthenticator(nil)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newHostRefusedUntouched(t, tc.want, false, tc.opts...)
		})
	}
}

// startAuthenticatedPair starts shard on hosts a and b and returns once each
// of them runs it.
func startAuthenticatedPair(t *testing.T, shard uint64, a, b *Host) {
	t.Helper()
	members := map[uint64]string{1: a.RaftAddress(), 2: b.RaftAddress()}
	ids := map[uint64]string{1: a.NodeIdentity(), 2: b.NodeIdentity()}
	for i, h := range []*Host{a, b} {
		scfg := testShardConfig(shard, uint64(i+1))
		scfg.MemberIdentities = ids
		if err := h.StartShard(members, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard(shard %d, replica %d): %v", shard, i+1, err)
		}
	}
}

func newAuthenticatorHost(t *testing.T, leaf *config.MTLSConfig, e *pvEvents, a PeerAuthenticator) *Host {
	t.Helper()
	h, err := NewHost(pvHostConfig(t, leaf, e.listener()), WithoutEncryption(), WithPeerAuthenticator(a))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

// TestHost_PeerAuthenticatorFailedEvent: a host whose hook makes good
// authenticators and refuses the peer's reports each refusal through
// OnPeerVerificationFailed, in both directions, with the reason; a refused
// dial also reaches OnConnectionFailed. The peer reports that it was refused,
// and neither host learns a leader.
func TestHost_PeerAuthenticatorFailedEvent(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaves := testpki.NewCA(t).Leaves(t, 2)
	var refuserEvents, peerEvents pvEvents
	refuser := newAuthenticatorHost(t, leaves[0], &refuserEvents, &keyAuthenticator{key: key, refuse: true})
	peer := newAuthenticatorHost(t, leaves[1], &peerEvents, &keyAuthenticator{key: key})
	startAuthenticatedPair(t, 1, refuser, peer)

	if !waitUntil(20*time.Second, func() bool {
		return refuserEvents.saw(PeerVerificationHookRefused, true) &&
			refuserEvents.saw(PeerVerificationHookRefused, false)
	}) {
		t.Fatalf("the refusing host did not report a hook refusal in both directions: %v",
			snapshotRefusals(&refuserEvents))
	}
	if !waitUntil(20*time.Second, func() bool {
		return peerEvents.saw(PeerVerificationRefusedByPeer, false)
	}) {
		t.Fatalf("the refused host did not report that its peer refused it: %v", snapshotRefusals(&peerEvents))
	}
	for i, h := range []*Host{refuser, peer} {
		if info, err := h.ShardInfo(1); err == nil && info.LeaderID != 0 {
			t.Fatalf("host %d knows leader %d across a refused peer", i+1, info.LeaderID)
		}
	}
}

// TestReloadMTLS_NextConnectionAuthenticatesAgain: an authentication belongs
// to one connection. A connection made after ReloadMTLS runs the exchange
// again, on exporter values no earlier connection had, and its pair elects.
func TestReloadMTLS_NextConnectionAuthenticatesAgain(t *testing.T) {
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaves := testpki.NewCA(t).Leaves(t, 3)
	hooks := make([]*keyAuthenticator, 3)
	events := make([]*pvEvents, 3)
	hosts := make([]*Host, 3)
	for i := range hosts {
		hooks[i] = &keyAuthenticator{key: key}
		events[i] = &pvEvents{}
		hosts[i] = newAuthenticatorHost(t, leaves[i], events[i], hooks[i])
	}
	elect := func(shard uint64, a, b int) {
		t.Helper()
		startAuthenticatedPair(t, shard, hosts[a], hosts[b])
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

	elect(1, 0, 1)
	before := hooks[0].values()
	if len(before) == 0 {
		t.Fatal("host 0 authenticated no connection to its first peer")
	}
	if err := hosts[0].ReloadMTLS(leaves[0]); err != nil {
		t.Fatalf("ReloadMTLS: %v", err)
	}
	elect(2, 0, 2)

	after := hooks[0].values()[len(before):]
	if len(after) == 0 {
		t.Fatal("host 0 authenticated no connection made after the reload")
	}
	for _, value := range after {
		for _, old := range before {
			if bytes.Equal(value, old) {
				t.Fatal("a connection after the reload has the exporter value of an earlier one")
			}
		}
	}
	if hooks[2].acceptedPeers() == 0 {
		t.Fatal("the new peer never accepted host 0")
	}
	for i, e := range events {
		if r := snapshotRefusals(e); len(r) != 0 {
			t.Fatalf("host %d refused peers: %v", i, r)
		}
	}
}
