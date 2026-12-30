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

package transport

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// ---------------------------------------------------------------------------
// CloseMember: one member's connections close in both directions, matched by
// the node identity they presented. Every test runs real transports over
// loopback with the production TLS configuration and a peer-verification hook;
// each member has its own leaf, so its own identity, from one CA.
// ---------------------------------------------------------------------------

// memberVerifier is a peer-verification hook whose members share one ed25519
// key. It counts Verify calls, refuses the identities in refused, and, while a
// hold is armed, parks each Verify call until the hold is released.
type memberVerifier struct {
	key      ed25519.PrivateKey
	verifies atomic.Int32

	mu      sync.Mutex
	refused map[string]bool
	hold    chan struct{}
	entered chan string
}

func (v *memberVerifier) Prove(_ context.Context, binding []byte) ([]byte, error) {
	return ed25519.Sign(v.key, binding), nil
}

func (v *memberVerifier) Verify(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error {
	v.verifies.Add(1)
	id := ""
	if len(chain) > 0 {
		id = NodeIdentityFromCertificate(chain[0])
	}
	v.mu.Lock()
	hold, entered, refused := v.hold, v.entered, v.refused[id]
	v.mu.Unlock()
	if hold != nil {
		select {
		case entered <- id:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-hold:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if refused {
		return errors.New("test hook: identity refused")
	}
	if !ed25519.Verify(v.key.Public().(ed25519.PublicKey), binding, proof) {
		return errors.New("test hook: proof does not verify")
	}
	return nil
}

// holdVerify parks the next Verify call: entered receives the identity it
// judges once it is parked, and release lets it, and any later one, go on.
func (v *memberVerifier) holdVerify(t *testing.T) (entered <-chan string, release func()) {
	t.Helper()
	hold, in := make(chan struct{}), make(chan string, 1)
	v.mu.Lock()
	v.hold, v.entered = hold, in
	v.mu.Unlock()
	var once sync.Once
	release = func() {
		once.Do(func() {
			v.mu.Lock()
			v.hold, v.entered = nil, nil
			v.mu.Unlock()
			close(hold)
		})
	}
	t.Cleanup(release)
	return in, release
}

func (v *memberVerifier) refuse(id string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.refused == nil {
		v.refused = map[string]bool{}
	}
	v.refused[id] = true
}

// member is one transport with its own leaf and identity. Replica i+1 of
// shard 1 is member i in every member's registry.
type member struct {
	*peerNode
	id   string
	hook *memberVerifier
}

func newMembers(t *testing.T, n int) []*member {
	t.Helper()
	ca := newReloadCA(t, "member-close CA")
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	members := make([]*member, n)
	for i := range members {
		mtls := mtlsFor(t, ca, newReloadKey(t), int64(i+2), ca)
		hook := &memberVerifier{key: key}
		members[i] = &member{peerNode: newPeerNode(t, mtls, hook), id: identityOfMTLS(t, mtls), hook: hook}
	}
	for i, m := range members {
		for j, p := range members {
			if i != j {
				m.reg.Register(1, uint64(j+1), p.addr())
			}
		}
	}
	return members
}

func identityOfMTLS(t *testing.T, m *MTLSConfig) string {
	t.Helper()
	block, _ := pem.Decode(m.Cert)
	if block == nil {
		t.Fatal("leaf PEM does not decode")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return NodeIdentityFromCertificate(leaf)
}

// dial pools an outbound from m to p and returns it.
func (m *member) dial(t *testing.T, p *member) *quic.Conn {
	t.Helper()
	conn, err := m.tr.getConnection(p.addr(), "")
	if err != nil {
		t.Fatalf("dial %s: %v", p.addr(), err)
	}
	return conn
}

func (m *member) pooledTo(p *member) *quic.Conn {
	m.tr.connMu.RLock()
	defer m.tr.connMu.RUnlock()
	return m.tr.conns[p.addr()]
}

func (m *member) inboundFrom(p *member) []*quic.Conn {
	var conns []*quic.Conn
	m.tr.inboundConns.Range(func(k, _ any) bool {
		if conn := k.(*quic.Conn); peerNodeIdentity(conn) == p.id {
			conns = append(conns, conn)
		}
		return true
	})
	return conns
}

// awaitInbound waits until m holds exactly one live inbound from p and
// returns it.
func (m *member) awaitInbound(t *testing.T, p *member) *quic.Conn {
	t.Helper()
	var conn *quic.Conn
	awaitMember(t, "an inbound connection to be published", func() bool {
		conns := m.inboundFrom(p)
		if len(conns) == 1 && conns[0].Context().Err() == nil {
			conn = conns[0]
			return true
		}
		return false
	})
	return conn
}

func (m *member) messagesFrom(from uint64) int {
	m.h.mu.Lock()
	defer m.h.mu.Unlock()
	n := 0
	for _, b := range m.h.batches {
		for _, msg := range b.Requests {
			if msg.From == from {
				n++
			}
		}
	}
	return n
}

// delivers sends one message from replica from on m to replica to on p and
// waits for p to receive it.
func (m *member) delivers(t *testing.T, p *member, from, to uint64) {
	t.Helper()
	before := p.messagesFrom(from)
	m.replicate(from, to)
	awaitMember(t, "a message to be delivered", func() bool { return p.messagesFrom(from) > before })
}

// ownedStreams counts the pooled streams conn owns.
func ownedStreams(tr *QUICTransport, conn *quic.Conn) int {
	n := 0
	for i := range tr.streamShards {
		shard := &tr.streamShards[i]
		shard.mu.Lock()
		for _, owner := range shard.owners {
			if owner == conn {
				n++
			}
		}
		shard.mu.Unlock()
	}
	return n
}

// awaitMember polls cond until it holds or the test deadline passes.
func awaitMember(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(peerProofTestDeadline)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// wantClosedWith waits for conn to close and checks it carries
// QUICErrMemberClosed and the redacted reason, sent by the peer when remote
// is set and by this end otherwise.
func wantClosedWith(t *testing.T, what string, conn *quic.Conn, remote bool) {
	t.Helper()
	select {
	case <-conn.Context().Done():
	case <-time.After(peerProofTestDeadline):
		t.Fatalf("%s: not closed", what)
	}
	var appErr *quic.ApplicationError
	cause := context.Cause(conn.Context())
	if !errors.As(cause, &appErr) || appErr.Remote != remote ||
		appErr.ErrorCode != QUICErrMemberClosed || appErr.ErrorMessage != closeReasonRedacted {
		t.Fatalf("%s: closed with %v, want 0x%x %q (remote %v)", what, cause, QUICErrMemberClosed, closeReasonRedacted, remote)
	}
}

func wantOpen(t *testing.T, what string, conn *quic.Conn) {
	t.Helper()
	if conn == nil || conn.Context().Err() != nil {
		t.Fatalf("%s: not open", what)
	}
}

// TestCloseMember_ClosesBothDirectionsOnly: of three members, the call on A
// closes the outbound and the inbound connection with B, with 0xB and the
// empty reason on B's halves too; A's connections with C stay the same and
// carry messages both ways.
func TestCloseMember_ClosesBothDirectionsOnly(t *testing.T) {
	ms := newMembers(t, 3)
	a, b, c := ms[0], ms[1], ms[2]
	// Two rounds of messages with C first: the first message each way
	// teaches the receiver the sender's incarnation, which drains an
	// outbound dialed before it was known (evictStaleOutboundOnRecv). After
	// the second round both of C's connections with A are settled.
	for range 2 {
		a.delivers(t, c, 1, 3)
		c.delivers(t, a, 3, 1)
	}
	ac, ca := a.pooledTo(c), c.pooledTo(a)
	aFromC := a.awaitInbound(t, c)
	ab, ba := a.dial(t, b), b.dial(t, a)
	aFromB, bFromA := a.awaitInbound(t, b), b.awaitInbound(t, a)

	if got := a.tr.CloseMember(b.id); got != 2 {
		t.Fatalf("CloseMember closed %d connections, want 2", got)
	}
	wantClosedWith(t, "A's outbound to B", ab, false)
	wantClosedWith(t, "A's inbound from B", aFromB, false)
	wantClosedWith(t, "B's outbound to A", ba, true)
	wantClosedWith(t, "B's inbound from A", bFromA, true)
	if a.pooledTo(b) != nil {
		t.Fatal("the outbound to B is still pooled")
	}

	if a.pooledTo(c) != ac || c.pooledTo(a) != ca {
		t.Fatal("a connection with C was replaced")
	}
	wantOpen(t, "A's outbound to C", ac)
	wantOpen(t, "C's outbound to A", ca)
	wantOpen(t, "A's inbound from C", aFromC)
	a.delivers(t, c, 1, 3)
	c.delivers(t, a, 3, 1)
	if a.pooledTo(c) != ac || c.pooledTo(a) != ca {
		t.Fatal("sending to C dialed a new connection")
	}
}

// TestCloseMember_CoLocatedPeerIsClosed: B's leaf names the same loopback host
// as A's, so CloseTarget's inbound half skips it; CloseMember closes it.
func TestCloseMember_CoLocatedPeerIsClosed(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	ba := b.dial(t, a)
	aFromB := a.awaitInbound(t, b)

	if got := a.tr.closeInboundFromPeer(b.addr()); got != 0 {
		t.Fatalf("closeInboundFromPeer closed %d connections of a co-located peer, want 0", got)
	}
	wantOpen(t, "A's inbound from B after closeInboundFromPeer", aFromB)
	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	wantClosedWith(t, "A's inbound from B", aFromB, false)
	wantClosedWith(t, "B's outbound to A", ba, true)
}

// TestCloseMember_NotVetoedBySnapshotInFlight: with a snapshot transfer in
// flight on A, CloseTarget defers and CloseMember closes.
func TestCloseMember_NotVetoedBySnapshotInFlight(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	ab := a.dial(t, b)
	if !a.tr.snapshotTracker.TryAdd() {
		t.Fatal("snapshot tracker refused a slot")
	}
	defer a.tr.snapshotTracker.Done()

	if a.tr.CloseTarget(b.addr()) {
		t.Fatal("CloseTarget closed with a snapshot in flight")
	}
	wantOpen(t, "A's outbound to B after CloseTarget", ab)
	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections with a snapshot in flight, want 1", got)
	}
	wantClosedWith(t, "A's outbound to B", ab, false)
}

// TestCloseMember_KeepsMemberState: the send queue, peer incarnation and
// remembered refusals for B survive; the pooled streams of the closed
// connection are gone; the next send dials and delivers.
func TestCloseMember_KeepsMemberState(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	target := b.addr()
	a.delivers(t, b, 1, 2)
	ab := a.pooledTo(b)
	wantOpen(t, "A's outbound to B", ab)
	if ownedStreams(a.tr, ab) == 0 {
		t.Fatal("no pooled stream is owned by the outbound to B")
	}

	a.tr.sendQueuesMu.RLock()
	queue := a.tr.sendQueues[target]
	a.tr.sendQueuesMu.RUnlock()
	if queue == nil {
		t.Fatal("no send queue for B")
	}
	incarnation := &peerIncarnation{epoch: 7, lastSeen: time.Now()}
	a.tr.peerEpochMu.Lock()
	a.tr.peerEpoch[target] = incarnation
	a.tr.peerEpochMu.Unlock()
	refusalKey := dialRefusalKey{target: target, want: c64("ab")}
	a.tr.dialRefusals.Store(refusalKey, dialRefusal{at: time.Now(), err: &DialError{Target: target, Err: &DialIdentityError{}}})

	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	wantClosedWith(t, "A's outbound to B", ab, false)
	if n := ownedStreams(a.tr, ab); n != 0 {
		t.Fatalf("%d pooled streams of the closed connection remain", n)
	}
	a.tr.connMu.RLock()
	_, epochKept := a.tr.connEpoch[target]
	a.tr.connMu.RUnlock()
	if epochKept {
		t.Fatal("the pooled entry's epoch stayed after the close")
	}
	a.tr.sendQueuesMu.RLock()
	sameQueue := a.tr.sendQueues[target] == queue
	a.tr.sendQueuesMu.RUnlock()
	if !sameQueue || queue.closed.Load() {
		t.Fatal("the send queue for B was retired")
	}
	a.tr.peerEpochMu.Lock()
	sameIncarnation := a.tr.peerEpoch[target] == incarnation
	a.tr.peerEpochMu.Unlock()
	if !sameIncarnation {
		t.Fatal("the peer incarnation record for B was forgotten")
	}
	if _, kept := a.tr.dialRefusals.Load(refusalKey); !kept {
		t.Fatal("the remembered dial refusal for B was forgotten")
	}

	a.delivers(t, b, 1, 2)
	if next := a.pooledTo(b); next == nil || next == ab {
		t.Fatal("the next send did not dial a new connection")
	}
}

// c64 returns a node identity made of the hex digit pattern p repeated.
func c64(p string) string {
	id := "spki:"
	for len(id) < len("spki:")+64 {
		id += p
	}
	return id[:len("spki:")+64]
}

// TestCloseMember_DialInProofExchangeIsNotPooled: a dial of A's held inside
// A's Verify when the call runs is closed, never pooled, and fails with an
// error that is not a remembered refusal.
func TestCloseMember_DialInProofExchangeIsNotPooled(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	entered, release := a.hook.holdVerify(t)
	errc := make(chan error, 1)
	go func() {
		_, err := a.tr.getConnection(b.addr(), "")
		errc <- err
	}()
	if id := <-entered; id != b.id {
		t.Fatalf("held Verify judges %q, want B %q", id, b.id)
	}
	a.tr.connMu.RLock()
	var held *quic.Conn
	for conn, presented := range a.tr.pending {
		if presented == b.id {
			held = conn
		}
	}
	a.tr.connMu.RUnlock()
	if held == nil {
		t.Fatal("the dial in its proof exchange is not pending")
	}

	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	wantClosedWith(t, "the held dial", held, false)
	release()
	err := <-errc
	if !errors.Is(err, errMemberClosed) {
		t.Fatalf("held dial returned %v, want errMemberClosed", err)
	}
	if isRememberedDialRefusal(err) {
		t.Fatalf("held dial returned a refusal: %v", err)
	}
	if _, remembered := a.tr.dialRefusals.Load(dialRefusalKey{target: b.addr()}); remembered {
		t.Fatal("the swept dial was remembered as a refusal")
	}
	a.tr.connMu.RLock()
	pooled, pending := a.tr.conns[b.addr()], len(a.tr.pending)
	a.tr.connMu.RUnlock()
	if pooled != nil || pending != 0 {
		t.Fatalf("after the sweep: pooled %v, %d pending; want neither", pooled != nil, pending)
	}
	if n := ownedStreams(a.tr, held); n != 0 {
		t.Fatalf("%d streams pooled on the swept dial", n)
	}
	// Not remembered: the next dial runs at once and passes.
	if next := a.dial(t, b); next == held {
		t.Fatal("the next dial returned the swept connection")
	}
}

// TestCloseMember_InboundInProofExchangeIsClosed: B's dial, held inside A's
// Verify on the accept side when the call runs, is closed by the call and no
// stream of it is served.
func TestCloseMember_InboundInProofExchangeIsClosed(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	entered, release := a.hook.holdVerify(t)
	errc := make(chan error, 1)
	go func() {
		_, err := b.tr.getConnection(a.addr(), "")
		errc <- err
	}()
	if id := <-entered; id != b.id {
		t.Fatalf("held Verify judges %q, want B %q", id, b.id)
	}
	held := a.inboundFrom(b)
	if len(held) != 1 {
		t.Fatalf("A holds %d inbound connections from B in their exchange, want 1", len(held))
	}
	refusalsBefore := a.tr.PeerRefusals()

	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	wantClosedWith(t, "A's inbound in its exchange", held[0], false)
	release()
	if err := <-errc; err == nil {
		t.Fatal("B's dial passed over a connection A closed in its exchange")
	}
	if n := a.messagesFrom(2); n != 0 {
		t.Fatalf("A served %d messages from B", n)
	}
	awaitMember(t, "the closed inbound to be unpublished", func() bool { return len(a.inboundFrom(b)) == 0 })
	// The handler has returned, so its exchange has settled: the call, not
	// the proof, ended the connection, and A reports no refusal of B.
	if got := a.tr.PeerRefusals(); got != refusalsBefore {
		t.Fatalf("PeerRefusals moved from %d to %d over a connection the call closed", refusalsBefore, got)
	}
	if errs := a.refusals(); len(errs) != 0 {
		t.Fatalf("OnPeerRefused called for a connection the call closed: %v", errs)
	}
	// The narrow order no hook can force: the exchange judged the
	// connection refused, and the call closed it before the refusal's own
	// close. The call's close stands, and the refusal is not reported.
	a.tr.refuseInboundPeer(held[0], errors.New("test: refused after the call closed the connection"))
	if got := a.tr.PeerRefusals(); got != refusalsBefore {
		t.Fatalf("PeerRefusals moved from %d to %d after the call closed the connection", refusalsBefore, got)
	}
	if errs := a.refusals(); len(errs) != 0 {
		t.Fatalf("OnPeerRefused called after the call closed the connection: %v", errs)
	}
	wantClosedWith(t, "A's inbound after the late refusal", held[0], false)
}

// TestCloseMember_DrainingConnectionIsClosed: an outbound of A's draining
// after a newer incarnation of B was seen is closed by the call, once.
func TestCloseMember_DrainingConnectionIsClosed(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	ab := a.dial(t, b)
	// Drained by hand, as drainOutbound does but without its grace timer,
	// so the drain stays open for the whole test however slow it runs and
	// only the call can close the connection.
	a.tr.connMu.Lock()
	if a.tr.conns[b.addr()] != ab {
		a.tr.connMu.Unlock()
		t.Fatal("the outbound is not pooled")
	}
	delete(a.tr.connPeer, ab)
	delete(a.tr.conns, b.addr())
	delete(a.tr.connEpoch, b.addr())
	a.tr.draining[ab] = b.addr()
	a.tr.connMu.Unlock()

	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	// Closed by the call, not by the drain timer's QUICErrShutdown.
	wantClosedWith(t, "the draining outbound", ab, false)
	a.tr.connMu.RLock()
	left := len(a.tr.draining)
	a.tr.connMu.RUnlock()
	if left != 0 {
		t.Fatalf("%d connections still draining", left)
	}
	// A second call finds nothing: the close obligation was taken once.
	if got := a.tr.CloseMember(b.id); got != 0 {
		t.Fatalf("a second CloseMember closed %d connections, want 0", got)
	}
}

// TestCloseMember_NextDialRunsProofAgain: after the call both members' hooks
// verify again on reconnect; once A's hook refuses B, neither direction holds
// a connection after the call, while C is unaffected.
func TestCloseMember_NextDialRunsProofAgain(t *testing.T) {
	ms := newMembers(t, 3)
	a, b, c := ms[0], ms[1], ms[2]
	a.dial(t, b)
	ba := b.dial(t, a)
	a.awaitInbound(t, b)
	ac := a.dial(t, c)
	aVerifies, bVerifies := a.hook.verifies.Load(), b.hook.verifies.Load()

	a.tr.CloseMember(b.id)
	wantClosedWith(t, "B's outbound to A", ba, true)
	a.dial(t, b)
	b.dial(t, a)
	if a.hook.verifies.Load() < aVerifies+2 || b.hook.verifies.Load() < bVerifies+2 {
		t.Fatalf("verifies after reconnect: A %d -> %d, B %d -> %d; want each up by 2",
			aVerifies, a.hook.verifies.Load(), bVerifies, b.hook.verifies.Load())
	}

	a.hook.refuse(b.id)
	ba = b.pooledTo(a)
	a.awaitInbound(t, b)
	a.tr.CloseMember(b.id)
	wantClosedWith(t, "B's outbound to A after the refusal", ba, true)
	if _, err := a.tr.getConnection(b.addr(), ""); err == nil {
		t.Fatal("A dialed B its hook refuses")
	}
	if _, err := b.tr.getConnection(a.addr(), ""); err == nil {
		t.Fatal("B dialed A whose hook refuses it")
	}
	awaitMember(t, "A's refused inbound from B to be unpublished", func() bool { return len(a.inboundFrom(b)) == 0 })
	if a.pooledTo(b) != nil || b.pooledTo(a) != nil {
		t.Fatal("a connection between A and B is pooled after the refusal")
	}
	if a.pooledTo(c) != ac {
		t.Fatal("A's connection to C was replaced")
	}
	wantOpen(t, "A's outbound to C", ac)
	a.delivers(t, c, 1, 3)
}

// TestCloseMember_ReconnectIsFullHandshake: after CloseMember the member's
// next connection, in either direction, is a full TLS handshake with no early
// data on both of its halves, though both connections before it completed a
// handshake and a proof exchange, which leaves time for any ticket to arrive.
func TestCloseMember_ReconnectIsFullHandshake(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	ab := a.dial(t, b)
	b.awaitInbound(t, a)
	ba := b.dial(t, a)
	a.awaitInbound(t, b)

	a.tr.CloseMember(b.id)
	wantClosedWith(t, "B's outbound to A", ba, true)
	wantClosedWith(t, "A's outbound to B", ab, false)
	halves := map[string]*quic.Conn{
		"A's new outbound to B":  a.dial(t, b),
		"B's new inbound from A": b.awaitInbound(t, a),
		"B's new outbound to A":  b.dial(t, a),
		"A's new inbound from B": a.awaitInbound(t, b),
	}
	for what, conn := range halves {
		if conn == ab || conn == ba {
			t.Fatalf("%s: the connection CloseMember closed is still in use", what)
		}
		cs := conn.ConnectionState()
		if cs.TLS.DidResume {
			t.Errorf("%s: the TLS session was resumed", what)
		}
		if cs.Used0RTT {
			t.Errorf("%s: the connection used early data", what)
		}
	}
}

// TestCloseMember_UnknownIdentityIsNoOp: an identity no connection presents,
// or none at all, closes nothing.
func TestCloseMember_UnknownIdentityIsNoOp(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	ab := a.dial(t, b)
	ba := b.dial(t, a)
	aFromB := a.awaitInbound(t, b)

	for _, id := range []string{c64("0f"), ""} {
		if got := a.tr.CloseMember(id); got != 0 {
			t.Fatalf("CloseMember(%q) closed %d connections, want 0", id, got)
		}
	}
	if a.pooledTo(b) != ab {
		t.Fatal("the outbound to B was replaced")
	}
	wantOpen(t, "A's outbound to B", ab)
	wantOpen(t, "A's inbound from B", aFromB)
	wantOpen(t, "B's outbound to A", ba)
	a.delivers(t, b, 1, 2)
}

// TestCloseMember_ClosedConnectionIsNotCountedAgain: an inbound connection
// the call closed stays published until its stream handlers return. A second
// call made while one is held finds it closed and counts nothing.
func TestCloseMember_ClosedConnectionIsNotCountedAgain(t *testing.T) {
	h2 := newGatedHandler()
	t1, t2, cleanup := transportPairWith(t, 42, newTestHandler(), h2)
	defer cleanup()
	// Deferred after cleanup, so it runs first: the parked handler is
	// released and the transport stop does not block on it.
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(h2.release) })

	target := t2.Addr().String()
	if _, err := t1.getConnection(target, ""); err != nil {
		t.Fatalf("getConnection: %v", err)
	}
	t1.sendBatch(target, []proto.Message{{Type: proto.RequestVote, ShardID: 1, From: 1, To: 2, Term: 1}})
	select {
	case <-h2.entered:
	case <-time.After(peerProofTestDeadline):
		t.Fatal("the vote never reached the receiver's handler")
	}
	var inbound *quic.Conn
	t2.inboundConns.Range(func(k, _ any) bool {
		inbound = k.(*quic.Conn)
		return false
	})
	if inbound == nil {
		t.Fatal("the receiver holds no inbound connection")
	}
	id := peerNodeIdentity(inbound)

	if got := t2.CloseMember(id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	wantClosedWith(t, "the inbound with a held stream handler", inbound, false)
	if _, published := t2.inboundConns.Load(inbound); !published {
		t.Fatal("the closed inbound was unpublished while its stream handler is held")
	}
	if got := t2.CloseMember(id); got != 0 {
		t.Fatalf("a second CloseMember counted %d connections, want 0", got)
	}
}

// TestCloseMember_OverlappingCallsCountOnce: two calls that overlap on one
// inbound connection count it once between them. The overlap cannot be forced
// from outside, so both calls start from one barrier, over a bounded number of
// fresh connections.
func TestCloseMember_OverlappingCallsCountOnce(t *testing.T) {
	const rounds = 25
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	for round := range rounds {
		// Only B dials, so the inbound is A's one connection with B.
		ba := b.dial(t, a)
		inbound := a.awaitInbound(t, b)

		start := make(chan struct{})
		counts := make(chan int, 2)
		for range 2 {
			go func() {
				<-start
				counts <- a.tr.CloseMember(b.id)
			}()
		}
		close(start)
		total := 0
		for range 2 {
			select {
			case n := <-counts:
				total += n
			case <-time.After(peerProofTestDeadline):
				t.Fatalf("round %d: an overlapping CloseMember did not return", round)
			}
		}
		if total != 1 {
			t.Fatalf("round %d: two overlapping CloseMember calls counted %d connections, want 1", round, total)
		}
		wantClosedWith(t, "A's inbound from B", inbound, false)
		wantClosedWith(t, "B's outbound to A", ba, true)
	}
}

// TestCloseMember_SweptDialIsNotARefusal: a dial whose dialer waits for the
// remote proof frame when the call runs on the dialer fails with
// errMemberClosed, is not remembered as a refusal, and is not counted as one.
func TestCloseMember_SweptDialIsNotARefusal(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	// B judges A's inbound and holds there, so A waits for B's proof frame.
	entered, release := b.hook.holdVerify(t)
	errc := make(chan error, 1)
	go func() {
		_, err := a.tr.getConnection(b.addr(), "")
		errc <- err
	}()
	select {
	case id := <-entered:
		if id != a.id {
			t.Fatalf("held Verify judges %q, want A %q", id, a.id)
		}
	case <-time.After(peerProofTestDeadline):
		t.Fatal("B never started judging A's dial")
	}
	refusalsBefore := a.tr.PeerRefusals()

	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	var err error
	select {
	case err = <-errc:
	case <-time.After(peerProofTestDeadline):
		t.Fatal("the swept dial did not return")
	}
	release()
	if !errors.Is(err, errMemberClosed) {
		t.Fatalf("swept dial returned %v, want errMemberClosed", err)
	}
	if isRememberedDialRefusal(err) {
		t.Fatalf("swept dial returned a refusal: %v", err)
	}
	if _, remembered := a.tr.dialRefusals.Load(dialRefusalKey{target: b.addr()}); remembered {
		t.Fatal("the swept dial was remembered as a refusal")
	}
	if got := a.tr.PeerRefusals(); got != refusalsBefore {
		t.Fatalf("PeerRefusals moved from %d to %d over a swept dial", refusalsBefore, got)
	}
}

// TestCloseMember_SweptDialReturnsWithoutTheHook verifies that a dial swept by
// CloseMember while this side's own Verify hook is still running returns at
// once with errMemberClosed, not when the hook or DialTimeout ends, and that
// it is not taken for a refusal. The hook is released only afterwards.
func TestCloseMember_SweptDialReturnsWithoutTheHook(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	// Far past the wait below, so only the sweep can end the dial in time.
	a.tr.cfg.DialTimeout = 4 * peerProofTestDeadline
	entered, release := a.hook.holdVerify(t)
	errc := make(chan error, 1)
	go func() {
		_, err := a.tr.getConnection(b.addr(), "")
		errc <- err
	}()
	select {
	case id := <-entered:
		if id != b.id {
			t.Fatalf("held Verify judges %q, want B %q", id, b.id)
		}
	case <-time.After(peerProofTestDeadline):
		t.Fatal("A never started judging its dial to B")
	}
	refusalsBefore := a.tr.PeerRefusals()

	if got := a.tr.CloseMember(b.id); got != 1 {
		t.Fatalf("CloseMember closed %d connections, want 1", got)
	}
	var err error
	select {
	case err = <-errc:
	case <-time.After(peerProofTestDeadline):
		t.Fatal("the swept dial waited on the held Verify hook")
	}
	if !errors.Is(err, errMemberClosed) {
		t.Fatalf("swept dial returned %v, want errMemberClosed", err)
	}
	if isRememberedDialRefusal(err) {
		t.Fatalf("swept dial returned a refusal: %v", err)
	}
	if _, remembered := a.tr.dialRefusals.Load(dialRefusalKey{target: b.addr()}); remembered {
		t.Fatal("the swept dial was remembered as a refusal")
	}
	if got := a.tr.PeerRefusals(); got != refusalsBefore {
		t.Fatalf("PeerRefusals moved from %d to %d over a swept dial", refusalsBefore, got)
	}
	release()
	a.dial(t, b)
}

// TestGetStream_ConnectionClosedByCloseMemberBeforeInsert verifies that a
// stream getStream opened on a connection CloseMember unpooled before the
// insert is not pooled on that connection: the send retries once on a fresh
// pooled connection and succeeds.
func TestGetStream_ConnectionClosedByCloseMemberBeforeInsert(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	a.dial(t, b)
	var openedOn *quic.Conn
	var once sync.Once
	a.tr.beforeStreamInsert = func() {
		once.Do(func() {
			openedOn = a.pooledTo(b)
			if got := a.tr.CloseMember(b.id); got != 1 {
				t.Errorf("CloseMember closed %d connections, want 1", got)
			}
		})
	}
	defer func() { a.tr.beforeStreamInsert = nil }()

	stream, err := a.tr.getStream(b.addr(), 1, false, "")
	if err != nil {
		t.Fatalf("getStream: %v", err)
	}
	if openedOn == nil {
		t.Fatal("the stream insert seam never ran")
	}
	if n := ownedStreams(a.tr, openedOn); n != 0 {
		t.Fatalf("%d streams pooled on the connection CloseMember closed", n)
	}
	current := a.pooledTo(b)
	if current == nil || current == openedOn {
		t.Fatalf("pooled connection after the retry: %v, want a fresh one", current)
	}
	idx := a.tr.streamIndexFor(1, false)
	shard := &a.tr.streamShards[idx&(streamShardCount-1)]
	shard.mu.Lock()
	pooled, owner := shard.streams[streamKey{target: b.addr(), idx: idx}], shard.owners[streamKey{target: b.addr(), idx: idx}]
	shard.mu.Unlock()
	if pooled != stream || owner != current {
		t.Fatalf("pooled stream is the returned one: %v, owned by the pooled connection: %v; want both", pooled == stream, owner == current)
	}
}

// TestRetryStreamOnFreshConn_UnpooledEntryIsReplaced: a stream already at the
// key on a connection that has left the pool (its peer entry deleted, its
// streams not yet evicted) is replaced by the retry, not judged by identity:
// the send succeeds on the pooled connection.
func TestRetryStreamOnFreshConn_UnpooledEntryIsReplaced(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	target := b.addr()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c0 := a.dial(t, b)
	staleStream, err := c0.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream on C0: %v", err)
	}
	a.tr.removeConnection(target, c0)
	c1 := a.dial(t, b)
	if c1 == c0 {
		t.Fatal("second dial returned the unpooled connection")
	}
	s1, err := c1.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream on C1: %v", err)
	}
	a.tr.removeConnection(target, c1)

	idx := a.tr.streamIndexFor(1, false)
	shard := &a.tr.streamShards[idx&(streamShardCount-1)]
	key := streamKey{target: target, idx: idx}
	shard.mu.Lock()
	shard.put(key, staleStream, c0)
	shard.mu.Unlock()

	stream, err := a.tr.retryStreamOnFreshConn(shard, key, 1, b.id, c1, s1)
	if err != nil {
		t.Fatalf("retryStreamOnFreshConn: %v, want the stale entry replaced", err)
	}
	current := a.pooledTo(b)
	if current == nil || current == c0 || current == c1 {
		t.Fatalf("pooled connection after the retry: %v, want a fresh one", current)
	}
	shard.mu.Lock()
	pooled, owner := shard.streams[key], shard.owners[key]
	shard.mu.Unlock()
	if pooled != stream || owner != current {
		t.Fatalf("pooled stream is the returned one: %v, owned by the pooled connection: %v; want both", pooled == stream, owner == current)
	}
	// The replaced entry's stream is closed, not only dropped: a dropped
	// stream left open holds a stream credit on C0 for good.
	select {
	case <-staleStream.Context().Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the replaced stale stream was not closed")
	}
}

// TestConnServes_JudgesLivenessAndIdentityTogether pins the one look getStream
// and retryStreamOnFreshConn judge a pooled entry by: while the owner is pooled
// it is live and serves its own peer only, and once it leaves the pool the same
// look reports it not live, so no caller goes on to judge it by the identity
// its removal deleted.
func TestConnServes_JudgesLivenessAndIdentityTogether(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	target := b.addr()

	c0 := a.dial(t, b)
	if live, served := a.tr.connServes(target, c0, b.id); !live || !served {
		t.Fatalf("pooled owner: live %v, served %v; want both for %q", live, served, b.id)
	}
	if live, served := a.tr.connServes(target, c0, "another-peer"); !live || served {
		t.Fatalf("pooled owner for another peer: live %v, served %v; want live and not served", live, served)
	}

	a.tr.removeConnection(target, c0)
	if live, _ := a.tr.connServes(target, c0, b.id); live {
		t.Fatal("an owner that left the pool is judged live")
	}
	if live, _ := a.tr.connServes(target, nil, b.id); live {
		t.Fatal("a nil owner is judged live")
	}
}

// TestGetStream_ReuseSiteOwnerReplacedIsNotJudgedByIdentity: at getStream's
// reuse site, the entry at the key is owned by a connection that another
// connection to the same peer replaced in the pool after the send looked it
// up. The entry is judged not live by the same read that judges its
// identity, so the send is not refused as another peer's: it gets a stream on
// the pooled connection, and the replaced entry's stream is closed.
func TestGetStream_ReuseSiteOwnerReplacedIsNotJudgedByIdentity(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	target := b.addr()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c0 := a.dial(t, b)
	staleStream, err := c0.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream on C0: %v", err)
	}
	idx := a.tr.streamIndexFor(1, false)
	shard := &a.tr.streamShards[idx&(streamShardCount-1)]
	key := streamKey{target: target, idx: idx}
	var c1 *quic.Conn
	var ran atomic.Bool
	a.tr.beforeStreamInsert = func() {
		if !ran.CompareAndSwap(false, true) {
			return
		}
		shard.mu.Lock()
		shard.put(key, staleStream, c0)
		shard.mu.Unlock()
		a.tr.removeConnection(target, c0)
		c1 = a.dial(t, b)
	}
	defer func() { a.tr.beforeStreamInsert = nil }()
	stream, err := a.tr.getStream(target, 1, false, b.id)
	if !ran.Load() {
		t.Fatal("the stream insert seam never ran")
	}
	if err != nil {
		t.Fatalf("getStream: %v, want a stream on the connection that replaced the entry's owner", err)
	}
	current := a.pooledTo(b)
	if current == nil || current == c0 || current != c1 {
		t.Fatalf("pooled connection after the send: %v, want the replacing one", current)
	}
	shard.mu.Lock()
	pooled, owner := shard.streams[key], shard.owners[key]
	shard.mu.Unlock()
	if stream == staleStream || pooled != stream || owner != current {
		t.Fatalf("returned the stale stream: %v; pooled stream is the returned one: %v, owned by the pooled connection: %v",
			stream == staleStream, pooled == stream, owner == current)
	}
	select {
	case <-staleStream.Context().Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the replaced entry's stream was not closed")
	}
}

// TestRetryStreamOnFreshConn_OwnerReplacedIsNotJudgedByIdentity: at the
// retry site, the entry at the key is owned by a connection that another
// connection to the same peer replaced in the pool. The retry judges the
// entry not live in the read that judges its identity and replaces it,
// rather than refusing the send as another peer's.
func TestRetryStreamOnFreshConn_OwnerReplacedIsNotJudgedByIdentity(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	target := b.addr()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c0 := a.dial(t, b)
	staleStream, err := c0.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream on C0: %v", err)
	}
	a.tr.removeConnection(target, c0)
	// The send failed on a connection of its own, not on the entry's owner:
	// the retry evicts the failed connection's streams first, so an entry
	// owned by it would be gone before the retry could judge it.
	failed := a.dial(t, b)
	s0, err := failed.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open the send's stream on the failed connection: %v", err)
	}
	a.tr.removeConnection(target, failed)
	c1 := a.dial(t, b)
	if failed == c0 || c1 == c0 || c1 == failed {
		t.Fatal("a dial returned an unpooled connection")
	}

	idx := a.tr.streamIndexFor(1, false)
	shard := &a.tr.streamShards[idx&(streamShardCount-1)]
	key := streamKey{target: target, idx: idx}
	shard.mu.Lock()
	shard.put(key, staleStream, c0)
	shard.mu.Unlock()

	stream, err := a.tr.retryStreamOnFreshConn(shard, key, 1, b.id, failed, s0)
	if err != nil {
		t.Fatalf("retryStreamOnFreshConn: %v, want the replaced owner's entry replaced", err)
	}
	if current := a.pooledTo(b); current != c1 {
		t.Fatalf("pooled connection after the retry: %v, want the replacing one", current)
	}
	shard.mu.Lock()
	pooled, owner := shard.streams[key], shard.owners[key]
	shard.mu.Unlock()
	if stream == staleStream || pooled != stream || owner != c1 {
		t.Fatalf("returned the stale stream: %v; pooled stream is the returned one: %v, owned by the replacing connection: %v",
			stream == staleStream, pooled == stream, owner == c1)
	}
	select {
	case <-staleStream.Context().Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the replaced entry's stream was not closed")
	}
}

// closeMemberInLook arms connServesHook once: at the next look at the pool,
// which runs under the shard lock, CloseMember(p) starts on m, and the look
// returns once the connection to p has left the pool. The sweep of its streams
// waits for that shard lock. The returned func waits for CloseMember to end.
func (m *member) closeMemberInLook(t *testing.T, p *member) (wait func()) {
	t.Helper()
	done := make(chan int, 1)
	var once sync.Once
	connServesHook = func() {
		once.Do(func() {
			go func() { done <- m.tr.CloseMember(p.id) }()
			deadline := time.Now().Add(peerProofTestDeadline)
			for m.pooledTo(p) != nil {
				if time.Now().After(deadline) {
					t.Error("CloseMember never took the connection out of the pool")
					return
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
	t.Cleanup(func() { connServesHook = nil })
	return func() {
		t.Helper()
		select {
		case got := <-done:
			if got != 1 {
				t.Fatalf("CloseMember closed %d connections, want 1", got)
			}
		case <-time.After(peerProofTestDeadline):
			t.Fatal("CloseMember did not run at the look, or did not return")
		}
	}
}

// openOn opens a stream on conn, which nothing has pooled.
func openOn(t *testing.T, conn *quic.Conn) *quic.Stream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	s, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	return s
}

// streamSlot returns the shard and key of shard 1's data stream to p.
func (m *member) streamSlot(p *member) (*streamShard, streamKey) {
	idx := m.tr.streamIndexFor(1, false)
	return &m.tr.streamShards[idx&(streamShardCount-1)], streamKey{target: p.addr(), idx: idx}
}

// TestRetryStreamOnFreshConn_OwnConnectionLeavesPool: the retry's own
// connection leaves the pool after its stream opened and before the insert.
// The send fails with ErrStreamClosed, nothing is pooled for the key or on
// that connection, and there is no second retry.
func TestRetryStreamOnFreshConn_OwnConnectionLeavesPool(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	// An entry of an unpooled connection makes the retry look at the pool
	// once its stream is open.
	c0 := a.dial(t, b)
	stale := openOn(t, c0)
	a.tr.removeConnection(b.addr(), c0)
	c1 := a.dial(t, b)
	s1 := openOn(t, c1)
	a.tr.removeConnection(b.addr(), c1)
	shard, key := a.streamSlot(b)
	shard.mu.Lock()
	shard.put(key, stale, c0)
	shard.mu.Unlock()

	dials := a.hook.verifies.Load()
	var retryConn *quic.Conn
	wait := a.closeMemberInLook(t, b)
	unpool := connServesHook
	connServesHook = func() {
		if retryConn == nil {
			retryConn = a.pooledTo(b)
		}
		unpool()
	}
	stream, err := a.tr.retryStreamOnFreshConn(shard, key, 1, b.id, c1, s1)
	if !errors.Is(err, ErrStreamClosed) || stream != nil {
		t.Fatalf("retryStreamOnFreshConn: stream %v, error %v; want none and ErrStreamClosed", stream, err)
	}
	wait()
	if retryConn == nil || retryConn == c0 || retryConn == c1 {
		t.Fatalf("the retry's connection: %v, want a fresh one", retryConn)
	}
	shard.mu.Lock()
	_, pooled := shard.streams[key]
	shard.mu.Unlock()
	if pooled {
		t.Fatal("a stream is pooled for the key after the failed retry")
	}
	if n := ownedStreams(a.tr, retryConn); n != 0 {
		t.Fatalf("%d streams pooled on the connection that left the pool", n)
	}
	if got := a.hook.verifies.Load() - dials; got != 1 {
		t.Fatalf("the retry dialed %d times, want 1", got)
	}
}

// TestGetStream_EntryOwnerLeavesPoolAfterLook: the connection of a stream
// already pooled at the key leaves the pool, and so loses its peer entry,
// right after getStream or its retry looked at it. The look saw the wanted
// peer, so the send is not refused as an identity mismatch.
func TestGetStream_EntryOwnerLeavesPoolAfterLook(t *testing.T) {
	for _, tc := range []struct {
		name string
		get  func(a, b *member, lost *quic.Conn, lostStream *quic.Stream, pool func()) (*quic.Stream, error)
	}{
		{"getStream", func(a, b *member, _ *quic.Conn, _ *quic.Stream, pool func()) (*quic.Stream, error) {
			a.tr.beforeStreamInsert = pool
			defer func() { a.tr.beforeStreamInsert = nil }()
			return a.tr.getStream(b.addr(), 1, false, b.id)
		}},
		{"retry", func(a, b *member, lost *quic.Conn, lostStream *quic.Stream, pool func()) (*quic.Stream, error) {
			pool()
			shard, key := a.streamSlot(b)
			return a.tr.retryStreamOnFreshConn(shard, key, 1, b.id, lost, lostStream)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ms := newMembers(t, 2)
			a, b := ms[0], ms[1]
			// The connection the retried send lost: open, but not pooled.
			lost := a.dial(t, b)
			lostStream := openOn(t, lost)
			a.tr.removeConnection(b.addr(), lost)
			owner := a.dial(t, b)
			entry := openOn(t, owner)
			shard, key := a.streamSlot(b)
			wait := a.closeMemberInLook(t, b)
			stream, err := tc.get(a, b, lost, lostStream, func() {
				shard.mu.Lock()
				shard.put(key, entry, owner)
				shard.mu.Unlock()
			})
			if err != nil {
				t.Fatalf("the send was refused: %v", err)
			}
			if stream != entry {
				t.Fatal("the send did not get the entry the look found usable")
			}
			wait()
			if n := ownedStreams(a.tr, owner); n != 0 {
				t.Fatalf("%d streams pooled on the connection that left the pool", n)
			}
		})
	}
}

// TestPreOpenHeartbeatStream_UnpooledConnectionIsNotInserted verifies that a
// heartbeat pre-open whose connection left the pool, while still open, does
// not pool its stream on that connection.
func TestPreOpenHeartbeatStream_UnpooledConnectionIsNotInserted(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	conn := a.dial(t, b)
	// The dial's own pre-open ends with the heartbeat stream pooled.
	pollUntil(t, peerProofTestDeadline, time.Millisecond, "the dial's heartbeat pre-open never pooled its stream",
		func() bool { return ownedStreams(a.tr, conn) == 1 })

	a.tr.removeConnection(b.addr(), conn)
	a.tr.evictStreamsOwnedBy(b.addr(), conn)
	wantOpen(t, "the unpooled connection", conn)
	a.tr.wg.Add(1)
	a.tr.preOpenHeartbeatStream(b.addr(), conn)
	if n := ownedStreams(a.tr, conn); n != 0 {
		t.Fatalf("%d streams pooled on the unpooled connection", n)
	}
}

// TestCloseMember_DuringAndAfterStop: the call returns, and does not panic,
// while the transport stops and once it has stopped.
func TestCloseMember_DuringAndAfterStop(t *testing.T) {
	ms := newMembers(t, 2)
	a, b := ms[0], ms[1]
	a.dial(t, b)
	b.dial(t, a)
	a.awaitInbound(t, b)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 1000; i++ {
			a.tr.CloseMember(b.id)
		}
	}()
	if err := a.tr.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	select {
	case <-done:
	case <-time.After(peerProofTestDeadline):
		t.Fatal("CloseMember calls during Stop did not return")
	}
	if got := a.tr.CloseMember(b.id); got != 0 {
		t.Fatalf("CloseMember after Stop closed %d connections, want 0", got)
	}
}
