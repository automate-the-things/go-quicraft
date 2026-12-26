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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// ---------------------------------------------------------------------------
// The peer-verification exchange wired into the transport: dialAndPool on the
// dial side, handleConnection on the accept side.
// ---------------------------------------------------------------------------

// peerProofRefusalWindow is how long a refusal test keeps sending before it
// checks that nothing was delivered.
const peerProofRefusalWindow = 2 * time.Second

// sharedKeyVerifier is a test hook whose nodes share one ed25519 key: Prove
// signs the binding and Verify checks the signature. In replay mode Prove
// returns the first proof it ever made, whatever the binding. With block set,
// Prove waits on it or on its context.
type sharedKeyVerifier struct {
	key      ed25519.PrivateKey
	proves   atomic.Int32
	verifies atomic.Int32
	replay   atomic.Bool
	block    chan struct{}
	mu       sync.Mutex
	first    []byte
}

func newSharedKeyVerifier(t *testing.T, key ed25519.PrivateKey) *sharedKeyVerifier {
	t.Helper()
	if key == nil {
		var err error
		if _, key, err = ed25519.GenerateKey(rand.Reader); err != nil {
			t.Fatal(err)
		}
	}
	return &sharedKeyVerifier{key: key}
}

func (v *sharedKeyVerifier) Prove(ctx context.Context, binding []byte) ([]byte, error) {
	v.proves.Add(1)
	if v.block != nil {
		select {
		case <-v.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	proof := ed25519.Sign(v.key, binding)
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.first == nil {
		v.first = proof
	}
	if v.replay.Load() {
		return v.first, nil
	}
	return proof, nil
}

func (v *sharedKeyVerifier) Verify(_ context.Context, _ []*x509.Certificate, binding, proof []byte) error {
	v.verifies.Add(1)
	if !ed25519.Verify(v.key.Public().(ed25519.PublicKey), binding, proof) {
		return errors.New("test hook: proof does not verify")
	}
	return nil
}

// peerNode is one started loopback transport with its registry, handler and
// the refusals its OnPeerRefused saw.
type peerNode struct {
	tr      *QUICTransport
	reg     *registry.Registry
	h       *testHandler
	mu      sync.Mutex
	refused []error
}

// newPeerNode starts a transport with v as its PeerVerifier; a nil v starts
// one without a hook.
func newPeerNode(t *testing.T, mtls *MTLSConfig, v PeerVerifier, opts ...func(*Config)) *peerNode {
	t.Helper()
	n := &peerNode{reg: registry.NewRegistry(), h: newTestHandler()}
	all := append([]func(*Config){func(c *Config) {
		c.PeerVerifier = v
		c.OnPeerRefused = func(_ string, err error) {
			n.mu.Lock()
			n.refused = append(n.refused, err)
			n.mu.Unlock()
		}
	}}, opts...)
	n.tr = newStartedTransport(t, mtls, n.reg, n.h, all...)
	return n
}

func (n *peerNode) addr() string { return n.tr.Addr().String() }

// refusals returns the errors OnPeerRefused has seen so far.
func (n *peerNode) refusals() []error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]error(nil), n.refused...)
}

// sendersSeen returns the From of every message n's handler received.
func (n *peerNode) sendersSeen() map[uint64]bool {
	n.h.mu.Lock()
	defer n.h.mu.Unlock()
	seen := map[uint64]bool{}
	for _, b := range n.h.batches {
		for _, m := range b.Requests {
			seen[m.From] = true
		}
	}
	return seen
}

// replicate sends one Replicate message from replica from to replica to.
func (n *peerNode) replicate(from, to uint64) {
	n.tr.Send([]proto.Message{{Type: proto.Replicate, ShardID: 1, From: from, To: to, Term: 1}})
}

// keepSending sends from -> to every 100ms for d.
func keepSending(n *peerNode, from, to uint64, d time.Duration) {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		n.replicate(from, to)
		time.Sleep(100 * time.Millisecond)
	}
}

// waitPeerRefusals waits until n has refused at least one peer and its
// OnPeerRefused has returned: the transport counts a refusal before it calls
// the hook, so the count alone does not mean refusals() has an entry.
func waitPeerRefusals(t *testing.T, n *peerNode, what string) {
	t.Helper()
	deadline := time.Now().Add(peerProofTestDeadline)
	for n.tr.PeerRefusals() == 0 || len(n.refusals()) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%s: no peer refused", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestPeerProof_ThreeNodesWithHooksExchangeMessages: three transports, each
// with a hook, form a full mesh; every node's messages reach both others, in
// both directions of every pair, and no peer is refused. Messages flow only
// on connections whose exchange passed, so each pair proved in both
// directions.
func TestPeerProof_ThreeNodesWithHooksExchangeMessages(t *testing.T) {
	mtls := testMTLSConfig(t)
	key := newSharedKeyVerifier(t, nil).key
	nodes := map[uint64]*peerNode{}
	hooks := map[uint64]*sharedKeyVerifier{}
	for id := uint64(1); id <= 3; id++ {
		hooks[id] = newSharedKeyVerifier(t, key)
		nodes[id] = newPeerNode(t, mtls, hooks[id])
	}
	for id, n := range nodes {
		for peer, p := range nodes {
			if peer != id {
				n.reg.Register(1, peer, p.addr())
			}
		}
	}
	deadline := time.Now().Add(peerProofTestDeadline)
	for {
		done := true
		for id, n := range nodes {
			seen := n.sendersSeen()
			for peer := range nodes {
				if peer != id && !seen[peer] {
					done = false
					nodes[peer].replicate(peer, id)
				}
			}
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("not every pair exchanged messages with hooks on both sides")
		}
		time.Sleep(100 * time.Millisecond)
	}
	for id, n := range nodes {
		if got := n.tr.PeerRefusals(); got != 0 {
			t.Fatalf("node %d refused %d peers: %v", id, got, n.refusals())
		}
		if hooks[id].proves.Load() == 0 || hooks[id].verifies.Load() == 0 {
			t.Fatalf("node %d: hook proved %d and verified %d times, want both > 0",
				id, hooks[id].proves.Load(), hooks[id].verifies.Load())
		}
	}
}

// TestPeerProof_NoMessageBeforeProof: a peer without a hook sends real
// messages to a node with one. Its connection is refused for having no proof,
// and the node's message handler is never called.
func TestPeerProof_NoMessageBeforeProof(t *testing.T) {
	mtls := testMTLSConfig(t)
	// A hookless peer's first stream is its heartbeat stream, which may
	// carry nothing yet: the acceptor then refuses it when the exchange's
	// bound expires, so the bound is kept short.
	hooked := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil), func(c *Config) { c.DialTimeout = 3 * time.Second })
	plain := newPeerNode(t, mtls, nil)
	plain.reg.Register(1, 2, hooked.addr())

	go keepSending(plain, 1, 2, peerProofRefusalWindow)
	waitPeerRefusals(t, hooked, "hooked acceptor")
	time.Sleep(peerProofRefusalWindow)
	if got := hooked.h.batchCount.Load(); got != 0 {
		t.Fatalf("the handler received %d batches from a peer that sent no proof", got)
	}
	refused := hooked.refusals()
	if len(refused) == 0 {
		t.Fatal("OnPeerRefused was not called")
	}
	var pe *PeerVerificationError
	if !errors.As(refused[0], &pe) || !pe.Inbound {
		t.Fatalf("refusal %v: want an inbound *PeerVerificationError", refused[0])
	}
	if pe.Reason != PeerVerificationNoProof && pe.Reason != PeerVerificationTimedOut {
		t.Fatalf("refusal reason %v, want no proof or timed out", pe.Reason)
	}
}

// TestPeerProof_NoProofRefused_Transport: a node with a hook dialing one
// without is refused on its own side; the hookless node rejects the proof
// frame as an unknown flag and its handler receives nothing.
func TestPeerProof_NoProofRefused_Transport(t *testing.T) {
	mtls := testMTLSConfig(t)
	hooked := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil))
	plain := newPeerNode(t, mtls, nil)
	hooked.reg.Register(1, 2, plain.addr())

	go keepSending(hooked, 1, 2, peerProofRefusalWindow)
	waitPeerRefusals(t, hooked, "hooked dialer")
	time.Sleep(peerProofRefusalWindow)
	if got := plain.h.batchCount.Load(); got != 0 {
		t.Fatalf("the hookless node received %d batches from a refused connection", got)
	}
	var pe *PeerVerificationError
	if r := hooked.refusals(); len(r) == 0 || !errors.As(r[0], &pe) || pe.Inbound {
		t.Fatalf("refusals %v: want an outbound *PeerVerificationError", r)
	}
}

// TestPeerProof_FailingProofRefused_Transport: two nodes whose hooks hold
// different keys refuse each other, and neither handler is called.
func TestPeerProof_FailingProofRefused_Transport(t *testing.T) {
	mtls := testMTLSConfig(t)
	a := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil))
	b := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil))
	a.reg.Register(1, 2, b.addr())
	b.reg.Register(1, 1, a.addr())

	go keepSending(a, 1, 2, peerProofRefusalWindow)
	go keepSending(b, 2, 1, peerProofRefusalWindow)
	waitPeerRefusals(t, a, "node a")
	waitPeerRefusals(t, b, "node b")
	time.Sleep(peerProofRefusalWindow)
	if ga, gb := a.h.batchCount.Load(), b.h.batchCount.Load(); ga != 0 || gb != 0 {
		t.Fatalf("handlers received %d and %d batches over refused connections", ga, gb)
	}
}

// TestPeerProof_ReplayedFromAnotherConnectionRefused_Transport: a dialer
// that passed once replays its first proof on its next connection; the
// acceptor refuses it and receives no message over it.
func TestPeerProof_ReplayedFromAnotherConnectionRefused_Transport(t *testing.T) {
	mtls := testMTLSConfig(t)
	key := newSharedKeyVerifier(t, nil).key
	dialHook := newSharedKeyVerifier(t, key)
	d := newPeerNode(t, mtls, dialHook)
	a := newPeerNode(t, mtls, newSharedKeyVerifier(t, key))

	first, err := d.tr.dialForTest(a.addr())
	if err != nil {
		t.Fatalf("first connection refused: %v", err)
	}
	_ = first.CloseWithError(0, "")
	<-first.Context().Done()
	dialHook.replay.Store(true)

	_, err = d.tr.getConnection(a.addr(), "")
	if !errors.Is(err, ErrPeerVerification) {
		t.Fatalf("replayed proof: dial returned %v, want ErrPeerVerification", err)
	}
	waitPeerRefusals(t, a, "acceptor")
	wantReason(t, "acceptor", a.refusals()[0], PeerVerificationHookRefused)
	if got := a.h.batchCount.Load(); got != 0 {
		t.Fatalf("the acceptor received %d batches", got)
	}
}

// failingDial dials from a node whose hook key differs from the acceptor's
// and returns the dial error, the dialer's hook and both nodes.
func failingDial(t *testing.T) (*sharedKeyVerifier, *peerNode, *peerNode, error) {
	t.Helper()
	mtls := testMTLSConfig(t)
	hook := newSharedKeyVerifier(t, nil)
	d := newPeerNode(t, mtls, hook)
	a := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil))
	_, err := d.tr.getConnection(a.addr(), "")
	if err == nil {
		t.Fatal("a dial to a peer with another key passed")
	}
	return hook, d, a, err
}

// TestPeerProof_RefusalIsRemembered: a second dial within the cooldown makes
// no new connection and no Prove call, and returns the first refusal.
func TestPeerProof_RefusalIsRemembered(t *testing.T) {
	hook, d, a, err1 := failingDial(t)
	err2 := func() error { _, err := d.tr.getConnection(a.addr(), ""); return err }()
	if err2 != err1 {
		t.Fatalf("second dial within the cooldown returned %v, want the remembered %v", err2, err1)
	}
	if got := hook.proves.Load(); got != 1 {
		t.Fatalf("Prove called %d times, want 1: the refusal was not remembered", got)
	}
	if got := d.tr.PeerRefusals(); got != 1 {
		t.Fatalf("dialer counted %d refusals, want 1", got)
	}
}

// TestPeerProof_CloseCodeAndReasonRedacted: the acceptor that refuses a
// proof closes with QUICErrPeerProof and the redacted phrase; the dialer
// reports the refusal as made by the peer, and only the acceptor's own
// record carries the reason.
func TestPeerProof_CloseCodeAndReasonRedacted(t *testing.T) {
	_, d, a, err := failingDial(t)
	if !errors.Is(err, ErrPeerVerification) {
		t.Fatalf("dial error %v: want ErrPeerVerification", err)
	}
	wantReason(t, "dialer", err, PeerVerificationRefusedByPeer)
	var appErr *quic.ApplicationError
	if !errors.As(err, &appErr) {
		t.Fatalf("dial error %v carries no *quic.ApplicationError", err)
	}
	if !appErr.Remote || appErr.ErrorCode != QUICErrPeerProof || appErr.ErrorMessage != closeReasonRedacted {
		t.Fatalf("peer closed with remote=%v code=%#x reason=%q, want remote 0x%x %q",
			appErr.Remote, appErr.ErrorCode, appErr.ErrorMessage, QUICErrPeerProof, closeReasonRedacted)
	}
	waitPeerRefusals(t, a, "acceptor")
	wantReason(t, "acceptor", a.refusals()[0], PeerVerificationHookRefused)
	if d.refusals()[0] != err && !errors.Is(err, d.refusals()[0]) {
		t.Fatalf("OnPeerRefused saw %v, the dial returned %v", d.refusals()[0], err)
	}
}

// TestPeerProof_AcceptLoopNotBlocked: while one dialer holds an inbound
// exchange open (its Prove never returns), another hooked peer connects and
// delivers messages. The exchange runs off the accept loop.
func TestPeerProof_AcceptLoopNotBlocked(t *testing.T) {
	mtls := testMTLSConfig(t)
	key := newSharedKeyVerifier(t, nil).key
	a := newPeerNode(t, mtls, newSharedKeyVerifier(t, key), func(c *Config) { c.DialTimeout = 4 * peerProofTestDeadline })
	stuckHook := newSharedKeyVerifier(t, key)
	stuckHook.block = make(chan struct{})
	stuck := newPeerNode(t, mtls, stuckHook)
	good := newPeerNode(t, mtls, newSharedKeyVerifier(t, key))
	good.reg.Register(1, 3, a.addr())
	t.Cleanup(func() { close(stuckHook.block) })

	go func() { _, _ = stuck.tr.getConnection(a.addr(), "") }()
	proveDeadline := time.Now().Add(10 * time.Second)
	for stuckHook.proves.Load() == 0 {
		if time.Now().After(proveDeadline) {
			t.Fatal("the stuck peer never began its proof exchange")
		}
		time.Sleep(10 * time.Millisecond)
	}
	start := time.Now()
	deadline := start.Add(peerProofTestDeadline)
	for !a.sendersSeen()[1] {
		if time.Now().After(deadline) {
			t.Fatal("a second peer could not deliver while one exchange was held open")
		}
		good.replicate(1, 3)
		time.Sleep(100 * time.Millisecond)
	}
}

// verifyUntilClosedVerifier proves like sharedKeyVerifier and blocks in Verify
// until its exchange ends, which for the acceptor is the connection's close.
type verifyUntilClosedVerifier struct {
	*sharedKeyVerifier
	entered atomic.Bool
}

func (v *verifyUntilClosedVerifier) Verify(ctx context.Context, _ []*x509.Certificate, _, _ []byte) error {
	v.entered.Store(true)
	<-ctx.Done()
	return ctx.Err()
}

// TestPeerProof_DialerRefusalDuringAcceptorHookIsRefusedByPeer: the dialer,
// a raw connection whose exchange the test drives, gives up and closes with
// the proof-refused code while the acceptor is still inside its Verify hook.
// The acceptor's hook then returns the ended ctx, not the close, and the
// refusal must still be reported as refused by the peer, read from the cause
// of the connection's context, and not as timed out.
func TestPeerProof_DialerRefusalDuringAcceptorHookIsRefusedByPeer(t *testing.T) {
	mtls := testMTLSConfig(t)
	key := newSharedKeyVerifier(t, nil).key
	hook := &verifyUntilClosedVerifier{sharedKeyVerifier: newSharedKeyVerifier(t, key)}
	acceptor := newPeerNode(t, mtls, hook, func(c *Config) { c.DialTimeout = 4 * peerProofTestDeadline })
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	// The dialer's exchange is bounded by a deadline long enough to hold
	// under load; the dialer refuses by its close, not by that deadline.
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	conn, err := quic.DialAddr(ctx, acceptor.addr(), pair.client, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	dialDone := make(chan error, 1)
	go func() { dialDone <- verifyPeerOutbound(ctx, conn, newSharedKeyVerifier(t, key), DefaultWireWindow()) }()
	pollUntil(t, peerProofTestDeadline, 5*time.Millisecond, "the acceptor never entered its Verify hook", hook.entered.Load)
	// The dialer gives up on the exchange with the proof-refused close.
	_ = conn.CloseWithError(QUICErrPeerProof, closeReasonRedacted)
	waitPeerRefusals(t, acceptor, "acceptor whose hook the dialer's refusal interrupted")
	var pve *PeerVerificationError
	if errs := acceptor.refusals(); !errors.As(errs[0], &pve) || !pve.Inbound {
		t.Fatalf("acceptor refusal = %v, want an inbound *PeerVerificationError", errs[0])
	}
	if pve.Reason != PeerVerificationRefusedByPeer {
		t.Fatalf("acceptor refusal reason = %v, want %v: the dialer's proof-refused "+
			"close is reported as the hook's ended ctx", pve.Reason, PeerVerificationRefusedByPeer)
	}
	select {
	case <-dialDone:
	case <-ctx.Done():
		t.Fatal("the dialer's exchange did not end at its own close")
	}
	if ctx.Err() != nil {
		t.Fatal("the test waited for the dial deadline: the refusal did not end the exchange")
	}
}

// TestPeerProof_WithoutHookNothingSent: a transport without a hook writes, as
// the first bytes of its first stream, an ordinary message frame, as it did
// before this row: no proof frame, nothing new.
func TestPeerProof_WithoutHookNothingSent(t *testing.T) {
	mtls := testMTLSConfig(t)
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", pair.server, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("quic.ListenAddr: %v", err)
	}
	defer func() { _ = ln.Close() }()
	plain := newPeerNode(t, mtls, nil)
	plain.reg.Register(1, 2, ln.Addr().String())

	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	go keepSending(plain, 1, 2, peerProofRefusalWindow)
	conn, err := ln.Accept(ctx)
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	// The pre-opened heartbeat stream may carry no bytes yet, so every
	// accepted stream is read and the first frame header to arrive on any of
	// them is checked.
	headers := make(chan [FrameHeaderSize]byte, 64)
	go func() {
		for {
			stream, err := conn.AcceptStream(ctx)
			if err != nil {
				return
			}
			go func() {
				deadline, _ := ctx.Deadline()
				_ = stream.SetReadDeadline(deadline)
				var h [FrameHeaderSize]byte
				if _, err := io.ReadFull(stream, h[:]); err == nil {
					headers <- h
				}
			}()
		}
	}()
	var header [FrameHeaderSize]byte
	select {
	case header = <-headers:
	case <-ctx.Done():
		t.Fatal("no frame arrived from a transport without a hook")
	}
	if FrameFlags(header[3])&FlagPeerProof != 0 {
		t.Fatalf("a transport without a hook sent a proof frame: % x", header)
	}
	if err := ValidateFrameHeader(header[:]); err != nil {
		t.Fatalf("first frame header % x is not an ordinary frame: %v", header, err)
	}
	if got := plain.tr.PeerRefusals(); got != 0 {
		t.Fatalf("a transport without a hook refused %d peers", got)
	}
}

// issueTickets makes n's listener send session tickets again, as a member of
// the previous build does, and returns a copy of client that keeps them. A
// member's own configs send and keep none, so this is the only way a test can
// still reach the early-data refusals, which stay as defense in depth.
func issueTickets(n *peerNode, client *tls.Config) *tls.Config {
	cur := n.tr.currentTLS()
	n.tr.tlsState.Store(&tlsPair{server: ticketServer(cur.server), client: cur.client, leaf: cur.leaf})
	cc, _ := cachingClient(client)
	return cc
}

// TestPeerProof_ZeroRTTRefused shows that the acceptor refuses a connection
// that used 0-RTT before it reads any stream of it, even when the dialer then
// sends an honest proof over that connection's own dialer value. The
// connection is a real resumed QUIC connection: a warm-up connection passes
// the exchange and leaves a session ticket, and the second one carries a Raft
// message frame as early data, so nothing about it is replay-safe. A member
// sends no tickets, so the acceptor is made to (issueTickets).
//
// Only the accept side can meet 0-RTT. Used0RTT is set on a client connection
// only when it sent early data, which only DialEarly does; dialAndPool dials
// with Dial, so a connection verifyPeerOutbound runs on never used 0-RTT.
func TestPeerProof_ZeroRTTRefused(t *testing.T) {
	mtls := testMTLSConfig(t)
	v := newSharedKeyVerifier(t, nil)
	acceptor := newPeerNode(t, mtls, v, func(c *Config) { c.Enable0RTT = true })
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	pair.client = issueTickets(acceptor, pair.client)
	addr := acceptor.addr()
	qcfg := &quic.Config{MaxIdleTimeout: 10 * time.Second, HandshakeIdleTimeout: 5 * time.Second, Allow0RTT: true}
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()

	// Warm-up: a full handshake whose exchange passes, held open until the
	// session ticket that arrives after it is in the client cache.
	warm, err := quic.DialAddrEarly(ctx, addr, pair.client, qcfg)
	if err != nil {
		t.Fatalf("warm-up dial: %v", err)
	}
	if err := verifyPeerOutbound(ctx, warm, v, DefaultWireWindow()); err != nil {
		t.Fatalf("warm-up exchange over a full handshake was refused: %v", err)
	}
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "no session ticket cached after the warm-up handshake",
		func() bool {
			_, ok := pair.client.ClientSessionCache.Get("127.0.0.1")
			return ok
		})
	_ = warm.CloseWithError(0, "warm-up done")
	verifiesBefore := v.verifies.Load()
	if r := acceptor.refusals(); len(r) != 0 {
		t.Fatalf("the warm-up connection was refused: %v", r)
	}

	// Resumed connection: the proof stream is opened first and left empty,
	// and a Raft message frame goes out on the next stream before the
	// handshake completes, as replayable early data. The dialer reads no
	// datagram until that frame has left as 0-RTT packets, so neither side
	// can finish the handshake first, however the goroutines are scheduled.
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen for the early dial: %v", err)
	}
	held := newHeldReadsConn(udp)
	earlyTransport := &quic.Transport{Conn: held}
	// One cleanup, in this order on every exit path: the read gate opens
	// first, because Transport.Close waits for its read loop and a read
	// deadline cannot end a ReadFrom held on the gate; then the transport
	// closes; then the socket, which quic-go never closes for a Conn it was
	// handed.
	defer func() {
		held.releaseReads()
		_ = earlyTransport.Close()
		_ = held.Close()
	}()
	acceptorAddr, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		t.Fatalf("resolve %s: %v", addr, err)
	}
	earlyTLS := pair.client.Clone()
	earlyTLS.ServerName = "127.0.0.1"
	trace := &zeroRTTStreamTrace{ranges: make(map[int64][][2]int64)}
	earlyCfg := qcfg.Clone()
	earlyCfg.Tracer = trace.tracer
	early, err := earlyTransport.DialEarly(ctx, acceptorAddr, earlyTLS, earlyCfg)
	if err != nil {
		t.Fatalf("early dial: %v", err)
	}
	defer func() { _ = early.CloseWithError(0, "done") }()
	proofStream, err := early.OpenStream()
	if err != nil {
		t.Fatalf("open the proof stream: %v", err)
	}
	msgStream, err := early.OpenStream()
	if err != nil {
		t.Fatalf("open the message stream: %v", err)
	}
	payload := buildBatchPayload(t, 42, "")
	if err := WriteFrame(msgStream, payload, FlagNone); err != nil {
		t.Fatalf("write the early message frame: %v", err)
	}
	// The frame has left as early data when (a) the STREAM frames of the
	// message stream in the 0-RTT packets quic-go traced cover every byte
	// of the frame from offset 0, counted as a union of byte ranges so a
	// retransmitted range adds nothing, and (b) the socket has written at
	// least as many 0-RTT packets as were traced by then. quic-go traces a
	// packet before it queues it, its send queue writes datagrams in order,
	// and a datagram carries at most one 0-RTT packet, so (b) means every
	// packet behind (a) was written without error.
	msgID, frameLen := int64(msgStream.StreamID()), int64(FrameHeaderSize+len(payload))
	pollUntil(t, 5*time.Second, time.Millisecond, "the message frame never left as 0-RTT packets",
		func() bool {
			covered, traced := trace.covered(msgID, frameLen)
			return covered && held.zeroRTTWritten.Load() >= traced
		})
	// A failed or short write lost a datagram quic-go traced as sent: the
	// frame may then not have left as early data at all.
	if err := held.writeFaults(); err != nil {
		t.Fatalf("before the read gate opened: %v", err)
	}
	held.releaseReads()
	select {
	case <-early.HandshakeComplete():
	case <-ctx.Done():
		t.Fatal("the resumed handshake never completed")
	}
	if !early.ConnectionState().Used0RTT {
		t.Fatal("resumption did not use 0-RTT; the refusal cannot be exercised")
	}
	// An honest proof over this connection's own dialer value: without the
	// 0-RTT check the acceptor would pass it.
	bindings, err := peerProofBindingsFor(early.ConnectionState().TLS)
	if err != nil {
		t.Fatalf("dialer bindings: %v", err)
	}
	own, _ := bindings.forRole(true)
	proof, err := v.Prove(ctx, own)
	if err != nil {
		t.Fatalf("Prove: %v", err)
	}
	// The acceptor refuses as soon as its handshake completes, so the write
	// may already meet its close; any other write error fails the test.
	if err := writePeerProofFrame(proofStream, DefaultWireWindow(), proof); err != nil {
		var closed *quic.ApplicationError
		if !errors.As(err, &closed) || !closed.Remote || closed.ErrorCode != QUICErrPeerProof {
			t.Fatalf("write the proof frame: %v", err)
		}
	}

	waitPeerRefusals(t, acceptor, "acceptor of a 0-RTT connection")
	refused := acceptor.refusals()
	wantReason(t, "acceptor", refused[0], PeerVerificationZeroRTT)
	var pe *PeerVerificationError
	if !errors.As(refused[0], &pe) || !pe.Inbound || !errors.Is(refused[0], errPeerProofZeroRTT) {
		t.Fatalf("refusal %v: want an inbound *PeerVerificationError wrapping errPeerProofZeroRTT", refused[0])
	}
	select {
	case <-early.Context().Done():
	case <-ctx.Done():
		t.Fatal("the acceptor did not close the 0-RTT connection")
	}
	var appErr *quic.ApplicationError
	if cause := context.Cause(early.Context()); !errors.As(cause, &appErr) || !appErr.Remote ||
		appErr.ErrorCode != QUICErrPeerProof || appErr.ErrorMessage != closeReasonRedacted {
		t.Fatalf("connection closed with %v, want the peer's 0x%x %q", cause, QUICErrPeerProof, closeReasonRedacted)
	}
	if got := v.verifies.Load(); got != verifiesBefore {
		t.Fatalf("the acceptor's hook verified %d proofs on the 0-RTT connection, want none", got-verifiesBefore)
	}
	time.Sleep(peerProofRefusalWindow)
	if got := acceptor.h.batchCount.Load(); got != 0 {
		t.Fatalf("the handler received %d batches from a 0-RTT connection", got)
	}
	// The early frame was never read at all: the message path's own 0-RTT
	// refusal would have counted it.
	if got := acceptor.tr.zeroRTTRefusals.Load(); got != 0 {
		t.Fatalf("the message path read %d frames of a connection the exchange refused", got)
	}
}

// heldReadsConn is a dialer's UDP socket that hands quic-go no datagram until
// releaseReads, so a resumed handshake cannot complete while it is held, and
// that counts the 0-RTT packets in the datagrams it wrote without error. It
// exposes only the net.PacketConn methods, so quic-go reads through ReadFrom.
type heldReadsConn struct {
	conn      net.PacketConn
	release   chan struct{}
	closed    chan struct{}
	releaseFn func()
	closeFn   func()
	// zeroRTTWritten counts the 0-RTT packets in datagrams written in full.
	zeroRTTWritten atomic.Int64
	// badWrites counts the datagrams whose write failed or was short: a
	// traced packet such a datagram carried never reached the wire, and a
	// later retransmission could still bring zeroRTTWritten up to the
	// traced count, so the count alone does not prove every traced packet
	// left.
	badWrites atomic.Int64
	// failWrites, while positive, makes the next writes fail without
	// reaching the socket, one per unit (a test of the recording itself).
	failWrites atomic.Int32
}

func newHeldReadsConn(conn net.PacketConn) *heldReadsConn {
	c := &heldReadsConn{conn: conn, release: make(chan struct{}), closed: make(chan struct{})}
	c.releaseFn = sync.OnceFunc(func() { close(c.release) })
	c.closeFn = sync.OnceFunc(func() { close(c.closed) })
	return c
}

func (c *heldReadsConn) releaseReads() { c.releaseFn() }

func (c *heldReadsConn) ReadFrom(b []byte) (int, net.Addr, error) {
	select {
	case <-c.release:
	case <-c.closed:
		return 0, nil, net.ErrClosed
	}
	return c.conn.ReadFrom(b)
}

func (c *heldReadsConn) WriteTo(b []byte, addr net.Addr) (int, error) {
	if n := c.failWrites.Load(); n > 0 && c.failWrites.CompareAndSwap(n, n-1) {
		c.badWrites.Add(1)
		return 0, errInjectedWrite
	}
	n, err := c.conn.WriteTo(b, addr)
	if err != nil || n != len(b) {
		c.badWrites.Add(1)
		return n, err
	}
	c.zeroRTTWritten.Add(int64(zeroRTTPackets(b)))
	return n, err
}

// errInjectedWrite is the error of a write failWrites fails.
var errInjectedWrite = errors.New("injected UDP write failure")

// writeFaults returns an error naming the failed or short writes recorded so
// far, or nil when every datagram was written in full.
func (c *heldReadsConn) writeFaults() error {
	if n := c.badWrites.Load(); n != 0 {
		return fmt.Errorf("%d UDP writes failed or were short", n)
	}
	return nil
}

func (c *heldReadsConn) Close() error {
	c.closeFn()
	return c.conn.Close()
}

func (c *heldReadsConn) LocalAddr() net.Addr                { return c.conn.LocalAddr() }
func (c *heldReadsConn) SetDeadline(t time.Time) error      { return c.conn.SetDeadline(t) }
func (c *heldReadsConn) SetReadDeadline(t time.Time) error  { return c.conn.SetReadDeadline(t) }
func (c *heldReadsConn) SetWriteDeadline(t time.Time) error { return c.conn.SetWriteDeadline(t) }

// zeroRTTStreamTrace is a quic-go qlog trace that records, per stream, the
// byte ranges of the STREAM frames in the 0-RTT packets the connection sent,
// and how many 0-RTT packets it sent.
type zeroRTTStreamTrace struct {
	mu      sync.Mutex
	packets int64
	ranges  map[int64][][2]int64 // stream ID to [start, end) ranges
}

func (z *zeroRTTStreamTrace) tracer(context.Context, bool, quic.ConnectionID) qlogwriter.Trace {
	return z
}

func (z *zeroRTTStreamTrace) AddProducer() qlogwriter.Recorder { return z }

func (z *zeroRTTStreamTrace) Close() error { return nil }

func (z *zeroRTTStreamTrace) RecordEvent(ev qlogwriter.Event) {
	var p qlog.PacketSent
	switch e := ev.(type) {
	case qlog.PacketSent:
		p = e
	case *qlog.PacketSent:
		p = *e
	default:
		return
	}
	if p.Header.PacketType != qlog.PacketType0RTT {
		return
	}
	z.mu.Lock()
	defer z.mu.Unlock()
	z.packets++
	for _, f := range p.Frames {
		if sf, ok := f.Frame.(*qlog.StreamFrame); ok && sf.Length > 0 {
			id := int64(sf.StreamID)
			z.ranges[id] = append(z.ranges[id], [2]int64{sf.Offset, sf.Offset + sf.Length})
		}
	}
}

// covered reports whether the 0-RTT packets traced so far carry every byte
// of [0, n) of stream id, and how many 0-RTT packets were traced by then.
// Ranges are merged, so a byte sent twice is counted once.
func (z *zeroRTTStreamTrace) covered(id, n int64) (bool, int64) {
	z.mu.Lock()
	rs := append([][2]int64(nil), z.ranges[id]...)
	packets := z.packets
	z.mu.Unlock()
	sort.Slice(rs, func(i, j int) bool { return rs[i][0] < rs[j][0] })
	end := int64(0)
	for _, r := range rs {
		if r[0] > end {
			break
		}
		end = max(end, r[1])
	}
	return end >= n, packets
}

// zeroRTTPackets returns the number of 0-RTT packets coalesced in datagram b
// (RFC 9000 section 17.2; RFC 9369 section 3.2 for the QUIC v2 type). Header
// protection leaves the type bits and the Length field in the clear.
func zeroRTTPackets(b []byte) int {
	total := 0
	for len(b) >= 7 && b[0]&0x80 != 0 {
		version := uint32(b[1])<<24 | uint32(b[2])<<16 | uint32(b[3])<<8 | uint32(b[4])
		typ := (b[0] >> 4) & 0x3
		var initial, zeroRTT bool
		switch version {
		case 0x00000001:
			initial, zeroRTT = typ == 0, typ == 1
		case 0x6b3343cf:
			initial, zeroRTT = typ == 1, typ == 2
		default:
			return total
		}
		if (version == 1 && typ == 3) || (version != 1 && typ == 0) {
			return total // Retry: no Length field
		}
		pos := 5
		for i := 0; i < 2; i++ { // destination, then source connection ID
			if pos >= len(b) {
				return total
			}
			pos += 1 + int(b[pos])
		}
		if initial {
			token, n := quicVarint(b, pos)
			if n == 0 {
				return total
			}
			pos += n + int(token)
		}
		length, n := quicVarint(b, pos)
		if n == 0 {
			return total
		}
		pos += n
		if zeroRTT {
			total++
		}
		if pos+int(length) > len(b) {
			return total
		}
		b = b[pos+int(length):]
	}
	return total
}

// quicVarint decodes the variable-length integer at b[pos:] (RFC 9000
// section 16), returning its value and size, or a size of 0 when b is short.
func quicVarint(b []byte, pos int) (uint64, int) {
	if pos < 0 || pos >= len(b) {
		return 0, 0
	}
	n := 1 << (b[pos] >> 6)
	if pos+n > len(b) {
		return 0, 0
	}
	v := uint64(b[pos] & 0x3f)
	for i := 1; i < n; i++ {
		v = v<<8 | uint64(b[pos+i])
	}
	return v, n
}

// TestEarlyData_MessageFrameRefusedAndCounted: a Raft message frame that a
// resumed client sends as 0-RTT early data to a node with Enable0RTT and no
// peer-verification hook is refused by handleStream's own 0-RTT check and
// counted there, and never reaches the handler. A member sends no tickets, so
// the node is made to (issueTickets).
func TestEarlyData_MessageFrameRefusedAndCounted(t *testing.T) {
	mtls := testMTLSConfig(t)
	receiver := newPeerNode(t, mtls, nil, func(c *Config) { c.Enable0RTT = true })
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	pair.client = issueTickets(receiver, pair.client)
	addr := receiver.addr()
	qcfg := &quic.Config{MaxIdleTimeout: 10 * time.Second, HandshakeIdleTimeout: 5 * time.Second, Allow0RTT: true}
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()

	// Warm-up: a full handshake, held open until its session ticket is in
	// the client cache.
	warm, err := quic.DialAddrEarly(ctx, addr, pair.client, qcfg)
	if err != nil {
		t.Fatalf("warm-up dial: %v", err)
	}
	<-warm.HandshakeComplete()
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "no session ticket cached after the warm-up handshake",
		func() bool {
			_, ok := pair.client.ClientSessionCache.Get("127.0.0.1")
			return ok
		})
	_ = warm.CloseWithError(0, "warm-up done")

	early, err := quic.DialAddrEarly(ctx, addr, pair.client, qcfg)
	if err != nil {
		t.Fatalf("early dial: %v", err)
	}
	defer func() { _ = early.CloseWithError(0, "done") }()
	stream, err := early.OpenStream()
	if err != nil {
		t.Fatalf("open the message stream: %v", err)
	}
	if err := WriteFrame(stream, buildBatchPayload(t, 42, ""), FlagNone); err != nil {
		t.Fatalf("write the early message frame: %v", err)
	}
	select {
	case <-early.HandshakeComplete():
	case <-ctx.Done():
		t.Fatal("the resumed handshake never completed")
	}
	if !early.ConnectionState().Used0RTT {
		t.Fatal("resumption did not use 0-RTT; the refusal cannot be exercised")
	}
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "the early message frame was not refused and counted",
		func() bool { return receiver.tr.zeroRTTRefusals.Load() >= 1 })
	if got := receiver.h.batchCount.Load(); got != 0 {
		t.Fatalf("the handler received %d batches sent as early data", got)
	}
}

// TestEarlyData_Snapshot0RTTRefused pins the snapshot branch's refusal of
// early data (processSnapshotHeader): a snapshot header that arrives over
// 0-RTT is rejected as snapshotRejectPolicy, counted unattributed (shard 0),
// and never reaches the handler. Snapshot data persists to disk and feeds
// InstallSnapshot, so a replayed flight must not run. A member sends no
// tickets, so the receiver is made to (issueTickets).
func TestEarlyData_Snapshot0RTTRefused(t *testing.T) {
	mtls := testMTLSConfig(t)
	rec := &dropRecorder{}
	receiver := newPeerNode(t, mtls, nil, func(c *Config) {
		c.Enable0RTT = true
		c.Metrics = rec
	})
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	pair.client = issueTickets(receiver, pair.client)
	addr := receiver.addr()
	qcfg := &quic.Config{MaxIdleTimeout: 10 * time.Second, HandshakeIdleTimeout: 5 * time.Second, Allow0RTT: true}
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()

	warm, err := quic.DialAddrEarly(ctx, addr, pair.client, qcfg)
	if err != nil {
		t.Fatalf("warm-up dial: %v", err)
	}
	<-warm.HandshakeComplete()
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "no session ticket cached after the warm-up handshake",
		func() bool {
			_, ok := pair.client.ClientSessionCache.Get("127.0.0.1")
			return ok
		})
	_ = warm.CloseWithError(0, "warm-up done")

	early, err := quic.DialAddrEarly(ctx, addr, pair.client, qcfg)
	if err != nil {
		t.Fatalf("early dial: %v", err)
	}
	defer func() { _ = early.CloseWithError(0, "done") }()
	stream, err := early.OpenStream()
	if err != nil {
		t.Fatalf("open the snapshot stream: %v", err)
	}
	hdr := SnapshotHeader{ShardID: 7, ReplicaID: 1, Index: 10, Term: 1, ChunkCount: 1, From: 2}
	var hdrBuf [SnapshotHeaderSize]byte
	if _, err := hdr.MarshalTo(hdrBuf[:]); err != nil {
		t.Fatalf("marshal the snapshot header: %v", err)
	}
	if err := WriteFrame(stream, hdrBuf[:], FlagSnapshot); err != nil {
		t.Fatalf("write the early snapshot header: %v", err)
	}
	select {
	case <-early.HandshakeComplete():
	case <-ctx.Done():
		t.Fatal("the resumed handshake never completed")
	}
	if !early.ConnectionState().Used0RTT {
		t.Fatal("resumption did not use 0-RTT; the refusal cannot be exercised")
	}
	pollUntil(t, 5*time.Second, 5*time.Millisecond, "the early snapshot header was not rejected",
		func() bool { return len(rec.rejects()) >= 1 })
	got := rec.rejects()
	if len(got) != 1 || got[0].shardID != 0 || got[0].reason != string(snapshotRejectPolicy) {
		t.Fatalf("IncSnapshotsRejected calls = %+v, want one {shard 0, %q}", got, snapshotRejectPolicy)
	}
	if n := receiver.h.snapshotCount.Load(); n != 0 {
		t.Fatalf("the handler received %d snapshots sent as early data", n)
	}
}

// TestEarlyData_ReconnectingNodeSendsNone: a node with Enable0RTT that dials a
// peer again neither resumes its TLS session nor sends early data: the new
// connection is a full handshake that did not use 0-RTT, and the peer's
// message path refused nothing.
func TestEarlyData_ReconnectingNodeSendsNone(t *testing.T) {
	mtls := testMTLSConfig(t)
	zeroRTT := func(c *Config) { c.Enable0RTT = true }
	a := newPeerNode(t, mtls, nil, zeroRTT)
	b := newPeerNode(t, mtls, nil, zeroRTT)
	target := b.addr()
	a.reg.Register(1, 2, target)
	delivered := func(after int64, what string) {
		t.Helper()
		pollUntil(t, peerProofTestDeadline, 20*time.Millisecond, what, func() bool {
			a.replicate(1, 2)
			return b.h.batchCount.Load() > after
		})
	}
	delivered(0, "no message reached the peer over the first connection")
	pooled := func() *quic.Conn {
		a.tr.connMu.Lock()
		defer a.tr.connMu.Unlock()
		return a.tr.conns[target]
	}
	first := pooled()
	if first == nil {
		t.Fatal("no pooled connection after the first dial")
	}
	if !a.tr.CloseTarget(target) {
		t.Fatal("CloseTarget found no connection to close")
	}
	// A message still in flight on the first connection can arrive after
	// CloseTarget, so a delivery alone does not show that the second dial
	// has happened: wait for its connection before counting deliveries.
	var second *quic.Conn
	pollUntil(t, peerProofTestDeadline, 20*time.Millisecond,
		"no second connection was pooled for the peer after CloseTarget", func() bool {
			a.replicate(1, 2)
			second = pooled()
			return second != nil && second != first
		})
	before := b.h.batchCount.Load()
	delivered(before, "no message reached the peer over the second connection")
	if got := pooled(); got != second {
		t.Fatal("the second connection was replaced before the delivery over it")
	}
	cs := second.ConnectionState()
	if cs.TLS.DidResume {
		t.Fatal("the second dial resumed the TLS session")
	}
	if cs.Used0RTT {
		t.Fatal("the second connection sent early data")
	}
	if got := b.tr.zeroRTTRefusals.Load(); got != 0 {
		t.Fatalf("the peer refused %d message frames that arrived as early data", got)
	}
}

// TestHeldReadsConn_RecordsFailedWrite: a failed write followed by a good one
// is caught by writeFaults, and only the good write's 0-RTT packet counts.
func TestHeldReadsConn_RecordsFailedWrite(t *testing.T) {
	udp, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	held := newHeldReadsConn(udp)
	defer func() { _ = held.Close() }()
	// One QUIC v1 0-RTT long-header packet: empty connection IDs, a
	// one-byte Length and a one-byte payload.
	datagram := []byte{0xc0 | 1<<4, 0, 0, 0, 1, 0, 0, 1, 0}
	if n := zeroRTTPackets(datagram); n != 1 {
		t.Fatalf("the test datagram holds %d 0-RTT packets, want 1", n)
	}
	if err := held.writeFaults(); err != nil {
		t.Fatalf("before any write: %v", err)
	}
	held.failWrites.Store(1)
	if _, err := held.WriteTo(datagram, udp.LocalAddr()); !errors.Is(err, errInjectedWrite) {
		t.Fatalf("the injected write returned %v, want %v", err, errInjectedWrite)
	}
	if _, err := held.WriteTo(datagram, udp.LocalAddr()); err != nil {
		t.Fatalf("the good write failed: %v", err)
	}
	if err := held.writeFaults(); err == nil {
		t.Fatal("the failed write was not caught")
	}
	if got := held.zeroRTTWritten.Load(); got != 1 {
		t.Fatalf("%d 0-RTT packets counted as written, want 1 (the good write's)", got)
	}
}
