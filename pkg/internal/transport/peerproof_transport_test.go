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
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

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
	// The reason numbers are fixed, and 8 stays unassigned.
	if PeerVerificationNoProof != 1 || PeerVerificationRefusedByPeer != 7 || PeerVerificationNoBinding != 9 {
		t.Fatalf("reason numbers moved: NoProof=%d RefusedByPeer=%d NoBinding=%d, want 1, 7 and 9",
			PeerVerificationNoProof, PeerVerificationRefusedByPeer, PeerVerificationNoBinding)
	}
	if got := PeerVerificationReason(8).String(); got != "unknown reason 8" {
		t.Fatalf("the reserved reason 8 is named %q", got)
	}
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

// TestEarlyData_ReconnectingNodeSendsNone: a node that dials a
// peer again neither resumes its TLS session nor sends early data: the new
// connection is a full handshake that did not use 0-RTT.
func TestEarlyData_ReconnectingNodeSendsNone(t *testing.T) {
	mtls := testMTLSConfig(t)
	a := newPeerNode(t, mtls, nil)
	b := newPeerNode(t, mtls, nil)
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
}
