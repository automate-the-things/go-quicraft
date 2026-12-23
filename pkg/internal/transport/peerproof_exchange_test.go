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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// signingVerifier is the test hook: it signs the binding with its own key
// and checks a peer's proof with the peer's public key. It names no
// algorithm to the transport, which only carries the bytes.
type signingVerifier struct {
	key     ed25519.PrivateKey
	peerPub ed25519.PublicKey
	proves  atomic.Int32
	mu      sync.Mutex
	gotLeaf *x509.Certificate
	proofs  [][]byte // every proof handed to Verify
}

func (v *signingVerifier) Prove(_ context.Context, binding []byte) ([]byte, error) {
	v.proves.Add(1)
	return ed25519.Sign(v.key, binding), nil
}

func (v *signingVerifier) Verify(_ context.Context, chain []*x509.Certificate, binding, proof []byte) error {
	v.mu.Lock()
	v.proofs = append(v.proofs, append([]byte(nil), proof...))
	if len(chain) > 0 {
		v.gotLeaf = chain[0]
	}
	v.mu.Unlock()
	if len(chain) == 0 {
		return errors.New("no chain")
	}
	if !ed25519.Verify(v.peerPub, binding, proof) {
		return errors.New("bad signature")
	}
	return nil
}

// signingPair returns two hooks that accept each other's proofs.
func signingPair(t *testing.T) (dialer, acceptor *signingVerifier) {
	t.Helper()
	dPub, dKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	aPub, aKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &signingVerifier{key: dKey, peerPub: aPub}, &signingVerifier{key: aKey, peerPub: dPub}
}

// hookFunc adapts two functions to PeerVerifier.
type hookFunc struct {
	prove  func(ctx context.Context, binding []byte) ([]byte, error)
	verify func(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error
}

func (h hookFunc) Prove(ctx context.Context, b []byte) ([]byte, error) { return h.prove(ctx, b) }
func (h hookFunc) Verify(ctx context.Context, c []*x509.Certificate, b, p []byte) error {
	return h.verify(ctx, c, b, p)
}

// exchangeSide runs one end of the exchange on its connection.
type exchangeSide func(ctx context.Context, conn *quic.Conn) error

func hooked(v PeerVerifier, dialer bool) exchangeSide {
	return func(ctx context.Context, conn *quic.Conn) error {
		if dialer {
			return verifyPeerOutbound(ctx, conn, v, DefaultWireWindow())
		}
		return verifyPeerInbound(ctx, conn, v, DefaultWireWindow())
	}
}

// runExchange makes one real QUIC connection with the transport's mTLS
// configuration and runs dial on the dialer's end and accept on the
// acceptor's, each bounded by bound. An end whose side fails closes the
// connection with QUICErrPeerProof, as the transport does.
func runExchange(t *testing.T, bound time.Duration, dial, accept exchangeSide) (dialErr, acceptErr error) {
	t.Helper()
	pair, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", pair.server, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("quic.ListenAddr: %v", err)
	}
	defer func() { _ = ln.Close() }()
	outer, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	acceptDone := make(chan error, 1)
	// accepted closes once the listener hands the connection over. The
	// dialing side waits for it before its exchange: quic-go surfaces a
	// server connection only when the server's handshake completes, and a
	// dialer that refuses at once (a failing Prove) would otherwise close the
	// connection before then, so ln.Accept would wait out the whole test.
	accepted := make(chan struct{})
	go func() {
		conn, err := ln.Accept(outer)
		if err != nil {
			acceptDone <- err
			return
		}
		close(accepted)
		ctx, c := context.WithTimeout(outer, bound)
		defer c()
		err = accept(ctx, conn)
		if err != nil {
			_ = conn.CloseWithError(QUICErrPeerProof, closeReasonRedacted)
		}
		acceptDone <- err
		<-outer.Done()
		_ = conn.CloseWithError(0, "")
	}()
	client := pair.client.Clone()
	client.ClientSessionCache = nil
	conn, err := quic.DialAddr(outer, ln.Addr().String(), client, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	select {
	case <-accepted:
	case err := <-acceptDone:
		t.Fatalf("the listener never surfaced the connection: %v", err)
	}
	ctx, c := context.WithTimeout(outer, bound)
	defer c()
	dialErr = dial(ctx, conn)
	if dialErr != nil {
		_ = conn.CloseWithError(QUICErrPeerProof, closeReasonRedacted)
	}
	select {
	case acceptErr = <-acceptDone:
	case <-outer.Done():
		t.Fatal("the acceptor never finished")
	}
	return dialErr, acceptErr
}

// wantReason checks err is a *PeerVerificationError with reason r.
func wantReason(t *testing.T, side string, err error, r PeerVerificationReason) {
	t.Helper()
	var pv *PeerVerificationError
	if !errors.As(err, &pv) || !errors.Is(err, ErrPeerVerification) {
		t.Fatalf("%s: err = %v, want a *PeerVerificationError", side, err)
	}
	if pv.Reason != r {
		t.Fatalf("%s: reason = %q, want %q (%v)", side, pv.Reason, r, err)
	}
}

func TestPeerProof_BothSidesPass(t *testing.T) {
	d, a := signingPair(t)
	dErr, aErr := runExchange(t, 10*time.Second, hooked(d, true), hooked(a, false))
	if dErr != nil || aErr != nil {
		t.Fatalf("dialer %v, acceptor %v", dErr, aErr)
	}
	if d.proves.Load() != 1 || a.proves.Load() != 1 || len(d.proofs) != 1 || len(a.proofs) != 1 {
		t.Fatalf("hook calls: dialer prove %d verify %d, acceptor prove %d verify %d",
			d.proves.Load(), len(d.proofs), a.proves.Load(), len(a.proofs))
	}
	if d.gotLeaf == nil || a.gotLeaf == nil {
		t.Fatal("a hook was not handed the peer's verified chain")
	}
}

// The acceptor refuses the dialer's proof: the acceptor reports the hook's
// refusal, the dialer the peer's close, and the acceptor never proves.
func TestPeerProof_FailingProofRefused_Inbound(t *testing.T) {
	d, a := signingPair(t)
	a.peerPub = a.key.Public().(ed25519.PublicKey) // expects a key the dialer lacks
	dErr, aErr := runExchange(t, 10*time.Second, hooked(d, true), hooked(a, false))
	wantReason(t, "acceptor", aErr, PeerVerificationHookRefused)
	wantReason(t, "dialer", dErr, PeerVerificationRefusedByPeer)
	if a.proves.Load() != 0 {
		t.Fatal("the acceptor proved to a peer it refused")
	}
}

// The dialer refuses the acceptor's proof.
func TestPeerProof_FailingProofRefused_Outbound(t *testing.T) {
	d, a := signingPair(t)
	d.peerPub = d.key.Public().(ed25519.PublicKey)
	dErr, aErr := runExchange(t, 10*time.Second, hooked(d, true), hooked(a, false))
	wantReason(t, "dialer", dErr, PeerVerificationHookRefused)
	if aErr != nil {
		t.Fatalf("acceptor: %v (it accepted a good proof)", aErr)
	}
}

// A dialer that sends a message frame first, as a node without a hook does,
// is refused for no proof.
func TestPeerProof_NoProofRefused_Inbound(t *testing.T) {
	_, a := signingPair(t)
	noHookDialer := func(ctx context.Context, conn *quic.Conn) error {
		s, err := conn.OpenStreamSync(ctx)
		if err != nil {
			return err
		}
		if err := WriteFrame(s, []byte("raft"), FlagNone); err != nil {
			return err
		}
		<-conn.Context().Done()
		return nil
	}
	_, aErr := runExchange(t, 10*time.Second, noHookDialer, hooked(a, false))
	wantReason(t, "acceptor", aErr, PeerVerificationNoProof)
	if len(a.proofs) != 0 || a.proves.Load() != 0 {
		t.Fatal("the acceptor's hook was called for a peer that sent no proof")
	}
}

// An acceptor that rejects the proof frame, as a node without a hook does
// (an unknown flag cancels the stream), is refused for no proof.
func TestPeerProof_NoProofRefused_Outbound(t *testing.T) {
	d, _ := signingPair(t)
	noHookAcceptor := func(ctx context.Context, conn *quic.Conn) error {
		s, err := conn.AcceptStream(ctx)
		if err != nil {
			return err
		}
		if _, _, err := ReadFrameHeader(s); !errors.Is(err, ErrUnknownFrameFlags) {
			return err
		}
		s.CancelRead(QUICStreamErrFrameRejected)
		s.CancelWrite(QUICStreamErrFrameRejected)
		return nil
	}
	dErr, _ := runExchange(t, 10*time.Second, hooked(d, true), noHookAcceptor)
	wantReason(t, "dialer", dErr, PeerVerificationNoProof)
	if len(d.proofs) != 0 {
		t.Fatal("the dialer's hook verified a proof that was never sent")
	}
}

// An acceptor that sends the dialer's own proof back is refused: the dialer
// checks it with the acceptor value, not the one it proved over.
func TestPeerProof_ReturnedToItsMakerRefused(t *testing.T) {
	d, _ := signingPair(t)
	d.peerPub = d.key.Public().(ed25519.PublicKey) // would accept its own signature over the right value
	echo := func(ctx context.Context, conn *quic.Conn) error {
		s, err := conn.AcceptStream(ctx)
		if err != nil {
			return err
		}
		proof, err := readPeerProofFrame(s, DefaultWireWindow())
		if err != nil {
			return err
		}
		return writePeerProofFrame(s, DefaultWireWindow(), proof)
	}
	dErr, aErr := runExchange(t, 10*time.Second, hooked(d, true), echo)
	if aErr != nil {
		t.Fatalf("echoing acceptor: %v", aErr)
	}
	wantReason(t, "dialer", dErr, PeerVerificationHookRefused)
}

// A proof captured on one connection and sent on another is refused.
func TestPeerProof_ReplayedFromAnotherConnectionRefused(t *testing.T) {
	d, a := signingPair(t)
	if dErr, aErr := runExchange(t, 10*time.Second, hooked(d, true), hooked(a, false)); dErr != nil || aErr != nil {
		t.Fatalf("first connection: dialer %v, acceptor %v", dErr, aErr)
	}
	captured := a.proofs[0] // the dialer's valid proof on the first connection
	replay := func(ctx context.Context, conn *quic.Conn) error {
		s, err := conn.OpenStreamSync(ctx)
		if err != nil {
			return err
		}
		if err := writePeerProofFrame(s, DefaultWireWindow(), captured); err != nil {
			return err
		}
		<-conn.Context().Done()
		return nil
	}
	_, aErr := runExchange(t, 10*time.Second, replay, hooked(a, false))
	wantReason(t, "acceptor", aErr, PeerVerificationHookRefused)
}

// A hook that fails to prove refuses the connection on its own end.
func TestPeerProof_HookErrorRefused(t *testing.T) {
	_, a := signingPair(t)
	boom := errors.New("signer unavailable")
	failing := hookFunc{
		prove:  func(context.Context, []byte) ([]byte, error) { return nil, boom },
		verify: func(context.Context, []*x509.Certificate, []byte, []byte) error { return nil },
	}
	dErr, aErr := runExchange(t, 10*time.Second, hooked(failing, true), hooked(a, false))
	wantReason(t, "dialer", dErr, PeerVerificationProveFailed)
	if !errors.Is(dErr, boom) {
		t.Fatalf("dialer error lost the hook's cause: %v", dErr)
	}
	if aErr == nil {
		t.Fatal("the acceptor passed a peer that sent no proof")
	}
}

// A hook that never returns is abandoned at the bound and the peer refused.
func TestPeerProof_TimedOutRefused(t *testing.T) {
	d, _ := signingPair(t)
	release := make(chan struct{})
	defer close(release)
	stuck := hookFunc{
		prove: func(context.Context, []byte) ([]byte, error) { return []byte("p"), nil },
		verify: func(context.Context, []*x509.Certificate, []byte, []byte) error {
			<-release // ignores ctx on purpose
			return nil
		},
	}
	start := time.Now()
	_, aErr := runExchange(t, 300*time.Millisecond, hooked(d, true), hooked(stuck, false))
	wantReason(t, "acceptor", aErr, PeerVerificationTimedOut)
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("the exchange took %v, past its bound", took)
	}
}

// TestPeerProof_HookCallsCapped: hooks that never return hold at most the
// cap's slots, whatever the number of exchanges; a call that gets no slot
// before its deadline is refused without reaching the hook, and a hook that
// returns frees its slot for the next call.
func TestPeerProof_HookCallsCapped(t *testing.T) {
	const slots = 2
	var inFlight, peak, entered atomic.Int32
	release := make(chan struct{})
	defer close(release)
	inner := hookFunc{
		prove: func(_ context.Context, binding []byte) ([]byte, error) {
			entered.Add(1)
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			if string(binding) == "block" {
				<-release // ignores ctx on purpose
			}
			return []byte("p"), nil
		},
		verify: func(context.Context, []*x509.Certificate, []byte, []byte) error { return nil },
	}
	v := boundPeerVerifier(inner, slots)
	call := func(bound time.Duration, binding string) error {
		ctx, cancel := context.WithTimeout(context.Background(), bound)
		defer cancel()
		return callPeerHook(ctx, func() error {
			_, err := v.Prove(ctx, []byte(binding))
			return err
		})
	}
	for i := 0; i < 3*slots; i++ {
		if err := call(50*time.Millisecond, "block"); err == nil {
			t.Fatalf("call %d: a hook that never returns was not refused", i)
		}
	}
	if got := peak.Load(); got > slots {
		t.Fatalf("%d hook calls outstanding at once, cap %d", got, slots)
	}
	if got := entered.Load(); got != slots {
		t.Fatalf("%d calls reached the hook, want %d: the rest had no slot", got, slots)
	}
	if err := call(50*time.Millisecond, "quick"); err == nil {
		t.Fatal("a call with every slot held was not refused")
	}
	if got := entered.Load(); got != slots {
		t.Fatalf("a call with no slot reached the hook (%d calls)", got)
	}
	release <- struct{}{} // one stuck hook returns
	if err := call(peerProofTestDeadline, "quick"); err != nil {
		t.Fatalf("the slot a returned hook freed was not reused: %v", err)
	}
	tr, err := NewQUICTransport(Config{
		ListenAddress: "127.0.0.1:0",
		DeploymentID:  42,
		MTLSConfig:    testMTLSConfig(t),
		PeerVerifier:  inner,
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	b, ok := tr.peerVerifier.(*boundedPeerVerifier)
	if !ok || cap(b.slots) != maxPeerHookCalls {
		t.Fatalf("the transport's hook is %T, want one bounded at %d calls", tr.peerVerifier, maxPeerHookCalls)
	}
}

// lateCtx is a context whose deadline passes while a hook runs: once late is
// set its Err reports DeadlineExceeded, though its Done channel stays open,
// so the exchange learns of the deadline only by checking.
type lateCtx struct {
	context.Context
	late atomic.Bool
}

func (c *lateCtx) Err() error {
	if c.late.Load() {
		return context.DeadlineExceeded
	}
	return c.Context.Err()
}

// TestPeerProof_SuccessAfterDeadlineRefused: a hook that succeeds after the
// exchange's deadline does not make the exchange succeed, for each hook on
// each side.
func TestPeerProof_SuccessAfterDeadlineRefused(t *testing.T) {
	for _, dialer := range []bool{true, false} {
		for _, hook := range []string{"prove", "verify"} {
			name := map[bool]string{true: "dialer", false: "acceptor"}[dialer] + "/" + hook
			t.Run(name, func(t *testing.T) {
				d, a := signingPair(t)
				own, other := PeerVerifier(a), PeerVerifier(d)
				if dialer {
					own, other = d, a
				}
				lc := &lateCtx{}
				late := hookFunc{
					prove: func(ctx context.Context, b []byte) ([]byte, error) {
						p, err := own.Prove(ctx, b)
						if hook == "prove" {
							lc.late.Store(true)
						}
						return p, err
					},
					verify: func(ctx context.Context, c []*x509.Certificate, b, p []byte) error {
						err := own.Verify(ctx, c, b, p)
						if hook == "verify" {
							lc.late.Store(true)
						}
						return err
					},
				}
				side := func(ctx context.Context, conn *quic.Conn) error {
					lc.Context = ctx
					return hooked(late, dialer)(lc, conn)
				}
				var err error
				if dialer {
					err, _ = runExchange(t, 10*time.Second, side, hooked(other, false))
				} else {
					_, err = runExchange(t, 10*time.Second, hooked(other, true), side)
				}
				wantReason(t, name, err, PeerVerificationTimedOut)
			})
		}
	}
}

// pvEvents records the errors OnPeerVerificationFailed delivered.
type pvEvents struct {
	mu   sync.Mutex
	errs []error
}

func (e *pvEvents) listener() *config.EventListener {
	return &config.EventListener{OnPeerVerificationFailed: func(info config.ConnectionInfo) {
		e.mu.Lock()
		e.errs = append(e.errs, info.Err)
		e.mu.Unlock()
	}}
}

// await waits for the first event and returns its error.
func (e *pvEvents) await(t *testing.T, what string) error {
	t.Helper()
	deadline := time.Now().Add(peerProofTestDeadline)
	for {
		e.mu.Lock()
		if len(e.errs) > 0 {
			err := e.errs[0]
			e.mu.Unlock()
			return err
		}
		e.mu.Unlock()
		if time.Now().After(deadline) {
			t.Fatalf("%s: no OnPeerVerificationFailed event", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestPeerProof_RefusalSurvivesHostileCollectorAndLogger: a metrics collector
// or a log handler that panics on a peer refusal does not stop the refusal
// from reaching OnPeerRefused and OnPeerVerificationFailed, inbound or
// outbound.
func TestPeerProof_RefusalSurvivesHostileCollectorAndLogger(t *testing.T) {
	for _, hostile := range []string{"collector", "logger"} {
		for _, inbound := range []bool{true, false} {
			name := hostile + "/" + map[bool]string{true: "inbound", false: "outbound"}[inbound]
			t.Run(name, func(t *testing.T) {
				mtls := testMTLSConfig(t)
				events := &pvEvents{}
				opts := []func(*Config){func(c *Config) { c.EventListener = events.listener() }}
				if hostile == "collector" {
					opts = append(opts, func(c *Config) { c.Metrics = abnormalDropMetrics{} })
				} else {
					installHostileRecords(t, "transport: peer refused", hostileLogExits["panic"])
				}
				n := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil), opts...)
				peer := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil)) // another key
				if inbound {
					peer.reg.Register(1, 1, n.addr())
					go keepSending(peer, 2, 1, peerProofRefusalWindow)
				} else {
					n.reg.Register(1, 2, peer.addr())
					go keepSending(n, 1, 2, peerProofRefusalWindow)
				}
				waitPeerRefusals(t, n, name)
				var pe *PeerVerificationError
				if err := events.await(t, name); !errors.As(err, &pe) || pe.Inbound != inbound {
					t.Fatalf("event error %v: want a *PeerVerificationError, inbound %v", err, inbound)
				}
			})
		}
	}
}

// TestPeerProof_OutboundEventCarriesPeerVerificationError: the refused dial's
// OnPeerVerificationFailed event carries the *PeerVerificationError itself,
// as config.EventListener promises, not the *DialError the dial returns.
func TestPeerProof_OutboundEventCarriesPeerVerificationError(t *testing.T) {
	mtls := testMTLSConfig(t)
	events := &pvEvents{}
	n := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil), func(c *Config) { c.EventListener = events.listener() })
	peer := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil))
	n.reg.Register(1, 2, peer.addr())
	go keepSending(n, 1, 2, peerProofRefusalWindow)
	err := events.await(t, "dialer")
	pe, ok := err.(*PeerVerificationError)
	if !ok {
		t.Fatalf("event error is %T (%v), want *PeerVerificationError", err, err)
	}
	if pe.Inbound {
		t.Fatalf("event error %v: want an outbound refusal", pe)
	}
}

// TestPeerProof_NoMessageBeforeProof_StreamBeforeProofStream: a dialer that
// opens a stream and writes a real message frame on it before it opens the
// proof stream is refused: the acceptor takes the first stream as the proof
// stream, finds no proof, and its message handler is never called.
func TestPeerProof_NoMessageBeforeProof_StreamBeforeProofStream(t *testing.T) {
	mtls := testMTLSConfig(t)
	v := newSharedKeyVerifier(t, nil)
	node := newPeerNode(t, mtls, newSharedKeyVerifier(t, v.key))
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	client := pair.client.Clone()
	client.ClientSessionCache = nil
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	conn, err := quic.DialAddr(ctx, node.addr(), client, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	early, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open the early stream: %v", err)
	}
	mb := proto.MessageBatch{
		BinVer:       proto.WireVersion,
		DeploymentID: 42,
		Requests:     []proto.Message{{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: 1}},
	}
	payload := make([]byte, mb.Size())
	m, err := mb.MarshalTo(payload)
	if err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	if err := WriteFrame(early, payload[:m], FlagNone); err != nil {
		t.Fatalf("write the early message frame: %v", err)
	}
	if err := verifyPeerOutbound(ctx, conn, v, DefaultWireWindow()); err == nil {
		t.Fatal("a dialer whose first stream held a message passed the exchange")
	}
	waitPeerRefusals(t, node, "acceptor")
	time.Sleep(500 * time.Millisecond)
	if got := node.h.batchCount.Load(); got != 0 {
		t.Fatalf("the handler received %d batches sent before the proof", got)
	}
	wantReason(t, "acceptor", node.refusals()[0], PeerVerificationNoProof)
}
