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
	"fmt"
	"io"
	"runtime"
	"slices"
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
	return hookedAt(v, dialer, DefaultWireWindow())
}

// hookedAt is hooked for a build whose wire window is w.
func hookedAt(v PeerVerifier, dialer bool, w WireWindow) exchangeSide {
	return func(ctx context.Context, conn *quic.Conn) error {
		if dialer {
			return verifyPeerOutbound(ctx, conn, v, w)
		}
		return verifyPeerInbound(ctx, conn, v, w)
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
	// acceptFailed takes only an error of ln.Accept. An accepting side that
	// finishes at once must not be taken for one: its result can be ready
	// together with accepted.
	acceptFailed := make(chan error, 1)
	// accepted closes once the listener hands the connection over. The
	// dialing side waits for it before its exchange: quic-go surfaces a
	// server connection only when the server's handshake completes, and a
	// dialer that refuses at once (a failing Prove) would otherwise close the
	// connection before then, so ln.Accept would wait out the whole test.
	accepted := make(chan struct{})
	go func() {
		conn, err := ln.Accept(outer)
		if err != nil {
			acceptFailed <- err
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
	conn, err := quic.DialAddr(outer, ln.Addr().String(), client, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	select {
	case <-accepted:
	case err := <-acceptFailed:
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

// TestPeerProof_PeerRefusalDuringDialerVerify: the acceptor closes with the
// proof-refused code while the dialer's Verify hook still runs. A hook that
// sees the close and returns its own refusal keeps the hook's reason; a hook
// that waits until the exchange ctx ends reports the peer's refusal.
func TestPeerProof_PeerRefusalDuringDialerVerify(t *testing.T) {
	cases := []struct {
		name  string
		bound time.Duration
		// wait returns once the hook has waited out the peer's close.
		wait func(ctx context.Context, conn *quic.Conn) error
		want PeerVerificationReason
	}{
		{"hook returns its own refusal", 10 * time.Second, func(_ context.Context, conn *quic.Conn) error {
			<-conn.Context().Done()
			return errors.New("refused by the dialer's hook")
		}, PeerVerificationHookRefused},
		{"hook ended by the ctx", 2 * time.Second, func(ctx context.Context, _ *quic.Conn) error {
			<-ctx.Done()
			return ctx.Err()
		}, PeerVerificationRefusedByPeer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, a := signingPair(t)
			entered := make(chan struct{})
			var dconn *quic.Conn
			dv := hookFunc{
				prove: d.Prove,
				verify: func(ctx context.Context, _ []*x509.Certificate, _, _ []byte) error {
					close(entered)
					return tc.wait(ctx, dconn)
				},
			}
			dial := func(ctx context.Context, conn *quic.Conn) error {
				dconn = conn
				return verifyPeerOutbound(ctx, conn, dv, DefaultWireWindow())
			}
			accept := func(ctx context.Context, conn *quic.Conn) error {
				go func() { _ = verifyPeerInbound(ctx, conn, a, DefaultWireWindow()) }()
				select {
				case <-entered:
				case <-ctx.Done():
					return fmt.Errorf("the dialer never entered its Verify hook: %w", ctx.Err())
				}
				_ = conn.CloseWithError(QUICErrPeerProof, closeReasonRedacted)
				return nil
			}
			dErr, aErr := runExchange(t, tc.bound, dial, accept)
			if aErr != nil {
				t.Fatal(aErr)
			}
			wantReason(t, "dialer", dErr, tc.want)
		})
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
	// The dialer outlives the acceptor's bound: a dialer that timed out at
	// the same moment could close with the proof-refused code first, and the
	// acceptor would then rightly report the peer's refusal.
	dial := func(_ context.Context, conn *quic.Conn) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return verifyPeerOutbound(ctx, conn, d, DefaultWireWindow())
	}
	start := time.Now()
	_, aErr := runExchange(t, 300*time.Millisecond, dial, hooked(stuck, false))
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
				// called counts the hostile collector's, or the hostile log
				// handler's, calls for a refusal.
				var called *atomic.Int32
				if hostile == "collector" {
					called = new(atomic.Int32)
					opts = append(opts, func(c *Config) { c.Metrics = countingViolationMetrics{n: called} })
				} else {
					called = installHostileRecords(t, "transport: peer refused", hostileLogExits["panic"])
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
				// The log line is written on the diagnostics worker, so
				// it is waited for, with a bound.
				awaitCount(t, called, 1, "the hostile "+hostile+" was never called for the refusal")
			})
		}
	}
}

// countingViolationMetrics counts the protocol-violation drops it is told
// of, then runs exit, or panics, as abnormalDropMetrics does; other drops it
// ignores.
type countingViolationMetrics struct {
	noopTransportMetrics
	n    *atomic.Int32
	exit func() // nil: panic
}

func (c countingViolationMetrics) IncMessagesDropped(_, _ uint64, reason string) {
	if reason != dropReasonProtocolViolation {
		return
	}
	c.n.Add(1)
	if c.exit != nil {
		c.exit()
	}
	panic("metrics callback panicked")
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
	// The node refuses the connection as soon as it reads bytes that are no
	// proof, which can be before this call has written the whole frame.
	var refused *quic.ApplicationError
	if err := WriteFrame(early, payload[:m], FlagNone); err != nil &&
		(!errors.As(err, &refused) || !refused.Remote || refused.ErrorCode != QUICErrPeerProof) {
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

// TestPeerProof_AdjacentWireWindows: the exchange passes in both directions
// between a build that has moved to a new frame version and one a version
// behind, as it must for a rolling upgrade: each proof frame carries the
// window's previous version, which both read. The shifted pair, whose
// versions both differ from this build's WireVersion, also catches a frame
// stamped with the constant.
func TestPeerProof_AdjacentWireWindows(t *testing.T) {
	pairs := []struct{ newer, older WireWindow }{
		{WireWindow{FrameCurrent: 2, FramePrevious: 1}, WireWindow{FrameCurrent: 1, FramePrevious: 1}},
		{
			WireWindow{FrameCurrent: WireVersion + 2, FramePrevious: WireVersion + 1},
			WireWindow{FrameCurrent: WireVersion + 1, FramePrevious: WireVersion + 1},
		},
	}
	for _, p := range pairs {
		for _, newerDials := range []bool{true, false} {
			name := fmt.Sprintf("newer{%d,%d}/older{%d,%d}/newer-dials=%v",
				p.newer.FrameCurrent, p.newer.FramePrevious, p.older.FrameCurrent, p.older.FramePrevious, newerDials)
			t.Run(name, func(t *testing.T) {
				d, a := signingPair(t)
				dw, aw := p.newer, p.older
				if !newerDials {
					dw, aw = aw, dw
				}
				dErr, aErr := runExchange(t, 10*time.Second, hookedAt(d, true, dw), hookedAt(a, false, aw))
				if dErr != nil || aErr != nil {
					t.Fatalf("dialer %v, acceptor %v", dErr, aErr)
				}
			})
		}
	}
}

// TestPeerProof_ConnectionLostIsNotRefusal: a connection one side closes
// after the handshake and before its proof fails the exchange on both sides
// with errPeerProofConnLost, never a *PeerVerificationError.
func TestPeerProof_ConnectionLostIsNotRefusal(t *testing.T) {
	for _, closer := range []string{"dialer", "acceptor"} {
		t.Run(closer, func(t *testing.T) {
			d, a := signingPair(t)
			closing := func(side exchangeSide) exchangeSide {
				return func(ctx context.Context, conn *quic.Conn) error {
					_ = conn.CloseWithError(0, "going away")
					return side(ctx, conn)
				}
			}
			dial, accept := hooked(d, true), hooked(a, false)
			if closer == "dialer" {
				dial = closing(dial)
			} else {
				accept = closing(accept)
			}
			dErr, aErr := runExchange(t, 10*time.Second, dial, accept)
			for side, err := range map[string]error{"dialer": dErr, "acceptor": aErr} {
				if !errors.Is(err, errPeerProofConnLost) {
					t.Fatalf("%s: err = %v, want errPeerProofConnLost", side, err)
				}
				if _, refused := errors.AsType[*PeerVerificationError](err); refused {
					t.Fatalf("%s: a lost connection was reported as a refusal: %v", side, err)
				}
			}
		})
	}
}

// TestPeerProof_ConnectionLostNotReported_Transport: a dialer that closes
// its connection after the handshake and before its proof, and an acceptor
// that does the same to a hooked node's dial, leave the hooked node with no
// refusal counted, no OnPeerRefused and no OnPeerVerificationFailed; the
// outbound dial is not remembered as a refusal either.
func TestPeerProof_ConnectionLostNotReported_Transport(t *testing.T) {
	for _, inbound := range []bool{true, false} {
		t.Run(map[bool]string{true: "inbound", false: "outbound"}[inbound], func(t *testing.T) {
			mtls := testMTLSConfig(t)
			events := &pvEvents{}
			n := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil),
				func(c *Config) { c.EventListener = events.listener() })
			pair, err := buildMTLSTLS(mtls, nil)
			if err != nil {
				t.Fatalf("buildMTLSTLS: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
			defer cancel()
			if inbound {
				client := pair.client.Clone()
				conn, err := quic.DialAddr(ctx, n.addr(), client, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
				if err != nil {
					t.Fatalf("dial: %v", err)
				}
				_ = conn.CloseWithError(0, "going away")
			} else {
				ln, err := quic.ListenAddr("127.0.0.1:0", pair.server, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
				if err != nil {
					t.Fatalf("quic.ListenAddr: %v", err)
				}
				defer func() { _ = ln.Close() }()
				n.reg.Register(1, 2, ln.Addr().String())
				n.replicate(1, 2)
				conn, err := ln.Accept(ctx)
				if err != nil {
					t.Fatalf("accept: %v", err)
				}
				_ = conn.CloseWithError(0, "going away")
			}
			// Nothing signals an exchange that ended without a report, so
			// the node is given time in which a report would have come.
			time.Sleep(time.Second)
			if got := n.tr.PeerRefusals(); got != 0 {
				t.Fatalf("%d refusals counted for a connection that went away", got)
			}
			if r := n.refusals(); len(r) != 0 {
				t.Fatalf("OnPeerRefused saw %v for a connection that went away", r)
			}
			events.mu.Lock()
			got := append([]error(nil), events.errs...)
			events.mu.Unlock()
			if len(got) != 0 {
				t.Fatalf("OnPeerVerificationFailed saw %v for a connection that went away", got)
			}
			n.tr.dialRefusals.Range(func(k, _ any) bool {
				t.Fatalf("the lost dial was remembered as a refusal: %v", k)
				return false
			})
		})
	}
}

// closingReader passes reads on to r and runs closes before the first read that
// starts once it has handed out after bytes.
type closingReader struct {
	r      io.Reader
	after  int
	closes func()
}

func (r *closingReader) Read(p []byte) (int, error) {
	if r.after <= 0 && r.closes != nil {
		r.closes()
		r.closes = nil
	}
	n, err := r.r.Read(p)
	r.after -= n
	return n, err
}

// TestPeerProofFrame_StreamAndConnectionEndBeforeTheRead: the peer's stream has
// ended, or was reset, and the connection has closed as well before this end
// reads the rest of a frame, so the read reports the connection and not the end
// of the stream. An end that is known to be inside the frame is a malformed
// frame all the same. Where it may be at the end of a whole frame, because the
// header was not read or the frame is complete, the connection was lost, as it
// was when no frame was begun or the stream was reset.
func TestPeerProofFrame_StreamAndConnectionEndBeforeTheRead(t *testing.T) {
	eachFrameVersion(t, func(t *testing.T, dialer bool, version byte, limit uint32) {
		const longer = 2 * peerFrameScratch
		whole := peerProofFrameBytes(FlagPeerProof, longer, append([]byte{version}, make([]byte, longer-1)...))
		for _, tc := range []struct {
			name  string
			sent  []byte
			read  int // the bytes of the frame read before the connection closes
			reset bool
			lost  bool
		}{
			{name: "part of the header", sent: whole[:2]},
			{name: "header short of a byte", sent: whole[:FrameHeaderSize-1]},
			{name: "first piece of the payload", sent: whole[:FrameHeaderSize+2], read: FrameHeaderSize},
			{name: "later piece of the payload", sent: whole[:len(whole)-1], read: FrameHeaderSize + peerFrameScratch},
			{name: "no frame begun", lost: true},
			{name: "header not read", sent: whole[:FrameHeaderSize+2], lost: true},
			{name: "whole frame not read", sent: whole, lost: true},
			{name: "rest of a whole frame", sent: whole, read: FrameHeaderSize, lost: true},
			{name: "stream reset", sent: whole[:2], reset: true, lost: true},
		} {
			for _, second := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/second frame=%v", tc.name, second), func(t *testing.T) {
					dialConn, acceptConn := connWithStreamLimit(t, 1)
					conn, peer := acceptConn, dialConn
					if dialer {
						conn, peer = dialConn, acceptConn
					}
					ctx, cancel := context.WithTimeout(conn.Context(), peerProofTestDeadline)
					defer cancel()
					x := &peerExchange{ctx: ctx, conn: conn, inbound: !dialer, win: DefaultWireWindow()}

					first := peerProofFrameBytes(FlagPeerProof, 2, []byte{version, 'p'})
					send := func(s *quic.Stream) {
						t.Helper()
						sent := tc.sent
						if second {
							sent = slices.Concat(first, sent)
						}
						if _, err := s.Write(sent); err != nil {
							t.Fatalf("write the frames: %v", err)
						}
						if tc.reset {
							s.CancelWrite(0)
						} else if err := s.Close(); err != nil {
							t.Fatalf("end the stream: %v", err)
						}
					}
					if !dialer {
						s, err := peer.OpenStreamSync(ctx)
						if err != nil {
							t.Fatalf("open the proof stream: %v", err)
						}
						send(s)
					}
					release, err := x.open()
					if err != nil {
						t.Fatalf("open: %v", err)
					}
					defer release()
					if dialer {
						// The acceptor learns of the stream with the first byte on it.
						if _, err := x.stream.Write([]byte{0}); err != nil {
							t.Fatalf("write the first byte: %v", err)
						}
						s, err := peer.AcceptStream(ctx)
						if err != nil {
							t.Fatalf("accept the proof stream: %v", err)
						}
						send(s)
					}

					if second && !tc.reset {
						if _, err := readPeerFrame(x.stream, x.win, version, limit); err != nil {
							t.Fatalf("read the first frame: %v", err)
						}
					}
					r := &closingReader{r: x.stream, after: tc.read, closes: func() {
						ended := make(chan struct{})
						any(x.stream).(interface{ SetReceiveFinalSizeCallback(func(int64)) }).
							SetReceiveFinalSizeCallback(func(int64) { close(ended) })
						select {
						case <-ended:
						case <-ctx.Done():
							t.Error("the end of the stream never arrived")
						}
						_ = peer.CloseWithError(0, "going away")
						<-conn.Context().Done()
					}}
					_, err = readPeerFrame(r, x.win, version, limit)
					if err == nil {
						t.Fatal("a frame was read from the closed connection")
					}
					err = x.fail(PeerVerificationNoProof, err)
					if !tc.lost {
						wantReason(t, sideName(dialer), err, PeerVerificationNoProof)
					} else if !errors.Is(err, errPeerProofConnLost) {
						t.Fatalf("err = %v, want errPeerProofConnLost", err)
					}
				})
			}
		}
	})
}

// pastDeadlineCtx reports a deadline already passed once passed is set,
// while its Err stays nil: the window between a deadline and the timer that
// cancels the context.
type pastDeadlineCtx struct {
	context.Context
	passed atomic.Bool
}

func (c *pastDeadlineCtx) Deadline() (time.Time, bool) {
	if c.passed.Load() {
		return time.Now().Add(-time.Second), true
	}
	return c.Context.Deadline()
}

// TestPeerProof_DeadlinePassedBeforeCancelRefused: a hook that succeeds
// after the exchange's deadline has passed, while ctx.Err is still nil, is
// refused as timed out.
func TestPeerProof_DeadlinePassedBeforeCancelRefused(t *testing.T) {
	for _, dialer := range []bool{true, false} {
		for _, hook := range []string{"prove", "verify"} {
			name := map[bool]string{true: "dialer", false: "acceptor"}[dialer] + "/" + hook
			t.Run(name, func(t *testing.T) {
				d, a := signingPair(t)
				own, other := PeerVerifier(a), PeerVerifier(d)
				if dialer {
					own, other = d, a
				}
				pc := &pastDeadlineCtx{}
				late := hookFunc{
					prove: func(ctx context.Context, b []byte) ([]byte, error) {
						p, err := own.Prove(ctx, b)
						if hook == "prove" {
							pc.passed.Store(true)
						}
						return p, err
					},
					verify: func(ctx context.Context, c []*x509.Certificate, b, p []byte) error {
						err := own.Verify(ctx, c, b, p)
						if hook == "verify" {
							pc.passed.Store(true)
						}
						return err
					},
				}
				side := func(ctx context.Context, conn *quic.Conn) error {
					pc.Context = ctx
					err := hooked(late, dialer)(pc, conn)
					if pc.Err() != nil {
						t.Errorf("ctx.Err() = %v: the test needs it nil", pc.Err())
					}
					return err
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

// secondErrCtx is a context whose Err is nil on its first call and
// context.Canceled after it, and whose Done never closes: an exchange that
// ends between a slot's pre-check and the moment the slot is taken.
type secondErrCtx struct {
	context.Context
	calls atomic.Int32
}

func (c *secondErrCtx) Err() error {
	if c.calls.Add(1) > 1 {
		return context.Canceled
	}
	return nil
}

// TestPeerProof_SlotTakenAfterExchangeEnded: a hook slot taken after the
// exchange ended is given back, and the hook is not called.
func TestPeerProof_SlotTakenAfterExchangeEnded(t *testing.T) {
	var called atomic.Int32
	inner := hookFunc{
		prove: func(context.Context, []byte) ([]byte, error) {
			called.Add(1)
			return []byte("p"), nil
		},
		verify: func(context.Context, []*x509.Certificate, []byte, []byte) error {
			called.Add(1)
			return nil
		},
	}
	b := boundPeerVerifier(inner, 1).(*boundedPeerVerifier)
	calls := map[string]func(ctx context.Context) error{
		"prove": func(ctx context.Context) error {
			_, err := b.Prove(ctx, []byte("binding"))
			return err
		},
		"verify": func(ctx context.Context) error {
			return b.Verify(ctx, nil, []byte("binding"), []byte("proof"))
		},
	}
	for name, call := range calls {
		ctx := &secondErrCtx{Context: context.Background()}
		if err := call(ctx); !errors.Is(err, errPeerHookBusy) || !errors.Is(err, context.Canceled) {
			t.Fatalf("%s: err = %v, want errPeerHookBusy wrapping context.Canceled", name, err)
		}
		if got := called.Load(); got != 0 {
			t.Fatalf("%s: the hook was called %d times after the exchange ended", name, got)
		}
		if got := len(b.slots); got != 0 {
			t.Fatalf("%s: %d slots still held", name, got)
		}
	}
}

// TestPeerProof_RefusalReportSurvivesGoexit: an OnPeerRefused callback, or a
// metrics collector, that calls runtime.Goexit for an outbound refusal skips
// neither the dial's OnPeerVerificationFailed and OnConnectionFailed events
// nor the refusal's cooldown.
func TestPeerProof_RefusalReportSurvivesGoexit(t *testing.T) {
	for _, exit := range []string{"OnPeerRefused", "collector"} {
		t.Run(exit, func(t *testing.T) {
			var verifyFailed, connFailed, exits atomic.Int32
			opts := []func(*Config){func(c *Config) {
				c.EventListener = &config.EventListener{
					OnPeerVerificationFailed: func(config.ConnectionInfo) { verifyFailed.Add(1) },
					OnConnectionFailed:       func(config.ConnectionInfo) { connFailed.Add(1) },
				}
			}}
			if exit == "OnPeerRefused" {
				opts = append(opts, func(c *Config) {
					c.OnPeerRefused = func(string, error) {
						exits.Add(1)
						runtime.Goexit()
					}
				})
			} else {
				opts = append(opts, func(c *Config) {
					c.Metrics = countingViolationMetrics{n: &exits, exit: runtime.Goexit}
				})
			}
			mtls := testMTLSConfig(t)
			n := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil), opts...)
			peer := newPeerNode(t, mtls, newSharedKeyVerifier(t, nil)) // another key
			n.reg.Register(1, 2, peer.addr())
			n.replicate(1, 2)
			awaitCount(t, &exits, 1, "the exiting "+exit+" was never called")
			awaitCount(t, &verifyFailed, 1, "no OnPeerVerificationFailed after the exit")
			awaitCount(t, &connFailed, 1, "no OnConnectionFailed after the exit")
			pollUntil(t, 5*time.Second, time.Millisecond, "the refusal's cooldown was skipped", func() bool {
				remembered := false
				n.tr.dialRefusals.Range(func(_, _ any) bool {
					remembered = true
					return false
				})
				return remembered
			})
		})
	}
}
