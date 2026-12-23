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
		return writePeerProofFrame(s, proof)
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
		if err := writePeerProofFrame(s, captured); err != nil {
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
