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

// Peer verification (SPEC row peer-verification-hook, docs/plans/1712.md).
//
// When the host supplies a peer-verification hook, each end of a transport
// connection proves itself over a value only that connection has, and
// checks the proof the other end sent over the matching value. The values
// are TLS 1.3 exporter values (RFC 8446 section 7.5) read with two fixed,
// private-use labels (RFC 5705 section 4), one per direction: the dialer
// proves over the dialer value and the acceptor checks it with the same
// value; the acceptor proves over the acceptor value and the dialer checks
// it with that one. A proof returned to its maker is therefore checked
// against the other value, and a proof taken from another connection is
// checked against a value that depends on another handshake. Both fail.
//
// The proof travels in one peer-proof frame: the 8-byte frame header with
// FlagPeerProof alone and an accepted frame version, then a payload of one
// proof-version byte (PeerProofVersion) and the proof, 1 to
// MaxPeerProofSize bytes. The transport never reads the proof: it carries
// bytes and names no algorithm. A change to the frame layout or to a label
// is a new proof version, not a WireVersion move: the frame is no part of
// MessageBatch or SnapshotChunk.

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/quic-go/quic-go"
)

// PeerVerifier is the host's peer-verification hook. It is set once, when
// the transport is built, and called once per connection on each end.
// Implementations must be safe for concurrent use and should return when
// ctx is done: the transport stops waiting at that point and refuses the
// peer.
type PeerVerifier interface {
	// Prove returns the proof this node sends on one connection, made over
	// binding, the exporter value this end proves over.
	Prove(ctx context.Context, binding []byte) ([]byte, error)
	// Verify checks the proof the peer sent on the same connection. chain
	// is the peer's verified certificate chain, leaf first; binding is the
	// exporter value the peer proved over. A nil error accepts the peer.
	Verify(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error
}

const (
	// PeerProofDialerLabel is the TLS exporter label of the value the
	// dialer proves over and the acceptor checks the dialer's proof with.
	// Fixed: a change is a new PeerProofVersion.
	PeerProofDialerLabel = "EXPERIMENTAL quicraft peer proof v1 dialer"

	// PeerProofAcceptorLabel is the TLS exporter label of the value the
	// acceptor proves over and the dialer checks the acceptor's proof with.
	// Fixed: a change is a new PeerProofVersion.
	PeerProofAcceptorLabel = "EXPERIMENTAL quicraft peer proof v1 acceptor"

	// PeerProofBindingSize is the length in bytes of each exporter value.
	PeerProofBindingSize = 32

	// PeerProofVersion is the first payload byte of a peer-proof frame: the
	// version of the frame layout and of the two labels. A frame with any
	// other version is refused.
	PeerProofVersion byte = 0x01

	// MaxPeerProofSize is the largest proof, in bytes, a peer-proof frame
	// carries.
	MaxPeerProofSize = 65535

	// maxPeerProofPayload is the largest peer-proof frame payload: the
	// version byte and the largest proof.
	maxPeerProofPayload = 1 + MaxPeerProofSize
)

var (
	// errPeerProofBinding refuses a connection whose TLS state cannot give
	// the exporter values: a handshake that is not complete or not TLS 1.3.
	errPeerProofBinding = errors.New("transport: peer proof binding needs a completed TLS 1.3 handshake")

	// errPeerProofMissing refuses a first frame that is not a peer-proof
	// frame, or one that carries no proof.
	errPeerProofMissing = errors.New("transport: no peer proof")

	// errPeerProofTooLarge refuses a message longer than its limit:
	// MaxPeerProofSize for a proof.
	errPeerProofTooLarge = errors.New("transport: peer proof too large")

	// errPeerProofVersion refuses a peer-proof frame whose version is not
	// the one the reader takes.
	errPeerProofVersion = errors.New("transport: unknown peer proof version")
)

// peerProofBindings holds the two exporter values of one connection.
type peerProofBindings struct {
	dialer   [PeerProofBindingSize]byte
	acceptor [PeerProofBindingSize]byte
}

// peerProofBindingsFor reads the two exporter values from the TLS state of
// a connection, with an empty context. Both ends of one connection read the
// same two values; another connection, even between the same two nodes,
// reads others. A state that is not a completed TLS 1.3 handshake is
// refused.
func peerProofBindingsFor(state tls.ConnectionState) (peerProofBindings, error) {
	var b peerProofBindings
	if !state.HandshakeComplete || state.Version != tls.VersionTLS13 {
		return b, fmt.Errorf("%w: handshake complete %v, version %#04x",
			errPeerProofBinding, state.HandshakeComplete, state.Version)
	}
	for _, v := range []struct {
		label string
		dst   *[PeerProofBindingSize]byte
	}{
		{PeerProofDialerLabel, &b.dialer},
		{PeerProofAcceptorLabel, &b.acceptor},
	} {
		value, err := state.ExportKeyingMaterial(v.label, []byte{}, PeerProofBindingSize)
		if err != nil {
			return peerProofBindings{}, fmt.Errorf("%w: export %q: %w", errPeerProofBinding, v.label, err)
		}
		if len(value) != PeerProofBindingSize {
			return peerProofBindings{}, fmt.Errorf("%w: export %q returned %d bytes, want %d",
				errPeerProofBinding, v.label, len(value), PeerProofBindingSize)
		}
		copy(v.dst[:], value)
	}
	return b, nil
}

// forRole returns, for the end that dialed (dialer true) or accepted the
// connection, the value it proves over (own) and the value it checks the
// peer's proof with (peer). Each is a fresh copy, so a hook that keeps or
// changes a slice cannot change the other value.
func (b *peerProofBindings) forRole(dialer bool) (own, peer []byte) {
	d := append([]byte(nil), b.dialer[:]...)
	a := append([]byte(nil), b.acceptor[:]...)
	if dialer {
		return d, a
	}
	return a, d
}

// writePeerProofFrame writes one frame of the first version carrying proof
// (see writePeerFrame). An empty proof or one longer than MaxPeerProofSize is
// refused and nothing is written.
func writePeerProofFrame(w io.Writer, win WireWindow, proof []byte) error {
	return writePeerFrame(w, win, PeerProofVersion, MaxPeerProofSize, proof)
}

// writePeerFrame writes one peer-proof frame carrying msg under version, the
// first payload byte, in one write, at the previous frame version of win: the
// version every member of the window, and every build one version on either
// side of it, reads (see WireWindow.sendVersions). An empty msg or one longer
// than limit is refused and nothing is written.
func writePeerFrame(w io.Writer, win WireWindow, version byte, limit uint32, msg []byte) error {
	if len(msg) == 0 {
		return fmt.Errorf("%w: the proof to send is empty", errPeerProofMissing)
	}
	if uint64(len(msg)) > uint64(limit) {
		return fmt.Errorf("%w: %d bytes, limit %d", errPeerProofTooLarge, len(msg), limit)
	}
	buf := make([]byte, FrameHeaderSize+1+len(msg))
	buf[0] = MagicByte0
	buf[1] = MagicByte1
	buf[2] = win.FramePrevious
	buf[3] = byte(FlagPeerProof)
	binary.BigEndian.PutUint32(buf[4:FrameHeaderSize], uint32(1+len(msg)))
	buf[FrameHeaderSize] = version
	copy(buf[FrameHeaderSize+1:], msg)
	if _, err := w.Write(buf); err != nil {
		return fmt.Errorf("transport: write peer proof frame: %w", err)
	}
	return nil
}

// readPeerProofFrame reads one frame of the first version from r and returns
// the proof, at most MaxPeerProofSize bytes (see readPeerFrame).
func readPeerProofFrame(r io.Reader, w WireWindow) ([]byte, error) {
	return readPeerFrame(r, w, PeerProofVersion, MaxPeerProofSize)
}

// readPeerFrame reads one peer-proof frame from r and returns the message it
// carries. The header must carry the magic bytes, a frame version w accepts,
// FlagPeerProof alone and a length that fits a message of limit bytes; the
// payload must start with version and carry at least one more byte. The
// length is checked before the payload is read, and memory is taken as the
// payload arrives, so a peer that only declares a length makes this end
// allocate nothing for it.
func readPeerFrame(r io.Reader, w WireWindow, version byte, limit uint32) ([]byte, error) {
	var header [FrameHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, fmt.Errorf("%w: read peer proof frame header: %w", errPeerProofMissing, err)
	}
	if header[0] != MagicByte0 || header[1] != MagicByte1 {
		return nil, fmt.Errorf("read peer proof frame: %w", ErrInvalidMagic)
	}
	if !w.AcceptsFrame(header[2]) {
		return nil, fmt.Errorf("read peer proof frame: %w",
			&FrameVersionError{Found: header[2], Current: w.FrameCurrent, Previous: w.FramePrevious})
	}
	if flags := FrameFlags(header[3]); flags != FlagPeerProof {
		return nil, fmt.Errorf("%w: first frame flags %#02x, want %#02x alone",
			errPeerProofMissing, byte(flags), byte(FlagPeerProof))
	}
	length := binary.BigEndian.Uint32(header[4:FrameHeaderSize])
	if length == 0 {
		return nil, fmt.Errorf("%w: peer proof frame has no payload", errPeerProofMissing)
	}
	if length-1 > limit {
		return nil, fmt.Errorf("%w: frame payload %d bytes, limit %d",
			errPeerProofTooLarge, length, 1+uint64(limit))
	}
	var buf bytes.Buffer
	if n, err := io.CopyN(&buf, r, int64(length)); err != nil {
		if n > 0 && errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("%w: read peer proof frame payload: %w", errPeerProofMissing, err)
	}
	payload := buf.Bytes()
	if payload[0] != version {
		return nil, fmt.Errorf("%w: version %#02x, this build speaks %#02x",
			errPeerProofVersion, payload[0], version)
	}
	if len(payload) == 1 {
		return nil, fmt.Errorf("%w: peer proof frame carries an empty proof", errPeerProofMissing)
	}
	return payload[1:], nil
}

// errPeerProofNoChain refuses a connection whose TLS state holds no
// verified peer chain to hand to the hook.
var errPeerProofNoChain = errors.New("transport: no verified peer certificate chain")

// verifyPeerOutbound runs the dialer's side of the peer-verification
// exchange on conn, whose handshake is complete: it proves over the dialer
// value, opens the connection's first stream, writes its proof frame, reads
// the acceptor's and has v check it with the acceptor value. ctx bounds
// every wait, hook calls included. A non-nil error is a
// *PeerVerificationError, or errPeerProofConnLost when the connection itself
// ended during the exchange (peerProofConnLost); either way the caller hands
// out no stream on conn.
func verifyPeerOutbound(ctx context.Context, conn *quic.Conn, v PeerVerifier, w WireWindow) error {
	fail := func(reason PeerVerificationReason, err error) error {
		reason = peerProofReason(ctx, conn, reason, err)
		if lost := peerProofConnLost(conn, reason, err); lost != nil {
			return lost
		}
		return &PeerVerificationError{Remote: conn.RemoteAddr().String(), Inbound: false, Reason: reason, Err: err}
	}
	state := conn.ConnectionState().TLS
	bindings, chain, err := peerProofInputs(state)
	if err != nil {
		return fail(PeerVerificationNoBinding, err)
	}
	own, peer := bindings.forRole(true)
	var proof []byte
	if err := callPeerHook(ctx, func() (hookErr error) {
		proof, hookErr = v.Prove(ctx, own)
		return hookErr
	}); err != nil {
		return fail(PeerVerificationProveFailed, fmt.Errorf("prove: %w", err))
	}
	if err := peerProofLate(ctx, "prove"); err != nil {
		return fail(PeerVerificationTimedOut, err)
	}
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		return fail(PeerVerificationNoProof, fmt.Errorf("open the proof stream: %w", err))
	}
	defer boundPeerProofStream(ctx, stream)()
	if err := writePeerProofFrame(stream, w, proof); err != nil {
		reason := PeerVerificationNoProof
		if errors.Is(err, errPeerProofMissing) || errors.Is(err, errPeerProofTooLarge) {
			reason = PeerVerificationProveFailed
		}
		return fail(reason, err)
	}
	got, err := readPeerProofFrame(stream, w)
	if err != nil {
		return fail(PeerVerificationNoProof, err)
	}
	if err := callPeerHook(ctx, func() error { return v.Verify(ctx, chain, peer, got) }); err != nil {
		return fail(PeerVerificationHookRefused, fmt.Errorf("verify: %w", err))
	}
	if err := peerProofLate(ctx, "verify"); err != nil {
		return fail(PeerVerificationTimedOut, err)
	}
	if err := stream.Close(); err != nil {
		return fail(PeerVerificationNoProof, fmt.Errorf("close the proof stream: %w", err))
	}
	if err := peerProofLate(ctx, "the exchange"); err != nil {
		return fail(PeerVerificationTimedOut, err)
	}
	return nil
}

// verifyPeerInbound runs the acceptor's side of the peer-verification
// exchange on conn: it waits for the handshake, accepts the first stream,
// reads the dialer's proof frame and has v check it with the dialer value,
// and only then proves over the acceptor value and writes its own proof
// frame, so a refused peer costs no proof. ctx bounds every wait, hook calls
// included. A non-nil error is a *PeerVerificationError, or
// errPeerProofConnLost when the connection itself ended during the exchange
// (peerProofConnLost); either way the caller reads no other stream of conn.
func verifyPeerInbound(ctx context.Context, conn *quic.Conn, v PeerVerifier, w WireWindow) error {
	fail := func(reason PeerVerificationReason, err error) error {
		reason = peerProofReason(ctx, conn, reason, err)
		if lost := peerProofConnLost(conn, reason, err); lost != nil {
			return lost
		}
		return &PeerVerificationError{Remote: conn.RemoteAddr().String(), Inbound: true, Reason: reason, Err: err}
	}
	select {
	case <-conn.HandshakeComplete():
	case <-ctx.Done():
		return fail(PeerVerificationTimedOut, fmt.Errorf("wait for the handshake: %w", ctx.Err()))
	}
	cs := conn.ConnectionState()
	bindings, chain, err := peerProofInputs(cs.TLS)
	if err != nil {
		return fail(PeerVerificationNoBinding, err)
	}
	own, peer := bindings.forRole(false)
	stream, err := conn.AcceptStream(ctx)
	if err != nil {
		return fail(PeerVerificationNoProof, fmt.Errorf("accept the proof stream: %w", err))
	}
	defer boundPeerProofStream(ctx, stream)()
	got, err := readPeerProofFrame(stream, w)
	if err != nil {
		return fail(PeerVerificationNoProof, err)
	}
	if err := callPeerHook(ctx, func() error { return v.Verify(ctx, chain, peer, got) }); err != nil {
		return fail(PeerVerificationHookRefused, fmt.Errorf("verify: %w", err))
	}
	if err := peerProofLate(ctx, "verify"); err != nil {
		return fail(PeerVerificationTimedOut, err)
	}
	var proof []byte
	if err := callPeerHook(ctx, func() (hookErr error) {
		proof, hookErr = v.Prove(ctx, own)
		return hookErr
	}); err != nil {
		return fail(PeerVerificationProveFailed, fmt.Errorf("prove: %w", err))
	}
	if err := peerProofLate(ctx, "prove"); err != nil {
		return fail(PeerVerificationTimedOut, err)
	}
	if err := writePeerProofFrame(stream, w, proof); err != nil {
		reason := PeerVerificationNoProof
		if errors.Is(err, errPeerProofMissing) || errors.Is(err, errPeerProofTooLarge) {
			reason = PeerVerificationProveFailed
		}
		return fail(reason, err)
	}
	if err := stream.Close(); err != nil {
		return fail(PeerVerificationNoProof, fmt.Errorf("close the proof stream: %w", err))
	}
	if err := peerProofLate(ctx, "the exchange"); err != nil {
		return fail(PeerVerificationTimedOut, err)
	}
	return nil
}

// peerProofInputs reads the two exporter values and the peer's verified
// chain, leaf first, from a connection's TLS state.
func peerProofInputs(state tls.ConnectionState) (peerProofBindings, []*x509.Certificate, error) {
	bindings, err := peerProofBindingsFor(state)
	if err != nil {
		return peerProofBindings{}, nil, err
	}
	if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return peerProofBindings{}, nil, errPeerProofNoChain
	}
	return bindings, append([]*x509.Certificate(nil), state.VerifiedChains[0]...), nil
}

// peerProofReason refines the step's reason from its error: a frame too
// large or of an unknown version, the peer's QUICErrPeerProof close, and a
// done ctx each have their own reason. A peer's QUICErrPeerProof close that
// ended the exchange while this side was inside a hook is read from conn's
// context and reported as refused by the peer, not as timed out, when the
// exchange ctx ended or err is a context error; a hook's own refusal stays
// the hook's.
func peerProofReason(ctx context.Context, conn *quic.Conn, step PeerVerificationReason, err error) PeerVerificationReason {
	var appErr *quic.ApplicationError
	switch {
	case errors.Is(err, errPeerProofTooLarge) && step == PeerVerificationNoProof:
		return PeerVerificationProofTooLarge
	case errors.Is(err, errPeerProofVersion):
		return PeerVerificationUnknownVersion
	case errors.As(err, &appErr) && appErr.Remote && appErr.ErrorCode == QUICErrPeerProof:
		return PeerVerificationRefusedByPeer
	case peerClosedWithProofRefusal(conn) && (peerExchangeEnded(ctx) != nil ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)):
		// The peer's close ended the exchange while this side waited on
		// something other than the connection, a hook for one, so err is the
		// ended ctx and not the close itself. A hook that returned its own
		// refusal while the exchange still ran keeps that refusal, even when
		// the peer's close came first.
		return PeerVerificationRefusedByPeer
	case peerExchangeEnded(ctx) != nil:
		return PeerVerificationTimedOut
	}
	return step
}

// peerClosedWithProofRefusal reports whether conn has ended because its peer
// closed it with QUICErrPeerProof, read from the cause of the connection's
// context.
func peerClosedWithProofRefusal(conn *quic.Conn) bool {
	if conn == nil || conn.Context().Err() == nil {
		return false
	}
	var appErr *quic.ApplicationError
	return errors.As(context.Cause(conn.Context()), &appErr) && appErr.Remote && appErr.ErrorCode == QUICErrPeerProof
}

// peerProofLate refuses a step that finished after the exchange's deadline:
// callPeerHook can see a hook's success and the deadline at once, and a hook
// can return success after ctx is done, and neither success may stand. step
// names what finished late.
func peerProofLate(ctx context.Context, step string) error {
	if err := peerExchangeEnded(ctx); err != nil {
		return fmt.Errorf("%s finished after the deadline: %w", step, err)
	}
	return nil
}

// peerExchangeEnded returns why the exchange ctx bounds has ended, or nil
// while it still runs. A deadline can pass before its timer cancels ctx, so
// the deadline is compared with the clock as well as ctx.Err.
func peerExchangeEnded(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// errPeerProofConnLost ends an exchange whose connection went away under it:
// the peer closed it, the network was lost, or this host is stopping. The
// connection is not admitted, but the peer is not refused: it is not counted
// in PeerRefusals, not logged as a protocol violation and not reported to
// OnPeerVerificationFailed.
var errPeerProofConnLost = errors.New("transport: the connection ended during the peer verification exchange")

// peerProofLostGrace bounds the wait for a connection whose stream already
// failed with the connection's close to report that close in its own
// context.
const peerProofLostGrace = 100 * time.Millisecond

// peerProofConnLost returns errPeerProofConnLost, wrapping the connection's
// own error, when the step that failed with err (reason, refined) failed
// because conn itself ended, or nil when the failure stands as a refusal.
// Only a failure to receive the proof, or to finish in time, can be a lost
// connection: a proof that arrived and was refused, a malformed or foreign
// frame, and a failure of this side's own hook stay refusals. The decision is
// made by conn.Context's cause, never by an error's text, and a close by the
// peer carrying QUICErrPeerProof is the peer refusing this host, which stays
// a refusal too.
func peerProofConnLost(conn *quic.Conn, reason PeerVerificationReason, err error) error {
	if reason != PeerVerificationNoProof && reason != PeerVerificationTimedOut {
		return nil
	}
	var frameErr *FrameVersionError
	if errors.Is(err, ErrInvalidMagic) || errors.As(err, &frameErr) {
		return nil
	}
	ended := conn.Context().Done()
	select {
	case <-ended:
	default:
		if !isQUICConnClose(err) {
			return nil
		}
		// The stream reports the connection's close; its context may
		// follow a moment later.
		wait := time.NewTimer(peerProofLostGrace)
		defer wait.Stop()
		select {
		case <-ended:
		case <-wait.C:
			return nil
		}
	}
	cause := context.Cause(conn.Context())
	var appErr *quic.ApplicationError
	if errors.As(cause, &appErr) && appErr.Remote && appErr.ErrorCode == QUICErrPeerProof {
		return nil
	}
	return fmt.Errorf("%w: %w", errPeerProofConnLost, cause)
}

// isQUICConnClose reports whether err carries the close of a QUIC
// connection, by either side, for any reason: isConnectionClosed's cases, a
// stateless reset and the close of the QUIC transport under it.
func isQUICConnClose(err error) bool {
	if isConnectionClosed(err) {
		return true
	}
	_, reset := errors.AsType[*quic.StatelessResetError](err)
	return reset || errors.Is(err, quic.ErrTransportClosed)
}

// callPeerHook runs one hook call and waits for it no longer than ctx: a
// hook that ignores ctx is left to finish on its own goroutine, and the
// peer is refused at once. A panic in the hook is returned as an error.
// The transport's hook is bounded (boundPeerVerifier), so such goroutines
// are capped at maxPeerHookCalls.
func callPeerHook(ctx context.Context, call func() error) error {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("transport: peer verification hook panicked: %v", r)
			}
		}()
		done <- call()
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("transport: peer verification hook did not return: %w", ctx.Err())
	}
}

// maxPeerHookCalls caps the peer-verification hook calls one transport has
// outstanding. A hook that ignores its context is left running on its own
// goroutine when the exchange gives up (callPeerHook), so without a cap a
// peer that keeps connecting could pile those goroutines up without bound.
// It is chosen above the legitimate peak: a node that restarts proves once
// for each peer it dials and verifies, then proves, for each peer that
// dials it, all at once, so 256 lets a full mesh of more than a hundred
// peers run every exchange of a restart in parallel, while hooks that never
// return pin at most 256 goroutines.
const maxPeerHookCalls = 256

// errPeerHookBusy refuses a hook call that got no slot before its deadline.
var errPeerHookBusy = errors.New("transport: every peer verification hook slot is held")

// boundedPeerVerifier passes each call to v while it holds one of slots,
// from before the call until v returns, so at most cap(slots) calls into v
// are outstanding, however many of them ignore their context. A call that
// gets no slot before its context is done is refused without reaching v.
type boundedPeerVerifier struct {
	v     PeerVerifier
	slots chan struct{}
}

// boundPeerVerifier returns v bounded at n outstanding calls, or nil for a
// nil v.
func boundPeerVerifier(v PeerVerifier, n int) PeerVerifier {
	if v == nil {
		return nil
	}
	return &boundedPeerVerifier{v: v, slots: make(chan struct{}, n)}
}

// acquire takes a slot, or fails once the exchange ctx bounds has ended
// (peerExchangeEnded), before or after the slot is taken.
func (b *boundedPeerVerifier) acquire(ctx context.Context) error {
	if err := peerExchangeEnded(ctx); err != nil {
		return fmt.Errorf("%w: %w", errPeerHookBusy, err)
	}
	select {
	case b.slots <- struct{}{}:
		// The select may take the slot when ctx is done as well, and a
		// deadline can pass before its timer cancels ctx: an exchange that
		// has ended gives the slot back and never reaches the hook.
		if err := peerExchangeEnded(ctx); err != nil {
			b.release()
			return fmt.Errorf("%w: %w", errPeerHookBusy, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", errPeerHookBusy, ctx.Err())
	}
}

func (b *boundedPeerVerifier) release() { <-b.slots }

// Prove calls v.Prove while holding a slot.
func (b *boundedPeerVerifier) Prove(ctx context.Context, binding []byte) ([]byte, error) {
	if err := b.acquire(ctx); err != nil {
		return nil, err
	}
	defer b.release()
	return b.v.Prove(ctx, binding)
}

// Verify calls v.Verify while holding a slot.
func (b *boundedPeerVerifier) Verify(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error {
	if err := b.acquire(ctx); err != nil {
		return err
	}
	defer b.release()
	return b.v.Verify(ctx, chain, binding, proof)
}

// boundPeerProofStream makes every read and write on the proof stream end
// when ctx is done, and returns the function that releases the bound.
func boundPeerProofStream(ctx context.Context, stream *quic.Stream) func() {
	if deadline, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(deadline)
	}
	stop := context.AfterFunc(ctx, func() { _ = stream.SetDeadline(time.Now()) })
	return func() { stop() }
}
