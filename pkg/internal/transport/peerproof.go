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

	// errPeerProofTrailing refuses an exchange whose peer sent more after its
	// last frame.
	errPeerProofTrailing = errors.New("transport: bytes after the last peer proof frame")
)

// peerFramingError marks err as the fault of what the peer sent: a frame that
// was read as far as its fault, one the peer ended its stream inside, or bytes
// where the exchange has none. It stands whatever becomes of the connection
// afterwards, unlike an input or output error, which the end of the connection
// can be the cause of.
type peerFramingError struct{ err error }

func (e *peerFramingError) Error() string { return e.err.Error() }
func (e *peerFramingError) Unwrap() error { return e.err }

// peerFramingErrorf returns a *peerFramingError of fmt.Errorf's error.
func peerFramingErrorf(format string, args ...any) error {
	return &peerFramingError{err: fmt.Errorf(format, args...)}
}

// isPeerFramingError reports whether err is or wraps a *peerFramingError.
func isPeerFramingError(err error) bool {
	_, ok := errors.AsType[*peerFramingError](err)
	return ok
}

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

// peerFrameScratch is how many bytes of a peer-proof frame readPeerFrame reads
// at a time.
const peerFrameScratch = 1024

// readPeerFrame reads one peer-proof frame from r and returns the message it
// carries. The header must carry the magic bytes, a frame version w accepts,
// FlagPeerProof alone and a length that fits a message of limit bytes; the
// payload must start with version and carry at least one more byte. The
// length is checked before the payload is read, and memory is taken for the
// bytes that arrived, never beyond that length, so a peer that only declares
// a length makes this end allocate nothing for it.
//
// A frame refused for what it holds is a *peerFramingError, and so is one the
// peer ended its stream inside (peerFrameReadError). One that did not arrive
// whole for another reason, the end of the connection for one, is not. Nor is a stream that ended
// before the first byte of the frame: no frame was begun, and a host without a
// hook that is stopping ends the stream so.
func readPeerFrame(r io.Reader, w WireWindow, version byte, limit uint32) ([]byte, error) {
	// scratch takes the header and then each piece of the payload.
	var scratch [peerFrameScratch]byte
	header := scratch[:FrameHeaderSize]
	if n, err := io.ReadFull(r, header); err != nil {
		return nil, peerFrameReadError("header", err, int64(n), FrameHeaderSize)
	}
	if header[0] != MagicByte0 || header[1] != MagicByte1 {
		return nil, peerFramingErrorf("read peer proof frame: %w", ErrInvalidMagic)
	}
	if !w.AcceptsFrame(header[2]) {
		return nil, peerFramingErrorf("read peer proof frame: %w",
			&FrameVersionError{Found: header[2], Current: w.FrameCurrent, Previous: w.FramePrevious})
	}
	if flags := FrameFlags(header[3]); flags != FlagPeerProof {
		return nil, peerFramingErrorf("%w: first frame flags %#02x, want %#02x alone",
			errPeerProofMissing, byte(flags), byte(FlagPeerProof))
	}
	length := binary.BigEndian.Uint32(header[4:FrameHeaderSize])
	if length == 0 {
		return nil, peerFramingErrorf("%w: peer proof frame has no payload", errPeerProofMissing)
	}
	if length-1 > limit {
		return nil, peerFramingErrorf("%w: frame payload %d bytes, limit %d",
			errPeerProofTooLarge, length, 1+uint64(limit))
	}
	var payload []byte
	for size := int(length); len(payload) < size; {
		piece := scratch[:min(len(scratch), size-len(payload))]
		if n, err := io.ReadFull(r, piece); err != nil {
			if len(payload) > 0 && errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, peerFrameReadError("payload", err,
				FrameHeaderSize+int64(len(payload)+n), FrameHeaderSize+int64(size))
		}
		if need := len(payload) + len(piece); need > cap(payload) {
			grown := make([]byte, len(payload), min(max(need, 2*cap(payload)), size))
			copy(grown, payload)
			payload = grown
		}
		payload = append(payload, piece...)
	}
	if payload[0] != version {
		return nil, peerFramingErrorf("%w: version %#02x, this end expects %#02x",
			errPeerProofVersion, payload[0], version)
	}
	if len(payload) == 1 {
		return nil, peerFramingErrorf("%w: peer proof frame carries an empty proof", errPeerProofMissing)
	}
	return payload[1:], nil
}

// peerFrameReadError returns the error of readPeerFrame for a frame whose part,
// its header or its payload, was not read whole because its read failed with
// err, after got bytes of the frame. need is the length of the frame as far as
// it is known: that of the header alone until the header has been read. The
// error is a *peerFramingError when the peer ended its stream inside the frame.
//
// A read after the connection has closed returns the connection's error and
// none of the bytes that arrived before it. The end of the stream can have
// arrived too (peerStreamEndedError), and then it is inside the frame if it
// comes before need. One at or past the end of an unread header says nothing:
// the length that header declares is not known, so the frame may be whole, and
// the connection decides.
func peerFrameReadError(part string, err error, got, need int64) error {
	var cut bool
	if ended, ok := errors.AsType[*peerStreamEndedError](err); ok {
		if end := got + ended.unread; end > 0 && end < need {
			cut = true
			// The frame is refused for its end, not for the connection's.
			err = fmt.Errorf("%w, and then the connection closed: %v", io.ErrUnexpectedEOF, ended.err)
		}
	} else if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		cut = got > 0
	}
	err = fmt.Errorf("%w: read peer proof frame %s: %w", errPeerProofMissing, part, err)
	if cut {
		return &peerFramingError{err: err}
	}
	return err
}

// peerStreamEndedError is the error of a read of the proof stream that failed
// with err, the connection's close, when the peer had ended the stream before
// that close: unread bytes of the stream came after the last one read.
type peerStreamEndedError struct {
	unread int64
	err    error
}

func (e *peerStreamEndedError) Error() string { return e.err.Error() }
func (e *peerStreamEndedError) Unwrap() error { return e.err }

// peerProofStream is the proof stream of an exchange. It counts the bytes read,
// so that a read that fails with the connection can tell where the peer had
// ended the stream, if it had.
type peerProofStream struct {
	*quic.Stream
	read int64
}

func (s *peerProofStream) Read(p []byte) (int, error) {
	n, err := s.Stream.Read(p)
	s.read += int64(n)
	if err == nil || !isQUICConnClose(err) {
		return n, err
	}
	// The stream is closed with the connection: a final size it knows is handed
	// over before the call returns, and one it does not know never is. The size
	// of a stream the peer reset is not seen here, as its read fails with a
	// *quic.StreamError.
	size := int64(-1)
	s.SetReceiveFinalSizeCallback(func(final int64) { size = final })
	if size < 0 {
		return n, err
	}
	return n, &peerStreamEndedError{unread: size - s.read, err: err}
}

// readPeerStreamEnd reads the end of the proof stream from r. A byte after the
// last frame of the exchange is refused.
func readPeerStreamEnd(r io.Reader) error {
	var extra [1]byte
	switch _, err := io.ReadFull(r, extra[:]); {
	case err == nil:
		return &peerFramingError{err: errPeerProofTrailing}
	case !errors.Is(err, io.EOF):
		return fmt.Errorf("transport: read the end of the proof stream: %w", err)
	}
	return nil
}

// errPeerProofNoChain refuses a connection whose TLS state holds no
// verified peer chain to hand to the hook.
var errPeerProofNoChain = errors.New("transport: no verified peer certificate chain")

// peerExchange is one end of one peer-verification exchange, of either
// version, on conn. ctx bounds every wait, hook calls included. The versions
// differ in the order of their steps; how a step runs, and what its failure
// is reported as, is here.
type peerExchange struct {
	ctx     context.Context
	conn    *quic.Conn
	inbound bool
	win     WireWindow
	stream  io.ReadWriteCloser // the connection's first stream, once open has returned
}

// fail returns the error of a step that failed with err: a
// *PeerVerificationError with reason, refined from err (peerProofReason), or
// errPeerProofConnLost when the connection itself ended (peerProofConnLost).
func (x *peerExchange) fail(reason PeerVerificationReason, err error) error {
	reason = peerProofReason(x.ctx, x.conn, reason, err)
	if lost := peerProofConnLost(x.conn, reason, err); lost != nil {
		return lost
	}
	return &PeerVerificationError{Remote: x.conn.RemoteAddr().String(), Inbound: x.inbound, Reason: reason, Err: err}
}

// handshake waits until the handshake is complete. The accepting end calls it
// before anything else.
func (x *peerExchange) handshake() error {
	select {
	case <-x.conn.HandshakeComplete():
		return nil
	case <-x.ctx.Done():
		return x.fail(PeerVerificationTimedOut, fmt.Errorf("wait for the handshake: %w", x.ctx.Err()))
	}
}

// hook makes one hook call, named step. An error of the call refuses the peer
// with reason, and a call that finished after the deadline refuses it as
// timed out whatever it returned.
func (x *peerExchange) hook(step string, reason PeerVerificationReason, call func() error) error {
	if err := callPeerHook(x.ctx, call); err != nil {
		return x.fail(reason, fmt.Errorf("%s: %w", step, err))
	}
	if err := peerProofLate(x.ctx, step); err != nil {
		return x.fail(PeerVerificationTimedOut, err)
	}
	return nil
}

// message is hook for a call that makes a message to send.
func (x *peerExchange) message(step string, call func() ([]byte, error)) ([]byte, error) {
	var msg []byte
	if err := x.hook(step, PeerVerificationProveFailed, func() (err error) {
		msg, err = call()
		return err
	}); err != nil {
		return nil, err
	}
	return msg, nil
}

// open opens the connection's first stream, or accepts it on the accepting
// end, and makes its reads and writes end with ctx. The caller calls release
// when the exchange is over.
func (x *peerExchange) open() (release func(), err error) {
	var stream *quic.Stream
	if x.inbound {
		stream, err = x.conn.AcceptStream(x.ctx)
	} else {
		stream, err = x.conn.OpenStreamSync(x.ctx)
	}
	if err != nil {
		step := "open"
		if x.inbound {
			step = "accept"
		}
		return nil, x.fail(PeerVerificationNoProof, fmt.Errorf("%s the proof stream: %w", step, err))
	}
	x.stream = &peerProofStream{Stream: stream}
	return boundPeerProofStream(x.ctx, stream), nil
}

// sent returns the error of the step that wrote a frame and got err. A message
// this end's hook made empty or longer than its limit is a failure of the hook.
func (x *peerExchange) sent(err error) error {
	if err == nil {
		return nil
	}
	reason := PeerVerificationNoProof
	if errors.Is(err, errPeerProofMissing) || errors.Is(err, errPeerProofTooLarge) {
		reason = PeerVerificationProveFailed
	}
	return x.fail(reason, err)
}

// finish ends the exchange once this end has written its last frame: it closes
// this end's side of the stream, runs rest, the steps this end has left, and
// reads the peer's side to its end. rest is nil on an end that has none.
//
// QUIC counts a stream against its opener's limit until both sides are done, so
// one that is only closed would hold a place for as long as the connection
// lives. The read side is not cancelled instead: a peer told to stop sending
// before it has closed gets an error from its own close.
//
// Each end closes right after its last frame, before any hook call it has left.
// The dialer's last frame comes before its last Verify, which is its rest; the
// acceptor's comes after all its hook calls. So the end of the stream follows
// the last frame at once in both directions: neither end waits here for a hook
// of the other under its own time limit, nor for the other's read, and a peer
// that closes without reading passes. An exchange that is late here has not
// passed.
//
// The dialer judges the acceptor's last frame after the acceptor has sent it. A
// dialer that refuses it closes the connection, which can overtake the end of
// its stream while the acceptor waits here, or follow that end before the
// acceptor's last check, whose ctx ends with the connection. Either way the
// refusal is the dialer's to report: this end accepted the dialer, and the
// connection is closed already, so it gives the caller no stream. x.fail tells
// the refusal from a deadline by what ended the connection.
func (x *peerExchange) finish(rest func() error) error {
	if err := x.stream.Close(); err != nil {
		return x.fail(PeerVerificationNoProof, fmt.Errorf("close the proof stream: %w", err))
	}
	if rest != nil {
		if err := rest(); err != nil {
			return err
		}
	}
	reason, err := PeerVerificationNoProof, readPeerStreamEnd(x.stream)
	if err == nil {
		reason, err = PeerVerificationTimedOut, peerProofLate(x.ctx, "the exchange")
	}
	if err == nil {
		return nil
	}
	err = x.fail(reason, err)
	refusal, ok := errors.AsType[*PeerVerificationError](err)
	if x.inbound && ok && refusal.Reason == PeerVerificationRefusedByPeer {
		return nil
	}
	return err
}

// verifyPeerOutbound runs the dialer's side of the peer-verification
// exchange on conn, whose handshake is complete: it proves over the dialer
// value, opens the connection's first stream, writes its proof frame and closes
// its side, reads the acceptor's frame and has v check it with the acceptor
// value, and reads the acceptor's side to its end (finish). ctx bounds
// every wait, hook calls included. A non-nil error is a
// *PeerVerificationError, or errPeerProofConnLost when the connection itself
// ended during the exchange (peerProofConnLost); either way the caller hands
// out no stream on conn.
func verifyPeerOutbound(ctx context.Context, conn *quic.Conn, v PeerVerifier, w WireWindow) error {
	x := &peerExchange{ctx: ctx, conn: conn, win: w}
	bindings, chain, err := peerProofInputs(conn.ConnectionState().TLS)
	if err != nil {
		return x.fail(PeerVerificationNoBinding, err)
	}
	own, peer := bindings.forRole(true)
	proof, err := x.message("prove", func() ([]byte, error) { return v.Prove(ctx, own) })
	if err != nil {
		return err
	}
	release, err := x.open()
	if err != nil {
		return err
	}
	defer release()
	if err := x.sent(writePeerProofFrame(x.stream, w, proof)); err != nil {
		return err
	}
	return x.finish(func() error {
		got, err := readPeerProofFrame(x.stream, w)
		if err != nil {
			return x.fail(PeerVerificationNoProof, err)
		}
		return x.hook("verify", PeerVerificationHookRefused, func() error { return v.Verify(ctx, chain, peer, got) })
	})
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
	x := &peerExchange{ctx: ctx, conn: conn, inbound: true, win: w}
	if err := x.handshake(); err != nil {
		return err
	}
	bindings, chain, err := peerProofInputs(conn.ConnectionState().TLS)
	if err != nil {
		return x.fail(PeerVerificationNoBinding, err)
	}
	own, peer := bindings.forRole(false)
	release, err := x.open()
	if err != nil {
		return err
	}
	defer release()
	got, err := readPeerProofFrame(x.stream, w)
	if err != nil {
		return x.fail(PeerVerificationNoProof, err)
	}
	if err := x.hook("verify", PeerVerificationHookRefused, func() error { return v.Verify(ctx, chain, peer, got) }); err != nil {
		return err
	}
	proof, err := x.message("prove", func() ([]byte, error) { return v.Prove(ctx, own) })
	if err != nil {
		return err
	}
	if err := x.sent(writePeerProofFrame(x.stream, w, proof)); err != nil {
		return err
	}
	return x.finish(nil)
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
// done ctx each have their own reason. A framing error keeps its reason
// whatever ended since: on the acceptor ctx ends with the connection. A
// peer's QUICErrPeerProof close that ended the exchange while this side was
// inside a hook is read from conn's context and reported as refused by the
// peer, not as timed out, when the exchange ctx ended or err is a context
// error; a hook's own refusal stays the hook's.
func peerProofReason(ctx context.Context, conn *quic.Conn, step PeerVerificationReason, err error) PeerVerificationReason {
	var appErr *quic.ApplicationError
	switch {
	case errors.Is(err, errPeerProofTooLarge) && step == PeerVerificationNoProof:
		return PeerVerificationProofTooLarge
	case errors.Is(err, errPeerProofVersion):
		return PeerVerificationUnknownVersion
	case isPeerFramingError(err):
		return step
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
// OnPeerVerificationFailed. A frame the peer is known to have ended its stream
// inside is not this, whether the end was read or only arrived before the
// connection closed (peerFrameReadError).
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
// frame, a frame the peer ended its stream inside, and a failure of this side's
// own hook stay refusals. A stream that ended before a frame began says nothing
// about why, so there the connection decides, as for a read that failed with
// the connection. The decision is
// made by conn.Context's cause, never by an error's text, and a close by the
// peer carrying QUICErrPeerProof is the peer refusing this host, which stays
// a refusal too.
func peerProofConnLost(conn *quic.Conn, reason PeerVerificationReason, err error) error {
	if reason != PeerVerificationNoProof && reason != PeerVerificationTimedOut {
		return nil
	}
	if isPeerFramingError(err) {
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
// The transport's hook is bounded (peerHookSlots), so such goroutines are
// capped at maxPeerHookCalls.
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

// peerHookSlots bounds the calls into one hook. A call holds a slot from
// before it reaches the hook until the hook returns, so at most cap calls are
// outstanding, however many of them ignore their context. A call that gets no
// slot before its context is done is refused without reaching the hook.
type peerHookSlots chan struct{}

// acquire takes a slot, or fails once the exchange ctx bounds has ended
// (peerExchangeEnded), before or after the slot is taken.
func (s peerHookSlots) acquire(ctx context.Context) error {
	if err := peerExchangeEnded(ctx); err != nil {
		return fmt.Errorf("%w: %w", errPeerHookBusy, err)
	}
	select {
	case s <- struct{}{}:
		// The select may take the slot when ctx is done as well, and a
		// deadline can pass before its timer cancels ctx: an exchange that
		// has ended gives the slot back and never reaches the hook.
		if err := peerExchangeEnded(ctx); err != nil {
			s.release()
			return fmt.Errorf("%w: %w", errPeerHookBusy, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", errPeerHookBusy, ctx.Err())
	}
}

func (s peerHookSlots) release() { <-s }

// boundedPeerVerifier passes each call to v while it holds one of slots.
type boundedPeerVerifier struct {
	v     PeerVerifier
	slots peerHookSlots
}

// boundPeerVerifier returns v bounded at n outstanding calls, or nil for a
// nil v.
func boundPeerVerifier(v PeerVerifier, n int) PeerVerifier {
	if v == nil {
		return nil
	}
	return &boundedPeerVerifier{v: v, slots: make(peerHookSlots, n)}
}

// Prove calls v.Prove while holding a slot.
func (b *boundedPeerVerifier) Prove(ctx context.Context, binding []byte) ([]byte, error) {
	if err := b.slots.acquire(ctx); err != nil {
		return nil, err
	}
	defer b.slots.release()
	return b.v.Prove(ctx, binding)
}

// Verify calls v.Verify while holding a slot.
func (b *boundedPeerVerifier) Verify(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error {
	if err := b.slots.acquire(ctx); err != nil {
		return err
	}
	defer b.slots.release()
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
