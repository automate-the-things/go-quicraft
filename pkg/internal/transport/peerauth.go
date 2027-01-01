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

// The second version of peer verification (docs/plans/1944.md). Each end asks
// the other for an authenticator and checks the one it gets, so the host's
// hook can run a request and answer protocol over the connection, such as the
// exported authenticators of RFC 9261. The messages travel in the frame of
// the first version (peerproof.go) under PeerAuthenticatorVersion. The
// transport carries them and never reads them.
//
// The order, on the connection's first stream (Design 3 of the plan):
//
//	dialer                              acceptor
//	Begin, Request
//	                 request ->
//	                                    Begin, Request
//	                 <- request
//	Authenticate
//	                 authenticator ->
//	                                    Verify, Authenticate
//	                 <- authenticator
//	Verify
//
// The acceptor checks the dialer before it makes anything the dialer could
// use, so a refused dialer gets no authenticator.

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"

	"github.com/quic-go/quic-go"
)

const (
	// PeerAuthenticatorVersion is the first payload byte of a peer-proof
	// frame that carries a message of the second version. A reader of either
	// version refuses the frames of the other.
	PeerAuthenticatorVersion byte = 0x02

	// MaxPeerRequestSize is the largest request, in bytes, one frame carries.
	MaxPeerRequestSize = 65535

	// MaxPeerAuthenticatorSize is the largest authenticator, in bytes, one
	// frame carries.
	MaxPeerAuthenticatorSize = 262144
)

// errPeerAuthNoLocalCertificate refuses a connection whose TLS state does not
// name the certificate this end presented.
var errPeerAuthNoLocalCertificate = errors.New("transport: the TLS state names no local certificate")

// errPeerAuthNotBegun is the failure of a hook whose Begin returned neither an
// authentication nor an error.
var errPeerAuthNotBegun = errors.New("transport: the peer authenticator began no authentication")

// PeerAuthenticator is the host's peer-verification hook of the second
// version. Implementations must be safe for concurrent use and should return
// when ctx is done.
type PeerAuthenticator interface {
	// Begin starts the authentication of one connection. It is called once
	// per connection on each end, after the TLS handshake.
	Begin(ctx context.Context, conn PeerConnection) (PeerAuthentication, error)
}

// PeerAuthentication is the authentication of one connection on one end. Its
// methods are called one after another, never at the same time, and each at
// most once.
type PeerAuthentication interface {
	// Request returns the request this end sends to the peer: 1 to
	// MaxPeerRequestSize bytes.
	Request(ctx context.Context) ([]byte, error)
	// Authenticate answers the peer's request with this end's
	// authenticator: 1 to MaxPeerAuthenticatorSize bytes.
	Authenticate(ctx context.Context, request []byte) ([]byte, error)
	// Verify checks the authenticator the peer sent in answer to this end's
	// request. A nil error accepts the peer.
	Verify(ctx context.Context, authenticator []byte) error
}

// PeerConnection is what a PeerAuthenticator is told about one connection.
type PeerConnection struct {
	// Dialer is true on the end that dialed, the TLS client.
	Dialer bool
	// TLS is the state of the completed TLS 1.3 handshake. It gives the
	// exporter values (ExportKeyingMaterial), the peer's verified chain
	// (VerifiedChains) and the certificate this end presented
	// (LocalCertificate). What it refers to must not be modified.
	TLS tls.ConnectionState
}

// peerConnectionFor returns what the hook is told about the connection to
// remote whose TLS state is state; dialer is true on the end that dialed. A
// state that is not a completed TLS 1.3 handshake, holds no verified peer
// chain or names no local certificate is refused with a
// *PeerVerificationError of reason PeerVerificationNoBinding.
func peerConnectionFor(remote string, state tls.ConnectionState, dialer bool) (PeerConnection, error) {
	var err error
	switch {
	case !state.HandshakeComplete || state.Version != tls.VersionTLS13:
		err = fmt.Errorf("%w: handshake complete %v, version %#04x",
			errPeerProofBinding, state.HandshakeComplete, state.Version)
	case len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0:
		err = errPeerProofNoChain
	case len(state.LocalCertificate) == 0 || len(state.LocalCertificate[0]) == 0:
		err = errPeerAuthNoLocalCertificate
	}
	if err != nil {
		return PeerConnection{}, &PeerVerificationError{
			Remote: remote, Inbound: !dialer, Reason: PeerVerificationNoBinding, Err: err,
		}
	}
	return PeerConnection{Dialer: dialer, TLS: state}, nil
}

// authenticatePeerOutbound runs the dialer's side of the second version on
// conn, whose handshake is complete. ctx bounds every wait, hook calls
// included. A non-nil error is a *PeerVerificationError, or
// errPeerProofConnLost when the connection itself ended during the exchange;
// either way the caller hands out no stream on conn.
func authenticatePeerOutbound(ctx context.Context, conn *quic.Conn, a PeerAuthenticator, w WireWindow) error {
	x := &peerExchange{ctx: ctx, conn: conn, win: w}
	pc, err := x.connection()
	if err != nil {
		return err
	}
	auth, request, err := x.begin(a, pc)
	if err != nil {
		return err
	}
	release, err := x.open()
	if err != nil {
		return err
	}
	defer release()
	if err := x.send(MaxPeerRequestSize, request); err != nil {
		return err
	}
	peerRequest, err := x.receive(MaxPeerRequestSize)
	if err != nil {
		return err
	}
	if err := x.authenticate(auth, peerRequest); err != nil {
		return err
	}
	if err := x.verify(auth); err != nil {
		return err
	}
	return x.finish()
}

// authenticatePeerInbound runs the acceptor's side of the second version on
// conn. It waits for the handshake to complete before it sends anything or
// calls the hook, and calls the hook only once the dialer's request has
// arrived, so a peer of another version costs no hook call. It answers that
// request only after the dialer's authenticator has passed. ctx and the error
// are those of authenticatePeerOutbound; on an error the caller reads no other
// stream of conn.
func authenticatePeerInbound(ctx context.Context, conn *quic.Conn, a PeerAuthenticator, w WireWindow) error {
	x := &peerExchange{ctx: ctx, conn: conn, inbound: true, win: w}
	if err := x.handshake(); err != nil {
		return err
	}
	pc, err := x.connection()
	if err != nil {
		return err
	}
	release, err := x.open()
	if err != nil {
		return err
	}
	defer release()
	peerRequest, err := x.receive(MaxPeerRequestSize)
	if err != nil {
		return err
	}
	auth, request, err := x.begin(a, pc)
	if err != nil {
		return err
	}
	if err := x.send(MaxPeerRequestSize, request); err != nil {
		return err
	}
	if err := x.verify(auth); err != nil {
		return err
	}
	if err := x.authenticate(auth, peerRequest); err != nil {
		return err
	}
	return x.finish()
}

// send writes one frame of the second version carrying msg, 1 to limit bytes.
func (x *peerExchange) send(limit uint32, msg []byte) error {
	return x.sent(writePeerFrame(x.stream, x.win, PeerAuthenticatorVersion, limit, msg))
}

// receive reads one frame of the second version and returns its message, at
// most limit bytes.
func (x *peerExchange) receive(limit uint32) ([]byte, error) {
	msg, err := readPeerFrame(x.stream, x.win, PeerAuthenticatorVersion, limit)
	if err != nil {
		return nil, x.fail(PeerVerificationNoProof, err)
	}
	return msg, nil
}

// connection returns what the hook is told about the connection.
func (x *peerExchange) connection() (PeerConnection, error) {
	pc, err := peerConnectionFor(x.conn.RemoteAddr().String(), x.conn.ConnectionState().TLS, !x.inbound)
	if err != nil {
		return PeerConnection{}, x.fail(PeerVerificationNoBinding, errors.Unwrap(err))
	}
	return pc, nil
}

// begin starts a's authentication of the connection pc describes and returns
// it with the request this end sends.
func (x *peerExchange) begin(a PeerAuthenticator, pc PeerConnection) (PeerAuthentication, []byte, error) {
	var auth PeerAuthentication
	if err := x.hook("begin", PeerVerificationProveFailed, func() (err error) {
		if auth, err = a.Begin(x.ctx, pc); err == nil && auth == nil {
			err = errPeerAuthNotBegun
		}
		return err
	}); err != nil {
		return nil, nil, err
	}
	request, err := x.message("request", func() ([]byte, error) { return auth.Request(x.ctx) })
	if err != nil {
		return nil, nil, err
	}
	return auth, request, nil
}

// authenticate answers the peer's request with this end's authenticator.
func (x *peerExchange) authenticate(auth PeerAuthentication, request []byte) error {
	authenticator, err := x.message("authenticate", func() ([]byte, error) { return auth.Authenticate(x.ctx, request) })
	if err != nil {
		return err
	}
	return x.send(MaxPeerAuthenticatorSize, authenticator)
}

// verify reads the peer's authenticator and has the hook check it.
func (x *peerExchange) verify(auth PeerAuthentication) error {
	authenticator, err := x.receive(MaxPeerAuthenticatorSize)
	if err != nil {
		return err
	}
	return x.hook("verify", PeerVerificationHookRefused, func() error { return auth.Verify(x.ctx, authenticator) })
}

// boundedPeerAuthenticator passes each call to a, and to the authentications
// it begins, while it holds one of slots.
type boundedPeerAuthenticator struct {
	a     PeerAuthenticator
	slots peerHookSlots
}

// boundPeerAuthenticator returns a bounded at n outstanding calls, those of
// its authentications included, or nil for a nil a.
func boundPeerAuthenticator(a PeerAuthenticator, n int) PeerAuthenticator {
	if a == nil {
		return nil
	}
	return &boundedPeerAuthenticator{a: a, slots: make(peerHookSlots, n)}
}

// Begin calls a.Begin while holding a slot.
func (b *boundedPeerAuthenticator) Begin(ctx context.Context, conn PeerConnection) (PeerAuthentication, error) {
	if err := b.slots.acquire(ctx); err != nil {
		return nil, err
	}
	defer b.slots.release()
	auth, err := b.a.Begin(ctx, conn)
	if err != nil {
		return nil, err
	}
	if auth == nil {
		return nil, errPeerAuthNotBegun
	}
	return &boundedPeerAuthentication{auth: auth, slots: b.slots}, nil
}

// boundedPeerAuthentication is one authentication of a
// boundedPeerAuthenticator, whose slots it shares.
type boundedPeerAuthentication struct {
	auth  PeerAuthentication
	slots peerHookSlots
}

// Request calls auth.Request while holding a slot.
func (b *boundedPeerAuthentication) Request(ctx context.Context) ([]byte, error) {
	if err := b.slots.acquire(ctx); err != nil {
		return nil, err
	}
	defer b.slots.release()
	return b.auth.Request(ctx)
}

// Authenticate calls auth.Authenticate while holding a slot.
func (b *boundedPeerAuthentication) Authenticate(ctx context.Context, request []byte) ([]byte, error) {
	if err := b.slots.acquire(ctx); err != nil {
		return nil, err
	}
	defer b.slots.release()
	return b.auth.Authenticate(ctx, request)
}

// Verify calls auth.Verify while holding a slot.
func (b *boundedPeerAuthentication) Verify(ctx context.Context, authenticator []byte) error {
	if err := b.slots.acquire(ctx); err != nil {
		return err
	}
	defer b.slots.release()
	return b.auth.Verify(ctx, authenticator)
}
