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

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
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
