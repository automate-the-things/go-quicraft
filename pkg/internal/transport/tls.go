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
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
)

// TLS configuration errors.
var (
	// ErrInvalidCACert is returned when the CA certificate PEM cannot be parsed.
	ErrInvalidCACert = errors.New("transport: invalid CA certificate")

	// ErrInvalidCertKeyPair is returned when the certificate and key PEM pair
	// cannot be parsed.
	ErrInvalidCertKeyPair = errors.New("transport: invalid certificate/key pair")

	// ErrNoPeerCertificate is returned by the revocation VerifyConnection
	// callback when a connection presents no peer certificate. mTLS makes
	// this unreachable, but the callback fails closed rather than
	// accepting an unauthenticated connection.
	ErrNoPeerCertificate = errors.New("transport: connection presented no peer certificate")
)

// tlsALPN is the QUIC ALPN identifier for go-quicraft transport.
const tlsALPN = "quicraft"

// tlsPair holds separate TLS configs for server and client roles. The
// server config is used when accepting connections, and the client config
// when dialing peers. Both use proper CA verification via mTLS.
type tlsPair struct {
	server *tls.Config
	client *tls.Config

	// leaf is this node's own parsed end-entity certificate — the same
	// certificate peers see in both the server and client roles. It is kept so
	// the startup exclusivity check (VerifyPeerAddressExclusivity) can ask
	// whether this node's SANs also cover other members' hosts, which would
	// collapse every in-band authorization decision the transport makes.
	leaf *x509.Certificate
}

// parseCACertificates returns every certificate in a PEM CA bundle that can act as an issuer, failing when none can.
func parseCACertificates(caPEM []byte) ([]*x509.Certificate, error) {
	var issuers []*x509.Certificate
	rest := caPEM
	blocks := 0
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		blocks++
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, &CACertificateParseError{
				Reason: "x509.ParseCertificate failed",
				Err:    err,
			}
		}
		if cert.IsCA || cert.KeyUsage&x509.KeyUsageCertSign != 0 {
			issuers = append(issuers, cert)
		}
	}
	if blocks == 0 {
		return nil, &CACertificateParseError{
			Reason: "PEM decode yielded no CERTIFICATE block",
		}
	}
	if len(issuers) == 0 {
		return nil, &CACertificateParseError{
			Reason: "CA bundle contains no certificate able to act as an issuer",
		}
	}
	return issuers, nil
}

// buildMTLSTLS builds a TLS pair from provided mTLS certificate material.
// Both server and client verify peers using the configured CA. On both configs
// a VerifyConnection callback, which runs on every handshake, rejects a peer
// chain with a certificate that contradicts its noRevAvail extension (RFC 9608
// Section 3) and, when a revocation checker is provided, a revoked peer
// certificate.
//
// No TLS session is ever resumed between members: the client keeps no
// session cache and the server issues no session tickets, so every
// connection, a reconnect included, is a full handshake that verifies the
// peer's chain against the current pool and, when a revocation checker is
// provided (RevocationConfig is set), checks its leaf for revocation.
// The cost is one certificate flight and one handshake signature per side
// per reconnect; connections are pooled and long-lived, so it is paid on
// reconnects only.
func buildMTLSTLS(mtls *MTLSConfig, checker *revocation.Checker) (*tlsPair, error) {
	// The node leaf comes from a pre-built Certificate when supplied (e.g. a
	// hardware-signer-backed key that cannot be exported to PEM), otherwise
	// from the PEM Cert/Key pair.
	var cert tls.Certificate
	if mtls.Certificate != nil {
		cert = *mtls.Certificate
	} else {
		var err error
		cert, err = tls.X509KeyPair(mtls.Cert, mtls.Key)
		if err != nil {
			return nil, ErrInvalidCertKeyPair
		}
	}
	// Parse this node's own leaf once. tls.X509KeyPair populates Leaf, but a
	// pre-built Certificate (hardware signer) may not, so fall back to parsing
	// the DER. A certificate whose leaf cannot be parsed is rejected outright:
	// the startup SAN-exclusivity precondition cannot be evaluated without it.
	leaf := cert.Leaf
	if leaf == nil {
		if len(cert.Certificate) == 0 {
			return nil, ErrInvalidCertKeyPair
		}
		parsed, parseErr := x509.ParseCertificate(cert.Certificate[0])
		if parseErr != nil {
			return nil, ErrInvalidCertKeyPair
		}
		leaf = parsed
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(mtls.CACert) {
		return nil, ErrInvalidCACert
	}

	// Build the revocation part of the VerifyConnection callback when
	// revocation checking is enabled. VerifyConnection runs after the chain is
	// verified on every handshake. No session is resumed (see the function
	// comment), so with a checker every connection is revocation-checked
	// against the leaf it presented in that handshake. Without one, the chain
	// is still verified against the current pool on every handshake, but no
	// leaf is revocation-checked.
	var checkRevocation func(tls.ConnectionState) error
	if checker != nil {
		// The pair's own issuer snapshot, parsed from the bundle its pool
		// holds, backs its handshakes' revocation checks. The checker's
		// shared set follows the latest reload, and a handshake that began
		// under the previous config was verified against the previous
		// bundle: resolving its leaf in the new set lost the issuer scope
		// and with it every issuer-scoped revocation of the CA it chains to.
		issuers, err := parseCACertificates(mtls.CACert)
		if err != nil {
			return nil, err
		}
		onRevoked := checker.OnCertRevoked()
		checkRevocation = func(cs tls.ConnectionState) error {
			// Only revocation-check the leaf certificate (PeerCertificates[0]).
			// The leaf is the end-entity cert that authenticates the peer; it is
			// the certificate that can be individually revoked when a node is
			// decommissioned or compromised. Checking the entire presented chain
			// (intermediates, root) on every handshake added per-handshake OCSP
			// latency for certificates that change rarely and are governed by the
			// CA's own lifecycle rather than per-node revocation. The CA trust
			// pool already validated the chain before VerifyConnection runs.
			//
			// Every handshake is a full one, so PeerCertificates is the chain
			// the peer presented and the trust pool verified in this handshake.
			//
			// Fail closed on an empty peer-certificate set. With mTLS
			// (RequireAndVerifyClientCert + RootCAs on both ends) this is
			// unreachable, but returning nil here would mean "no cert ⇒
			// accept", a latent fail-open if the TLS config ever changed.
			// A connection with no presented certificate cannot be
			// revocation-checked and must be rejected.
			if len(cs.PeerCertificates) == 0 {
				return ErrNoPeerCertificate
			}
			leaf := cs.PeerCertificates[0]
			revoked, checkErr := checker.IsRevokedUnder(leaf, issuers)
			if checkErr != nil {
				return checkErr
			}
			if revoked {
				serial := leaf.SerialNumber.Text(16)
				if onRevoked != nil {
					// The notification is user code running inside the TLS
					// handshake, between the verdict and the rejection it
					// returns: isolated (deliverEvent) so a panic or
					// runtime.Goexit in it can neither reach the handshake
					// goroutine nor keep the revoked peer from being
					// refused.
					deliverEvent(func() { onRevoked(serial) })
				}
				return &revocation.CertificateRevokedError{Serial: serial}
			}
			return nil
		}
	}
	// The noRevAvail rule is part of whether a certificate is valid at all, so
	// it holds with and without a checker and comes before the checker.
	verifyConn := func(cs tls.ConnectionState) error {
		if err := refuseNoRevAvailContradiction(cs.VerifiedChains); err != nil {
			return err
		}
		if checkRevocation == nil {
			return nil
		}
		return checkRevocation(cs)
	}

	// The key-exchange groups are named explicitly, and post-quantum hybrids
	// lead both lists (RFC 10024 with FIPS 203 ML-KEM):
	// these connections carry all replicated user data, and a recorded
	// classical handshake could be decrypted once a quantum adversary exists.
	// The larger hybrid key share spans two QUIC Initial packets, which
	// quic-go reassembles (TestHandshakeCurves_QUIC).
	//
	// Which groups is build-dependent, because X25519 is not FIPS 140-3
	// approved: a list holding nothing else fails every intra-cluster
	// handshake with `tls: no supported key exchange methods (CurveIDs)` under
	// GODEBUG=fips140=on as well as =only. A `-tags fips` build offers
	// SecP256r1MLKEM768, P-256 and P-384 and compiles every X25519 group out
	// (tls_curves_fips.go); a standard build offers X25519MLKEM768 first and
	// SecP256r1MLKEM768 and P-256 too, so the two builds still agree on a
	// hybrid with each other (tls_curves_nofips.go).
	curves := handshakeCurves()

	serverCfg := &tls.Config{
		Certificates:     []tls.Certificate{cert},
		RootCAs:          pool,
		ClientCAs:        pool,
		ClientAuth:       tls.RequireAndVerifyClientCert,
		NextProtos:       []string{tlsALPN},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: curves,
		VerifyConnection: verifyConn,
	}
	// No session tickets: every inbound handshake is a full one, so a peer
	// reconnecting after ReloadMTLS, a CA drop, a revocation or a
	// CloseMember is verified against the current pool and the current
	// VerifyConnection. GetConfigForClient returns this config and the
	// listener clones it, so every path that serves a handshake carries it.
	serverCfg.SessionTicketsDisabled = true

	clientCfg := &tls.Config{
		Certificates:     []tls.Certificate{cert},
		RootCAs:          pool,
		NextProtos:       []string{tlsALPN},
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: curves,
		VerifyConnection: verifyConn,
		// No ClientSessionCache: the client keeps no session, so it offers
		// no ticket and every dial is a full handshake, also against a
		// peer that still issues tickets.
	}

	return &tlsPair{server: serverCfg, client: clientCfg, leaf: leaf}, nil
}
