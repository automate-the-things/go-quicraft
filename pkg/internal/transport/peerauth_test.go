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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"testing"

	"github.com/quic-go/quic-go"
)

// peerAuthListen starts a QUIC listener on loopback that serves server.
func peerAuthListen(t *testing.T, server *tls.Config) *quic.Listener {
	t.Helper()
	ln, err := quic.ListenAddr("127.0.0.1:0", server, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("quic.ListenAddr: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

// peerAuthConns dials ln once and returns both ends of that one connection,
// each with its handshake complete. Both stay open until the test ends.
func peerAuthConns(t *testing.T, ln *quic.Listener, client *tls.Config) (dialer, acceptor *quic.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), peerProofTestDeadline)
	defer cancel()
	accepted := make(chan acceptResult, 1)
	go func() {
		conn, err := ln.Accept(ctx)
		accepted <- acceptResult{conn: conn, err: err}
	}()
	dialer, err := quic.DialAddr(ctx, ln.Addr().String(), client.Clone(), &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = dialer.CloseWithError(0, "") })
	res := <-accepted
	if res.err != nil {
		t.Fatalf("accept: %v", res.err)
	}
	t.Cleanup(func() { _ = res.conn.CloseWithError(0, "") })
	select {
	case <-res.conn.HandshakeComplete():
	case <-ctx.Done():
		t.Fatal("acceptor never completed the handshake")
	}
	return dialer, res.conn
}

// peerAuthConnection reads what the hook is told about conn.
func peerAuthConnection(t *testing.T, conn *quic.Conn, dialer bool) PeerConnection {
	t.Helper()
	pc, err := peerConnectionFor(conn.RemoteAddr().String(), conn.ConnectionState().TLS, dialer)
	if err != nil {
		t.Fatalf("peerConnectionFor(dialer %v): %v", dialer, err)
	}
	if pc.Dialer != dialer {
		t.Fatalf("PeerConnection.Dialer = %v, want %v", pc.Dialer, dialer)
	}
	return pc
}

// peerAuthExporterLabels are the four labels of RFC 9261 section 5.1: the
// Handshake Context and the Finished MAC Key of each role.
var peerAuthExporterLabels = [4]string{
	"EXPORTER-client authenticator handshake context",
	"EXPORTER-server authenticator handshake context",
	"EXPORTER-client authenticator finished key",
	"EXPORTER-server authenticator finished key",
}

// peerAuthExporterValues reads the four values of RFC 9261 section 5.1 from
// pc: an empty context, and the length of the hash of the cipher suite.
func peerAuthExporterValues(t *testing.T, pc PeerConnection) [4][]byte {
	t.Helper()
	var size int
	switch pc.TLS.CipherSuite {
	case tls.TLS_AES_128_GCM_SHA256, tls.TLS_CHACHA20_POLY1305_SHA256:
		size = 32
	case tls.TLS_AES_256_GCM_SHA384:
		size = 48
	default:
		t.Fatalf("cipher suite %#04x is not one of TLS 1.3", pc.TLS.CipherSuite)
	}
	var values [4][]byte
	for i, label := range peerAuthExporterLabels {
		v, err := pc.TLS.ExportKeyingMaterial(label, nil, size)
		if err != nil {
			t.Fatalf("export %q: %v", label, err)
		}
		if len(v) != size || bytes.Equal(v, make([]byte, size)) {
			t.Fatalf("export %q gave %d bytes, want %d that are not all zero", label, len(v), size)
		}
		values[i] = v
	}
	return values
}

// TestPeerAuth_ExporterValuesAgreeOnBothEnds is the ground the design stands
// on: over a real connection with the transport's own mTLS configuration both
// ends read the four exporter values of RFC 9261 section 5.1 from
// PeerConnection.TLS. They are equal pairwise, differ from each other, and
// differ on a second connection between the same pair.
func TestPeerAuth_ExporterValuesAgreeOnBothEnds(t *testing.T) {
	pair := peerPair(t, testMTLSConfig(t))
	ln := peerAuthListen(t, pair.server)

	seen := make(map[string]string)
	for _, name := range []string{"first connection", "second connection"} {
		dialer, acceptor := peerAuthConns(t, ln, pair.client)
		dialed := peerAuthExporterValues(t, peerAuthConnection(t, dialer, true))
		accepted := peerAuthExporterValues(t, peerAuthConnection(t, acceptor, false))
		for i, label := range peerAuthExporterLabels {
			if !bytes.Equal(dialed[i], accepted[i]) {
				t.Fatalf("%s: the two ends read different values for %q", name, label)
			}
			if other, dup := seen[string(dialed[i])]; dup {
				t.Fatalf("%s: the value for %q equals the one of %s", name, label, other)
			}
			seen[string(dialed[i])] = name + ", " + label
		}
	}
}

// wantPeerAuthCertificates checks that each end's LocalCertificate is the
// certificate the other end verified, and that the serials are the ones
// given for the dialer and the acceptor.
func wantPeerAuthCertificates(t *testing.T, dialer, acceptor *quic.Conn, dialerSerial, acceptorSerial int64) {
	t.Helper()
	d, a := peerAuthConnection(t, dialer, true), peerAuthConnection(t, acceptor, false)
	for _, end := range []struct {
		name     string
		local    PeerConnection
		verifier PeerConnection
		serial   int64
	}{
		{"dialer", d, a, dialerSerial},
		{"acceptor", a, d, acceptorSerial},
	} {
		leaf := end.verifier.TLS.VerifiedChains[0][0]
		if !bytes.Equal(end.local.TLS.LocalCertificate[0], leaf.Raw) {
			t.Fatalf("%s: LocalCertificate is not the certificate the other end verified", end.name)
		}
		if got := leaf.SerialNumber.Int64(); got != end.serial {
			t.Fatalf("%s presented serial %d, want %d", end.name, got, end.serial)
		}
	}
}

// TestPeerAuth_ConnectionNamesBothCertificates checks that on each end
// LocalCertificate is the certificate the other end verified, with the
// reloaded node as dialer and as acceptor. A connection made after a
// ReloadMTLS names the new leaf; one made before it keeps the leaf it
// presented.
func TestPeerAuth_ConnectionNamesBothCertificates(t *testing.T) {
	ca, key := newReloadCA(t, "ca"), newReloadKey(t)
	tr := newReloadTransport(t, mtlsFor(t, ca, key, 100, ca), nil)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 7, ca))
	own, other := peerAuthListen(t, tr.listenerTLS()), peerAuthListen(t, peer.server)

	inDialer, inAcceptor := peerAuthConns(t, own, peer.client)
	outDialer, outAcceptor := peerAuthConns(t, other, tr.currentTLS().client)
	wantPeerAuthCertificates(t, inDialer, inAcceptor, 7, 100)
	wantPeerAuthCertificates(t, outDialer, outAcceptor, 100, 7)

	if err := tr.ReloadMTLS(mtlsFor(t, ca, key, 101, ca), "", nil); err != nil {
		t.Fatalf("ReloadMTLS: %v", err)
	}
	wantPeerAuthCertificates(t, inDialer, inAcceptor, 7, 100)
	wantPeerAuthCertificates(t, outDialer, outAcceptor, 100, 7)

	inDialer, inAcceptor = peerAuthConns(t, own, peer.client)
	outDialer, outAcceptor = peerAuthConns(t, other, tr.currentTLS().client)
	wantPeerAuthCertificates(t, inDialer, inAcceptor, 7, 101)
	wantPeerAuthCertificates(t, outDialer, outAcceptor, 101, 7)
}

// TestPeerAuth_ConnectionRefusedWithoutTLS13 checks that a state that is not
// a completed TLS 1.3 handshake, or that lacks the peer's verified chain or
// this end's certificate, gives no PeerConnection. The refusal is typed, with
// the no-binding reason, the remote address and the direction.
func TestPeerAuth_ConnectionRefusedWithoutTLS13(t *testing.T) {
	chains := [][]*x509.Certificate{{{Raw: []byte("peer")}}}
	local := [][]byte{[]byte("local")}
	for _, tc := range []struct {
		name  string
		state tls.ConnectionState
		want  error
	}{
		{"zero state", tls.ConnectionState{}, errPeerProofBinding},
		{"handshake not complete", tls.ConnectionState{
			Version: tls.VersionTLS13, VerifiedChains: chains, LocalCertificate: local,
		}, errPeerProofBinding},
		{"TLS 1.2", tls.ConnectionState{
			Version: tls.VersionTLS12, HandshakeComplete: true, VerifiedChains: chains, LocalCertificate: local,
		}, errPeerProofBinding},
		{"no verified chain", tls.ConnectionState{
			Version: tls.VersionTLS13, HandshakeComplete: true, LocalCertificate: local,
			PeerCertificates: chains[0],
		}, errPeerProofNoChain},
		{"empty verified chain", tls.ConnectionState{
			Version: tls.VersionTLS13, HandshakeComplete: true, LocalCertificate: local,
			VerifiedChains: [][]*x509.Certificate{{}},
		}, errPeerProofNoChain},
		{"no local certificate", tls.ConnectionState{
			Version: tls.VersionTLS13, HandshakeComplete: true, VerifiedChains: chains,
		}, errPeerAuthNoLocalCertificate},
		{"empty local certificate", tls.ConnectionState{
			Version: tls.VersionTLS13, HandshakeComplete: true, VerifiedChains: chains,
			LocalCertificate: [][]byte{{}},
		}, errPeerAuthNoLocalCertificate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, dialer := range []bool{true, false} {
				pc, err := peerConnectionFor("192.0.2.1:4000", tc.state, dialer)
				if !errors.Is(err, tc.want) {
					t.Fatalf("dialer %v: err = %v, want %v", dialer, err, tc.want)
				}
				var refused *PeerVerificationError
				if !errors.As(err, &refused) {
					t.Fatalf("dialer %v: err = %T, want *PeerVerificationError", dialer, err)
				}
				if refused.Reason != PeerVerificationNoBinding || refused.Inbound == dialer || refused.Remote != "192.0.2.1:4000" {
					t.Fatalf("dialer %v: refusal = reason %v, inbound %v, remote %q",
						dialer, refused.Reason, refused.Inbound, refused.Remote)
				}
				if pc.Dialer || pc.TLS.Version != 0 || pc.TLS.VerifiedChains != nil || pc.TLS.LocalCertificate != nil {
					t.Fatalf("dialer %v: a refused state returned a connection", dialer)
				}
			}
		})
	}
}
