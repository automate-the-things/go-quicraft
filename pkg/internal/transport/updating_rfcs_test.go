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
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"io"
	"math/big"
	"net"
	"testing"
	"time"
)

// updatingRFCsLeaf issues a loopback leaf with the given extra extensions and
// returns it as a certificate that is ready to present.
func updatingRFCsLeaf(t *testing.T, ca *reloadCA, extra ...pkix.Extension) tls.Certificate {
	t.Helper()
	key := newReloadKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:    big.NewInt(7),
		Subject:         pkix.Name{CommonName: "localhost"},
		DNSNames:        []string{"localhost"},
		NotBefore:       time.Now().Add(-time.Minute),
		NotAfter:        time.Now().Add(time.Hour),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		ExtraExtensions: extra,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create leaf: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// unsigned replaces the signature of leaf by id-alg-unsigned and an empty
// value, the form of RFC 9925 §3.1.
func unsigned(t *testing.T, leaf tls.Certificate) tls.Certificate {
	t.Helper()
	var outer struct {
		TBS       asn1.RawValue
		Algorithm pkix.AlgorithmIdentifier
		Signature asn1.BitString
	}
	if rest, err := asn1.Unmarshal(leaf.Certificate[0], &outer); err != nil || len(rest) != 0 {
		t.Fatalf("parse leaf: %v (%d trailing bytes)", err, len(rest))
	}
	was, err := asn1.Marshal(outer.Algorithm)
	if err != nil {
		t.Fatalf("marshal signature algorithm: %v", err)
	}
	outer.Algorithm = pkix.AlgorithmIdentifier{Algorithm: asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 6, 36}}
	outer.Signature = asn1.BitString{}
	now, err := asn1.Marshal(outer.Algorithm)
	if err != nil {
		t.Fatalf("marshal id-alg-unsigned: %v", err)
	}
	if len(was) != len(now) || bytes.Count(outer.TBS.FullBytes, was) != 1 {
		t.Fatalf("setup: the algorithm identifier %x cannot be replaced in place", was)
	}
	outer.TBS = asn1.RawValue{FullBytes: bytes.Replace(outer.TBS.FullBytes, was, now, 1)}
	der, err := asn1.Marshal(outer)
	if err != nil {
		t.Fatalf("marshal unsigned leaf: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: leaf.PrivateKey}
}

// loopbackPair returns the two ends of one loopback connection. A net.Pipe has
// no buffer, so a side that refuses its peer half way through the peer's flight
// would block on its alert until the deadline.
func loopbackPair(t *testing.T) (serverEnd, clientEnd net.Conn) {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	var dialer net.Dialer
	if clientEnd, err = dialer.DialContext(t.Context(), "tcp", ln.Addr().String()); err != nil {
		t.Fatalf("dial: %v", err)
	}
	if serverEnd, err = ln.Accept(); err != nil {
		t.Fatalf("accept: %v", err)
	}
	for _, end := range []net.Conn{serverEnd, clientEnd} {
		t.Cleanup(func() { _ = end.Close() })
		if err := end.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
			t.Fatalf("set deadline: %v", err)
		}
	}
	return serverEnd, clientEnd
}

// updatingRFCsHandshake runs one handshake and returns what each side made of
// it. The client reads after its handshake, because a TLS 1.3 server judges the
// client certificate after the client has finished.
func updatingRFCsHandshake(t *testing.T, server, client *tls.Config) (serverErr, clientErr error) {
	t.Helper()
	serverEnd, clientEnd := loopbackPair(t)
	done := make(chan error, 1)
	go func() {
		conn := tls.Server(serverEnd, server)
		err := conn.HandshakeContext(t.Context())
		_ = conn.Close()
		done <- err
	}()
	client = client.Clone()
	client.ServerName = "localhost"
	conn := tls.Client(clientEnd, client)
	clientErr = conn.HandshakeContext(t.Context())
	if clientErr == nil {
		if _, err := conn.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			clientErr = err
		}
	}
	_ = clientEnd.Close()
	return <-done, clientErr
}

// TestUpdatingRFCs_LeafRefusedInHandshake checks on both sides of a handshake
// that the production configuration refuses a leaf with a critical extension it
// does not know (RFC 5280 §6.1.5 (f) with erratum 9259) and a leaf without a
// signature (RFC 9925 §4).
func TestUpdatingRFCs_LeafRefusedInHandshake(t *testing.T) {
	ca := newReloadCA(t, "updating-rfcs-ca")
	good := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 2, ca))
	unknown := pkix.Extension{Id: asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 32473, 1}, Value: []byte{5, 0}}
	critical := unknown
	critical.Critical = true

	isUnhandled := func(err error) bool {
		var want x509.UnhandledCriticalExtension
		return errors.As(err, &want)
	}
	isUnknownAuthority := func(err error) bool {
		var want x509.UnknownAuthorityError
		return errors.As(err, &want)
	}
	for _, tc := range []struct {
		name    string
		leaf    tls.Certificate
		refused func(error) bool
	}{
		{"unknown non-critical extension", updatingRFCsLeaf(t, ca, unknown), nil},
		{"unknown critical extension", updatingRFCsLeaf(t, ca, critical), isUnhandled},
		{"unsigned", unsigned(t, updatingRFCsLeaf(t, ca)), isUnknownAuthority},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := peerPair(t, &MTLSConfig{CACert: ca.pem, Certificate: &tc.leaf})
			serverErr, dialErr := updatingRFCsHandshake(t, good.server, peer.client)
			acceptErr, clientErr := updatingRFCsHandshake(t, peer.server, good.client)
			if tc.refused == nil {
				if err := errors.Join(serverErr, dialErr, acceptErr, clientErr); err != nil {
					t.Fatalf("handshake with an acceptable leaf: %v", err)
				}
				return
			}
			if !tc.refused(serverErr) {
				t.Errorf("listener's verdict on the leaf = %v (%T)", serverErr, serverErr)
			}
			if !tc.refused(clientErr) {
				t.Errorf("dialer's verdict on the leaf = %v (%T)", clientErr, clientErr)
			}
		})
	}
}

// TestUpdatingRFCs_ClientHelloWithoutSupportedVersions checks that the listener
// configuration answers a ClientHello without the supported_versions extension
// with a protocol_version alert (RFC 9846 §E.2 with erratum 9040): the listener
// serves TLS 1.3 only, so no older version is left to proceed with.
func TestUpdatingRFCs_ClientHelloWithoutSupportedVersions(t *testing.T) {
	ca := newReloadCA(t, "updating-rfcs-ca")
	pair := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 2, ca))
	for _, tc := range []struct {
		name          string
		legacyVersion uint16
	}{
		{"TLS 1.2", tls.VersionTLS12},
		{"TLS 1.1", tls.VersionTLS11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hello := []byte{byte(tc.legacyVersion >> 8), byte(tc.legacyVersion)}
			hello = append(hello, bytes.Repeat([]byte{0x5a}, 32)...) // random
			hello = append(hello, 0)                                 // no session id
			hello = append(hello, 0, 2, 0xc0, 0x2b)                  // one TLS 1.2 cipher suite
			hello = append(hello, 1, 0)                              // no compression
			message := append([]byte{1, 0, 0, byte(len(hello))}, hello...)
			record := append([]byte{22, 3, 1, 0, byte(len(message))}, message...)

			serverEnd, clientEnd := loopbackPair(t)
			done := make(chan error, 1)
			go func() {
				err := tls.Server(serverEnd, pair.server).HandshakeContext(t.Context())
				_ = serverEnd.Close()
				done <- err
			}()
			if _, err := clientEnd.Write(record); err != nil {
				t.Fatalf("write ClientHello: %v", err)
			}
			answer, err := io.ReadAll(clientEnd)
			if err != nil {
				t.Fatalf("read the answer: %v", err)
			}
			if err := <-done; err == nil {
				t.Fatal("the listener completed a handshake without TLS 1.3")
			}
			const alertRecord, protocolVersion = 21, 70
			if len(answer) != 7 || answer[0] != alertRecord || answer[6] != protocolVersion {
				t.Fatalf("answer = %x, want one protocol_version alert", answer)
			}
		})
	}
}
