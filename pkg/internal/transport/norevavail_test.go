package transport

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
)

// The extensions of RFC 9608 §3. The locations below have no URI: crypto/x509
// lists only URIs in its CRLDistributionPoints and OCSPServer fields, and the
// RFC asks for the presence of the extension or access method alone.
var (
	// noRevAvailExt is id-ce-noRevAvail with its NULL value.
	noRevAvailExt = pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 56}, Value: []byte{5, 0}}
	// crlIssuerPoint is a distribution point that names only a CRL issuer.
	crlIssuerPoint = []byte{0x30, 9, 0x30, 7, 0xa2, 5, 0x82, 3, 'c', 'r', 'l'}
	crlPointExt    = pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 31}, Value: crlIssuerPoint}
	freshestCRLExt = pkix.Extension{Id: asn1.ObjectIdentifier{2, 5, 29, 46}, Value: crlIssuerPoint}
	// ocspNameExt is an authority information access extension with an OCSP
	// location that is a DNS name.
	ocspNameExt = pkix.Extension{
		Id: asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 1, 1},
		Value: []byte{
			0x30, 18, 0x30, 16,
			6, 8, 0x2b, 6, 1, 5, 5, 7, 0x30, 1,
			0x82, 4, 'o', 'c', 's', 'p',
		},
	}
)

// noRevAvailCert issues a loopback certificate under parent, or self-signed
// when parent is nil. edit changes the template before it is signed.
func noRevAvailCert(t *testing.T, parent *reloadCA, serial int64, edit func(*x509.Certificate)) *reloadCA {
	t.Helper()
	key := newReloadKey(t)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "norevavail", SerialNumber: big.NewInt(serial).String()},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	edit(tmpl)
	issuer, signer := tmpl, key
	if parent != nil {
		issuer, signer = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, issuer, &key.PublicKey, signer)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return &reloadCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// withExtensions is an edit of noRevAvailCert that adds extensions.
func withExtensions(extra ...pkix.Extension) func(*x509.Certificate) {
	return func(c *x509.Certificate) { c.ExtraExtensions = append(c.ExtraExtensions, extra...) }
}

// asCA is an edit of noRevAvailCert that sets the CA flag and adds extensions.
func asCA(extra ...pkix.Extension) func(*x509.Certificate) {
	return func(c *x509.Certificate) {
		c.BasicConstraintsValid = true
		c.IsCA = true
		c.KeyUsage |= x509.KeyUsageCertSign
		withExtensions(extra...)(c)
	}
}

// presenting returns the material of a peer that trusts ca and presents the
// certificates, the leaf first.
func presenting(ca *reloadCA, leaf *reloadCA, intermediates ...*reloadCA) *MTLSConfig {
	pair := tls.Certificate{Certificate: [][]byte{leaf.cert.Raw}, PrivateKey: leaf.key}
	for _, c := range intermediates {
		pair.Certificate = append(pair.Certificate, c.cert.Raw)
	}
	return &MTLSConfig{CACert: ca.pem, Certificate: &pair}
}

// TestNoRevAvailContradiction_RefusedInHandshake checks RFC 9608 §3 on both
// sides of a handshake, without a revocation checker: a certificate with
// noRevAvail is refused when it also has the CA flag, a CRL distribution point,
// a freshest-CRL extension or an OCSP location, and only then.
func TestNoRevAvailContradiction_RefusedInHandshake(t *testing.T) {
	ca := newReloadCA(t, "norevavail-ca")
	leaf := func(edit func(*x509.Certificate)) *MTLSConfig {
		return presenting(ca, noRevAvailCert(t, ca, 10, edit))
	}
	under := func(intermediate *reloadCA) *MTLSConfig {
		return presenting(ca, noRevAvailCert(t, intermediate, 11, withExtensions()), intermediate)
	}
	plainCA := noRevAvailCert(t, ca, 12, asCA(crlPointExt))
	markedCA := noRevAvailCert(t, ca, 13, asCA(noRevAvailExt))
	markedRoot := noRevAvailCert(t, nil, 14, asCA(noRevAvailExt))
	trustedLeaf := noRevAvailCert(t, nil, 15, withExtensions(noRevAvailExt, ocspNameExt))

	for _, tc := range []struct {
		name string
		peer *MTLSConfig
		// bundle holds trust anchors of the judging side next to ca.
		bundle []*reloadCA
		// conflict is what the refusal names; empty for an accepted peer.
		conflict string
	}{
		{name: "noRevAvail alone", peer: leaf(withExtensions(noRevAvailExt))},
		{name: "noRevAvail with a CA issuer location", peer: leaf(func(c *x509.Certificate) {
			c.ExtraExtensions = []pkix.Extension{noRevAvailExt}
			c.IssuingCertificateURL = []string{"http://ca.example/ca.cer"}
		})},
		{name: "noRevAvail with the CA flag false", peer: leaf(func(c *x509.Certificate) {
			c.ExtraExtensions = []pkix.Extension{noRevAvailExt}
			c.BasicConstraintsValid = true
		})},
		{name: "CRL locations without noRevAvail", peer: leaf(withExtensions(crlPointExt, freshestCRLExt))},
		{name: "OCSP location without noRevAvail", peer: leaf(withExtensions(ocspNameExt))},
		{name: "CA flag without noRevAvail", peer: leaf(asCA())},
		{name: "intermediate without noRevAvail", peer: under(plainCA)},
		{
			name:   "trust anchor with noRevAvail",
			peer:   presenting(ca, noRevAvailCert(t, markedRoot, 16, withExtensions())),
			bundle: []*reloadCA{markedRoot},
		},

		{name: "CA flag", peer: leaf(asCA(noRevAvailExt)), conflict: "CA flag"},
		{name: "CRL distribution point", peer: leaf(withExtensions(noRevAvailExt, crlPointExt)), conflict: "CRL distribution points"},
		{name: "CRL distribution point first", peer: leaf(withExtensions(crlPointExt, noRevAvailExt)), conflict: "CRL distribution points"},
		{name: "CRL distribution point with a URI", peer: leaf(func(c *x509.Certificate) {
			c.ExtraExtensions = []pkix.Extension{noRevAvailExt}
			c.CRLDistributionPoints = []string{"http://ca.example/ca.crl"}
		}), conflict: "CRL distribution points"},
		{name: "freshest CRL", peer: leaf(withExtensions(noRevAvailExt, freshestCRLExt)), conflict: "freshest CRL"},
		{name: "OCSP location", peer: leaf(withExtensions(noRevAvailExt, ocspNameExt)), conflict: "OCSP location"},
		{name: "OCSP location with a URI after a CA issuer", peer: leaf(func(c *x509.Certificate) {
			c.ExtraExtensions = []pkix.Extension{noRevAvailExt}
			c.OCSPServer = []string{"http://ocsp.example"}
			c.IssuingCertificateURL = []string{"http://ca.example/ca.cer"}
		}), conflict: "OCSP location"},
		{name: "intermediate", peer: under(markedCA), conflict: "CA flag"},
		// One chain ends at markedCA as the anchor, the other goes through it.
		{name: "intermediate that is an anchor too", peer: under(markedCA), bundle: []*reloadCA{markedCA}, conflict: "CA flag"},
		{name: "leaf in the trust bundle", peer: presenting(ca, trustedLeaf), bundle: []*reloadCA{trustedLeaf}, conflict: "OCSP location"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			judge := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 2, append(tc.bundle, ca)...))
			peer := peerPair(t, tc.peer)
			serverErr, dialErr := updatingRFCsHandshake(t, judge.server, peer.client)
			acceptErr, clientErr := updatingRFCsHandshake(t, peer.server, judge.client)
			if tc.conflict == "" {
				if err := errors.Join(serverErr, dialErr, acceptErr, clientErr); err != nil {
					t.Fatalf("handshake with an acceptable certificate: %v", err)
				}
				return
			}
			for role, err := range map[string]error{"listener": serverErr, "dialer": clientErr} {
				var refusal *NoRevAvailContradictionError
				if !errors.Is(err, ErrNoRevAvailContradiction) || !errors.As(err, &refusal) {
					t.Errorf("%s's verdict = %v (%T), want ErrNoRevAvailContradiction", role, err, err)
					continue
				}
				if refusal.Conflict != tc.conflict || refusal.Serial == "" {
					t.Errorf("%s's refusal names %q of serial %q, want %q and a serial", role, refusal.Conflict, refusal.Serial, tc.conflict)
				}
			}
		})
	}
}

// accessInfo returns an authority information access extension that lists the
// entries, each given by its encoded elements.
func accessInfo(entries ...[]byte) pkix.Extension {
	var list []byte
	for _, e := range entries {
		list = append(list, derElement(0x30, e...)...)
	}
	return pkix.Extension{Id: ocspNameExt.Id, Value: derElement(0x30, list...)}
}

// derElement encodes an element with a content of less than 128 bytes.
func derElement(tag byte, content ...byte) []byte {
	return append([]byte{tag, byte(len(content))}, content...)
}

// TestNoRevAvailContradiction_AccessInformationEntries: next to noRevAvail, an
// authority information access extension is accepted only when each entry has
// the form of RFC 5280 §4.2.2.1 and none is an OCSP location. One that cannot be
// read is refused, because it can hide such a location.
func TestNoRevAvailContradiction_AccessInformationEntries(t *testing.T) {
	const unreadable, ocsp = "unreadable authority information access", "OCSP location"
	var (
		// The content of id-ad-ocsp and id-ad-caIssuers.
		ocspID   = []byte{0x2b, 6, 1, 5, 5, 7, 0x30, 1}
		issuerID = []byte{0x2b, 6, 1, 5, 5, 7, 0x30, 2}
		method   = derElement(6, issuerID...)
		uri      = derElement(0x86, []byte("http://ca.example/ca.cer")...)
		issuer   = slices.Concat(method, uri)
	)
	type entryCase struct {
		name string
		ext  pkix.Extension
		// conflict is what the refusal names; empty for an accepted extension.
		conflict string
		// handshake is set when crypto/x509 accepts the certificate, so that
		// only this check can refuse it in a handshake.
		handshake bool
	}
	cases := []entryCase{
		{name: "CA issuer", ext: accessInfo(issuer), handshake: true},
		{name: "two CA issuers", ext: accessInfo(issuer, issuer), handshake: true},
		// 1.3.2147483647: the largest component crypto/x509 reads.
		{name: "method with a large component", handshake: true,
			ext: accessInfo(slices.Concat(derElement(6, 0x2b, 0x87, 0xff, 0xff, 0xff, 0x7f), uri))},
		// encoding/asn1 and crypto/x509 refuse this component of 70 bits.
		{name: "method with a huge component",
			ext: accessInfo(slices.Concat(derElement(6, 0x2b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f), uri))},

		{name: "cut short", ext: pkix.Extension{Id: ocspNameExt.Id, Value: ocspNameExt.Value[:len(ocspNameExt.Value)-1]}, conflict: unreadable},
		{name: "data after the list", ext: pkix.Extension{Id: ocspNameExt.Id, Value: append(accessInfo(issuer).Value, 5, 0)}, conflict: unreadable},
		{name: "OCSP location after an empty list", ext: pkix.Extension{Id: ocspNameExt.Id, Value: append([]byte{0x30, 0}, ocspNameExt.Value...)}, conflict: unreadable},
		{name: "not a list", ext: pkix.Extension{Id: ocspNameExt.Id, Value: derElement(0x31, derElement(0x30, issuer...)...)}, conflict: unreadable},
		{name: "empty list", ext: accessInfo(), conflict: unreadable, handshake: true},
		{name: "entry that is no sequence", ext: pkix.Extension{Id: ocspNameExt.Id, Value: derElement(0x30, derElement(0x31, issuer...)...)}, conflict: unreadable},

		{name: "empty entry", ext: accessInfo(nil), conflict: unreadable},
		{name: "method missing", ext: accessInfo(uri), conflict: unreadable},
		{name: "method of another type", ext: accessInfo(slices.Concat(derElement(4, issuerID...), uri)), conflict: unreadable},
		{name: "method without content", ext: accessInfo(slices.Concat(derElement(6), uri)), conflict: unreadable},
		{name: "method cut inside a component", ext: accessInfo(slices.Concat(derElement(6, 0x2b, 0x86), uri)), conflict: unreadable},
		{name: "method with a padded component", ext: accessInfo(slices.Concat(derElement(6, 0x2b, 0x80, 1), uri)), conflict: unreadable},
		{name: "method with a length of two bytes", ext: accessInfo(slices.Concat([]byte{6, 0x81, 8}, issuerID, uri)), conflict: unreadable},

		{name: "location missing", ext: accessInfo(method), conflict: unreadable, handshake: true},
		{name: "OCSP location missing", ext: accessInfo(derElement(6, ocspID...)), conflict: unreadable, handshake: true},
		{name: "location of a universal type", ext: accessInfo(slices.Concat(method, derElement(0x16, 'c', 'a'))), conflict: unreadable, handshake: true},
		{name: "location with tag 9", ext: accessInfo(slices.Concat(method, derElement(0x89, 'c', 'a'))), conflict: unreadable, handshake: true},
		{name: "location cut short", ext: accessInfo(slices.Concat(method, []byte{0x82, 3, 'c', 'a'})), conflict: unreadable, handshake: true},

		{name: "element after the location", ext: accessInfo(slices.Concat(issuer, derElement(5))), conflict: unreadable, handshake: true},
		{name: "OCSP location after the location", ext: accessInfo(slices.Concat(issuer, derElement(6, ocspID...), uri)), conflict: unreadable, handshake: true},
		{name: "unreadable entry after a CA issuer", ext: accessInfo(issuer, method), conflict: unreadable, handshake: true},
	}
	// The name forms of RFC 5280 §4.2.1.6: 0x80 is context-specific, 0x20
	// constructed.
	for tag, form := range []byte{0xa0, 0x81, 0x82, 0xa3, 0xa4, 0xa5, 0x86, 0x87, 0x88} {
		name := fmt.Sprintf("name form %d", tag)
		location, other := derElement(form, 5, 0), derElement(form^0x20, 5, 0)
		cases = append(cases,
			entryCase{name: name, ext: accessInfo(slices.Concat(method, location)), handshake: true},
			entryCase{name: name + " of an OCSP location", ext: accessInfo(slices.Concat(derElement(6, ocspID...), location)), conflict: ocsp, handshake: true},
			entryCase{name: name + " primitive for constructed or the reverse", ext: accessInfo(slices.Concat(method, other)), conflict: unreadable, handshake: true},
		)
	}

	ca := newReloadCA(t, "norevavail-ca")
	judge := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 2, ca))
	if judge.server.VerifyConnection == nil || judge.client.VerifyConnection == nil {
		t.Fatal("no VerifyConnection callback without a revocation checker")
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			check := func(role string, err error) {
				t.Helper()
				if tc.conflict == "" {
					if err != nil {
						t.Errorf("%s refused an acceptable certificate: %v", role, err)
					}
					return
				}
				var refusal *NoRevAvailContradictionError
				if !errors.As(err, &refusal) || refusal.Conflict != tc.conflict {
					t.Errorf("%s's verdict = %v, want a refusal that names %q", role, err, tc.conflict)
				}
			}
			leaf := &x509.Certificate{SerialNumber: big.NewInt(20), Extensions: []pkix.Extension{noRevAvailExt, tc.ext}}
			state := tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{leaf, ca.cert}}}
			check("listener callback", judge.server.VerifyConnection(state))
			check("dialer callback", judge.client.VerifyConnection(state))
			if !tc.handshake {
				return
			}
			peer := peerPair(t, presenting(ca, noRevAvailCert(t, ca, 21, withExtensions(noRevAvailExt, tc.ext))))
			serverErr, _ := updatingRFCsHandshake(t, judge.server, peer.client)
			_, clientErr := updatingRFCsHandshake(t, peer.server, judge.client)
			check("listener", serverErr)
			check("dialer", clientErr)
		})
	}
}

// TestNoRevAvailContradiction_RevocationCheckStillRuns: noRevAvail does not
// take a certificate out of the configured revocation check, and the
// contradiction is refused before that check.
func TestNoRevAvailContradiction_RevocationCheckStillRuns(t *testing.T) {
	ca := newReloadCA(t, "norevavail-ca")
	checker := revocation.NewChecker(revocation.Config{Mode: revocation.ModeCRL}, ca.cert)
	pair, err := buildMTLSTLS(mtlsFor(t, ca, newReloadKey(t), 2, ca), checker)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	for _, tc := range []struct {
		name string
		leaf *reloadCA
		want error
	}{
		{"noRevAvail alone", noRevAvailCert(t, ca, 30, withExtensions(noRevAvailExt)), revocation.ErrCertificateRevoked},
		{"contradiction", noRevAvailCert(t, ca, 31, withExtensions(noRevAvailExt, crlPointExt)), ErrNoRevAvailContradiction},
	} {
		checker.AddRevokedSerial(tc.leaf.cert.SerialNumber.Text(16))
		peer := peerPair(t, presenting(ca, tc.leaf))
		serverErr, _ := updatingRFCsHandshake(t, pair.server, peer.client)
		_, clientErr := updatingRFCsHandshake(t, peer.server, pair.client)
		if !errors.Is(serverErr, tc.want) || !errors.Is(clientErr, tc.want) {
			t.Errorf("%s: listener %v, dialer %v, want %v from both", tc.name, serverErr, clientErr, tc.want)
		}
	}
}

// TestNoRevAvailContradiction_ProductionListener: the listener of a started
// transport without a revocation checker refuses such a peer and admits one
// whose certificate has noRevAvail alone.
func TestNoRevAvailContradiction_ProductionListener(t *testing.T) {
	ca := newReloadCA(t, "norevavail-ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 2, ca), nil)
	productionListen(t, tr)
	dial := func(leaf *reloadCA) (*quic.Conn, error) {
		cfg := peerPair(t, presenting(ca, leaf)).client.Clone()
		cfg.ServerName = "localhost"
		ctx, cancel := context.WithTimeout(t.Context(), testDialTimeout)
		defer cancel()
		conn, err := quic.DialAddr(ctx, tr.Addr().String(), cfg, &quic.Config{HandshakeIdleTimeout: testDialTimeout})
		if err == nil {
			t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
		}
		return conn, err
	}

	if _, err := dial(noRevAvailCert(t, ca, 40, withExtensions(noRevAvailExt))); err != nil {
		t.Fatalf("dial with noRevAvail alone: %v", err)
	}
	pollUntil(t, testDialTimeout, time.Millisecond, "the peer with noRevAvail alone was never admitted",
		func() bool { return inboundConnCount(tr) == 1 })

	conn, err := dial(noRevAvailCert(t, ca, 41, withExtensions(noRevAvailExt, crlPointExt)))
	if err == nil {
		// A TLS 1.3 client is done before the listener has judged its
		// certificate, so the verdict is the cause of the close.
		select {
		case <-conn.Context().Done():
			err = context.Cause(conn.Context())
		case <-time.After(testDialTimeout):
			t.Fatal("the listener did not refuse the peer: the connection is still open")
		}
	}
	const alertBadCertificate = 42 // RFC 8446, Section 6
	if verdict := refusedByListener(alertBadCertificate)(err); verdict != nil {
		t.Fatalf("the peer was not refused as expected: %v", verdict)
	}
}

// TestNoRevAvailContradiction_ProductionDial: the dial of a transport without a
// revocation checker refuses such a listener and accepts one whose certificate
// has noRevAvail alone.
func TestNoRevAvailContradiction_ProductionDial(t *testing.T) {
	ca := newReloadCA(t, "norevavail-ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 2, ca), nil)
	productionListen(t, tr)
	listen := func(leaf *reloadCA) string {
		return listenEchoStreams(t, peerPair(t, presenting(ca, leaf)).server)
	}

	if _, err := tr.dialForTest(listen(noRevAvailCert(t, ca, 50, withExtensions(noRevAvailExt)))); err != nil {
		t.Fatalf("dial to a listener with noRevAvail alone: %v", err)
	}
	_, err := tr.dialForTest(listen(noRevAvailCert(t, ca, 51, withExtensions(noRevAvailExt, ocspNameExt))))
	if !errors.Is(err, ErrNoRevAvailContradiction) {
		t.Fatalf("dial = %v, want ErrNoRevAvailContradiction", err)
	}
}
