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
// a freshest-CRL extension, an OCSP location or an access location that is
// malformed, and only then.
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
	// The location of the CA issuer, 1.3.6.1.5.5.7.48.2, is a DNS name that is
	// not an IA5String. crypto/x509 accepts the certificate.
	malformedNameExt := accessInfo(slices.Concat(
		derElement(6, 0x2b, 6, 1, 5, 5, 7, 0x30, 2), derElement(0x82, 'c', 'a', 0xe9)))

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
		{name: "malformed name without noRevAvail", peer: leaf(withExtensions(malformedNameExt))},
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
		{name: "malformed name", peer: leaf(withExtensions(noRevAvailExt, malformedNameExt)), conflict: "unreadable authority information access"},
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

// nameContent is the content of a GeneralName, without its tag and length.
type nameContent struct {
	name string
	der  []byte
}

// generalNameForm is a name form with the first byte of its encoding.
type generalNameForm struct {
	name              string
	tag               byte
	accepted, refused []nameContent
}

// generalNameForms lists the name forms of RFC 5280 §4.2.1.6. Each has contents
// that have the form and contents that do not.
func generalNameForms() []generalNameForm {
	join := slices.Concat[[]byte]
	// What follows builds a name with the common name "ca".
	var (
		oid      = derElement(6, 0x55, 4, 3)
		padded   = derElement(6, 0x55, 0x80, 3)
		text     = derElement(0x0c, 'c', 'a')
		cutShort = []byte{0x0c, 3, 'c', 'a'}
		// Tag number 31 takes a second byte.
		highTag = []byte{0xdf, 31, 2, 'c', 'a'}
	)
	rdn := func(attribute ...[]byte) []byte { return derElement(0x31, derElement(0x30, join(attribute...)...)...) }
	dn := func(rdns ...[]byte) []byte { return derElement(0x30, join(rdns...)...) }
	// The two explicitly tagged elements of an ediPartyName.
	assigner := func(content ...byte) []byte { return derElement(0xa0, content...) }
	party := func(content ...byte) []byte { return derElement(0xa1, content...) }
	ia5Refused := []nameContent{
		{"first byte not in IA5", []byte{0x80, 'a'}},
		{"last byte not in IA5", []byte{'c', 'a', 0xff}},
	}

	// The forms of a DirectoryString, as the partyName and as the nameAssigner.
	var ediAccepted, ediRefused []nameContent
	both := func(list []nameContent, what string, der []byte) []nameContent {
		return append(list,
			nameContent{"party: " + what, party(der...)},
			nameContent{"assigner: " + what, join(assigner(der...), party(text...))})
	}
	for _, c := range []nameContent{
		{"utf8String", derElement(0x0c, []byte("c\u00e9\U0010ffff")...)},
		{"printableString", derElement(0x13, []byte("azAZ09 '()+,-./:=?")...)},
		// Not in the character set, but crypto/x509 accepts both in a name.
		{"printableString with an asterisk and an ampersand", derElement(0x13, '*', '&')},
		{"teletexString", derElement(0x14, 'c', 0xe9)},
		{"universalString", derElement(0x1c, 0, 0, 0, 'c', 0, 0x10, 0xff, 0xff)},
		{"bmpString", derElement(0x1e, 0, 'c', 0xd7, 0xff, 0xe0, 0)},
	} {
		ediAccepted = both(ediAccepted, c.name, c.der)
	}
	for _, c := range []nameContent{
		{"utf8String cut inside a character", derElement(0x0c, 'c', 0xc3)},
		{"utf8String with a surrogate", derElement(0x0c, 0xed, 0xa0, 0x80)},
		{"printableString with an at sign", derElement(0x13, 'c', '@')},
		{"printableString with a byte outside ASCII", derElement(0x13, 'c', 0xe9)},
		{"universalString of 5 bytes", derElement(0x1c, 0, 0, 0, 'c', 0)},
		{"universalString with a surrogate", derElement(0x1c, 0, 0, 0xd8, 0)},
		{"universalString above the last code point", derElement(0x1c, 0, 0x11, 0, 0)},
		{"universalString with the highest bit set", derElement(0x1c, 0x80, 0, 0, 'c')},
		{"bmpString of 3 bytes", derElement(0x1e, 0, 'c', 0)},
		{"bmpString with the first surrogate", derElement(0x1e, 0, 'c', 0xd8, 0)},
		{"bmpString with the last surrogate", derElement(0x1e, 0xdf, 0xff)},
	} {
		ediRefused = both(ediRefused, c.name, c.der)
	}

	// One element with others inside it, as the value of an otherName, as the
	// value of an attribute and as an element of an x400Address.
	nested := func(levels int) []byte {
		der := text
		for range levels {
			der = derElement(0x30, der...)
		}
		return der
	}
	nestedAccepted := []nameContent{
		{"nested value with a high tag number", derElement(0x30, join([]byte{0xbf, 31, byte(len(text))}, text, highTag)...)},
		{"value nested 16 levels deep", nested(16)},
	}
	nestedRefused := []nameContent{
		{"nested element cut short", derElement(0x30, cutShort...)},
		{"second nested element cut short", derElement(0x30, join(text, cutShort)...)},
		{"element cut short two levels down", derElement(0x30, join(text, derElement(0xa0, cutShort...))...)},
		{"element cut short under a high tag number", derElement(0x30, join([]byte{0xbf, 31, byte(len(cutShort))}, cutShort)...)},
		{"nested indefinite length", derElement(0x30, 0x30, 0x80, 0, 0)},
		{"value nested 17 levels deep", nested(17)},
	}
	with := func(list, more []nameContent, wrap func(der []byte) []byte) []nameContent {
		for _, c := range more {
			list = append(list, nameContent{c.name, wrap(c.der)})
		}
		return list
	}
	// Members of a relative name. DER orders them by their encodings: the
	// organization with one letter is the shortest, so its length byte is the
	// lowest, and the types order the other two.
	set := func(members ...[]byte) []byte { return dn(derElement(0x31, join(members...)...)) }
	var (
		shortOrg = derElement(0x30, join(derElement(6, 0x55, 4, 10), derElement(0x0c, 'c'))...)
		common   = derElement(0x30, join(oid, text)...)
		org      = derElement(0x30, join(derElement(6, 0x55, 4, 10), text)...)
	)
	asOtherName := func(der []byte) []byte { return join(oid, derElement(0xa0, der...)) }
	asAttribute := func(der []byte) []byte { return dn(rdn(oid, der)) }
	asAddress := func(der []byte) []byte { return join(derElement(0x30), der) }

	return []generalNameForm{
		{
			name: "otherName", tag: 0xa0,
			accepted: with([]nameContent{
				{"text", join(oid, derElement(0xa0, text...))},
				{"value with a high tag number", join(oid, derElement(0xa0, highTag...))},
			}, nestedAccepted, asOtherName),
			refused: with([]nameContent{
				{"empty", nil},
				{"type missing", derElement(0xa0, text...)},
				{"type with a padded component", join(padded, derElement(0xa0, text...))},
				{"value missing", oid},
				{"value without its tag", join(oid, text)},
				{"value with tag 1", join(oid, derElement(0xa1, text...))},
				{"value with a primitive tag", join(oid, derElement(0x80, text...))},
				{"value empty", join(oid, derElement(0xa0))},
				{"value cut short", join(oid, derElement(0xa0, cutShort...))},
				{"two values", join(oid, derElement(0xa0, join(text, text)...))},
				{"element after the value", join(oid, derElement(0xa0, text...), text)},
			}, nestedRefused, asOtherName),
		},
		{
			name: "rfc822Name", tag: 0x81,
			accepted: []nameContent{{"address", []byte("ca@ca.example")}, {"empty", nil}, {"last IA5 byte", []byte{0x7f}}},
			refused:  ia5Refused,
		},
		{
			name: "dNSName", tag: 0x82,
			accepted: []nameContent{{"name", []byte("ca.example")}, {"empty", nil}},
			refused:  ia5Refused,
		},
		{
			name: "x400Address", tag: 0xa3,
			accepted: with([]nameContent{
				// A country name and nothing else.
				{"country", derElement(0x30, derElement(0x61, derElement(0x13, 'D', 'E')...)...)},
				{"with domain attributes", join(derElement(0x30), derElement(0x30))},
			}, nestedAccepted, asAddress),
			refused: with([]nameContent{
				{"element cut short", []byte{0x30, 3, 0x13, 0}},
				{"second element cut short", []byte{0x30, 0, 0x30}},
			}, nestedRefused, asAddress),
		},
		{
			name: "directoryName", tag: 0xa4,
			accepted: with([]nameContent{
				{"common name", dn(rdn(oid, text))},
				{"two relative names", dn(rdn(oid, text), rdn(oid, text))},
				{"two equal attributes in a relative name", set(common, common)},
				{"two attributes in order", set(common, org)},
				{"three attributes in order", set(shortOrg, common, org)},
				{"value with a high tag number", dn(rdn(oid, highTag))},
				{"no relative name", dn()},
			}, nestedAccepted, asAttribute),
			refused: with([]nameContent{
				{"empty", nil},
				{"set for the sequence", derElement(0x31, rdn(oid, text)...)},
				{"two names", join(dn(rdn(oid, text)), dn(rdn(oid, text)))},
				{"relative name that is no set", dn(derElement(0x30, derElement(0x30, join(oid, text)...)...))},
				{"relative name without an attribute", dn(rdn(oid, text), derElement(0x31))},
				{"attribute that is no sequence", dn(derElement(0x31, derElement(0x31, join(oid, text)...)...))},
				{"attribute without a type", dn(rdn(text))},
				{"type with a padded component", dn(rdn(padded, text))},
				{"attribute without a value", dn(rdn(oid))},
				{"value cut short", dn(rdn(oid, cutShort))},
				{"two values", dn(rdn(oid, text, text))},
				{"two attributes in the wrong order", set(org, common)},
				{"longer attribute before a shorter one", set(common, shortOrg)},
				{"last of three attributes in the wrong order", set(shortOrg, org, common)},
				{"wrong order in the second relative name", dn(rdn(oid, text), derElement(0x31, join(org, common)...))},
			}, nestedRefused, asAttribute),
		},
		{
			name: "ediPartyName", tag: 0xa5,
			accepted: ediAccepted,
			refused: append(ediRefused, []nameContent{
				{"empty", nil},
				{"party missing", assigner(text...)},
				{"party without its tag", text},
				{"party before the assigner", join(party(text...), assigner(text...))},
				{"element after the party", join(party(text...), text)},
				{"party with a primitive tag", derElement(0x81, text...)},
				{"party without a string", party()},
				{"party that is no directory string", party(derElement(0x16, 'c', 'a')...)},
				{"party with an empty string", party(derElement(0x0c)...)},
				{"party with two strings", party(join(text, text)...)},
				{"party cut short", party(cutShort...)},
				{"assigner without a string", join(assigner(), party(text...))},
				{"assigner that is no directory string", join(assigner(derElement(0x16, 'c', 'a')...), party(text...))},
			}...),
		},
		{
			name: "uniformResourceIdentifier", tag: 0x86,
			accepted: []nameContent{{"URI", []byte("http://ca.example/ca.cer")}, {"empty", nil}},
			refused:  ia5Refused,
		},
		{
			name: "iPAddress", tag: 0x87,
			accepted: []nameContent{{"IPv4", net.IPv4(192, 0, 2, 1).To4()}, {"IPv6", net.ParseIP("2001:db8::1")}},
			refused: []nameContent{
				{"empty", nil},
				{"3 bytes", make([]byte, 3)},
				{"IPv4 with a mask", make([]byte, 8)},
				{"IPv6 with a mask", make([]byte, 32)},
			},
		},
		{
			name: "registeredID", tag: 0x88,
			accepted: []nameContent{{"identifier", []byte{0x55, 4, 3}}},
			refused: []nameContent{
				{"empty", nil},
				{"padded component", []byte{0x55, 0x80, 3}},
				{"cut inside a component", []byte{0x55, 0x84}},
			},
		},
	}
}

// TestNoRevAvailContradiction_AccessInformationEntries: next to noRevAvail, an
// authority information access extension is accepted only when each entry has
// the form of RFC 5280 §4.2.2.1, its name included, and none is an OCSP location.
// One that cannot be read is refused, because it can hide such a location.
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
	for _, form := range generalNameForms() {
		add := func(what string, method []byte, tag byte, content []byte, conflict string) {
			ext := accessInfo(slices.Concat(method, derElement(tag, content...)))
			cases = append(cases, entryCase{name: form.name + ", " + what, ext: ext, conflict: conflict, handshake: true})
		}
		for _, c := range form.accepted {
			add(c.name, method, form.tag, c.der, "")
		}
		for _, c := range form.refused {
			add("malformed: "+c.name, method, form.tag, c.der, unreadable)
		}
		add("of an OCSP location", derElement(6, ocspID...), form.tag, form.accepted[0].der, ocsp)
		// 0x20 marks a constructed element.
		add("primitive for constructed or the reverse", method, form.tag^0x20, form.accepted[0].der, unreadable)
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
