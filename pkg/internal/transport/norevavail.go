package transport

import (
	"bytes"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"

	"golang.org/x/crypto/cryptobyte"
	cryptobyte_asn1 "golang.org/x/crypto/cryptobyte/asn1"
)

// The extensions RFC 9608 Section 3 names, by object identifier.
var (
	oidNoRevAvail            = asn1.ObjectIdentifier{2, 5, 29, 56}
	oidCRLDistributionPoints = asn1.ObjectIdentifier{2, 5, 29, 31}
	oidFreshestCRL           = asn1.ObjectIdentifier{2, 5, 29, 46}
	oidAuthorityInfoAccess   = asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 1, 1}
)

// ocspMethod is the encoded content of id-ad-ocsp, 1.3.6.1.5.5.7.48.1.
var ocspMethod = []byte{0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x30, 0x01}

// refuseNoRevAvailContradiction returns a *NoRevAvailContradictionError when a
// certificate of the verified chains has noRevAvail together with something RFC
// 9608 Section 3 forbids next to it. The RFC makes that certificate invalid.
//
// It judges every certificate of every chain but the trust anchor, the last one
// of a chain: path validation does not judge an anchor (RFC 5280 Section 6.1),
// the operator vouches for it. The peer's own certificate is judged always, also
// when it is itself in the trust bundle and so the only one of its chain.
//
// One chain with such a certificate is enough, also when another chain has
// none: the peer verification hooks get the first chain, and must not get one
// with an invalid certificate.
func refuseNoRevAvailContradiction(chains [][]*x509.Certificate) error {
	for _, chain := range chains {
		for i, cert := range chain {
			if i > 0 && i == len(chain)-1 {
				break
			}
			if conflict := noRevAvailConflict(cert); conflict != "" {
				return &NoRevAvailContradictionError{Serial: cert.SerialNumber.Text(16), Conflict: conflict}
			}
		}
	}
	return nil
}

// noRevAvailConflict names what contradicts the noRevAvail extension of cert,
// or returns "" when nothing does or cert does not have the extension. It reads
// the extensions themselves, because the presence of one is what counts and
// crypto/x509 lists only the locations that are URIs.
func noRevAvailConflict(cert *x509.Certificate) string {
	if extension(cert, oidNoRevAvail) == nil {
		return ""
	}
	if cert.IsCA {
		return "CA flag"
	}
	if extension(cert, oidCRLDistributionPoints) != nil {
		return "CRL distribution points"
	}
	if extension(cert, oidFreshestCRL) != nil {
		return "freshest CRL"
	}
	if access := extension(cert, oidAuthorityInfoAccess); access != nil {
		return ocspConflict(access.Value)
	}
	return ""
}

// ocspConflict looks for an OCSP location, of any name form, in the value of an
// authority information access extension. A value that does not have the form of
// RFC 5280 Section 4.2.2.1 is a conflict too: it can hide such a location.
// crypto/x509 accepts some of those values.
//
// An empty list is such a value: the RFC asks for at least one entry.
func ocspConflict(value []byte) string {
	const unreadable = "unreadable authority information access"
	in := cryptobyte.String(value)
	var list cryptobyte.String
	if !in.ReadASN1(&list, cryptobyte_asn1.SEQUENCE) || !in.Empty() || list.Empty() {
		return unreadable
	}
	for !list.Empty() {
		var entry, method cryptobyte.String
		if !list.ReadASN1(&entry, cryptobyte_asn1.SEQUENCE) ||
			!entry.ReadASN1(&method, cryptobyte_asn1.OBJECT_IDENTIFIER) || !wellFormedOID(method) ||
			!skipGeneralName(&entry) || !entry.Empty() {
			return unreadable
		}
		if bytes.Equal(method, ocspMethod) {
			return "OCSP location"
		}
	}
	return ""
}

// wellFormedOID reports whether content is the content of an object identifier:
// one or more components, each complete and without padding (X.690 Section
// 8.19.2). It sets no limit on a component. The decoders of encoding/asn1 and
// cryptobyte do, and a method other than OCSP may have a larger one.
func wellFormedOID(content []byte) bool {
	start := true // the next byte is the first one of a component
	for _, b := range content {
		if start && b == 0x80 {
			return false
		}
		start = b&0x80 == 0
	}
	return len(content) > 0 && start
}

// skipGeneralName reads one GeneralName (RFC 5280 Section 4.2.1.6) and reports
// whether there was one. It checks the tag and the length, not the name itself:
// the method alone decides about an entry.
func skipGeneralName(in *cryptobyte.String) bool {
	var name cryptobyte.String
	var tag cryptobyte_asn1.Tag
	if !in.ReadAnyASN1(&name, &tag) {
		return false
	}
	switch tag {
	case cryptobyte_asn1.Tag(0).ContextSpecific().Constructed(), // otherName
		cryptobyte_asn1.Tag(1).ContextSpecific(),               // rfc822Name
		cryptobyte_asn1.Tag(2).ContextSpecific(),               // dNSName
		cryptobyte_asn1.Tag(3).ContextSpecific().Constructed(), // x400Address
		cryptobyte_asn1.Tag(4).ContextSpecific().Constructed(), // directoryName
		cryptobyte_asn1.Tag(5).ContextSpecific().Constructed(), // ediPartyName
		cryptobyte_asn1.Tag(6).ContextSpecific(),               // uniformResourceIdentifier
		cryptobyte_asn1.Tag(7).ContextSpecific(),               // iPAddress
		cryptobyte_asn1.Tag(8).ContextSpecific():               // registeredID
		return true
	}
	return false
}

// extension returns the extension of cert with the identifier id, or nil.
func extension(cert *x509.Certificate, id asn1.ObjectIdentifier) *pkix.Extension {
	for i := range cert.Extensions {
		if cert.Extensions[i].Id.Equal(id) {
			return &cert.Extensions[i]
		}
	}
	return nil
}
