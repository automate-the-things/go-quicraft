package transport

import (
	"bytes"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"net"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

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
// RFC 5280 Section 4.2.2.1 is a conflict too: it can hide such a location. That
// includes a location whose name is malformed (see readGeneralName), whatever
// its method is. crypto/x509 accepts some of those values.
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
			!readGeneralName(&entry) || !entry.Empty() {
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

// readGeneralName reads one GeneralName (RFC 5280 Section 4.2.1.6) and reports
// whether there was one and its contents have the form its tag names.
//
// It accepts an empty string and a directoryName without a relative name. The
// section forbids a CA to put an empty name in a subject alternative name, but
// says that "an empty string is a valid IA5String" and that the behavior of
// clients that encounter such a certificate "is not defined by this profile".
func readGeneralName(in *cryptobyte.String) bool {
	var name cryptobyte.String
	var tag cryptobyte_asn1.Tag
	if !in.ReadAnyASN1(&name, &tag) {
		return false
	}
	switch tag {
	case cryptobyte_asn1.Tag(0).ContextSpecific().Constructed():
		return isOtherName(name)
	case cryptobyte_asn1.Tag(1).ContextSpecific(), // rfc822Name
		cryptobyte_asn1.Tag(2).ContextSpecific(), // dNSName
		cryptobyte_asn1.Tag(6).ContextSpecific(): // uniformResourceIdentifier
		return isIA5String(name)
	case cryptobyte_asn1.Tag(3).ContextSpecific().Constructed():
		return isX400Address(name)
	case cryptobyte_asn1.Tag(4).ContextSpecific().Constructed():
		return isDirectoryName(name)
	case cryptobyte_asn1.Tag(5).ContextSpecific().Constructed():
		return isEDIPartyName(name)
	case cryptobyte_asn1.Tag(7).ContextSpecific(): // iPAddress
		// The longer form with a mask is for name constraints only.
		return len(name) == net.IPv4len || len(name) == net.IPv6len
	case cryptobyte_asn1.Tag(8).ContextSpecific(): // registeredID
		return wellFormedOID(name)
	}
	return false
}

// isIA5String reports whether content is the content of an IA5String. It does
// not check the syntax of the address, DNS name or URI in it.
func isIA5String(content []byte) bool {
	for _, b := range content {
		if b > 0x7f {
			return false
		}
	}
	return true
}

// isOtherName reports whether name is the content of an otherName: an object
// identifier and one value of any type, explicitly tagged [0].
func isOtherName(name cryptobyte.String) bool {
	var value cryptobyte.String
	return readOID(&name) &&
		name.ReadASN1(&value, cryptobyte_asn1.Tag(0).ContextSpecific().Constructed()) && name.Empty() &&
		isOneElement(value)
}

// isX400Address reports whether name is a row of complete DER elements (see
// areElements). Nothing more of an x400Address is checked: not which elements
// there are, and not what the primitive ones hold.
func isX400Address(name cryptobyte.String) bool {
	return areElements(name, maxNameNesting)
}

// isDirectoryName reports whether name is the content of a directoryName: one
// Name, a sequence of sets of attributes. A set has at least one attribute, and
// an attribute is an object identifier and one value of any type. The contents
// of a value that is a string are not checked.
//
// DER puts the members of a set in ascending order of their encodings (X.690
// Section 11.6), and a set in another order is refused. Two equal members are
// accepted: that section orders the members and does not forbid equal ones.
func isDirectoryName(name cryptobyte.String) bool {
	var rdns cryptobyte.String
	if !name.ReadASN1(&rdns, cryptobyte_asn1.SEQUENCE) || !name.Empty() {
		return false
	}
	for !rdns.Empty() {
		var rdn, previous cryptobyte.String
		if !rdns.ReadASN1(&rdn, cryptobyte_asn1.SET) || rdn.Empty() {
			return false
		}
		for !rdn.Empty() {
			var member, attribute cryptobyte.String
			if !rdn.ReadASN1Element(&member, cryptobyte_asn1.SEQUENCE) {
				return false
			}
			// The section pads the shorter encoding with zero octets. That
			// never decides: two encodings of different lengths already
			// differ in their length octets.
			if bytes.Compare(previous, member) > 0 {
				return false
			}
			previous = member
			if !member.ReadASN1(&attribute, cryptobyte_asn1.SEQUENCE) || !readOID(&attribute) || !isOneElement(attribute) {
				return false
			}
		}
	}
	return true
}

// isEDIPartyName reports whether name is the content of an ediPartyName: an
// optional nameAssigner [0] and a partyName [1], each with one DirectoryString.
// Both tags are explicit, because a DirectoryString is a CHOICE.
func isEDIPartyName(name cryptobyte.String) bool {
	var assigner, party cryptobyte.String
	var assigned bool
	return name.ReadOptionalASN1(&assigner, &assigned, cryptobyte_asn1.Tag(0).ContextSpecific().Constructed()) &&
		(!assigned || isDirectoryString(assigner)) &&
		name.ReadASN1(&party, cryptobyte_asn1.Tag(1).ContextSpecific().Constructed()) && name.Empty() &&
		isDirectoryString(party)
}

// isDirectoryString reports whether der is one DirectoryString (RFC 5280
// Section 4.1.2.4). Its type asks for at least one character, and its contents
// must be in the encoding of that type. The contents of a teletexString are not
// checked: issuers use more than one character set in it, Latin-1 among them, so
// no check holds for all of them.
func isDirectoryString(der cryptobyte.String) bool {
	var text cryptobyte.String
	var tag cryptobyte_asn1.Tag
	if !der.ReadAnyASN1(&text, &tag) || !der.Empty() || text.Empty() {
		return false
	}
	switch tag {
	case cryptobyte_asn1.T61String: // teletexString
		return true
	case cryptobyte_asn1.PrintableString:
		return isPrintableString(text)
	case cryptobyte_asn1.Tag(28): // universalString
		return isUniversalString(text)
	case cryptobyte_asn1.UTF8String:
		return utf8.Valid(text)
	case cryptobyte_asn1.Tag(asn1.TagBMPString):
		return isBMPString(text)
	}
	return false
}

// isPrintableString reports whether content has only characters of a
// PrintableString (X.680 Section 41.4). It also accepts '*' and '&', which are
// not in that set: certificates in use have them, and crypto/x509 accepts both.
func isPrintableString(content []byte) bool {
	for _, b := range content {
		letterOrDigit := 'a' <= b && b <= 'z' || 'A' <= b && b <= 'Z' || '0' <= b && b <= '9'
		if !letterOrDigit && strings.IndexByte(" '()+,-./:=?*&", b) < 0 {
			return false
		}
	}
	return true
}

// isUniversalString reports whether content is a row of code points of four
// bytes each, none of them a surrogate.
func isUniversalString(content []byte) bool {
	for ; len(content) >= 4; content = content[4:] {
		if point := binary.BigEndian.Uint32(content); point > utf8.MaxRune || !utf8.ValidRune(rune(point)) {
			return false
		}
	}
	return len(content) == 0
}

// isBMPString reports whether content is a row of code points of two bytes
// each, none of them a surrogate.
func isBMPString(content []byte) bool {
	for ; len(content) >= 2; content = content[2:] {
		if utf16.IsSurrogate(rune(binary.BigEndian.Uint16(content))) {
			return false
		}
	}
	return len(content) == 0
}

// readOID reads one object identifier and reports whether there was one that is
// well formed.
func readOID(in *cryptobyte.String) bool {
	var id cryptobyte.String
	return in.ReadASN1(&id, cryptobyte_asn1.OBJECT_IDENTIFIER) && wellFormedOID(id)
}

// maxNameNesting is how many constructed elements may lie inside one another in
// a value of any type. No value in use is known to come near it.
const maxNameNesting = 16

// isOneElement reports whether der is one complete element of any type, with
// complete elements inside it when it is constructed (see areElements).
func isOneElement(der []byte) bool {
	var element asn1.RawValue
	rest, err := asn1.Unmarshal(der, &element)
	return err == nil && len(rest) == 0 && areElements(der, maxNameNesting)
}

// areElements reports whether der is a row of zero or more complete DER
// elements, and whether the content of each constructed one is such a row too,
// down to nesting constructed elements inside one another. Past that it refuses,
// so it reads a byte at most nesting+1 times. What a primitive element holds is
// not checked.
//
// It reads with encoding/asn1, because cryptobyte refuses a tag number above 30,
// which a value of any type may have. Both refuse an indefinite length.
func areElements(der []byte, nesting int) bool {
	for len(der) > 0 {
		var element asn1.RawValue
		rest, err := asn1.Unmarshal(der, &element)
		if err != nil || element.IsCompound && (nesting == 0 || !areElements(element.Bytes, nesting-1)) {
			return false
		}
		der = rest
	}
	return true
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
