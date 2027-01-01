package transport

import (
	"bytes"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
)

// The extensions RFC 9608 Section 3 names, by object identifier.
var (
	oidNoRevAvail            = asn1.ObjectIdentifier{2, 5, 29, 56}
	oidCRLDistributionPoints = asn1.ObjectIdentifier{2, 5, 29, 31}
	oidFreshestCRL           = asn1.ObjectIdentifier{2, 5, 29, 46}
	oidAuthorityInfoAccess   = asn1.ObjectIdentifier{1, 3, 6, 1, 5, 5, 7, 1, 1}
)

// ocspMethodDER is the encoding of id-ad-ocsp, 1.3.6.1.5.5.7.48.1.
var ocspMethodDER = []byte{0x06, 0x08, 0x2b, 0x06, 0x01, 0x05, 0x05, 0x07, 0x30, 0x01}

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
// authority information access extension. A value that cannot be read is a
// conflict too: it can hide such a location.
func ocspConflict(value []byte) string {
	// The method stays encoded: encoding/asn1 refuses an identifier with a
	// large component, which another method may have.
	var descriptions []struct {
		Method   asn1.RawValue
		Location asn1.RawValue
	}
	if rest, err := asn1.Unmarshal(value, &descriptions); err != nil || len(rest) != 0 {
		return "unreadable authority information access"
	}
	for _, d := range descriptions {
		if bytes.Equal(d.Method.FullBytes, ocspMethodDER) {
			return "OCSP location"
		}
	}
	return ""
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
