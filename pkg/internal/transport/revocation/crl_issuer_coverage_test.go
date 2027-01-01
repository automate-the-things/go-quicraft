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

package revocation

import (
	"bytes"
	"crypto/fips140"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"golang.org/x/crypto/ocsp"
)

// Serials used by the coverage tests. Each CA issues its own, so the
// per-serial OCSP responder below can pick the signing CA from the request.
const (
	coverageLeafA     = 0x10
	coverageRevokedA  = 0x11
	coverageLeafB     = 0x20
	coverageRevokedB  = 0x21
	coverageLeafOther = 0x30
)

// newSerialOCSPResponder answers "good" for every serial in cas, signing
// with the CA that issued it, and fails the request otherwise.
func newSerialOCSPResponder(t *testing.T, cas map[int64]*testCA) *httptest.Server {
	t.Helper()
	return newSerialOCSPResponderRevoking(t, cas, nil)
}

// newSerialOCSPResponderRevoking is newSerialOCSPResponder, answering
// "revoked" instead for every serial in revoked.
func newSerialOCSPResponderRevoking(t *testing.T, cas map[int64]*testCA, revoked map[int64]bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		req, err := ocsp.ParseRequest(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ca, ok := cas[req.SerialNumber.Int64()]
		if !ok {
			http.Error(w, "unknown serial", http.StatusNotFound)
			return
		}
		tmpl := ocsp.Response{
			Status:       ocsp.Good,
			SerialNumber: req.SerialNumber,
			ThisUpdate:   time.Now().Add(-time.Minute),
			NextUpdate:   time.Now().Add(time.Hour),
		}
		if revoked[req.SerialNumber.Int64()] {
			tmpl.Status = ocsp.Revoked
			tmpl.RevokedAt = time.Now().Add(-time.Minute)
			tmpl.RevocationReason = ocsp.KeyCompromise
		}
		resp, err := ocsp.CreateResponse(ca.cert, ca.cert, tmpl, ca.key)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/ocsp-response")
		_, _ = w.Write(resp)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// crossSigned returns a CA certificate with subject's name and key, issued
// by signer.
func crossSigned(t *testing.T, subject, signer *testCA) *x509.Certificate {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		RawSubject:            subject.cert.RawSubject,
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signer.cert, &subject.key.PublicKey, signer.key)
	if err != nil {
		t.Fatalf("cross-sign CA: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cross-signed CA: %v", err)
	}
	return cert
}

// coverageCase is one revocation mode under test.
type coverageCase struct {
	name      string
	mode      Mode
	responder bool
}

var coverageCases = []coverageCase{
	{name: "crl", mode: ModeCRL},
	{name: "both", mode: ModeBoth, responder: true},
	{name: "any_with_responder", mode: ModeAny, responder: true},
	{name: "any_without_responder", mode: ModeAny},
}

// skipOCSPUnderFIPS skips a subcase that queries a responder: an OCSP
// request's CertID is SHA-1 (RFC 6960 section 4.1.1), which
// GODEBUG=fips140=only refuses at use. See the FIPS 140-3 exemption record
// in docs/quic-transport/architecture.md. Every other run executes it.
func skipOCSPUnderFIPS(t *testing.T, responder bool) {
	t.Helper()
	if responder && fips140.Enforced() {
		t.Skip("OCSP builds a SHA-1 CertID, which fips140=only refuses (FIPS 140-3 exemption record)")
	}
}

// requireVerdict checks IsRevoked(leaf) against the wanted answer.
func requireVerdict(t *testing.T, c *Checker, leaf *x509.Certificate, wantRevoked bool, wantErr error) {
	t.Helper()
	revoked, err := c.IsRevoked(leaf)
	if revoked != wantRevoked {
		t.Fatalf("serial %x: revoked = %v, want %v (err %v)", leaf.SerialNumber, revoked, wantRevoked, err)
	}
	switch {
	case wantErr == nil && err != nil:
		t.Fatalf("serial %x: unexpected error %v", leaf.SerialNumber, err)
	case wantErr != nil && !errors.Is(err, wantErr):
		t.Fatalf("serial %x: error = %v, want %v", leaf.SerialNumber, err, wantErr)
	}
}

// TestCRLIssuerCoverage_Modes pins that, under enforcement, every
// CRL-consulting mode refuses a leaf whose issuer signed none of the loaded
// CRLs with ErrNoCRLForIssuer. That includes ModeAny with a responder, where a
// good OCSP answer does not admit the leaf over a CRL error. Loading the
// issuer's own CRL admits it again, and AllowSoftFail admits it throughout.
func TestCRLIssuerCoverage_Modes(t *testing.T) {
	for _, tc := range coverageCases {
		for _, softFail := range []bool{false, true} {
			name := tc.name + "/enforcing"
			if softFail {
				name = tc.name + "/soft_fail"
			}
			t.Run(name, func(t *testing.T) {
				skipOCSPUnderFIPS(t, tc.responder)
				caA, caB := newTestCA(t), newTestCA(t)
				leafA := caA.issueLeaf(t, coverageLeafA)
				revokedA := caA.issueLeaf(t, coverageRevokedA)
				leafB := caB.issueLeaf(t, coverageLeafB)
				revokedB := caB.issueLeaf(t, coverageRevokedB)

				dir := t.TempDir()
				aPath := writeCRLFile(t, dir, "a.crl", caA.createCRL(t, coverageRevokedA))
				// The second file starts as another CRL signed by A, so only
				// A has a loaded CRL.
				bPath := writeCRLFile(t, dir, "b.crl", caA.createCRL(t, coverageRevokedA))

				cfg := Config{Mode: tc.mode, CRLPaths: []string{aPath, bPath}, AllowSoftFail: softFail}
				if tc.responder {
					cfg.OCSPResponderURL = newSerialOCSPResponder(t, map[int64]*testCA{
						coverageLeafA: caA, coverageRevokedA: caA,
						coverageLeafB: caB, coverageRevokedB: caB,
					}).URL
				}
				c := NewChecker(cfg, caA.cert, caB.cert)
				if err := c.ReloadCRLs(); err != nil {
					t.Fatalf("ReloadCRLs: %v", err)
				}

				if softFail {
					requireVerdict(t, c, leafB, false, nil)
				} else {
					requireVerdict(t, c, leafB, false, ErrNoCRLForIssuer)
				}
				requireVerdict(t, c, leafA, false, nil)
				requireVerdict(t, c, revokedA, true, nil)

				// B's own CRL replaces the second file.
				writeCRLFile(t, dir, "b.crl", caB.createCRL(t, coverageRevokedB))
				if err := c.ReloadCRLs(); err != nil {
					t.Fatalf("ReloadCRLs with B's CRL: %v", err)
				}
				requireVerdict(t, c, leafB, false, nil)
				requireVerdict(t, c, revokedB, true, nil)
				requireVerdict(t, c, leafA, false, nil)
				requireVerdict(t, c, revokedA, true, nil)
			})
		}
	}
}

// TestCRLIssuerCoverage_OCSPModeUnaffected pins that ModeOCSP does not derive
// its verdict from CRL files, so a missing CRL for the issuer changes nothing.
func TestCRLIssuerCoverage_OCSPModeUnaffected(t *testing.T) {
	skipOCSPUnderFIPS(t, true)
	caA, caB := newTestCA(t), newTestCA(t)
	leafB := caB.issueLeaf(t, coverageLeafB)
	dir := t.TempDir()
	aPath := writeCRLFile(t, dir, "a.crl", caA.createCRL(t))
	url := newSerialOCSPResponder(t, map[int64]*testCA{coverageLeafB: caB}).URL
	c := NewChecker(Config{Mode: ModeOCSP, CRLPaths: []string{aPath}, OCSPResponderURL: url}, caA.cert, caB.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	requireVerdict(t, c, leafB, false, nil)
}

// TestCRLIssuerCoverage_AnyResponderFailing pins that ModeAny reports
// ErrNoCRLForIssuer for a verified issuer without a loaded CRL even when the
// responder fails too (#1495): the missing CRL takes precedence over the OCSP
// error, so diagnostics name it. A revoked verdict still wins over both.
func TestCRLIssuerCoverage_AnyResponderFailing(t *testing.T) {
	skipOCSPUnderFIPS(t, true)
	caA, caB := newTestCA(t), newTestCA(t)
	leafB := caB.issueLeaf(t, coverageLeafB)
	revokedB := caB.issueLeaf(t, coverageRevokedB)
	dir := t.TempDir()
	aPath := writeCRLFile(t, dir, "a.crl", caA.createCRL(t))
	// The responder knows no serial, so every request fails.
	url := newSerialOCSPResponder(t, map[int64]*testCA{}).URL
	c := NewChecker(Config{Mode: ModeAny, CRLPaths: []string{aPath}, OCSPResponderURL: url}, caA.cert, caB.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	requireVerdict(t, c, leafB, false, ErrNoCRLForIssuer)
	if _, err := c.IsRevoked(leafB); errors.Is(err, ErrOCSPUnavailable) {
		t.Fatalf("err = %v, want ErrNoCRLForIssuer alone", err)
	}
	c.AddRevokedSerial(revokedB.SerialNumber.Text(16))
	requireVerdict(t, c, revokedB, true, nil)
}

// TestCRLIssuerCoverage_OCSPRevokedUncoveredIssuer pins that ModeBoth and
// ModeAny still consult OCSP for a leaf whose issuer has no loaded CRL: a
// revoked answer from the responder refuses the leaf with (true, nil) under
// enforcement and under soft-fail alike, so a missing CRL never admits an
// OCSP-revoked peer.
func TestCRLIssuerCoverage_OCSPRevokedUncoveredIssuer(t *testing.T) {
	for _, mode := range []Mode{ModeBoth, ModeAny} {
		for _, softFail := range []bool{false, true} {
			name := string(mode) + "/enforcing"
			if softFail {
				name = string(mode) + "/soft_fail"
			}
			t.Run(name, func(t *testing.T) {
				skipOCSPUnderFIPS(t, true)
				caA, caB := newTestCA(t), newTestCA(t)
				leafB := caB.issueLeaf(t, coverageLeafB)
				revokedB := caB.issueLeaf(t, coverageRevokedB)
				aPath := writeCRLFile(t, t.TempDir(), "a.crl", caA.createCRL(t))
				url := newSerialOCSPResponderRevoking(t,
					map[int64]*testCA{coverageLeafB: caB, coverageRevokedB: caB},
					map[int64]bool{coverageRevokedB: true}).URL
				c := NewChecker(Config{Mode: mode, CRLPaths: []string{aPath}, OCSPResponderURL: url, AllowSoftFail: softFail}, caA.cert, caB.cert)
				if err := c.ReloadCRLs(); err != nil {
					t.Fatalf("ReloadCRLs: %v", err)
				}
				requireVerdict(t, c, revokedB, true, nil)
				if softFail {
					requireVerdict(t, c, leafB, false, nil)
				} else {
					requireVerdict(t, c, leafB, false, ErrNoCRLForIssuer)
				}
			})
		}
	}
}

// TestCRLIssuerCoverage_UnresolvedIssuer pins that a leaf whose issuer is not
// in the bundle keeps reporting ErrNoIssuerCertificate.
func TestCRLIssuerCoverage_UnresolvedIssuer(t *testing.T) {
	caA, other := newTestCA(t), newTestCA(t)
	leaf := other.issueLeaf(t, coverageLeafOther)
	dir := t.TempDir()
	aPath := writeCRLFile(t, dir, "a.crl", caA.createCRL(t))
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{aPath}}, caA.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	revoked, err := c.IsRevoked(leaf)
	if revoked || !errors.Is(err, ErrNoIssuerCertificate) {
		t.Fatalf("IsRevoked = (%v, %v), want ErrNoIssuerCertificate", revoked, err)
	}
	if errors.Is(err, ErrNoCRLForIssuer) {
		t.Fatalf("an unresolved issuer reported %v", err)
	}
}

// TestCRLIssuerCoverage_CrossSignedIssuer pins that issuers are matched by
// subject and key: a bundle holding B cross-signed by A accepts the CRL B's
// key signed as coverage for B's leaves.
func TestCRLIssuerCoverage_CrossSignedIssuer(t *testing.T) {
	caA, caB := newTestCA(t), newTestCA(t)
	crossB := crossSigned(t, caB, caA)
	leafB := caB.issueLeaf(t, coverageLeafB)
	revokedB := caB.issueLeaf(t, coverageRevokedB)
	dir := t.TempDir()
	aPath := writeCRLFile(t, dir, "a.crl", caA.createCRL(t))
	bPath := writeCRLFile(t, dir, "b.crl", caB.createCRL(t, coverageRevokedB))
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{aPath, bPath}}, caA.cert, crossB)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	requireVerdict(t, c, leafB, false, nil)
	requireVerdict(t, c, revokedB, true, nil)

	// The handshake lookup gets its own parse of the same certificates, so
	// the verdict cannot rest on the checker's copy being the one passed in.
	bundle := []*x509.Certificate{reparsed(t, caA.cert), reparsed(t, crossB)}
	if bundle[1] == crossB {
		t.Fatal("setup: the lookup must use a distinct certificate value")
	}
	if revoked, err := c.IsRevokedUnder(leafB, bundle); revoked || err != nil {
		t.Fatalf("IsRevokedUnder(clean B leaf) = (%v, %v), want (false, nil)", revoked, err)
	}
	if revoked, err := c.IsRevokedUnder(revokedB, bundle); !revoked || err != nil {
		t.Fatalf("IsRevokedUnder(revoked B leaf) = (%v, %v), want (true, nil)", revoked, err)
	}
}

// reparsed returns a separately parsed copy of cert: equal in value, distinct
// in identity.
func reparsed(t *testing.T, cert *x509.Certificate) *x509.Certificate {
	t.Helper()
	cp, err := x509.ParseCertificate(cert.Raw)
	if err != nil {
		t.Fatalf("reparse certificate: %v", err)
	}
	return cp
}

// sameKeyCA returns a self-signed CA under a subject name distinct from
// base's but holding base's key, so a signature check alone cannot tell
// which of the two issued a certificate or a CRL.
func sameKeyCA(t *testing.T, base *testCA, org string) *testCA {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{Organization: []string{org}},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &base.key.PublicKey, base.key)
	if err != nil {
		t.Fatalf("create same-key CA: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse same-key CA: %v", err)
	}
	return &testCA{key: base.key, cert: cert}
}

// requireHandshakeAndEstablished asserts the same verdict from both the
// handshake lookup under the checker's trusted set and the established-session
// lookup the sweep runs.
func requireHandshakeAndEstablished(t *testing.T, c *Checker, leaf *x509.Certificate, wantErr error) {
	t.Helper()
	for name, check := range map[string]func(*x509.Certificate) (bool, error){
		"IsRevokedUnder":       func(l *x509.Certificate) (bool, error) { return c.IsRevokedUnder(l, c.issuerSet()) },
		"IsRevokedEstablished": c.IsRevokedEstablished,
	} {
		revoked, err := check(leaf)
		if revoked {
			t.Fatalf("%s(serial %x): revoked = true, want false (err %v)", name, leaf.SerialNumber, err)
		}
		switch {
		case wantErr == nil && err != nil:
			t.Fatalf("%s(serial %x): unexpected error %v", name, leaf.SerialNumber, err)
		case wantErr != nil && !errors.Is(err, wantErr):
			t.Fatalf("%s(serial %x): error = %v, want %v", name, leaf.SerialNumber, err, wantErr)
		}
	}
}

// TestCRLIssuerCoverage_SharedKeyIssuerChosenByName pins that the issuer of a
// leaf and the signer of a CRL are chosen by subject name and key together.
// Two CAs that share a key but not a name must not stand in for each other:
// reordering the bundle so the other CA comes first neither strips a healthy
// leaf of its issuer's CRL coverage nor lends that CRL to the other CA.
func TestCRLIssuerCoverage_SharedKeyIssuerChosenByName(t *testing.T) {
	caA := newTestCA(t)
	caB := sameKeyCA(t, caA, "Shared Key CA")
	leafA := caA.issueLeaf(t, coverageLeafA)
	leafB := caB.issueLeaf(t, coverageLeafB)
	if leafA.CheckSignatureFrom(caB.cert) != nil {
		t.Fatal("setup: B's key must verify A's leaf")
	}
	aPath := writeCRLFile(t, t.TempDir(), "a.crl", caA.createCRL(t))
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{aPath}}, caA.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	requireHandshakeAndEstablished(t, c, leafA, nil)

	c.SetIssuers(caB.cert, caA.cert)
	requireHandshakeAndEstablished(t, c, leafA, nil)
	requireHandshakeAndEstablished(t, c, leafB, ErrNoCRLForIssuer)

	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs after the bundle reorder: %v", err)
	}
	requireHandshakeAndEstablished(t, c, leafA, nil)
	requireHandshakeAndEstablished(t, c, leafB, ErrNoCRLForIssuer)
}

// utf8Name returns the DER distinguished name with one RDN per attr, each
// value encoded as a UTF8String, which Go's pkix.Name encoder never picks for
// a printable value.
func utf8Name(t *testing.T, attrs ...pkix.AttributeTypeAndValue) []byte {
	t.Helper()
	type rawATV struct {
		Type  asn1.ObjectIdentifier
		Value asn1.RawValue
	}
	type rawSET []rawATV
	var seq []rawSET
	for _, a := range attrs {
		v := a.Value.(string)
		seq = append(seq, rawSET{{Type: a.Type, Value: asn1.RawValue{Tag: asn1.TagUTF8String, Bytes: []byte(v)}}})
	}
	der, err := asn1.Marshal(seq)
	if err != nil {
		t.Fatalf("marshal name: %v", err)
	}
	return der
}

// crlUnderName returns a PEM CRL signed by ca's key whose issuer name is the
// DER name rawIssuer rather than ca's own subject encoding.
func crlUnderName(t *testing.T, ca *testCA, rawIssuer []byte, serials ...int64) []byte {
	t.Helper()
	issuer := *ca.cert
	issuer.RawSubject = rawIssuer
	var entries []x509.RevocationListEntry
	for _, s := range serials {
		entries = append(entries, x509.RevocationListEntry{SerialNumber: big.NewInt(s), RevocationTime: time.Now().Add(-time.Minute)})
	}
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		RevokedCertificateEntries: entries,
		Number:                    big.NewInt(1),
		ThisUpdate:                time.Now().Add(-time.Minute),
		NextUpdate:                time.Now().Add(time.Hour),
	}, &issuer, ca.key)
	if err != nil {
		t.Fatalf("create CRL: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der})
}

// TestCRLIssuerCoverage_ExactIssuerBytes pins that the CRL loader matches
// the CRL issuer to the CA by the exact DER bytes of the name, as Go's chain
// building does: a CRL signed by the CA's key whose issuer name encodes the
// CA's PrintableString subject any other way (a UTF8String, another letter
// case or other white space) is refused and covers nothing, while the CRL
// under the CA's own subject bytes loads.
func TestCRLIssuerCoverage_ExactIssuerBytes(t *testing.T) {
	orgOID := asn1.ObjectIdentifier{2, 5, 4, 10}
	for _, tc := range []struct {
		name string
		org  string
	}{
		{name: "utf8_same_value", org: "Test CA"},
		{name: "utf8_case_and_space", org: "  test   ca "},
		{name: "utf8_distinct_name", org: "Other CA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca := newTestCA(t)
			leaf := ca.issueLeaf(t, coverageLeafA)
			raw := utf8Name(t, pkix.AttributeTypeAndValue{Type: orgOID, Value: tc.org})
			if bytes.Equal(raw, ca.cert.RawSubject) {
				t.Fatal("setup: the CRL issuer name must differ from the CA subject byte for byte")
			}
			path := writeCRLFile(t, t.TempDir(), "ca.crl", crlUnderName(t, ca, raw, coverageRevokedA))
			c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, ca.cert)
			if err := c.ReloadCRLs(); !errors.Is(err, ErrCRLSignature) {
				t.Fatalf("ReloadCRLs = %v, want ErrCRLSignature", err)
			}
			if revoked, err := c.IsRevoked(leaf); revoked || err == nil {
				t.Fatalf("IsRevoked after a refused CRL = (%v, %v), want a fail-closed error", revoked, err)
			}
		})
	}
	t.Run("ca_subject_bytes", func(t *testing.T) {
		ca := newTestCA(t)
		leaf := ca.issueLeaf(t, coverageLeafA)
		revoked := ca.issueLeaf(t, coverageRevokedA)
		path := writeCRLFile(t, t.TempDir(), "ca.crl", crlUnderName(t, ca, ca.cert.RawSubject, coverageRevokedA))
		c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, ca.cert)
		if err := c.ReloadCRLs(); err != nil {
			t.Fatalf("ReloadCRLs: %v", err)
		}
		requireVerdict(t, c, leaf, false, nil)
		requireVerdict(t, c, revoked, true, nil)
	})
}

// TestCRLIssuerCoverage_CrossSignedCopyAfterReload pins that coverage compares
// issuers by subject and key, not by identity: the CRL signer is recorded as
// B's self-signed certificate, and a later bundle that holds only a
// cross-signed copy of B still covers B's leaves.
func TestCRLIssuerCoverage_CrossSignedCopyAfterReload(t *testing.T) {
	caA, caB := newTestCA(t), newTestCA(t)
	crossB := crossSigned(t, caB, caA)
	leafB := caB.issueLeaf(t, coverageLeafB)
	revokedB := caB.issueLeaf(t, coverageRevokedB)
	dir := t.TempDir()
	aPath := writeCRLFile(t, dir, "a.crl", caA.createCRL(t))
	bPath := writeCRLFile(t, dir, "b.crl", caB.createCRL(t, coverageRevokedB))
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{aPath, bPath}}, caA.cert, caB.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	c.SetIssuers(caA.cert, crossB)
	requireHandshakeAndEstablished(t, c, leafB, nil)
	requireVerdict(t, c, revokedB, true, nil)
}

// TestCRLIssuerCoverage_NewCRLPathNotReadUntilRestart pins the behaviour the
// CA rollover runbook relies on: a running checker reads only the CRL paths
// it started with. Trusting a new CA (what ReloadMTLS does) and writing its
// CRL to a second path leaves the new CA uncovered after a CRL poll; adding
// the new CA's CRL as a second PEM block in the configured file covers it.
func TestCRLIssuerCoverage_NewCRLPathNotReadUntilRestart(t *testing.T) {
	oldCA, newCA := newTestCA(t), newTestCA(t)
	leafNew := newCA.issueLeaf(t, coverageLeafB)
	dir := t.TempDir()
	configured := writeCRLFile(t, dir, "ca.crl", oldCA.createCRL(t))
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{configured}}, oldCA.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}

	writeCRLFile(t, dir, "new.crl", newCA.createCRL(t))
	c.SetIssuers(oldCA.cert, newCA.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs with the new CRL at a second path: %v", err)
	}
	requireVerdict(t, c, leafNew, false, ErrNoCRLForIssuer)

	both := append(oldCA.createCRL(t), newCA.createCRL(t)...)
	writeCRLFile(t, dir, "ca.crl", both)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs with both CRLs in the configured file: %v", err)
	}
	requireVerdict(t, c, leafNew, false, nil)
}

// TestCRLIssuerCoverage_RestartAfterDropNeedsOldCRLRemoved pins the CA
// rollover runbook's steps 3 and 4 (#1495): a checker restarted with the
// NEW-only bundle while the CRL file still holds OLD's block cannot verify
// OLD's CRL, so the whole set is stale and a healthy NEW leaf is refused.
// Replacing the file with NEW's block alone reloads and admits the leaf.
func TestCRLIssuerCoverage_RestartAfterDropNeedsOldCRLRemoved(t *testing.T) {
	oldCA, newCA := newTestCA(t), newTestCA(t)
	leafNew := newCA.issueLeaf(t, coverageLeafB)
	dir := t.TempDir()
	both := append(oldCA.createCRL(t), newCA.createCRL(t)...)
	configured := writeCRLFile(t, dir, "ca.crl", both)

	// A restart: a fresh checker with the NEW-only bundle, nothing retained.
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{configured}}, newCA.cert)
	if err := c.ReloadCRLs(); err == nil {
		t.Fatal("ReloadCRLs with OLD's CRL and no OLD issuer = nil, want an error")
	}
	requireVerdict(t, c, leafNew, false, ErrCRLStale)

	// Step 4: the file holds NEW's block alone.
	writeCRLFile(t, dir, "ca.crl", newCA.createCRL(t))
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs with NEW's CRL alone: %v", err)
	}
	requireVerdict(t, c, leafNew, false, nil)
}

// certSignOnly returns a self-signed CA with ca's name and key whose keyUsage
// asserts keyCertSign but not cRLSign.
func certSignOnly(t *testing.T, ca *testCA) *x509.Certificate {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(4),
		RawSubject:            ca.cert.RawSubject,
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &ca.key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create certSign-only CA: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certSign-only CA: %v", err)
	}
	return cert
}

// TestCRLIssuerCoverage_SignerWithoutCRLSignRefused pins RFC 5280 section
// 6.3.3 (f): a CRL is refused when the keyUsage of the CA that signed it lacks
// cRLSign. The same file loads under a certificate that differs only in
// asserting the bit, so neither the name nor the signature is the cause.
func TestCRLIssuerCoverage_SignerWithoutCRLSignRefused(t *testing.T) {
	ca := newTestCA(t)
	noCRLSign := certSignOnly(t, ca)
	leaf := ca.issueLeaf(t, coverageLeafA)
	path := writeCRLFile(t, t.TempDir(), "ca.crl", ca.createCRL(t, coverageRevokedA))
	if err := leaf.CheckSignatureFrom(noCRLSign); err != nil {
		t.Fatalf("setup: the certSign-only CA must verify the leaf: %v", err)
	}

	refusing := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, noCRLSign)
	err := refusing.ReloadCRLs()
	var sigErr *CRLSignatureError
	if !errors.As(err, &sigErr) {
		t.Fatalf("ReloadCRLs = %v (%T), want *CRLSignatureError", err, err)
	}
	if sigErr.Path != path || !errors.Is(sigErr.Err, ErrCRLSignature) {
		t.Fatalf("CRLSignatureError = {%q, %v}, want {%q, ErrCRLSignature}", sigErr.Path, sigErr.Err, path)
	}
	requireVerdict(t, refusing, leaf, false, ErrCRLStale)

	accepting := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, ca.cert)
	if err := accepting.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs under the cRLSign certificate: %v", err)
	}
	requireVerdict(t, accepting, leaf, false, nil)
}

// noRevAvailLeaf issues a leaf carrying the noRevAvail extension (RFC 9608):
// OID 2.5.29.56, non-critical, with a NULL value.
func noRevAvailLeaf(t *testing.T, ca *testCA, serial int64) *x509.Certificate {
	t.Helper()
	tmpl := *ca.issueLeaf(t, serial)
	tmpl.ExtraExtensions = []pkix.Extension{{Id: asn1.ObjectIdentifier{2, 5, 29, 56}, Value: asn1.NullBytes}}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, ca.cert, tmpl.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create noRevAvail leaf: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse noRevAvail leaf: %v", err)
	}
	return leaf
}

// TestCRLIssuerCoverage_NoRevAvailLeafCheckedAsAnyOther records that the
// checker gives the noRevAvail extension of RFC 9608 no meaning: such a leaf
// is looked up like any other, so it is refused when revoked and when no
// revocation source covers its issuer.
func TestCRLIssuerCoverage_NoRevAvailLeafCheckedAsAnyOther(t *testing.T) {
	ca, other := newTestCA(t), newTestCA(t)
	leaf := noRevAvailLeaf(t, ca, coverageLeafA)
	revoked := noRevAvailLeaf(t, ca, coverageRevokedA)
	uncovered := noRevAvailLeaf(t, other, coverageLeafB)

	t.Run("crl", func(t *testing.T) {
		path := writeCRLFile(t, t.TempDir(), "ca.crl", ca.createCRL(t, coverageRevokedA))
		c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, ca.cert, other.cert)
		if err := c.ReloadCRLs(); err != nil {
			t.Fatalf("ReloadCRLs: %v", err)
		}
		requireVerdict(t, c, leaf, false, nil)
		requireVerdict(t, c, revoked, true, nil)
		requireVerdict(t, c, uncovered, false, ErrNoCRLForIssuer)
	})
	t.Run("ocsp", func(t *testing.T) {
		skipOCSPUnderFIPS(t, true)
		srv := newSerialOCSPResponderRevoking(t,
			map[int64]*testCA{coverageLeafA: ca, coverageRevokedA: ca},
			map[int64]bool{coverageRevokedA: true})
		c := NewChecker(Config{Mode: ModeOCSP, OCSPResponderURL: srv.URL, OCSPTimeoutSeconds: 30}, ca.cert, other.cert)
		defer c.Stop()
		requireVerdict(t, c, leaf, false, nil)
		requireVerdict(t, c, revoked, true, nil)
		requireVerdict(t, c, uncovered, false, ErrOCSPUnavailable)
	})
}
