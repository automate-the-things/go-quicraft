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
	"crypto/fips140"
	"crypto/rand"
	"crypto/x509"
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
		resp, err := ocsp.CreateResponse(ca.cert, ca.cert, ocsp.Response{
			Status:       ocsp.Good,
			SerialNumber: req.SerialNumber,
			ThisUpdate:   time.Now().Add(-time.Minute),
			NextUpdate:   time.Now().Add(time.Hour),
		}, ca.key)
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
}
