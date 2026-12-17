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
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"testing"
	"time"

	"golang.org/x/crypto/ocsp"
)

// Extension OIDs and values used to build CRLs the checker must refuse.
var (
	oidIssuingDistributionPoint = asn1.ObjectIdentifier{2, 5, 29, 28}
	oidCertificateIssuer        = asn1.ObjectIdentifier{2, 5, 29, 29}
	oidPrivateCRLExtension      = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 99999, 1}
	oidDeltaCRLIndicator        = asn1.ObjectIdentifier{2, 5, 29, 27}
	// deltaBaseNumber is a Delta CRL Indicator value: INTEGER 1.
	deltaBaseNumber = []byte{0x02, 0x01, 0x01}
	// idpOnlyUserCerts is an IssuingDistributionPoint with
	// onlyContainsUserCerts TRUE: SEQUENCE { [1] TRUE }.
	idpOnlyUserCerts = []byte{0x30, 0x03, 0x81, 0x01, 0xff}
)

// crlWithExtensions returns a PEM CRL signed by ca that revokes serials and
// carries crlExts on the CRL and entryExts on every entry.
func crlWithExtensions(t *testing.T, ca *testCA, crlExts, entryExts []pkix.Extension, serials ...int64) []byte {
	t.Helper()
	var entries []x509.RevocationListEntry
	for _, s := range serials {
		entries = append(entries, x509.RevocationListEntry{
			SerialNumber:    big.NewInt(s),
			RevocationTime:  time.Now().Add(-time.Minute),
			ExtraExtensions: entryExts,
		})
	}
	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		RevokedCertificateEntries: entries,
		Number:                    big.NewInt(1),
		ThisUpdate:                time.Now().Add(-time.Minute),
		NextUpdate:                time.Now().Add(time.Hour),
		ExtraExtensions:           crlExts,
	}, ca.cert, ca.key)
	if err != nil {
		t.Fatalf("create CRL: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der})
}

// TestCRLCriticalExtension_Refused pins that a CRL carrying a critical
// extension the checker does not handle (an Issuing Distribution Point, a
// critical entry extension, a private extension) is refused at load with
// ErrCRLUnhandledCriticalExtension and never counts as coverage for its
// signer: the reload keeps the previous set and marks it stale.
func TestCRLCriticalExtension_Refused(t *testing.T) {
	for _, tc := range []struct {
		name      string
		crlExts   []pkix.Extension
		entryExts []pkix.Extension
		oid       string
	}{
		{
			name:    "issuing_distribution_point",
			crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpOnlyUserCerts}},
			oid:     oidIssuingDistributionPoint.String(),
		},
		{
			name:    "private_crl_extension",
			crlExts: []pkix.Extension{{Id: oidPrivateCRLExtension, Critical: true, Value: []byte{0x05, 0x00}}},
			oid:     oidPrivateCRLExtension.String(),
		},
		{
			name:      "certificate_issuer_entry_extension",
			entryExts: []pkix.Extension{{Id: oidCertificateIssuer, Critical: true, Value: []byte{0x30, 0x00}}},
			oid:       oidCertificateIssuer.String(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caA := newTestCA(t)
			caB := newTestCA(t)
			leafA := caA.issueLeaf(t, coverageLeafA)
			revokedA := caA.issueLeaf(t, coverageRevokedA)
			leafB := caB.issueLeaf(t, coverageLeafB)
			dir := t.TempDir()
			path := writeCRLFile(t, dir, "ca.crl", caA.createCRL(t, coverageRevokedA))
			c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, caA.cert, caB.cert)
			if err := c.ReloadCRLs(); err != nil {
				t.Fatalf("initial ReloadCRLs: %v", err)
			}

			bundle := append(caA.createCRL(t, coverageRevokedA),
				crlWithExtensions(t, caB, tc.crlExts, tc.entryExts, coverageRevokedB)...)
			if err := os.WriteFile(path, bundle, 0o600); err != nil {
				t.Fatalf("rewrite CRL file: %v", err)
			}
			err := c.ReloadCRLs()
			if !errors.Is(err, ErrCRLUnhandledCriticalExtension) {
				t.Fatalf("ReloadCRLs = %v, want ErrCRLUnhandledCriticalExtension", err)
			}
			var extErr *CRLCriticalExtensionError
			if !errors.As(err, &extErr) || extErr.Path != path || extErr.Extension != tc.oid {
				t.Fatalf("ReloadCRLs = %#v, want CRLCriticalExtensionError{Path: %q, Extension: %q}", err, path, tc.oid)
			}

			c.mu.RLock()
			covered := c.crlSignedByLocked(issuerScope(caB.cert))
			c.mu.RUnlock()
			if covered {
				t.Fatal("a refused CRL counts as coverage for its signer")
			}
			if revoked, err := c.IsRevoked(leafB); revoked || err == nil {
				t.Fatalf("IsRevoked after a refused CRL = (%v, %v), want a fail-closed error", revoked, err)
			}
			// #1533 finding 3: the refusal marks the previous set stale, so a
			// clean leaf of A, whose CRL was loaded before, fails closed, and
			// A's previously loaded revocation still holds.
			requireVerdict(t, c, leafA, false, ErrCRLStale)
			requireVerdict(t, c, revokedA, true, nil)
		})
	}
}

// TestCRLCriticalExtension_NonCriticalLoads pins that the refusal is keyed
// on criticality: the same unhandled extensions marked non-critical load.
func TestCRLCriticalExtension_NonCriticalLoads(t *testing.T) {
	ca := newTestCA(t)
	leaf := ca.issueLeaf(t, coverageLeafA)
	revoked := ca.issueLeaf(t, coverageRevokedA)
	data := crlWithExtensions(t, ca,
		[]pkix.Extension{{Id: oidPrivateCRLExtension, Value: []byte{0x05, 0x00}}},
		[]pkix.Extension{{Id: oidPrivateCRLExtension, Value: []byte{0x05, 0x00}}},
		coverageRevokedA)
	path := writeCRLFile(t, t.TempDir(), "ca.crl", data)
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, ca.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	requireVerdict(t, c, leaf, false, nil)
	requireVerdict(t, c, revoked, true, nil)
}

// TestCRLScopeExtension_RefusedWhenNonCritical pins #1533 finding 1: a
// scope-changing extension (Delta CRL Indicator, Issuing Distribution Point,
// Certificate Issuer entry extension) refuses the CRL even when its critical
// bit is unset, so a delta or partitioned CRL never counts as complete
// coverage for its issuer; a clean leaf of that issuer fails closed.
func TestCRLScopeExtension_RefusedWhenNonCritical(t *testing.T) {
	for _, tc := range []struct {
		name      string
		crlExts   []pkix.Extension
		entryExts []pkix.Extension
		oid       string
	}{
		{
			name:    "delta_crl_indicator",
			crlExts: []pkix.Extension{{Id: oidDeltaCRLIndicator, Value: deltaBaseNumber}},
			oid:     oidDeltaCRLIndicator.String(),
		},
		{
			name:    "issuing_distribution_point",
			crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Value: idpOnlyUserCerts}},
			oid:     oidIssuingDistributionPoint.String(),
		},
		{
			name:      "certificate_issuer_entry_extension",
			entryExts: []pkix.Extension{{Id: oidCertificateIssuer, Value: []byte{0x30, 0x00}}},
			oid:       oidCertificateIssuer.String(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca := newTestCA(t)
			leaf := ca.issueLeaf(t, coverageLeafA)
			path := writeCRLFile(t, t.TempDir(), "ca.crl",
				crlWithExtensions(t, ca, tc.crlExts, tc.entryExts, coverageRevokedA))
			c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, ca.cert)
			err := c.ReloadCRLs()
			var extErr *CRLCriticalExtensionError
			if !errors.As(err, &extErr) || extErr.Extension != tc.oid {
				t.Fatalf("ReloadCRLs = %v, want CRLCriticalExtensionError for %s", err, tc.oid)
			}
			c.mu.RLock()
			covered := c.crlSignedByLocked(issuerScope(ca.cert))
			c.mu.RUnlock()
			if covered {
				t.Fatal("a scope-limited CRL counts as complete coverage for its signer")
			}
			requireVerdict(t, c, leaf, false, ErrCRLStale)
		})
	}
}

// TestCRLScopeExtensionRefusal_OCSPModeKeepsRefusals pins #1533 finding 2:
// in OCSP mode with CRL paths configured, a startup load that refuses one
// CRL for a scope extension keeps the signed refusals of that CRL and of the
// other files, so a responder's "good" never admits a leaf a loaded CRL
// lists as revoked.
func TestCRLScopeExtensionRefusal_OCSPModeKeepsRefusals(t *testing.T) {
	caA := newTestCA(t)
	caB := newTestCA(t)
	leafA := caA.issueLeaf(t, coverageLeafA)
	revokedA := caA.issueLeaf(t, coverageRevokedA)
	revokedB := caB.issueLeaf(t, coverageRevokedB)

	server := newRoutingOCSPServer(t, []ocspIssuerRoute{
		{keyHash: issuerKeyHashOf(t, leafA, caA.cert), ca: caA, status: ocsp.Good},
		{keyHash: issuerKeyHashOf(t, revokedB, caB.cert), ca: caB, status: ocsp.Good},
	})
	defer server.Close()

	dir := t.TempDir()
	// The refused CRL comes first, so the valid file after it must still load.
	pathB := writeCRLFile(t, dir, "b.crl", crlWithExtensions(t, caB,
		[]pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpOnlyUserCerts}},
		nil, coverageRevokedB))
	pathA := writeCRLFile(t, dir, "a.crl", caA.createCRL(t, coverageRevokedA))
	c := NewChecker(Config{
		Mode:               ModeOCSP,
		OCSPResponderURL:   server.URL,
		OCSPTimeoutSeconds: 5,
		CRLPaths:           []string{pathB, pathA},
	}, caA.cert, caB.cert)
	if err := c.ReloadCRLs(); !errors.Is(err, ErrCRLUnhandledCriticalExtension) {
		t.Fatalf("ReloadCRLs = %v, want ErrCRLUnhandledCriticalExtension", err)
	}

	requireVerdict(t, c, revokedA, true, nil)
	requireVerdict(t, c, revokedB, true, nil)
	requireVerdict(t, c, leafA, false, nil)
}
