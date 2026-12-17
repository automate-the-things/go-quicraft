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
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"testing"
	"time"
)

// buildCRL signs tmpl with ca, filling a number and a current validity
// window when tmpl leaves them unset, and returns it PEM-encoded.
func buildCRL(t *testing.T, ca *testCA, tmpl x509.RevocationList) []byte {
	t.Helper()
	if tmpl.Number == nil {
		tmpl.Number = big.NewInt(1)
	}
	if tmpl.ThisUpdate.IsZero() {
		tmpl.ThisUpdate = time.Now().Add(-time.Minute)
	}
	if tmpl.NextUpdate.IsZero() {
		tmpl.NextUpdate = tmpl.ThisUpdate.Add(time.Hour)
	}
	der, err := x509.CreateRevocationList(rand.Reader, &tmpl, ca.cert, ca.key)
	if err != nil {
		t.Fatalf("create CRL: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: der})
}

// entry is a revocation entry for serial, revoked a minute ago.
func entry(serial int64, reason int) x509.RevocationListEntry {
	return x509.RevocationListEntry{
		SerialNumber:   big.NewInt(serial),
		RevocationTime: time.Now().Add(-time.Minute),
		ReasonCode:     reason,
	}
}

// loadedRevoking returns a soft-fail CRL checker whose first load of a
// complete CRL from ca revoked serial, and the path it loads.
func loadedRevoking(t *testing.T, ca *testCA, mode Mode, serial int64) (*Checker, string) {
	t.Helper()
	path := writeCRLFile(t, t.TempDir(), "ca.crl", ca.createCRL(t, serial))
	c := NewChecker(Config{Mode: mode, CRLPaths: []string{path}, AllowSoftFail: true}, ca.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("first ReloadCRLs: %v", err)
	}
	return c, path
}

// rewrite replaces the content of a CRL file.
func rewrite(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("rewrite CRL file: %v", err)
	}
}

// requireRevoked fails the test unless the checker's verdict on leaf is
// revoked (want true) or not revoked (want false).
func requireRevoked(t *testing.T, c *Checker, leaf *x509.Certificate, want bool) {
	t.Helper()
	if revoked, err := c.IsRevoked(leaf); revoked != want {
		t.Fatalf("IsRevoked(serial %s) = (%v, %v), want revoked=%v", leaf.SerialNumber.Text(16), revoked, err, want)
	}
}

// TestCRLNarrowedScope_KeepsAttributableRevocations pins that a signed CRL
// refused as coverage because it covers less than every certificate of its
// signer (a direct partitioned CRL, critical or not, a delta CRL) still
// contributes the revocations it lists, on a first load as after a restart,
// while never counting as coverage; and that a CRL whose entries cannot be
// attributed to its signer as public-key certificate revocations (indirect,
// attribute certificates, an unknown critical extension) contributes none.
func TestCRLNarrowedScope_KeepsAttributableRevocations(t *testing.T) {
	idpIndirect := []byte{0x30, 0x03, 0x84, 0x01, 0xff}
	idpAttributeCerts := []byte{0x30, 0x03, 0x85, 0x01, 0xff}
	idpUserCertsExplicitFalseIndirect := []byte{0x30, 0x06, 0x81, 0x01, 0xff, 0x84, 0x01, 0x00}
	for _, tc := range []struct {
		name      string
		crlExts   []pkix.Extension
		entryExts []pkix.Extension
		wantKept  bool
	}{
		{name: "partitioned_critical", crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpOnlyUserCerts}}, wantKept: true},
		{name: "partitioned_non_critical", crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Value: idpOnlyUserCerts}}, wantKept: true},
		{name: "partitioned_indirect_false", crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpUserCertsExplicitFalseIndirect}}, wantKept: true},
		{name: "delta", crlExts: []pkix.Extension{{Id: oidDeltaCRLIndicator, Critical: true, Value: []byte{0x02, 0x01, 0x01}}}, wantKept: true},
		{name: "indirect_idp", crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpIndirect}}},
		{name: "attribute_certs_idp", crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpAttributeCerts}}},
		{name: "unparsable_idp", crlExts: []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: []byte{0x05, 0x00}}}},
		{name: "unknown_critical_extension", crlExts: []pkix.Extension{{Id: oidPrivateCRLExtension, Critical: true, Value: []byte{0x05, 0x00}}}},
		{name: "certificate_issuer_entry", entryExts: []pkix.Extension{{Id: oidCertificateIssuer, Value: []byte{0x30, 0x00}}}},
	} {
		for _, mode := range []Mode{ModeCRL, ModeOCSP} {
			t.Run(tc.name+"/"+string(mode), func(t *testing.T) {
				ca := newTestCA(t)
				revoked := ca.issueLeaf(t, coverageRevokedA)
				path := writeCRLFile(t, t.TempDir(), "ca.crl",
					crlWithExtensions(t, ca, tc.crlExts, tc.entryExts, coverageRevokedA))
				c := NewChecker(Config{Mode: mode, CRLPaths: []string{path}, AllowSoftFail: true}, ca.cert)

				if err := c.ReloadCRLs(); !errors.Is(err, ErrInvalidCRL) {
					t.Fatalf("ReloadCRLs = %v, want a refused CRL", err)
				}
				c.mu.RLock()
				covered := c.crlSignedByLocked(issuerScope(ca.cert))
				c.mu.RUnlock()
				if covered {
					t.Fatal("a CRL refused as coverage counts as coverage for its signer")
				}
				want := 0
				if tc.wantKept {
					want = 1
				}
				if n := c.RevokedCount(); n != want {
					t.Fatalf("RevokedCount = %d, want %d", n, want)
				}
				if tc.wantKept && mode == ModeCRL {
					requireRevoked(t, c, revoked, true)
				}
			})
		}
	}
}

// TestCRLDelta_RemovalEntryIsNoRevocation pins that a delta CRL's
// removeFromCRL entry is never kept as a revocation, while its other
// entries are.
func TestCRLDelta_RemovalEntryIsNoRevocation(t *testing.T) {
	ca := newTestCA(t)
	removed := ca.issueLeaf(t, coverageLeafA)
	revoked := ca.issueLeaf(t, coverageRevokedA)
	path := writeCRLFile(t, t.TempDir(), "ca.crl", buildCRL(t, ca, x509.RevocationList{
		RevokedCertificateEntries: []x509.RevocationListEntry{
			entry(coverageLeafA, reasonRemoveFromCRL), entry(coverageRevokedA, 0),
		},
		ExtraExtensions: []pkix.Extension{{Id: oidDeltaCRLIndicator, Critical: true, Value: []byte{0x02, 0x01, 0x01}}},
	}))
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}, AllowSoftFail: true}, ca.cert)
	if err := c.ReloadCRLs(); !errors.Is(err, ErrInvalidCRL) {
		t.Fatalf("ReloadCRLs = %v, want a refused delta CRL", err)
	}
	requireRevoked(t, c, revoked, true)
	requireRevoked(t, c, removed, false)
}

// TestCRLPostDated_RevokesNothing pins that a post-dated CRL contributes
// none of its entries, even when the failed reload publishes the signed
// entries of the other CRLs, and that the revocations loaded before are
// kept.
func TestCRLPostDated_RevokesNothing(t *testing.T) {
	for _, mode := range []Mode{ModeCRL, ModeOCSP} {
		t.Run(string(mode), func(t *testing.T) {
			ca := newTestCA(t)
			earlier := ca.issueLeaf(t, coverageRevokedA)
			future := ca.issueLeaf(t, coverageRevokedB)
			c, path := loadedRevoking(t, ca, mode, coverageRevokedA)

			futureEntry := entry(coverageRevokedB, 0)
			futureEntry.RevocationTime = time.Now().Add(2 * time.Hour)
			rewrite(t, path, buildCRL(t, ca, x509.RevocationList{
				RevokedCertificateEntries: []x509.RevocationListEntry{futureEntry},
				Number:                    big.NewInt(2),
				ThisUpdate:                time.Now().Add(2 * time.Hour),
			}))
			if err := c.ReloadCRLs(); !errors.Is(err, ErrCRLNotYetValid) {
				t.Fatalf("ReloadCRLs = %v, want ErrCRLNotYetValid", err)
			}
			if n := c.RevokedCount(); n != 1 {
				t.Fatalf("RevokedCount = %d, want only the earlier revocation", n)
			}
			if mode == ModeCRL {
				requireRevoked(t, c, earlier, true)
				requireRevoked(t, c, future, false)
			}
		})
	}
}

// TestCRLComplete_RemovalEntryRefused pins that a complete CRL carrying a
// removeFromCRL entry (permitted only in a delta CRL, RFC 5280 §5.3.1) is
// refused as malformed: the reload fails, the set is no longer current,
// the earlier revocation of the removed serial holds, and the CRL's other
// revocations are kept.
func TestCRLComplete_RemovalEntryRefused(t *testing.T) {
	ca := newTestCA(t)
	removed := ca.issueLeaf(t, coverageRevokedA)
	other := ca.issueLeaf(t, coverageRevokedB)
	c, path := loadedRevoking(t, ca, ModeCRL, coverageRevokedA)

	rewrite(t, path, buildCRL(t, ca, x509.RevocationList{
		RevokedCertificateEntries: []x509.RevocationListEntry{
			entry(coverageRevokedA, reasonRemoveFromCRL), entry(coverageRevokedB, 0),
		},
		Number: big.NewInt(2),
	}))
	err := c.ReloadCRLs()
	var parseErr *CRLParseError
	if !errors.Is(err, ErrCRLRemovalEntry) || !errors.As(err, &parseErr) || parseErr.Path != path {
		t.Fatalf("ReloadCRLs = %v, want CRLParseError{%q} wrapping ErrCRLRemovalEntry", err, path)
	}
	if !errors.Is(err, ErrInvalidCRL) {
		t.Fatalf("ReloadCRLs = %v, want it to satisfy ErrInvalidCRL", err)
	}
	if crlCurrentNow(c) {
		t.Fatal("a malformed complete CRL left the set current")
	}
	requireRevoked(t, c, removed, true)
	requireRevoked(t, c, other, true)
}

// TestCRLParse_MalformedPEMBlockFailsReload pins that a CRL PEM block that
// does not decode (truncated framing, invalid base64) fails the reload
// even when another block of the same issuer decodes: the set is not
// committed, the issuer is not newly covered, the earlier revocations
// hold and the decoded block's revocations are kept.
func TestCRLParse_MalformedPEMBlockFailsReload(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(good, dropped []byte) []byte
		// goodDecodes is false when the broken framing swallows the
		// good block too (pem.Decode skips to the next END line).
		goodDecodes bool
	}{
		{name: "truncated_last", goodDecodes: true, build: func(good, dropped []byte) []byte {
			return append(append([]byte{}, good...), dropped[:len(dropped)/2]...)
		}},
		{name: "truncated_first", build: func(good, dropped []byte) []byte {
			return append(append([]byte{}, dropped[:len(dropped)/2]...), good...)
		}},
		{name: "invalid_base64_first", goodDecodes: true, build: func(good, dropped []byte) []byte {
			bad := bytes.Replace(dropped, []byte("\n"), []byte("\n*"), 2)
			return append(bad, good...)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca := newTestCA(t)
			earlier := ca.issueLeaf(t, coverageRevokedA)
			decoded := ca.issueLeaf(t, coverageRevokedB)
			c, path := loadedRevoking(t, ca, ModeCRL, coverageRevokedA)

			good := buildCRL(t, ca, x509.RevocationList{
				RevokedCertificateEntries: []x509.RevocationListEntry{entry(coverageRevokedB, 0)},
				Number:                    big.NewInt(2),
			})
			dropped := buildCRL(t, ca, x509.RevocationList{
				RevokedCertificateEntries: []x509.RevocationListEntry{entry(coverageRevokedA, 0)},
				Number:                    big.NewInt(3),
			})
			rewrite(t, path, tc.build(good, dropped))

			err := c.ReloadCRLs()
			var parseErr *CRLParseError
			if !errors.Is(err, ErrCRLMalformedPEM) || !errors.As(err, &parseErr) || parseErr.Path != path {
				t.Fatalf("ReloadCRLs = %v, want CRLParseError{%q} wrapping ErrCRLMalformedPEM", err, path)
			}
			if crlCurrentNow(c) {
				t.Fatal("a file with a malformed CRL PEM block left the set current")
			}
			requireRevoked(t, c, earlier, true)
			if tc.goodDecodes {
				requireRevoked(t, c, decoded, true)
			}
		})
	}
}
