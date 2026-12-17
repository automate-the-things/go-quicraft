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
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"testing"
	"time"
)

// TestCRLKind_CoverageAndEntries is the CRL coverage rule as one table:
// for each kind of signed CRL, whether loading it makes the set current
// coverage of its issuer, whether the revocation it lists is kept, and
// whether a revocation loaded before it survives the reload. Only a
// complete, direct, currently valid, well-formed CRL is coverage; a CRL
// refused as coverage still contributes the revocations attributable to
// its signer, except one that is not valid yet; and a refused CRL takes no
// earlier revocation away.
func TestCRLKind_CoverageAndEntries(t *testing.T) {
	const (
		earlierSerial = 0x51
		listedSerial  = 0x52
	)
	listed := func() []x509.RevocationListEntry {
		return []x509.RevocationListEntry{entry(listedSerial, 0)}
	}
	for _, tc := range []struct {
		name string
		crl  func(t *testing.T, ca *testCA) []byte
		// covered: the load makes the set current coverage of the issuer.
		covered bool
		// kept: the listed serial is revoked after the load.
		kept bool
		// earlierKept: a serial revoked by the CRL loaded before, and not
		// listed by this one, is still revoked after the reload.
		earlierKept bool
	}{
		{
			name: "direct_full",
			crl: func(t *testing.T, ca *testCA) []byte {
				return buildCRL(t, ca, x509.RevocationList{RevokedCertificateEntries: listed(), Number: big.NewInt(2)})
			},
			covered: true, kept: true, earlierKept: false,
		},
		{
			name: "direct_partition",
			crl: func(t *testing.T, ca *testCA) []byte {
				return buildCRL(t, ca, x509.RevocationList{
					RevokedCertificateEntries: listed(),
					Number:                    big.NewInt(2),
					ExtraExtensions:           []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpOnlyUserCerts}},
				})
			},
			covered: false, kept: true, earlierKept: true,
		},
		{
			name: "indirect",
			crl: func(t *testing.T, ca *testCA) []byte {
				e := entry(listedSerial, 0)
				e.ExtraExtensions = []pkix.Extension{{Id: oidCertificateIssuer, Critical: true, Value: []byte{0x30, 0x00}}}
				return buildCRL(t, ca, x509.RevocationList{
					RevokedCertificateEntries: []x509.RevocationListEntry{e},
					Number:                    big.NewInt(2),
					ExtraExtensions:           []pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: []byte{0x30, 0x03, 0x84, 0x01, 0xff}}},
				})
			},
			covered: false, kept: false, earlierKept: true,
		},
		{
			name: "delta",
			crl: func(t *testing.T, ca *testCA) []byte {
				return buildCRL(t, ca, x509.RevocationList{
					RevokedCertificateEntries: listed(),
					Number:                    big.NewInt(2),
					ExtraExtensions:           []pkix.Extension{{Id: oidDeltaCRLIndicator, Critical: true, Value: []byte{0x02, 0x01, 0x01}}},
				})
			},
			covered: false, kept: true, earlierKept: true,
		},
		{
			name: "not_yet_valid",
			crl: func(t *testing.T, ca *testCA) []byte {
				return buildCRL(t, ca, x509.RevocationList{
					RevokedCertificateEntries: listed(),
					Number:                    big.NewInt(2),
					ThisUpdate:                time.Now().Add(2 * time.Hour),
				})
			},
			covered: false, kept: false, earlierKept: true,
		},
		{
			name: "expired",
			crl: func(t *testing.T, ca *testCA) []byte {
				return buildCRL(t, ca, x509.RevocationList{
					RevokedCertificateEntries: listed(),
					Number:                    big.NewInt(2),
					ThisUpdate:                time.Now().Add(-2 * time.Hour),
					NextUpdate:                time.Now().Add(-time.Hour),
				})
			},
			covered: false, kept: true, earlierKept: true,
		},
		{
			// removeFromCRL is permitted only in a delta CRL; here it
			// names the earlier serial in a complete CRL.
			name: "malformed_entry",
			crl: func(t *testing.T, ca *testCA) []byte {
				return buildCRL(t, ca, x509.RevocationList{
					RevokedCertificateEntries: []x509.RevocationListEntry{
						entry(earlierSerial, reasonRemoveFromCRL), entry(listedSerial, 0),
					},
					Number: big.NewInt(2),
				})
			},
			covered: false, kept: true, earlierKept: true,
		},
		{
			// A cut-off CRL block ahead of a complete one that starts a
			// line of its own.
			name: "malformed_pem",
			crl: func(t *testing.T, ca *testCA) []byte {
				good := buildCRL(t, ca, x509.RevocationList{RevokedCertificateEntries: listed(), Number: big.NewInt(2)})
				return append(cutCRLBlock(t, ca, true), good...)
			},
			covered: false, kept: true, earlierKept: true,
		},
		{
			// A cut-off CRL block whose last line runs on into the begin
			// marker of a complete one: that marker does not start a
			// line, so it is text inside the cut-off block, and the
			// complete CRL after it is not taken.
			name: "marker_after_cut_block",
			crl: func(t *testing.T, ca *testCA) []byte {
				good := buildCRL(t, ca, x509.RevocationList{RevokedCertificateEntries: listed(), Number: big.NewInt(2)})
				return append(cutCRLBlock(t, ca, false), good...)
			},
			covered: false, kept: false, earlierKept: true,
		},
		{
			// A CRL begin marker that does not start a line is text, as
			// in the PEM rule; the complete CRL after it is taken.
			name: "marker_mid_line",
			crl: func(t *testing.T, ca *testCA) []byte {
				good := buildCRL(t, ca, x509.RevocationList{RevokedCertificateEntries: listed(), Number: big.NewInt(2)})
				return append([]byte("note: -----BEGIN X509 CRL-----\n"), good...)
			},
			covered: true, kept: true, earlierKept: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ca := newTestCA(t)
			earlier := ca.issueLeaf(t, earlierSerial)
			leaf := ca.issueLeaf(t, listedSerial)

			// A first load of the CRL alone.
			path := writeCRLFile(t, t.TempDir(), "ca.crl", tc.crl(t, ca))
			c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}, AllowSoftFail: true}, ca.cert)
			err := c.ReloadCRLs()
			if tc.covered != (err == nil) {
				t.Fatalf("ReloadCRLs = %v, want an error: %v", err, !tc.covered)
			}
			c.mu.RLock()
			covered := c.crlCurrent && c.crlSignedByLocked(issuerScope(ca.cert))
			c.mu.RUnlock()
			if covered != tc.covered {
				t.Fatalf("coverage of the issuer = %v, want %v", covered, tc.covered)
			}
			requireRevoked(t, c, leaf, tc.kept)

			// A reload of the CRL over a complete CRL that revoked the
			// earlier serial.
			c, path = loadedRevoking(t, ca, ModeCRL, earlierSerial)
			rewrite(t, path, tc.crl(t, ca))
			if err := c.ReloadCRLs(); tc.covered != (err == nil) {
				t.Fatalf("second ReloadCRLs = %v, want an error: %v", err, !tc.covered)
			}
			requireRevoked(t, c, leaf, tc.kept)
			requireRevoked(t, c, earlier, tc.earlierKept)
		})
	}
}

// cutCRLBlock returns a signed CRL block cut off about half way, at the end
// of a line: with that line's newline when atLineEnd, so that what follows
// starts a line, and without it otherwise, so that what follows runs on
// the cut-off block's last line.
func cutCRLBlock(t *testing.T, ca *testCA, atLineEnd bool) []byte {
	t.Helper()
	full := buildCRL(t, ca, x509.RevocationList{Number: big.NewInt(3)})
	end := bytes.LastIndexByte(full[:len(full)/2], '\n')
	if end <= 0 {
		t.Fatal("CRL block has no line end in its first half")
	}
	if atLineEnd {
		end++
	}
	return append([]byte{}, full[:end]...)
}
