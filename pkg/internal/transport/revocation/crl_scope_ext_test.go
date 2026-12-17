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
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"testing"
)

// oidDeltaCRLIndicator marks a delta CRL (RFC 5280 section 5.2.4).
var oidDeltaCRLIndicator = asn1.ObjectIdentifier{2, 5, 29, 27}

// TestCRLScopeExtension_RefusedWhateverCriticality pins that a CRL whose
// scope is narrower than every certificate of its issuer (a delta CRL, a
// CRL with an Issuing Distribution Point, an indirect CRL entry) is refused
// at load even when the extension is marked non-critical, and never counts
// as coverage for its signer.
func TestCRLScopeExtension_RefusedWhateverCriticality(t *testing.T) {
	for _, tc := range []struct {
		name      string
		crlExts   []pkix.Extension
		entryExts []pkix.Extension
		oid       string
	}{
		{
			name:    "delta_crl_indicator",
			crlExts: []pkix.Extension{{Id: oidDeltaCRLIndicator, Value: []byte{0x02, 0x01, 0x01}}},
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
			if !errors.Is(err, ErrCRLScopeExtension) {
				t.Fatalf("ReloadCRLs = %v, want ErrCRLScopeExtension", err)
			}
			var extErr *CRLScopeExtensionError
			if !errors.As(err, &extErr) || extErr.Path != path || extErr.Extension != tc.oid {
				t.Fatalf("ReloadCRLs = %#v, want CRLScopeExtensionError{Path: %q, Extension: %q}", err, path, tc.oid)
			}

			c.mu.RLock()
			covered := c.crlSignedByLocked(issuerScope(ca.cert))
			c.mu.RUnlock()
			if covered {
				t.Fatal("a scope-limited CRL counts as coverage for its signer")
			}
			if revoked, err := c.IsRevoked(leaf); revoked || err == nil {
				t.Fatalf("IsRevoked after a scope-limited CRL = (%v, %v), want a fail-closed error", revoked, err)
			}
		})
	}
}
