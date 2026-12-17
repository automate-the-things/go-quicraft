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
	"errors"
	"testing"
)

// TestCRLRefusedLoad_OCSPModeKeepsCRLRevocations pins that, in OCSP mode
// with configured CRL files, a first load (as after a restart) that refuses
// one CRL still keeps the revocations of the other, valid CRL, and the
// revocations listed by the direct partitioned CRL refused for its scope.
// OCSP mode consults the loaded entries before the responder, so dropping
// them would let a responder admit a certificate a CRL revokes.
func TestCRLRefusedLoad_OCSPModeKeepsCRLRevocations(t *testing.T) {
	caA := newTestCA(t)
	caB := newTestCA(t)
	revokedA := caA.issueLeaf(t, coverageRevokedA)
	dir := t.TempDir()
	pathA := writeCRLFile(t, dir, "a.crl", caA.createCRL(t, coverageRevokedA))
	pathB := writeCRLFile(t, dir, "b.crl", crlWithExtensions(t, caB,
		[]pkix.Extension{{Id: oidIssuingDistributionPoint, Critical: true, Value: idpOnlyUserCerts}},
		nil, coverageRevokedB))
	c := NewChecker(Config{Mode: ModeOCSP, CRLPaths: []string{pathB, pathA}}, caA.cert, caB.cert)

	if err := c.ReloadCRLs(); !errors.Is(err, ErrInvalidCRL) {
		t.Fatalf("ReloadCRLs = %v, want ErrInvalidCRL", err)
	}
	requireVerdict(t, c, revokedA, true, nil)
	if n := c.RevokedCount(); n != 2 {
		t.Fatalf("RevokedCount = %d, want both CRLs' entries", n)
	}

	// A later failed reload keeps them too.
	if err := c.ReloadCRLs(); !errors.Is(err, ErrInvalidCRL) {
		t.Fatalf("second ReloadCRLs = %v, want ErrInvalidCRL", err)
	}
	requireVerdict(t, c, revokedA, true, nil)
	if n := c.RevokedCount(); n != 2 {
		t.Fatalf("RevokedCount = %d, want both CRLs' entries", n)
	}
}
