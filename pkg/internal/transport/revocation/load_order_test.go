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
	"encoding/pem"
	"errors"
	"testing"
)

// crlCurrentNow reports whether the checker's CRL set is marked current.
func crlCurrentNow(c *Checker) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.crlCurrent
}

// TestCRLParse_FileWithUnparsableBlockKeepsValidBlocks pins that a CRL file
// holding an unparsable CRL block next to a valid one counts as failed, and
// that the valid block's revocations are still kept.
func TestCRLParse_FileWithUnparsableBlockKeepsValidBlocks(t *testing.T) {
	const revokedSerial = 0x21
	ca := newTestCA(t)
	leaf := ca.issueLeaf(t, revokedSerial)
	bad := pem.EncodeToMemory(&pem.Block{Type: "X509 CRL", Bytes: []byte{0x30, 0x03, 0x02, 0x01, 0x00}})
	data := append(bad, ca.createCRL(t, revokedSerial)...)
	path := writeCRLFile(t, t.TempDir(), "ca.crl", data)
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}}, ca.cert)

	err := c.ReloadCRLs()
	var parseErr *CRLParseError
	if !errors.As(err, &parseErr) || parseErr.Path != path {
		t.Fatalf("ReloadCRLs = %v, want CRLParseError for %q", err, path)
	}
	if crlCurrentNow(c) {
		t.Fatal("a file with an unparsable block left the set current")
	}
	if revoked, err := c.IsRevoked(leaf); !revoked {
		t.Fatalf("IsRevoked = (%v, %v), want the valid block's revocation kept", revoked, err)
	}
}
