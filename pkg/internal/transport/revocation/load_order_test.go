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
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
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

// TestCRLReload_EnforcingMarksNotCurrentAtFirstFailure pins that, under
// enforcement, a reload marks the set not current as soon as one file
// fails, while later files are still being read.
func TestCRLReload_EnforcingMarksNotCurrentAtFirstFailure(t *testing.T) {
	ca := newTestCA(t)
	dir := t.TempDir()
	pathA := writeCRLFile(t, dir, "a.crl", ca.createCRL(t))
	pathB := writeCRLFile(t, dir, "b.crl", ca.createCRL(t))
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{pathA, pathB}}, ca.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("first ReloadCRLs: %v", err)
	}
	if !crlCurrentNow(c) {
		t.Fatal("set not current after a clean load")
	}

	// The first file no longer holds a CRL; the second one is read only
	// once the test supplies its content.
	writeCRLFile(t, dir, "a.crl", ca.pem)
	if err := os.Remove(pathB); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if err := syscall.Mkfifo(pathB, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- c.ReloadCRLs() }()

	deadline := time.Now().Add(5 * time.Second)
	for crlCurrentNow(c) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	stillCurrent := crlCurrentNow(c)

	if err := os.WriteFile(filepath.Clean(pathB), ca.createCRL(t), 0o600); err != nil {
		t.Fatalf("supply second file: %v", err)
	}
	if err := <-done; !errors.Is(err, ErrNoCRLInFile) {
		t.Fatalf("ReloadCRLs = %v, want ErrNoCRLInFile", err)
	}
	if stillCurrent {
		t.Fatal("the set stayed current while a later file was read after a failure")
	}
}
