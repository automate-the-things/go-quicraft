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
// fails, while a later file is still being read. The injected reader holds
// the read of the later file until the test has looked at the set.
func TestCRLReload_EnforcingMarksNotCurrentAtFirstFailure(t *testing.T) {
	ca := newTestCA(t)
	dir := t.TempDir()
	pathA := writeCRLFile(t, dir, "a.crl", ca.createCRL(t))
	pathB := writeCRLFile(t, dir, "b.crl", ca.createCRL(t))
	reading := make(chan struct{})
	release := make(chan struct{})
	var block bool
	readCRL := func(path string) ([]byte, error) {
		if block && path == pathB {
			close(reading)
			<-release
		}
		return os.ReadFile(path)
	}
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{pathA, pathB}, ReadCRLFile: readCRL}, ca.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("first ReloadCRLs: %v", err)
	}
	if !crlCurrentNow(c) {
		t.Fatal("set not current after a clean load")
	}

	// The first file no longer holds a CRL; the read of the second one
	// returns only once the test releases it.
	writeCRLFile(t, dir, "a.crl", ca.pem)
	block = true
	done := make(chan error, 1)
	go func() { done <- c.ReloadCRLs() }()

	select {
	case <-reading:
	case err := <-done:
		t.Fatalf("ReloadCRLs returned before reading the second file: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("ReloadCRLs never read the second file")
	}
	stillCurrent := crlCurrentNow(c)
	close(release)

	if err := <-done; !errors.Is(err, ErrNoCRLInFile) {
		t.Fatalf("ReloadCRLs = %v, want ErrNoCRLInFile", err)
	}
	if stillCurrent {
		t.Fatal("the set stayed current while a later file was read after a failure")
	}
}

// TestCRLReload_EnforcingMarksNotCurrentAtFirstBadSignature checks that a
// file's CRL signature is checked as soon as the file is read: a file
// whose CRL no configured issuer signed marks the set not current before
// a later file is read, not once every read has returned.
func TestCRLReload_EnforcingMarksNotCurrentAtFirstBadSignature(t *testing.T) {
	ca := newTestCA(t)
	other := newTestCA(t)
	dir := t.TempDir()
	pathA := writeCRLFile(t, dir, "a.crl", ca.createCRL(t))
	pathB := writeCRLFile(t, dir, "b.crl", ca.createCRL(t))
	reading := make(chan struct{})
	release := make(chan struct{})
	var block bool
	readCRL := func(path string) ([]byte, error) {
		if block && path == pathB {
			close(reading)
			<-release
		}
		return os.ReadFile(path)
	}
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{pathA, pathB}, ReadCRLFile: readCRL}, ca.cert)
	if err := c.ReloadCRLs(); err != nil {
		t.Fatalf("first ReloadCRLs: %v", err)
	}
	if !crlCurrentNow(c) {
		t.Fatal("set not current after a clean load")
	}

	// The first file now holds a CRL that no configured issuer signed;
	// the read of the second one returns only once the test releases it.
	writeCRLFile(t, dir, "a.crl", other.createCRL(t))
	block = true
	done := make(chan error, 1)
	go func() { done <- c.ReloadCRLs() }()

	select {
	case <-reading:
	case err := <-done:
		t.Fatalf("ReloadCRLs returned before reading the second file: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("ReloadCRLs never read the second file")
	}
	stillCurrent := crlCurrentNow(c)
	close(release)

	if err := <-done; !errors.Is(err, ErrCRLSignature) {
		t.Fatalf("ReloadCRLs = %v, want ErrCRLSignature", err)
	}
	if stillCurrent {
		t.Fatal("the set stayed current while a later file was read after a bad signature")
	}
}

// TestCRLReload_CurrencyJudgedAfterLastRead pins that the time a reload
// judges a CRL's validity by is taken once the last file read has
// returned: a CRL that passes its NextUpdate while it is being read makes
// the reload fail and leaves the set not current.
func TestCRLReload_CurrencyJudgedAfterLastRead(t *testing.T) {
	ca := newTestCA(t)
	expiresAt := time.Now().Add(3 * time.Second)
	data := ca.createCRLWithWindow(t, time.Now().Add(-time.Hour), expiresAt.Add(-revocationClockSkew))
	path := writeCRLFile(t, t.TempDir(), "ca.crl", data)
	// The read returns only once the CRL is past its NextUpdate.
	readCRL := func(p string) ([]byte, error) {
		time.Sleep(time.Until(expiresAt) + 50*time.Millisecond)
		return os.ReadFile(p)
	}
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}, ReadCRLFile: readCRL}, ca.cert)

	err := c.ReloadCRLs()
	var expired *CRLExpiredError
	if !errors.As(err, &expired) || expired.Path != path {
		t.Fatalf("ReloadCRLs = %v, want CRLExpiredError for %q", err, path)
	}
	if crlCurrentNow(c) {
		t.Fatal("a CRL past its NextUpdate when its read returned left the set current")
	}
}
