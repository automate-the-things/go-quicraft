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

//go:build unix

package revocation

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// TestCRLReload_EnforcingMarksNotCurrentAtFirstFailure pins that, under
// enforcement, a reload marks the set not current as soon as one file
// fails, while later files are still being read. A FIFO blocks the read of
// the later file, so the test runs where syscall.Mkfifo exists.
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
