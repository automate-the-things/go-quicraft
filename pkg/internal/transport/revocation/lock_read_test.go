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
	"os"
	"testing"
	"time"
)

// TestCRLReload_ReadInProgressHoldsNoIssuerLock pins that a CRL file read
// in progress holds no lock that the issuer writers or Stop take:
// SetIssuers, PruneRetainedIssuers and Stop return while the read is held,
// and the reload completes once the read returns.
func TestCRLReload_ReadInProgressHoldsNoIssuerLock(t *testing.T) {
	ca := newTestCA(t)
	path := writeCRLFile(t, t.TempDir(), "ca.crl", ca.createCRL(t))
	reading := make(chan struct{})
	release := make(chan struct{})
	readCRL := func(p string) ([]byte, error) {
		close(reading)
		<-release
		return os.ReadFile(p)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			close(release)
		}
	})
	c := NewChecker(Config{Mode: ModeCRL, CRLPaths: []string{path}, ReadCRLFile: readCRL}, ca.cert)
	done := make(chan error, 1)
	go func() { done <- c.ReloadCRLs() }()

	select {
	case <-reading:
	case err := <-done:
		t.Fatalf("ReloadCRLs returned before reading the file: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("ReloadCRLs never read the file")
	}

	calls := make(chan struct{})
	go func() {
		c.SetIssuers(ca.cert)
		c.PruneRetainedIssuers(nil)
		c.Stop()
		close(calls)
	}()
	select {
	case <-calls:
	case <-time.After(10 * time.Second):
		t.Fatal("an issuer update or Stop waited on a CRL file read")
	}

	released = true
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}
	if !crlCurrentNow(c) {
		t.Fatal("set not current after the held read returned a valid CRL")
	}
}
