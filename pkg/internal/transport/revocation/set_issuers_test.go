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
	"crypto/x509"
	"encoding/pem"
	"os"
	"sync"
	"testing"
	"time"
)

// TestSetIssuers_ReplacesIssuerSet verifies SetIssuers replaces the whole issuer set.
func TestSetIssuers_ReplacesIssuerSet(t *testing.T) {
	oldCA := newTestCA(t)
	newCA := newTestCA(t)
	oldLeaf := issueLeafWithAKI(t, oldCA, 10, oldCA.cert.SubjectKeyId)
	newLeaf := issueLeafWithAKI(t, newCA, 11, newCA.cert.SubjectKeyId)

	c := NewChecker(Config{}, oldCA.cert)
	if got := c.issuerFor(oldLeaf); got != oldCA.cert {
		t.Fatalf("issuerFor(old leaf) before reload = %v, want the old CA", got)
	}
	if got := c.issuerFor(newLeaf); got != nil {
		t.Fatalf("issuerFor(new leaf) before reload = %v, want nil", got)
	}

	c.SetIssuers(nil, newCA.cert)
	if got := c.issuerFor(newLeaf); got != newCA.cert {
		t.Fatalf("issuerFor(new leaf) after reload = %v, want the new CA", got)
	}
	if got := c.issuerFor(oldLeaf); got != nil {
		t.Fatalf("issuerFor(old leaf) after reload = %v, want nil", got)
	}
	if n := len(c.issuerSet()); n != 1 {
		t.Fatalf("issuerSet has %d entries, want 1 (nil entries dropped)", n)
	}
}

// TestSetIssuers_RetainsDroppedIssuerForEstablishedOnly pins the split a CA
// reload relies on: the dropped CA stays resolvable for an established leaf,
// never for a handshake, and is released once no live leaf needs it.
func TestSetIssuers_RetainsDroppedIssuerForEstablishedOnly(t *testing.T) {
	oldCA := newTestCA(t)
	newCA := newTestCA(t)
	oldLeaf := issueLeafWithAKI(t, oldCA, 20, oldCA.cert.SubjectKeyId)
	newLeaf := issueLeafWithAKI(t, newCA, 21, newCA.cert.SubjectKeyId)

	c := NewChecker(Config{Mode: ModeCRL}, oldCA.cert)
	c.AddRevokedSerial(oldLeaf.SerialNumber.Text(16))
	c.mu.Lock()
	c.revokedSet[scopedSerial(issuerScope(oldCA.cert), "ff")] = struct{}{}
	c.mu.Unlock()
	scopedLeaf := issueLeafWithAKI(t, oldCA, 0xff, oldCA.cert.SubjectKeyId)

	c.SetIssuers(newCA.cert)
	if got := c.retainedSet(); len(got) != 1 || !got[0].Equal(oldCA.cert) {
		t.Fatalf("retained after the drop = %v, want the old CA alone", got)
	}
	if revoked, err := c.IsRevokedEstablished(scopedLeaf); !revoked || err != nil {
		t.Fatalf("IsRevokedEstablished(issuer-scoped old leaf) = %v, %v; want revoked", revoked, err)
	}
	if revoked, _ := c.IsRevoked(scopedLeaf); revoked {
		t.Fatal("IsRevoked resolved the retained issuer: the handshake path must see the trusted set only")
	}

	// Re-adding the CA moves it back to the trusted set, not into both.
	c.SetIssuers(newCA.cert, oldCA.cert)
	if n := len(c.retainedSet()); n != 0 {
		t.Fatalf("retained after the CA came back = %d entries, want 0", n)
	}
	c.SetIssuers(newCA.cert)

	c.PruneRetainedIssuers([]*x509.Certificate{newLeaf, nil, oldLeaf})
	if n := len(c.retainedSet()); n != 1 {
		t.Fatalf("retained with an old-CA session live = %d entries, want 1", n)
	}
	c.PruneRetainedIssuers([]*x509.Certificate{newLeaf})
	if n := len(c.retainedSet()); n != 0 {
		t.Fatalf("retained after the last old-CA session closed = %d entries, want 0", n)
	}
	if revoked, _ := c.IsRevokedEstablished(scopedLeaf); revoked {
		t.Fatal("a released issuer still scoped a lookup")
	}
	c.PruneRetainedIssuers(nil) // nothing retained: a no-op
}

// TestSetIssuers_ConcurrentWithLookups runs reloads against issuer lookups: a
// lookup always finds the issuer present in every set, and under -race the
// swap is shown not to race with it.
func TestSetIssuers_ConcurrentWithLookups(t *testing.T) {
	a := newTestCA(t)
	b := newTestCA(t)
	leaf := issueLeafWithAKI(t, a, 12, a.cert.SubjectKeyId)
	c := NewChecker(Config{}, a.cert)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if i%2 == 0 {
				c.SetIssuers(a.cert, b.cert)
			} else {
				c.SetIssuers(a.cert)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if c.issuerFor(leaf) != a.cert {
				t.Error("issuerFor lost the issuer present in every set")
				return
			}
		}
	}()
	wg.Wait()
}

// TestSetIssuers_EarlyCRLCheckSeesOneIssuerSnapshot pins that the trusted and
// retained issuer sets are published and read as one value: a CRL signature
// check that runs while SetIssuers publishes a reload dropping the CRL's CA
// still finds that CA in one of the two sets.
func TestSetIssuers_EarlyCRLCheckSeesOneIssuerSnapshot(t *testing.T) {
	oldCA := newTestCA(t)
	newCA := newTestCA(t)
	block, _ := pem.Decode(oldCA.createCRL(t, 30))
	if block == nil {
		t.Fatal("decode CRL PEM")
	}
	crl, err := x509.ParseRevocationList(block.Bytes)
	if err != nil {
		t.Fatalf("parse CRL: %v", err)
	}

	// The old CA is the only trusted issuer; the update makes the new CA
	// trusted and moves the old one to the retained set.
	c := NewChecker(Config{Mode: ModeCRL}, oldCA.cert)
	lookup := func() error {
		return c.checkCRLSignatures("old.crl", []*x509.RevocationList{crl})
	}
	if err := lookup(); err != nil {
		t.Fatalf("CRL signature check before the update failed: %v", err)
	}

	// The hook runs after every store of the issuer sets, with issuerMu
	// still held: the lookup it makes, from another goroutine as a
	// concurrent reload would, sees every state the update publishes,
	// including any between two stores of a split publication.
	var published int
	var failures []error
	setIssuersPublishHook = func() {
		published++
		res := make(chan error, 1)
		go func() { res <- lookup() }()
		if err := <-res; err != nil {
			failures = append(failures, err)
		}
	}
	t.Cleanup(func() { setIssuersPublishHook = nil })

	c.SetIssuers(newCA.cert)
	setIssuersPublishHook = nil
	if len(failures) != 0 {
		t.Fatalf("CRL signature check during the update failed: %v", failures)
	}
	if published != 1 {
		t.Fatalf("SetIssuers published the issuer sets %d times, want 1", published)
	}
	if err := lookup(); err != nil {
		t.Fatalf("CRL signature check after the update failed: %v", err)
	}
	sets := c.issuerSnapshot()
	if !containsCert(sets.trusted, newCA.cert) || !containsCert(sets.retained, oldCA.cert) {
		t.Fatal("the update did not trust the new CA and retain the old one")
	}
}

// TestCRLReload_SignerAddedDuringLaterReadCommits pins that an early
// signature failure only marks the set stale: when an issuer update adds
// the CRL's signer while a later file is being read, the reload verifies
// every CRL under issuerMu against the issuers in effect at commit time,
// commits, and leaves the set current.
func TestCRLReload_SignerAddedDuringLaterReadCommits(t *testing.T) {
	const revokedSerial = 0x41
	ca := newTestCA(t)
	other := newTestCA(t)
	leaf := other.issueLeaf(t, revokedSerial)
	dir := t.TempDir()
	pathA := writeCRLFile(t, dir, "a.crl", ca.createCRL(t))
	pathB := writeCRLFile(t, dir, "b.crl", ca.createCRL(t))
	reading := make(chan struct{})
	releaseC := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseC) }) }
	// A failed check releases the held read, so the reload goroutine ends.
	defer release()
	var block bool
	readCRL := func(path string) ([]byte, error) {
		if block && path == pathB {
			close(reading)
			<-releaseC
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

	// The first file now holds a CRL signed by a CA the checker does not
	// trust yet; the read of the second one returns only once the test
	// releases it.
	writeCRLFile(t, dir, "a.crl", other.createCRL(t, revokedSerial))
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
	// The CA bundle reload adds the signer while the second file is read.
	// It must not wait for the read: it returns before the release.
	set := make(chan struct{})
	go func() {
		c.SetIssuers(ca.cert, other.cert)
		close(set)
	}()
	select {
	case <-set:
	case <-time.After(10 * time.Second):
		t.Fatal("SetIssuers did not return while a CRL read was held: it waits on the reload")
	}
	release()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ReloadCRLs = %v, want nil once the signer is an issuer at commit", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("ReloadCRLs did not return after the held read was released")
	}
	if stillCurrent {
		t.Fatal("the set stayed current while a later file was read after a bad signature")
	}
	if !crlCurrentNow(c) {
		t.Fatal("the set is not current after the reload committed")
	}
	if revoked, err := c.IsRevoked(leaf); !revoked || err != nil {
		t.Fatalf("IsRevoked = (%v, %v), want the added signer's revocation", revoked, err)
	}
}
