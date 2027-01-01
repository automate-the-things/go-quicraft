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

package transport

import (
	"crypto/x509"
	"encoding/pem"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
)

// issuersLeaf returns a parsed leaf with the given serial signed by ca.
func issuersLeaf(t *testing.T, ca *reloadCA, serial int64) *x509.Certificate {
	t.Helper()
	certPEM, _ := ca.issue(t, newReloadKey(t), serial)
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatal("issued leaf is not PEM")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse leaf: %v", err)
	}
	return leaf
}

// issuersPool returns the certificate pool that holds ca alone.
func issuersPool(ca *reloadCA) *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	return pool
}

// TestReloadMTLS_RefusedReloadKeepsIssuers verifies that with revocation
// checking on, a refused reload onto another CA changes neither the TLS
// material nor the issuers the revocation checker resolves leaves against.
func TestReloadMTLS_RefusedReloadKeepsIssuers(t *testing.T) {
	const revokedSerial, goodSerial = 601, 602
	for _, tc := range []struct {
		name    string
		newKey  bool
		self    string
		peers   []string
		wantErr error
	}{
		{name: "node_identity_changed", newKey: true, wantErr: ErrNodeIdentityChanged},
		{
			name: "certificate_covers_a_peer", self: "192.0.2.1:7000", peers: []string{"localhost:7000"},
			wantErr: ErrSharedPeerCertificate,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caA, caB := newReloadCA(t, "a"), newReloadCA(t, "b")
			crl := filepath.Join(t.TempDir(), "a.crl")
			writeReloadCRL(t, crl, caA, 1, revokedSerial)
			key := newReloadKey(t)
			tr := newReloadTransport(t, mtlsFor(t, caA, key, 600, caA),
				&revocation.Config{Mode: revocation.ModeCRL, CRLPaths: []string{crl}})
			if err := tr.revocationChecker.ReloadCRLs(); err != nil {
				t.Fatalf("ReloadCRLs: %v", err)
			}
			revoked, good := issuersLeaf(t, caA, revokedSerial), issuersLeaf(t, caA, goodSerial)
			foreign := issuersLeaf(t, caB, 603)

			assertIssuersOfA := func(when string) {
				t.Helper()
				if got, err := tr.revocationChecker.IsRevoked(revoked); err != nil || !got {
					t.Fatalf("%s: IsRevoked(listed leaf of A) = %v, %v; want true, nil", when, got, err)
				}
				if got, err := tr.revocationChecker.IsRevoked(good); err != nil || got {
					t.Fatalf("%s: IsRevoked(unlisted leaf of A) = %v, %v; want false, nil", when, got, err)
				}
				if _, err := tr.revocationChecker.IsRevoked(foreign); !errors.Is(err, revocation.ErrNoIssuerCertificate) {
					t.Fatalf("%s: IsRevoked(leaf of B) error = %v, want ErrNoIssuerCertificate", when, err)
				}
				if _, err := tr.revocationChecker.IsRevokedEstablished(foreign); !errors.Is(err, revocation.ErrNoIssuerCertificate) {
					t.Fatalf("%s: IsRevokedEstablished(leaf of B) error = %v, want ErrNoIssuerCertificate", when, err)
				}
			}
			assertIssuersOfA("before the reload")

			before := tr.currentTLS()
			if tc.newKey {
				key = newReloadKey(t)
			}
			if err := tr.ReloadMTLS(mtlsFor(t, caB, key, 604, caB), tc.self, tc.peers); !errors.Is(err, tc.wantErr) {
				t.Fatalf("ReloadMTLS = %v, want %v", err, tc.wantErr)
			}

			if tr.currentTLS() != before {
				t.Fatal("a refused reload replaced the TLS material")
			}
			if !tr.currentTLS().server.ClientCAs.Equal(issuersPool(caA)) {
				t.Fatal("after a refused reload the CA pool is not the one of A")
			}
			assertIssuersOfA("after the refused reload")
		})
	}
}

// TestReloadMTLS_ConcurrentReloadsKeepIssuersWithPool runs two reloads onto
// different CAs at once and verifies after each round that the revocation
// checker's issuers belong to the CA pool in force. The CRLs of both CAs stay
// loaded, so an answer depends on the trusted issuer alone.
func TestReloadMTLS_ConcurrentReloadsKeepIssuersWithPool(t *testing.T) {
	const rounds = 1500
	caA, caB := newReloadCA(t, "a"), newReloadCA(t, "b")
	dir := t.TempDir()
	crlA, crlB := filepath.Join(dir, "a.crl"), filepath.Join(dir, "b.crl")
	writeReloadCRL(t, crlA, caA, 1)
	writeReloadCRL(t, crlB, caB, 1)
	key := newReloadKey(t)
	tr := newReloadTransport(t, mtlsFor(t, caA, key, 700, caA, caB),
		&revocation.Config{Mode: revocation.ModeCRL, CRLPaths: []string{crlA, crlB}})
	if err := tr.revocationChecker.ReloadCRLs(); err != nil {
		t.Fatalf("ReloadCRLs: %v", err)
	}

	materials := []*MTLSConfig{mtlsFor(t, caA, key, 701, caA), mtlsFor(t, caB, key, 702, caB)}
	pools := []*x509.CertPool{issuersPool(caA), issuersPool(caB)}
	leaves := []*x509.Certificate{issuersLeaf(t, caA, 703), issuersLeaf(t, caB, 704)}

	for round := 0; round < rounds; round++ {
		start := make(chan struct{})
		errs := make([]error, len(materials))
		var wg sync.WaitGroup
		for i := range materials {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = tr.ReloadMTLS(materials[i], "", nil)
			}()
		}
		close(start)
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatalf("round %d: ReloadMTLS: %v", round, err)
		}

		inForce := 0
		if !tr.currentTLS().server.ClientCAs.Equal(pools[0]) {
			inForce = 1
		}
		if !tr.currentTLS().server.ClientCAs.Equal(pools[inForce]) {
			t.Fatalf("round %d: the CA pool in force is neither of the two reloaded", round)
		}
		if revoked, err := tr.revocationChecker.IsRevoked(leaves[inForce]); err != nil || revoked {
			t.Fatalf("round %d: IsRevoked(leaf of the CA in force) = %v, %v; want false, nil", round, revoked, err)
		}
		if _, err := tr.revocationChecker.IsRevoked(leaves[1-inForce]); !errors.Is(err, revocation.ErrNoIssuerCertificate) {
			t.Fatalf("round %d: IsRevoked(leaf of the other CA) error = %v, want ErrNoIssuerCertificate", round, err)
		}
	}
}
