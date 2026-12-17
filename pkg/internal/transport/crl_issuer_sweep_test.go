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
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
)

// dialCoveragePeer starts a peer whose leaf signer issued and returns tr's
// outbound session to it.
func dialCoveragePeer(t *testing.T, tr *QUICTransport, signer *reloadCA, serial int64, bundle ...*reloadCA) *quic.Conn {
	t.Helper()
	peer := newReloadTransport(t, mtlsFor(t, signer, newReloadKey(t), serial, bundle...), nil)
	if err := peer.Start(); err != nil {
		t.Fatalf("peer Start: %v", err)
	}
	t.Cleanup(func() { _ = peer.Stop() })
	conn, err := tr.getConnection(peer.Addr().String(), "")
	if err != nil {
		t.Fatalf("getConnection to the serial %d peer: %v", serial, err)
	}
	return conn
}

// TestRevokeCheck_ClosesSessionWithoutIssuerCRL pins what the periodic
// revocation sweep does with a live session once no loaded CRL is signed by
// its issuer. The sweep treats ErrNoCRLForIssuer as inadmissible, as it does
// every checker error: under enforcement the session closes with
// QUICErrRevoked at the next sweep, while a session whose issuer still has a
// CRL stays. Under AllowSoftFail both sessions stay.
func TestRevokeCheck_ClosesSessionWithoutIssuerCRL(t *testing.T) {
	for _, softFail := range []bool{false, true} {
		name := "enforcing"
		if softFail {
			name = "soft_fail"
		}
		t.Run(name, func(t *testing.T) {
			caA, caB := newReloadCA(t, "a"), newReloadCA(t, "b")
			dir := t.TempDir()
			aCRL, bCRL := filepath.Join(dir, "a.crl"), filepath.Join(dir, "b.crl")
			writeReloadCRL(t, aCRL, caA, 1)
			writeReloadCRL(t, bCRL, caB, 1)
			rev := &revocation.Config{
				Mode:          revocation.ModeCRL,
				CRLPaths:      []string{aCRL, bCRL},
				AllowSoftFail: softFail,
			}
			tr := newReloadTransport(t, mtlsFor(t, caA, newReloadKey(t), 600, caA, caB), rev)
			if err := tr.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(func() { _ = tr.Stop() })

			connA := dialCoveragePeer(t, tr, caA, 601, caA, caB)
			connB := dialCoveragePeer(t, tr, caB, 602, caA, caB)

			// B's CRL file now holds a second CRL signed by A, so no loaded
			// CRL is signed by B.
			writeReloadCRL(t, bCRL, caA, 2)
			if err := tr.revocationChecker.ReloadCRLs(); err != nil {
				t.Fatalf("ReloadCRLs: %v", err)
			}
			tr.revokeCheckConnections()

			if closedWithin(connA, 200*time.Millisecond) {
				t.Fatal("the sweep closed the session whose issuer has a loaded CRL")
			}
			if softFail {
				if closedWithin(connB, 200*time.Millisecond) {
					t.Fatal("soft-fail: the sweep closed the session whose issuer has no loaded CRL")
				}
				return
			}
			if !closedWithin(connB, 2*time.Second) {
				t.Fatal("enforcing: the session whose issuer has no loaded CRL stayed open")
			}
			var appErr *quic.ApplicationError
			if cause := context.Cause(connB.Context()); !errors.As(cause, &appErr) || appErr.ErrorCode != QUICErrRevoked {
				t.Fatalf("close cause = %v, want application error %d", cause, QUICErrRevoked)
			}
		})
	}
}
