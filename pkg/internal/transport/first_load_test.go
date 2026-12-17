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

package transport

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
)

// freeUDPAddr returns a loopback UDP address that was free a moment ago.
func freeUDPAddr(t *testing.T) string {
	t.Helper()
	pc, err := (&net.ListenConfig{}).ListenPacket(context.Background(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	addr := pc.LocalAddr().String()
	if err := pc.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return addr
}

// TestStart_PeerConnectingDuringFirstCRLLoadIsJudgedByIt pins that the
// transport's first CRL load is complete before any inbound handshake is
// judged: a revoked peer that connects while that load is still reading is
// refused once the load completes.
func TestStart_PeerConnectingDuringFirstCRLLoadIsJudgedByIt(t *testing.T) {
	const revokedSerial = 711
	ca := newReloadCA(t, "a")
	crlPath := filepath.Join(t.TempDir(), "a.crl")
	if err := syscall.Mkfifo(crlPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	addr := freeUDPAddr(t)
	tr, err := NewQUICTransport(Config{
		ListenAddress: addr,
		DeploymentID:  42,
		MTLSConfig:    mtlsFor(t, ca, newReloadKey(t), 710, ca),
		RevocationConfig: &revocation.Config{
			Mode:          revocation.ModeCRL,
			CRLPaths:      []string{crlPath},
			AllowSoftFail: true,
		},
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}

	started := make(chan error, 1)
	go func() { started <- tr.Start() }()

	peer := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), revokedSerial, ca), nil)
	if err := peer.Start(); err != nil {
		t.Fatalf("peer Start: %v", err)
	}
	t.Cleanup(func() { _ = peer.Stop() })

	type dialResult struct {
		conn *quic.Conn
		err  error
	}
	dialed := make(chan dialResult, 1)
	go func() {
		conn, err := peer.getConnection(addr, "")
		dialed <- dialResult{conn, err}
	}()

	// Give the peer time to connect while the first load is still reading.
	var res dialResult
	gotEarly := false
	select {
	case res = <-dialed:
		gotEarly = true
	case <-time.After(time.Second):
	}

	writeReloadCRL(t, crlPath, ca, 1, revokedSerial)
	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = tr.Stop() })
	// Later reloads read a regular file, not the pipe.
	if err := os.Remove(crlPath); err != nil {
		t.Fatalf("remove: %v", err)
	}
	writeReloadCRL(t, crlPath, ca, 1, revokedSerial)

	if !gotEarly {
		res = <-dialed
	}
	if res.err != nil {
		return
	}
	if !closedWithin(res.conn, 3*time.Second) {
		t.Fatal("a revoked peer that connected during the first CRL load kept its session")
	}
}
