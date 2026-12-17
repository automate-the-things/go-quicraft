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
	"strconv"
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
// judged: peers that dial while that load is still reading get no verdict
// until it completes; then the server refuses the revoked peer by the
// loaded CRL and admits an unrevoked control peer.
func TestStart_PeerConnectingDuringFirstCRLLoadIsJudgedByIt(t *testing.T) {
	const (
		revokedSerial = 711
		controlSerial = 712
	)
	ca := newReloadCA(t, "a")
	crlPath := filepath.Join(t.TempDir(), "a.crl")
	if err := syscall.Mkfifo(crlPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	addr := freeUDPAddr(t)
	verdicts := make(chan string, 16)
	tr, err := NewQUICTransport(Config{
		ListenAddress: addr,
		DeploymentID:  42,
		MTLSConfig:    mtlsFor(t, ca, newReloadKey(t), 710, ca),
		RevocationConfig: &revocation.Config{
			Mode:          revocation.ModeCRL,
			CRLPaths:      []string{crlPath},
			AllowSoftFail: true,
			OnCertRevoked: func(serial string) {
				select {
				case verdicts <- serial:
				default:
				}
			},
		},
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}

	started := make(chan error, 1)
	go func() { started <- tr.Start() }()

	// Opening the FIFO for writing returns only once Start has opened it
	// for reading; the read then blocks until every writer closes. From
	// here until the release below, the first load is in progress.
	writer := openFIFOWriter(t, crlPath, started)

	type dialResult struct {
		conn *quic.Conn
		err  error
	}
	dial := func(mtls *MTLSConfig) <-chan dialResult {
		peer := newReloadTransport(t, mtls, nil)
		if err := peer.Start(); err != nil {
			t.Fatalf("peer Start: %v", err)
		}
		t.Cleanup(func() { _ = peer.Stop() })
		out := make(chan dialResult, 1)
		go func() {
			conn, err := peer.getConnection(addr, "")
			out <- dialResult{conn, err}
		}()
		return out
	}
	revokedDial := dial(mtlsFor(t, ca, newReloadKey(t), revokedSerial, ca))
	controlDial := dial(mtlsFor(t, ca, newReloadKey(t), controlSerial, ca))

	// Both dials are in flight while the load is blocked. A handshake
	// that completes, or a dial that gives up, before the load does
	// proves nothing about the order of load and listener.
	select {
	case res := <-revokedDial:
		t.Fatalf("revoked peer's dial returned during the first CRL load: %v", res.err)
	case res := <-controlDial:
		t.Fatalf("control peer's dial returned during the first CRL load: %v", res.err)
	case <-time.After(500 * time.Millisecond):
	}
	select {
	case v := <-verdicts:
		t.Fatalf("a revocation verdict (%s) was given during the first CRL load", v)
	default:
	}

	writeReloadCRL(t, crlPath, ca, 1, revokedSerial)
	if err := writer.Close(); err != nil {
		t.Fatalf("close FIFO writer: %v", err)
	}
	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = tr.Stop() })
	// Later reloads read a regular file, not the pipe.
	if err := os.Remove(crlPath); err != nil {
		t.Fatalf("remove: %v", err)
	}
	writeReloadCRL(t, crlPath, ca, 1, revokedSerial)

	// The server judged the revoked peer by the loaded CRL.
	revokedHex := strconv.FormatInt(revokedSerial, 16)
	select {
	case v := <-verdicts:
		if v != revokedHex {
			t.Fatalf("server revocation verdict for serial %s, want %s", v, revokedHex)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the server never judged the revoked peer revoked")
	}
	select {
	case res := <-revokedDial:
		if res.err == nil && !closedWithin(res.conn, 3*time.Second) {
			t.Fatal("a revoked peer that connected during the first CRL load kept its session")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("revoked peer's dial never returned")
	}

	// The control peer, absent from the CRL, is admitted and kept.
	select {
	case res := <-controlDial:
		if res.err != nil {
			t.Fatalf("unrevoked control peer refused: %v", res.err)
		}
		if closedWithin(res.conn, 500*time.Millisecond) {
			t.Fatal("unrevoked control peer's session was closed")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("control peer's dial never returned")
	}
	select {
	case v := <-verdicts:
		t.Fatalf("unexpected revocation verdict for serial %s", v)
	default:
	}
}

// openFIFOWriter opens the FIFO at path for writing, which returns once a
// reader has opened it. It fails the test if Start returns first or the
// reader never comes.
func openFIFOWriter(t *testing.T, path string, started <-chan error) *os.File {
	t.Helper()
	opened := make(chan *os.File, 1)
	failed := make(chan error, 1)
	go func() {
		f, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			failed <- err
			return
		}
		opened <- f
	}()
	select {
	case f := <-opened:
		t.Cleanup(func() { _ = f.Close() })
		return f
	case err := <-failed:
		t.Fatalf("open FIFO for writing: %v", err)
	case err := <-started:
		t.Fatalf("Start returned before reading the CRL: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Start never opened the CRL for reading")
	}
	return nil
}
