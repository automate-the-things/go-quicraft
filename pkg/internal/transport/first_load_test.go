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
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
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
	writeReloadCRL(t, crlPath, ca, 1, revokedSerial)
	// The first read of the CRL file is held until the test releases it;
	// later reloads read the file at once.
	reading := make(chan struct{})
	release := make(chan struct{})
	var firstRead sync.Once
	readCRL := func(path string) ([]byte, error) {
		firstRead.Do(func() {
			close(reading)
			<-release
		})
		return os.ReadFile(path)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			close(release)
		}
	})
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
			ReadCRLFile:   readCRL,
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
	// The listen call is observed through the transport's hook, not by
	// reading the listener field that Start writes.
	var listened atomic.Bool
	tr.listen = func(qt *quic.Transport, tlsConf *tls.Config, conf *quic.Config) (*quic.Listener, error) {
		listened.Store(true)
		return qt.Listen(tlsConf, conf)
	}

	started := make(chan error, 1)
	go func() { started <- tr.Start() }()

	// From here until the release below, the first load is in progress.
	select {
	case <-reading:
	case err := <-started:
		t.Fatalf("Start returned before reading the CRL: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Start never read the CRL")
	}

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

	// Both dials are in flight while the load is blocked, and no
	// listener is open to take their handshakes: the listen call comes
	// after the load, which waits on the release below.
	if listened.Load() {
		t.Fatal("the QUIC listener was open while the first CRL load was blocked")
	}
	select {
	case res := <-revokedDial:
		t.Fatalf("revoked peer's dial returned during the first CRL load: %v", res.err)
	case res := <-controlDial:
		t.Fatalf("control peer's dial returned during the first CRL load: %v", res.err)
	default:
	}
	select {
	case v := <-verdicts:
		t.Fatalf("a revocation verdict (%s) was given during the first CRL load", v)
	default:
	}

	released = true
	close(release)
	if err := <-started; err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = tr.Stop() })
	if !listened.Load() {
		t.Fatal("Start returned without calling listen")
	}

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
