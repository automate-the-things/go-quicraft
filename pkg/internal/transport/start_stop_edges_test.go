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
	"errors"
	"net"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
)

// errListenRefused is what the listen function of these tests returns.
var errListenRefused = errors.New("listen refused by the test")

// refuseListen is a listen function that opens no listener.
func refuseListen(*quic.Transport, *tls.Config, *quic.Config) (*quic.Listener, error) {
	return nil, errListenRefused
}

// newEdgeTransport returns a transport for addr that is not started. With
// crl it checks revocation by a CRL file.
func newEdgeTransport(t *testing.T, addr string, crl bool) *QUICTransport {
	t.Helper()
	cfg := Config{ListenAddress: addr, DeploymentID: 42}
	if crl {
		ca := newReloadCA(t, "edge")
		path := filepath.Join(t.TempDir(), "edge.crl")
		writeReloadCRL(t, path, ca, 1, 811)
		cfg.MTLSConfig = mtlsFor(t, ca, newReloadKey(t), 810, ca)
		cfg.RevocationConfig = &revocation.Config{Mode: revocation.ModeCRL, CRLPaths: []string{path}}
	} else {
		cfg.MTLSConfig = testMTLSConfig(t)
	}
	tr, err := NewQUICTransport(cfg, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	return tr
}

// crlReloadLoops returns the headers' IDs of the goroutines that run a
// revocation checker's reload loop.
func crlReloadLoops() map[string]bool {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	for n == len(buf) {
		buf = make([]byte, 2*len(buf))
		n = runtime.Stack(buf, true)
	}
	ids := make(map[string]bool)
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, "revocation.(*Checker).reloadLoop") {
			id, _, _ := strings.Cut(g, " [")
			ids[id] = true
		}
	}
	return ids
}

// stopsWithNil calls Stop twice and checks that each call returns nil within
// the bound of stopWithin.
func stopsWithNil(t *testing.T, tr *QUICTransport) {
	t.Helper()
	for _, call := range []string{"first", "second"} {
		done := make(chan error, 1)
		go func() { done <- tr.Stop() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s Stop = %v, want nil", call, err)
			}
		case <-time.After(chunkWriteErrorBound):
			t.Fatalf("%s Stop did not return within %v", call, chunkWriteErrorBound)
		}
	}
}

// TestStart_ListenErrorReleasesSocketAndChecker checks that a Start whose QUIC
// listener fails returns that error, leaves the UDP address free and ends the
// revocation checker's reload goroutine, without a Stop.
func TestStart_ListenErrorReleasesSocketAndChecker(t *testing.T) {
	addr := freeUDPAddr(t)
	tr := newEdgeTransport(t, addr, true)
	t.Cleanup(func() { _ = tr.Stop() })

	before := crlReloadLoops()
	var loop string
	tr.listen = func(qt *quic.Transport, tlsConf *tls.Config, conf *quic.Config) (*quic.Listener, error) {
		pollUntil(t, 10*time.Second, 5*time.Millisecond, "the checker's reload loop did not run when listen was called", func() bool {
			for id := range crlReloadLoops() {
				if !before[id] {
					loop = id
					return true
				}
			}
			return false
		})
		return refuseListen(qt, tlsConf, conf)
	}

	if err := tr.Start(); !errors.Is(err, errListenRefused) {
		t.Fatalf("Start = %v, want %v", err, errListenRefused)
	}
	pc, err := (&net.ListenConfig{}).ListenPacket(context.Background(), "udp", addr)
	if err != nil {
		t.Fatalf("bind %s after the failed Start: %v", addr, err)
	}
	if err := pc.Close(); err != nil {
		t.Errorf("close: %v", err)
	}
	pollUntil(t, 10*time.Second, 5*time.Millisecond, "the checker's reload loop still runs after the failed Start", func() bool {
		return !crlReloadLoops()[loop]
	})
}

// TestStop_WithoutRunningTransport checks that Stop returns nil, also when it
// is called again, on a transport that was never started and on one whose
// Start failed at the UDP socket or at the QUIC listener.
func TestStop_WithoutRunningTransport(t *testing.T) {
	cases := []struct {
		name string
		// fail makes Start of a transport fail; nil leaves it unstarted.
		fail func(t *testing.T, tr *QUICTransport) (want error)
	}{
		{name: "never started"},
		{name: "address in use", fail: func(t *testing.T, tr *QUICTransport) error {
			pc, err := (&net.ListenConfig{}).ListenPacket(context.Background(), "udp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("ListenPacket: %v", err)
			}
			t.Cleanup(func() { _ = pc.Close() })
			tr.cfg.ListenAddress = pc.LocalAddr().String()
			return errAddrInUse
		}},
		{name: "listen error", fail: func(_ *testing.T, tr *QUICTransport) error {
			tr.listen = refuseListen
			return errListenRefused
		}},
	}
	for _, tc := range cases {
		for _, crl := range []bool{false, true} {
			name := tc.name
			if crl {
				name += " with CRL"
			}
			t.Run(name, func(t *testing.T) {
				tr := newEdgeTransport(t, "127.0.0.1:0", crl)
				if tc.fail != nil {
					want := tc.fail(t, tr)
					if err := tr.Start(); !errors.Is(err, want) {
						t.Fatalf("Start = %v, want %v", err, want)
					}
				}
				stopsWithNil(t, tr)
			})
		}
	}
}
