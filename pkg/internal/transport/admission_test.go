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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// admissionTestDeadline bounds each wait of the admission tests.
const admissionTestDeadline = 30 * time.Second

var errTestNotAdmitted = errors.New("test check: not admitted")

// testAdmission is an admission check a test can change while the transport
// runs. It records every address it is asked about.
type testAdmission struct {
	refuse atomic.Bool
	mu     sync.Mutex
	act    func() // run before the answer when set
	asked  []net.Addr
}

func (a *testAdmission) AdmitConnection(remote net.Addr) error {
	a.mu.Lock()
	a.asked = append(a.asked, remote)
	act := a.act
	a.mu.Unlock()
	if act != nil {
		act()
	}
	if a.refuse.Load() {
		return errTestNotAdmitted
	}
	return nil
}

func (a *testAdmission) setAct(act func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.act = act
}

func (a *testAdmission) addrs() []net.Addr {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]net.Addr(nil), a.asked...)
}

// withAdmission sets check as the transport's admission check.
func withAdmission(check *testAdmission) func(*Config) {
	return func(c *Config) { c.AdmissionCheck = check }
}

// requireRefusedDial dials target and fails unless the listener refused the
// connection.
func requireRefusedDial(t *testing.T, from *QUICTransport, target string) {
	t.Helper()
	_, err := from.dialForTest(target)
	var te *quic.TransportError
	if !errors.As(err, &te) || te.ErrorCode != quic.ConnectionRefused {
		t.Fatalf("dial = %v, want CONNECTION_REFUSED", err)
	}
	if isRememberedDialRefusal(err) {
		t.Fatalf("%v is remembered as a peer refusal, want the next send to dial again", err)
	}
}

// startCountingServer starts a transport with check as its admission check.
// The counter it returns goes up each time a TLS handshake on its listener
// asks for the TLS configuration.
func startCountingServer(t *testing.T, mtls *MTLSConfig, handler MessageHandler, check *testAdmission) (*QUICTransport, *atomic.Int32) {
	t.Helper()
	server, err := NewQUICTransport(Config{
		ListenAddress:  "127.0.0.1:0",
		DeploymentID:   42,
		MTLSConfig:     mtls,
		DialTimeout:    testDialTimeout,
		AdmissionCheck: check,
	}, handler, registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	handshakes := new(atomic.Int32)
	server.listen = func(qt *quic.Transport, tlsConf *tls.Config, conf *quic.Config) (*quic.Listener, error) {
		counted := tlsConf.Clone()
		counted.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			handshakes.Add(1)
			if tlsConf.GetConfigForClient == nil {
				return nil, nil
			}
			return tlsConf.GetConfigForClient(hello)
		}
		return qt.Listen(counted, conf)
	}
	if err := server.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = server.Stop() })
	return server, handshakes
}

// TestAdmission_RefusedAddressGetsNoHandshake: the server's TLS
// configuration is never asked for a refused address, and is asked once the
// same address is admitted.
func TestAdmission_RefusedAddressGetsNoHandshake(t *testing.T) {
	mtls := testMTLSConfig(t)
	check := &testAdmission{}
	check.refuse.Store(true)
	server, handshakes := startCountingServer(t, mtls, newTestHandler(), check)
	client := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())

	target := server.Addr().String()
	requireRefusedDial(t, client, target)
	if got := handshakes.Load(); got != 0 {
		t.Fatalf("the TLS configuration was asked %d times for a refused address, want 0", got)
	}
	if len(check.addrs()) == 0 {
		t.Fatal("the check was never asked")
	}

	check.refuse.Store(false)
	if _, err := client.dialForTest(target); err != nil {
		t.Fatalf("dial once admitted: %v", err)
	}
	if handshakes.Load() == 0 {
		t.Fatal("the TLS configuration was not asked for an admitted address")
	}
}

// TestAdmission_RefusalKeepsEstablishedConnection: refusing one client leaves
// the connection another client already has to the same listener open, and
// that client's next message arrives over it. The check refuses every address
// by then, so a client that lost its connection could not dial a new one.
func TestAdmission_RefusalKeepsEstablishedConnection(t *testing.T) {
	mtls := testMTLSConfig(t)
	check := &testAdmission{}
	handler := newTestHandler()
	server, handshakes := startCountingServer(t, mtls, handler, check)
	target := server.Addr().String()

	reg := registry.NewRegistry()
	reg.Register(1, 2, target)
	established := newStartedTransport(t, mtls, reg, newTestHandler())
	refused := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())
	exchange := func(term uint64) {
		t.Helper()
		established.Send([]proto.Message{{Type: proto.Replicate, ShardID: 1, From: 1, To: 2, Term: term}})
		handler.waitBatch(t, admissionTestDeadline)
		batches := handler.getBatches()
		last := batches[len(batches)-1].Requests
		if len(last) != 1 || last[0].Term != term {
			t.Fatalf("the server received %+v, want the one message of term %d", last, term)
		}
	}

	exchange(1)
	conn := established.pooledConnForTest(target)
	if conn == nil {
		t.Fatal("the client holds no connection after its first message arrived")
	}
	before := handshakes.Load()
	if before == 0 {
		t.Fatal("the established connection's handshake was not counted")
	}

	check.refuse.Store(true)
	requireRefusedDial(t, refused, target)

	exchange(2)
	if got := established.pooledConnForTest(target); got != conn {
		t.Fatal("the client replaced its connection after another client was refused")
	}
	if err := conn.Context().Err(); err != nil {
		t.Fatalf("the established connection ended: %v", context.Cause(conn.Context()))
	}
	if got := handshakes.Load(); got != before {
		t.Fatalf("the listener ran %d handshakes, want the %d from before the refusal", got, before)
	}
}

// TestAdmission_AdmittedPeersExchangeMessages: with an admitting check on
// both sides messages pass in both directions, and each check is given the
// other transport's address and nothing else.
//
// Both transports dial at once, and one message sent then may be lost: when a
// batch arrives while the own outbound was dialed before the peer's epoch was
// known, evictStaleOutboundOnRecv takes that outbound out of the pool and
// closes its streams. Frames already written still arrive, but a batch that
// holds a stream and is not written yet fails its write and is dropped, as
// sendFrame documents; Raft sends it again. The test does the same: each side
// sends until the other one has received a message.
func TestAdmission_AdmittedPeersExchangeMessages(t *testing.T) {
	mtls := testMTLSConfig(t)
	var checks [2]*testAdmission
	var regs [2]*registry.Registry
	var handlers [2]*testHandler
	var trs [2]*QUICTransport
	for i := range trs {
		checks[i], regs[i], handlers[i] = &testAdmission{}, registry.NewRegistry(), newTestHandler()
		trs[i] = newStartedTransport(t, mtls, regs[i], handlers[i], withAdmission(checks[i]))
	}
	const attempts = 30
	var sendErrs [2]error
	var wg sync.WaitGroup
	for i := range trs {
		self, peer := uint64(i+1), uint64(2-i)
		regs[i].Register(1, peer, trs[1-i].Addr().String())
		msgs := []proto.Message{{Type: proto.Replicate, ShardID: 1, From: self, To: peer, Term: 1}}
		wg.Go(func() {
			sendErrs[i] = sendUntilDelivered(trs[i], handlers[1-i], msgs, attempts, admissionTestDeadline/attempts)
		})
	}
	wg.Wait()
	for i := range trs {
		if err := sendErrs[1-i]; err != nil {
			t.Fatalf("transport %d received no message: %v", i+1, err)
		}
		for _, batch := range handlers[i].getBatches() {
			for _, msg := range batch.Requests {
				if want := uint64(2 - i); msg.From != want {
					t.Fatalf("transport %d received a message from %d, want %d", i+1, msg.From, want)
				}
			}
		}
		asked := checks[i].addrs()
		if len(asked) == 0 {
			t.Fatalf("transport %d received a message its check was never asked about", i+1)
		}
		want := trs[1-i].Addr().String()
		for _, remote := range asked {
			if _, ok := remote.(*net.UDPAddr); !ok || remote.String() != want {
				t.Fatalf("transport %d: check asked about %T %v, want the dialer's UDP address %s", i+1, remote, remote, want)
			}
		}
	}
}

// TestAdmission_AbnormalExitRefuses: a check that panics or calls
// runtime.Goexit refuses the connection it was asked about and logs one line
// however often it does so, and the listener still admits the next one.
func TestAdmission_AbnormalExitRefuses(t *testing.T) {
	for name, exit := range map[string]func(){
		"panic":  func() { panic("admission check panicked") },
		"Goexit": runtime.Goexit,
	} {
		t.Run(name, func(t *testing.T) {
			logged := installHostileRecords(t, "transport: admission check ended abnormally", func() {})
			mtls := testMTLSConfig(t)
			check := &testAdmission{}
			check.setAct(exit)
			server := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler(), withAdmission(check))
			client := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())

			target := server.Addr().String()
			for range 3 {
				requireRefusedDial(t, client, target)
			}
			awaitCount(t, logged, 1, "the abnormal exit was never logged")
			// The diagnostics run in order, so every line submitted before
			// this one has been counted when it runs.
			flushed := make(chan struct{})
			supervise.LogContained(func() { close(flushed) })
			waitForChan(t, flushed, admissionTestDeadline, "the diagnostics queue never drained")
			if got := logged.Load(); got != 1 {
				t.Fatalf("%d log lines for repeated abnormal exits, want 1", got)
			}

			check.setAct(nil)
			if _, err := client.dialForTest(target); err != nil {
				t.Fatalf("dial after the check recovered: %v", err)
			}
		})
	}
}

// TestAdmission_ConnContextOnlyWithACheck: a transport without a check gives
// quic-go no callback.
func TestAdmission_ConnContextOnlyWithACheck(t *testing.T) {
	mtls := testMTLSConfig(t)
	plain := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler())
	if plain.quicTr.ConnContext != nil {
		t.Fatal("ConnContext is set without an admission check")
	}
	checked := newStartedTransport(t, mtls, registry.NewRegistry(), newTestHandler(), withAdmission(&testAdmission{}))
	if checked.quicTr.ConnContext == nil {
		t.Fatal("ConnContext is nil with an admission check")
	}
}
