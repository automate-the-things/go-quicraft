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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/registry"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation"
)

// reloadCA is a throwaway issuing CA for the reload tests.
type reloadCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newReloadCA(t testing.TB, name string) *reloadCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Minute),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("CA cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	return &reloadCA{
		cert: cert,
		key:  key,
		pem:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func newReloadKey(t testing.TB) *ecdsa.PrivateKey {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("leaf key: %v", err)
	}
	return key
}

// issue signs a loopback leaf for key with the given serial; extraIPs widen
// its SANs.
func (ca *reloadCA) issue(t testing.TB, key *ecdsa.PrivateKey, serial int64, extraIPs ...net.IP) (certPEM, keyPEM []byte) {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  append([]net.IP{net.IPv4(127, 0, 0, 1)}, extraIPs...),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
}

// mtlsFor builds MTLSConfig material trusting the bundle of cas, with a leaf
// for key issued by signer.
func mtlsFor(t testing.TB, signer *reloadCA, key *ecdsa.PrivateKey, serial int64, cas ...*reloadCA) *MTLSConfig {
	t.Helper()
	certPEM, keyPEM := signer.issue(t, key, serial)
	var bundle []byte
	for _, ca := range cas {
		bundle = append(bundle, ca.pem...)
	}
	return &MTLSConfig{CACert: bundle, Cert: certPEM, Key: keyPEM}
}

// peerPair is the TLS pair of a peer that is not under test.
func peerPair(t testing.TB, mtls *MTLSConfig) *tlsPair {
	t.Helper()
	pair, err := buildMTLSTLS(mtls, nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS(peer): %v", err)
	}
	return pair
}

// newReloadTransport constructs, without starting, the transport under test.
func newReloadTransport(t testing.TB, mtls *MTLSConfig, rev *revocation.Config) *QUICTransport {
	t.Helper()
	tr, err := NewQUICTransport(Config{
		ListenAddress:    "127.0.0.1:0",
		DeploymentID:     42,
		MTLSConfig:       mtls,
		RevocationConfig: rev,
	}, newTestHandler(), registry.NewRegistry())
	if err != nil {
		t.Fatalf("NewQUICTransport: %v", err)
	}
	return tr
}

// handshake runs one QUIC handshake against a listener serving serverCfg,
// dialed with clientCfg (as the transport's dial path prepares it). It
// returns the leaf each side saw from the other, or the error that refused
// the connection on either side.
func handshake(t testing.TB, serverCfg, clientCfg *tls.Config) (serverLeaf, clientLeaf *x509.Certificate, err error) {
	t.Helper()
	ln, err := quic.ListenAddr("127.0.0.1:0", serverCfg, &quic.Config{HandshakeIdleTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	return dialListener(ln.Addr().String(), ln, clientCfg)
}

type acceptResult struct {
	conn *quic.Conn
	err  error
}

func dialListener(addr string, ln *quic.Listener, clientCfg *tls.Config) (serverLeaf, clientLeaf *x509.Certificate, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	accepted := make(chan acceptResult, 1)
	if ln != nil {
		go func() {
			c, aerr := ln.Accept(ctx)
			accepted <- acceptResult{conn: c, err: aerr}
		}()
	}
	cc := clientCfg.Clone()
	cc.ServerName = "127.0.0.1"
	conn, err := quic.DialAddr(ctx, addr, cc, &quic.Config{HandshakeIdleTimeout: 3 * time.Second})
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	state := conn.ConnectionState().TLS
	if state.Version != tls.VersionTLS13 || state.NegotiatedProtocol != tlsALPN {
		return nil, nil, errors.New("handshake did not negotiate TLS 1.3 with the quicraft ALPN")
	}
	serverLeaf = state.PeerCertificates[0]
	if ln == nil {
		return serverLeaf, nil, nil
	}
	select {
	case res := <-accepted:
		if res.err != nil {
			return nil, nil, res.err
		}
		defer func() { _ = res.conn.CloseWithError(0, "") }()
		return serverLeaf, res.conn.ConnectionState().TLS.PeerCertificates[0], nil
	case <-conn.Context().Done():
		// The server refused this client's certificate after the client
		// finished its half of the handshake.
		return nil, nil, context.Cause(conn.Context())
	}
}

// TestReloadMTLS_LeafReloadPresentsNewLeaf verifies that after a leaf reload
// the next handshake presents the new leaf in both roles, without a ticket
// from the earlier session resuming the old one.
func TestReloadMTLS_LeafReloadPresentsNewLeaf(t *testing.T) {
	ca := newReloadCA(t, "ca")
	key := newReloadKey(t)
	tr := newReloadTransport(t, mtlsFor(t, ca, key, 100, ca), nil)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 7, ca))
	listener := tr.listenerTLS()
	identity := tr.LocalNodeIdentity()

	got, _, err := handshake(t, listener, peer.client)
	if err != nil {
		t.Fatalf("handshake before reload: %v", err)
	}
	if got.SerialNumber.Int64() != 100 {
		t.Fatalf("before reload the server presented serial %d, want 100", got.SerialNumber.Int64())
	}

	if err := tr.ReloadMTLS(mtlsFor(t, ca, key, 101, ca), "", nil); err != nil {
		t.Fatalf("ReloadMTLS: %v", err)
	}
	if tr.LocalNodeIdentity() != identity {
		t.Fatal("a same-key reload changed the node identity")
	}

	// The same listener config and the same client session cache: the
	// listener's GetConfigForClient must hand out the new leaf, and the
	// earlier session must not resume the old one.
	got, _, err = handshake(t, listener, peer.client)
	if err != nil {
		t.Fatalf("inbound handshake after reload: %v", err)
	}
	if got.SerialNumber.Int64() != 101 {
		t.Fatalf("inbound: after reload the server presented serial %d, want 101", got.SerialNumber.Int64())
	}

	_, seen, err := handshake(t, peer.server, tr.currentTLS().client)
	if err != nil {
		t.Fatalf("outbound handshake after reload: %v", err)
	}
	if seen.SerialNumber.Int64() != 101 {
		t.Fatalf("outbound: after reload the client presented serial %d, want 101", seen.SerialNumber.Int64())
	}
}

// ticketSignalCache is the session cache of a test's stand-in client: it
// signals each session ticket the client stores.
type ticketSignalCache struct {
	tls.ClientSessionCache
	put chan struct{}
}

func (c *ticketSignalCache) Put(key string, cs *tls.ClientSessionState) {
	c.ClientSessionCache.Put(key, cs)
	if cs == nil {
		return
	}
	select {
	case c.put <- struct{}{}:
	default:
	}
}

// echoListener serves ln: for each accepted connection it waits for the
// handshake, reads one byte from the first stream, reports the connection's
// state and echoes the byte back. The echo is the dialer's proof that every
// message the server sent after its handshake, a session ticket included,
// has reached it, so the next dial offers that ticket if one was stored.
func echoListener(t *testing.T, ln *quic.Listener) <-chan quic.ConnectionState {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	states := make(chan quic.ConnectionState, 8)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept(ctx)
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = conn.CloseWithError(0, "") }()
				str, err := conn.AcceptStream(ctx)
				if err != nil {
					return
				}
				var b [1]byte
				if _, err := io.ReadFull(str, b[:]); err != nil {
					return
				}
				select {
				case <-conn.HandshakeComplete():
				case <-ctx.Done():
					return
				}
				select {
				case states <- conn.ConnectionState():
				case <-ctx.Done():
					return
				}
				_, _ = str.Write(b[:])
				select {
				case <-conn.Context().Done():
				case <-ctx.Done():
				}
			}()
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = ln.Close()
		wg.Wait()
	})
	return states
}

// listenEcho listens on loopback with serverCfg and qc (a default handshake
// timeout when nil) and serves the listener with echoListener.
func listenEcho(t *testing.T, serverCfg *tls.Config, qc *quic.Config) (string, <-chan quic.ConnectionState) {
	t.Helper()
	if qc == nil {
		qc = &quic.Config{HandshakeIdleTimeout: 3 * time.Second}
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", serverCfg, qc)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln.Addr().String(), echoListener(t, ln)
}

// quicDialer is quic.DialAddr or quic.DialAddrEarly.
type quicDialer func(context.Context, string, *tls.Config, *quic.Config) (*quic.Conn, error)

// echoDial dials an echoListener at addr with a clone of cc, writes one byte
// as soon as the connection allows it (as early data when dial is
// quic.DialAddrEarly and the client holds a ticket), reads it back, waits for
// the handshake, and returns the client's and the server's state.
func echoDial(t *testing.T, dial quicDialer, addr string, cc *tls.Config, qc *quic.Config, server <-chan quic.ConnectionState) (client, srv quic.ConnectionState) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cc = cc.Clone()
	cc.ServerName = "127.0.0.1"
	if qc == nil {
		qc = &quic.Config{HandshakeIdleTimeout: 3 * time.Second}
	}
	conn, err := dial(ctx, addr, cc, qc)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	str, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream to %s: %v", addr, err)
	}
	if _, err := str.Write([]byte{1}); err != nil {
		t.Fatalf("write to %s: %v", addr, err)
	}
	_ = str.SetReadDeadline(time.Now().Add(10 * time.Second))
	var b [1]byte
	if _, err := io.ReadFull(str, b[:]); err != nil {
		t.Fatalf("no echo from %s: %v", addr, err)
	}
	select {
	case <-conn.HandshakeComplete():
	case <-ctx.Done():
		t.Fatalf("the handshake with %s did not complete", addr)
	}
	select {
	case srv = <-server:
	case <-ctx.Done():
		t.Fatalf("the server at %s reported no connection", addr)
	}
	return conn.ConnectionState(), srv
}

// cachingClient is the stand-in for a dialer of the previous build: a clone
// of cfg that keeps a session cache, so every dial after the first offers the
// ticket the server sent.
func cachingClient(cfg *tls.Config) (*tls.Config, *ticketSignalCache) {
	cache := &ticketSignalCache{ClientSessionCache: tls.NewLRUClientSessionCache(8), put: make(chan struct{}, 1)}
	cc := cfg.Clone()
	cc.ClientSessionCache = cache
	return cc, cache
}

// ticketServer is the stand-in for an acceptor of the previous build: a clone
// of cfg that issues session tickets.
func ticketServer(cfg *tls.Config) *tls.Config {
	sc := cfg.Clone()
	sc.SessionTicketsDisabled = false
	// Seal tickets with sc's own keys. When a listener's GetConfigForClient
	// returns sc, crypto/tls otherwise takes the keys of the listener's base
	// config, which sends no tickets.
	sc.WrapSession = func(cs tls.ConnectionState, ss *tls.SessionState) ([]byte, error) {
		return sc.EncryptTicket(cs, ss)
	}
	sc.UnwrapSession = func(identity []byte, cs tls.ConnectionState) (*tls.SessionState, error) {
		return sc.DecryptTicket(identity, cs)
	}
	return sc
}

// wantStandInsResume is the control for every no-resumption test: the
// stand-in client receives a ticket from the stand-in server and resumes with
// it on its next dial. Without it a DidResume false against the production
// configs would show nothing.
func wantStandInsResume(t *testing.T, server, client *tls.Config) {
	t.Helper()
	addr, states := listenEcho(t, ticketServer(server), nil)
	cc, cache := cachingClient(client)
	echoDial(t, quic.DialAddr, addr, cc, nil, states)
	select {
	case <-cache.put:
	default:
		t.Fatal("control: the stand-in server sent no session ticket")
	}
	c, srv := echoDial(t, quic.DialAddr, addr, cc, nil, states)
	if !c.TLS.DidResume || !srv.TLS.DidResume {
		t.Fatalf("control: the stand-ins did not resume (client %v, server %v)", c.TLS.DidResume, srv.TLS.DidResume)
	}
}

// wantFullHandshake fails unless both sides of a connection ran a full
// handshake that verified the other's chain.
func wantFullHandshake(t *testing.T, what string, client, srv quic.ConnectionState) {
	t.Helper()
	if client.TLS.DidResume || srv.TLS.DidResume {
		t.Fatalf("%s: the session was resumed (client %v, server %v)", what, client.TLS.DidResume, srv.TLS.DidResume)
	}
	if len(client.TLS.VerifiedChains) == 0 || len(srv.TLS.VerifiedChains) == 0 {
		t.Fatalf("%s: a side verified no chain (client %d, server %d)", what, len(client.TLS.VerifiedChains), len(srv.TLS.VerifiedChains))
	}
}

// wantNoTicket fails if a session ticket reached cache.
func wantNoTicket(t *testing.T, cache *ticketSignalCache) {
	t.Helper()
	select {
	case <-cache.put:
		t.Fatal("the production listener sent a session ticket")
	default:
	}
}

// TestNoResumption_CacheKeepingClientGetsFullHandshake: a dialer that keeps a
// session cache, as a member of the previous build does, reconnects to the
// production listener and gets a full handshake every time; the listener
// sends it no ticket.
func TestNoResumption_CacheKeepingClientGetsFullHandshake(t *testing.T) {
	ca := newReloadCA(t, "ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 600, ca), nil)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 601, ca))
	wantStandInsResume(t, peer.server, peer.client)

	addr, states := listenEcho(t, tr.listenerTLS(), nil)
	cc, cache := cachingClient(peer.client)
	for i := 1; i <= 3; i++ {
		c, srv := echoDial(t, quic.DialAddr, addr, cc, nil, states)
		wantFullHandshake(t, fmt.Sprintf("dial %d", i), c, srv)
	}
	wantNoTicket(t, cache)
}

// TestNoResumption_ProductionClientIgnoresTickets: the production client
// reconnects to an acceptor that issues tickets, as a member of the previous
// build does, and gets a full handshake every time: it keeps no ticket.
func TestNoResumption_ProductionClientIgnoresTickets(t *testing.T) {
	ca := newReloadCA(t, "ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 610, ca), nil)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 611, ca))
	wantStandInsResume(t, peer.server, peer.client)

	addr, states := listenEcho(t, ticketServer(peer.server), nil)
	for i := 1; i <= 3; i++ {
		c, srv := echoDial(t, quic.DialAddr, addr, tr.currentTLS().client, nil, states)
		wantFullHandshake(t, fmt.Sprintf("dial %d", i), c, srv)
	}
}

// productionListen starts tr and returns the TLS and QUIC configurations
// that Start hands to its listener. tr is stopped when the test ends.
func productionListen(t *testing.T, tr *QUICTransport) (*tls.Config, *quic.Config) {
	t.Helper()
	var serverTLS *tls.Config
	var conf *quic.Config
	tr.listen = func(qt *quic.Transport, tc *tls.Config, qc *quic.Config) (*quic.Listener, error) {
		serverTLS, conf = tc, qc
		return qt.Listen(tc, qc)
	}
	if err := tr.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = tr.Stop() })
	if serverTLS == nil || conf == nil {
		t.Fatal("Start opened no listener with a TLS and a QUIC configuration")
	}
	return serverTLS, conf
}

// TestEarlyData_ListenerConfigLeavesItOff: the QUIC configuration that Start
// hands to the production listener does not allow early data.
func TestEarlyData_ListenerConfigLeavesItOff(t *testing.T) {
	ca := newReloadCA(t, "ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 620, ca), nil)
	if _, conf := productionListen(t, tr); conf.Allow0RTT {
		t.Fatal("the production listener's QUIC configuration sets Allow0RTT")
	}
}

// TestEarlyData_ListenerTakesNoneFromEarlyDialer: a client that keeps a
// session cache and dials early gets a full handshake and no early data from
// a listener with the production TLS and QUIC configurations, every time.
// The control shows that the same dial does send early data to a listener
// that issues tickets and allows it.
func TestEarlyData_ListenerTakesNoneFromEarlyDialer(t *testing.T) {
	ca := newReloadCA(t, "ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 630, ca), nil)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 631, ca))
	serverTLS, conf := productionListen(t, tr)

	early := conf.Clone()
	early.Allow0RTT = true
	addr, states := listenEcho(t, ticketServer(peer.server), early)
	cc, cache := cachingClient(peer.client)
	echoDial(t, quic.DialAddrEarly, addr, cc, nil, states)
	select {
	case <-cache.put:
	default:
		t.Fatal("control: the stand-in server sent no session ticket")
	}
	c, srv := echoDial(t, quic.DialAddrEarly, addr, cc, nil, states)
	if !c.Used0RTT || !srv.Used0RTT {
		t.Fatalf("control: the early dial used no early data (client %v, server %v)", c.Used0RTT, srv.Used0RTT)
	}

	addr, states = listenEcho(t, serverTLS, conf)
	cc, cache = cachingClient(peer.client)
	for i := 1; i <= 3; i++ {
		c, srv := echoDial(t, quic.DialAddrEarly, addr, cc, nil, states)
		if c.Used0RTT || srv.Used0RTT {
			t.Fatalf("dial %d: early data was used (client %v, server %v)", i, c.Used0RTT, srv.Used0RTT)
		}
		wantFullHandshake(t, fmt.Sprintf("dial %d", i), c, srv)
	}
	wantNoTicket(t, cache)
}

// TestReloadMTLS_NoResumptionBeforeOrAfterReload: a dialer that keeps a
// session cache gets a full handshake from the production listener before
// and after ReloadMTLS, so a session can never carry a chain or a leaf across
// a reload.
func TestReloadMTLS_NoResumptionBeforeOrAfterReload(t *testing.T) {
	ca := newReloadCA(t, "ca")
	key := newReloadKey(t)
	tr := newReloadTransport(t, mtlsFor(t, ca, key, 620, ca), nil)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 621, ca))
	wantStandInsResume(t, peer.server, peer.client)

	addr, states := listenEcho(t, tr.listenerTLS(), nil)
	cc, cache := cachingClient(peer.client)
	for i := 1; i <= 2; i++ {
		c, srv := echoDial(t, quic.DialAddr, addr, cc, nil, states)
		wantFullHandshake(t, fmt.Sprintf("dial %d before the reload", i), c, srv)
	}
	if err := tr.ReloadMTLS(mtlsFor(t, ca, key, 622, ca), "", nil); err != nil {
		t.Fatalf("ReloadMTLS: %v", err)
	}
	for i := 1; i <= 2; i++ {
		c, srv := echoDial(t, quic.DialAddr, addr, cc, nil, states)
		wantFullHandshake(t, fmt.Sprintf("dial %d after the reload", i), c, srv)
		if got := c.TLS.PeerCertificates[0].SerialNumber.Int64(); got != 622 {
			t.Fatalf("dial %d after the reload: the listener presented serial %d, want 622", i, got)
		}
	}
	wantNoTicket(t, cache)
}

// TestReloadMTLS_CAPoolReload verifies a CA-pool reload in both directions:
// once the old CA is dropped, a peer whose leaf only the old CA signed is
// refused inbound and outbound, and a peer signed by the new CA is accepted.
func TestReloadMTLS_CAPoolReload(t *testing.T) {
	oldCA := newReloadCA(t, "old")
	newCA := newReloadCA(t, "new")
	key := newReloadKey(t)
	tr := newReloadTransport(t, mtlsFor(t, oldCA, key, 200, oldCA), nil)
	listener := tr.listenerTLS()

	// Both peers trust both CAs, so only the transport under test decides.
	oldPeer := peerPair(t, mtlsFor(t, oldCA, newReloadKey(t), 201, oldCA, newCA))
	newPeer := peerPair(t, mtlsFor(t, newCA, newReloadKey(t), 202, oldCA, newCA))

	if _, _, err := handshake(t, listener, oldPeer.client); err != nil {
		t.Fatalf("old-CA peer refused before the reload: %v", err)
	}
	if _, _, err := handshake(t, listener, newPeer.client); err == nil {
		t.Fatal("new-CA peer accepted before the new CA was trusted")
	}

	// New pool only, leaf re-issued by the new CA on the same key.
	if err := tr.ReloadMTLS(mtlsFor(t, newCA, key, 203, newCA), "", nil); err != nil {
		t.Fatalf("ReloadMTLS: %v", err)
	}

	if _, _, err := handshake(t, listener, oldPeer.client); err == nil {
		t.Fatal("inbound: a peer signed only by the dropped CA was accepted")
	}
	if _, _, err := handshake(t, listener, newPeer.client); err != nil {
		t.Fatalf("inbound: new-CA peer refused after the reload: %v", err)
	}
	if _, _, err := handshake(t, oldPeer.server, tr.currentTLS().client); err == nil {
		t.Fatal("outbound: a server signed only by the dropped CA was accepted")
	}
	if _, _, err := handshake(t, newPeer.server, tr.currentTLS().client); err != nil {
		t.Fatalf("outbound: new-CA server refused after the reload: %v", err)
	}
}

// TestReloadMTLS_InvalidKeepsOld verifies that every refused reload returns
// a *MTLSReloadError naming its cause and leaves the material in force
// untouched.
func TestReloadMTLS_InvalidKeepsOld(t *testing.T) {
	ca := newReloadCA(t, "ca")
	key := newReloadKey(t)
	good := mtlsFor(t, ca, key, 300, ca)
	tr := newReloadTransport(t, good, nil)
	before := tr.currentTLS()

	otherKeyCert, otherKey := ca.issue(t, newReloadKey(t), 301)
	coveringCert, coveringKey := ca.issue(t, key, 303, net.IPv4(10, 9, 9, 2))
	sharedErr := &SharedPeerCertificateError{}

	tests := []struct {
		name  string
		mtls  *MTLSConfig
		peers []string
		want  error
	}{
		{"nil material", nil, nil, ErrMTLSConfigRequired},
		{"missing CA", &MTLSConfig{Cert: good.Cert, Key: good.Key}, nil, ErrIncompleteMTLSConfig},
		{"missing key", &MTLSConfig{CACert: good.CACert, Cert: good.Cert}, nil, ErrIncompleteMTLSConfig},
		{"garbage certificate", &MTLSConfig{CACert: good.CACert, Cert: []byte("junk"), Key: good.Key}, nil, ErrInvalidCertKeyPair},
		{"key does not match", &MTLSConfig{CACert: good.CACert, Cert: good.Cert, Key: otherKey}, nil, ErrInvalidCertKeyPair},
		{"empty CA pool", &MTLSConfig{CACert: []byte("no pem here"), Cert: good.Cert, Key: good.Key}, nil, ErrInvalidCACert},
		{"new keypair", &MTLSConfig{CACert: good.CACert, Cert: otherKeyCert, Key: otherKey}, nil, ErrNodeIdentityChanged},
		{"covers a peer", &MTLSConfig{CACert: good.CACert, Cert: coveringCert, Key: coveringKey},
			[]string{"10.9.9.2:63001"}, ErrSharedPeerCertificate},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tr.ReloadMTLS(tc.mtls, "10.9.9.1:63001", tc.peers)
			var reloadErr *MTLSReloadError
			if !errors.As(err, &reloadErr) || !errors.Is(err, ErrMTLSReload) {
				t.Fatalf("ReloadMTLS = %v, want a *MTLSReloadError", err)
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("ReloadMTLS = %v, want cause %v", err, tc.want)
			}
			if tr.currentTLS() != before {
				t.Fatal("a refused reload replaced the material in force")
			}
		})
	}
	if err := tr.ReloadMTLS(&MTLSConfig{CACert: good.CACert, Cert: coveringCert, Key: coveringKey},
		"10.9.9.1:63001", []string{"10.9.9.2:63001"}); !errors.As(err, &sharedErr) {
		t.Fatalf("covering reload = %v, want a *SharedPeerCertificateError inside", err)
	}

	// The old leaf is still what a handshake presents.
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 304, ca))
	got, _, err := handshake(t, tr.listenerTLS(), peer.client)
	if err != nil {
		t.Fatalf("handshake after refused reloads: %v", err)
	}
	if got.SerialNumber.Int64() != 300 {
		t.Fatalf("after refused reloads the server presented serial %d, want 300", got.SerialNumber.Int64())
	}
}

// TestReloadMTLS_RevocationIssuers verifies that with revocation enabled a
// reload is refused when the bundle holds no issuer, as at start, and
// accepted when it does.
func TestReloadMTLS_RevocationIssuers(t *testing.T) {
	oldCA := newReloadCA(t, "old")
	newCA := newReloadCA(t, "new")
	key := newReloadKey(t)
	rev := &revocation.Config{OCSPResponderURL: "http://ocsp.example.com"}
	tr := newReloadTransport(t, mtlsFor(t, oldCA, key, 400, oldCA), rev)

	leafOnly, _ := newCA.issue(t, newReloadKey(t), 401)
	bad := mtlsFor(t, newCA, key, 402, newCA)
	bad.CACert = leafOnly
	if err := tr.ReloadMTLS(bad, "", nil); !errors.Is(err, ErrCACertificateParse) {
		t.Fatalf("ReloadMTLS with an issuer-less bundle = %v, want ErrCACertificateParse", err)
	}
	if err := tr.ReloadMTLS(mtlsFor(t, newCA, key, 403, oldCA, newCA), "", nil); err != nil {
		t.Fatalf("ReloadMTLS with revocation enabled: %v", err)
	}
}

// TestReloadMTLS_ConcurrentWithHandshakes runs reloads against inbound and
// outbound handshakes. Under -race it proves the swap is safe; every
// handshake must succeed and present one of the two leaves.
func TestReloadMTLS_ConcurrentWithHandshakes(t *testing.T) {
	ca := newReloadCA(t, "ca")
	key := newReloadKey(t)
	materials := []*MTLSConfig{mtlsFor(t, ca, key, 500, ca), mtlsFor(t, ca, key, 501, ca)}
	tr := newReloadTransport(t, materials[0], nil)
	peer := peerPair(t, mtlsFor(t, ca, newReloadKey(t), 502, ca))

	ln, err := quic.ListenAddr("127.0.0.1:0", tr.listenerTLS(), &quic.Config{HandshakeIdleTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, aerr := ln.Accept(context.Background())
			if aerr != nil {
				return
			}
			_ = c.CloseWithError(0, "")
		}
	}()
	peerLn, err := quic.ListenAddr("127.0.0.1:0", peer.server, &quic.Config{HandshakeIdleTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("listen peer: %v", err)
	}
	defer func() { _ = peerLn.Close() }()
	go func() {
		for {
			c, aerr := peerLn.Accept(context.Background())
			if aerr != nil {
				return
			}
			_ = c.CloseWithError(0, "")
		}
	}()

	stop := make(chan struct{})
	var reloads sync.WaitGroup
	for r := 0; r < 2; r++ {
		reloads.Add(1)
		go func(r int) {
			defer reloads.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if rerr := tr.ReloadMTLS(materials[(i+r)%2], "", nil); rerr != nil {
					t.Errorf("ReloadMTLS: %v", rerr)
					return
				}
			}
		}(r)
	}

	var handshakes sync.WaitGroup
	for h := 0; h < 4; h++ {
		handshakes.Add(1)
		go func(h int) {
			defer handshakes.Done()
			for i := 0; i < 5; i++ {
				var (
					leaf *x509.Certificate
					herr error
				)
				if h%2 == 0 {
					leaf, _, herr = dialListener(ln.Addr().String(), nil, peer.client)
				} else {
					_, herr = quicDialOnly(peerLn.Addr().String(), tr.currentTLS().client)
					leaf = nil
				}
				if herr != nil {
					t.Errorf("handshake during reloads: %v", herr)
					return
				}
				if leaf != nil {
					if s := leaf.SerialNumber.Int64(); s != 500 && s != 501 {
						t.Errorf("handshake presented serial %d, want 500 or 501", s)
						return
					}
				}
			}
		}(h)
	}
	handshakes.Wait()
	close(stop)
	reloads.Wait()
}

// quicDialOnly dials addr with clientCfg and reports whether the client side
// of the handshake completed.
func quicDialOnly(addr string, clientCfg *tls.Config) (*x509.Certificate, error) {
	leaf, _, err := dialListener(addr, nil, clientCfg)
	return leaf, err
}
