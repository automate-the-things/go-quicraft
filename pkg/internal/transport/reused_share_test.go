// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package transport

import (
	"bufio"
	"bytes"
	"context"
	"crypto/fips140"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"testing/cryptotest"
	"time"

	"github.com/quic-go/quic-go"
	"golang.org/x/crypto/cryptobyte"
)

const (
	// reusedSharePeerEnv makes TestUpdatingRFCs_ReusedShareHandshakes run as
	// the peer that the variable describes.
	reusedSharePeerEnv = "QUICRAFT_TEST_REUSED_SHARE_PEER"
	// reusedSharePeerDone is what the peer prints once it has completed the
	// handshake and verified the certificate of the other side.
	reusedSharePeerDone = "handshake complete"
	// reusedShareTimeout bounds one connection, the start of the peer included.
	reusedShareTimeout = time.Minute
)

// reusedSharePeer describes a peer that reuses its key share. The peer is a
// child process, one for each connection. All of them take their randomness
// from one seed, so they make the same key share, and this process keeps the
// randomness that production has.
type reusedSharePeer struct {
	Addr  string // the listener to dial; empty for a peer that listens
	Group tls.CurveID
	CA    []byte
	Cert  []byte
	Key   []byte
}

// run completes one handshake as the peer and holds the connection until the
// parent closes the standard input.
func (p reusedSharePeer) run(t *testing.T) {
	// First of all, so that no goroutine has used the source before.
	cryptotest.SetGlobalRandom(t, 1)
	pair := peerPair(t, &MTLSConfig{CACert: p.CA, Cert: p.Cert, Key: p.Key})
	pair.client.CurvePreferences = []tls.CurveID{p.Group}
	pair.server.CurvePreferences = []tls.CurveID{p.Group}
	ctx, cancel := context.WithTimeout(t.Context(), reusedShareTimeout)
	defer cancel()
	quicCfg := &quic.Config{HandshakeIdleTimeout: handshakeDeadline}

	var conn *quic.Conn
	var err error
	if p.Addr != "" {
		conn, err = quic.DialAddr(ctx, p.Addr, pair.client, quicCfg)
	} else {
		ln, listenErr := quic.ListenAddr("127.0.0.1:0", pair.server, quicCfg)
		if listenErr != nil {
			t.Fatalf("peer: listen: %v", listenErr)
		}
		defer func() { _ = ln.Close() }()
		fmt.Println(ln.Addr())
		conn, err = ln.Accept(ctx)
	}
	if err != nil {
		t.Fatalf("peer: connect: %v", err)
	}
	defer func() { _ = conn.CloseWithError(0, "") }()
	wantReusedShareHandshake(t, conn, p.Group)
	fmt.Println(reusedSharePeerDone)
	_, _ = io.Copy(io.Discard, os.Stdin)
}

// wantReusedShareHandshake fails unless the handshake of conn completes in
// full, with group, and with a certificate of the other side that is verified.
func wantReusedShareHandshake(t *testing.T, conn *quic.Conn, group tls.CurveID) {
	t.Helper()
	select {
	case <-conn.HandshakeComplete():
	case <-conn.Context().Done():
		t.Fatalf("the connection ended before its handshake: %v", context.Cause(conn.Context()))
	}
	state := conn.ConnectionState().TLS
	if !state.HandshakeComplete || state.DidResume || len(state.VerifiedChains) == 0 {
		t.Fatalf("complete = %v, resumed = %v, %d verified chains; want a full handshake with a verified peer",
			state.HandshakeComplete, state.DidResume, len(state.VerifiedChains))
	}
	if state.CurveID != group || state.HelloRetryRequest {
		t.Fatalf("group %v, HelloRetryRequest = %v; want %v in one round trip", state.CurveID, state.HelloRetryRequest, group)
	}
}

// reusedShareProcess is a running peer.
type reusedShareProcess struct {
	cmd    *exec.Cmd
	cancel context.CancelFunc
	stdin  io.Closer
	stdout *bufio.Reader
	stderr bytes.Buffer
}

// start runs the peer in a child process. The caller ends it with finish.
func (p reusedSharePeer) start(t *testing.T) *reusedShareProcess {
	t.Helper()
	spec, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("describe the peer: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), reusedShareTimeout)
	proc := &reusedShareProcess{cancel: cancel}
	proc.cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestUpdatingRFCs_ReusedShareHandshakes$")
	proc.cmd.Env = append(os.Environ(), reusedSharePeerEnv+"="+string(spec))
	proc.cmd.Stderr = &proc.stderr
	stdin, inErr := proc.cmd.StdinPipe()
	stdout, outErr := proc.cmd.StdoutPipe()
	if err := errors.Join(inErr, outErr); err != nil {
		cancel()
		t.Fatalf("connect to the peer: %v", err)
	}
	proc.stdin, proc.stdout = stdin, bufio.NewReader(stdout)
	if err := proc.cmd.Start(); err != nil {
		cancel()
		t.Fatalf("start the peer: %v", err)
	}
	return proc
}

// line returns the next line the peer prints.
func (p *reusedShareProcess) line(t *testing.T) string {
	t.Helper()
	line, err := p.stdout.ReadString('\n')
	if err != nil {
		t.Fatalf("the peer printed %q and ended: %v", line, err)
	}
	return line[:len(line)-1]
}

// wantDone waits until the peer has completed its side of the handshake.
func (p *reusedShareProcess) wantDone(t *testing.T) {
	t.Helper()
	if line := p.line(t); line != reusedSharePeerDone {
		t.Fatalf("the peer printed %q, want %q", line, reusedSharePeerDone)
	}
}

// finish lets the peer end and fails the test if the peer has failed.
func (p *reusedShareProcess) finish(t *testing.T) {
	t.Helper()
	defer p.cancel()
	_ = p.stdin.Close()
	rest, _ := io.ReadAll(p.stdout)
	if err := p.cmd.Wait(); err != nil {
		t.Errorf("the peer failed: %v\n%s%s", err, rest, p.stderr.Bytes())
	}
}

// wireTap relays the datagrams of one QUIC connection and keeps a copy of each.
type wireTap struct {
	front net.PacketConn // the client talks to this end
	back  *net.UDPConn   // and the server to this one

	mu       sync.Mutex
	client   net.Addr
	toServer [][]byte
	toClient [][]byte
}

// newWireTap starts a relay to server.
func newWireTap(t *testing.T, server string) *wireTap {
	t.Helper()
	addr, err := net.ResolveUDPAddr("udp", server)
	if err != nil {
		t.Fatalf("resolve %q: %v", server, err)
	}
	w := &wireTap{}
	if w.back, err = net.DialUDP("udp", nil, addr); err != nil {
		t.Fatalf("relay to %s: %v", server, err)
	}
	var lc net.ListenConfig
	if w.front, err = lc.ListenPacket(t.Context(), "udp", "127.0.0.1:0"); err != nil {
		_ = w.back.Close()
		t.Fatalf("relay: %v", err)
	}
	var wg sync.WaitGroup
	// A read fails for good only when the relay is closed: an ICMP error from
	// a side that has gone away is reported once.
	relay := func(read func([]byte) (int, error), write func([]byte)) {
		buf := make([]byte, 65536)
		for {
			n, err := read(buf)
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if err == nil {
				write(bytes.Clone(buf[:n]))
			}
		}
	}
	wg.Go(func() {
		relay(func(buf []byte) (int, error) {
			n, from, err := w.front.ReadFrom(buf)
			if err == nil {
				w.mu.Lock()
				w.client = from
				w.mu.Unlock()
			}
			return n, err
		}, func(datagram []byte) {
			w.mu.Lock()
			w.toServer = append(w.toServer, datagram)
			w.mu.Unlock()
			_, _ = w.back.Write(datagram)
		})
	})
	wg.Go(func() {
		relay(w.back.Read, func(datagram []byte) {
			w.mu.Lock()
			w.toClient = append(w.toClient, datagram)
			client := w.client
			w.mu.Unlock()
			_, _ = w.front.WriteTo(datagram, client)
		})
	})
	t.Cleanup(func() {
		_ = w.front.Close()
		_ = w.back.Close()
		wg.Wait()
	})
	return w
}

// shares returns the key shares for group that crossed the relay. It reads them
// from the Initial packets, whose keys follow from the first connection ID the
// client has chosen (RFC 9001 §5.2).
func (w *wireTap) shares(t *testing.T, group tls.CurveID) (client, server []byte) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.toServer) == 0 || len(w.toServer[0]) < 6 {
		t.Fatal("no Initial packet crossed the relay")
	}
	rest := w.toServer[0][5:] // after the first byte and the version
	dcid := takeBytes(t, &rest, uint64(takeBytes(t, &rest, 1)[0]))
	hello := func(label string, datagrams [][]byte) []byte {
		var keys initialKeys
		// quic-go may choose an ID that is shorter than the 14 bytes that
		// GODEBUG=fips140=only asks of an HKDF key.
		fips140.WithoutEnforcement(func() { keys = newInitialKeys(t, dcid, label) })
		said := &initialAnswer{chunks: make(map[int][]byte)}
		for _, datagram := range datagrams {
			said.addDatagram(t, keys, bytes.Clone(datagram))
		}
		message := said.message()
		if message == nil {
			t.Fatalf("%s: no whole TLS message crossed the relay", label)
		}
		return message
	}
	client = clientHelloShare(t, hello("client in", w.toServer), group)
	chosen, server := serverKeyShare(t, hello("server in", w.toClient))
	if chosen != group {
		t.Fatalf("the ServerHello has a share of %v, want %v", chosen, group)
	}
	return client, server
}

// clientHelloShare returns the key share for group of a ClientHello.
func clientHelloShare(t *testing.T, hello []byte, group tls.CurveID) []byte {
	t.Helper()
	const typeClientHello, extKeyShare = 1, 51
	in := cryptobyte.String(hello)
	var kind uint8
	var body, skipped, extensions cryptobyte.String
	if !in.ReadUint8(&kind) || kind != typeClientHello ||
		!in.ReadUint24LengthPrefixed(&body) ||
		!body.Skip(2+32) || // legacy_version, random
		!body.ReadUint8LengthPrefixed(&skipped) || // session ID
		!body.ReadUint16LengthPrefixed(&skipped) || // cipher suites
		!body.ReadUint8LengthPrefixed(&skipped) || // compression
		!body.ReadUint16LengthPrefixed(&extensions) {
		t.Fatalf("not a ClientHello: %x", hello)
	}
	for !extensions.Empty() {
		var id uint16
		var data, list cryptobyte.String
		if !extensions.ReadUint16(&id) || !extensions.ReadUint16LengthPrefixed(&data) {
			t.Fatal("malformed ClientHello extension")
		}
		if id != extKeyShare {
			continue
		}
		if !data.ReadUint16LengthPrefixed(&list) {
			t.Fatal("malformed key_share extension")
		}
		for !list.Empty() {
			var of uint16
			var share cryptobyte.String
			if !list.ReadUint16(&of) || !list.ReadUint16LengthPrefixed(&share) {
				t.Fatal("malformed key share entry")
			}
			if tls.CurveID(of) == group {
				return share
			}
		}
	}
	t.Fatalf("the ClientHello has no share of %v", group)
	return nil
}

// ecdhShare returns the group and the part of a share that belong to ECDH. They
// are the group and the share themselves unless the group is a hybrid.
func ecdhShare(t *testing.T, group tls.CurveID, share []byte) (tls.CurveID, []byte) {
	t.Helper()
	const x25519Size, p256Size = 32, 65
	if len(share) < x25519Size || group == tls.SecP256r1MLKEM768 && len(share) < p256Size {
		t.Fatalf("a share of %v with %d bytes", group, len(share))
	}
	switch group {
	case tls.X25519MLKEM768: // the ECDH share comes last
		return tls.X25519, share[len(share)-x25519Size:]
	case tls.SecP256r1MLKEM768: // the ECDH share comes first
		return tls.CurveP256, share[:p256Size]
	default:
		return group, share
	}
}

// TestUpdatingRFCs_ReusedShareHandshakes checks for the production listener and
// for the production dial that two handshakes complete, with both certificates
// verified, with a peer that sends the same key share twice (RFC 9846 §4.3.8).
// The shares are read from the wire, and those of the production side differ.
//
// The groups are the hybrid this build prefers and the ECDH group in it, the two
// a dial sends a share for. A server's hybrid share holds an ML-KEM ciphertext
// for the key of the client. The production client renews that key, so of a
// hybrid share a server can reuse the ECDH part only.
func TestUpdatingRFCs_ReusedShareHandshakes(t *testing.T) {
	if spec := os.Getenv(reusedSharePeerEnv); spec != "" {
		var peer reusedSharePeer
		if err := json.Unmarshal([]byte(spec), &peer); err != nil {
			t.Fatalf("peer: %v", err)
		}
		peer.run(t)
		return
	}

	ca := newReloadCA(t, "updating-rfcs-ca")
	tr := newReloadTransport(t, mtlsFor(t, ca, newReloadKey(t), 2, ca), nil)
	productionListen(t, tr)
	peerMTLS := mtlsFor(t, ca, newReloadKey(t), 3, ca)
	peer := reusedSharePeer{CA: peerMTLS.CACert, Cert: peerMTLS.Cert, Key: peerMTLS.Key}

	// Each of these runs one connection with the peer and returns its relay.
	toListener := func(t *testing.T, peer reusedSharePeer) *wireTap {
		tap := newWireTap(t, tr.Addr().String())
		peer.Addr = tap.front.LocalAddr().String()
		proc := peer.start(t)
		defer proc.finish(t)
		proc.wantDone(t)
		var conn *quic.Conn
		pollUntil(t, 10*time.Second, 5*time.Millisecond, "the listener did not accept the peer", func() bool {
			for c := range losingDialInbound(tr) {
				if c.RemoteAddr().String() == tap.back.LocalAddr().String() {
					conn = c
				}
			}
			return conn != nil
		})
		wantReusedShareHandshake(t, conn, peer.Group)
		return tap
	}
	fromClient := func(t *testing.T, peer reusedSharePeer) *wireTap {
		proc := peer.start(t)
		defer proc.finish(t)
		tap := newWireTap(t, proc.line(t))
		conn, err := tr.dialForTest(tap.front.LocalAddr().String())
		if err != nil {
			t.Fatalf("dial the peer: %v", err)
		}
		defer func() { _ = conn.CloseWithError(0, "") }()
		wantReusedShareHandshake(t, conn, peer.Group)
		proc.wantDone(t)
		return tap
	}

	hybrid := handshakeCurves()[0]
	classical, _ := ecdhShare(t, hybrid, make([]byte, 65))
	for _, peer.Group = range []tls.CurveID{hybrid, classical} {
		t.Run("listener/"+peer.Group.String(), func(t *testing.T) {
			reused, fresh := toListener(t, peer).shares(t, peer.Group)
			reusedAgain, freshAgain := toListener(t, peer).shares(t, peer.Group)
			if !bytes.Equal(reused, reusedAgain) {
				t.Error("setup: the peer sent two different client shares")
			}
			wantFreshShare(t, fresh, freshAgain)
		})
		t.Run("client/"+peer.Group.String(), func(t *testing.T) {
			fresh, reused := fromClient(t, peer).shares(t, peer.Group)
			freshAgain, reusedAgain := fromClient(t, peer).shares(t, peer.Group)
			_, reused = ecdhShare(t, peer.Group, reused)
			_, reusedAgain = ecdhShare(t, peer.Group, reusedAgain)
			if !bytes.Equal(reused, reusedAgain) {
				t.Error("setup: the peer sent two different server shares")
			}
			wantFreshShare(t, fresh, freshAgain)
		})
	}
}

// wantFreshShare fails if the production side sent any part of a share twice.
// The first and the last 32 bytes are compared apart, because a hybrid share
// that renews only one of its two parts differs as a whole.
func wantFreshShare(t *testing.T, a, b []byte) {
	t.Helper()
	const part = 32
	if len(a) < part || len(a) != len(b) {
		t.Fatalf("production shares of %d and %d bytes", len(a), len(b))
	}
	if bytes.Equal(a[:part], b[:part]) || bytes.Equal(a[len(a)-part:], b[len(b)-part:]) {
		t.Error("the production side sent the same key share material on two connections")
	}
}
