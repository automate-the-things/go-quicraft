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
	"bytes"
	"context"
	"crypto/tls"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"golang.org/x/crypto/cryptobyte"
)

// curveListener is a QUIC listener whose server role offers its own curve
// list, built from buildMTLSTLS so everything but the groups is what the
// transport really runs: TLS 1.3 floor, mutual authentication, ALPN pinned.
type curveListener struct {
	ln     *quic.Listener
	client *tls.Config
	states chan tls.ConnectionState
}

// acceptAndHold accepts every connection of ln, calls accepted (if not nil)
// with it, and keeps it open until its client closes it or the test ends. The
// server must not close first: quic.DialAddr waits for the completed handshake
// and for the end of the connection in one select, so a close that arrives
// early can fail a dial whose handshake succeeded. When the test ends, ln and
// the connections left on it are closed and every goroutine is waited for.
func acceptAndHold(tb testing.TB, ln *quic.Listener, accepted func(*quic.Conn)) {
	tb.Helper()
	ended := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			// A closed listener still hands out the connections in its queue
			// before it returns an error, so none is left open.
			conn, err := ln.Accept(context.Background())
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { _ = conn.CloseWithError(0, "") }()
				if accepted != nil {
					accepted(conn)
				}
				select {
				case <-conn.Context().Done():
				case <-ended:
				}
			}()
		}
	}()
	tb.Cleanup(func() {
		_ = ln.Close()
		close(ended)
		wg.Wait()
	})
}

// listenWithCurves starts a QUIC listener offering serverCurves and returns
// it with a client config, from the same mTLS material, offering
// clientCurves. Every accepted connection's server-side TLS state is sent on
// states once its handshake completes; the connection then stays open until
// the client closes it or the test ends.
func listenWithCurves(tb testing.TB, clientCurves, serverCurves []tls.CurveID) *curveListener {
	tb.Helper()

	pair, err := buildMTLSTLS(testMTLSConfig(tb), nil)
	if err != nil {
		tb.Fatalf("buildMTLSTLS: %v", err)
	}
	serverCfg := pair.server.Clone()
	serverCfg.CurvePreferences = serverCurves
	clientCfg := pair.client.Clone()
	clientCfg.CurvePreferences = clientCurves

	ln, err := quic.ListenAddr("127.0.0.1:0", serverCfg, &quic.Config{
		HandshakeIdleTimeout: handshakeDeadline,
	})
	if err != nil {
		tb.Fatalf("quic.ListenAddr: %v", err)
	}
	cl := &curveListener{ln: ln, client: clientCfg, states: make(chan tls.ConnectionState, 1)}
	acceptAndHold(tb, ln, func(conn *quic.Conn) {
		// The client may close first, which ends the connection before
		// the handshake completes here; that is not a state to report.
		select {
		case <-conn.HandshakeComplete():
		case <-conn.Context().Done():
			return
		}
		select {
		case cl.states <- conn.ConnectionState().TLS:
		default:
		}
	})
	return cl
}

// dial completes one QUIC handshake against the listener and returns the
// open connection; the caller closes it.
func (cl *curveListener) dial(ctx context.Context) (*quic.Conn, error) {
	return quic.DialAddr(ctx, cl.ln.Addr().String(), cl.client, &quic.Config{
		HandshakeIdleTimeout: handshakeDeadline,
	})
}

// TestHandshakeCurves_QUIC checks the group each cross-build pairing negotiates over QUIC; wantHRR marks pairings needing a HelloRetryRequest.
func TestHandshakeCurves_QUIC(t *testing.T) {
	for _, tc := range []struct {
		name           string
		client, server []tls.CurveID
		want           tls.CurveID
		wantHRR        bool
	}{
		{"this build dials itself", handshakeCurves(), handshakeCurves(), selfCurve, false},
		{"this build dials the other", handshakeCurves(), otherBuildCurves, crossBuildCurve,
			handshakeCurves()[0] != crossBuildCurve},
		{"the other build dials this", otherBuildCurves, handshakeCurves(), crossBuildCurve,
			otherBuildCurves[0] != crossBuildCurve},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := listenWithCurves(t, tc.client, tc.server)
			ctx, cancel := context.WithTimeout(context.Background(), handshakeDeadline)
			defer cancel()
			conn, err := cl.dial(ctx)
			if err != nil {
				t.Fatalf("handshake client=%v server=%v: %v", tc.client, tc.server, err)
			}
			// Held open until the server reports: the client finishes its
			// handshake first, and closing at once can end the connection
			// before the server has read the client's Finished.
			defer func() { _ = conn.CloseWithError(0, "") }()
			client := conn.ConnectionState().TLS
			var server tls.ConnectionState
			select {
			case server = <-cl.states:
			case <-ctx.Done():
				t.Fatal("server never completed the handshake")
			}
			for _, side := range []struct {
				role  string
				state tls.ConnectionState
			}{{"client", client}, {"server", server}} {
				if side.state.CurveID != tc.want {
					t.Errorf("%s negotiated %v, want %v", side.role, side.state.CurveID, tc.want)
				}
				if side.state.HelloRetryRequest != tc.wantHRR {
					t.Errorf("%s HelloRetryRequest=%v, want %v",
						side.role, side.state.HelloRetryRequest, tc.wantHRR)
				}
			}
		})
	}
}

// clientKeyShares returns the key shares, by group, of the ClientHello a QUIC
// handshake under cfg opens with.
func clientKeyShares(t *testing.T, cfg *tls.Config) map[tls.CurveID][]byte {
	t.Helper()
	conn := tls.QUICClient(&tls.QUICConfig{TLSConfig: cfg})
	defer func() { _ = conn.Close() }()
	conn.SetTransportParameters(nil)
	if err := conn.Start(t.Context()); err != nil {
		t.Fatalf("start handshake: %v", err)
	}
	var hello []byte
	for ev := conn.NextEvent(); ev.Kind != tls.QUICNoEvent; ev = conn.NextEvent() {
		if ev.Kind == tls.QUICWriteData {
			hello = append(hello, ev.Data...)
		}
	}

	const extKeyShare = 51
	in := cryptobyte.String(hello)
	var body, session, suites, compression, extensions cryptobyte.String
	if !in.Skip(1) || !in.ReadUint24LengthPrefixed(&body) ||
		!body.Skip(2+32) || // legacy_version, random
		!body.ReadUint8LengthPrefixed(&session) ||
		!body.ReadUint16LengthPrefixed(&suites) ||
		!body.ReadUint8LengthPrefixed(&compression) ||
		!body.ReadUint16LengthPrefixed(&extensions) {
		t.Fatalf("malformed ClientHello: %x", hello)
	}
	shares := make(map[tls.CurveID][]byte)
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
			var group uint16
			var share cryptobyte.String
			if !list.ReadUint16(&group) || !list.ReadUint16LengthPrefixed(&share) {
				t.Fatal("malformed key share entry")
			}
			shares[tls.CurveID(group)] = share
		}
	}
	return shares
}

// TestClientKeySharesFresh_QUIC checks that two connections of one client
// configuration offer the same groups but never the same key share. The first
// and the last 32 bytes are compared apart, so a hybrid share that renews only
// one of its two halves fails too.
func TestClientKeySharesFresh_QUIC(t *testing.T) {
	pair, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	cfg := pair.client.Clone()
	cfg.ServerName = "127.0.0.1" // quic-go fills it from the dialed address
	first, second := clientKeyShares(t, cfg), clientKeyShares(t, cfg)
	if len(first) == 0 || len(first) != len(second) {
		t.Fatalf("the handshakes sent %d and %d key shares, want the same number and at least one",
			len(first), len(second))
	}
	const part = 32
	for group, a := range first {
		b := second[group]
		if len(a) < part || len(a) != len(b) {
			t.Fatalf("%v: key shares of %d and %d bytes, want equal lengths of at least %d",
				group, len(a), len(b), part)
		}
		if bytes.Equal(a[:part], b[:part]) || bytes.Equal(a[len(a)-part:], b[len(b)-part:]) {
			t.Errorf("%v: two connections sent the same key share material", group)
		}
	}
}

// BenchmarkQUICHandshake measures one full mutually-authenticated QUIC
// handshake with this build's curve list on both sides: the cost a key
// exchange group adds to every connection the transport opens.
func BenchmarkQUICHandshake(b *testing.B) {
	cl := listenWithCurves(b, handshakeCurves(), handshakeCurves())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	b.ReportAllocs()
	for b.Loop() {
		conn, err := cl.dial(ctx)
		if err != nil {
			b.Fatalf("dial: %v", err)
		}
		_ = conn.CloseWithError(0, "")
	}
}
