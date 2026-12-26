// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package transport

import (
	"errors"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

// losingDialInbound returns the inbound connections tr tracks.
func losingDialInbound(tr *QUICTransport) map[*quic.Conn]bool {
	conns := map[*quic.Conn]bool{}
	tr.inboundConns.Range(func(k, _ any) bool {
		conns[k.(*quic.Conn)] = true
		return true
	})
	return conns
}

// TestDialAndPool_LosingDialClosesItsOwnConn checks a dial that finds a live
// connection already pooled for its target: it closes the connection it made,
// with QUICErrDuplicateDial, and leaves the pooled one open. The caller gets
// the pooled connection only when that one reached the peer it asked for.
func TestDialAndPool_LosingDialClosesItsOwnConn(t *testing.T) {
	const otherPeer = "another-peer"
	for _, tc := range []struct {
		name       string
		pooledPeer string // when set, the identity recorded for the pooled connection
	}{
		{name: "the pooled connection reached the wanted peer"},
		{name: "the pooled connection reached another peer", pooledPeer: otherPeer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t1, t2, _, _, cleanup := transportPair(t, 42)
			defer cleanup()
			target := t2.Addr().String()

			pooled, err := t1.dialForTest(target)
			if err != nil {
				t.Fatalf("first dial: %v", err)
			}
			want := peerNodeIdentity(pooled)
			if want == "" {
				t.Fatal("fixture: the peer presented no node identity")
			}
			var before map[*quic.Conn]bool
			pollUntil(t, 10*time.Second, 5*time.Millisecond,
				"the remote side never tracked the first connection", func() bool {
					before = losingDialInbound(t2)
					return len(before) == 1
				})
			if tc.pooledPeer != "" {
				t1.connMu.Lock()
				t1.connPeer[pooled] = tc.pooledPeer
				t1.connMu.Unlock()
			}

			// dialAndPool takes connMu once its handshake is done. Holding it
			// keeps the second connection open until the remote side tracks
			// it, so its close cannot be missed.
			type dialResult struct {
				conn *quic.Conn
				err  error
			}
			dialed := make(chan dialResult, 1)
			var loser *quic.Conn
			func() {
				t1.connMu.Lock()
				defer t1.connMu.Unlock()
				go func() {
					conn, report, err := t1.dialAndPool(target, want)
					report()
					dialed <- dialResult{conn, err}
				}()
				pollUntil(t, 10*time.Second, time.Millisecond,
					"the remote side never tracked the second connection", func() bool {
						for conn := range losingDialInbound(t2) {
							if !before[conn] {
								loser = conn
							}
						}
						return loser != nil
					})
			}()
			var got *quic.Conn
			select {
			case res := <-dialed:
				got, err = res.conn, res.err
			case <-time.After(10 * time.Second):
				t.Fatal("the second dial did not return within 10s")
			}
			if tc.pooledPeer == "" {
				if err != nil || got != pooled {
					t.Fatalf("second dial = (%p, %v), want the pooled connection %p", got, err, pooled)
				}
			} else {
				var refused *DialIdentityError
				if !errors.As(err, &refused) {
					t.Fatalf("second dial = %v, want a DialIdentityError", err)
				}
				if refused.Presented != tc.pooledPeer {
					t.Fatalf("DialIdentityError.Presented = %q, want %q", refused.Presented, tc.pooledPeer)
				}
				if got != nil {
					t.Fatal("second dial returned a connection together with its error")
				}
			}

			wantRemoteClose(t, loser, QUICErrDuplicateDial, "duplicate dial: reusing cached connection")
			if err := pooled.Context().Err(); err != nil {
				t.Fatalf("the pooled connection ended with the losing dial: %v", err)
			}
		})
	}
}
