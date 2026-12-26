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
	"crypto/x509"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

// TestPeerProof_HookPanicRefused pins that a panicking hook refuses the peer
// instead of ending the process, and that it gives back its slot: with one
// slot, the next exchange over the same verifier passes.
func TestPeerProof_HookPanicRefused(t *testing.T) {
	const bound = 15 * time.Second
	wantPanicked := func(t *testing.T, side string, err error, r PeerVerificationReason) {
		t.Helper()
		wantReason(t, side, err, r)
		if !strings.Contains(err.Error(), "panicked") {
			t.Fatalf("%s: error %q does not say the hook panicked", side, err)
		}
	}
	wantPass := func(t *testing.T, dial, accept exchangeSide) {
		t.Helper()
		if dialErr, acceptErr := runExchange(t, bound, dial, accept); dialErr != nil || acceptErr != nil {
			t.Fatalf("exchange after the panic: dialer %v, acceptor %v, want both to pass", dialErr, acceptErr)
		}
	}

	t.Run("verify on the acceptor", func(t *testing.T) {
		d, a := signingPair(t)
		var calls atomic.Int32
		v := boundPeerVerifier(hookFunc{
			prove: a.Prove,
			verify: func(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error {
				if calls.Add(1) == 1 {
					panic("test hook: verify")
				}
				return a.Verify(ctx, chain, binding, proof)
			},
		}, 1)
		_, acceptErr := runExchange(t, bound, hooked(d, true), hooked(v, false))
		wantPanicked(t, "acceptor", acceptErr, PeerVerificationHookRefused)
		wantPass(t, hooked(d, true), hooked(v, false))
	})

	t.Run("prove on the dialer", func(t *testing.T) {
		d, a := signingPair(t)
		var calls atomic.Int32
		v := boundPeerVerifier(hookFunc{
			prove: func(ctx context.Context, binding []byte) ([]byte, error) {
				if calls.Add(1) == 1 {
					panic("test hook: prove")
				}
				return d.Prove(ctx, binding)
			},
			verify: d.Verify,
		}, 1)
		dialErr, _ := runExchange(t, bound, hooked(v, true), hooked(a, false))
		wantPanicked(t, "dialer", dialErr, PeerVerificationProveFailed)
		wantPass(t, hooked(v, true), hooked(a, false))
	})
}

// TestPeerProofInputs_NoChainRefused pins what the hooks are given: no exchange
// starts over a completed handshake without a verified chain, and the chain
// handed out is leaf first and a copy of the one the connection holds.
func TestPeerProofInputs_NoChainRefused(t *testing.T) {
	pair, err := buildMTLSTLS(testMTLSConfig(t), nil)
	if err != nil {
		t.Fatalf("buildMTLSTLS: %v", err)
	}
	ln, err := quic.ListenAddr("127.0.0.1:0", pair.server, &quic.Config{HandshakeIdleTimeout: peerProofTestDeadline})
	if err != nil {
		t.Fatalf("quic.ListenAddr: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	state, _ := peerProofConnStates(t, ln, pair.client.Clone())

	for _, tc := range []struct {
		name   string
		chains [][]*x509.Certificate
	}{
		{"nil", nil},
		{"no chains", [][]*x509.Certificate{}},
		{"one empty chain", [][]*x509.Certificate{{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := state
			st.VerifiedChains = tc.chains
			bindings, chain, err := peerProofInputs(st)
			if !errors.Is(err, errPeerProofNoChain) {
				t.Fatalf("err = %v, want errPeerProofNoChain", err)
			}
			if chain != nil || bindings != (peerProofBindings{}) {
				t.Fatal("a refused state returned values")
			}
		})
	}

	t.Run("the chain is a leaf-first copy", func(t *testing.T) {
		leaf, issuer := &x509.Certificate{Raw: []byte("leaf")}, &x509.Certificate{Raw: []byte("issuer")}
		st := state
		st.VerifiedChains = [][]*x509.Certificate{{leaf, issuer}}
		_, chain, err := peerProofInputs(st)
		if err != nil {
			t.Fatalf("peerProofInputs: %v", err)
		}
		if len(chain) != 2 || chain[0] != leaf || chain[1] != issuer {
			t.Fatalf("chain of %d certificates, want the leaf and then its issuer", len(chain))
		}
		chain[0], chain[1] = nil, nil
		if held := st.VerifiedChains[0]; held[0] != leaf || held[1] != issuer {
			t.Fatal("changing the returned chain changed the connection state")
		}
	})
}
