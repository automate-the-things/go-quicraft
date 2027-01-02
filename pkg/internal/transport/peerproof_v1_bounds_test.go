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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

// sizedProver is a hook whose proof is size zero bytes and that accepts any
// proof. verified is the length of the last proof Verify got, or -1.
type sizedProver struct {
	size     int
	verified atomic.Int64
}

func newSizedProver(size int) *sizedProver {
	p := &sizedProver{size: size}
	p.verified.Store(-1)
	return p
}

func (p *sizedProver) Prove(context.Context, []byte) ([]byte, error) {
	if p.size == 0 {
		return nil, nil
	}
	return make([]byte, p.size), nil
}

func (p *sizedProver) Verify(_ context.Context, _ []*x509.Certificate, _, proof []byte) error {
	p.verified.Store(int64(len(proof)))
	return nil
}

// TestPeerProof_OwnProofSizeBounds checks each end of the first version with a
// Prove hook whose proof is empty or one byte too long: that end reports its
// own hook's failure, and the other end is refused and verifies nothing. The
// largest allowed proof passes both ways.
func TestPeerProof_OwnProofSizeBounds(t *testing.T) {
	t.Run("largest", func(t *testing.T) {
		d, a := newSizedProver(MaxPeerProofSize), newSizedProver(MaxPeerProofSize)
		dErr, aErr := runExchange(t, 10*time.Second, hooked(d, true), hooked(a, false))
		if dErr != nil || aErr != nil {
			t.Fatalf("dialer %v, acceptor %v, want both to pass", dErr, aErr)
		}
		if d.verified.Load() != MaxPeerProofSize || a.verified.Load() != MaxPeerProofSize {
			t.Fatalf("proof lengths verified: dialer %d, acceptor %d, want %d", d.verified.Load(), a.verified.Load(), MaxPeerProofSize)
		}
	})
	for _, size := range []int{0, MaxPeerProofSize + 1} {
		for _, dialer := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/%d bytes", sideName(dialer), size), func(t *testing.T) {
				bad, good := newSizedProver(size), newSizedProver(64)
				var badErr, goodErr error
				if dialer {
					badErr, goodErr = runExchange(t, 10*time.Second, hooked(bad, true), hooked(good, false))
				} else {
					goodErr, badErr = runExchange(t, 10*time.Second, hooked(good, true), hooked(bad, false))
				}
				wantReason(t, sideName(dialer), badErr, PeerVerificationProveFailed)
				wantReason(t, sideName(!dialer), goodErr, PeerVerificationRefusedByPeer)
				if got := good.verified.Load(); got != -1 {
					t.Fatalf("the %s verified a proof of %d bytes that must not be sent", sideName(!dialer), got)
				}
			})
		}
	}
}

// TestPeerProof_SilentPeerTimesOut checks that each end of the first version
// gives a peer that sends no whole proof the time-out reason when its bound
// ends, whether no stream, an idle stream or part of a frame header came, and
// never calls Verify.
func TestPeerProof_SilentPeerTimesOut(t *testing.T) {
	// idle leaves the exchange's stream alone: a dialer opens none, and an
	// acceptor does not take the one it is offered.
	idle := func(_ context.Context, conn *quic.Conn) error {
		<-conn.Context().Done()
		return nil
	}
	silent := func(*quic.Stream) error { return nil }
	partHeader := func(s *quic.Stream) error {
		_, err := s.Write(peerProofFrameBytes(FlagPeerProof, 2, nil)[:FrameHeaderSize-1])
		return err
	}
	for _, tc := range []struct {
		name   string
		dialer bool
		peer   exchangeSide
	}{
		{"dialer/stream not taken", true, idle},
		{"dialer/stream without bytes", true, rawPeer(false, silent)},
		{"dialer/part of a header", true, rawPeer(false, partHeader)},
		{"acceptor/no stream", false, idle},
		{"acceptor/part of a header", false, rawPeer(true, partHeader)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			own := newSizedProver(64)
			side := func(ctx context.Context, conn *quic.Conn) error {
				ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancel()
				return hooked(own, tc.dialer)(ctx, conn)
			}
			wantReason(t, sideName(tc.dialer), runSide(t, tc.dialer, side, tc.peer), PeerVerificationTimedOut)
			if got := own.verified.Load(); got != -1 {
				t.Fatalf("Verify was called with %d bytes without a proof from the peer", got)
			}
		})
	}
}
