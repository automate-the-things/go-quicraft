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

package quicraft

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// epochRecordingBarrier is the wrapper docs/seal-barrier/user.md ("Set
// MinEpoch") describes: it embeds the *seal.Barrier handed to WithBarrier and
// overrides only Rotate, so every successful rotation, the ones the host
// starts included, raises the embedder's protected epoch record before
// Rotate returns.
type epochRecordingBarrier struct {
	*seal.Barrier
	mu        sync.Mutex
	record    []uint64
	recordErr error
}

func (b *epochRecordingBarrier) Rotate(ctx context.Context) (uint64, error) {
	epoch, err := b.Barrier.Rotate(ctx)
	if err != nil {
		return epoch, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.recordErr != nil {
		return epoch, b.recordErr
	}
	b.record = append(b.record, epoch)
	return epoch, nil
}

func (b *epochRecordingBarrier) recorded() []uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]uint64(nil), b.record...)
}

// TestHostRotation_WrapperRecordsEveryHostEpoch pins that a barrier wrapper
// passed to WithBarrier observes the epoch of every rotation the host starts
// (threshold, schedule and start-up all go through rotateBarrierKey), which is
// how an embedder keeps its MinEpoch record current under host rotations.
func TestHostRotation_WrapperRecordsEveryHostEpoch(t *testing.T) {
	ctx := context.Background()
	inner := newLiveRotationBarrier(ctx, t, &liveSealedStore{}, nil)
	start := inner.CurrentEpoch()
	rb := &epochRecordingBarrier{Barrier: inner}
	h, logs := newRotationLogHost(t, rb, false)

	h.rotateBarrierKey(ctx)
	h.rotateBarrierKey(ctx)

	got := rb.recorded()
	if len(got) != 2 || got[0] != start+1 || got[1] != start+2 {
		t.Fatalf("recorded epochs = %v, want [%d %d]; logs:\n%s", got, start+1, start+2, logs.String())
	}
	if cur := inner.CurrentEpoch(); cur != got[1] {
		t.Fatalf("barrier epoch = %d, record = %d: the record lags the barrier", cur, got[1])
	}
}

// TestHostRotation_WrapperRecordFailureIsReported pins what the guide says
// about a record write that fails: the barrier has already rotated, and the
// error the wrapper returns reaches the host, which logs it at Error and skips
// the retention purge for that rotation.
func TestHostRotation_WrapperRecordFailureIsReported(t *testing.T) {
	ctx := context.Background()
	inner := newLiveRotationBarrier(ctx, t, &liveSealedStore{}, nil)
	start := inner.CurrentEpoch()
	rb := &epochRecordingBarrier{Barrier: inner, recordErr: errors.New("epoch record unavailable")}
	h, logs := newRotationLogHost(t, rb, false)

	h.rotateBarrierKey(ctx)

	if cur := inner.CurrentEpoch(); cur != start+1 {
		t.Fatalf("barrier epoch = %d, want %d: the rotation itself succeeded", cur, start+1)
	}
	if len(rb.recorded()) != 0 {
		t.Fatalf("recorded = %v after a failed record write", rb.recorded())
	}
	out := logs.String()
	if !strings.Contains(out, "epoch record unavailable") {
		t.Fatalf("the record failure was not logged:\n%s", out)
	}
	if strings.Contains(out, "key rotation completed") {
		t.Fatalf("host reported a completed rotation whose record failed:\n%s", out)
	}
}
