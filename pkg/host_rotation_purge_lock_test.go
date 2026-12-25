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
	"strings"
	"testing"
	"time"
)

// rotateWithin runs rotateBarrierKey n times and fails the test when the
// rotations do not finish within a bound: a rotation must never wait for the
// engine's purge lock.
func rotateWithin(t *testing.T, h *Host, n int) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range n {
			h.rotateBarrierKey(context.Background())
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("key rotation waited for the purge lock another purge holds")
	}
}

// TestRotateBarrierKey_HeldPurgeLockDefersRetentionPurge pins plan 1706, R3
// for the key rotation: while another shard's epoch purge holds the purge
// lock, rotations go on, the retention purge after each is deferred and
// logged, and the next rotation once the lock is free purges, clamped to the
// global safe floor.
func TestRotateBarrierKey_HeldPurgeLockDefersRetentionPurge(t *testing.T) {
	rb := newExhaustedHostBarrier(1)
	rb.full = false
	h, logs := newRotationLogHost(t, rb, true)

	release := holdPurgeLock(t, h)
	defer release()
	rotateWithin(t, h, 2)
	if got := rb.CurrentEpoch(); got != 11 {
		t.Fatalf("epoch = %d after two rotations under a held purge lock, want 11", got)
	}
	if got := rb.purgeCount.Load(); got != 0 {
		t.Fatalf("purge calls under a held purge lock = %d, want 0", got)
	}
	if got := strings.Count(logs.String(), "epoch purge after rotation deferred"); got != 2 {
		t.Fatalf("deferred purges logged = %d, want 2:\n%s", got, logs.String())
	}

	release()
	h.rotateBarrierKey(context.Background())
	if got := rb.CurrentEpoch(); got != 12 {
		t.Fatalf("epoch = %d after the third rotation, want 12", got)
	}
	if got := rb.purgeCount.Load(); got != 1 {
		t.Fatalf("purge calls once the lock was freed = %d, want 1", got)
	}
	if got := rb.lastPurgeAt.Load(); got > 2 {
		t.Fatalf("purge floor = %d, exceeds the global safe floor 2", got)
	}
}

// TestRotateBarrierKey_ExhaustedHeldPurgeLockDefersThenRecovers: the retry
// after seal.ErrKnownEpochsExhausted purges when the lock is free (see
// TestRotateBarrierKey_ExhaustedPurgesAndRetries); with the lock held it does
// not wait, the refusal stands for that attempt, and the next attempt once
// the lock is free purges, frees an epoch and rotates.
func TestRotateBarrierKey_ExhaustedHeldPurgeLockDefersThenRecovers(t *testing.T) {
	rb := newExhaustedHostBarrier(1)
	h, logs := newRotationLogHost(t, rb, true)

	release := holdPurgeLock(t, h)
	defer release()
	rotateWithin(t, h, 1)
	if got := rb.purgeCount.Load(); got != 0 {
		t.Fatalf("purge calls under a held purge lock = %d, want 0", got)
	}
	if got := rb.CurrentEpoch(); got != 9 {
		t.Fatalf("epoch = %d under a held purge lock, want 9 (refusal stands)", got)
	}
	if !strings.Contains(logs.String(), "epoch purge after rotation deferred") {
		t.Fatalf("the deferred purge was not logged:\n%s", logs.String())
	}

	release()
	h.rotateBarrierKey(context.Background())
	if got := rb.purgeCount.Load(); got < 1 {
		t.Fatalf("purge calls once the lock was freed = %d, want at least 1", got)
	}
	if got := rb.CurrentEpoch(); got != 10 {
		t.Fatalf("epoch after the purge freed an epoch = %d, want 10", got)
	}
}
