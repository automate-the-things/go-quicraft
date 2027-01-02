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
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

var errEpochRecord = errors.New("epoch record unavailable")

// hookErrorHostBarrier finishes every rotation the wrapped barrier finishes
// and returns hookErr together with the new epoch, as seal.Barrier does when
// its VerifiedEpochHook fails.
type hookErrorHostBarrier struct {
	*exhaustedHostBarrier
	hookErr error
}

func (b *hookErrorHostBarrier) Rotate(ctx context.Context) (uint64, error) {
	epoch, err := b.exhaustedHostBarrier.Rotate(ctx)
	if err != nil {
		return epoch, err
	}
	return epoch, fmt.Errorf("verified epoch hook failed: %w", b.hookErr)
}

// requireHookFailureLogged checks that logs report a finished rotation to
// epoch with a failed hook, and neither a refused nor an abandoned rotation.
func requireHookFailureLogged(t *testing.T, logs string, epoch uint64, hookErr error) {
	t.Helper()
	var line string
	for l := range strings.Lines(logs) {
		if strings.Contains(l, "key rotated but the verified epoch hook failed: the embedder's epoch record is behind") {
			if line != "" {
				t.Fatalf("the hook failure was logged twice:\n%s", logs)
			}
			line = l
		}
	}
	for _, want := range []string{"level=ERROR", fmt.Sprintf("epoch=%d ", epoch), hookErr.Error()} {
		if !strings.Contains(line, want) {
			t.Fatalf("hook failure line %q does not contain %q; logs:\n%s", line, want, logs)
		}
	}
	for _, untrue := range []string{"DISABLED", "key rotation abandoned"} {
		if strings.Contains(logs, untrue) {
			t.Fatalf("a finished rotation was logged as %q:\n%s", untrue, logs)
		}
	}
}

// TestRotateBarrierKey_HookErrorIsAFinishedRotation pins that an error returned
// with a nonzero epoch is a finished rotation whatever the error matches: one
// new epoch per call, the retention purge runs, and the log says so.
func TestRotateBarrierKey_HookErrorIsAFinishedRotation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		hookErr error
	}{
		{"own error", context.Background(), errEpochRecord},
		{"wraps ErrKnownEpochsExhausted", context.Background(), fmt.Errorf("record: %w", seal.ErrKnownEpochsExhausted)},
		{"matches the ended context", cancelledContext(), fmt.Errorf("record: %w", context.Canceled)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rb := &hookErrorHostBarrier{exhaustedHostBarrier: newExhaustedHostBarrier(1), hookErr: tc.hookErr}
			rb.full = false
			h, logs := newRotationLogHost(t, rb, true)

			h.rotateBarrierKey(tc.ctx)

			if got := rb.CurrentEpoch(); got != 10 {
				t.Fatalf("epoch = %d after one rotation from 9, want 10; logs:\n%s", got, logs.String())
			}
			if got := rb.rotateCount.Load(); got != 1 {
				t.Fatalf("rotate calls = %d, want 1: a finished rotation must not be repeated", got)
			}
			if rb.purgeCount.Load() < 1 {
				t.Fatalf("the retention purge did not run after a finished rotation; logs:\n%s", logs.String())
			}
			if got := rb.lastPurgeAt.Load(); got != 2 {
				t.Fatalf("purge floor = %d, want the global safe floor 2", got)
			}
			requireHookFailureLogged(t, logs.String(), 10, tc.hookErr)
		})
	}
}

// TestRotateBarrierKey_HookErrorOnTheRetry pins the retry after a refusal: it
// finishes the rotation, so its hook error is reported as one and no third
// rotation follows.
func TestRotateBarrierKey_HookErrorOnTheRetry(t *testing.T) {
	hookErr := fmt.Errorf("record: %w", seal.ErrKnownEpochsExhausted)
	rb := &hookErrorHostBarrier{exhaustedHostBarrier: newExhaustedHostBarrier(1), hookErr: hookErr}
	h, logs := newRotationLogHost(t, rb, true)

	h.rotateBarrierKey(context.Background())

	if got := rb.rotateCount.Load(); got != 2 {
		t.Fatalf("rotate calls = %d, want 2 (refused, then one retry)", got)
	}
	if got := rb.CurrentEpoch(); got != 10 {
		t.Fatalf("epoch = %d, want 10", got)
	}
	requireHookFailureLogged(t, logs.String(), 10, hookErr)
}

// TestRotateBarrierKey_HookErrorFromARealBarrier runs the same rule against
// seal.Barrier, so the host and the barrier agree on what the epoch means.
func TestRotateBarrierKey_HookErrorFromARealBarrier(t *testing.T) {
	t.Cleanup(seal.AllowWeakKDFParams())
	ctx := context.Background()
	hookErr := fmt.Errorf("record: %w", seal.ErrKnownEpochsExhausted)
	store := &liveSealedStore{}
	cfg := seal.DefaultBarrierConfig(1)
	cfg.StatePersister = store.persist
	cfg.VerifiedEpochHook = func(uint64) error { return hookErr }
	b := seal.MustNewBarrier(cfg)
	strategy, err := newTestSealStrategy([]byte("rotation-hook-error"))
	if err != nil {
		t.Fatalf("newTestSealStrategy: %v", err)
	}
	if err := b.Initialize(ctx, strategy, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	h, logs := newRotationLogHost(t, b, true)
	before := b.CurrentEpoch()

	h.rotateBarrierKey(ctx)

	if got := b.CurrentEpoch(); got != before+1 {
		t.Fatalf("epoch = %d after one rotation from %d, want %d; logs:\n%s", got, before, before+1, logs.String())
	}
	if got := store.load().Epoch; got != before+1 {
		t.Fatalf("persisted epoch = %d, want %d", got, before+1)
	}
	requireHookFailureLogged(t, logs.String(), before+1, hookErr)
}
