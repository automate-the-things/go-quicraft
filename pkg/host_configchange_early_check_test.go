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
	"runtime"
	"testing"
	"time"
)

// publishedConfigChangeIndex returns the index ShardMembership reports for
// shard 1, once the host's own copy of it has been raised to the same value.
// The copy is raised after the membership is published, so a test that
// overwrites it earlier would have its value replaced.
func publishedConfigChangeIndex(t *testing.T, h *Host) uint64 {
	t.Helper()
	m, err := h.ShardMembership(1)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if m.ConfigChangeID == 0 {
		t.Fatal("precondition: the committed config change left ConfigChangeID at 0")
	}
	ns := testLoadNode(h, 1)
	deadline := time.Now().Add(10 * time.Second)
	for ns.configChangeIndex.Load() != m.ConfigChangeID {
		if time.Now().After(deadline) {
			t.Fatalf("the host's index is %d, want %d", ns.configChangeIndex.Load(), m.ConfigChangeID)
		}
		runtime.Gosched()
	}
	return m.ConfigChangeID
}

// TestRequestConfigChange_EarlyCheckRefusesOnlyOlderIndex: a change bound to
// the published membership's index is accepted while the host's own copy of the
// index is still behind it. An index that is too high, or older than the
// host's, is refused with *StaleConfigChangeError.
func TestRequestConfigChange_EarlyCheckRefusesOnlyOlderIndex(t *testing.T) {
	h := startSingleVoterShard(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := h.SyncRequestAddObserver(ctx, 1, 10, "127.0.0.1:6000", 0); err != nil {
		t.Fatalf("SyncRequestAddObserver: %v", err)
	}
	older := publishedConfigChangeIndex(t, h)
	ns := testLoadNode(h, 1)

	ns.configChangeIndex.Store(0)
	if err := h.SyncRequestAddObserver(ctx, 1, 11, "127.0.0.1:6001", older); err != nil {
		t.Fatalf("change bound to the current index %d while the host's index is behind = %v, "+
			"want it accepted", older, err)
	}
	current := publishedConfigChangeIndex(t, h)

	refused := func(name string, index, expected uint64) {
		t.Helper()
		_, err := h.RequestAddObserver(ctx, 1, 12, "127.0.0.1:6002", index)
		var stale *StaleConfigChangeError
		if !errors.As(err, &stale) {
			t.Fatalf("%s: change bound to index %d = %v, want *StaleConfigChangeError", name, index, err)
		}
		if stale.ShardID != 1 || stale.Expected != expected || stale.Got != index {
			t.Fatalf("%s: got %+v, want shard 1, expected %d, got %d", name, *stale, expected, index)
		}
	}
	refused("too high", current+1, current)
	refused("older", older, current)

	// The published membership still matches this index, so only the early
	// check can refuse it.
	ns.configChangeIndex.Store(current + 1)
	refused("below the host's", current, current+1)
}
