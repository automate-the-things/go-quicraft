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

package server

import (
	"sync/atomic"
	"testing"
)

// TestRateLimiter_FollowerReportOutlivesInterval pins that a follower's
// report stays counted for two report intervals and expires after them.
func TestRateLimiter_FollowerReportOutlivesInterval(t *testing.T) {
	const interval = 10
	rl := NewInMemRateLimiter(100)
	rl.SetReportInterval(interval)
	rl.SetFollowerState(2, 500)
	for i := 0; i < 2*interval; i++ {
		rl.Tick()
	}
	if !rl.RateLimited() {
		t.Fatal("a follower report two intervals old is no longer counted")
	}
	rl.Tick()
	// Past debounce, so the release is observable.
	for i := 0; i < int(ChangeTickThreshold)+1; i++ {
		rl.Tick()
	}
	rl.Set(1)
	if rl.RateLimited() {
		t.Fatal("a follower report older than two intervals is still counted")
	}
}

// TestRateLimiter_ResetKeepsHeldBytes pins that Reset clears follower
// states and the limited flag but keeps the local size: the entries are
// still in memory after a leadership change.
func TestRateLimiter_ResetKeepsHeldBytes(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	rl.Set(40)
	rl.SetFollowerState(2, 500)
	if !rl.RateLimited() {
		t.Fatal("expected limited by the follower report")
	}
	rl.Reset()
	if rl.IsLimited() {
		t.Fatal("IsLimited after Reset")
	}
	if got := rl.Get(); got != 40 {
		t.Fatalf("Get after Reset = %d, want 40", got)
	}
	if rl.RateLimited() {
		t.Fatal("the follower report survived Reset")
	}
	var stored atomic.Uint64
	stored.Store(7)
	rl.SetStoredSource(stored.Load)
	if got := rl.HeldBytes(); got != 47 {
		t.Fatalf("HeldBytes = %d, want 47", got)
	}
}

// TestRateLimiter_EmptyShardAdmitsOneLargeEntry pins the empty-shard rule:
// a limiter whose counted bytes are zero is not limited, at once, whatever
// the limit; one large entry limits it; zero counted bytes admit again.
func TestRateLimiter_EmptyShardAdmitsOneLargeEntry(t *testing.T) {
	var stored atomic.Uint64
	rl := NewInMemRateLimiter(1)
	rl.SetStoredSource(stored.Load)
	if rl.RateLimited() {
		t.Fatal("an empty shard is limited")
	}
	rl.Increase(1 << 20)
	if !rl.RateLimited() {
		t.Fatal("a shard holding 1 MiB over a 1-byte limit is not limited")
	}
	// The entry is applied and now only stored.
	rl.Decrease(1 << 20)
	stored.Store(1 << 20)
	if !rl.RateLimited() {
		t.Fatal("stored bytes are not counted")
	}
	// A follower still holds bytes: limited.
	stored.Store(0)
	rl.SetFollowerState(2, 1)
	if !rl.RateLimited() {
		t.Fatal("a follower's bytes are not counted")
	}
	// Everything compacted: admits at once, inside the debounce window.
	rl.SetFollowerState(2, 0)
	if rl.RateLimited() {
		t.Fatal("a shard with zero counted bytes is still limited")
	}
	if rl.IsLimited() {
		t.Fatal("IsLimited with zero counted bytes")
	}
	// It admits one entry again: after the debounce, it limits again.
	for i := 0; i < int(ChangeTickThreshold)+1; i++ {
		rl.Tick()
		rl.SetFollowerState(2, 0)
	}
	rl.Increase(1 << 20)
	if !rl.RateLimited() {
		t.Fatal("the second large entry did not limit the shard")
	}
}

// TestRateLimiter_EmptyShardReleaseLeavesNoDebounce pins that the
// empty-shard release does not stamp the debounce: the one entry it admits
// may fill the shard, and the next oversized entry right after it limits
// the shard at once.
func TestRateLimiter_EmptyShardReleaseLeavesNoDebounce(t *testing.T) {
	var stored atomic.Uint64
	rl := NewInMemRateLimiter(1)
	rl.SetStoredSource(stored.Load)
	// Past the first debounce window, so the tick is not 0.
	for i := 0; i < int(ChangeTickThreshold)+1; i++ {
		rl.Tick()
	}
	rl.Increase(1 << 20)
	if !rl.RateLimited() {
		t.Fatal("a shard holding 1 MiB over a 1-byte limit is not limited")
	}
	// The entry is applied and compacted: the empty shard is released.
	rl.Decrease(1 << 20)
	if rl.RateLimited() {
		t.Fatal("a shard with zero counted bytes is still limited")
	}
	// The admitted entry arrives on the next tick: it limits at once.
	rl.Tick()
	rl.Increase(1 << 20)
	if !rl.RateLimited() {
		t.Fatal("the entry admitted after the empty-shard release did not limit the shard")
	}
	if !rl.IsLimited() {
		t.Fatal("IsLimited after the oversized entry")
	}
}

// TestRateLimiter_LimitNowSkipsDebounce pins that an explicit refusal limits
// the replica at once, also directly after the debounced release, and that
// the limited state then follows the counted sizes.
func TestRateLimiter_LimitNowSkipsDebounce(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	for i := 0; i < int(ChangeTickThreshold)+1; i++ {
		rl.Tick()
	}
	rl.Set(200)
	if !rl.RateLimited() {
		t.Fatal("not limited over the limit")
	}
	for i := 0; i < int(ChangeTickThreshold)+1; i++ {
		rl.Tick()
	}
	rl.Set(10)
	if rl.RateLimited() {
		t.Fatal("still limited below 70% after the debounce")
	}
	// The leader's refusal arrives on the next tick.
	rl.Tick()
	rl.SetFollowerState(1, ^uint64(0))
	if rl.RateLimited() {
		t.Fatal("an ordinary report limited inside the debounce window; the test assumes it does not")
	}
	rl.LimitNow()
	if !rl.IsLimited() || !rl.RateLimited() {
		t.Fatal("LimitNow did not limit at once")
	}
	off := NewInMemRateLimiter(0)
	off.LimitNow()
	if off.IsLimited() || off.RateLimited() {
		t.Fatal("a disabled limiter was limited")
	}
}

// TestRateLimiter_GlobalCountsStoredBytes pins that the host limiter
// counts the stored source and saturates instead of wrapping.
func TestRateLimiter_GlobalCountsStoredBytes(t *testing.T) {
	var stored atomic.Uint64
	rl := NewRateLimiter(100)
	rl.SetStoredSource(stored.Load)
	rl.Increase(60)
	if rl.RateLimited() {
		t.Fatal("limited below the limit")
	}
	stored.Store(50)
	if got := rl.HeldBytes(); got != 110 {
		t.Fatalf("HeldBytes = %d, want 110", got)
	}
	if !rl.RateLimited() {
		t.Fatal("stored bytes are not counted")
	}
	stored.Store(^uint64(0))
	if got := rl.HeldBytes(); got != ^uint64(0) {
		t.Fatalf("HeldBytes = %d, want saturation", got)
	}
	rl.SetStoredSource(nil)
	if got := rl.HeldBytes(); got != 60 {
		t.Fatalf("HeldBytes without a source = %d, want 60", got)
	}
}
