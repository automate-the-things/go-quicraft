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
	"math"
	"sync"
	"testing"
)

// ---------------------------------------------------------------------------
// RateLimiter tests
// ---------------------------------------------------------------------------

func TestRateLimiter_Disabled(t *testing.T) {
	rl := NewRateLimiter(0)
	if rl.Enabled() {
		t.Fatal("expected disabled")
	}
	if rl.RateLimited() {
		t.Fatal("disabled limiter should never be rate limited")
	}
	rl.Increase(100)
	if rl.RateLimited() {
		t.Fatal("disabled limiter should never be rate limited after increase")
	}
}

func TestRateLimiter_Enabled(t *testing.T) {
	rl := NewRateLimiter(1000)
	if !rl.Enabled() {
		t.Fatal("expected enabled")
	}
	if rl.MaxSize() != 1000 {
		t.Fatalf("MaxSize = %d, want 1000", rl.MaxSize())
	}
}

func TestRateLimiter_IncreaseDecrease(t *testing.T) {
	rl := NewRateLimiter(1000)
	rl.Increase(500)
	if rl.Get() != 500 {
		t.Fatalf("Get = %d, want 500", rl.Get())
	}
	rl.Increase(300)
	if rl.Get() != 800 {
		t.Fatalf("Get = %d, want 800", rl.Get())
	}
	rl.Decrease(200)
	if rl.Get() != 600 {
		t.Fatalf("Get = %d, want 600", rl.Get())
	}
}

func TestRateLimiter_RateLimited(t *testing.T) {
	rl := NewRateLimiter(100)
	rl.Set(100)
	if rl.RateLimited() {
		t.Fatal("at limit should not be rate limited")
	}
	rl.Set(101)
	if !rl.RateLimited() {
		t.Fatal("above limit should be rate limited")
	}
	rl.Set(50)
	if rl.RateLimited() {
		t.Fatal("below limit should not be rate limited")
	}
}

func TestRateLimiter_DecreaseConcurrentUnderflow(t *testing.T) {
	rl := NewRateLimiter(1000)
	// 55 is not a multiple of the step, so whatever the interleaving one
	// decrease runs from 5 and must cross zero from a positive value.
	rl.Set(55)

	// Multiple concurrent decreases that collectively exceed the value.
	var wg sync.WaitGroup
	n := 100
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			rl.Decrease(10)
		}()
	}
	wg.Wait()

	// Total decrease is 1000 but started at 55: must be 0 (not wrapped).
	val := rl.Get()
	if val != 0 {
		t.Fatalf("Get = %d, want 0 (concurrent underflow saturation)", val)
	}
}

func TestRateLimiter_ConcurrentAccess(t *testing.T) {
	rl := NewRateLimiter(1000000)
	var wg sync.WaitGroup
	n := 100
	wg.Add(n * 2)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			rl.Increase(100)
		}()
		go func() {
			defer wg.Done()
			_ = rl.Get()
			_ = rl.RateLimited()
		}()
	}
	wg.Wait()
	// Final size should be n * 100 = 10000
	if rl.Get() != uint64(n)*100 {
		t.Fatalf("Get = %d, want %d", rl.Get(), uint64(n)*100)
	}
}

// ---------------------------------------------------------------------------
// InMemRateLimiter tests
// ---------------------------------------------------------------------------

func TestInMemRateLimiter_Disabled(t *testing.T) {
	rl := NewInMemRateLimiter(0)
	if rl.Enabled() {
		t.Fatal("expected disabled")
	}
	if rl.RateLimited() {
		t.Fatal("disabled limiter should never be rate limited")
	}
	if rl.IsLimited() {
		t.Fatal("disabled limiter: IsLimited should always be false")
	}
	rl.Increase(999)
	if rl.RateLimited() {
		t.Fatal("disabled limiter should never be rate limited after increase")
	}
}

func TestInMemRateLimiter_Enabled(t *testing.T) {
	rl := NewInMemRateLimiter(1000)
	if !rl.Enabled() {
		t.Fatal("expected enabled")
	}
	if rl.MaxSize() != 1000 {
		t.Fatalf("MaxSize = %d, want 1000", rl.MaxSize())
	}
	// The local size is held by the wrapped RateLimiter; the arithmetic is
	// TestRateLimiter_IncreaseDecrease, this checks only the delegation.
	rl.Increase(500)
	rl.Decrease(200)
	if rl.Get() != 300 {
		t.Fatalf("Get = %d, want 300", rl.Get())
	}
}

func TestInMemRateLimiter_TickDebouncing(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	// Move the tick off 0: a transition at tick 0 leaves no debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// Exceed limit: becomes limited.
	rl.Set(101)
	if !rl.RateLimited() {
		t.Fatal("expected rate limited")
	}

	// Immediately drop below: should NOT change due to debouncing.
	rl.Set(50)
	if !rl.RateLimited() {
		t.Fatal("expected still rate limited due to debouncing")
	}

	// Advance exactly the threshold: still debounced.
	for i := 0; i < int(ChangeTickThreshold); i++ {
		rl.Tick()
	}
	rl.Set(50)
	if !rl.RateLimited() {
		t.Fatal("expected still rate limited within debounce window")
	}

	// Advance one more tick past threshold.
	rl.Tick()
	rl.Set(50)
	if rl.RateLimited() {
		t.Fatal("expected not rate limited after debounce window")
	}
}

func TestInMemRateLimiter_FollowerGC(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	rl.SetFollowerState(2, 101)
	rl.SetFollowerState(3, 50)

	// Advance past two report intervals to trigger GC.
	for i := 0; i <= 2*int(DefaultReportInterval)+1; i++ {
		rl.Tick()
	}

	// Both follower states should be GC'd (stale).
	// Update one to keep it alive.
	rl.SetFollowerState(3, 50)
	rl.Tick()

	// Follower 2 is gone (stale), follower 3 is alive.
	// Set local to 0 and verify follower 2's high value doesn't affect us.
	rl.Set(0)

	// Advance further with only follower 3 reporting.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
		rl.SetFollowerState(3, 50) // keep alive
	}

	if rl.RateLimited() {
		t.Fatal("expected not rate limited after follower 2 GC'd")
	}
}

func TestInMemRateLimiter_Reset(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	rl.Set(50)
	rl.SetFollowerState(2, 200)
	// Move the tick off 0: a transition at tick 0 leaves no debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
		rl.SetFollowerState(2, 200) // keep alive past GC
	}
	if !rl.RateLimited() {
		t.Fatal("expected rate limited before reset")
	}
	tick := rl.tick

	// Reset clears follower states and the limited flag, and keeps the
	// local size: the entries it counts are still in memory.
	rl.Reset()
	if rl.Get() != 50 {
		t.Fatalf("Get = %d, want 50 after reset", rl.Get())
	}
	if rl.IsLimited() {
		t.Fatal("IsLimited should be false after Reset")
	}
	if rl.RateLimited() {
		t.Fatal("expected not rate limited after reset")
	}

	// The tick is an opaque counter that keeps advancing across a reset.
	rl.Tick()
	if rl.tick != tick+1 {
		t.Fatalf("tick = %d, want %d (tick continues after reset)", rl.tick, tick+1)
	}
}

func TestInMemRateLimiter_AtExactLimit(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	// Move the tick off 0: a transition at tick 0 leaves no debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// At exactly 100%: should NOT be limited (> not >=).
	rl.Set(100)
	if rl.RateLimited() {
		t.Fatal("at exact limit should not be rate limited")
	}
}

func TestInMemRateLimiter_MultipleFollowers(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	// Move the tick off 0: a transition at tick 0 leaves no debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// All followers and local below limit.
	rl.Set(30)
	rl.SetFollowerState(2, 40)
	rl.SetFollowerState(3, 50)
	rl.SetFollowerState(4, 60)
	if rl.RateLimited() {
		t.Fatal("expected not rate limited with all below limit")
	}

	// One follower exceeds limit.
	rl.SetFollowerState(5, 101)
	if !rl.RateLimited() {
		t.Fatal("expected rate limited when one follower exceeds limit")
	}
}

// ---------------------------------------------------------------------------
// IsLimited (concurrent-safe cache) tests
// ---------------------------------------------------------------------------

func TestInMemRateLimiter_IsLimited_ReflectsRateLimited(t *testing.T) {
	rl := NewInMemRateLimiter(100)

	// Initially not limited.
	rl.RateLimited() // seed the cache
	if rl.IsLimited() {
		t.Fatal("IsLimited should be false initially")
	}

	// Push above threshold and move the tick off 0.
	rl.Set(200)
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}
	rl.RateLimited() // update cache
	if !rl.IsLimited() {
		t.Fatal("IsLimited should be true after exceeding threshold")
	}

	// Drop below hysteresis exit (70%) and advance past debounce.
	rl.Set(50)
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}
	rl.RateLimited() // update cache
	if rl.IsLimited() {
		t.Fatal("IsLimited should be false after dropping below hysteresis exit")
	}
}

// ---------------------------------------------------------------------------
// Additional InMemRateLimiter edge case tests
// ---------------------------------------------------------------------------

func TestInMemRateLimiter_FollowerOverridesLocalInHysteresisCheck(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	// Move the tick off 0: a transition at tick 0 leaves no debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// Local is above limit, making us limited.
	rl.Set(101)
	if !rl.RateLimited() {
		t.Fatal("expected rate limited with local above limit")
	}

	// Advance past debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// Local drops below 70%, but a follower is still at 80%.
	// The follower's size should keep us in the limited state (hysteresis
	// requires ALL sizes below 70%).
	rl.Set(30)
	rl.SetFollowerState(2, 80)
	if !rl.RateLimited() {
		t.Fatal("expected still rate limited: follower at 80% prevents exit (hysteresis requires < 70%)")
	}

	// Advance past debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
		rl.SetFollowerState(2, 80) // keep alive past GC
	}

	// Now follower drops below 70%.
	rl.SetFollowerState(2, 50)
	if rl.RateLimited() {
		t.Fatal("expected not rate limited: all sizes below 70%")
	}
}

func TestInMemRateLimiter_HysteresisExitAtExact70Percent(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	// Move the tick off 0: a transition at tick 0 leaves no debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// Enter rate limited state.
	rl.Set(101)
	if !rl.RateLimited() {
		t.Fatal("expected rate limited at 101%")
	}

	// Advance past debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// At exactly 70 the size is not below 70 percent of 100, so the limiter
	// stays limited (BelowRelease).
	rl.Set(70)
	if !rl.RateLimited() {
		t.Fatal("expected still rate limited at exactly 70% (>= threshold)")
	}

	// Advance past debounce.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}

	// 69 is below 70 percent of 100, so the limiter is released.
	rl.Set(69)
	if rl.RateLimited() {
		t.Fatal("expected not rate limited at 69%")
	}
}

// TestInMemRateLimiter_ReleaseLevelIsExact pins that a size counts as released
// exactly when it is below 70 percent of the limit: also when 70 percent of
// the limit is not a whole number of bytes, and when the limit is so large
// that seven times it does not fit in a uint64.
func TestInMemRateLimiter_ReleaseLevelIsExact(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit uint64
		below uint64 // the largest size below 70 percent of limit
	}{
		{"70 percent is whole", 1000, 699},
		{"70 percent is 700.7", 1001, 700},
		{"70 percent is 706.3", 1009, 706},
		{"70 percent is 0.7", 1, 0},
		{"70 percent is 1.4", 2, 1},
		{"largest limit that divides by ten", math.MaxUint64 - 5, 12912720851596686126},
		{"largest limit", math.MaxUint64, 12912720851596686130},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, size := range []struct {
				held     uint64
				released bool
			}{{tc.below, true}, {tc.below + 1, false}} {
				rl := NewInMemRateLimiter(tc.limit)
				if got := rl.BelowRelease(size.held); got != size.released {
					t.Errorf("BelowRelease(%d) with limit %d = %t, want %t", size.held, tc.limit, got, size.released)
				}
				// The limiter itself applies the same level.
				rl.LimitNow()
				rl.Set(size.held)
				if got := rl.RateLimited(); got == size.released {
					t.Errorf("a limited limiter holding %d of %d bytes: limited = %t, want %t", size.held, tc.limit, got, !size.released)
				}
			}
		})
	}
}

// TestInMemRateLimiter_ZeroAfterReleaseLeavesNoDebounce: a release below 70
// percent stamps the debounce; when the count then reaches zero that stamp
// goes too, so an oversized entry inside the window is limited at once.
func TestInMemRateLimiter_ZeroAfterReleaseLeavesNoDebounce(t *testing.T) {
	rl := NewInMemRateLimiter(100)
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}
	rl.Set(101)
	if !rl.RateLimited() {
		t.Fatal("expected rate limited at 101%")
	}
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
	}
	rl.Set(50)
	if rl.RateLimited() {
		t.Fatal("expected the limiter released at 50%")
	}
	rl.Set(0)
	if rl.RateLimited() {
		t.Fatal("expected not limited with nothing held")
	}
	rl.Tick()
	rl.Set(150)
	if !rl.RateLimited() {
		t.Fatal("an oversized entry inside the release's debounce window was admitted")
	}
}

// TestInMemRateLimiter_ReleaseWithFiveTickReports pins the first tick a leader
// admits on when its followers report every five ticks, an election timeout
// shorter than the limiter's minimum time in one state: the tick after the
// report below the release level, and never before the eleventh tick after it
// began to refuse, because the minimum must be passed and not only reached.
func TestInMemRateLimiter_ReleaseWithFiveTickReports(t *testing.T) {
	const interval = 5
	for _, tc := range []struct {
		name        string
		room        int // ticks after the limit at which the report names room
		wantRelease int
	}{
		{"room in the first report", interval, 11},
		{"room in the second report", 2 * interval, 11},
		{"room in the third report", 3 * interval, 3*interval + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rl := NewInMemRateLimiter(100)
			rl.SetReportInterval(interval)
			rl.Tick()
			rl.SetFollowerState(2, 1000)
			if !rl.RateLimited() {
				t.Fatal("not limited by a full follower")
			}
			// As the raft goroutine does: tick, evaluate, then take the
			// reports that arrived.
			for tick := 1; tick <= tc.wantRelease; tick++ {
				rl.Tick()
				if limited, want := rl.RateLimited(), tick < tc.wantRelease; limited != want {
					t.Fatalf("limited = %t %d ticks after the limit, want the release at tick %d", limited, tick, tc.wantRelease)
				}
				if tick%interval == 0 {
					size := uint64(1000)
					if tick >= tc.room {
						size = 10
					}
					rl.SetFollowerState(2, size)
				}
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Benchmarks
// ---------------------------------------------------------------------------

func BenchmarkRateLimiterIncrease(b *testing.B) {
	b.ReportAllocs()
	rl := NewRateLimiter(1000000)
	for b.Loop() {
		rl.Increase(1)
	}
}

func BenchmarkRateLimiterRateLimited(b *testing.B) {
	b.ReportAllocs()
	rl := NewRateLimiter(1000000)
	rl.Set(500)
	for b.Loop() {
		rl.RateLimited()
	}
}

func BenchmarkRateLimiterIncrease_Concurrent(b *testing.B) {
	b.ReportAllocs()
	rl := NewRateLimiter(1000000)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rl.Increase(1)
		}
	})
}

func BenchmarkInMemRateLimiterRateLimited(b *testing.B) {
	b.ReportAllocs()
	rl := NewInMemRateLimiter(1000000)
	rl.Set(500)
	rl.SetFollowerState(2, 400)
	rl.SetFollowerState(3, 300)
	// Advance the tick with fresh reports. Every size stays below the limit,
	// so the benchmark measures the check without a transition.
	for i := 0; i < int(ChangeTickThreshold)+2; i++ {
		rl.Tick()
		rl.SetFollowerState(2, 400)
		rl.SetFollowerState(3, 300)
	}
	for b.Loop() {
		rl.RateLimited()
	}
}

func BenchmarkInMemRateLimiterIsLimited_Concurrent(b *testing.B) {
	b.ReportAllocs()
	rl := NewInMemRateLimiter(1000000)
	rl.Set(500)
	rl.RateLimited() // seed the cache
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rl.IsLimited()
		}
	})
}
