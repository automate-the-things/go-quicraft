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

// Package server provides the Raft proposal rate limiters used to apply
// backpressure when the log bytes that this replica holds, or that another
// replica reports, grow too large.
package server

import "sync/atomic"

// DefaultReportInterval is the follower report interval, in ticks, an
// InMemRateLimiter assumes until SetReportInterval names the real one.
// A follower sends its size once per election timeout.
const DefaultReportInterval uint64 = 10

// ReportLifetime is the number of report intervals a follower report is kept
// without an update, so one lost report does not drop it. The limiter that
// keeps the report expires it, by its own ticks and not by the sender's, when
// it is older than that (gc compares strictly).
//
// It is also the number of reports a quiesced follower that fell below the
// release level hands out before it is silent. That is a limit on attempts:
// each of them can be lost, and then the limiter releases when the last report
// at or above the release level expires.
const ReportLifetime = 2

// gcTick is the number of ticks a follower report is kept at the default
// report interval.
const gcTick = ReportLifetime * DefaultReportInterval

// ChangeTickThreshold is the number of ticks a rate limit state must
// outlast before the next transition, preventing thrashing when load
// oscillates around the threshold. The comparison is strict: a limiter that
// became limited releases on the eleventh tick after that at the earliest,
// whatever the report interval. InMemRateLimiter names the two exceptions.
const ChangeTickThreshold uint64 = 10

// RateLimiter provides simple atomic size tracking with a hard limit.
// It is used for global (cross-shard) rate limiting where hysteresis
// is not needed. All methods are safe for concurrent access.
type RateLimiter struct {
	size    atomic.Uint64
	maxSize uint64
	// stored reports the bytes the log store holds for what this limiter
	// covers. Nil when no source is set. Read on every limit check, so
	// the source must be cheap and safe for concurrent use.
	stored atomic.Pointer[func() uint64]
}

// NewRateLimiter creates a new RateLimiter with the given maximum size.
// A maxSize of 0 disables rate limiting.
func NewRateLimiter(maxSize uint64) *RateLimiter {
	return &RateLimiter{maxSize: maxSize}
}

// Enabled returns true if rate limiting is active (maxSize > 0).
func (r *RateLimiter) Enabled() bool {
	return r.maxSize > 0
}

// Increase atomically adds sz to the tracked size, saturating at the
// uint64 maximum instead of wrapping. A wrap would reset the tracked
// size to a tiny value and silently disable backpressure exactly when
// the in-memory log is largest. Saturation keeps the limiter tripped.
func (r *RateLimiter) Increase(sz uint64) {
	for {
		current := r.size.Load()
		next := current + sz
		if next < current {
			// Overflow: clamp to the maximum so RateLimited stays true.
			next = ^uint64(0)
		}
		if r.size.CompareAndSwap(current, next) {
			return
		}
	}
}

// Decrease atomically subtracts sz from the tracked size. If the
// subtraction would underflow (sz >= current), the size saturates at 0.
func (r *RateLimiter) Decrease(sz uint64) {
	for {
		current := r.size.Load()
		var next uint64
		if sz >= current {
			next = 0
		} else {
			next = current - sz
		}
		if r.size.CompareAndSwap(current, next) {
			return
		}
	}
}

// Set atomically stores the tracked size.
func (r *RateLimiter) Set(sz uint64) {
	r.size.Store(sz)
}

// Get atomically loads the current tracked size.
func (r *RateLimiter) Get() uint64 {
	return r.size.Load()
}

// SetStoredSource sets the function that reports the bytes the log store
// holds; nil removes it. The held bytes are the tracked size plus what it
// reports.
func (r *RateLimiter) SetStoredSource(fn func() uint64) {
	if fn == nil {
		r.stored.Store(nil)
		return
	}
	r.stored.Store(&fn)
}

// Stored returns the bytes the stored source reports, or 0 without one.
func (r *RateLimiter) Stored() uint64 {
	if fn := r.stored.Load(); fn != nil {
		return (*fn)()
	}
	return 0
}

// HeldBytes returns the tracked size plus the stored bytes, saturating at
// the uint64 maximum instead of wrapping.
func (r *RateLimiter) HeldBytes() uint64 {
	return saturatingAdd(r.Get(), r.Stored())
}

// RateLimited returns true if the held bytes exceed maxSize.
func (r *RateLimiter) RateLimited() bool {
	return r.Enabled() && r.HeldBytes() > r.maxSize
}

// saturatingAdd returns a+b, or the uint64 maximum when the sum wraps.
func saturatingAdd(a, b uint64) uint64 {
	if s := a + b; s >= a {
		return s
	}
	return ^uint64(0)
}

// MaxSize returns the configured maximum size.
func (r *RateLimiter) MaxSize() uint64 {
	return r.maxSize
}

// followerState tracks a follower's in-memory log size and the tick
// at which the state was last updated. Used for leader-side follower
// backpressure tracking, and on a follower for the leader's refusal.
type followerState struct {
	tick         uint64
	inMemLogSize uint64
}

// InMemRateLimiter provides per-shard in-memory log rate limiting with
// hysteresis and follower feedback. The mutable state (limited,
// tickLimited, followerSizes) is owned by the single raft state machine
// goroutine and must only be mutated through RateLimited(), Tick(),
// SetFollowerState(), LimitNow(), and Reset().
//
// Client goroutines that need to check the rate-limited state must call
// IsLimited(), which reads an atomic cache updated by the owning raft
// goroutine in RateLimited(), LimitNow(), and Reset().
//
// Hysteresis prevents thrashing: the rate limiter becomes limited when
// any tracked size exceeds 100% of maxSize, and becomes unlimited only
// when all tracked sizes drop below 70% of maxSize. State transitions
// are debounced: a state lasts more than ChangeTickThreshold ticks. Two
// exceptions: LimitNow limits at once, and when every counted size is zero
// the limiter is unlimited at once, so a shard that holds nothing always
// admits one entry, however large, and a small limit cannot wedge it.
//
// The local size counts the shard's unapplied in-memory entries; the
// held bytes add what the log store reports through SetStoredSource.
type InMemRateLimiter struct {
	rl             RateLimiter
	followerSizes  map[uint64]followerState
	reportInterval uint64
	tick           uint64
	tickLimited    uint64
	limited        bool
	// cachedLimited is an atomic snapshot of the limited field, written
	// by the single-writer raft goroutine in RateLimited(), LimitNow(), and
	// Reset(), and read by concurrent client goroutines via IsLimited().
	cachedLimited atomic.Bool
}

// NewInMemRateLimiter creates a new InMemRateLimiter with the given
// maximum in-memory log size. A maxSize of 0 disables rate limiting.
func NewInMemRateLimiter(maxSize uint64) *InMemRateLimiter {
	return &InMemRateLimiter{
		rl:             RateLimiter{maxSize: maxSize},
		followerSizes:  make(map[uint64]followerState),
		reportInterval: DefaultReportInterval,
	}
}

// SetReportInterval sets the follower report interval in ticks. A
// follower report is kept for ReportLifetime intervals; 0 selects
// DefaultReportInterval. Called by the owning raft goroutine.
func (r *InMemRateLimiter) SetReportInterval(ticks uint64) {
	if ticks == 0 {
		ticks = DefaultReportInterval
	}
	r.reportInterval = ticks
}

// SetStoredSource sets the function that reports the bytes the log store
// holds for this shard; nil removes it. See RateLimiter.SetStoredSource.
func (r *InMemRateLimiter) SetStoredSource(fn func() uint64) {
	r.rl.SetStoredSource(fn)
}

// HeldBytes returns the local in-memory size plus the stored bytes,
// saturating. Safe for concurrent access.
func (r *InMemRateLimiter) HeldBytes() uint64 {
	return r.rl.HeldBytes()
}

// Enabled returns true if rate limiting is active (maxSize > 0).
func (r *InMemRateLimiter) Enabled() bool {
	return r.rl.Enabled()
}

// Increase adds sz to the local in-memory log size.
func (r *InMemRateLimiter) Increase(sz uint64) {
	r.rl.Increase(sz)
}

// Decrease subtracts sz from the local in-memory log size.
func (r *InMemRateLimiter) Decrease(sz uint64) {
	r.rl.Decrease(sz)
}

// Set stores the local in-memory log size.
func (r *InMemRateLimiter) Set(sz uint64) {
	r.rl.Set(sz)
}

// Get returns the current local in-memory log size.
func (r *InMemRateLimiter) Get() uint64 {
	return r.rl.Get()
}

// MaxSize returns the configured maximum size.
func (r *InMemRateLimiter) MaxSize() uint64 {
	return r.rl.MaxSize()
}

// Tick advances the logical clock and garbage-collects stale follower
// states. Called once per raft tick in every role.
func (r *InMemRateLimiter) Tick() {
	r.tick++
	r.gc()
}

// Reset clears all follower states and resets the rate limit state.
// Called on leadership transitions. The local size is kept: the entries
// it counts are still in memory, and the new leader sets it from them.
func (r *InMemRateLimiter) Reset() {
	r.followerSizes = make(map[uint64]followerState)
	r.limited = false
	r.tickLimited = 0
	r.cachedLimited.Store(false)
}

// SetFollowerState records the held bytes another replica reported.
// Called when the leader receives a RateLimit message from a follower, and
// when a follower receives one from its leader.
func (r *InMemRateLimiter) SetFollowerState(replicaID, sz uint64) {
	r.followerSizes[replicaID] = followerState{
		tick:         r.tick,
		inMemLogSize: sz,
	}
}

// LimitNow records an explicit refusal: the replica is limited at once,
// whatever the debounce. Called when the leader refused a forwarded
// proposal for log memory, with a report that names more bytes than any
// limit. The limited state then follows the counted sizes as usual, so it
// lasts while that report is kept.
func (r *InMemRateLimiter) LimitNow() {
	if !r.Enabled() {
		return
	}
	r.limited = true
	r.tickLimited = r.tick
	r.cachedLimited.Store(true)
}

// RateLimited returns whether proposals should be rate-limited. Uses
// hysteresis with tick-based debouncing to prevent thrashing.
//
// This method is NOT safe for concurrent access. It must only be called
// by the single owning raft goroutine. Client goroutines should call
// IsLimited() instead.
func (r *InMemRateLimiter) RateLimited() bool {
	if !r.Enabled() {
		return false
	}
	counted := r.countedBytes()
	if counted == 0 {
		// Nothing is held anywhere: admit at once, debounce aside. The
		// release leaves no debounce behind it either: the one entry it
		// admits may fill the shard, and the next check must be able to
		// limit it at once.
		// That holds also when the limiter released earlier, below 70
		// percent, and left that release's tick as the debounce.
		r.limited = false
		r.tickLimited = 0
		r.cachedLimited.Store(false)
		return false
	}
	limited := r.limitedBy(counted)
	if limited != r.limited {
		if r.tickLimited == 0 || r.tick-r.tickLimited > ChangeTickThreshold {
			r.limited = limited
			r.tickLimited = r.tick
		}
	}
	r.cachedLimited.Store(r.limited)
	return r.limited
}

// IsLimited returns the cached rate-limited state. Safe for concurrent
// access from multiple goroutines. The cached state is updated by
// LimitNow(), Reset(), and RateLimited(), which must be called
// periodically by the owning (single-writer) raft goroutine.
func (r *InMemRateLimiter) IsLimited() bool {
	return r.cachedLimited.Load()
}

// countedBytes returns the largest counted size: the local held bytes or
// any live follower report.
func (r *InMemRateLimiter) countedBytes() uint64 {
	maxSz := r.rl.HeldBytes()
	for _, fs := range r.followerSizes {
		if fs.inMemLogSize > maxSz {
			maxSz = fs.inMemLogSize
		}
	}
	return maxSz
}

// BelowRelease reports whether sz is a size a limited replica is released
// at: less than 70% of the limit. A replica that holds nothing is below the
// level of any limit, however small. It is the one definition of the release
// level: the limiter applies it to the largest counted size, and a quiesced
// follower to its own, to know when its last reports to the leader begin
// (ReportLifetime). Safe for concurrent access.
func (r *InMemRateLimiter) BelowRelease(sz uint64) bool {
	// 70% of the limit, rounded up: a whole number of bytes is below the
	// exact value if and only if it is below the next whole number. The
	// limit is divided first, because seven times it can pass the uint64
	// maximum.
	tens, rest := r.rl.maxSize/10, r.rl.maxSize%10
	return sz < tens*7+(rest*7+9)/10
}

// limitedBy performs the raw threshold check on the largest counted size
// with asymmetric thresholds (100% to become limited, 70% to become
// unlimited).
func (r *InMemRateLimiter) limitedBy(maxSz uint64) bool {
	if r.limited {
		// To exit rate limiting: require all sizes below the release level.
		return !r.BelowRelease(maxSz)
	}
	// To enter rate limiting: any size above 100%.
	return maxSz > r.rl.maxSize
}

// gc removes follower states not updated within ReportLifetime report
// intervals.
func (r *InMemRateLimiter) gc() {
	ttl := ReportLifetime * r.reportInterval
	for id, fs := range r.followerSizes {
		if r.tick-fs.tick > ttl {
			delete(r.followerSizes, id)
		}
	}
}
