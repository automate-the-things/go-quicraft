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
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// waitUntil polls cond until it returns true or the timeout expires,
// yielding the processor between polls. Returns false on timeout.
func waitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		runtime.Gosched()
	}
}

// ---------------------------------------------------------------------------
// sweepPendingReads must expire a batch key's unreachable aliases
// ---------------------------------------------------------------------------

// TestSweepPendingReads_ExpiresUnconfirmedAliasGroup is a regression
// test. Coalesced ReadIndex alias keys are reachable ONLY through the batch
// key's pendingRead: OnReadyToRead looks up the batch key and walks
// pr.aliases. When every read of the batch is past its deadline, one sweep
// expires the whole unconfirmed group and every RequestState returns to the
// pool. TestSweepPendingReads_DeadlineLessAliasOutlivesBatchKey covers the
// alias with no deadline.
func TestSweepPendingReads_ExpiresUnconfirmedAliasGroup(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	pool := NewRequestStatePool()

	// Batch key and both aliases with passed deadlines: nothing waits on
	// the batch any more, so the whole group expires and the map empties.
	deadline := time.Now().Add(-1 * time.Second)
	batchRS := newRequestState(pool, 100, deadline, true)
	alias1RS := newRequestState(pool, 101, deadline, true)
	alias2RS := newRequestState(pool, 102, deadline, true)
	batchRS.acquireRef()
	alias1RS.acquireRef()
	alias2RS.acquireRef()

	ns.pendingReadsMu.Lock()
	ns.pendingReads[100] = &pendingRead{rs: batchRS, aliases: []uint64{101, 102}}
	ns.pendingReads[101] = &pendingRead{rs: alias1RS}
	ns.pendingReads[102] = &pendingRead{rs: alias2RS}
	ns.pendingReadsMu.Unlock()
	h.addPendingOp()
	h.addPendingOp()
	h.addPendingOp()

	h.sweepExpiredPending()

	for i, rs := range []*RequestState{batchRS, alias1RS, alias2RS} {
		select {
		case result := <-rs.ResultC():
			if !errors.Is(result.Err, ErrTimeout) {
				t.Errorf("read %d result.Err = %v, want ErrTimeout", i, result.Err)
			}
		default:
			t.Fatalf("read %d was not completed", i)
		}
		rs.Release()
	}

	ns.pendingReadsMu.Lock()
	remaining := len(ns.pendingReads)
	ns.pendingReadsMu.Unlock()
	if remaining != 0 {
		t.Errorf("pendingReads has %d entries, want 0", remaining)
	}
	if got := h.pendingOps.Load(); got != 0 {
		t.Errorf("pendingOps = %d, want 0", got)
	}
}

// TestSweepPendingReads_LaterAliasSurvivesBatchKeyExpiry: when the first
// read of a batch expires, its caller gets ErrTimeout and its entry and
// pending operation are released, while the first alias with a later or no
// deadline takes its place under the batch key. The batch's confirmation then
// completes every alias that still waits.
func TestSweepPendingReads_LaterAliasSurvivesBatchKeyExpiry(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	ns.lastApplied.Store(10)
	pool := NewRequestStatePool()

	batchRS := newRequestState(pool, 110, time.Now().Add(-time.Second), true)
	laterRS := newRequestState(pool, 111, time.Now().Add(time.Hour), true)
	noDeadlineRS := newRequestState(pool, 112, time.Time{}, true)
	for _, rs := range []*RequestState{batchRS, laterRS, noDeadlineRS} {
		rs.acquireRef()
		h.addPendingOp()
	}
	ns.pendingReadsMu.Lock()
	ns.pendingReads[110] = &pendingRead{rs: batchRS, aliases: []uint64{111, 112}}
	ns.pendingReads[111] = &pendingRead{rs: laterRS}
	ns.pendingReads[112] = &pendingRead{rs: noDeadlineRS}
	ns.pendingReadsMu.Unlock()

	h.sweepExpiredPending()
	h.sweepExpiredPending()

	select {
	case result := <-batchRS.ResultC():
		if !errors.Is(result.Err, ErrTimeout) {
			t.Fatalf("expired batch read: err = %v, want ErrTimeout", result.Err)
		}
	default:
		t.Fatal("expired batch read was not completed")
	}
	for i, rs := range []*RequestState{laterRS, noDeadlineRS} {
		select {
		case result := <-rs.ResultC():
			t.Fatalf("alias %d ended with the batch key's expiry: %v", i, result.Err)
		default:
		}
	}
	ns.pendingReadsMu.Lock()
	pr, ok := ns.pendingReads[110]
	entries := len(ns.pendingReads)
	ns.pendingReadsMu.Unlock()
	if !ok || pr.rs != laterRS {
		t.Fatal("the first waiting alias must take the expired read's place under the batch key")
	}
	if entries != 2 {
		t.Errorf("pendingReads has %d entries, want 2: one per read that still waits", entries)
	}
	if got := h.pendingOps.Load(); got != 2 {
		t.Errorf("pendingOps = %d, want 2: the expired read holds none", got)
	}

	cb := &hostEngineCallback{h: h}
	cb.OnReadyToRead(1, []proto.ReadyToRead{{Key: 110, Index: 5}})

	for i, rs := range []*RequestState{laterRS, noDeadlineRS} {
		select {
		case result := <-rs.ResultC():
			if result.Err != nil || result.Value != 5 {
				t.Errorf("alias %d: result = %+v, want read index 5 and no error", i, result)
			}
		default:
			t.Fatalf("alias %d was not completed by the batch's confirmation", i)
		}
	}
	for _, rs := range []*RequestState{batchRS, laterRS, noDeadlineRS} {
		rs.Release()
	}
	ns.pendingReadsMu.Lock()
	remaining := len(ns.pendingReads)
	ns.pendingReadsMu.Unlock()
	if remaining != 0 {
		t.Errorf("pendingReads has %d entries, want 0", remaining)
	}
	if got := h.pendingOps.Load(); got != 0 {
		t.Errorf("pendingOps = %d, want 0", got)
	}
}

// TestSweepPendingReads_DeadlineLessAliasOutlivesBatchKey: an alias with no
// deadline whose batch key expired is not left without an entry the batch's
// answer can reach. It waits under the batch key, holding the batch's only
// entry and pending operation, and ends with whatever ends the batch. The
// expired read's caller, which already has its ErrTimeout, gets nothing more.
func TestSweepPendingReads_DeadlineLessAliasOutlivesBatchKey(t *testing.T) {
	const batchKey, aliasKey = 120, 121
	leaderChange := &NotLeaderError{ShardID: 1, LeaderID: 2}
	confirm := []proto.ReadyToRead{{Key: batchKey, Index: 5}}
	tests := map[string]struct {
		applied uint64
		end     func(h *Host, ns *nodeState)
		wantErr error
	}{
		"confirmed and applied": {
			applied: 10,
			end: func(h *Host, _ *nodeState) {
				(&hostEngineCallback{h: h}).OnReadyToRead(1, confirm)
			},
		},
		"confirmed before applied": {
			end: func(h *Host, _ *nodeState) {
				cb := &hostEngineCallback{h: h}
				cb.OnReadyToRead(1, confirm)
				cb.OnApplied(1, []proto.Entry{{Key: 999, Index: 5}}, []sm.Result{{}})
			},
		},
		"batch failed": {
			end: func(h *Host, _ *nodeState) {
				(&hostEngineCallback{h: h}).OnReadIndexFailed(1, []uint64{batchKey}, ErrReadIndexNotReady)
			},
			wantErr: ErrReadIndexNotReady,
		},
		"leader change": {
			end:     func(h *Host, ns *nodeState) { h.failLeaderChangeRequests(ns, leaderChange) },
			wantErr: leaderChange,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			h := newTestHost(t)
			addTestNodeState(h, 1, 1)
			ns := testLoadNode(h, 1)
			ns.lastApplied.Store(tc.applied)
			pool := NewRequestStatePool()

			now := time.Now()
			batchRS := registerTestRead(h, ns, pool, batchKey, now.Add(-time.Second))
			aliasRS := registerTestRead(h, ns, pool, aliasKey, time.Time{})
			cb := &hostEngineCallback{h: h}
			cb.OnReadIndexBatched(1, batchKey, []uint64{aliasKey})

			for range 3 {
				now = now.Add(time.Hour)
				h.sweepPendingReads(ns, now)
			}
			if result, ok := batchRS.pollResult(); !ok || !errors.Is(result.Err, ErrTimeout) {
				t.Fatalf("expired read: result = %+v, delivered = %v, want ErrTimeout", result, ok)
			}
			if result, ok := aliasRS.pollResult(); ok {
				t.Fatalf("alias ended with the batch key's expiry: %+v", result)
			}
			ns.pendingReadsMu.Lock()
			entries := len(ns.pendingReads)
			ns.pendingReadsMu.Unlock()
			if got := h.pendingOps.Load(); entries != 1 || got != 1 {
				t.Errorf("batch holds %d entries and %d pending operations, want 1 and 1", entries, got)
			}

			tc.end(h, ns)

			result, ok := aliasRS.pollResult()
			if !ok {
				t.Fatal("alias was not reached through the batch key")
			}
			if tc.wantErr != nil {
				if !errors.Is(result.Err, tc.wantErr) {
					t.Errorf("alias: err = %v, want %v", result.Err, tc.wantErr)
				}
			} else if result.Err != nil || result.Value != 5 {
				t.Errorf("alias: result = %+v, want read index 5 and no error", result)
			}
			if result, ok := batchRS.pollResult(); ok {
				t.Errorf("expired read got a second result: %+v", result)
			}
			batchRS.Release()
			aliasRS.Release()
			ns.pendingReadsMu.Lock()
			remaining := len(ns.pendingReads)
			ns.pendingReadsMu.Unlock()
			if remaining != 0 {
				t.Errorf("pendingReads has %d entries, want 0", remaining)
			}
			if got := h.pendingOps.Load(); got != 0 {
				t.Errorf("pendingOps = %d, want 0", got)
			}
		})
	}
}

// TestSweepPendingReads_KeepsConfirmedAliases verifies the alias sweep leaves
// CONFIRMED aliases in place when their batch key expires: a confirmed
// alias carries its own readIndex and is independently completable by the
// OnApplied read scan, so timing it out would discard a read that is about
// to resolve legitimately.
func TestSweepPendingReads_KeepsConfirmedAliases(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	pool := NewRequestStatePool()

	deadline := time.Now().Add(-1 * time.Second)
	batchRS := newRequestState(pool, 200, deadline, true)
	aliasRS := newRequestState(pool, 201, time.Time{}, true)
	batchRS.acquireRef()
	aliasRS.acquireRef()

	// Confirmation happens for the batch key and all aliases atomically
	// under pendingReadsMu (OnReadyToRead), so a confirmed alias always
	// coexists with a confirmed batch entry.
	ns.pendingReadsMu.Lock()
	ns.pendingReads[200] = &pendingRead{rs: batchRS, aliases: []uint64{201}, confirmed: true, readIndex: 7}
	ns.pendingReads[201] = &pendingRead{rs: aliasRS, confirmed: true, readIndex: 7}
	ns.pendingReadsMu.Unlock()
	h.addPendingOp()
	h.addPendingOp()

	h.sweepExpiredPending()

	// The expired batch key is gone; the confirmed alias survives.
	ns.pendingReadsMu.Lock()
	_, batchPresent := ns.pendingReads[200]
	_, aliasPresent := ns.pendingReads[201]
	ns.pendingReadsMu.Unlock()
	if batchPresent {
		t.Error("expired batch key should have been removed")
	}
	if !aliasPresent {
		t.Fatal("confirmed alias must survive the batch key's expiry (OnApplied completes it)")
	}

	// The OnApplied read scan completes the surviving confirmed alias.
	cb := &hostEngineCallback{h: h}
	cb.OnApplied(1, []proto.Entry{{Key: 999, Index: 8}}, []sm.Result{{}})

	select {
	case result := <-aliasRS.ResultC():
		if result.Err != nil {
			t.Errorf("alias result.Err = %v, want nil", result.Err)
		}
		if result.Value != 7 {
			t.Errorf("alias result.Value = %d, want readIndex 7", result.Value)
		}
	default:
		t.Fatal("confirmed alias was not completed by OnApplied")
	}
	batchRS.Release()
	aliasRS.Release()
}

// TestOnReadIndexBatched_BatchKeyAlreadyRemovedPromotesAlias covers the
// edge where the batch key was swept BEFORE the aliases could attach to it:
// the raft confirmation arrives keyed by the batch key, so the first alias
// still pending takes its place and the batch's confirmation completes every
// alias, instead of failing reads whose own deadlines have not passed.
func TestOnReadIndexBatched_BatchKeyAlreadyRemovedPromotesAlias(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	ns.lastApplied.Store(10)
	pool := NewRequestStatePool()

	now := time.Now()
	batchRS := newRequestState(pool, 300, now.Add(-time.Second), true)
	aliasRS := newRequestState(pool, 301, time.Time{}, true)
	alias2RS := newRequestState(pool, 302, now.Add(time.Hour), true)
	for _, rs := range []*RequestState{batchRS, aliasRS, alias2RS} {
		rs.acquireRef()
		h.addPendingOp()
	}
	ns.pendingReadsMu.Lock()
	ns.pendingReads[300] = &pendingRead{rs: batchRS}
	ns.pendingReads[301] = &pendingRead{rs: aliasRS}
	ns.pendingReads[302] = &pendingRead{rs: alias2RS}
	ns.pendingReadsMu.Unlock()

	// The batch key expires before its aliases are attached.
	h.sweepPendingReads(ns, now)
	if result, err := batchRS.Result(); !errors.Is(err, ErrTimeout) {
		t.Fatalf("batch key read: result = %+v, err = %v, want ErrTimeout", result, err)
	}
	ns.pendingReadsMu.Lock()
	_, batchKept := ns.pendingReads[300]
	ns.pendingReadsMu.Unlock()
	if batchKept {
		t.Fatal("expired batch key with no aliases yet was kept by the sweep")
	}
	batchRS.Release()

	cb := &hostEngineCallback{h: h}
	cb.OnReadIndexBatched(1, 300, []uint64{301, 302})

	for i, rs := range []*RequestState{aliasRS, alias2RS} {
		select {
		case result := <-rs.ResultC():
			t.Fatalf("alias %d ended before the batch was answered: %v", i, result.Err)
		default:
		}
	}
	ns.pendingReadsMu.Lock()
	_, underBatch := ns.pendingReads[300]
	ns.pendingReadsMu.Unlock()
	if !underBatch {
		t.Fatal("no entry under the batch key: the confirmation could reach no alias")
	}

	cb.OnReadyToRead(1, []proto.ReadyToRead{{Key: 300, Index: 4}})
	for i, rs := range []*RequestState{aliasRS, alias2RS} {
		select {
		case result := <-rs.ResultC():
			if result.Err != nil || result.Value != 4 {
				t.Errorf("alias %d: result = %+v, want read index 4", i, result)
			}
		default:
			t.Fatalf("alias %d was not completed by the batch's confirmation", i)
		}
		rs.Release()
	}
	ns.pendingReadsMu.Lock()
	remaining := len(ns.pendingReads)
	ns.pendingReadsMu.Unlock()
	if remaining != 0 {
		t.Errorf("pendingReads has %d entries, want 0", remaining)
	}
	if got := h.pendingOps.Load(); got != 0 {
		t.Errorf("pendingOps = %d, want 0", got)
	}
}

// registerTestRead registers a pending read for key on ns, as the read path
// does: one reference and one pending operation per read.
func registerTestRead(h *Host, ns *nodeState, pool *sync.Pool, key uint64, deadline time.Time) *RequestState {
	rs := newRequestState(pool, key, deadline, true)
	rs.acquireRef()
	h.addPendingOp()
	ns.pendingReadsMu.Lock()
	ns.pendingReads[key] = &pendingRead{rs: rs}
	ns.pendingReadsMu.Unlock()
	return rs
}

// assertAliasWaitsForBatch attaches alias to the absent batchKey and checks
// that the alias keeps waiting, that the batch's confirmation completes it,
// and that its reference and pending operation are released once.
func assertAliasWaitsForBatch(t *testing.T, h *Host, ns *nodeState, batchKey, aliasKey uint64, aliasRS *RequestState) {
	t.Helper()
	cb := &hostEngineCallback{h: h}
	cb.OnReadIndexBatched(1, batchKey, []uint64{aliasKey})
	select {
	case result := <-aliasRS.ResultC():
		t.Fatalf("alias ended before the batch was answered: %v", result.Err)
	default:
	}
	ns.pendingReadsMu.Lock()
	_, underBatch := ns.pendingReads[batchKey]
	ns.pendingReadsMu.Unlock()
	if !underBatch {
		t.Fatal("no entry under the batch key: the confirmation could reach no alias")
	}
	cb.OnReadyToRead(1, []proto.ReadyToRead{{Key: batchKey, Index: 4}})
	select {
	case result := <-aliasRS.ResultC():
		if result.Err != nil || result.Value != 4 {
			t.Errorf("alias: result = %+v, want read index 4", result)
		}
	default:
		t.Fatal("alias was not completed by the batch's confirmation")
	}
	aliasRS.Release()
	ns.pendingReadsMu.Lock()
	remaining := len(ns.pendingReads)
	ns.pendingReadsMu.Unlock()
	if remaining != 0 {
		t.Errorf("pendingReads has %d entries, want 0", remaining)
	}
	if got := h.pendingOps.Load(); got != 0 {
		t.Errorf("pendingOps = %d, want 0", got)
	}
}

// TestOnReadIndexBatched_BatchKeySweptEarlierPromotesAlias: a batch key an
// earlier sweep than the latest removed still has its confirmation coming
// (the key is submitted to raft after the aliases attach), so a later read
// of the batch waits for it instead of ending with ErrTimeout.
func TestOnReadIndexBatched_BatchKeySweptEarlierPromotesAlias(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	ns.lastApplied.Store(10)
	pool := NewRequestStatePool()

	now := time.Now()
	aRS := registerTestRead(h, ns, pool, 400, now.Add(-time.Second))
	bRS := registerTestRead(h, ns, pool, 401, now.Add(time.Hour))
	h.sweepPendingReads(ns, now)
	h.sweepPendingReads(ns, now)
	if _, err := aRS.Result(); !errors.Is(err, ErrTimeout) {
		t.Fatalf("batch key read: err = %v, want ErrTimeout", err)
	}
	aRS.Release()
	assertAliasWaitsForBatch(t, h, ns, 400, 401, bRS)
}

// TestOnReadIndexBatched_BatchKeyFailedByLeaderChangePromotesAlias: a batch
// key a leader change failed while it was still queued is submitted to raft
// after the aliases attach, so a later read of the batch waits for that
// submission's confirmation instead of ending with ErrTimeout.
func TestOnReadIndexBatched_BatchKeyFailedByLeaderChangePromotesAlias(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	ns.lastApplied.Store(10)
	pool := NewRequestStatePool()

	aRS := registerTestRead(h, ns, pool, 410, time.Now().Add(time.Hour))
	h.failLeaderChangeRequests(ns, &NotLeaderError{ShardID: 1, LeaderID: 2})
	var nle *NotLeaderError
	if _, err := aRS.Result(); !errors.As(err, &nle) {
		t.Fatalf("batch key read: err = %v, want NotLeaderError", err)
	}
	aRS.Release()
	cRS := registerTestRead(h, ns, pool, 411, time.Now().Add(time.Hour))
	assertAliasWaitsForBatch(t, h, ns, 410, 411, cRS)
}

// TestOnReadIndexBatched_PromotedExpiredReadEndsAtSweep: a promoted read whose
// deadline has passed ends at the next sweep while a later read attached to
// it still waits for the batch's confirmation; each reference and pending
// operation is released once.
func TestOnReadIndexBatched_PromotedExpiredReadEndsAtSweep(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	ns.lastApplied.Store(10)
	pool := NewRequestStatePool()

	now := time.Now()
	aRS := registerTestRead(h, ns, pool, 420, now.Add(-time.Second))
	h.sweepPendingReads(ns, now)
	aRS.Release()
	bRS := registerTestRead(h, ns, pool, 421, now.Add(time.Second))
	cRS := registerTestRead(h, ns, pool, 422, now.Add(time.Hour))
	cb := &hostEngineCallback{h: h}
	cb.OnReadIndexBatched(1, 420, []uint64{421, 422})

	h.sweepPendingReads(ns, now.Add(2*time.Second))
	if _, err := bRS.Result(); !errors.Is(err, ErrTimeout) {
		t.Fatalf("promoted read past its deadline: err = %v, want ErrTimeout", err)
	}
	bRS.Release()
	select {
	case result := <-cRS.ResultC():
		t.Fatalf("later read ended with the promoted one: %v", result.Err)
	default:
	}
	cb.OnReadyToRead(1, []proto.ReadyToRead{{Key: 420, Index: 4}})
	select {
	case result := <-cRS.ResultC():
		if result.Err != nil || result.Value != 4 {
			t.Errorf("later read: result = %+v, want read index 4", result)
		}
	default:
		t.Fatal("later read was not completed by the batch's confirmation")
	}
	cRS.Release()
	ns.pendingReadsMu.Lock()
	remaining := len(ns.pendingReads)
	ns.pendingReadsMu.Unlock()
	if remaining != 0 {
		t.Errorf("pendingReads has %d entries, want 0", remaining)
	}
	if got := h.pendingOps.Load(); got != 0 {
		t.Errorf("pendingOps = %d, want 0", got)
	}
}

// ---------------------------------------------------------------------------
// Registration racing Host.Close must never orphan the caller
// ---------------------------------------------------------------------------

// TestPendingRegistration_CloseRace_CallerNeverOrphaned is a
// regression test: ReadIndex, RequestSnapshot, and config-change
// registrations racing Host.Close() must always resolve — either with
// ErrClosed from the post-store re-check, or with a completion from the
// close sweep — never leaving a deadline-less caller blocked forever.
func TestPendingRegistration_CloseRace_CallerNeverOrphaned(t *testing.T) {
	for iter := 0; iter < 8; iter++ {
		cfg := testHostConfig(t)
		h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost failed: %v", err)
		}
		members := map[uint64]string{1: "127.0.0.1:5000"}
		scfg := testShardConfig(1, 1)
		if err := h.StartShard(members, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard failed: %v", err)
		}
		waitForLeader(t, h, 1)

		ctx := context.Background()
		var wg sync.WaitGroup
		ops := []func() (*RequestState, error){
			func() (*RequestState, error) { return h.ReadIndex(ctx, 1) },
			func() (*RequestState, error) { return h.RequestSnapshot(ctx, 1, SnapshotOption{}) },
			func() (*RequestState, error) {
				return h.RequestAddNode(ctx, 1, uint64(100+iter), "127.0.0.1:9999", 0)
			},
			func() (*RequestState, error) { return h.ReadIndex(ctx, 1) },
		}
		for _, op := range ops {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rs, opErr := op()
				if opErr != nil {
					return // rejected synchronously — nothing pending
				}
				select {
				case <-rs.ResultC():
					// resolved (success, ErrClosed, timeout, ...)
				case <-time.After(20 * time.Second):
					t.Error("registration racing Close was orphaned — caller blocked forever")
				}
				rs.Release()
			}()
		}
		// Close races in-flight ReadIndex, RequestSnapshot and
		// RequestAddNode on purpose. When that work outlasts
		// ShutdownTimeout, Drain returning ErrShutdownTimeout is the
		// documented contract, not a failure: the property under test is
		// that no caller is orphaned and every pending registration is
		// released, which the guard above and the pendingOps check below
		// assert. Any other Close error still fails the test.
		if err := h.Close(); err != nil && !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("Close failed: %v", err)
		}
		wg.Wait()

		if got := h.pendingOps.Load(); got != 0 {
			t.Fatalf("iter %d: pendingOps = %d, want 0 after Close", iter, got)
		}
	}
}

// ---------------------------------------------------------------------------
// StartShard bootstrap failure must mark the nodeState stopped
// ---------------------------------------------------------------------------

// stashBootstrapLogDB fails SaveBootstrap after stashing the nodeState the
// Host published for the shard, so the test can assert its post-failure
// state.
type stashBootstrapLogDB struct {
	mockLogDB
	h       *Host
	stashed *nodeState
}

func (f *stashBootstrapLogDB) SaveBootstrap(shardID, replicaID uint64, bootstrap logdb.Bootstrap) error {
	if v, ok := f.h.nodes.Load(shardID); ok {
		if ns, nsOK := v.(*nodeState); nsOK {
			f.stashed = ns
		}
	}
	return errors.New("bootstrap write failed")
}

// TestStartShard_BootstrapFailureMarksNodeStateStopped is a
// regression test: the SaveBootstrap failure path deletes the node from
// h.nodes and the deferred rollback closes the state machine. A reader
// that resolved the nodeState just before the Delete must fail its
// stopped check instead of calling into the closing state machine, so
// ns.stopped must be set before the Delete (matching StopShard/Close).
func TestStartShard_BootstrapFailureMarksNodeStateStopped(t *testing.T) {
	cfg := testHostConfig(t)
	db := &stashBootstrapLogDB{mockLogDB: *newMockLogDB()}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	defer h.Close()
	db.h = h

	members := map[uint64]string{1: "127.0.0.1:5000"}
	scfg := testShardConfig(1, 1)
	err = h.StartShard(members, false, testCreateFunc, scfg)
	if !errors.Is(err, ErrLogDBWrite) {
		t.Fatalf("StartShard error = %v, want ErrLogDBWrite", err)
	}
	if db.stashed == nil {
		t.Fatal("SaveBootstrap never observed the published nodeState")
	}
	if !db.stashed.stopped.Load() {
		t.Fatal("nodeState.stopped = false after bootstrap failure; a racing reader could call into the closing state machine")
	}
}

// ---------------------------------------------------------------------------
// Queue-full rollbacks must claim with LoadAndDelete
// ---------------------------------------------------------------------------

// TestProposeEntry_QueueFullRollback_RacesSweeper is a regression
// test. With an unconditional Delete in the queue-full rollback, when the
// sweeper has already claimed and completed the entry the rollback still
// runs releaseRef (driving outstanding negative — the RequestState is
// permanently lost from the pool) and completePendingOp a second time
// (undercounting pendingOps so Drain can close early). With the
// LoadAndDelete claim, exactly one claimant rolls the entry back: the
// RequestState always returns to the pool with outstanding == 0 and
// pendingOps always balances back to exactly zero.
func TestProposeEntry_QueueFullRollback_RacesSweeper(t *testing.T) {
	cfg := testHostConfig(t)
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	defer h.Close()

	members := map[uint64]string{1: "127.0.0.1:5000"}
	scfg := testShardConfig(1, 1)
	if err := h.StartShard(members, false, testCreateFunc, scfg); err != nil {
		t.Fatalf("StartShard failed: %v", err)
	}
	waitForLeader(t, h, 1)

	ns := testLoadNode(h, 1)
	engNode := h.engine.GetNode(1)
	if engNode == nil {
		t.Fatal("engine node should not be nil")
	}

	// Park the step worker off this shard. DrainProposals is only ever
	// called from processReady, and processReady skips a node whose
	// recovering flag is set (a snapshot recovery owns the state machine).
	// That is exactly the production state in which the proposal queue
	// genuinely backs up, and it makes the fill below stick: without it the
	// worker drains the queue between the fill and the proposal, so the
	// queue-full rollback is only reached by luck.
	engNode.SetRecovering(true)
	defer func() {
		// Discard the entries the test injected before handing the queue
		// back to the step worker. Safe as the single consumer: the worker
		// still skips this node while recovering is set.
		engNode.DrainProposals(nil)
		engNode.SetRecovering(false)
	}()

	// Fill the proposal queue to its exact capacity through the real API.
	filled := 0
	for engNode.DeliverProposal([]proto.Entry{{Type: proto.EntryNormal}}) {
		filled++
	}
	if filled == 0 {
		t.Fatal("proposal queue rejected the first entry; nothing was filled")
	}

	// Pin the RequestState storage for this shard so every proposal below
	// uses the same object and its reference count can be inspected
	// directly. newRequestState resets the object on every handout, so the
	// production semantics are unchanged; only the pool's identity choice
	// is made deterministic.
	pool, storage := pinnedStatePool()
	ns.requestPool = pool

	if !waitUntil(5*time.Second, func() bool { return h.pendingOps.Load() == 0 }) {
		t.Fatalf("pendingOps = %d before the test began; baseline must be 0", h.pendingOps.Load())
	}

	// Hammer the sweeper concurrently with expired-deadline proposals that
	// hit the queue-full rollback. Every proposal registered with an
	// already-passed deadline is immediately eligible for the sweep, so the
	// sweep and the rollback race for the same claim.
	stop := make(chan struct{})
	var sweeperWG sync.WaitGroup
	// Deferred after h.Close, so it runs first: a failed check stops and
	// joins the sweeper before the host closes under it.
	var stopOnce sync.Once
	stopSweeper := func() {
		stopOnce.Do(func() {
			close(stop)
			sweeperWG.Wait()
		})
	}
	defer stopSweeper()
	sweeperWG.Add(1)
	go func() {
		defer sweeperWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				h.sweepExpiredPending()
			}
		}
	}()

	expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-1*time.Second))
	defer cancel()

	// Run until the sweeper has demonstrably won the claim race enough
	// times (that is the branch where an unconditional Delete double-rolls
	// back), bounded by a wall-clock deadline.
	const wantSweeperWins = 20
	rollbacks, sweeperWins := 0, 0
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && sweeperWins < wantSweeperWins {
		rs, propErr := h.proposeEntry(expiredCtx, ns, 1, proto.Entry{Type: proto.EntryNormal, Cmd: []byte("x")}, nil)
		// ErrDropped is the queue-overflow answer; ErrSystemBusy is the
		// global rate limiter, which is not what is being exercised here.
		if !errors.Is(propErr, ErrDropped) {
			if rs != nil {
				rs.Release()
			}
			t.Fatalf("proposeEntry with a full proposal queue: error = %v, want ErrDropped", propErr)
		}
		rollbacks++

		// Fence before inspecting the shared storage: both claim sites run
		// releaseRef immediately before completePendingOp, and the caller's
		// Release runs inside proposeEntry, so a zero pendingOps means the
		// RequestState has fully settled on both goroutines.
		if !waitUntil(5*time.Second, func() bool { return h.pendingOps.Load() == 0 }) {
			t.Fatalf("rollback %d: pendingOps = %d, want 0; the claimed entry was never completed",
				rollbacks, h.pendingOps.Load())
		}

		// Exactly one of the rollback and the sweeper claims the entry and
		// drops the pending-map reference, so the object always makes it
		// back to the pool. A double releaseRef drives outstanding to -1,
		// and tryRecycle then never puts the object back.
		if got := storage.outstanding.Load(); got != 0 {
			t.Fatalf("rollback %d: RequestState outstanding = %d, want 0; the rollback and the sweeper both dropped the pending-map reference", rollbacks, got)
		}
		if !storage.recycled.Load() {
			t.Fatalf("rollback %d: RequestState never returned to the pool (outstanding = %d, released = %v)",
				rollbacks, storage.outstanding.Load(), storage.released.Load())
		}
		if n := countSyncMap(&ns.pendingProposals); n != 0 {
			t.Fatalf("rollback %d: pendingProposals holds %d entries, want 0", rollbacks, n)
		}
		// The sweeper completes the RequestState when it wins the claim;
		// the rollback path never completes it. Under-counts when the
		// caller's Release beats the sweeper's complete, which only makes
		// this gate stricter.
		if storage.completed.Load() {
			sweeperWins++
		}
	}
	stopSweeper()

	if rollbacks == 0 {
		t.Fatal("no queue-full rollback was exercised")
	}
	if sweeperWins == 0 {
		t.Fatalf("the sweeper never won the claim race over %d rollbacks; the contended branch was not exercised", rollbacks)
	}
	t.Logf("queue-full rollbacks: %d (%d claimed by the sweeper)", rollbacks, sweeperWins)

	// Let in-flight sweeps quiesce, then require an exact balance: a double
	// completePendingOp undercounts the pending operations so Drain can
	// close early.
	if !waitUntil(5*time.Second, func() bool {
		h.sweepExpiredPending()
		return h.pendingOps.Load() == 0
	}) {
		t.Fatalf("pendingOps = %d after %d rollbacks (%d swept), want exactly 0",
			h.pendingOps.Load(), rollbacks, sweeperWins)
	}
}
