// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// addressOwnerWait bounds every wait of the tests in this file.
const addressOwnerWait = 20 * time.Second

// heldRollback is a membership proposal a deadline sweep has claimed and whose
// address rollback waits in testHookBeforePreRegisterRollback.
type heldRollback struct {
	proceed func()
	swept   chan struct{}
}

// finish lets the rollback run and waits for the sweep to end.
func (r *heldRollback) finish(t *testing.T) {
	t.Helper()
	r.proceed()
	select {
	case <-r.swept:
	case <-time.After(addressOwnerWait):
		t.Errorf("the rollback did not finish within %v", addressOwnerWait)
	}
}

// sweepAndHoldRollback expires every pending proposal of ns and returns once
// the first rollback waits. Later rollbacks run through.
func sweepAndHoldRollback(t *testing.T, h *Host, ns *nodeState) *heldRollback {
	t.Helper()
	claimed, proceed := make(chan struct{}), make(chan struct{})
	r := &heldRollback{
		proceed: sync.OnceFunc(func() { close(proceed) }),
		swept:   make(chan struct{}),
	}
	// Not a sync.Once: its other callers would wait for the first one too.
	var started atomic.Bool
	testHookBeforePreRegisterRollback = func(proto.ConfigChange) {
		if started.CompareAndSwap(false, true) {
			close(claimed)
			<-proceed
		}
	}
	t.Cleanup(func() {
		r.finish(t)
		testHookBeforePreRegisterRollback = nil
	})
	go func() {
		defer close(r.swept)
		h.sweepPendingProposals(ns, time.Now().Add(time.Hour))
	}()
	select {
	case <-claimed:
	case <-time.After(addressOwnerWait):
		t.Errorf("no rollback started within %v", addressOwnerWait)
	}
	return r
}

// beforeNextDelivery runs fn in the next membership proposal, after its
// address is registered and before its entry reaches the step worker. fn runs
// on the goroutine of the proposal.
func beforeNextDelivery(t *testing.T, fn func()) {
	t.Helper()
	testHookBeforeConfigChangeDeliver = func(proto.ConfigChange) {
		testHookBeforeConfigChangeDeliver = nil
		fn()
	}
	t.Cleanup(func() { testHookBeforeConfigChangeDeliver = nil })
}

// requireAddress checks the registry entry of replica in shard 1; an empty
// want means no entry.
func requireAddress(t *testing.T, h *Host, replica uint64, want, when string) {
	t.Helper()
	got, err := h.registry.Resolve(1, replica)
	if want == "" {
		if err == nil {
			t.Errorf("Resolve(1, %d) %s = %q, want no address", replica, when, got)
		}
		return
	}
	if err != nil || got != want {
		t.Errorf("Resolve(1, %d) %s = %q, %v, want %q", replica, when, got, err, want)
	}
}

// restartSingleVoterShard stops shard 1 and starts it again on its kept log.
func restartSingleVoterShard(t *testing.T, h *Host) {
	t.Helper()
	if err := h.StopShard(1); err != nil {
		t.Errorf("StopShard: %v", err)
		return
	}
	scfg := testShardConfig(1, 1)
	scfg.CheckQuorum = config.BoolPtr(false)
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, scfg); err != nil {
		t.Errorf("StartShard on the kept log: %v", err)
		return
	}
	if !waitUntil(addressOwnerWait, func() bool {
		info, err := h.ShardInfo(1)
		return err == nil && info.IsLeader
	}) {
		t.Errorf("the restarted shard did not elect itself within %v", addressOwnerWait)
	}
}

// TestAddressOwner_StopShardRemovesSpeculativeAddress checks that StopShard
// removes an address only an uncommitted add registered, while the rollback of
// that add has not run yet, and that the late rollback leaves it removed.
func TestAddressOwner_StopShardRemovesSpeculativeAddress(t *testing.T) {
	h := startSingleVoterShard(t)
	ns := testLoadNode(h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), addressOwnerWait)
	defer cancel()

	var held *heldRollback
	beforeNextDelivery(t, func() {
		requireAddress(t, h, 2, "127.0.0.1:6301", "before the stop")
		held = sweepAndHoldRollback(t, h, ns)
		if err := h.StopShard(1); err != nil {
			t.Errorf("StopShard: %v", err)
		}
		requireAddress(t, h, 2, "", "after the stop")
	})
	if rs, err := h.RequestAddObserver(ctx, 1, 2, "127.0.0.1:6301", 0); err == nil {
		rs.Release()
		t.Error("the add on the stopped shard succeeded, want an error")
	}
	held.finish(t)
	requireAddress(t, h, 2, "", "after the late rollback")
}

// TestAddressOwner_LateRollbackLeavesRestartedShard checks that a rollback of
// a stopped incarnation changes no address of the restarted shard.
func TestAddressOwner_LateRollbackLeavesRestartedShard(t *testing.T) {
	t.Run("same address added again", func(t *testing.T) {
		const addr = "127.0.0.1:6302"
		h := startSingleVoterShard(t)
		ns := testLoadNode(h, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
		defer cancel()

		var held *heldRollback
		beforeNextDelivery(t, func() {
			held = sweepAndHoldRollback(t, h, ns)
			restartSingleVoterShard(t, h)
			if err := h.SyncRequestAddObserver(ctx, 1, 2, addr, 0); err != nil {
				t.Errorf("SyncRequestAddObserver on the restarted shard: %v", err)
			}
		})
		if rs, err := h.RequestAddObserver(ctx, 1, 2, addr, 0); err == nil {
			rs.Release()
			t.Error("the add on the stopped incarnation succeeded, want an error")
		}
		held.finish(t)
		requireAddress(t, h, 2, addr, "after the late rollback")
	})

	t.Run("member removed", func(t *testing.T) {
		const addr = "127.0.0.1:6303"
		h := startSingleVoterShard(t)
		ns := testLoadNode(h, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
		defer cancel()
		if err := h.SyncRequestAddObserver(ctx, 1, 2, addr, 0); err != nil {
			t.Fatalf("SyncRequestAddObserver: %v", err)
		}

		var held *heldRollback
		beforeNextDelivery(t, func() {
			held = sweepAndHoldRollback(t, h, ns)
			restartSingleVoterShard(t, h)
			if err := h.SyncRequestRemoveNode(ctx, 1, 2, 0); err != nil {
				t.Errorf("SyncRequestRemoveNode on the restarted shard: %v", err)
			}
		})
		if rs, err := h.RequestAddNode(ctx, 1, 2, "127.0.0.1:6304", 0); err == nil {
			rs.Release()
			t.Error("the promotion on the stopped incarnation succeeded, want an error")
		}
		held.finish(t)
		requireAddress(t, h, 2, "", "after the late rollback")
	})
}

// TestAddressOwner_LaterProposalOwnsAddress registers the address of one
// replica from two proposals of the same incarnation. The first one's late
// rollback must leave the second one's address, and the second one's rollback
// must not put the first one's back, because it never committed.
func TestAddressOwner_LaterProposalOwnsAddress(t *testing.T) {
	const firstAddr = "127.0.0.1:6305"
	for _, tc := range []struct{ name, addr string }{
		{"same address", firstAddr},
		{"other address", "127.0.0.1:6306"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startSingleVoterShard(t)
			ns := testLoadNode(h, 1)
			ctx, cancel := context.WithTimeout(context.Background(), addressOwnerWait)
			defer cancel()

			// The first sweep goes on after its rollback and may still see the
			// second proposal, so that one expires hours later.
			laterCtx, cancelLater := context.WithTimeout(context.Background(), 3*time.Hour)
			defer cancelLater()

			beforeNextDelivery(t, func() {
				held := sweepAndHoldRollback(t, h, ns)
				beforeNextDelivery(t, func() {
					held.finish(t)
					requireAddress(t, h, 2, tc.addr, "after the first rollback")
					h.sweepPendingProposals(ns, time.Now().Add(4*time.Hour))
					requireAddress(t, h, 2, "", "after both rollbacks")
				})
				if rs, err := h.RequestAddObserver(laterCtx, 1, 2, tc.addr, 0); err != nil {
					t.Errorf("second RequestAddObserver: %v", err)
				} else {
					rs.Release()
				}
			})
			rs, err := h.RequestAddObserver(ctx, 1, 2, firstAddr, 0)
			if err != nil {
				t.Fatalf("first RequestAddObserver: %v", err)
			}
			rs.Release()
			ns.lifecycleMu.Lock()
			defer ns.lifecycleMu.Unlock()
			if n := len(ns.speculativeAddrs); n != 0 {
				t.Errorf("%d speculative addresses recorded after both proposals failed, want 0", n)
			}
		})
	}
}

// updateGateSM is a state machine whose every Update reports on entered and
// waits for a value on release or its close.
type updateGateSM struct {
	mockStateMachine
	entered chan struct{}
	release chan struct{}
}

func (s *updateGateSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	return s.mockStateMachine.Update(ctx, entries, results)
}

// waitEntered returns once an Update waits for its release.
func (s *updateGateSM) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-s.entered:
	case <-time.After(addressOwnerWait):
		t.Fatalf("no apply reached the state machine within %v", addressOwnerWait)
	}
}

// TestAddressOwner_CommittedAddressStaysBeforeApply expires an add after it
// committed and while an earlier entry still holds the apply. The host has not
// recorded the member then, but the rollback must leave its address.
func TestAddressOwner_CommittedAddressStaysBeforeApply(t *testing.T) {
	const addr = "127.0.0.1:6307"
	gate := &updateGateSM{entered: make(chan struct{}, 8), release: make(chan struct{})}
	open := sync.OnceFunc(func() { close(gate.release) })

	h := newTestHost(t)
	t.Cleanup(open)
	scfg := testShardConfig(1, 1)
	scfg.CheckQuorum = config.BoolPtr(false)
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false,
		func(_, _ uint64) interface{} { return gate }, scfg); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, 1)
	ns := testLoadNode(h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
	defer cancel()

	// A shard commits nothing new while a batch applies, so the add has to
	// commit in one batch with an entry that holds the apply: both are proposed
	// while the first entry holds it.
	for _, cmd := range []string{"first", "second"} {
		rs, err := h.Propose(ctx, 1, []byte(cmd))
		if err != nil {
			t.Fatalf("Propose(%s): %v", cmd, err)
		}
		defer rs.Release()
		if cmd == "first" {
			gate.waitEntered(t)
		}
	}

	add, err := h.RequestAddObserver(ctx, 1, 2, addr, 0)
	if err != nil {
		t.Fatalf("RequestAddObserver: %v", err)
	}
	defer add.Release()
	gate.release <- struct{}{}
	gate.waitEntered(t)
	if !waitUntil(addressOwnerWait, func() bool { return ns.peer.IsMember(2) }) {
		t.Fatalf("the add did not commit within %v", addressOwnerWait)
	}
	ns.nodesMu.RLock()
	_, applied := ns.nodes[2]
	ns.nodesMu.RUnlock()
	if applied {
		t.Fatal("fixture: the add applied while the apply was held")
	}

	h.sweepPendingProposals(ns, time.Now().Add(time.Hour))
	if _, err := add.Result(); err == nil {
		t.Error("the expired add succeeded, want an error")
	}
	requireAddress(t, h, 2, addr, "after the rollback of a committed add")

	open()
	waitAddApplied(t, ns, 0, 2, addr, addressOwnerWait)
	requireAddress(t, h, 2, addr, "after the apply")
}
