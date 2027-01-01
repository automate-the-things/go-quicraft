// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"errors"
	"fmt"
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

// waitingRollback is one rollback holdRollbacks holds until proceed.
type waitingRollback struct {
	claimed chan struct{}
	proceed func()
}

// waitClaimed returns once the rollback waits.
func (r *waitingRollback) waitClaimed(t *testing.T) {
	t.Helper()
	select {
	case <-r.claimed:
	case <-time.After(addressOwnerWait):
		t.Fatalf("no rollback started within %v", addressOwnerWait)
	}
}

// holdRollbacks makes each of the next n address rollbacks, in the order they
// start, wait for its proceed. Later ones run through. They belong to calls on
// h that add a voter, and the test cancels the context of those calls before it
// returns.
func holdRollbacks(t *testing.T, h *Host, n int) []*waitingRollback {
	t.Helper()
	held := make([]*waitingRollback, n)
	gates := make([]chan struct{}, n)
	for i := range held {
		gate := make(chan struct{})
		gates[i] = gate
		held[i] = &waitingRollback{claimed: make(chan struct{}), proceed: sync.OnceFunc(func() { close(gate) })}
	}
	var started atomic.Int64
	testHookBeforePreRegisterRollback = func(proto.ConfigChange) {
		if i := int(started.Add(1)) - 1; i < n {
			close(held[i].claimed)
			<-gates[i]
		}
	}
	t.Cleanup(func() {
		for _, r := range held {
			r.proceed()
		}
		// A test that failed can leave a call behind that has yet to read the
		// hook. Its context is canceled, so it ends.
		h.voterAddWG.Wait()
		testHookBeforePreRegisterRollback = nil
	})
	return held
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

// restartSingleVoterShard stops shard 1 and starts it again with scfg on its
// kept log.
func restartSingleVoterShard(t *testing.T, h *Host, scfg config.Config) {
	t.Helper()
	if err := h.StopShard(1); err != nil {
		t.Errorf("StopShard: %v", err)
		return
	}
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, scfg); err != nil {
		t.Errorf("StartShard on the kept log: %v", err)
		return
	}
	if !campaignUntilLeader(h, 1, addressOwnerWait) ||
		!waitUntil(addressOwnerWait, func() bool { return leadsReady(h) }) {
		t.Errorf("the restarted shard was not a ready leader within %v", addressOwnerWait)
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
// a stopped incarnation changes no address of the restarted shard. Two checks
// of the rollback refuse it, either of which is enough: the incarnation is
// stopped, and its teardown dropped the record.
func TestAddressOwner_LateRollbackLeavesRestartedShard(t *testing.T) {
	// Guards an address that has committed in the restarted shard: the late
	// rollback must not take it for the equal one its own proposal registered.
	t.Run("same address added again", func(t *testing.T) {
		const addr = "127.0.0.1:6302"
		h := startSingleVoterShard(t)
		ns := testLoadNode(h, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
		defer cancel()

		var held *heldRollback
		beforeNextDelivery(t, func() {
			held = sweepAndHoldRollback(t, h, ns)
			restartSingleVoterShard(t, h, testSteadyShardConfig(1, 1))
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

	// Guards an address only an uncommitted promotion registered in the
	// restarted shard: the late rollback must not put the committed one, which
	// was its own prior, in its place.
	t.Run("later promotion not committed", func(t *testing.T) {
		const committed, promoted = "127.0.0.1:6303", "127.0.0.1:6304"
		h := startSingleVoterShard(t)
		ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
		defer cancel()
		if err := h.SyncRequestAddObserver(ctx, 1, 2, committed, 0); err != nil {
			t.Fatalf("SyncRequestAddObserver: %v", err)
		}

		// Replica 2 does not run, so neither promotion gets into the log: the
		// stop ends the first, and the leader gives up on the second. It does
		// so after one election timeout, which is minutes in the first shard,
		// so that only the stop can end the first promotion, and a few
		// milliseconds in the restarted one. Each waits with its rollback
		// until its turn.
		held := holdRollbacks(t, h, 2)
		first, err := h.RequestAddNode(ctx, 1, 2, promoted, 0)
		if err != nil {
			t.Fatalf("RequestAddNode: %v", err)
		}
		defer first.Release()
		restartSingleVoterShard(t, h, testShardConfig(1, 1))
		held[0].waitClaimed(t)
		requireAddress(t, h, 2, committed, "after the restart")

		second, err := h.RequestAddNode(ctx, 1, 2, promoted, 0)
		if err != nil {
			t.Fatalf("RequestAddNode on the restarted shard: %v", err)
		}
		defer second.Release()
		held[0].proceed()
		if _, err := first.Result(); err == nil {
			t.Error("the promotion on the stopped incarnation succeeded, want an error")
		}
		// The leader may have given up on the second promotion by now. Its
		// address is still there: the rollback that takes it back waits for
		// held[1], and the call ends only after that rollback.
		requireAddress(t, h, 2, promoted, "after the late rollback")
		held[1].proceed()
		if _, err := second.Result(); !errors.Is(err, ErrCatchUp) {
			t.Errorf("the promotion of a replica that does not run = %v, want ErrCatchUp", err)
		}
		requireAddress(t, h, 2, committed, "after both rollbacks")
	})
}

// TestAddressOwner_LaterProposalOwnsAddress registers the address of one
// replica from two proposals of the same incarnation. The first one's late
// rollback must leave the second one's address, and the second one's rollback
// must not put the first one's back, because that one has failed.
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
			requireSpeculativeRecords(t, ns, 0)
		})
	}
}

// TestAddressOwner_RefusedAddKeepsPendingAddress keeps an add appended and
// uncommitted while the leader refuses a second add of the same replica. The
// pending add can still commit, so its address must stay registered, also when
// its request fails with the entry still in the log.
func TestAddressOwner_RefusedAddKeepsPendingAddress(t *testing.T) {
	const pendingAddr = "127.0.0.1:6308"
	for _, tc := range []struct{ name, addr string }{
		{"same address", pendingAddr},
		{"other address", "127.0.0.1:6309"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startSingleVoterShard(t)
			ns := testLoadNode(h, 1)
			ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
			defer cancel()
			// A second voter that does not run: nothing commits from here on.
			addAbsentVoter(ctx, t, h, 1, 3, "127.0.0.1:6310")

			pending, err := h.RequestAddObserver(ctx, 1, 2, pendingAddr, 0)
			if err != nil {
				t.Fatalf("RequestAddObserver: %v", err)
			}
			defer pending.Release()
			if err := h.SyncRequestAddObserver(ctx, 1, 2, tc.addr, 0); err == nil || ctx.Err() != nil {
				t.Fatalf("the second add = %v, want a refusal by the leader", err)
			}
			requireAddress(t, h, 2, pendingAddr, "after the refused add")
			if ns.peer.IsMember(2) {
				t.Fatal("fixture: the pending add committed")
			}

			h.sweepPendingProposals(ns, time.Now().Add(time.Hour))
			// Waits: the entry is followed on the step worker, maybe after the sweep.
			if !waitUntil(addressOwnerWait, func() bool {
				got, err := h.registry.Resolve(1, 2)
				return err == nil && got == pendingAddr && ns.loggedCount.Load() == 1
			}) {
				t.Error("the entry of the failed request holds no address")
			}
			requireAddress(t, h, 2, pendingAddr, "after the request of the pending add failed")
			requireSpeculativeRecords(t, ns, 0)
		})
	}
}

// requireSpeculativeRecords checks how many records ns holds for replica 2,
// the owner of the entry and those it displaced.
func requireSpeculativeRecords(t *testing.T, ns *nodeState, want int) {
	t.Helper()
	ns.lifecycleMu.Lock()
	defer ns.lifecycleMu.Unlock()
	n := 0
	for rec := ns.speculativeAddrs[2]; rec != nil; rec = rec.displaced {
		n++
	}
	if n != want || ns.speculativeCount.Load() != int64(min(want, 1)) {
		t.Errorf("%d records and count %d, want %d records", n, ns.speculativeCount.Load(), want)
	}
}

// TestAddressOwner_ChainOfThreeFailsInAnyOrder registers three proposals for
// one replica and rolls them back in every order. After each step the address
// is that of the latest proposal that has not failed, and only the proposals
// that have not failed keep a record.
func TestAddressOwner_ChainOfThreeFailsInAnyOrder(t *testing.T) {
	addrs := [3]string{"127.0.0.1:6311", "127.0.0.1:6312", "127.0.0.1:6313"}
	h := startSingleVoterShard(t)
	ns := testLoadNode(h, 1)
	for _, order := range [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		var recs [3]*speculativeAddress
		for i, addr := range addrs {
			rec, err := h.preRegisterAddress(ns, ns.peer, proto.ConfigChange{Type: proto.AddNonVoting, ReplicaID: 2, Address: addr}, nextRequestKey())
			if err != nil {
				t.Fatalf("preRegisterAddress: %v", err)
			}
			recs[i] = rec
		}
		failed := [3]bool{}
		for step, i := range order {
			// Twice: a failed delivery can run the rollback a second time.
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, recs[i])
			h.rollbackPreRegisteredAddress(ns, ns.peer, 2, recs[i])
			failed[i] = true
			want := ""
			for j, addr := range addrs {
				if !failed[j] {
					want = addr
				}
			}
			requireAddress(t, h, 2, want, fmt.Sprintf("in order %v after step %d", order, step))
			requireSpeculativeRecords(t, ns, 2-step)
		}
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

// holdApplyWith commits the change request proposes in one batch with an entry
// whose apply then waits at the gate, and returns while it waits. A shard
// commits nothing new while a batch applies, so both are proposed while an
// earlier entry holds the apply.
func (s *updateGateSM) holdApplyWith(ctx context.Context, t *testing.T, h *Host, request func() (*RequestState, error)) *RequestState {
	t.Helper()
	for _, cmd := range []string{"first", "second"} {
		rs, err := h.Propose(ctx, 1, []byte(cmd))
		if err != nil {
			t.Fatalf("Propose(%s): %v", cmd, err)
		}
		t.Cleanup(rs.Release)
		if cmd == "first" {
			s.waitEntered(t)
		}
	}
	change, err := request()
	if err != nil {
		t.Fatalf("the membership change: %v", err)
	}
	t.Cleanup(change.Release)
	s.release <- struct{}{}
	s.waitEntered(t)
	return change
}

// startGatedShard starts shard 1 as a single voter on a new host, with a state
// machine whose applies wait at the returned gate until open is called.
func startGatedShard(t *testing.T) (h *Host, gate *updateGateSM, open func()) {
	t.Helper()
	gate = &updateGateSM{entered: make(chan struct{}, 8), release: make(chan struct{})}
	open = sync.OnceFunc(func() { close(gate.release) })
	h = newTestHost(t)
	t.Cleanup(open)
	scfg := testSteadyShardConfig(1, 1)
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false,
		func(_, _ uint64) interface{} { return gate }, scfg); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	electSteadyLeader(t, h, 1)
	return h, gate, open
}

// TestAddressOwner_CommittedAddressStaysBeforeApply expires an add after it
// committed and while an earlier entry still holds the apply. The host has not
// recorded the member then, but the rollback must leave its address.
func TestAddressOwner_CommittedAddressStaysBeforeApply(t *testing.T) {
	const addr = "127.0.0.1:6307"
	h, gate, open := startGatedShard(t)
	ns := testLoadNode(h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*addressOwnerWait)
	defer cancel()

	add := gate.holdApplyWith(ctx, t, h, func() (*RequestState, error) {
		return h.RequestAddObserver(ctx, 1, 2, addr, 0)
	})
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

// TestAddressOwner_CommittedLaterAddressStaysBeforeApply expires a second add
// of a replica after it committed and before it applied, while the rollback of
// the first add, whose address it displaced, is still outstanding. The rollback
// of the second add must keep its committed address and not put the first one's
// back.
func TestAddressOwner_CommittedLaterAddressStaysBeforeApply(t *testing.T) {
	const firstAddr, secondAddr = "127.0.0.1:6314", "127.0.0.1:6315"
	h, gate, open := startGatedShard(t)
	ns := testLoadNode(h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 4*addressOwnerWait)
	defer cancel()

	// All checks run before the first add is delivered to raft.
	checked := false
	beforeNextDelivery(t, func() {
		held := sweepAndHoldRollback(t, h, ns)
		second := gate.holdApplyWith(ctx, t, h, func() (*RequestState, error) {
			return h.RequestAddObserver(ctx, 1, 2, secondAddr, 0)
		})
		if !waitUntil(addressOwnerWait, func() bool {
			member, ok := ns.peer.MemberBinding(2)
			return ok && member.Address == secondAddr
		}) {
			t.Fatalf("the second add did not commit within %v", addressOwnerWait)
		}
		ns.nodesMu.RLock()
		_, applied := ns.nodes[2]
		ns.nodesMu.RUnlock()
		if applied {
			t.Fatal("fixture: the second add applied while the apply was held")
		}
		requireSpeculativeRecords(t, ns, 2)

		h.sweepPendingProposals(ns, time.Now().Add(time.Hour))
		if _, err := second.Result(); err == nil {
			t.Error("the expired second add succeeded, want an error")
		}
		requireAddress(t, h, 2, secondAddr, "after the rollback of the committed second add")
		requireSpeculativeRecords(t, ns, 0)

		held.finish(t)
		requireAddress(t, h, 2, secondAddr, "after the rollback of the first add")
		open()
		waitAddApplied(t, ns, 0, 2, secondAddr, addressOwnerWait)
		requireAddress(t, h, 2, secondAddr, "after the apply")
		checked = true
	})
	if rs, err := h.RequestAddObserver(ctx, 1, 2, firstAddr, 0); err == nil {
		rs.Release()
	}
	if !checked {
		t.Error("the checks did not run")
	}
}

// TestAddressOwner_RemovalReleasesConnectionAfterRollback removes a connected
// member and lets a promotion of it fail after the removal committed and before
// it applied. The rollback takes the address out of the registry then, and the
// apply must still close the connection to it.
func TestAddressOwner_RemovalReleasesConnectionAfterRollback(t *testing.T) {
	c := newObserverCluster(t)
	h, addr, identity := c.host(1), c.nodes[1].addr, c.ids[2]
	gate := &updateGateSM{entered: make(chan struct{}, 8), release: make(chan struct{})}
	open := sync.OnceFunc(func() { close(gate.release) })
	t.Cleanup(open)
	scfg := testSteadyShardConfig(1, 1)
	scfg.MemberIdentities = map[uint64]string{1: c.ids[1]}
	if err := h.StartShard(map[uint64]string{1: c.nodes[0].addr}, false,
		func(_, _ uint64) interface{} { return gate }, scfg); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	electSteadyLeader(t, h, 1)
	ns := testLoadNode(h, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 4*addressOwnerWait)
	defer cancel()

	if err := h.SyncRequestAddObserverWithIdentity(ctx, 1, 2, addr, identity, 0); err != nil {
		t.Fatalf("SyncRequestAddObserverWithIdentity: %v", err)
	}
	if !waitUntil(addressOwnerWait, func() bool { return h.transport.ConnectionCount() == 1 }) {
		t.Fatalf("%d connections after the add, want 1", h.transport.ConnectionCount())
	}

	// Replica 2 does not run, so the promotion cannot get into the log.
	held := holdRollbacks(t, h, 1)
	promotion, err := h.RequestAddNodeWithIdentity(ctx, 1, 2, addr, identity, 0)
	if err != nil {
		t.Fatalf("RequestAddNodeWithIdentity: %v", err)
	}
	defer promotion.Release()
	gate.holdApplyWith(ctx, t, h, func() (*RequestState, error) {
		return h.RequestRemoveNode(ctx, 1, 2, 0)
	})
	if !waitUntil(addressOwnerWait, func() bool { return ns.peer.IsRemoved(2) }) {
		t.Fatalf("the removal did not commit within %v", addressOwnerWait)
	}
	held[0].proceed()
	if _, err := promotion.Result(); err == nil {
		t.Error("the promotion of a removed member succeeded, want an error")
	}
	requireAddress(t, h, 2, "", "after the rollback of the promotion")
	if n := h.transport.ConnectionCount(); n != 1 {
		t.Errorf("fixture: %d connections before the removal applied, want 1", n)
	}
	open()
	if !waitUntil(addressOwnerWait, func() bool { return h.transport.ConnectionCount() == 0 }) {
		t.Errorf("%d connections after the removal applied, want 0", h.transport.ConnectionCount())
	}
}
