// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestRequestConfigChange_AddressRollback_KeepsCommittedAddress verifies that
// the rollback of an address registered before a membership add commits does
// not remove the address once the add has applied. The deadline sweep claims
// the add before it reaches the leader, and its failure hook is held between
// the claim and the rollback while the add commits and applies; the rollback
// that then runs must leave the committed member's address in the registry.
func TestRequestConfigChange_AddressRollback_KeepsCommittedAddress(t *testing.T) {
	const (
		wait    = 10 * time.Second
		replica = uint64(2)
		addr    = "127.0.0.1:6202"
	)
	h := startSingleVoterShard(t)
	ns := testLoadNode(h, 1)

	claimed, proceed, swept := make(chan struct{}), make(chan struct{}), make(chan struct{})
	testHookBeforePreRegisterRollback = func(cc proto.ConfigChange) {
		if cc.ReplicaID != replica {
			return
		}
		close(claimed)
		select {
		case <-proceed:
		case <-time.After(wait):
			t.Errorf("the rollback was not released within %v", wait)
		}
	}
	testHookBeforeConfigChangeDeliver = func(cc proto.ConfigChange) {
		if cc.ReplicaID != replica {
			return
		}
		testHookBeforeConfigChangeDeliver = nil
		// Claim the add as a deadline sweep does, before it is delivered.
		go func() {
			defer close(swept)
			h.sweepPendingProposals(ns, time.Now().Add(time.Hour))
		}()
		select {
		case <-claimed:
		case <-time.After(wait):
			t.Errorf("the sweep did not claim the add within %v", wait)
		}
	}
	t.Cleanup(func() {
		testHookBeforeConfigChangeDeliver = nil
		testHookBeforePreRegisterRollback = nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	before := ns.configChangeIndex.Load()
	rs, err := h.RequestAddObserver(ctx, 1, replica, addr, 0)
	if err != nil {
		t.Fatalf("RequestAddObserver: %v", err)
	}
	defer rs.Release()

	// The add commits and applies while the rollback is held.
	waitAddApplied(t, ns, before, replica, addr, wait)

	close(proceed)
	select {
	case <-swept:
	case <-time.After(wait):
		t.Fatalf("the sweep did not finish within %v", wait)
	}
	got, err := h.registry.Resolve(1, replica)
	if err != nil || got != addr {
		t.Fatalf("Resolve(1, %d) = %q, %v after the rollback, want the committed %q", replica, got, err, addr)
	}
}

// waitAddApplied waits until a config change newer than before has applied
// (the shard's config change index moved past before and the applied index
// reached it), the shard's membership names replica at addr, and the host has
// followed a log view without the applied entries. The step worker reports that
// view on its own, maybe after the apply, and a test that calls
// followPendingAddresses itself must not be overtaken by it.
func waitAddApplied(t *testing.T, ns *nodeState, before, replica uint64, addr string, wait time.Duration) {
	t.Helper()
	applied := waitUntil(wait, func() bool {
		cc := ns.configChangeIndex.Load()
		if cc <= before || ns.lastApplied.Load() < cc {
			return false
		}
		ns.nodesMu.RLock()
		named := ns.nodes[replica] == addr
		ns.nodesMu.RUnlock()
		if !named {
			return false
		}
		// An entry is in the view before it can commit, so one that applied and
		// is not in the view has left it.
		ns.lifecycleMu.Lock()
		defer ns.lifecycleMu.Unlock()
		for _, entry := range ns.pendingAddrs {
			if entry.Index <= cc {
				return false
			}
		}
		return true
	})
	if !applied {
		t.Fatalf("the add of replica %d at %q did not apply within %v", replica, addr, wait)
	}
}

// TestRequestConfigChange_AddressRollback_EndsAtCommittedAddress checks that a
// rollback never puts the address of an uncommitted proposal in the place of
// the replica's committed one. Replica 2 is an observer at the committed
// address; one proposal names another address and a later one the committed
// address again, as a change of role does.
func TestRequestConfigChange_AddressRollback_EndsAtCommittedAddress(t *testing.T) {
	const (
		wait      = 10 * time.Second
		replica   = uint64(2)
		committed = "127.0.0.1:6206"
		other     = "127.0.0.1:6207"
		third     = "127.0.0.1:6208"
	)
	for _, tc := range []struct {
		name string
		// addrs are the addresses the proposals register, in order.
		addrs []string
		// rollbacks are the proposals that fail, in order, and want the
		// address after each of them.
		rollbacks []int
		want      []string
	}{
		{
			name:      "the entry holds the committed address",
			addrs:     []string{other, committed},
			rollbacks: []int{1, 0},
			want:      []string{committed, committed},
		},
		{
			name:      "the displaced address is committed",
			addrs:     []string{other, committed, third},
			rollbacks: []int{1, 2, 0},
			want:      []string{third, committed, committed},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startSingleVoterShard(t)
			ns := testLoadNode(h, 1)
			ctx, cancel := context.WithTimeout(context.Background(), wait)
			defer cancel()
			before := ns.configChangeIndex.Load()
			rs, err := h.RequestAddObserver(ctx, 1, replica, committed, 0)
			if err != nil {
				t.Fatalf("RequestAddObserver: %v", err)
			}
			defer rs.Release()
			waitAddApplied(t, ns, before, replica, committed, wait)

			recs := make([]*speculativeAddress, len(tc.addrs))
			for i, addr := range tc.addrs {
				recs[i], err = h.preRegisterAddress(ns, ns.peer,
					proto.ConfigChange{Type: proto.AddNode, ReplicaID: replica, Address: addr}, nextRequestKey())
				if err != nil {
					t.Fatalf("preRegisterAddress(%q): %v", addr, err)
				}
			}
			for step, i := range tc.rollbacks {
				h.rollbackPreRegisteredAddress(ns, ns.peer, replica, recs[i])
				if got, err := h.registry.Resolve(1, replica); err != nil || got != tc.want[step] {
					t.Fatalf("Resolve(1, %d) after the rollback of proposal %d = %q, %v, want %q",
						replica, i, got, err, tc.want[step])
				}
			}
			ns.lifecycleMu.Lock()
			left := len(ns.speculativeAddrs)
			ns.lifecycleMu.Unlock()
			if left != 0 {
				t.Fatalf("%d replicas keep a speculative address after every proposal failed, want 0", left)
			}
		})
	}
}

// TestRequestConfigChange_PreRegister_StopShardLeavesNoAddress verifies that a
// config change held between its node lookup and its address pre-registration
// while StopShard runs to its end leaves no address of the stopped shard in
// the registry. The target is an observer already in the membership, so the
// stopped shard's ns.nodes still names it at the address the call writes.
func TestRequestConfigChange_PreRegister_StopShardLeavesNoAddress(t *testing.T) {
	const (
		wait    = 10 * time.Second
		replica = uint64(2)
		addr    = "127.0.0.1:6203"
	)
	h := startSingleVoterShard(t)
	ns := testLoadNode(h, 1)

	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	before := ns.configChangeIndex.Load()
	rs, err := h.RequestAddObserver(ctx, 1, replica, addr, 0)
	if err != nil {
		t.Fatalf("RequestAddObserver: %v", err)
	}
	rs.Release()
	waitAddApplied(t, ns, before, replica, addr, wait)

	reached, proceed := make(chan struct{}), make(chan struct{})
	testHookBeforePreRegister = func(cc proto.ConfigChange) {
		if cc.ReplicaID != replica {
			return
		}
		close(reached)
		select {
		case <-proceed:
		case <-time.After(wait):
			t.Errorf("the pre-registration was not released within %v", wait)
		}
	}
	t.Cleanup(func() { testHookBeforePreRegister = nil })

	type result struct {
		rs  *RequestState
		err error
	}
	done := make(chan result, 1)
	go func() {
		promoted, promoteErr := h.RequestAddNode(ctx, 1, replica, addr, 0)
		done <- result{promoted, promoteErr}
	}()
	select {
	case <-reached:
	case <-time.After(wait):
		t.Fatalf("the promotion did not reach the pre-registration within %v", wait)
	}
	if err := h.StopShard(1); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	close(proceed)

	var res result
	select {
	case res = <-done:
	case <-time.After(wait):
		t.Fatalf("the promotion did not return within %v of StopShard", wait)
	}
	if !errors.Is(res.err, ErrShardNotFound) {
		if res.err == nil {
			res.rs.Release()
		}
		t.Errorf("the promotion on a stopped shard = %v, want ErrShardNotFound", res.err)
	}
	if got, err := h.registry.Resolve(1, replica); err == nil {
		t.Fatalf("Resolve(1, %d) = %q after the stopped shard's rollback, want no address", replica, got)
	}
}

// TestRequestConfigChange_PreRegister_RestartKeepsCommittedAddress holds a
// promotion before its pre-registration while the shard is stopped and
// started again on its kept log, then lets it run: the late rollback of the
// stopped incarnation must leave the restarted shard's committed address of
// the replica in place, whether the promotion carried that address or
// another.
func TestRequestConfigChange_PreRegister_RestartKeepsCommittedAddress(t *testing.T) {
	const (
		wait    = 10 * time.Second
		replica = uint64(2)
		addr    = "127.0.0.1:6204"
	)
	for _, tc := range []struct {
		name     string
		promoted string
	}{
		{name: "same address", promoted: addr},
		{name: "other address", promoted: "127.0.0.1:6205"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := startSingleVoterShard(t)
			ns := testLoadNode(h, 1)

			ctx, cancel := context.WithTimeout(context.Background(), wait)
			defer cancel()
			before := ns.configChangeIndex.Load()
			rs, err := h.RequestAddObserver(ctx, 1, replica, addr, 0)
			if err != nil {
				t.Fatalf("RequestAddObserver: %v", err)
			}
			rs.Release()
			waitAddApplied(t, ns, before, replica, addr, wait)

			reached, proceed := make(chan struct{}), make(chan struct{})
			testHookBeforePreRegister = func(cc proto.ConfigChange) {
				if cc.ReplicaID != replica {
					return
				}
				close(reached)
				select {
				case <-proceed:
				case <-time.After(wait):
					t.Errorf("the pre-registration was not released within %v", wait)
				}
			}
			t.Cleanup(func() { testHookBeforePreRegister = nil })

			type result struct {
				rs  *RequestState
				err error
			}
			done := make(chan result, 1)
			go func() {
				promoted, promoteErr := h.RequestAddNode(ctx, 1, replica, tc.promoted, 0)
				done <- result{promoted, promoteErr}
			}()
			select {
			case <-reached:
			case <-time.After(wait):
				t.Fatalf("the promotion did not reach the pre-registration within %v", wait)
			}
			if err := h.StopShard(1); err != nil {
				t.Fatalf("StopShard: %v", err)
			}
			scfg := testShardConfig(1, 1)
			if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, scfg); err != nil {
				t.Fatalf("StartShard on the kept log: %v", err)
			}
			waitAddApplied(t, testLoadNode(h, 1), 0, replica, addr, wait)
			if got, err := h.registry.Resolve(1, replica); err != nil || got != addr {
				t.Fatalf("Resolve(1, %d) after the restart = %q, %v, want %q", replica, got, err, addr)
			}
			close(proceed)

			var res result
			select {
			case res = <-done:
			case <-time.After(wait):
				t.Fatalf("the promotion did not return within %v of the restart", wait)
			}
			if res.err == nil {
				res.rs.Release()
				t.Fatal("the promotion on the stopped incarnation succeeded, want an error")
			}
			if got, err := h.registry.Resolve(1, replica); err != nil || got != addr {
				t.Fatalf("Resolve(1, %d) after the stopped incarnation's rollback = %q, %v, want the committed %q",
					replica, got, err, addr)
			}
		})
	}
}
