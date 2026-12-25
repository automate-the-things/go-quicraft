// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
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
// reached it) and the shard's membership names replica at addr.
func waitAddApplied(t *testing.T, ns *nodeState, before, replica uint64, addr string, wait time.Duration) {
	t.Helper()
	applied := waitUntil(wait, func() bool {
		cc := ns.configChangeIndex.Load()
		if cc <= before || ns.lastApplied.Load() < cc {
			return false
		}
		ns.nodesMu.RLock()
		defer ns.nodesMu.RUnlock()
		return ns.nodes[replica] == addr
	})
	if !applied {
		t.Fatalf("the add of replica %d at %q did not apply within %v", replica, addr, wait)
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
	if res.err == nil {
		res.rs.Release()
		t.Fatal("the promotion on a stopped shard succeeded, want an error")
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
			scfg.CheckQuorum = config.BoolPtr(false)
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

// TestRestoreRestartedAddress_RemovalMeanwhileLeavesNoAddress applies the
// removal of a member on the restarted shard after the rollback of the stopped
// incarnation read that member's address and before it registers it. The
// removed member must have no address in the registry once both are done: the
// removal deletes the member and then its registry entry, so an address
// registered after that would stay for a replica that is no member.
func TestRestoreRestartedAddress_RemovalMeanwhileLeavesNoAddress(t *testing.T) {
	const (
		wait    = 10 * time.Second
		replica = uint64(2)
		addr    = "127.0.0.1:6206"
	)
	h := startSingleVoterShard(t)
	cur := testLoadNode(h, 1)

	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	before := cur.configChangeIndex.Load()
	rs, err := h.RequestAddObserver(ctx, 1, replica, addr, 0)
	if err != nil {
		t.Fatalf("RequestAddObserver: %v", err)
	}
	rs.Release()
	waitAddApplied(t, cur, before, replica, addr, wait)

	cc := proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: replica}
	cmd := make([]byte, cc.Size())
	if _, err := cc.MarshalTo(cmd); err != nil {
		t.Fatalf("MarshalTo: %v", err)
	}
	removal := []proto.Entry{{
		Type:  proto.EntryConfigChange,
		Index: cur.configChangeIndex.Load() + 1,
		Cmd:   cmd,
	}}
	removed := make(chan struct{})
	remove := func() {
		defer close(removed)
		(&hostEngineCallback{h: h}).applyMembershipRouting(cur, 1, removal)
	}
	reached := false
	testHookBeforeRestoreAddress = func(got *nodeState) {
		reached = true
		if got != cur {
			t.Errorf("the rollback read node state %p, want the running %p", got, cur)
		}
		// When nothing keeps the membership from changing here, the removal
		// runs to its end before the address is registered. Otherwise it
		// waits for the rollback to let go of the membership.
		if cur.nodesMu.TryLock() {
			cur.nodesMu.Unlock()
			remove()
			return
		}
		go remove()
	}
	t.Cleanup(func() { testHookBeforeRestoreAddress = nil })

	// The rollback on the stopped incarnation removed the address.
	h.registry.Remove(1, replica)
	h.restoreRestartedAddress(&nodeState{}, 1, replica)
	if !reached {
		t.Fatal("the rollback did not reach the registration of the address")
	}
	select {
	case <-removed:
	case <-time.After(wait):
		t.Fatalf("the removal did not apply within %v of the rollback", wait)
	}
	cur.nodesMu.RLock()
	_, named := cur.nodes[replica]
	cur.nodesMu.RUnlock()
	if named {
		t.Fatalf("replica %d is still a member after its removal applied", replica)
	}
	if got, err := h.registry.Resolve(1, replica); err == nil {
		t.Fatalf("Resolve(1, %d) = %q after the removal, want no address", replica, got)
	}
}
