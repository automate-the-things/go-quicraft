// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestRestoreRestartedAddress_RemovalCannotInterleave verifies that a removal
// of the replica cannot run between restoreRestartedAddress's read of the
// member's address and its registration: the removal would find no address to
// remove, and the registration would then put back that of a removed member.
func TestRestoreRestartedAddress_RemovalCannotInterleave(t *testing.T) {
	const (
		wait    = 10 * time.Second
		replica = uint64(2)
		addr    = "127.0.0.1:6206"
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

	cc := proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: replica}
	cmd := make([]byte, cc.Size())
	n, err := cc.MarshalTo(cmd)
	if err != nil {
		t.Fatalf("ConfigChange.MarshalTo: %v", err)
	}
	removal := []proto.Entry{{
		Index: ns.configChangeIndex.Load() + 1, Term: 1, Type: proto.EntryConfigChange, Cmd: cmd[:n],
	}}

	removed := make(chan struct{})
	hooked := false
	testHookBeforeRestoreRegister = func(cur *nodeState) {
		hooked = true
		// If the lock is free here, the removal can run to its end before the
		// address is registered, so let it. Otherwise it waits for the lock.
		free := cur.nodesMu.TryLock()
		if free {
			cur.nodesMu.Unlock()
		}
		go func() {
			defer close(removed)
			(&hostEngineCallback{h: h}).applyMembershipRouting(cur, 1, removal)
		}()
		if !free {
			return
		}
		select {
		case <-removed:
		case <-time.After(wait):
			t.Errorf("the removal did not finish within %v with the lock free", wait)
		}
	}
	t.Cleanup(func() { testHookBeforeRestoreRegister = nil })

	// The state a late rollback of the stopped incarnation leaves: the
	// address is gone while the running shard's membership names the replica.
	h.registry.Remove(1, replica)
	h.restoreRestartedAddress(&nodeState{}, 1, replica)
	if !hooked {
		t.Fatal("restoreRestartedAddress did not reach the registration")
	}
	select {
	case <-removed:
	case <-time.After(wait):
		t.Fatalf("the removal did not finish within %v of the restore", wait)
	}
	if got, err := h.registry.Resolve(1, replica); err == nil {
		t.Fatalf("Resolve(1, %d) = %q after the removal, want no address", replica, got)
	}
}
