// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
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
	rs, err := h.RequestAddObserver(ctx, 1, replica, addr, 0)
	if err != nil {
		t.Fatalf("RequestAddObserver: %v", err)
	}
	defer rs.Release()

	// The add commits and applies while the rollback is held.
	applied := waitUntil(wait, func() bool {
		ns.nodesMu.RLock()
		defer ns.nodesMu.RUnlock()
		return ns.nodes[replica] == addr
	})
	if !applied {
		t.Fatalf("the observer add did not apply within %v", wait)
	}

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
