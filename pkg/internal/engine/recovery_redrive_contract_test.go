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

package engine

import (
	"errors"
	"testing"
	"time"
)

// newRedriveContractFixture returns a node that holds entries for an adopted
// snapshot, and a step worker whose snapshot pool is not started, so every
// admitted request stays queued.
func newRedriveContractFixture(t *testing.T) (*stepWorker, *Node, *testCallback) {
	t.Helper()
	node, peer := newRecoveryTestNode(t, 1, 1, newSnapshotTestSnapshotter(0))
	installSnapshotIntoLog(t, node, peer, redriveSnapshotIndex, 7)
	if _, holding := adoptedSnapshotIndex(node); !holding || !node.snapshotAdoptionPending() {
		t.Fatal("fixture: the node is not holding entries for the adopted snapshot")
	}
	cb := newTestCallback()
	sw := newStepWorker(0, time.Millisecond, newTestSender(), NewWorkSignal(1), nil, cb, make(chan struct{}), nil)
	sw.snapshots = newSnapshotPool(1, newTestLogDB(), nil, cb, NewWorkSignal(1), make(chan struct{}), nil)
	return sw, node, cb
}

// redriveContractRejected reads the node's count of rejected attempts.
func redriveContractRejected(node *Node) int {
	node.redrive.mu.Lock()
	defer node.redrive.mu.Unlock()
	return node.redrive.rejected
}

// TestRecoveryRedrive_BusySlotKeepsRedriveOwed: a due re-drive that finds the
// node's snapshot slot busy stays owed, costs no attempt, and is queued once
// the slot is free.
func TestRecoveryRedrive_BusySlotKeepsRedriveOwed(t *testing.T) {
	sw, node, _ := newRedriveContractFixture(t)
	node.redrive.reject(time.Now().Add(-time.Hour))
	if !node.TryStartSnapshot() {
		t.Fatal("fixture: the snapshot slot is busy")
	}
	for range 100 {
		sw.redriveRecovery(node)
	}
	if !node.redrive.pending() {
		t.Fatal("the re-drive is no longer owed after it met a busy slot")
	}
	if n := redriveContractRejected(node); n != 1 {
		t.Fatalf("rejected = %d, want 1: a busy slot is not an attempt", n)
	}
	if n := len(sw.snapshots.requestC); n != 0 {
		t.Fatalf("%d recoveries were queued while the slot was busy", n)
	}

	node.ClearSnapshotting()
	sw.redriveRecovery(node)
	sw.redriveRecovery(node)
	if n := len(sw.snapshots.requestC); n != 1 {
		t.Fatalf("%d recoveries are queued once the slot is free, want 1", n)
	}
}

// TestRecoveryRedrive_RejectionWhileNotHoldingResets: once the state machine
// has reached the adopted snapshot, a rejected recovery ends the episode
// instead of counting towards the shard's failure, and an owed re-drive is
// dropped.
func TestRecoveryRedrive_RejectionWhileNotHoldingResets(t *testing.T) {
	sw, node, cb := newRedriveContractFixture(t)
	node.SeedLastApplied(redriveSnapshotIndex, 7)
	for range 3 {
		node.redrive.reject(time.Now())
	}
	for i := range maxRecoveryAttempts {
		req := snapshotRequest{shardID: 1, replicaID: 1, node: node}
		if sw.snapshots.settleRejectedRecovery(req, errors.New("rejected")) {
			t.Fatalf("rejection %d of a node holding nothing reported exhaustion", i+1)
		}
		if n := redriveContractRejected(node); n != 0 {
			t.Fatalf("rejected = %d after rejection %d of a node holding nothing, want 0", n, i+1)
		}
	}
	if node.IsFailed() || cb.shardFailedCount.Load() != 0 {
		t.Fatal("rejections of a node holding nothing failed the shard")
	}

	node.redrive.reject(time.Now().Add(-time.Hour))
	sw.redriveRecovery(node)
	if node.redrive.pending() {
		t.Fatal("a re-drive is still owed to a node holding nothing")
	}
	if n := len(sw.snapshots.requestC); n != 0 {
		t.Fatalf("%d recoveries were queued for a node holding nothing", n)
	}
}
