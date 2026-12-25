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
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestPause_StopReleasesParkedApplyAndAwait: stopping a paused node ends a
// waiting AwaitPause with ErrStopped and abandons the parked batch.
func TestPause_StopReleasesParkedApplyAndAwait(t *testing.T) {
	e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, nil, nil)
	applier := newPauseApplier()
	node := newFenceTestNode(1)
	node.sm = applier
	node.commitPending.Store(true)
	if !node.BeginSnapshotTransfer() {
		t.Fatal("a running node refused a snapshot transfer")
	}
	defer node.EndSnapshotTransfer()
	e.BeginPause(node)
	t.Cleanup(func() { node.resume() }) // frees the goroutines if the stop does not

	ch := make(chan *applyItem, 1)
	ch <- &applyItem{node: node, update: proto.Update{ShardID: 1, ReplicaID: 1,
		CommittedEntries: []proto.Entry{{Index: 1, Term: 1, Cmd: []byte("x")}}}}
	close(ch)
	applyDone := make(chan struct{})
	go func() {
		defer close(applyDone)
		e.applyWorkers[1].runShardApply(ch)
	}()
	waitFor(t, 5*time.Second, time.Millisecond, "the batch never parked behind the pause", node.applyParked.Load)

	gidC := make(chan string, 1)
	awaited := make(chan error, 1)
	ctx := pauseCtx(t, 10*time.Second)
	go func() {
		gidC <- goroutineID()
		awaited <- e.AwaitPause(ctx, node)
	}()
	gid := <-gidC
	waitFor(t, 5*time.Second, time.Millisecond, "AwaitPause never waited for the open transfer",
		func() bool { return goroutineBlockedIn(gid, "select", "(*Engine).AwaitPause(") })

	node.Stop()
	select {
	case err := <-awaited:
		if !errors.Is(err, ErrStopped) {
			t.Fatalf("AwaitPause = %v, want ErrStopped", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AwaitPause did not return after the node stopped")
	}
	select {
	case <-applyDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the parked apply did not return after the node stopped")
	}
	if node.applyParked.Load() {
		t.Fatal("applyParked is still set after the apply returned")
	}
	if n := applier.count(); n != 0 {
		t.Fatalf("%d entries of a paused, stopped node were applied", n)
	}
}

// TestPause_AwaitWaitsForEachInFlightKind: each kind of in-flight work alone
// holds AwaitPause, and a batch parked at the gate or held by a sealed barrier
// does not.
func TestPause_AwaitWaitsForEachInFlightKind(t *testing.T) {
	kinds := []struct {
		name string
		set  func(e *Engine, n *Node, on bool)
	}{
		{"saving", func(_ *Engine, n *Node, on bool) { n.SetSaving(on) }},
		{"recovering", func(_ *Engine, n *Node, on bool) { n.SetRecovering(on) }},
		{"pool slot", func(e *Engine, n *Node, on bool) {
			if on {
				e.snapshots.inFlight.Store(n.shardID, n)
			} else {
				e.snapshots.inFlight.Delete(n.shardID)
			}
		}},
		{"commitPending", func(_ *Engine, n *Node, on bool) { n.commitPending.Store(on) }},
	}
	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, nil, nil)
			node := newFenceTestNode(1)
			e.BeginPause(node)
			kind.set(e, node, true)
			if err := e.AwaitPause(pauseCtx(t, 50*time.Millisecond), node); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("AwaitPause = %v with work in flight, want DeadlineExceeded", err)
			}
			kind.set(e, node, false)
			if err := e.AwaitPause(pauseCtx(t, 5*time.Second), node); err != nil {
				t.Fatalf("AwaitPause = %v once the work ended", err)
			}
		})
	}

	held := map[string]func(*Node){
		"commitPending parked": func(n *Node) { n.applyParked.Store(true) },
		"commitPending sealed": func(n *Node) { n.sealHeld.Store(true) },
	}
	for name, hold := range held {
		t.Run(name, func(t *testing.T) {
			e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, nil, nil)
			node := newFenceTestNode(1)
			e.BeginPause(node)
			node.commitPending.Store(true)
			hold(node)
			if err := e.AwaitPause(pauseCtx(t, 5*time.Second), node); err != nil {
				t.Fatalf("AwaitPause = %v for a batch that is held, want nil", err)
			}
		})
	}
}

// TestPause_ResumeDroppedSaveRefusedClearsSlot: a dropped save the pool cannot
// take on resume leaves the node's snapshot slot free, and one that is no
// longer due is not requested.
func TestPause_ResumeDroppedSaveRefusedClearsSlot(t *testing.T) {
	setup := func(t *testing.T, lastApplied uint64) (*Engine, *Node) {
		t.Helper()
		e := NewEngine(newTestHostConfig(), newTestLogDB(), newTestSender(), nil, nil, nil)
		cfg := config.Config{ShardID: 1, ReplicaID: 1, SnapshotEntries: 10}
		cfg.SetDefaults()
		node := NewNode(nil, nil, nil, cfg, nil, t.TempDir(), nil)
		node.lastApplied.Store(lastApplied)
		if err := e.PauseNode(pauseCtx(t, 5*time.Second), node); err != nil {
			t.Fatalf("PauseNode: %v", err)
		}
		node.pausedSaveDropped.Store(true)
		return e, node
	}

	t.Run("queue full", func(t *testing.T) {
		e, node := setup(t, 50)
		for len(e.snapshots.requestC) < cap(e.snapshots.requestC) {
			e.snapshots.requestC <- snapshotRequest{}
		}
		e.ResumeNode(node)
		if node.snapshotting.Load() || e.snapshots.holdsSlot(node) {
			t.Fatal("a refused save kept the snapshot slot: no later snapshot can start")
		}
	})
	t.Run("not due", func(t *testing.T) {
		e, node := setup(t, 5)
		e.ResumeNode(node)
		if n := len(e.snapshots.requestC); n != 0 || node.snapshotting.Load() {
			t.Fatalf("%d saves were requested below SnapshotEntries, snapshotting=%v", n, node.snapshotting.Load())
		}
	})
}

// TestPause_FailedNodeReturnsAtOnce: pausing a failed node waits for nothing,
// and resuming it leaves its raft state alone.
func TestPause_FailedNodeReturnsAtOnce(t *testing.T) {
	e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, nil, nil)
	peer, lr := newTestVoterPeer(t, 1, 1, 3)
	driveToLeader(t, peer, 1, 2)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, nil, lr, cfg, nil, "", nil)
	node.commitPending.Store(true)
	node.markFailed()
	raftState := func() string { return fmt.Sprint(peer.DiagRaftState()) + fmt.Sprint(peer.Term(), peer.LeaderID()) }
	before := raftState()

	// A step-worker iteration in progress, which a live node's pause awaits.
	w := e.stepWorkerFor(1)
	w.nodesMu.RLock()
	err := e.PauseNode(pauseCtx(t, 50*time.Millisecond), node)
	w.nodesMu.RUnlock()
	if err != nil {
		t.Fatalf("PauseNode of a failed node = %v, want nil", err)
	}
	if !node.IsPaused() {
		t.Fatal("the failed node is not marked paused")
	}
	e.ResumeNode(node)
	if node.IsPaused() {
		t.Fatal("the failed node is still paused after ResumeNode")
	}
	if after := raftState(); after != before {
		t.Fatalf("raft state of the failed node changed from %s to %s", before, after)
	}
}
