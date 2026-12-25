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
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestCriticalWindow_RunLoopMarksBatchUnpersisted: the commit worker's own
// loop, and its shutdown drain, mark a received batch unpersisted, so a panic
// before SaveState completes gives the durability claim of a vote back.
func TestCriticalWindow_RunLoopMarksBatchUnpersisted(t *testing.T) {
	_, restore := captureLogOutput(t)
	t.Cleanup(restore)
	run := func(t *testing.T, stopped bool) {
		t.Helper()
		ldb := newTestLogDB()
		ldb.setSaveError(errors.New("disk error"))
		e := NewEngine(newTestHostConfig(), ldb, newTestSender(), nil, newTestCallback(), nil)
		cw := e.commitWorkers[1]
		cw.noRetryDelay = true
		cw.retryHookForTest = func(int) { panic("retry hook") }

		peer, lr := newTestVoterPeer(t, 1, 1, 3)
		cfg := config.Config{ShardID: 1, ReplicaID: 1}
		cfg.SetDefaults()
		node := NewNode(peer, nil, lr, cfg, nil, "", nil)
		if err := peer.Handle(proto.Message{Type: proto.RequestVote, From: 2, To: 1, Term: 5}); err != nil {
			t.Fatalf("Handle(RequestVote): %v", err)
		}
		update, err := peer.GetUpdate(true, 0)
		if err != nil || update.ReadOnly || update.State.Vote != 2 {
			t.Fatalf("fixture: update %+v err %v, want the vote grant to persist", update.State, err)
		}
		node.commitPending.Store(true)
		cw.commitC <- &commitItem{update: update, node: node}
		if stopped {
			close(e.commitStopC)
		}

		panicked := make(chan bool, 1)
		go func() { panicked <- e.runCommitWorkerOnce(cw) }()
		select {
		case p := <-panicked:
			if !p {
				t.Fatal("fixture: the commit worker did not panic")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the commit worker did not return")
		}

		next, err := peer.GetUpdate(true, 0)
		if err != nil {
			t.Fatalf("GetUpdate: %v", err)
		}
		if next.ReadOnly || next.State.Vote != 2 {
			t.Fatalf("after the lost SaveState the next update is ReadOnly=%v vote=%d, want a "+
				"persisted update with vote 2", next.ReadOnly, next.State.Vote)
		}
	}
	t.Run("running", func(t *testing.T) { run(t, false) })
	t.Run("stopping", func(t *testing.T) {
		// With the stop and the item both ready the loop picks either, so
		// one run may not reach the drain; thirty do.
		for range 30 {
			run(t, true)
		}
	})
}

// TestCommitWorkerPanic_LeavesOtherShardsQueued: the recovery of a commit
// worker that panicked settles only the batch the worker held. An item another
// shard queued on commitC stays there for the restarted worker, and that shard
// keeps running with its update still in flight.
func TestCommitWorkerPanic_LeavesOtherShardsQueued(t *testing.T) {
	_, restore := captureLogOutput(t)
	t.Cleanup(restore)
	ldb := newTestLogDB()
	ldb.setSaveError(errors.New("disk error"))
	cb := newTestCallback()
	e := NewEngine(newTestHostConfig(), ldb, newTestSender(), nil, cb, nil)
	cw := e.commitWorkers[1]

	batched := newFenceTestNode(1)
	other := newFenceTestNode(1 + uint64(e.NumWorkers())) // same worker
	for _, node := range []*Node{batched, other} {
		e.LoadNode(node)
		node.commitPending.Store(true)
	}
	queued := &commitItem{node: other, update: proto.Update{ShardID: other.shardID, ReplicaID: 1,
		State: proto.State{Term: 1}}}
	// The hook runs inside processBatch, after the worker gathered its batch,
	// so the item it queues is not part of that batch.
	cw.retryHookForTest = func(int) {
		cw.commitC <- queued
		panic("retry hook")
	}
	cw.commitC <- &commitItem{node: batched, update: proto.Update{ShardID: 1, ReplicaID: 1,
		State: proto.State{Term: 1}}}

	panicked := make(chan bool, 1)
	go func() { panicked <- e.runCommitWorkerOnce(cw) }()
	select {
	case p := <-panicked:
		if !p {
			t.Fatal("fixture: the commit worker did not panic")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the commit worker did not return")
	}

	if batched.commitPending.Load() {
		t.Error("the batch's shard is still commitPending: the recovery did not settle it")
	}
	if other.IsFailed() || cb.shardFailedCount.Load() != 0 {
		t.Error("the panic failed a shard whose item was only queued")
	}
	if !other.commitPending.Load() {
		t.Error("commitPending was cleared for a shard whose item is still to be processed")
	}
	select {
	case item := <-cw.commitC:
		if item != queued {
			t.Errorf("commitC holds an item of shard %d, want the queued one of shard %d",
				item.update.ShardID, other.shardID)
		}
	default:
		t.Error("the queued item of the other shard is gone from commitC")
	}
}

// contractPiggybackNode returns a follower with entries 1-3 durable and a
// piggyback that commits them and carries a granted vote for replica 3 at
// term 2.
func contractPiggybackNode(t *testing.T, cw *commitWorker, ldb *testLogDB) (*Node, proto.Update) {
	t.Helper()
	peer, lr := newPiggybackFollower(t, ldb, 1, 1)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	replicateTo(t, peer, 0, 0, 0, []proto.Entry{
		{Index: 1, Term: 1, Cmd: []byte("a")},
		{Index: 2, Term: 1, Cmd: []byte("b")},
		{Index: 3, Term: 1, Cmd: []byte("c")},
	})
	saved, err := peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	node.commitPending.Store(true)
	cw.batch = append(cw.batch[:0], saved)
	cw.batchNodes = append(cw.batchNodes[:0], node)
	cw.processBatch()
	node.commitPending.Store(true)
	replicateTo(t, peer, 3, 1, 3, nil)
	// Hint == From marks a leadership transfer, which the lease of the known
	// leader does not refuse.
	if err := peer.Handle(proto.Message{Type: proto.RequestVote, ShardID: 1, From: 3, To: 1,
		Term: 2, LogIndex: 3, LogTerm: 1, Hint: 3}); err != nil {
		t.Fatalf("Handle(RequestVote): %v", err)
	}
	piggyback, err := peer.GetPiggybackUpdate(node.lastApplied.Load())
	if err != nil {
		t.Fatalf("GetPiggybackUpdate: %v", err)
	}
	if contractCount(piggyback.Messages, proto.RequestVoteResp) != 1 ||
		len(piggyback.CommittedEntries) == 0 || piggyback.State.Vote != 3 {
		t.Fatalf("fixture: piggyback %+v carries no granted vote with committed entries", piggyback)
	}
	return node, piggyback
}

// contractCount returns how many of msgs have type typ.
func contractCount(msgs []proto.Message, typ uint64) int {
	n := 0
	for i := range msgs {
		if msgs[i].Type == typ {
			n++
		}
	}
	return n
}

// TestPiggyback_SaveCancelledOnShutdownKeepsStateUnacknowledged: a stop during
// the retry backoff ends the piggyback's save before its attempts are used up.
// The vote it failed to persist is neither sent nor taken as durable.
func TestPiggyback_SaveCancelledOnShutdownKeepsStateUnacknowledged(t *testing.T) {
	_, restore := captureLogOutput(t)
	t.Cleanup(restore)
	ldb := newTestLogDB()
	sender := newTestSender()
	stopC := make(chan struct{})
	cw := newCommitWorker(0, ldb, sender, make(chan *commitItem, 1), make(chan *applyItem, 16),
		&sync.Pool{New: func() any { return &applyItem{} }}, NewWorkSignal(1), nil, stopC, nil)
	node, piggyback := contractPiggybackNode(t, cw, ldb)

	ldb.setSaveError(errors.New("disk error"))
	cw.retryHookForTest = func(attempt int) {
		if attempt == 0 {
			close(stopC)
		}
	}
	before := ldb.saveCount.Load()
	cw.executePiggyback(node, piggyback)

	// On a loaded machine the backoff timer can be ready together with the
	// stop, and retryWait then picks either, so a second save is correct too.
	if n := ldb.saveCount.Load() - before; n < 1 || n > 2 {
		t.Fatalf("SaveState ran %d times, want 1 or 2 of %d: the stop did not end the retries",
			n, saveStateMaxRetries)
	}
	if n := contractCount(sender.sentMessages(), proto.RequestVoteResp); n != 0 {
		t.Fatalf("%d vote responses were sent for a vote that was not persisted", n)
	}
	next, err := node.peer.GetUpdate(false, node.lastApplied.Load())
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if next.ReadOnly || next.State.Vote != 3 {
		t.Fatalf("the next update is ReadOnly=%v vote=%d, want the vote for 3 still to be persisted",
			next.ReadOnly, next.State.Vote)
	}
}

// TestForwardToApply_WaitsForApplyTierNotCommitStop: a forward blocked on the
// full apply tier outlasts the commit tier's stop and ends only when the apply
// tier takes the item or stops.
func TestForwardToApply_WaitsForApplyTierNotCommitStop(t *testing.T) {
	for _, applyStops := range []bool{false, true} {
		t.Run(fmt.Sprintf("apply tier stops=%v", applyStops), func(t *testing.T) {
			applyC := make(chan *applyItem, 1)
			applyC <- &applyItem{}
			stopC, applyStopC := make(chan struct{}), make(chan struct{})
			stopApply := sync.OnceFunc(func() { close(applyStopC) })
			t.Cleanup(stopApply)
			cw := newCommitWorker(0, nil, nil, make(chan *commitItem, 1), applyC,
				&sync.Pool{New: func() any { return &applyItem{} }}, NewWorkSignal(1), nil, stopC, nil)
			cw.applyStopC = applyStopC
			close(stopC)

			gidC := make(chan string, 1)
			delivered := make(chan bool, 1)
			go func() {
				gidC <- goroutineID()
				delivered <- cw.forwardToApply(&applyItem{})
			}()
			gid := <-gidC
			waitFor(t, 5*time.Second, time.Millisecond, "the forward neither blocked nor returned", func() bool {
				return len(delivered) == 1 || goroutineBlockedIn(gid, "select", "(*commitWorker).forwardToApply(")
			})
			select {
			case ok := <-delivered:
				t.Fatalf("the forward returned %v on the commit tier's stop", ok)
			default:
			}

			if applyStops {
				stopApply()
			} else {
				<-applyC
			}
			select {
			case ok := <-delivered:
				if ok == applyStops {
					t.Fatalf("the forward returned %v", ok)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the forward did not return")
			}
		})
	}
}

// TestExecutePiggyback_SaveErrorSendsOnlyFreeOrder: free-order messages leave
// before the piggyback's save, and a failed save holds back the ordered ones.
func TestExecutePiggyback_SaveErrorSendsOnlyFreeOrder(t *testing.T) {
	_, restore := captureLogOutput(t)
	t.Cleanup(restore)
	ldb := newTestLogDB()
	sender := newTestSender()
	cw, _ := newPiggybackCommitWorker(t, ldb, sender)
	node, piggyback := contractPiggybackNode(t, cw, ldb)
	piggyback.Messages = append(piggyback.Messages,
		proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 1, To: 2})
	ldb.setSaveError(errors.New("disk error"))

	if !cw.executePiggyback(node, piggyback) {
		t.Fatal("executePiggyback reported a shutdown for a failed save")
	}
	sent := sender.sentMessages()
	if n := contractCount(sent, proto.Heartbeat); n != 1 {
		t.Fatalf("%d heartbeats were sent, want 1: they do not wait for the save", n)
	}
	if n := contractCount(sent, proto.RequestVoteResp); n != 0 {
		t.Fatalf("%d vote responses were sent although the save failed", n)
	}
}

// TestNewEngine_CommitForwardWaitsForApplyTier: NewEngine wires every commit
// worker's forward to give up on the apply tier's stop.
func TestNewEngine_CommitForwardWaitsForApplyTier(t *testing.T) {
	e := NewEngine(newTestHostConfig(), newTestLogDB(), newTestSender(), nil, nil, nil)
	if len(e.commitWorkers) == 0 {
		t.Fatal("fixture: the engine has no commit workers")
	}
	for i, cw := range e.commitWorkers {
		if cw.forwardGiveUpC() != (<-chan struct{})(e.applyStopC) {
			t.Errorf("commit worker %d does not give up on the apply tier's stop", i)
		}
	}
}
