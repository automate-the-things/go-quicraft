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
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// loadUnloadItem is a committed batch of one entry for node.
func loadUnloadItem(node *Node, index uint64) *applyItem {
	node.commitPending.Store(true)
	return &applyItem{node: node, update: proto.Update{ShardID: node.shardID, ReplicaID: node.replicaID,
		CommittedEntries: []proto.Entry{{Index: index, Term: 1, Cmd: []byte("x")}}}}
}

// TestApplyWorker_UnloadThenReloadWhileBackpressured: an unload answered while
// the dispatcher is blocked on the shard's full channel discards the blocked
// batch, and a reload that follows lets the next incarnation apply.
func TestApplyWorker_UnloadThenReloadWhileBackpressured(t *testing.T) {
	_, restore := captureLogOutput(t)
	t.Cleanup(restore)
	cb := newTestCallback()
	e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, cb, nil)
	aw := e.applyWorkers[1]
	full := make(chan *applyItem, 1)
	full <- &applyItem{}
	aw.shardChans[1] = full
	live := make(chan struct{})
	aw.shardExits[1] = live

	gidC := make(chan string, 1)
	panicked := make(chan bool, 1)
	go func() {
		gidC <- goroutineID()
		panicked <- e.runApplyWorkerOnce(aw)
	}()
	gid := <-gidC
	var once sync.Once
	stop := func() { once.Do(func() { close(e.applyStopC) }) }
	t.Cleanup(stop)

	aw.applyC <- loadUnloadItem(newFenceTestNode(1), 1)
	waitFor(t, 5*time.Second, time.Millisecond, "the dispatcher never blocked on the full channel",
		func() bool { return goroutineBlockedIn(gid, "select", "(*applyWorker).dispatch(") })

	reloaded := make(chan struct{})
	unloaded := make(chan (<-chan struct{}), 1)
	go func() {
		defer close(reloaded)
		unloaded <- aw.requestUnload(1)
		aw.requestReload(1)
	}()
	select {
	case <-reloaded:
	case p := <-panicked:
		t.Fatalf("the dispatcher ended (panicked=%v) on the unload", p)
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked dispatcher did not take the unload and the reload")
	}
	close(live) // the old shard goroutine ends
	select {
	case <-<-unloaded:
	case <-time.After(5 * time.Second):
		t.Fatal("the unload was not acknowledged after the shard goroutine ended")
	}

	applier := newPauseApplier()
	next := newFenceTestNode(1)
	next.sm = applier
	aw.applyC <- loadUnloadItem(next, 1)
	waitFor(t, 5*time.Second, time.Millisecond, "the reloaded shard's batch was not applied",
		func() bool { return applier.count() == 1 })

	failed := cb.getProposalFailedCalls()
	if len(failed) != 1 || !errors.Is(failed[0].err, errApplyItemDiscarded) {
		t.Fatalf("OnProposalFailed calls = %+v, want one wrapping errApplyItemDiscarded", failed)
	}
	stop()
	select {
	case p := <-panicked:
		if p {
			t.Fatal("the dispatcher panicked")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dispatcher did not stop")
	}
}

// TestEngine_LoadNodeClearsUnloaded: once LoadNode has returned for a shard ID
// that was unloaded, the apply worker's unloaded mark is gone and the new
// node's batch is applied, not discarded. It does not cover the order of the
// clear and the node's publication inside LoadNode.
func TestEngine_LoadNodeClearsUnloaded(t *testing.T) {
	cb := newTestCallback()
	e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, cb, nil)
	e.Start()
	defer e.Stop()

	e.LoadNode(newFenceTestNode(7))
	e.UnloadNode(7)

	applier := newPauseApplier()
	node := newFenceTestNode(7)
	node.sm = applier
	e.LoadNode(node)
	e.applyCs[7%uint64(e.NumWorkers())] <- loadUnloadItem(node, 1)

	waitFor(t, 5*time.Second, time.Millisecond, "the reloaded shard's batch was neither applied nor failed",
		func() bool { return applier.count() == 1 || cb.proposalFailedCount.Load() != 0 })
	if failed := cb.getProposalFailedCalls(); len(failed) != 0 {
		t.Fatalf("the reloaded shard's batch was discarded: %+v", failed)
	}
}

// TestEngine_UnloadNodeWaitsForWriteLease: UnloadNode does not return while a
// write lease of the node is held.
func TestEngine_UnloadNodeWaitsForWriteLease(t *testing.T) {
	e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, nil, nil)
	node := newFenceTestNode(1)
	e.LoadNode(node)
	if !node.AcquireWriteLease() {
		t.Fatal("a running node refused a write lease")
	}
	release := sync.OnceFunc(node.ReleaseWriteLease)
	defer release()

	done := make(chan struct{})
	go func() {
		defer close(done)
		e.UnloadNode(1)
	}()
	waitFor(t, 5*time.Second, time.Millisecond, "UnloadNode never stopped the node", node.IsStopped)
	select {
	case <-done:
		t.Fatal("UnloadNode returned while a write lease was held")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("UnloadNode did not return after the lease was released")
	}
}

// TestEngine_UnloadNodeReleasesAfterApplyJoin: on a running engine the shard's
// share of the host-wide limiter is returned only once its apply goroutine
// has ended.
func TestEngine_UnloadNodeReleasesAfterApplyJoin(t *testing.T) {
	cfg := newTestHostConfig()
	cfg.MaxTotalInMemLogSize = 1 << 30
	e := NewEngine(cfg, newTestLogDB(), newTestSender(), nil, nil, nil)
	global := e.GlobalRateLimiter()
	if global == nil {
		t.Fatal("fixture: the engine has no host-wide limiter")
	}

	nodeCfg := config.Config{ShardID: 11, ReplicaID: 1}
	nodeCfg.SetDefaults()
	lr := logdb.NewLogReader(11, 1, newTestLogDB())
	if err := lr.ApplySnapshot(proto.Snapshot{
		Membership: proto.Membership{Addresses: map[uint64]string{1: "localhost:0"}},
	}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	peer, err := raft.NewPeer(nodeCfg, lr, global)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	tickPeerToLeader(peer)
	if _, err := peer.Propose([]proto.Entry{{Key: 1, Cmd: make([]byte, 4096)}}); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	applier := &slowUnloadApplier{started: make(chan struct{}), release: make(chan struct{})}
	node := NewNode(peer, applier, lr, nodeCfg, nil, "", nil)

	e.Start()
	defer e.Stop()
	release := sync.OnceFunc(func() { close(applier.release) })
	defer release()
	e.LoadNode(node)
	e.workSignal.Notify(11)
	select {
	case <-applier.started:
	case <-time.After(5 * time.Second):
		t.Fatal("the leader's committed batch never reached Apply")
	}

	gidC := make(chan string, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		gidC <- goroutineID()
		e.UnloadNode(11)
	}()
	gid := <-gidC
	waitFor(t, 5*time.Second, time.Millisecond, "UnloadNode never reached the apply join",
		func() bool { return goroutineBlockedIn(gid, "chan receive", "(*Engine).UnloadNode(") })
	if global.Get() == 0 {
		t.Fatal("the shard's share was returned while its Apply was still running")
	}
	release()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("UnloadNode did not return after Apply ended")
	}
	if got := global.Get(); got != 0 {
		t.Fatalf("the limiter still holds %d bytes after UnloadNode", got)
	}
}
