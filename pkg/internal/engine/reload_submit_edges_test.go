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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// edgeWait bounds each wait of these tests; the hosts that run them are loaded.
const edgeWait = 60 * time.Second

// TestEngine_LoadNodeClearsUnloadedBeforePublish: LoadNode clears a shard's
// unloaded mark in the commit and the apply worker before it publishes the
// node to the step worker. The publication is held on the step worker's
// nodesMu, and a batch handed to the commit worker meanwhile must be applied.
func TestEngine_LoadNodeClearsUnloadedBeforePublish(t *testing.T) {
	const shardID = 7
	cb := newTestCallback()
	e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, cb, nil)
	e.Start()
	defer e.Stop()

	e.LoadNode(newFenceTestNode(shardID))
	e.UnloadNode(shardID)

	peer, lr := newTestPeer(t, shardID, 1)
	cfg := config.Config{ShardID: shardID, ReplicaID: 1}
	cfg.SetDefaults()
	applier := newPauseApplier()
	node := NewNode(peer, applier, lr, cfg, nil, "", nil)
	tickPeerToLeader(peer)
	if _, err := peer.Propose([]proto.Entry{{Cmd: []byte("x")}}); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	update, err := peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	// The sole voter commits its entry once the save is reported; the next
	// update then carries it as committed.
	if err = peer.Commit(update); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if update, err = peer.GetUpdate(true, 0); err != nil {
		t.Fatalf("GetUpdate after the save: %v", err)
	}
	if len(update.CommittedEntries) == 0 {
		t.Fatal("fixture: the update carries no committed entry")
	}
	node.commitPending.Store(true)

	worker := shardID % e.NumWorkers()
	sw := e.stepWorkers[worker]
	sw.nodesMu.Lock()
	publish := sync.OnceFunc(sw.nodesMu.Unlock)
	defer publish() // before e.Stop, which joins the step worker

	gidC := make(chan string, 1)
	loaded := make(chan struct{})
	go func() {
		defer close(loaded)
		gidC <- goroutineID()
		e.LoadNode(node)
	}()
	gid := <-gidC
	waitFor(t, edgeWait, time.Millisecond, "LoadNode never reached the held publication", func() bool {
		stack := goroutineStack(gid)
		return len(stack) > 0 && strings.Contains(stack[0], "[sync.") &&
			strings.Contains(strings.Join(stack, "\n"), "(*stepWorker).loadNode(")
	})

	e.commitWorkers[worker].commitC <- &commitItem{update: update, node: node}
	// A worker that drops the batch clears commitPending without an apply.
	waitFor(t, edgeWait, time.Millisecond, "the batch was neither applied nor dropped",
		func() bool { return !node.commitPending.Load() })
	if got := applier.count(); got == 0 {
		t.Error("the batch was dropped: the shard was still marked unloaded when its node was about to be published")
	}
	if failed := cb.getProposalFailedCalls(); len(failed) != 0 {
		t.Errorf("OnProposalFailed calls = %+v, want none", failed)
	}

	publish()
	select {
	case <-loaded:
	case <-time.After(edgeWait):
		t.Fatal("LoadNode did not return once the publication was released")
	}
}

// TestSubmit_AfterWorkersExit_ReleasesSlot: a request submitted once every
// pool worker has exited is released by submit itself, so the shard keeps
// neither its in-flight entry nor its snapshotting flag.
func TestSubmit_AfterWorkersExit_ReleasesSlot(t *testing.T) {
	const shardID = 7
	stopC := make(chan struct{})
	p := newSnapshotPool(2, nil, nil, newTestCallback(), nil, stopC, nil)
	var wg sync.WaitGroup
	p.start(&wg)
	close(stopC)
	exited := make(chan struct{})
	go func() {
		wg.Wait()
		close(exited)
	}()
	select {
	case <-exited:
	case <-time.After(edgeWait):
		t.Fatal("the pool workers did not exit")
	}

	node := newFenceTestNode(shardID)
	for _, attempt := range []string{"first", "second"} {
		if !node.TryStartSnapshot() {
			t.Fatalf("%s submit: the shard is still marked as snapshotting", attempt)
		}
		err := p.submit(snapshotRequest{shardID: shardID, replicaID: 1, node: node, save: true})
		var dup *SnapshotDuplicateError
		if errors.As(err, &dup) {
			t.Fatalf("%s submit was refused as a duplicate: %v", attempt, err)
		}
		if err != nil {
			t.Fatalf("%s submit: %v", attempt, err)
		}
		if node.snapshotting.Load() {
			t.Errorf("%s submit left the shard marked as snapshotting", attempt)
		}
		if _, held := p.inFlight.Load(uint64(shardID)); held {
			t.Errorf("%s submit left an in-flight entry", attempt)
		}
	}
}
