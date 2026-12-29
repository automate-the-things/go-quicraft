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

	"github.com/golang/snappy"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestApplyWorker_GateStopAbandonsBatch: a batch parked behind the pause,
// recovery or save gate is abandoned when its node stops. Nothing reaches the
// state machine, and the node's pipeline markers are released.
func TestApplyWorker_GateStopAbandonsBatch(t *testing.T) {
	gates := []struct {
		name   string
		set    func(*Node)
		clear  func(*Node)
		parked func(n *Node, gid string) bool
	}{
		{"paused", (*Node).pause, func(n *Node) { n.resume() },
			func(n *Node, _ string) bool { return n.applyParked.Load() }},
		{"recovering", func(n *Node) { n.SetRecovering(true) }, func(n *Node) { n.SetRecovering(false) },
			func(_ *Node, gid string) bool { return goroutineSleepingIn(gid, "runShardApply") }},
		{"saving", func(n *Node) { n.SetSaving(true) }, func(n *Node) { n.SetSaving(false) },
			func(_ *Node, gid string) bool { return goroutineSleepingIn(gid, "runShardApply") }},
	}
	for _, gate := range gates {
		t.Run(gate.name, func(t *testing.T) {
			aw := newApplyWorker(0, make(chan *applyItem, 1), &sync.Pool{New: func() any { return &applyItem{} }},
				1, &sync.WaitGroup{}, newTestCallback(), nil, NewWorkSignal(1), make(chan struct{}), nil)
			applier := newPauseApplier()
			node := newFenceTestNode(1)
			node.sm = applier
			node.lastApplied.Store(4)
			node.commitPending.Store(true)
			gate.set(node)
			// Frees the goroutine if the stop does not.
			t.Cleanup(func() { gate.clear(node) })

			ch := make(chan *applyItem, 1)
			ch <- &applyItem{node: node, update: proto.Update{ShardID: 1, ReplicaID: 1,
				CommittedEntries: []proto.Entry{{Index: 5, Term: 1, Cmd: []byte("x")}}}}
			close(ch)
			gidC := make(chan string, 1)
			done := make(chan struct{})
			go func() {
				defer close(done)
				gidC <- goroutineID()
				aw.runShardApply(ch)
			}()
			gid := <-gidC
			waitFor(t, 5*time.Second, time.Millisecond, "the batch never parked behind the gate",
				func() bool { return gate.parked(node, gid) })

			node.Stop()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("the apply goroutine did not return after its node stopped")
			}
			if n := applier.count(); n != 0 {
				t.Fatalf("%d entries were applied behind a closed gate", n)
			}
			if node.commitPending.Load() {
				t.Fatal("commitPending is still set after the batch was abandoned")
			}
			if n := node.applyInFlight.Load(); n != 0 {
				t.Fatalf("applyInFlight = %d after the goroutine returned, want 0", n)
			}
			if la := node.lastApplied.Load(); la != 4 {
				t.Fatalf("lastApplied = %d, want 4: the batch was not applied", la)
			}
		})
	}
}

// TestApplyWorker_DispatcherPanicFailsInFlightBatch: a dispatcher that panics
// between the receive of a batch and its hand-off fails the batch's proposals
// and the shard, and releases the node's pipeline.
func TestApplyWorker_DispatcherPanicFailsInFlightBatch(t *testing.T) {
	_, restore := captureLogOutput(t)
	t.Cleanup(restore)
	cb := newTestCallback()
	e := NewEngine(newTestHostConfig(), nil, newTestSender(), nil, cb, nil)
	aw := e.applyWorkers[0]
	aw.shardChans = nil // the dispatch's insert panics

	node := newFenceTestNode(2)
	node.commitPending.Store(true)
	aw.applyC <- &applyItem{node: node, update: proto.Update{ShardID: 2, ReplicaID: 1,
		CommittedEntries: []proto.Entry{{Index: 1, Term: 1, Key: 9}}}}

	panicked := make(chan bool, 1)
	go func() { panicked <- e.runApplyWorkerOnce(aw) }()
	select {
	case p := <-panicked:
		if !p {
			t.Fatal("fixture: the dispatcher did not panic")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the dispatcher did not return")
	}

	failed := cb.getProposalFailedCalls()
	if len(failed) != 1 || !errors.Is(failed[0].err, errApplyDispatcherPanic) {
		t.Fatalf("OnProposalFailed calls = %+v, want one wrapping errApplyDispatcherPanic", failed)
	}
	if len(failed[0].entries) != 1 || failed[0].entries[0].Key != 9 {
		t.Fatalf("failed entries = %+v, want the batch's entry with key 9", failed[0].entries)
	}
	shard := cb.getShardFailedCalls()
	if len(shard) != 1 || !errors.Is(shard[0].err, errApplyDispatcherPanic) {
		t.Fatalf("OnShardFailed calls = %+v, want one wrapping errApplyDispatcherPanic", shard)
	}
	if node.commitPending.Load() {
		t.Fatal("commitPending is still set for the batch the panic lost")
	}
}

// TestDecodedPart_Edges covers the bounds of one decoded part.
func TestDecodedPart_Edges(t *testing.T) {
	compressed := func(n int) proto.Entry {
		return proto.Entry{Type: proto.EntryCompressFlag, Cmd: snappy.Encode(nil, make([]byte, n))}
	}
	cases := []struct {
		name    string
		entries []proto.Entry
		limit   int
		want    int
	}{
		{"first entry above the limit", []proto.Entry{compressed(200), compressed(1)}, 100, 1},
		{"total equal to the limit", []proto.Entry{compressed(60), compressed(40)}, 100, 2},
		{"total one above the limit", []proto.Entry{compressed(60), compressed(41)}, 100, 1},
		{"no limit", []proto.Entry{compressed(200), compressed(200)}, 0, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			part, err := decodedPart(tc.entries, tc.limit)
			if err != nil {
				t.Fatalf("decodedPart: %v", err)
			}
			if len(part) != tc.want {
				t.Fatalf("part holds %d entries, want %d", len(part), tc.want)
			}
		})
	}
	t.Run("cut-short header", func(t *testing.T) {
		part, err := decodedPart([]proto.Entry{{Type: proto.EntryCompressFlag, Cmd: []byte{0x80}}}, 100)
		var decErr *raft.DecompressError
		if !errors.As(err, &decErr) {
			t.Fatalf("decodedPart = %d entries, err %v, want a *raft.DecompressError", len(part), err)
		}
	})
}
