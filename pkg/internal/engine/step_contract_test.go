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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestSealHold_UnloadedNodeIsNotHeld: a sealed refusal drops the update of a
// node that was unloaded meanwhile. Holding it would keep a torn-down
// incarnation frozen, with its commit pending, until the barrier unseals.
func TestSealHold_UnloadedNodeIsNotHeld(t *testing.T) {
	const shard = 7
	f := newSealHoldFixture(t, shard)
	node, u := newLeaderNode(t, shard)
	node.commitPending.Store(true)
	node.unloaded.Store(true)

	f.cw.holdSealed(node, u, nil)

	if node.sealHeld.Load() {
		t.Error("the unloaded node is held")
	}
	if node.commitPending.Load() {
		t.Error("the unloaded node still has its commit pending")
	}
	if n := len(f.cw.held); n != 0 {
		t.Errorf("the worker holds %d shards, want none", n)
	}
}

// TestWorkSignal_NoLostWakeupUnderConcurrentConsumer: a consumer that waits,
// clears the flag and then swaps sees every shard notified concurrently. A
// notification that finds the flag set relies on that order, and on the shard
// being marked ready before the flag is read.
func TestWorkSignal_NoLostWakeupUnderConcurrentConsumer(t *testing.T) {
	const (
		rounds    = 2000
		notifiers = 8
	)
	ws := NewWorkSignal(1)
	deadline := time.NewTimer(60 * time.Second)
	defer deadline.Stop()
	for round := range rounds {
		var wg sync.WaitGroup
		for shard := uint64(1); shard <= notifiers; shard++ {
			wg.Go(func() { ws.Notify(shard) })
		}
		seen := make(map[uint64]struct{}, notifiers)
		for len(seen) < notifiers {
			select {
			case <-ws.WaitC(0):
			case <-deadline.C:
				t.Fatalf("round %d: the consumer was never woken for %d of %d notified shards",
					round, notifiers-len(seen), notifiers)
			}
			ws.ClearNotified(0)
			for shard := range ws.Swap(0) {
				seen[shard] = struct{}{}
			}
		}
		wg.Wait()
	}
}

// contractInstall is a local InstallSnapshot for shard 1 at index.
func contractInstall(index uint64) proto.Message {
	return proto.Message{
		Type: proto.InstallSnapshot, Origin: proto.OriginLocal,
		From: 2, To: 1, ShardID: 1,
		Snapshot: proto.Snapshot{Index: index, Term: 1},
	}
}

// newContractStepWorker returns a step worker that is never started.
func newContractStepWorker(cb Callback) *stepWorker {
	return newStepWorker(0, time.Millisecond, newTestSender(), NewWorkSignal(1), nil, cb, make(chan struct{}), nil)
}

// TestDeferSnapshot_HighestIndexWins: of the local installs deferred for a
// shard only the highest is kept. The receive behind each dropped one is told
// it was superseded; the same install arriving again supersedes nothing.
func TestDeferSnapshot_HighestIndexWins(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), installVerdictWait)
	defer cancel()
	sw := newContractStepWorker(newTestCallback())
	node := newFenceTestNode(1)
	lower, highest, late := node.AwaitInstallVerdict(10), node.AwaitInstallVerdict(20), node.AwaitInstallVerdict(15)

	for _, step := range []struct{ index, want uint64 }{{10, 10}, {20, 20}, {15, 20}, {20, 20}} {
		sw.deferSnapshot(node, 1, contractInstall(step.index))
		kept := sw.deferredSnapshots[1]
		if len(kept) != 1 {
			t.Fatalf("after install %d: %d installs deferred, want 1", step.index, len(kept))
		}
		if got := kept[0].Snapshot.Index; got != step.want {
			t.Fatalf("after install %d: index %d deferred, want %d", step.index, got, step.want)
		}
	}
	requireInstallOutcome(ctx, t, lower, InstallSuperseded, "install 10, replaced by 20")
	requireInstallOutcome(ctx, t, late, InstallSuperseded, "install 15, below the deferred 20")
	requireNoInstallVerdict(ctx, t, highest, "install 20, still deferred")
}

// TestDiscardPaused_AnswersLocalInstallsSuperseded: emptying a paused node's
// inbox answers every local install it drops, whether still in the inbox or
// already deferred, so no snapshot receive is left waiting.
func TestDiscardPaused_AnswersLocalInstallsSuperseded(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), installVerdictWait)
	defer cancel()
	sw := newContractStepWorker(newTestCallback())
	node := newFenceTestNode(1)
	deferred, queued := node.AwaitInstallVerdict(20), node.AwaitInstallVerdict(30)
	sw.deferSnapshot(node, 1, contractInstall(20))
	if !node.DeliverLocal(contractInstall(30)) {
		t.Fatal("the inbox refused the local install")
	}
	if !node.Deliver(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, ShardID: 1, Term: 1}) {
		t.Fatal("the inbox refused the wire message")
	}

	sw.discardPaused(1, node)

	requireInstallOutcome(ctx, t, queued, InstallSuperseded, "the install in the inbox")
	requireInstallOutcome(ctx, t, deferred, InstallSuperseded, "the deferred install")
	if left := node.DrainInbox(nil); len(left) != 0 {
		t.Errorf("%d messages left in the inbox, want none", len(left))
	}
	if _, ok := sw.deferredSnapshots[1]; ok {
		t.Error("the deferred install is still buffered")
	}
}

// TestPublishLeaderUpdate_TermChurnWithoutLeaderSilent: terms that advance
// while no leader is known are campaigns, not leadership changes, and are not
// published. The first leader after them is.
func TestPublishLeaderUpdate_TermChurnWithoutLeaderSilent(t *testing.T) {
	cb := newTestCallback()
	sw := newContractStepWorker(cb)
	for _, term := range []uint64{5, 6, 7} {
		sw.publishLeaderUpdate(1, &Node{}, 0, term)
	}
	if !sw.publishLeaderUpdate(1, &Node{}, 2, 7) {
		t.Error("the first known leader was not reported as published")
	}
	cb.mu.Lock()
	defer cb.mu.Unlock()
	want := []leaderCall{{shardID: 1, leaderID: 2, term: 7}}
	if !slices.Equal(cb.leaderCalls, want) {
		t.Errorf("OnLeaderUpdated calls = %+v, want %+v", cb.leaderCalls, want)
	}
}
