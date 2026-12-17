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

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestProcessReady_PanicBeforeEnqueueClearsCommitInFlight: GetUpdate marks
// the update's committed entries in flight; a callback that panics before
// enqueueForCommit destroys the update. The recovery ends the batch, so a
// requested fold reaches the commit index rather than waiting at processed
// for a Commit that never comes.
func TestProcessReady_PanicBeforeEnqueueClearsCommitInFlight(t *testing.T) {
	sender := newTestSender()
	ws := NewWorkSignal(1)
	commitC := make(chan *commitItem, 16)
	cb := newTestCallback()
	sw := newStepWorker(0, time.Millisecond, sender, ws, commitC, cb, make(chan struct{}), nil)

	peer, lr := newMultiNodeLeaderTestPeer(t, 1, 1)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	sw.loadNode(node)

	cycle := func() {
		t.Helper()
		ws.Notify(1)
		sw.processReady()
		select {
		case item := <-commitC:
			if err := peer.Commit(item.update); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if n := len(item.update.CommittedEntries); n > 0 {
				// Stand in for the apply worker.
				node.lastApplied.Store(item.update.CommittedEntries[n-1].Index)
			}
			node.commitPending.Store(false)
		default:
		}
	}
	cycle()
	node.DeliverReadIndex(42)
	cycle()
	node.DeliverProposal([]proto.Entry{{Cmd: []byte("x")}})
	cycle()

	term, _, _, lastIdx, _, _ := peer.DiagRaftState()
	for _, from := range []uint64{2, 3} {
		if err := peer.Handle(proto.Message{
			Type: proto.ReplicateResp, From: from, LogIndex: lastIdx, Term: term,
		}); err != nil {
			t.Fatalf("Handle(ReplicateResp): %v", err)
		}
	}
	if _, committed, processed, _, _, _ := peer.DiagRaftState(); committed != lastIdx || processed >= lastIdx {
		t.Fatalf("fixture: committed %d processed %d, want %d committed and not yet handed out",
			committed, processed, lastIdx)
	}
	if got := peer.ConfigFoldedThrough(); got >= lastIdx {
		t.Fatalf("fixture: fold marker %d before the update, want below %d", got, lastIdx)
	}
	node.Deliver(proto.Message{Type: proto.HeartbeatResp, From: 2, Term: term, Hint: 1})
	node.Deliver(proto.Message{Type: proto.HeartbeatResp, From: 3, Term: term, Hint: 1})

	cb.panicOnReadyToRead = true
	panicked := func() (p bool) {
		defer func() {
			if r := recover(); r != nil {
				p = true
			}
		}()
		ws.Notify(1)
		sw.processReady()
		return false
	}()
	if !panicked {
		t.Fatal("fixture: OnReadyToRead did not fire")
	}
	if sw.extractedNode != node || sw.enqueuingNode != nil {
		t.Fatalf("fixture: extractedNode %v enqueuingNode %v, want the node extracted and "+
			"not yet enqueued", sw.extractedNode, sw.enqueuingNode)
	}
	peer.RequestConfigFold()
	peer.Tick()
	if got := peer.ConfigFoldedThrough(); got >= lastIdx {
		t.Fatalf("fixture: fold marker %d with the batch ending at %d in flight, want below it",
			got, lastIdx)
	}

	sw.recoverAbnormalExit(errors.New("panic in OnReadyToRead"))

	peer.RequestConfigFold()
	peer.Tick()
	if got := peer.ConfigFoldedThrough(); got != lastIdx {
		t.Fatalf("fold marker %d after the discarded update, want %d: the batch "+
			"is still counted in flight", got, lastIdx)
	}
}
