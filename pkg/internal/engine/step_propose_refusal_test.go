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
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestStepWorker_InvalidEntryRefusedAlone pins that a batch of local
// proposals with one invalid entry (a Type bit outside proto.EntryTypeMask)
// refuses that entry alone: OnProposalRejected completes only its proposer,
// with raft's refusal, and the entries either side of it commit. Both
// proposal paths are covered: the ordinary drain and the commit-pending
// pipeline.
func TestStepWorker_InvalidEntryRefusedAlone(t *testing.T) {
	for _, pipelined := range []bool{false, true} {
		sender := newTestSender()
		ws := NewWorkSignal(1)
		commitC := make(chan *commitItem, 16)
		stopC := make(chan struct{})
		cb := newTestCallback()
		sw := newStepWorker(0, time.Millisecond, sender, ws, commitC, cb, stopC, nil)

		peer, lr := newTestPeer(t, 1, 1)
		cfg := config.Config{ShardID: 1, ReplicaID: 1}
		cfg.SetDefaults()
		node := NewNode(peer, nil, lr, cfg, nil, "", nil)
		sw.loadNode(node)
		tickPeerToLeader(peer)

		committed := map[uint64]bool{}
		cycle := func() {
			ws.Notify(1)
			sw.processReady()
			select {
			case item := <-commitC:
				if err := lr.Append(item.update.EntriesToSave); err != nil {
					t.Fatalf("pipelined=%v: append: %v", pipelined, err)
				}
				if err := peer.Commit(item.update); err != nil {
					t.Fatalf("pipelined=%v: commit: %v", pipelined, err)
				}
				for _, e := range item.update.CommittedEntries {
					committed[e.Key] = true
					node.lastApplied.Store(e.Index) // play the apply worker
				}
				node.commitPending.Store(false)
			default:
			}
		}
		cycle() // the election update

		node.DeliverProposal([]proto.Entry{{Key: 101, Cmd: []byte("a")}})
		node.DeliverProposal([]proto.Entry{{Key: 102, Type: proto.EntryNormal | proto.EntryCompressFlag, Cmd: []byte("b")}})
		node.DeliverProposal([]proto.Entry{{Key: 103, Cmd: []byte("c")}})

		if pipelined {
			batch, id := node.DrainProposalBatch(sw.commitProposeBuf)
			sw.commitProposeBuf = batch
			sw.commitProposeBatch = id
			sw.runCommitPendingPhase2(1, node, nil)
			sw.commitProposeBuf = sw.commitProposeBuf[:0]
		} else {
			sw.drainAndHandleProposals(1, node)
		}

		calls := append([]proposalFailedCall(nil), cb.proposalRejectedCalls...)
		if len(calls) != 1 || len(calls[0].entries) != 1 || calls[0].entries[0].Key != 102 {
			t.Fatalf("pipelined=%v: OnProposalRejected calls %+v, want one for key 102 alone", pipelined, calls)
		}
		if !errors.Is(calls[0].err, raft.ErrReservedEntryType) {
			t.Fatalf("pipelined=%v: refusal %v, want ErrReservedEntryType", pipelined, calls[0].err)
		}
		if got := cb.proposalFailedCount.Load(); got != 0 {
			t.Fatalf("pipelined=%v: OnProposalFailed fired %d times", pipelined, got)
		}

		for i := 0; i < 4 && (!committed[101] || !committed[103]); i++ {
			cycle()
		}
		if !committed[101] || !committed[103] || committed[102] {
			t.Fatalf("pipelined=%v: committed %v, want keys 101 and 103 only", pipelined, committed)
		}
	}
}
