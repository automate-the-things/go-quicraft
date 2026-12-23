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
	"log"
	"log/slog"
	"strings"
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

// panicOnMessageHandler is a slog handler that panics on a record whose
// message starts with prefix, standing in for a user log handler that exits
// abnormally on the step worker.
type panicOnMessageHandler struct{ prefix string }

func (h panicOnMessageHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h panicOnMessageHandler) Handle(_ context.Context, r slog.Record) error {
	if strings.HasPrefix(r.Message, h.prefix) {
		panic("log handler panic: " + r.Message)
	}
	return nil
}
func (h panicOnMessageHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h panicOnMessageHandler) WithGroup(string) slog.Handler      { return h }

// TestStepWorker_PartialRefusalSettledOnPanic pins (#1547) that worker
// recovery keeps raft's definite refusals definite: when a log handler
// panics on the refusal warning, before the rejection callbacks run,
// settleInFlight refuses the refused entry with its own error through
// OnProposalRejected and fails only the appended entries maybe-applied
// through OnProposalFailed. Both proposal paths are covered.
func TestStepWorker_PartialRefusalSettledOnPanic(t *testing.T) {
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
		ws.Notify(1)
		sw.processReady() // the election update
		select {
		case item := <-commitC:
			if err := lr.Append(item.update.EntriesToSave); err != nil {
				t.Fatalf("pipelined=%v: append: %v", pipelined, err)
			}
			if err := peer.Commit(item.update); err != nil {
				t.Fatalf("pipelined=%v: commit: %v", pipelined, err)
			}
			node.commitPending.Store(false)
		default:
		}

		node.DeliverProposal([]proto.Entry{{Key: 101, Cmd: []byte("a")}})
		node.DeliverProposal([]proto.Entry{{Key: 102, Type: proto.EntryNormal | proto.EntryCompressFlag, Cmd: []byte("b")}})
		node.DeliverProposal([]proto.Entry{{Key: 103, Cmd: []byte("c")}})

		prev := slog.Default()
		prevW, prevFlags, prevPrefix := log.Writer(), log.Flags(), log.Prefix()
		slog.SetDefault(slog.New(panicOnMessageHandler{prefix: "batched proposal failed"}))
		panicked := func() (p any) {
			defer func() { p = recover() }()
			if pipelined {
				batch, id := node.DrainProposalBatch(sw.commitProposeBuf)
				sw.commitProposeBuf = batch
				sw.commitProposeBatch = id
				sw.inFlight = stepInFlight{node: node, proposals: sw.commitProposeBuf}
				sw.runCommitPendingPhase2(1, node, nil)
			} else {
				sw.drainAndHandleProposals(1, node)
			}
			return nil
		}()
		slog.SetDefault(prev)
		log.SetOutput(prevW)
		log.SetFlags(prevFlags)
		log.SetPrefix(prevPrefix)
		if panicked == nil {
			t.Fatalf("pipelined=%v: the refusal warning did not panic", pipelined)
		}
		if n := cb.proposalRejectedCount.Load(); n != 0 {
			t.Fatalf("pipelined=%v: OnProposalRejected fired %d times before recovery", pipelined, n)
		}
		sw.settleInFlight(errors.New("worker panic"))

		rejected := append([]proposalFailedCall(nil), cb.proposalRejectedCalls...)
		if len(rejected) != 1 || len(rejected[0].entries) != 1 || rejected[0].entries[0].Key != 102 {
			t.Fatalf("pipelined=%v: OnProposalRejected calls %+v, want one for key 102 alone", pipelined, rejected)
		}
		if !errors.Is(rejected[0].err, raft.ErrReservedEntryType) {
			t.Fatalf("pipelined=%v: refusal %v, want ErrReservedEntryType", pipelined, rejected[0].err)
		}
		failed := append([]proposalFailedCall(nil), cb.proposalFailedCalls...)
		if len(failed) != 1 || len(failed[0].entries) != 2 || failed[0].entries[0].Key != 101 || failed[0].entries[1].Key != 103 {
			t.Fatalf("pipelined=%v: OnProposalFailed calls %+v, want one for keys 101 and 103", pipelined, failed)
		}
		sw.commitProposeBuf = sw.commitProposeBuf[:0]
	}
}

// TestStepWorker_WholeRefusalSettledOnPanic pins that a refusal of the whole
// batch is recorded with its error before the refusal is logged: when the
// worker exits abnormally there, recovery refuses the batch with raft's own
// error, not ErrDropped, on both the plain and the commitPending path.
func TestStepWorker_WholeRefusalSettledOnPanic(t *testing.T) {
	for _, pipelined := range []bool{false, true} {
		sender := newTestSender()
		ws := NewWorkSignal(1)
		commitC := make(chan *commitItem, 16)
		stopC := make(chan struct{})
		cb := newTestCallback()
		sw := newStepWorker(0, time.Millisecond, sender, ws, commitC, cb, stopC, nil)

		// A follower with no leader refuses every proposal.
		peer, lr := newTestPeer(t, 1, 1)
		cfg := config.Config{ShardID: 1, ReplicaID: 1}
		cfg.SetDefaults()
		node := NewNode(peer, nil, lr, cfg, nil, "", nil)
		sw.loadNode(node)

		node.DeliverProposal([]proto.Entry{{Key: 101, Cmd: []byte("a")}})
		node.DeliverProposal([]proto.Entry{{Key: 102, Cmd: []byte("b")}})

		prev := slog.Default()
		prevW, prevFlags, prevPrefix := log.Writer(), log.Flags(), log.Prefix()
		slog.SetDefault(slog.New(panicOnMessageHandler{prefix: "batched proposal failed"}))
		panicked := func() (p any) {
			defer func() { p = recover() }()
			if pipelined {
				batch, id := node.DrainProposalBatch(sw.commitProposeBuf)
				sw.commitProposeBuf = batch
				sw.commitProposeBatch = id
				sw.inFlight = stepInFlight{node: node, proposals: sw.commitProposeBuf}
				sw.runCommitPendingPhase2(1, node, nil)
			} else {
				sw.drainAndHandleProposals(1, node)
			}
			return nil
		}()
		slog.SetDefault(prev)
		log.SetOutput(prevW)
		log.SetFlags(prevFlags)
		log.SetPrefix(prevPrefix)
		if panicked == nil {
			t.Fatalf("pipelined=%v: the refusal warning did not panic", pipelined)
		}
		if n := cb.proposalRejectedCount.Load(); n != 0 {
			t.Fatalf("pipelined=%v: OnProposalRejected fired %d times before recovery", pipelined, n)
		}
		sw.settleInFlight(errors.New("worker panic"))

		if n := len(cb.proposalFailedCalls); n != 0 {
			t.Fatalf("pipelined=%v: OnProposalFailed fired %d times for a batch raft refused", pipelined, n)
		}
		var keys []uint64
		for _, call := range cb.proposalRejectedCalls {
			var notLeader *raft.NotLeaderError
			if !errors.As(call.err, &notLeader) {
				t.Fatalf("pipelined=%v: refusal %v, want raft's *NotLeaderError", pipelined, call.err)
			}
			for _, e := range call.entries {
				keys = append(keys, e.Key)
			}
		}
		if len(keys) != 2 || keys[0] != 101 || keys[1] != 102 {
			t.Fatalf("pipelined=%v: refused keys %v, want [101 102]", pipelined, keys)
		}
		sw.commitProposeBuf = sw.commitProposeBuf[:0]
	}
}
