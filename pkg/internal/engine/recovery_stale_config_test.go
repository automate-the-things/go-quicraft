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
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// recoveryStaleConfigChange encodes a config change entry payload.
func recoveryStaleConfigChange(t *testing.T, cc proto.ConfigChange) []byte {
	t.Helper()
	buf := make([]byte, cc.Size())
	if _, err := cc.MarshalTo(buf); err != nil {
		t.Fatalf("marshal config change: %v", err)
	}
	return buf
}

// TestRecovering_CommittedGrowthWithheldIsNotCampaignedAgainst is #1459 case A
// through the step worker. Shard {1,2,3} grows to {1,2,3,4,5}: both adds are
// replicated to replica 1 and then committed while it recovers a snapshot, so
// holdEntries withholds them from the apply path and membership never folds
// them. Replica 1 must still campaign against the committed five-voter set,
// or after a cut {1,2} | {3,4,5} it wins on the votes of 1 and 2 while 3
// leads {3,4,5}.
func TestRecovering_CommittedGrowthWithheldIsNotCampaignedAgainst(t *testing.T) {
	sender := newTestSender()
	ws := NewWorkSignal(1)
	commitC := make(chan *commitItem, 16)
	cb := newTestCallback()
	stopC := make(chan struct{})
	defer close(stopC)
	sw := newStepWorker(0, time.Millisecond, sender, ws, commitC, cb, stopC, nil)

	lr := logdb.NewLogReader(1, 1, newTestLogDB())
	lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{
		Addresses: map[uint64]string{1: "a1", 2: "a2", 3: "a3"},
	}})
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	node := NewNode(peer, nil, lr, cfg, nil, "", nil)
	sw.loadNode(node)
	// The replica voted for 3, the leader that replicates the adds.
	voteForLeader(t, peer, 1, 3)

	// cycle steps the inbox and persists what the step worker hands the
	// commit worker, applying nothing beyond what the update carries.
	cycle := func(msg proto.Message) {
		t.Helper()
		if !node.Deliver(msg) {
			t.Fatal("inbox refused the message")
		}
		ws.Notify(1)
		sw.processReady()
		select {
		case item := <-commitC:
			if len(item.update.CommittedEntries) != 0 {
				t.Fatalf("recovering node extracted %d committed entries",
					len(item.update.CommittedEntries))
			}
			if err := peer.Commit(item.update); err != nil {
				t.Fatalf("peer.Commit: %v", err)
			}
		default:
		}
		node.commitPending.Store(false)
	}

	node.SetRecovering(true)
	entries := []proto.Entry{
		{Index: 1, Term: 1, Type: proto.EntryConfigChange, Cmd: recoveryStaleConfigChange(t,
			proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: "a4"})},
		{Index: 2, Term: 1, Type: proto.EntryConfigChange, Cmd: recoveryStaleConfigChange(t,
			proto.ConfigChange{Type: proto.AddNode, ReplicaID: 5, Address: "a5"})},
	}
	cycle(proto.Message{Type: proto.Replicate, ShardID: 1, From: 3, To: 1, Term: 1,
		Entries: entries})
	// The leader commits both adds; the recovering replica learns it.
	cycle(proto.Message{Type: proto.Replicate, ShardID: 1, From: 3, To: 1, Term: 1,
		LogIndex: 2, LogTerm: 1, Commit: 2})
	if got := len(peer.GetMembership().Addresses); got != 3 {
		t.Fatalf("fixture: membership has %d voters while the adds are "+
			"withheld, want 3", got)
	}
	peer.DrainMessages()

	// The leader is cut off; replica 1's election timer fires.
	var targets []uint64
	for range 3 * int(cfg.ElectionRTT) {
		peer.Tick()
		for _, m := range peer.DrainMessages() {
			if m.Type == proto.RequestVote || m.Type == proto.RequestPreVote {
				targets = append(targets, m.To)
			}
		}
		if len(targets) > 0 {
			break
		}
	}
	slices.Sort(targets)
	if !slices.Equal(targets, []uint64{2, 3, 4, 5}) {
		t.Fatalf("recovering replica solicited %v, want [2 3 4 5]: both adds "+
			"are committed in its log, so a campaign over {1,2,3} can win on "+
			"the votes of 1 and 2 alone", targets)
	}
}

// TestFoldFault_FailsTheShardWithoutACommit: a configuration fault found
// before a campaign fails the shard through the step worker. Nothing is
// committed and no commit batch is built by hand: the replica only ticks.
//
// The snapshot holds 64 voters, the most the ReadIndex ack word can track.
// The uncommitted tail adds a 65th and, after it, a 66th, which proves the
// 65th committed. The campaign view over the proven change cannot be mirrored,
// and that fault must reach OnShardFailed, once, with ErrTooManyVotingMembers.
// Replica 1 is a voter: an observer never campaigns, so it never builds the
// view in which the fault lies.
func TestFoldFault_FailsTheShardWithoutACommit(t *testing.T) {
	sender := newTestSender()
	ws := NewWorkSignal(1)
	commitC := make(chan *commitItem, 16)
	cb := newTestCallback()
	stopC := make(chan struct{})
	defer close(stopC)
	sw := newStepWorker(0, time.Millisecond, sender, ws, commitC, cb, stopC, nil)

	voters := make(map[uint64]string, raft.MaxVotingMembers)
	for id := uint64(1); id <= raft.MaxVotingMembers; id++ {
		voters[id] = fmt.Sprintf("a%d", id)
	}
	lr := logdb.NewLogReader(1, 1, newTestLogDB())
	lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{Addresses: voters}})
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	node := NewNode(peer, nil, lr, cfg, nil, "", nil)
	sw.loadNode(node)
	// The replica voted for 2, the leader that replicates the tail.
	voteForLeader(t, peer, 1, 2)

	// step runs one step-worker pass and persists what it hands the commit
	// worker. The update may carry no committed entry.
	step := func() {
		t.Helper()
		ws.Notify(1)
		sw.processReady()
		select {
		case item := <-commitC:
			if len(item.update.CommittedEntries) != 0 {
				t.Fatalf("step extracted %d committed entries, want none",
					len(item.update.CommittedEntries))
			}
			if err := peer.Commit(item.update); err != nil {
				t.Fatalf("peer.Commit: %v", err)
			}
		default:
		}
		node.commitPending.Store(false)
	}

	add := func(id uint64) []byte {
		return recoveryStaleConfigChange(t, proto.ConfigChange{
			Type: proto.AddNode, ReplicaID: id, Address: fmt.Sprintf("a%d", id)})
	}
	if !node.Deliver(proto.Message{Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1,
		Entries: []proto.Entry{
			{Index: 1, Term: 1, Type: proto.EntryConfigChange, Cmd: add(raft.MaxVotingMembers + 1)},
			{Index: 2, Term: 1, Type: proto.EntryConfigChange, Cmd: add(raft.MaxVotingMembers + 2)},
		}}) {
		t.Fatal("inbox refused the tail")
	}
	step()
	peer.DrainMessages()
	if n := cb.shardFailedCount.Load(); n != 0 {
		t.Fatalf("fixture: shard failed %d times before any tick", n)
	}

	// The leader is cut off; only ticks reach replica 1.
	for range 4 * int(cfg.ElectionRTT) {
		peer.Tick()
		step()
		if cb.shardFailedCount.Load() > 0 {
			break
		}
	}
	for range 4 {
		peer.Tick()
		step()
	}
	cb.mu.Lock()
	calls := slices.Clone(cb.shardFailedCalls)
	cb.mu.Unlock()
	if len(calls) != 1 {
		t.Fatalf("OnShardFailed fired %d times, want once: a configuration "+
			"fault found before a campaign must fail the shard", len(calls))
	}
	if !errors.Is(calls[0].err, raft.ErrTooManyVotingMembers) {
		t.Fatalf("OnShardFailed error = %v, want ErrTooManyVotingMembers", calls[0].err)
	}
}
