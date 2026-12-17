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
