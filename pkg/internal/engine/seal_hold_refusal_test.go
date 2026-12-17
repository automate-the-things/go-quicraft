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
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// testRefusal is a store's refusal of one shard's update. shard is the
// shard it names; zero names none, as a custom LogDB may.
type testRefusal struct{ shard uint64 }

func (e *testRefusal) Error() string {
	return "test: hard state refused for shard " + strconv.FormatUint(e.shard, 10)
}

func (e *testRefusal) RefusedShard() uint64 { return e.shard }

// refusingLogDB refuses every SaveState that carries refusedShard and
// records the shards of every SaveState call.
type refusingLogDB struct {
	*testLogDB
	refusedShard uint64
	named        bool

	callsMu sync.Mutex
	calls   [][]uint64
}

func (db *refusingLogDB) SaveState(updates []logdb.Update) error {
	shards := make([]uint64, 0, len(updates))
	refuse := false
	for _, u := range updates {
		shards = append(shards, u.ShardID)
		refuse = refuse || u.ShardID == db.refusedShard
	}
	db.callsMu.Lock()
	db.calls = append(db.calls, shards)
	db.callsMu.Unlock()
	if refuse {
		named := uint64(0)
		if db.named {
			named = db.refusedShard
		}
		return fmt.Errorf("store: %w", &testRefusal{shard: named})
	}
	return db.testLogDB.SaveState(updates)
}

func (db *refusingLogDB) savedShards() map[uint64]int {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make(map[uint64]int)
	for _, u := range db.saved {
		out[u.ShardID]++
	}
	return out
}

func (db *refusingLogDB) callLog() string {
	db.callsMu.Lock()
	defer db.callsMu.Unlock()
	return fmt.Sprint(db.calls)
}

// A batch refusal that names its shard takes that shard out: it fails and
// is not submitted again, and the rest is saved. A refusal that names no
// shard saves each update once on its own, and only the refused one fails.
// The last call is shard 2's piggyback save of the commit its batch reached.
func TestShardRefusal_Batch(t *testing.T) {
	tests := []struct {
		name      string
		named     bool
		wantCalls string
	}{
		{name: "named shard", named: true, wantCalls: "[[1 2] [2] [2]]"},
		{name: "no shard named", named: false, wantCalls: "[[1 2] [1] [2] [2]]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := &refusingLogDB{testLogDB: newTestLogDB(), refusedShard: 1, named: tt.named}
			w := newRealWALWorker(t, db, nil)
			nodeA, uA := newLeaderNode(t, 1)
			nodeB, uB := newLeaderNode(t, 2)

			w.process([]*Node{nodeA, nodeB}, []proto.Update{uA, uB})

			if got := db.callLog(); got != tt.wantCalls {
				t.Fatalf("SaveState calls %s, want %s", got, tt.wantCalls)
			}
			if !nodeA.IsFailed() || nodeA.commitPending.Load() {
				t.Fatalf("refused shard failed=%v commitPending=%v, want failed and released",
					nodeA.IsFailed(), nodeA.commitPending.Load())
			}
			if nodeB.IsFailed() {
				t.Fatal("shard 2 failed with shard 1's refusal")
			}
			if n := w.cb.shardFailedCount.Load(); n != 1 {
				t.Fatalf("%d shard(s) failed, want 1", n)
			}
			if n := w.retries.Load(); n != 0 {
				t.Fatalf("the refusal was retried %d time(s), want none", n)
			}
			saved := db.savedShards()
			if saved[1] != 0 || saved[2] != 2 {
				t.Fatalf("saved updates per shard %v, want shard 2's batch and piggyback, shard 1 never", saved)
			}
		})
	}
}

// A refusal of the piggyback's hard state fails the shard as a refused
// batch save does: one attempt, no ordered message sent or requeued,
// nothing forwarded to apply.
func TestShardRefusal_PiggybackFailsShard(t *testing.T) {
	ldb := newTestLogDB()
	sender := newTestSender()
	cw, applyC := newPiggybackCommitWorker(t, ldb, sender)
	var retries int
	cw.retryHookForTest = func(int) { retries++ }

	peer, lr := newPiggybackFollower(t, ldb, 1, 1)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)

	// Entries 1-3 durable, then committed, and a vote granted at term 2:
	// the piggyback carries committed entries, the hard state and an
	// ordered RequestVoteResp.
	replicateTo(t, peer, 0, 0, 0, []proto.Entry{
		{Index: 1, Term: 1, Cmd: []byte("a")},
		{Index: 2, Term: 1, Cmd: []byte("b")},
		{Index: 3, Term: 1, Cmd: []byte("c")},
	})
	saveCycle, err := peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate (cycle 1): %v", err)
	}
	node.commitPending.Store(true)
	cw.batch = append(cw.batch[:0], saveCycle)
	cw.batchNodes = []*Node{node}
	cw.processBatch()
	node.commitPending.Store(true)
	replicateTo(t, peer, 3, 1, 3, nil)
	if err := peer.Handle(proto.Message{
		Type: proto.RequestVote, ShardID: 1, From: 3, To: 1,
		Term: 2, LogIndex: 3, LogTerm: 1, Hint: 3,
	}); err != nil {
		t.Fatalf("Handle(RequestVote): %v", err)
	}
	piggyback, err := peer.GetPiggybackUpdate(node.lastApplied.Load())
	if err != nil {
		t.Fatalf("GetPiggybackUpdate: %v", err)
	}
	if len(piggyback.CommittedEntries) == 0 || piggyback.State.Vote != 3 {
		t.Fatalf("fixture: piggyback committed=%d state=%+v, want entries and vote 3",
			len(piggyback.CommittedEntries), piggyback.State)
	}

	refusing := &refusingLogDB{testLogDB: ldb, refusedShard: 1, named: true}
	cw.logdb = refusing
	savedBefore := ldb.saveCount.Load()
	sentBefore := len(sender.sentMessages())

	if !cw.executePiggyback(node, piggyback) {
		t.Fatal("executePiggyback reported shutdown")
	}
	if !node.IsFailed() || node.commitPending.Load() {
		t.Fatalf("refused piggyback: failed=%v commitPending=%v, want failed and released",
			node.IsFailed(), node.commitPending.Load())
	}
	if got := refusing.callLog(); got != "[[1]]" {
		t.Fatalf("SaveState calls %s, want one attempt", got)
	}
	if retries != 0 {
		t.Fatalf("the refusal was retried %d time(s), want none", retries)
	}
	if ldb.saveCount.Load() != savedBefore {
		t.Fatal("the refused piggyback hard state reached the store")
	}
	for _, m := range sender.sentMessages()[sentBefore:] {
		if !proto.IsFreeOrderMessage(m.Type) {
			t.Fatalf("ordered %v left the replica after the refusal", m.Type)
		}
	}
	select {
	case ai := <-applyC:
		t.Fatalf("refused piggyback forwarded %d entries to apply", len(ai.update.CommittedEntries))
	default:
	}
	// The shard is latched: the step worker never offers it again, so the
	// withheld vote must not be handed back to the peer either.
	again, err := peer.GetUpdate(true, node.lastApplied.Load())
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	for _, m := range again.Messages {
		if m.Type == proto.RequestVoteResp {
			t.Fatal("the vote owed to the refused write was requeued")
		}
	}
}
