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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestRecoveryClampSavesLowerCommit stores commit 10 over entries through 5.
// Recovery clamps the commit to 5, and the first update after a heartbeat
// of a higher term saves that lower commit: the store must take it, since
// the commit index is not guarded. The shard goes on and catches up to
// commit 10 when the leader replicates entries 6 to 10.
func TestRecoveryClampSavesLowerCommit(t *testing.T) {
	db, err := waldb.Open(t.TempDir(), waldb.WithNoSync(true))
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	const shardID, replicaID, leaderID = uint64(1), uint64(1), uint64(2)
	stored := make([]logdb.Entry, 0, 5)
	for i := uint64(1); i <= 5; i++ {
		stored = append(stored, logdb.Entry{Index: i, Term: 1})
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID:   shardID,
		ReplicaID: replicaID,
		Entries:   stored,
		State:     logdb.State{Term: 1, Commit: 10},
	}}); err != nil {
		t.Fatalf("seed SaveState: %v", err)
	}

	lr := logdb.NewLogReader(shardID, replicaID, db)
	lr.SetMembership(proto.Membership{Addresses: map[uint64]string{
		replicaID: "localhost:0",
		leaderID:  "localhost:1",
	}})
	if err := lr.SetRange(1, 5); err != nil {
		t.Fatalf("SetRange: %v", err)
	}
	lr.SetState(proto.State{Term: 1, Commit: 10})
	cfg := config.Config{ShardID: shardID, ReplicaID: replicaID}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if c := peer.RecoveryClamp(); !c.Applied() {
		t.Fatal("fixture: recovery did not clamp the stored commit 10 over entries through 5")
	}
	node := NewNode(peer, nil, lr, cfg, nil, "", nil)
	w := newRealWALWorker(t, db, nil)

	step := func(when string, m proto.Message) proto.Update {
		t.Helper()
		if err := peer.Handle(m); err != nil {
			t.Fatalf("%s: Handle: %v", when, err)
		}
		u, err := peer.GetUpdate(true, node.lastApplied.Load())
		if err != nil {
			t.Fatalf("%s: GetUpdate: %v", when, err)
		}
		node.commitPending.Store(true)
		w.process([]*Node{node}, []proto.Update{u})
		if node.IsFailed() {
			t.Fatalf("%s: the shard failed", when)
		}
		// The apply worker would record the entries applied and release
		// the shard.
		select {
		case ai := <-w.cw.applyC:
			if n := len(ai.update.CommittedEntries); n > 0 {
				node.lastApplied.Store(ai.update.CommittedEntries[n-1].Index)
			}
		default:
		}
		node.commitPending.Store(false)
		return u
	}

	u := step("heartbeat", proto.Message{
		Type: proto.Heartbeat, ShardID: shardID, From: leaderID, To: replicaID, Term: 2, Commit: 5,
	})
	if u.State.Term != 2 || u.State.Commit != 5 {
		t.Fatalf("fixture: heartbeat update state %+v, want term 2 commit 5", u.State)
	}
	st, _, err := db.ReadState(shardID, replicaID)
	if err != nil {
		t.Fatalf("ReadState after heartbeat: %v", err)
	}
	if st.Term != 2 || st.Commit != 5 {
		t.Fatalf("stored state after heartbeat = %+v, want term 2 commit 5", st)
	}

	entries := make([]proto.Entry, 0, 5)
	for i := uint64(6); i <= 10; i++ {
		entries = append(entries, proto.Entry{Index: i, Term: 2})
	}
	step("replicate", proto.Message{
		Type: proto.Replicate, ShardID: shardID, From: leaderID, To: replicaID, Term: 2,
		LogIndex: 5, LogTerm: 1, Commit: 10, Entries: entries,
	})
	st, _, err = db.ReadState(shardID, replicaID)
	if err != nil {
		t.Fatalf("ReadState after replicate: %v", err)
	}
	if st.Term != 2 || st.Commit != 10 {
		t.Fatalf("stored state after replicate = %+v, want term 2 commit 10", st)
	}
	if n := w.cb.shardFailedCount.Load(); n != 0 {
		t.Fatalf("%d shard(s) failed", n)
	}
}
