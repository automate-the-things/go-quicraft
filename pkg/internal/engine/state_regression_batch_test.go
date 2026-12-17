package engine

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestStateRegression_OneShardFailsAlone submits one batch of two shards in
// which the store refuses shard 1's hard state because it goes back. Shard 1
// fails alone with nothing of its update written; shard 2's update persists
// and its node carries on. The refusal is not retried.
func TestStateRegression_OneShardFailsAlone(t *testing.T) {
	db, err := waldb.Open(t.TempDir(), waldb.WithNoSync(true))
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	// A stored term far above the one the new leader's election carries.
	const storedTerm = 100
	if err := db.SaveState([]logdb.Update{{
		ShardID:   1,
		ReplicaID: 1,
		State:     logdb.State{Term: storedTerm, Vote: 1},
	}}); err != nil {
		t.Fatalf("seed SaveState: %v", err)
	}

	w := newRealWALWorker(t, db, nil)
	nodeA, uA := newLeaderNode(t, 1)
	nodeB, uB := newLeaderNode(t, 2)
	if uA.State.Term >= storedTerm {
		t.Fatalf("fixture: shard 1 election term %d, want below %d", uA.State.Term, storedTerm)
	}

	w.process([]*Node{nodeA, nodeB}, []proto.Update{uA, uB})

	if !nodeA.IsFailed() {
		t.Fatal("shard 1, whose hard state goes back, did not fail")
	}
	if nodeB.IsFailed() {
		t.Fatal("shard 2 failed with shard 1's refusal")
	}
	if got := persistedTerm(t, db, 2); got != uB.State.Term {
		t.Fatalf("shard 2 persisted term %d, want %d", got, uB.State.Term)
	}
	st, _, err := db.ReadState(1, 1)
	if err != nil {
		t.Fatalf("ReadState(1): %v", err)
	}
	if st.Term != storedTerm || st.Vote != 1 {
		t.Fatalf("shard 1 state = %+v, want the stored term %d vote 1", st, storedTerm)
	}
	if first, last, err := db.EntryRange(1, 1); err == nil && last >= first && last > 0 {
		t.Fatalf("shard 1 entries [%d, %d] were written from the refused update", first, last)
	}
	if n := w.retries.Load(); n != 0 {
		t.Fatalf("the refusal was retried %d time(s), want none", n)
	}
}
