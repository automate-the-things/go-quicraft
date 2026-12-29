package engine

import (
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestStateRegression_OneShardFailsAlone submits one batch of two shards in
// which the store refuses shard 1's hard state because it goes back. Shard 1
// fails alone with nothing of its update written; shard 2's update persists
// and its node carries on: it sends what it owes, forwards the entry to
// apply and takes another update. Nothing of shard 1 is sent. The refusal is not
// retried.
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
	// Each shard owes an ordered message to its write.
	for _, u := range []proto.Update{uA, uB} {
		w.cw.orderedMsgsBuf[u.ShardID] = []proto.Message{{
			Type: proto.ReplicateResp, ShardID: u.ShardID, From: 1, To: 2, Term: u.State.Term,
		}}
	}
	sender := w.cw.sender.(*testSender)
	requireNothingOfShard1Sent := func(when string) {
		t.Helper()
		for _, m := range sender.sentMessages() {
			if m.ShardID == 1 {
				t.Fatalf("%s: %v of the refused shard 1 was sent", when, m.Type)
			}
		}
	}
	requireApplied := func(when string, want [][2]uint64) {
		t.Helper()
		select {
		case ai := <-w.cw.applyC:
			if ai.update.ShardID != 2 {
				t.Fatalf("%s: shard %d forwarded to apply, want shard 2", when, ai.update.ShardID)
			}
			if got := entryIDs(ai.update.CommittedEntries); fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%s: shard 2 applies %v, want %v", when, got, want)
			}
		default:
			t.Fatalf("%s: shard 2 forwarded nothing to apply", when)
		}
		// The apply worker would record the entries applied and release the
		// shard.
		nodeB.lastApplied.Store(want[len(want)-1][0])
		nodeB.commitPending.Store(false)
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
	requireNothingOfShard1Sent("after the batch")
	var shard2Sent bool
	for _, m := range sender.sentMessages() {
		shard2Sent = shard2Sent || m.ShardID == 2
	}
	if !shard2Sent {
		t.Fatal("shard 2's ordered message was not sent after its write")
	}
	requireApplied("after the batch", entryIDs(uB.EntriesToSave))

	// Shard 2 takes another update: a proposal, saved and applied.
	if _, err := nodeB.peer.Propose([]proto.Entry{{Cmd: []byte("next")}}); err != nil {
		t.Fatalf("Propose(shard 2): %v", err)
	}
	next := rederive(t, nodeB)
	if len(next.EntriesToSave) == 0 {
		t.Fatal("fixture: shard 2's next update saves no entry")
	}
	w.process([]*Node{nodeB}, []proto.Update{next})
	if nodeB.IsFailed() {
		t.Fatal("shard 2 failed on its next update")
	}
	if _, last, err := db.EntryRange(2, 1); err != nil || last < next.EntriesToSave[0].Index {
		t.Fatalf("shard 2's next entry not persisted: last %d, %v", last, err)
	}
	requireApplied("after the next update", entryIDs(next.EntriesToSave))
	requireNothingOfShard1Sent("after the next update")
	if n := w.cb.shardFailedCount.Load(); n != 1 {
		t.Fatalf("%d shard(s) failed, want 1", n)
	}
}
