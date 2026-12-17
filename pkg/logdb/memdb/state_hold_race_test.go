package memdb

import (
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestSaveStateConcurrentVotesOneWins races two saves that each vote for a
// different candidate in the same term. Each is a valid successor of the
// stored state, but not of the other: once one vote is stored, the other is
// a vote change in the same term and must be refused. If SaveState checked
// the stored state under one hold of the node lock and applied under
// another, both could pass the check before either applied, and the second
// apply would overwrite a vote the first save had already reported stored.
func TestSaveStateConcurrentVotesOneWins(t *testing.T) {
	const rounds = 2000
	db := New()
	defer db.Close()
	for r := uint64(1); r <= rounds; r++ {
		if err := db.SaveState([]logdb.Update{{
			ShardID: 1, ReplicaID: r, State: logdb.State{Term: 5},
		}}); err != nil {
			t.Fatalf("round %d: seed: %v", r, err)
		}
		var (
			start sync.WaitGroup
			done  sync.WaitGroup
			errs  [2]error
		)
		start.Add(1)
		for w := range errs {
			done.Add(1)
			go func(w int) {
				defer done.Done()
				start.Wait()
				errs[w] = db.SaveState([]logdb.Update{{
					ShardID: 1, ReplicaID: r,
					State: logdb.State{Term: 5, Vote: uint64(w + 2)},
				}})
			}(w)
		}
		start.Done()
		done.Wait()

		won := -1
		for w, err := range errs {
			var regression *logdb.HardStateRegressionError
			switch {
			case err == nil:
				if won >= 0 {
					t.Fatalf("round %d: both votes in term 5 were stored", r)
				}
				won = w
			case errors.As(err, &regression):
			default:
				t.Fatalf("round %d: writer %d: %v", r, w, err)
			}
		}
		if won < 0 {
			t.Fatalf("round %d: both votes were refused", r)
		}
		st, _, err := db.ReadState(1, r)
		if err != nil {
			t.Fatalf("round %d: read: %v", r, err)
		}
		if want := uint64(won + 2); st.Vote != want {
			t.Fatalf("round %d: stored vote %d, want %d (the save that succeeded)", r, st.Vote, want)
		}
	}
}
