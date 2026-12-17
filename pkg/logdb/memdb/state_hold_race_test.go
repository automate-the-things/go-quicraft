package memdb

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/internal/hardstate"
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
			var regression *hardstate.RegressionError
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

// TestSaveStateVotesValidatedTogetherOneWins forces the interleaving the
// lock must exclude: the first save stops after its batch is validated and
// before it is applied (batchValidatedHook), and the second save, a vote for
// another candidate in the same term, runs to the node lock. The hook finds
// the node lock still held, so the second save is validated only after the
// first is applied, and is then refused. No step waits on a timer.
func TestSaveStateVotesValidatedTogetherOneWins(t *testing.T) {
	db := New()
	defer db.Close()
	if err := db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, State: logdb.State{Term: 5}}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	nd := db.getNode(1, 1)
	if nd == nil {
		t.Fatal("seeded node not found")
	}
	vote := func(candidate uint64) error {
		return db.SaveState([]logdb.Update{{
			ShardID: 1, ReplicaID: 1, State: logdb.State{Term: 5, Vote: candidate},
		}})
	}
	var firstValidated atomic.Bool
	atLock := make(chan struct{}, 1)
	secondDone := make(chan struct{})
	var secondErr error
	db.batchLockHook = func(nodeKey) {
		if firstValidated.Load() {
			select {
			case atLock <- struct{}{}:
			default:
			}
		}
	}
	db.batchValidatedHook = func([]logdb.Update) {
		if !firstValidated.CompareAndSwap(false, true) {
			return
		}
		go func() {
			defer close(secondDone)
			secondErr = vote(3)
		}()
		// The second save is at the node lock. This hook runs between the
		// first save's validation and its apply: the node lock must still be
		// held here, so the second save cannot be validated until the first
		// is applied.
		<-atLock
		if nd.mu.TryLock() {
			nd.mu.Unlock()
			t.Error("the node lock is free between the first save's validation and its apply")
		}
	}

	firstErr := vote(2)
	<-secondDone
	if firstErr != nil {
		t.Fatalf("first vote: %v", firstErr)
	}
	var regression *hardstate.RegressionError
	if !errors.As(secondErr, &regression) {
		t.Fatalf("second vote in term 5: got %v, want RegressionError", secondErr)
	}
	st, _, err := db.ReadState(1, 1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if st.Vote != 2 {
		t.Fatalf("stored vote %d, want 2 (the save that succeeded)", st.Vote)
	}
}

// TestSaveStateRefusedFirstSaveKeepsConcurrentWrite runs a second writer on a
// replica that does not exist yet while SaveState is between looking the
// replica up and locking its node, and then refuses SaveState's batch, the
// replica's first save. The refusal must leave the store as the second
// writer left it: what that writer stored and was told it stored must still
// be there, and neither writer may lose it to the other's cleanup.
func TestSaveStateRefusedFirstSaveKeepsConcurrentWrite(t *testing.T) {
	writers := map[string]func(db *MemDB, shardID, replicaID uint64) error{
		"SaveBootstrap": func(db *MemDB, shardID, replicaID uint64) error {
			return db.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{Join: true})
		},
		"SaveState": func(db *MemDB, shardID, replicaID uint64) error {
			return db.SaveState([]logdb.Update{{
				ShardID: shardID, ReplicaID: replicaID,
				State:   logdb.State{Term: 7, Vote: 2},
				Entries: []logdb.Entry{{Index: 1, Term: 7}},
			}})
		},
	}
	stored := map[string]func(db *MemDB, shardID, replicaID uint64) error{
		"SaveBootstrap": func(db *MemDB, shardID, replicaID uint64) error {
			_, ok, err := db.GetBootstrap(shardID, replicaID)
			if err == nil && !ok {
				err = errors.New("stored bootstrap lost")
			}
			return err
		},
		"SaveState": func(db *MemDB, shardID, replicaID uint64) error {
			st, _, err := db.ReadState(shardID, replicaID)
			if err == nil && st.Term != 7 {
				err = errors.New("stored hard state lost")
			}
			return err
		},
	}
	for name, write := range writers {
		t.Run(name, func(t *testing.T) {
			const shardID, replicaID = 9, 4
			db := New()
			defer db.Close()
			// The hook fires again in the second writer when it is a
			// SaveState, and in a retry: only its first call runs the writer.
			var fired atomic.Bool
			var otherErr error
			db.batchLockHook = func(k nodeKey) {
				if k != (nodeKey{shardID: shardID, replicaID: replicaID}) || !fired.CompareAndSwap(false, true) {
					return
				}
				done := make(chan error, 1)
				go func() { done <- write(db, shardID, replicaID) }()
				otherErr = <-done
			}
			// The second update regresses the term of the first: the whole
			// batch is refused.
			err := db.SaveState([]logdb.Update{
				{ShardID: shardID, ReplicaID: replicaID, State: logdb.State{Term: 5, Vote: 1}},
				{ShardID: shardID, ReplicaID: replicaID, State: logdb.State{Term: 3}},
			})
			var regression *hardstate.RegressionError
			if !errors.As(err, &regression) {
				t.Fatalf("refused first save: got %v, want RegressionError", err)
			}
			if otherErr != nil {
				t.Fatalf("concurrent %s: %v", name, otherErr)
			}
			if err := stored[name](db, shardID, replicaID); err != nil {
				t.Fatalf("concurrent %s was told it stored, then lost it: %v", name, err)
			}
		})
	}
}


// TestSaveStateRefusesLowerCommit checks that a hard state whose commit is
// below the stored one is refused like a term or vote that goes back, and
// leaves the stored state as it was.
func TestSaveStateRefusesLowerCommit(t *testing.T) {
	db := New()
	defer db.Close()
	stored := logdb.State{Term: 5, Vote: 2, Commit: 6}
	if err := db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, State: stored}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	err := db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, State: logdb.State{Term: 5, Vote: 2, Commit: 5}}})
	var regression *hardstate.RegressionError
	if !errors.As(err, &regression) {
		t.Fatalf("commit lowered: got %v, want RegressionError", err)
	}
	st, _, err := db.ReadState(1, 1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if st != stored {
		t.Fatalf("stored state %+v after the refusal, want %+v", st, stored)
	}
}
