package waldb

import (
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestWriterRechecksPoisonAfterShardLock holds a shard's lock, starts a
// writer that passes writeGate and then waits for that lock, and poisons the
// DB while it waits, as a writer holding the lock would on an fsync failure.
// Once the lock is free the writer must refuse with ErrDBPoisoned instead of
// validating and appending to a fail-stopped DB.
func TestWriterRechecksPoisonAfterShardLock(t *testing.T) {
	const shardID, replicaID = 3, 1
	writers := map[string]func(db *DB) error{
		"SaveState": func(db *DB) error {
			return db.SaveState([]logdb.Update{{
				ShardID: shardID, ReplicaID: replicaID,
				State:   logdb.State{Term: 2, Vote: 1},
				Entries: []logdb.Entry{{Index: 1, Term: 2, Cmd: []byte("x")}},
			}})
		},
		"SaveNodeState": func(db *DB) error {
			return db.SaveNodeState(shardID, replicaID, logdb.State{Term: 2, Vote: 1})
		},
		"SaveEntries": func(db *DB) error {
			return db.SaveEntries(shardID, replicaID, []logdb.Entry{{Index: 1, Term: 2}})
		},
		"RemoveEntriesTo": func(db *DB) error {
			return db.RemoveEntriesTo(shardID, replicaID, 1)
		},
		"Compact": func(db *DB) error {
			return db.Compact(shardID, replicaID)
		},
		"SaveSnapshot": func(db *DB) error {
			return db.SaveSnapshot(shardID, replicaID, logdb.Snapshot{Index: 5, Term: 2})
		},
		"RemoveNodeData": func(db *DB) error {
			return db.RemoveNodeData(shardID, replicaID)
		},
		"saveBootstrap": func(db *DB) error {
			return db.saveBootstrap(shardID, replicaID, logdb.Bootstrap{Join: true})
		},
	}
	for name, write := range writers {
		t.Run(name, func(t *testing.T) {
			db := openTestDB(t)
			shard := db.getShard(shardID)
			shard.mu.Lock()
			done := make(chan error, 1)
			go func() { done <- write(db) }()
			// Give the writer time to pass writeGate and block on the lock.
			time.Sleep(50 * time.Millisecond)
			db.poison(errors.New("injected fsync failure"))
			shard.mu.Unlock()
			select {
			case err := <-done:
				if !errors.Is(err, ErrDBPoisoned) {
					t.Fatalf("%s after poisoning: got %v, want ErrDBPoisoned", name, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("%s did not return", name)
			}
			if _, err := db.GetState(shardID, replicaID); err == nil {
				t.Fatalf("%s stored a hard state on a poisoned DB", name)
			}
		})
	}
}
