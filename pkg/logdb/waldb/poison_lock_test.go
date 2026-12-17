package waldb

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// poisonLockCase is one writer that passes a write gate and then waits for a
// lock the test holds.
type poisonLockCase struct {
	name  string
	write func(db *DB) error
	// stage and passes say when the writer is known to be past the check
	// that precedes the held lock: the test waits until the writer has
	// passed the gate stage that many times. A writer reaching the held
	// lock does nothing before it but that wait.
	stage  gateStage
	passes int
}

// awaitGate installs a gateHook on db that closes the returned channel once a
// writer has passed stage n times.
func awaitGate(db *DB, stage gateStage, n int) <-chan struct{} {
	reached := make(chan struct{})
	var mu sync.Mutex
	seen := 0
	db.gateHook = func(s gateStage) {
		if s != stage {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		seen++
		if seen == n {
			close(reached)
		}
	}
	return reached
}

// runPoisonLockCase holds lock, starts the writer, waits on the gate hook
// until the writer is past its last check before lock, poisons the DB, as
// the holder of the lock would on an fsync failure, and releases lock. The
// writer must then refuse with ErrDBPoisoned instead of validating,
// appending or publishing on a fail-stopped DB.
func runPoisonLockCase(t *testing.T, db *DB, lock sync.Locker, c poisonLockCase) {
	t.Helper()
	reached := awaitGate(db, c.stage, c.passes)
	lock.Lock()
	done := make(chan error, 1)
	go func() { done <- c.write(db) }()
	select {
	case <-reached:
	case err := <-done:
		lock.Unlock()
		t.Fatalf("%s returned %v before reaching the held lock", c.name, err)
	case <-time.After(10 * time.Second):
		lock.Unlock()
		t.Fatalf("%s did not pass its gate", c.name)
	}
	db.poison(errors.New("injected fsync failure"))
	lock.Unlock()
	select {
	case err := <-done:
		if !errors.Is(err, ErrDBPoisoned) {
			t.Fatalf("%s after poisoning: got %v, want ErrDBPoisoned", c.name, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", c.name)
	}
}

// TestWriterRechecksPoisonAfterShardLock covers every writer that passes
// writeGate and then waits for a shard's lock.
func TestWriterRechecksPoisonAfterShardLock(t *testing.T) {
	const shardID, replicaID = 3, 1
	cases := []poisonLockCase{
		{name: "SaveState", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.SaveState([]logdb.Update{{
				ShardID: shardID, ReplicaID: replicaID,
				State:   logdb.State{Term: 2, Vote: 1},
				Entries: []logdb.Entry{{Index: 1, Term: 2, Cmd: []byte("x")}},
			}})
		}},
		// SaveNodeState and SaveEntries pass writeGate once themselves and
		// once more in SaveState, which then takes the shard lock.
		{name: "SaveNodeState", stage: gateEntry, passes: 2, write: func(db *DB) error {
			return db.SaveNodeState(shardID, replicaID, logdb.State{Term: 2, Vote: 1})
		}},
		{name: "SaveEntries", stage: gateEntry, passes: 2, write: func(db *DB) error {
			return db.SaveEntries(shardID, replicaID, []logdb.Entry{{Index: 1, Term: 2}})
		}},
		{name: "RemoveEntriesTo", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.RemoveEntriesTo(shardID, replicaID, 1)
		}},
		{name: "Compact", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.Compact(shardID, replicaID)
		}},
		{name: "SaveSnapshot", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.SaveSnapshot(shardID, replicaID, logdb.Snapshot{Index: 5, Term: 2})
		}},
		{name: "RemoveNodeData", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.RemoveNodeData(shardID, replicaID)
		}},
		{name: "saveBootstrap", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.saveBootstrap(shardID, replicaID, logdb.Bootstrap{Join: true})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := openTestDB(t)
			runPoisonLockCase(t, db, &db.getShard(shardID).mu, c)
			if _, err := db.GetState(shardID, replicaID); err == nil {
				t.Fatalf("%s stored a hard state on a poisoned DB", c.name)
			}
			if _, err := db.GetSnapshot(shardID, replicaID); err == nil {
				t.Fatalf("%s stored a snapshot on a poisoned DB", c.name)
			}
		})
	}
}

// TestWriterRechecksPoisonAfterRegistryLock covers every writer that passes
// its last write gate and then waits for the retired-replica registry's
// lock: a second removal queued behind one that poisons the DB must not
// publish a registry on a fail-stopped DB.
func TestWriterRechecksPoisonAfterRegistryLock(t *testing.T) {
	const shardID, replicaID = 3, 1
	cases := []poisonLockCase{
		// RemoveNodeData passes writeGateLocked under the shard lock, then
		// takes the registry lock.
		{name: "RemoveNodeData", stage: gateLocked, passes: 1, write: func(db *DB) error {
			return db.RemoveNodeData(shardID, replicaID)
		}},
		// retireNodes passes writeGate, then takes the registry lock.
		{name: "retireNodes", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.retireNodes([]logdb.NodeInfo{{ShardID: shardID, ReplicaID: replicaID}})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := openTestDB(t)
			runPoisonLockCase(t, db, &db.retired.writeMu, c)
			removed, err := db.NodeRemoved(shardID, replicaID)
			if err != nil {
				t.Fatalf("NodeRemoved: %v", err)
			}
			if removed {
				t.Fatalf("%s retired the replica on a poisoned DB", c.name)
			}
		})
	}
}
