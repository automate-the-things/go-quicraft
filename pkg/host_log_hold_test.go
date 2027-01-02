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

package quicraft

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

var logHoldMembers = map[uint64]string{1: "127.0.0.1:5000", 2: "127.0.0.1:5001", 3: "127.0.0.1:5002"}

// seedClampedLog stores entries 1..5 at the given term with a state record
// that claims commit 10.
func seedClampedLog(t *testing.T, db logdb.LogDB, term uint64) {
	t.Helper()
	entries := []logdb.Entry{bootstrapLogEntry(t, term, logHoldMembers)}
	for i := uint64(2); i <= 5; i++ {
		entries = append(entries, logdb.Entry{Index: i, Term: term})
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID: 1, ReplicaID: 1,
		State:   logdb.State{Term: term, Commit: 10},
		Entries: entries,
	}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
}

func storedHold(t *testing.T, db *memdb.MemDB) (logdb.LogHold, bool) {
	t.Helper()
	hold, held, err := db.GetLogHold(1, 1)
	if err != nil {
		t.Fatalf("GetLogHold: %v", err)
	}
	return hold, held
}

var commitAboveLogHold = logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseCommitAboveLog}

// orderLogDB records whether the log hold was saved before the first state
// record with a commit below the one recovered, and before StartShard
// returned.
type orderLogDB struct {
	*memdb.MemDB
	mu            sync.Mutex
	holdFirst     bool
	loweredSaved  bool
	started       atomic.Bool
	holdAtStartup bool
}

func (db *orderLogDB) SaveState(updates []logdb.Update) error {
	db.mu.Lock()
	for _, u := range updates {
		if u.ShardID == 1 && u.State.Commit != 0 && u.State.Commit < 10 {
			db.loweredSaved = true
		}
	}
	db.mu.Unlock()
	return db.MemDB.SaveState(updates)
}

func (db *orderLogDB) SaveLogHold(shardID, replicaID uint64, hold logdb.LogHold) error {
	db.mu.Lock()
	if !db.loweredSaved {
		db.holdFirst = true
	}
	if !db.started.Load() {
		db.holdAtStartup = true
	}
	db.mu.Unlock()
	return db.MemDB.SaveLogHold(shardID, replicaID, hold)
}

// TestLogHold_SavedBeforeLoweredCommit: a replica whose recovered commit is
// above its recovered log saves its hold while it starts, before the Raft
// peer can save the lowered commit.
func TestLogHold_SavedBeforeLoweredCommit(t *testing.T) {
	db := &orderLogDB{MemDB: memdb.New()}
	seedClampedLog(t, db.MemDB, 3)
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()
	err = h.StartShard(logHoldMembers, false, testCreateFunc, testShardConfig(1, 1))
	db.started.Store(true)
	if err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	db.mu.Lock()
	holdFirst, atStartup := db.holdFirst, db.holdAtStartup
	db.mu.Unlock()
	if !holdFirst || !atStartup {
		t.Fatalf("hold saved before the lowered commit=%v, during start=%v; want both", holdFirst, atStartup)
	}
	if hold, held := storedHold(t, db.MemDB); !held || hold != commitAboveLogHold {
		t.Fatalf("stored hold %+v held=%v, want %+v", hold, held, commitAboveLogHold)
	}
}

// keepOpenDB keeps the MemDB open when a host closes, so a second host
// recovers what the first one saved.
type keepOpenDB struct {
	*memdb.MemDB
}

func (keepOpenDB) Close() error { return nil }

// TestLogHold_SurvivesTermChangeAndSecondRestart: the hold saved on a
// running host is still stored after a later term is saved, and a second
// start keeps it as it is, though the log it recovers then reaches the
// commit index.
func TestLogHold_SurvivesTermChangeAndSecondRestart(t *testing.T) {
	db := memdb.New()
	seedClampedLog(t, db, 3)
	h, err := NewHost(testHostConfig(t), WithLogDB(keepOpenDB{db}), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	if err := h.StartShard(logHoldMembers, false, testCreateFunc, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	if hold, held := storedHold(t, db); !held || hold != commitAboveLogHold {
		t.Fatalf("running host: stored hold %+v held=%v, want %+v", hold, held, commitAboveLogHold)
	}
	h.Close()

	// A later term, and a log that now reaches the commit index.
	entries := make([]logdb.Entry, 0, 5)
	for i := uint64(6); i <= 10; i++ {
		entries = append(entries, logdb.Entry{Index: i, Term: 4})
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID: 1, ReplicaID: 1, State: logdb.State{Term: 5, Commit: 10}, Entries: entries,
	}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	h2, err := NewHost(testHostConfig(t), WithLogDB(keepOpenDB{db}), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost (second): %v", err)
	}
	defer h2.Close()
	if err := h2.StartShard(logHoldMembers, false, testCreateFunc, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard (second): %v", err)
	}
	if hold, held := storedHold(t, db); !held || hold != commitAboveLogHold {
		t.Fatalf("second start: stored hold %+v held=%v, want %+v", hold, held, commitAboveLogHold)
	}
}

// TestLogHold_StoreWithoutLogHoldsRefusesHeldReplica: a replica that must be
// held does not start on a log store that cannot save a hold; a replica
// that need not be held starts there as before.
func TestLogHold_StoreWithoutLogHoldsRefusesHeldReplica(t *testing.T) {
	mem := memdb.New()
	seedClampedLog(t, mem, 3)
	h, err := NewHost(testHostConfig(t), WithLogDB(noLogHoldDB{mem}), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()
	err = h.StartShard(logHoldMembers, false, testCreateFunc, testShardConfig(1, 1))
	if !errors.Is(err, errLogHoldUnsupported) {
		t.Fatalf("StartShard = %v, want %v", err, errLogHoldUnsupported)
	}
	if err := h.StartShard(logHoldMembers, false, testCreateFunc, testShardConfig(2, 1)); err != nil {
		t.Fatalf("StartShard of a replica that need not be held: %v", err)
	}
}
