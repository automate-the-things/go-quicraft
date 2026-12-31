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

package waldb

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestRemoveEntriesTo_CleanWriteFailureChangesNothing pins that a compaction
// marker that never reached a file leaves the floor and the entries as they
// were, in memory and on disk, and does not poison the store.
func TestRemoveEntriesTo_CleanWriteFailureChangesNothing(t *testing.T) {
	const shardID, replicaID, last = uint64(1), uint64(1), uint64(4)
	dir := t.TempDir()
	fsys := &failingCreateFS{FS: DefaultFS(), createErr: errors.New("simulated EIO on create")}
	open := func(opts ...Option) *DB {
		t.Helper()
		db, err := Open(dir, append([]Option{WithBlockSize(1024), WithMaxFileSize(8 * 1024)}, opts...)...)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		return db
	}
	check := func(where string, db *DB) {
		t.Helper()
		if got, err := db.CompactedTo(shardID, replicaID); err != nil || got != 0 {
			t.Fatalf("floor %s = %d, %v; want 0", where, got, err)
		}
		assertFloorReads(t, db, shardID, replicaID, 0, last)
	}

	db := open(WithFS(fsys))
	defer func() { _ = db.Close() }()
	// Half the segment first: one record cannot take a whole one.
	entries := makeEntries(1, last-1, 1)
	entries[len(entries)-1].Cmd = make([]byte, 4*1024)
	if err := db.SaveEntries(shardID, replicaID, entries); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	// The last entry takes all the room the segment has left, so the marker
	// must rotate.
	shard := db.getShard(shardID)
	shard.mu.Lock()
	room := 4 * 1024
	for room > 0 && shard.activeSegment.CanFit(1+entryRecordHeaderSize+room) != nil {
		room--
	}
	shard.mu.Unlock()
	if err := db.SaveEntries(shardID, replicaID, []logdb.Entry{{Index: last, Term: 1, Cmd: make([]byte, room)}}); err != nil {
		t.Fatalf("SaveEntries of the filling entry: %v", err)
	}
	shard.mu.Lock()
	fit := shard.activeSegment.CanFit(1 + compactionRecordSize)
	shard.mu.Unlock()
	if !errors.Is(fit, ErrSegmentFull) {
		t.Fatalf("the segment still takes a marker (CanFit = %v): the write would not rotate", fit)
	}

	fsys.armed.Store(true)
	err := db.RemoveEntriesTo(shardID, replicaID, 2)
	if !errors.Is(err, fsys.createErr) {
		t.Fatalf("RemoveEntriesTo = %v, want the create error", err)
	}
	if errors.Is(err, ErrDBPoisoned) || db.poisoned.Load() {
		t.Fatalf("RemoveEntriesTo = %v, poisoned = %v: a clean rollback must not poison the store", err, db.poisoned.Load())
	}
	check("after the failed write", db)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db2 := open()
	defer func() { _ = db2.Close() }()
	check("after reopen", db2)
}

// logHoldWrites are the two writes of a log hold.
func logHoldWrites(shardID, replicaID uint64) []poisonLockCase {
	return []poisonLockCase{
		{name: "SaveLogHold", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.SaveLogHold(shardID, replicaID, logdb.LogHold{Index: 7, Cause: logdb.LogHoldCauseNewReplica})
		}},
		{name: "ClearLogHold", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.ClearLogHold(shardID, replicaID)
		}},
	}
}

// TestLogHoldWrites_PoisonedAndClosed pins that both writes of a log hold are
// refused on a poisoned and on a closed store, and that a refused write leaves
// the stored hold as it was.
func TestLogHoldWrites_PoisonedAndClosed(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(1)
	held := logdb.LogHold{Index: 3, Cause: logdb.LogHoldCauseNewReplica}
	for _, w := range logHoldWrites(shardID, replicaID) {
		t.Run(w.name, func(t *testing.T) {
			db := openTestDB(t)
			if err := db.SaveLogHold(shardID, replicaID, held); err != nil {
				t.Fatalf("SaveLogHold: %v", err)
			}
			db.poison(errors.New("injected fsync failure"))
			if err := w.write(db); err != ErrDBPoisoned { //nolint:errorlint // the gate's refusal is the bare sentinel
				t.Fatalf("%s on a poisoned store = %v, want exactly ErrDBPoisoned", w.name, err)
			}
			if got, ok, err := db.GetLogHold(shardID, replicaID); err != nil || !ok || got != held {
				t.Fatalf("hold after the refused %s = %+v, %v, %v; want %+v", w.name, got, ok, err, held)
			}

			closed := openTestDB(t)
			if err := closed.SaveLogHold(shardID, replicaID, held); err != nil {
				t.Fatalf("SaveLogHold: %v", err)
			}
			if err := closed.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := w.write(closed); !errors.Is(err, logdb.ErrClosed) {
				t.Fatalf("%s on a closed store = %v, want ErrClosed", w.name, err)
			}
		})
	}
}

// TestLogHoldWrites_RecheckPoisonAfterShardLock pins that both writes check
// again once they hold the shard's lock: a store poisoned while they waited
// takes no record.
func TestLogHoldWrites_RecheckPoisonAfterShardLock(t *testing.T) {
	const shardID, replicaID = uint64(3), uint64(1)
	held := logdb.LogHold{Index: 3, Cause: logdb.LogHoldCauseNewReplica}
	for _, w := range logHoldWrites(shardID, replicaID) {
		t.Run(w.name, func(t *testing.T) {
			db := openTestDB(t)
			if err := db.SaveLogHold(shardID, replicaID, held); err != nil {
				t.Fatalf("SaveLogHold: %v", err)
			}
			runPoisonLockCase(t, db, &db.getShard(shardID).mu, w)
			if got, ok, err := db.GetLogHold(shardID, replicaID); err != nil || !ok || got != held {
				t.Fatalf("hold after the refused %s = %+v, %v, %v; want %+v", w.name, got, ok, err, held)
			}
		})
	}
}
