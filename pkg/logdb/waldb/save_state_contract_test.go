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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestSaveState_LowerSnapshotLaterInSameBatchIsSkipped pins that a snapshot is
// compared with the ones earlier in its own batch, not only with the stored
// one: a lower snapshot later in the batch does not replace the higher one.
func TestSaveState_LowerSnapshotLaterInSameBatchIsSkipped(t *testing.T) {
	const shardID, replicaID, higher, lower = uint64(1), uint64(1), uint64(10), uint64(5)
	dir := t.TempDir()
	open := func() *DB {
		t.Helper()
		db, err := Open(dir, WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64*1024))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		return db
	}
	check := func(where string, db *DB) {
		t.Helper()
		snap, err := db.GetSnapshot(shardID, replicaID)
		if err != nil {
			t.Fatalf("GetSnapshot %s: %v", where, err)
		}
		if snap.Index != higher || snap.Term != 2 {
			t.Fatalf("snapshot %s is at index %d, term %d; want index %d, term 2", where, snap.Index, snap.Term, higher)
		}
	}

	db := open()
	if err := db.SaveState([]logdb.Update{
		{ShardID: shardID, ReplicaID: replicaID, Snapshot: logdb.Snapshot{Index: higher, Term: 2}},
		{ShardID: shardID, ReplicaID: replicaID, Snapshot: logdb.Snapshot{Index: lower, Term: 1}},
	}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	check("after the batch", db)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db = open()
	defer func() { _ = db.Close() }()
	check("after reopen", db)
}
