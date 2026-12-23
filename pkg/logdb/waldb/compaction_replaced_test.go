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
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// Replicas of one WAL shard used by the replaced-suffix tests: replicaA
// replaces part of its log, replicaB keeps an older segment alive, and
// replicaC is removed to drive the node-removal reclaim.
const (
	replacedShardID = uint64(1)
	replicaA        = uint64(1)
	replicaB        = uint64(2)
	replicaC        = uint64(3)
)

func openReplacedDB(t *testing.T, dir string, opts ...Option) *DB {
	t.Helper()
	opts = append([]Option{WithBlockSize(1024), WithMaxFileSize(64 * 1024)}, opts...)
	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

// rotateTo rotates the shard (as other traffic filling a segment would) and
// returns the new active segment.
func rotateTo(t *testing.T, db *DB, shardID uint64) uint64 {
	t.Helper()
	rotateShard(t, db, shardID)
	shard := db.getShard(shardID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	return shard.activeSegmentID
}

// segmentOf reports the segment the index names for one entry of replicaID.
func segmentOf(t *testing.T, db *DB, shardID, replicaID, raftIndex uint64) uint64 {
	t.Helper()
	shard := db.getShard(shardID)
	shard.dataMu.RLock()
	idx := shard.indexes[nodeKey{ShardID: shardID, ReplicaID: replicaID}]
	shard.dataMu.RUnlock()
	if idx == nil {
		t.Fatalf("no index for replica %d", replicaID)
	}
	e, ok := idx.Lookup(raftIndex)
	if !ok {
		t.Fatalf("replica %d has no entry %d", replicaID, raftIndex)
	}
	return e.SegmentID
}

func mustSave(t *testing.T, db *DB, replicaID uint64, entries []logdb.Entry) {
	t.Helper()
	if err := db.SaveEntries(replacedShardID, replicaID, entries); err != nil {
		t.Fatalf("SaveEntries(replica %d): %v", replicaID, err)
	}
}

func mustSaveState(t *testing.T, db *DB, replicaID, term, commit uint64) {
	t.Helper()
	if err := db.SaveNodeState(replacedShardID, replicaID, logdb.State{Term: term, Commit: commit}); err != nil {
		t.Fatalf("SaveNodeState(replica %d): %v", replicaID, err)
	}
}

// buildReplacedSuffix writes the layout of the replaced-suffix case and
// returns the older, the replacing and the state segment:
//
//   - older: replicaB's entries (kept for B), replicaC's entries and
//     replicaA's entries 50-100 of term 1;
//   - replacing: replicaA's entries 61-62 of term 2, which replace 61-100;
//   - state: replicaA's rewritten state.
//
// It then compacts replicaA through 62, so the replacing segment holds no
// indexed entry and no metadata of any replica.
func buildReplacedSuffix(t *testing.T, db *DB) (older, replacing, state uint64) {
	t.Helper()
	mustSave(t, db, replicaB, makeEntries(1, 10, 1))
	mustSave(t, db, replicaC, makeEntries(1, 10, 1))
	mustSaveState(t, db, replicaA, 1, 50)
	mustSave(t, db, replicaA, makeEntries(50, 51, 1))
	older = segmentOf(t, db, replacedShardID, replicaA, 100)

	replacing = rotateTo(t, db, replacedShardID)
	mustSave(t, db, replicaA, makeEntries(61, 2, 2))
	if got := segmentOf(t, db, replacedShardID, replicaA, 61); got != replacing {
		t.Fatalf("replacing entries landed in segment %d, want %d", got, replacing)
	}

	state = rotateTo(t, db, replacedShardID)
	mustSaveState(t, db, replicaA, 2, 62)
	if err := db.RemoveEntriesTo(replacedShardID, replicaA, 62); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if older >= replacing || replacing >= state {
		t.Fatalf("segments out of order: older %d replacing %d state %d", older, replacing, state)
	}
	return older, replacing, state
}

// assertNoEntries fails unless replicaID's log is empty.
func assertNoEntries(t *testing.T, db *DB, replicaID uint64) {
	t.Helper()
	first, count, err := db.EntryRange(replacedShardID, replicaID)
	if err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	if count != 0 {
		t.Fatalf("replica %d reports entries %d..%d after a restart; the replaced entries came back",
			replicaID, first, first+count-1)
	}
}

// TestCompact_ReplacedSuffixStaysReplaced is the replaced-suffix case through
// Compact and through the reclaim of RemoveNodeData of another replica: the
// segment that replaced a log suffix must outlive the older segment that
// still holds the replaced entries, or a restart replays them.
func TestCompact_ReplacedSuffixStaysReplaced(t *testing.T) {
	for _, tc := range []struct {
		name string
		gc   func(t *testing.T, db *DB)
	}{
		{"Compact", func(t *testing.T, db *DB) {
			if err := db.Compact(replacedShardID, replicaA); err != nil {
				t.Fatalf("Compact: %v", err)
			}
		}},
		{"RemoveNodeData", func(t *testing.T, db *DB) {
			if err := db.RemoveNodeData(replacedShardID, replicaC); err != nil {
				t.Fatalf("RemoveNodeData: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db := openReplacedDB(t, dir)
			buildReplacedSuffix(t, db)
			tc.gc(t, db)
			assertNoEntries(t, db, replicaA)
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			db2 := openReplacedDB(t, dir)
			defer db2.Close()
			assertNoEntries(t, db2, replicaA)
		})
	}
}


// TestEnsureActiveSegment_DirSyncFailurePoisons checks that a failed sync of
// the WAL root or of the shard directory while a segment is created is
// fail-stop: the rotation fails with ErrDBPoisoned and so does the next
// write.
func TestEnsureActiveSegment_DirSyncFailurePoisons(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failDir func(shardDir string) string
	}{
		{"WAL root", filepath.Dir},
		{"shard directory", func(shardDir string) string { return shardDir }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ffs := &dirSyncFailFS{FS: defaultFS()}
			db := openReplacedDB(t, t.TempDir(), WithFS(ffs))
			defer db.Close()
			mustSave(t, db, replicaA, makeEntries(1, 3, 1))

			shard := db.getShard(replacedShardID)
			ffs.mu.Lock()
			ffs.failDir = tc.failDir(shard.dir)
			ffs.syncErr = errors.New("simulated directory sync failure")
			ffs.mu.Unlock()

			shard.mu.Lock()
			err := shard.rotateSegment()
			shard.mu.Unlock()
			if !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("rotateSegment = %v, want ErrDBPoisoned", err)
			}

			ffs.mu.Lock()
			ffs.failDir = ""
			ffs.mu.Unlock()
			err = db.SaveEntries(replacedShardID, replicaA, makeEntries(4, 1, 1))
			if !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("SaveEntries after the failed directory sync = %v, want ErrDBPoisoned", err)
			}
		})
	}
}
