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
	"slices"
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
// indexed entry and no metadata of any replica. between, when non-nil, runs
// right after the replacement and returns the DB to carry on with.
func buildReplacedSuffix(t *testing.T, db *DB, between func(*DB) *DB) (_ *DB, older, replacing, state uint64) {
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
	if between != nil {
		db = between(db)
	}

	state = rotateTo(t, db, replacedShardID)
	mustSaveState(t, db, replicaA, 2, 62)
	if err := db.RemoveEntriesTo(replacedShardID, replicaA, 62); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if older >= replacing || replacing >= state {
		t.Fatalf("segments out of order: older %d replacing %d state %d", older, replacing, state)
	}
	return db, older, replacing, state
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
			db, _, _, _ := buildReplacedSuffix(t, openReplacedDB(t, dir), nil)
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

func mustCompact(t *testing.T, db *DB) {
	t.Helper()
	if err := db.Compact(replacedShardID, replicaA); err != nil {
		t.Fatalf("Compact: %v", err)
	}
}

func mustRemoveTo(t *testing.T, db *DB, replicaID, index uint64) {
	t.Helper()
	if err := db.RemoveEntriesTo(replacedShardID, replicaID, index); err != nil {
		t.Fatalf("RemoveEntriesTo(replica %d, %d): %v", replicaID, index, err)
	}
}

// replacementNotes returns a copy of replicaA's replacement notes.
func replacementNotes(db *DB) []suffixReplacement {
	shard := db.getShard(replacedShardID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	return slices.Clone(shard.replaced[nodeKey{ShardID: replacedShardID, ReplicaID: replicaA}])
}

// reopenReplacedDB closes db and opens the same directory again.
func reopenReplacedDB(t *testing.T, db *DB, dir string, opts ...Option) *DB {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return openReplacedDB(t, dir, opts...)
}

// TestCompact_ReplacingSegmentReclaimedAfterOlder checks that the replacing
// segment outlives the pass that unlinks the older segment, and that the
// next pass reclaims it and forgets the note.
func TestCompact_ReplacingSegmentReclaimedAfterOlder(t *testing.T) {
	db, older, replacing, _ := buildReplacedSuffix(t, openReplacedDB(t, t.TempDir()), nil)
	defer db.Close()

	// Nothing but replicaB and replicaC keeps the older segment.
	mustRemoveTo(t, db, replicaB, 10)
	mustRemoveTo(t, db, replicaC, 10)
	mustCompact(t, db)
	if segmentOnDisk(db.getShard(replacedShardID), older) {
		t.Fatalf("older segment %d survived a pass that nothing pinned it for", older)
	}
	if !segmentOnDisk(db.getShard(replacedShardID), replacing) {
		t.Fatalf("replacing segment %d went in the same pass as the older segment %d", replacing, older)
	}

	mustCompact(t, db)
	if segmentOnDisk(db.getShard(replacedShardID), replacing) {
		t.Fatalf("replacing segment %d not reclaimed once the older segment was gone", replacing)
	}
	if notes := replacementNotes(db); len(notes) != 0 {
		t.Fatalf("replacement notes left after both segments went: %+v", notes)
	}
	assertNoEntries(t, db, replicaA)
}

// TestCompact_ReplacementNoteRebuiltByReplay reopens the DB between the
// replacement and the compaction: replay must rebuild the note, or the
// compaction after the reopen reclaims the replacing segment.
func TestCompact_ReplacementNoteRebuiltByReplay(t *testing.T) {
	dir := t.TempDir()
	db, older, replacing, _ := buildReplacedSuffix(t, openReplacedDB(t, dir), func(db *DB) *DB {
		db = reopenReplacedDB(t, db, dir)
		notes := replacementNotes(db)
		if len(notes) != 1 || !slices.Contains(notes[0].older, segmentOf(t, db, replacedShardID, replicaA, 50)) {
			t.Fatalf("replay rebuilt notes %+v, want one naming the older segment", notes)
		}
		return db
	})
	if n := replacementNotes(db); len(n) != 1 || n[0].seg != replacing || !slices.Equal(n[0].older, []uint64{older}) {
		t.Fatalf("notes %+v, want segment %d replacing segment %d", n, replacing, older)
	}
	mustCompact(t, db)
	db = reopenReplacedDB(t, db, dir)
	defer db.Close()
	assertNoEntries(t, db, replicaA)
}

// TestCompact_ChainedReplacementsStayReplaced replaces a suffix and then a
// suffix of the replacement. Each replacing segment must outlive the one it
// replaced, through every pass and every reopen, until all are reclaimed.
func TestCompact_ChainedReplacementsStayReplaced(t *testing.T) {
	dir := t.TempDir()
	db := openReplacedDB(t, dir)
	mustSave(t, db, replicaB, makeEntries(1, 10, 1))
	mustSave(t, db, replicaA, makeEntries(50, 51, 1))
	older := segmentOf(t, db, replacedShardID, replicaA, 50)
	first := rotateTo(t, db, replacedShardID)
	mustSave(t, db, replicaA, makeEntries(61, 3, 2)) // replaces 61-100
	second := rotateTo(t, db, replacedShardID)
	mustSave(t, db, replicaA, makeEntries(62, 1, 3)) // replaces 62-63
	rotateTo(t, db, replacedShardID)
	mustSaveState(t, db, replicaA, 3, 62)
	mustRemoveTo(t, db, replicaA, 62)

	mustCompact(t, db)
	for _, seg := range []uint64{older, first, second} {
		if !segmentOnDisk(db.getShard(replacedShardID), seg) {
			t.Fatalf("segment %d reclaimed while the segment it must outlive is on disk", seg)
		}
	}
	db = reopenReplacedDB(t, db, dir)
	assertNoEntries(t, db, replicaA)

	// Release the older segment; each pass may now take one link of the
	// chain, and every reopen in between must still see no entry.
	mustRemoveTo(t, db, replicaB, 10)
	for pass := 0; pass < 4; pass++ {
		mustCompact(t, db)
		db = reopenReplacedDB(t, db, dir)
		assertNoEntries(t, db, replicaA)
	}
	defer db.Close()
	for _, seg := range []uint64{older, first, second} {
		if segmentOnDisk(db.getShard(replacedShardID), seg) {
			t.Fatalf("segment %d not reclaimed after the chain was released", seg)
		}
	}
}

// TestCompact_ReplacedSuffixCrashDuringReclaim cuts power before each unlink
// and each directory sync of the passes that reclaim the older and then the
// replacing segment, and after the last one. No crash state may replay the
// replaced entries, and the passes after the restart must not either.
func TestCompact_ReplacedSuffixCrashDuringReclaim(t *testing.T) {
	const root = "/mnt/replaced-suffix"
	dir := filepath.Join(root, "wal")

	// run executes the scenario on a fresh medium and cuts power at the
	// crashAt-th intercepted operation (never when crashAt is 0). It returns
	// how many operations the passes performed and the crashed medium.
	run := func(crashAt int) (int, *crashFS) {
		cfs := newCrashFS(root)
		db, _, _, _ := buildReplacedSuffix(t, openReplacedDB(t, dir, WithFS(cfs)), nil)
		mustRemoveTo(t, db, replicaB, 10)
		mustRemoveTo(t, db, replicaC, 10)

		ops, crashed := 0, false
		cfs.setHook(func(op crashOp, _ string) {
			if crashed || (op != crashOpRemove && op != crashOpDirSync) {
				return
			}
			ops++
			if ops == crashAt {
				crashed = true
				cfs.Crash()
			}
		})
		for pass := 0; pass < 3 && !crashed; pass++ {
			if err := db.Compact(replacedShardID, replicaA); err != nil && !crashed {
				t.Fatalf("Compact pass %d: %v", pass, err)
			}
		}
		cfs.setHook(nil)
		if !crashed {
			cfs.Crash()
		}
		// The crashed DB's handles are dead; it is abandoned, not closed.
		return ops, cfs
	}

	total, _ := run(0)
	if total == 0 {
		t.Fatal("the reclaim passes performed no unlink or directory sync")
	}
	for crashAt := 1; crashAt <= total+1; crashAt++ {
		_, cfs := run(crashAt)
		db := openReplacedDB(t, dir, WithFS(cfs))
		assertNoEntries(t, db, replicaA)
		for pass := 0; pass < 3; pass++ {
			mustCompact(t, db)
		}
		db = reopenReplacedDB(t, db, dir, WithFS(cfs))
		assertNoEntries(t, db, replicaA)
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}
}
