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
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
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

// replacedOlder writes the older segment of the tests below: replicaB and
// replicaC keep it alive, and replicaA writes entries 50..lastA at term 1.
// It returns the segment.
func replacedOlder(t *testing.T, db *DB, lastA uint64) uint64 {
	t.Helper()
	mustSave(t, db, replicaB, makeEntries(1, 10, 1))
	mustSave(t, db, replicaC, makeEntries(1, 10, 1))
	mustSaveState(t, db, replicaA, 1, 50)
	mustSave(t, db, replicaA, makeEntries(50, lastA-49, 1))
	return segmentOf(t, db, replacedShardID, replicaA, lastA)
}

// taggedEntries is makeEntries with a command that names the write, so an
// entry replayed from an older write is told apart from the last one.
func taggedEntries(start, count, term uint64, tag string, size int) []logdb.Entry {
	entries := makeEntries(start, count, term)
	for i := range entries {
		cmd := make([]byte, max(size, len(tag)))
		copy(cmd, tag)
		entries[i].Cmd = cmd
	}
	return entries
}

// assertLog checks that replicaID's log above its floor is exactly want,
// entry by entry: index, term and command.
func assertLog(t *testing.T, db *DB, replicaID uint64, want []logdb.Entry) {
	t.Helper()
	first, count, err := db.EntryRange(replacedShardID, replicaID)
	if err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	if count != uint64(len(want)) {
		t.Fatalf("replica %d holds %d entries from %d, want %d", replicaID, count, first, len(want))
	}
	if count == 0 {
		return
	}
	if first != want[0].Index {
		t.Fatalf("replica %d first index %d, want %d", replicaID, first, want[0].Index)
	}
	got, err := db.GetEntries(replacedShardID, replicaID, first, first+count, ^uint64(0))
	if err != nil {
		t.Fatalf("GetEntries: %v", err)
	}
	if len(got) != len(want) {
		t.Fatalf("GetEntries returned %d entries, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Index != want[i].Index || got[i].Term != want[i].Term || string(got[i].Cmd) != string(want[i].Cmd) {
			t.Fatalf("replica %d entry %d: got index %d term %d cmd %.8q, want index %d term %d cmd %.8q",
				replicaID, i, got[i].Index, got[i].Term, got[i].Cmd, want[i].Index, want[i].Term, want[i].Cmd)
		}
	}
}

// finishReplaced moves replicaA's state to a later segment, raises its floor
// to floor and compacts, then checks replicaA's log against want before and
// after a restart. It returns the reopened DB.
func finishReplaced(t *testing.T, db *DB, dir string, floor uint64, want []logdb.Entry) *DB {
	t.Helper()
	rotateTo(t, db, replacedShardID)
	mustSaveState(t, db, replicaA, 9, floor)
	mustRemoveTo(t, db, replicaA, floor)
	mustCompact(t, db)
	assertLog(t, db, replicaA, want)
	db = reopenReplacedDB(t, db, dir)
	assertLog(t, db, replicaA, want)
	return db
}

// TestCompact_ReplacementNoteDroppedWhenFloorPasses verifies a note goes once
// the durable floor covers every index it replaced, so its segment may be
// reclaimed, and that the log is intact after a restart.
func TestCompact_ReplacementNoteDroppedWhenFloorPasses(t *testing.T) {
	dir := t.TempDir()
	db := openReplacedDB(t, dir)
	replacedOlder(t, db, 100)
	replacing := rotateTo(t, db, replacedShardID)
	mustSave(t, db, replicaA, taggedEntries(61, 2, 2, "replace", 0))
	rotateTo(t, db, replacedShardID)
	tail := taggedEntries(63, 48, 2, "tail", 0)
	mustSave(t, db, replicaA, tail)
	if n := replacementNotes(db); len(n) != 1 || n[0].seg != replacing || n[0].last != 100 {
		t.Fatalf("notes = %+v, want one of segment %d up to 100", n, replacing)
	}
	// The floor passes the note's last replaced index (100).
	rotateTo(t, db, replacedShardID)
	mustSaveState(t, db, replicaA, 9, 105)
	mustRemoveTo(t, db, replicaA, 105)
	mustCompact(t, db)
	if n := replacementNotes(db); len(n) != 0 {
		t.Fatalf("notes after the floor passed them = %+v, want none", n)
	}
	want := tail[106-63:]
	assertLog(t, db, replicaA, want)
	db = reopenReplacedDB(t, db, dir)
	defer db.Close()
	assertLog(t, db, replicaA, want)
	// Replay may rebuild the note from the segments; the next compaction
	// drops it again.
	mustCompact(t, db)
	if n := replacementNotes(db); len(n) != 0 {
		t.Fatalf("notes after a restart and a compaction = %+v, want none", n)
	}
	assertLog(t, db, replicaA, want)
}

// unlinkDirFailFS fails the directory sync that follows an unlink in one
// directory while armed: with flush set the directory opens and its flush
// fails, otherwise the open fails. Syncs before the first unlink (the floor
// publication) succeed.
type unlinkDirFailFS struct {
	FS
	mu       sync.Mutex
	failDir  string
	flush    bool
	unlinked bool
}

func (f *unlinkDirFailFS) arm(dir string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failDir, f.unlinked = dir, false
}

func (f *unlinkDirFailFS) Remove(name string) error {
	err := f.FS.Remove(name)
	f.mu.Lock()
	if f.failDir != "" && filepath.Dir(name) == f.failDir {
		f.unlinked = true
	}
	f.mu.Unlock()
	return err
}

func (f *unlinkDirFailFS) Open(name string) (File, error) {
	f.mu.Lock()
	fail := f.unlinked && name == f.failDir
	f.mu.Unlock()
	if fail && !f.flush {
		return nil, errors.New("simulated directory open failure")
	}
	file, err := f.FS.Open(name)
	if err != nil || !fail {
		return file, err
	}
	return &failingSyncFile{File: file, syncErr: errors.New("simulated directory sync failure")}, nil
}

// TestCompact_ReplacedSuffixDirSyncFailsAfterUnlink unlinks the older
// segment of a replacement in a pass whose directory sync fails. The note
// stays either way. A failed flush stops the store; a directory that cannot
// be opened is reported, the store stays writable and the next compaction
// makes the unlink durable and settles the note. After a restart the
// replaced entries stay replaced.
func TestCompact_ReplacedSuffixDirSyncFailsAfterUnlink(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop bool
	}{
		{"flush fails", true},
		{"open fails", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			shardDir := filepath.Join(dir, shardDirName(int(replacedShardID%DefaultShardCount)))
			fsys := &unlinkDirFailFS{FS: defaultFS(), flush: tc.stop}
			arm := func(on bool) {
				if on {
					fsys.arm(shardDir)
				} else {
					fsys.arm("")
				}
			}
			db, older, _, _ := buildReplacedSuffix(t, openReplacedDB(t, dir, WithFS(fsys)), nil)
			if db.getShard(replacedShardID).dir != shardDir {
				t.Fatalf("shard directory %q, want %q", db.getShard(replacedShardID).dir, shardDir)
			}
			mustRemoveTo(t, db, replicaB, 10)
			mustRemoveTo(t, db, replicaC, 10)

			arm(true)
			err := db.Compact(replacedShardID, replicaA)
			arm(false)
			if err == nil {
				t.Fatal("Compact after a failed directory sync returned nil")
			}
			if got := errors.Is(err, ErrDBPoisoned); got != tc.stop {
				t.Fatalf("Compact = %v; ErrDBPoisoned %v, want %v", err, got, tc.stop)
			}
			if db.poisoned.Load() != tc.stop {
				t.Fatalf("poisoned = %v, want %v", db.poisoned.Load(), tc.stop)
			}
			if n := replacementNotes(db); len(n) != 1 || !slices.Contains(n[0].older, older) {
				t.Fatalf("notes after an unproven unlink = %+v, want one naming segment %d", n, older)
			}
			if !tc.stop {
				mustCompact(t, db)
				if n := replacementNotes(db); len(n) != 0 {
					t.Fatalf("notes after the retried sync = %+v, want none", n)
				}
			}
			assertLog(t, db, replicaA, nil)
			db = reopenReplacedDB(t, db, dir)
			defer db.Close()
			assertLog(t, db, replicaA, nil)
			assertLog(t, db, replicaB, nil)
		})
	}
}

// removeFailFS fails every Remove while armed, so a garbage collection keeps
// the segments it should have reclaimed.
type removeFailFS struct {
	FS
	mu   sync.Mutex
	fail bool
}

func (f *removeFailFS) set(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = fail
}

func (f *removeFailFS) Remove(name string) error {
	f.mu.Lock()
	fail := f.fail
	f.mu.Unlock()
	if fail {
		return errors.New("simulated remove failure")
	}
	return f.FS.Remove(name)
}

// TestOpen_PurgeRetiredFlushFailureFailsOpen leaves the segment of a removed
// replica on disk (its collection failed), then reopens with the directory
// flush after an unlink failing: the purge at open reclaims the segment, the
// flush fails and stops the store, so Open closes it and fails. A later open
// with a working directory succeeds without the removed replica's entries.
func TestOpen_PurgeRetiredFlushFailureFailsOpen(t *testing.T) {
	dir := t.TempDir()
	shardDir := filepath.Join(dir, shardDirName(int(replacedShardID%DefaultShardCount)))
	rfs := &removeFailFS{FS: defaultFS()}
	db := openReplacedDB(t, dir, WithFS(rfs))
	mustSave(t, db, replicaA, taggedEntries(1, 3, 1, "a", 64))
	rotateTo(t, db, replacedShardID)
	rfs.set(true)
	if err := db.RemoveNodeData(replacedShardID, replicaA); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	rfs.set(false)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	ffs := &unlinkDirFailFS{FS: defaultFS(), flush: true}
	ffs.arm(shardDir)
	got, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024), WithFS(ffs))
	if err == nil {
		_ = got.Close()
		t.Fatal("Open whose purge failed its directory flush returned a store")
	}
	if !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("Open = %v, want ErrDBPoisoned", err)
	}
	ffs.mu.Lock()
	unlinked := ffs.unlinked
	ffs.mu.Unlock()
	if !unlinked {
		t.Fatal("the purge at open unlinked nothing; the test did not reach the flush")
	}

	db = openReplacedDB(t, dir)
	defer db.Close()
	assertLog(t, db, replicaA, nil)
}

// abnormalRemoveFS ends the first Remove of a file in one directory while
// armed abnormally (a panic or runtime.Goexit), before the file is removed,
// and then disarms.
type abnormalRemoveFS struct {
	FS
	exit    abnormalExit
	mu      sync.Mutex
	failDir string
	fired   bool
}

// LockDir takes the directory lock of the wrapped file system, so the store
// holds the real lock when Remove ends abnormally.
func (f *abnormalRemoveFS) LockDir(dir, name string) (io.Closer, error) {
	return f.FS.(DirLocker).LockDir(dir, name)
}

func (f *abnormalRemoveFS) Remove(name string) error {
	f.mu.Lock()
	trip := f.failDir != "" && filepath.Dir(name) == f.failDir
	if trip {
		f.failDir, f.fired = "", true
	}
	f.mu.Unlock()
	if trip {
		if f.exit == exitGoexit {
			runtime.Goexit()
		}
		panic("abnormal remove")
	}
	return f.FS.Remove(name)
}

// TestOpen_PurgeRetiredAbnormalRemove opens a store holding a retired
// replica whose segments the purge at open reclaims, with a file system
// whose first Remove in the shard directory panics or calls runtime.Goexit.
// The purge must not end holding the shard lock: the goroutine running
// the open ends, and a second open on the plain file system succeeds with an
// empty log for the retired replica.
func TestOpen_PurgeRetiredAbnormalRemove(t *testing.T) {
	for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
		t.Run(exit.String(), func(t *testing.T) {
			dir := t.TempDir()
			shardDir := filepath.Join(dir, shardDirName(int(replacedShardID%DefaultShardCount)))
			rfs := &removeFailFS{FS: defaultFS()}
			db := openReplacedDB(t, dir, WithFS(rfs))
			mustSave(t, db, replicaA, taggedEntries(1, 3, 1, "a", 64))
			rotateTo(t, db, replacedShardID)
			rfs.set(true)
			if err := db.RemoveNodeData(replacedShardID, replicaA); err != nil {
				t.Fatalf("RemoveNodeData: %v", err)
			}
			rfs.set(false)
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			afs := &abnormalRemoveFS{FS: defaultFS(), exit: exit, failDir: shardDir}
			runAbnormal(t, "Open", func() {
				if got, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024), WithFS(afs)); err == nil {
					_ = got.Close()
				}
			})
			afs.mu.Lock()
			fired := afs.fired
			afs.mu.Unlock()
			if !fired {
				t.Fatal("the open removed nothing in the shard directory; the test did not reach the purge")
			}

			db = openReplacedDB(t, dir)
			defer db.Close()
			assertLog(t, db, replicaA, nil)
		})
	}
}

// segmentNames returns every segment file under the shard directories of dir,
// as shard-directory/file names.
func segmentNames(t *testing.T, dir string) map[string]bool {
	t.Helper()
	names := make(map[string]bool)
	for i := 0; i < DefaultShardCount; i++ {
		des, err := os.ReadDir(filepath.Join(dir, shardDirName(i)))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			t.Fatalf("ReadDir: %v", err)
		}
		for _, de := range des {
			if _, ok := parseSegmentFilename(de.Name()); ok {
				names[filepath.Join(shardDirName(i), de.Name())] = true
			}
		}
	}
	return names
}

// TestOpen_PurgeRetiredFlushFailureKeepsSegmentNumber is the open of
// TestOpen_PurgeRetiredFlushFailureFailsOpen: the open that fails because the
// purge's directory flush failed removes the empty segment it created in
// every shard but the one whose unlinks the flush did not prove. There the
// segment stays, so the next open writes above every unlinked segment, which
// a crash could bring back.
func TestOpen_PurgeRetiredFlushFailureKeepsSegmentNumber(t *testing.T) {
	dir := t.TempDir()
	affected := shardDirName(int(replacedShardID % DefaultShardCount))
	shardDir := filepath.Join(dir, affected)
	rfs := &removeFailFS{FS: defaultFS()}
	db := openReplacedDB(t, dir, WithFS(rfs))
	mustSave(t, db, replicaA, taggedEntries(1, 3, 1, "a", 64))
	// A second WAL shard with a segment, so the open recovers more than one.
	if err := db.SaveState([]logdb.Update{{ShardID: replacedShardID + 1, ReplicaID: 1,
		State: logdb.State{Term: 1, Commit: 1}, Entries: taggedEntries(1, 1, 1, "b", 64)}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	rotateTo(t, db, replacedShardID)
	rfs.set(true)
	if err := db.RemoveNodeData(replacedShardID, replicaA); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	rfs.set(false)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	before := segmentNames(t, dir)

	ffs := &unlinkDirFailFS{FS: defaultFS(), flush: true}
	ffs.arm(shardDir)
	got, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024), WithFS(ffs))
	if err == nil {
		_ = got.Close()
		t.Fatal("Open whose purge failed its directory flush returned a store")
	}
	if !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("Open = %v, want ErrDBPoisoned", err)
	}
	after := segmentNames(t, dir)
	var unlinked []uint64
	for name := range before {
		if filepath.Dir(name) != affected || after[name] {
			continue
		}
		id, _ := parseSegmentFilename(filepath.Base(name))
		unlinked = append(unlinked, id)
	}
	if len(unlinked) == 0 {
		t.Fatal("fixture: the failed open's purge unlinked no segment of the affected shard")
	}
	kept := 0
	for name := range after {
		if before[name] {
			continue
		}
		if filepath.Dir(name) != affected {
			t.Errorf("the failed open left segment %s it created in a shard whose unlinks were flushed", name)
			continue
		}
		kept++
	}
	if kept != 1 {
		t.Fatalf("the failed open left %d new segments in the shard whose flush failed, want 1: "+
			"its number keeps the next open above the unlinked segments %v", kept, unlinked)
	}

	db = openReplacedDB(t, dir)
	defer func() { _ = db.Close() }()
	mustSave(t, db, replicaA+1, taggedEntries(1, 1, 1, "c", 64))
	shard := db.getShard(replacedShardID)
	shard.mu.Lock()
	active := shard.activeSegmentID
	shard.mu.Unlock()
	for _, id := range unlinked {
		if active <= id {
			t.Errorf("the reopened store writes to segment %d, not above unlinked segment %d", active, id)
		}
	}
}

// TestCompact_ReplacementAtOrBelowEarlier writes a second replacement, in a
// later segment, that starts at or below the first one: it absorbs the first
// note, and the replaced entries of both stay replaced across compaction and
// a restart.
func TestCompact_ReplacementAtOrBelowEarlier(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first uint64
	}{
		{"below", 55},
		{"at", 61},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			db := openReplacedDB(t, dir)
			older := replacedOlder(t, db, 100)
			first := rotateTo(t, db, replacedShardID)
			mustSave(t, db, replicaA, taggedEntries(61, 2, 2, "first", 0))
			second := rotateTo(t, db, replacedShardID)
			mustSave(t, db, replicaA, taggedEntries(tc.first, 2, 3, "second", 0))
			n := replacementNotes(db)
			if len(n) != 1 || n[0].seg != second || n[0].first != tc.first || n[0].last != 100 ||
				!slices.Contains(n[0].older, older) || !slices.Contains(n[0].older, first) {
				t.Fatalf("notes = %+v, want one of segment %d from %d to 100 outliving %d and %d",
					n, second, tc.first, older, first)
			}
			db = finishReplaced(t, db, dir, tc.first+1, nil)
			db.Close()
		})
	}
}

// TestCompact_TwoReplacementsInOneSegment writes two replacements into one
// segment; their notes merge, and the replaced entries stay replaced.
func TestCompact_TwoReplacementsInOneSegment(t *testing.T) {
	dir := t.TempDir()
	db := openReplacedDB(t, dir)
	older := replacedOlder(t, db, 100)
	replacing := rotateTo(t, db, replacedShardID)
	mustSave(t, db, replicaA, taggedEntries(61, 2, 2, "first", 0))
	mustSave(t, db, replicaA, taggedEntries(55, 2, 3, "second", 0))
	if got := segmentOf(t, db, replacedShardID, replicaA, 55); got != replacing {
		t.Fatalf("second replacement landed in segment %d, want %d", got, replacing)
	}
	n := replacementNotes(db)
	if len(n) != 1 || n[0].seg != replacing || n[0].first != 55 || n[0].last != 100 || !slices.Contains(n[0].older, older) {
		t.Fatalf("notes = %+v, want one of segment %d from 55 to 100 outliving %d", n, replacing, older)
	}
	db = finishReplaced(t, db, dir, 56, nil)
	db.Close()
}

// TestCompact_ReplacingBatchSplitAcrossSegments writes a replacement whose
// batch fills one segment and goes on in the next: every segment holding a
// part of it outlives the older one, and the replaced entries stay replaced.
func TestCompact_ReplacingBatchSplitAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	db := openReplacedDB(t, dir)
	replacedOlder(t, db, 150)
	rotateTo(t, db, replacedShardID)
	// 40 entries of 4 KiB do not fit one 64 KiB segment.
	mustSave(t, db, replicaA, taggedEntries(61, 40, 2, "split", 4096))
	lo, hi := segmentOf(t, db, replacedShardID, replicaA, 61), segmentOf(t, db, replacedShardID, replicaA, 100)
	if lo == hi {
		t.Fatalf("the replacing batch landed in one segment (%d); it must span two", lo)
	}
	// The floor covers every replacing entry but not the replaced 101..150.
	db = finishReplaced(t, db, dir, 100, nil)
	db.Close()
}
