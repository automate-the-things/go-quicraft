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
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// WAL shard 1 carries Raft shards 1 and 17; shard 2 is the control that
// must never be held by damage to shard 1.
const (
	ackedWALShard   = 1
	ackedBlockSize  = 1024
	ackedMaxFile    = 64 * 1024
	ackedReplica    = uint64(1)
	ackedControlRaw = uint64(2)
)

var ackedHeldShards = []uint64{1, 17}

func openAckedDB(t *testing.T, dir string, opts ...Option) *DB {
	t.Helper()
	all := append([]Option{WithBlockSize(ackedBlockSize), WithMaxFileSize(ackedMaxFile)}, opts...)
	db, err := Open(dir, all...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

// ackedBatch builds one SaveState batch with count entries of 512 bytes for
// each shard, from index from on.
func ackedBatch(shardIDs []uint64, from, count uint64) []logdb.Update {
	var updates []logdb.Update
	for _, sid := range shardIDs {
		entries := make([]logdb.Entry, 0, count)
		for i := uint64(0); i < count; i++ {
			entries = append(entries, logdb.Entry{Index: from + i, Term: 1, Cmd: bytes.Repeat([]byte{byte(sid)}, 512)})
		}
		updates = append(updates, logdb.Update{
			ShardID:   sid,
			ReplicaID: ackedReplica,
			State:     logdb.State{Term: 1, Vote: 1, Commit: from + count - 1},
			Entries:   entries,
		})
	}
	return updates
}

func saveAckedBatch(t *testing.T, db *DB, shardIDs []uint64, from, count uint64) {
	t.Helper()
	if err := db.SaveState(ackedBatch(shardIDs, from, count)); err != nil {
		t.Fatalf("SaveState(%v, %d..): %v", shardIDs, from, err)
	}
}

func ackedShardDir(dir string) string {
	return filepath.Join(dir, shardDirName(ackedWALShard))
}

// segmentPaths lists the segment files of a shard directory, oldest first.
func segmentPaths(t *testing.T, fsys FS, shardDir string) []string {
	t.Helper()
	entries, err := fsys.ReadDir(shardDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", shardDir, err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			out = append(out, filepath.Join(shardDir, e.Name()))
		}
	}
	sort.Strings(out)
	return out
}

func readAcked(t *testing.T, fsys FS, shardDir string) ackedFile {
	t.Helper()
	af, err := readAckedFile(fsys, shardDir)
	if err != nil {
		t.Fatalf("readAckedFile(%s): %v", shardDir, err)
	}
	return af
}

// wantShardHeld checks that every replica of WAL shard 1 is held with cause,
// or with wantHeld false that none is, and that the control never is.
func wantShardHeld(t *testing.T, db *DB, cause uint64, wantHeld bool) {
	t.Helper()
	for _, sid := range ackedHeldShards {
		want := logdb.LogHold{}
		if wantHeld {
			want = logdb.LogHold{Index: math.MaxUint64, Cause: cause}
		}
		wantLogHold(t, db, sid, ackedReplica, want, wantHeld)
	}
	wantLogHold(t, db, ackedControlRaw, ackedReplica, logdb.LogHold{}, false)
}

// wantNoHolds checks that no replica the workloads write is held.
func wantNoHolds(t *testing.T, db *DB) error {
	for _, sid := range append([]uint64{ackedControlRaw}, ackedHeldShards...) {
		got, held, err := db.GetLogHold(sid, ackedReplica)
		if err != nil {
			return fmt.Errorf("GetLogHold(%d): %w", sid, err)
		}
		// The workload saves and clears this hold itself: a crash before the
		// clear is flushed keeps it, as it must.
		if held && got == ackedWorkloadHold {
			continue
		}
		if held {
			return fmt.Errorf("shard %d held %+v", sid, got)
		}
	}
	return nil
}

// wantAckedEntries checks that Raft shard 1 holds exactly the entries from
// first to last.
func wantAckedEntries(t *testing.T, db *DB, first, last uint64) {
	t.Helper()
	got, err := db.GetEntries(1, ackedReplica, first, last+1, 0)
	if err != nil {
		t.Fatalf("GetEntries[%d,%d]: %v", first, last, err)
	}
	if uint64(len(got)) != last-first+1 {
		t.Fatalf("GetEntries[%d,%d] returned %d entries", first, last, len(got))
	}
	st, _, err := db.ReadState(1, ackedReplica)
	if err != nil || st.Commit != last {
		t.Fatalf("state %+v (%v), want commit %d", st, err, last)
	}
}

// ackedTwoSessions writes a batch in a first session and a second batch for
// WAL shard 1 alone in a second one, so the last segment holds only data the
// second session acknowledged.
func ackedTwoSessions(t *testing.T, dir string) {
	t.Helper()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
	closeLogHoldDB(t, db)
	db = openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1}, 5, 8)
	closeLogHoldDB(t, db)
}

func TestAcked_LostEndHolds(t *testing.T) {
	for name, damage := range map[string]func(t *testing.T, last string){
		"zeroed": func(t *testing.T, last string) {
			info, err := os.Stat(last)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(last, make([]byte, info.Size()), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"cut short": func(t *testing.T, last string) {
			if err := os.Truncate(last, ackedBlockSize+100); err != nil {
				t.Fatal(err)
			}
		},
		"last segment missing": func(t *testing.T, last string) {
			if err := os.Remove(last); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ackedTwoSessions(t, dir)
			segs := segmentPaths(t, DefaultFS(), ackedShardDir(dir))
			last := segs[len(segs)-1]
			if af := readAcked(t, DefaultFS(), ackedShardDir(dir)); !af.valid ||
				segmentFilename(af.mark.seg) != filepath.Base(last) || af.mark.off <= ackedBlockSize+100 {
				t.Fatalf("mark %+v does not name the end of %s", af, last)
			}
			damage(t, last)

			db := openAckedDB(t, dir)
			wantShardHeld(t, db, logdb.LogHoldCauseLostAcknowledged, true)
			// The holds are durable before the mark moved back, so clearing
			// them and reopening holds nothing.
			for _, sid := range ackedHeldShards {
				if err := db.ClearLogHold(sid, ackedReplica); err != nil {
					t.Fatalf("ClearLogHold: %v", err)
				}
			}
			closeLogHoldDB(t, db)
			db = openAckedDB(t, dir)
			defer closeLogHoldDB(t, db)
			wantShardHeld(t, db, 0, false)
		})
	}
}

// ackedCrashOpen opens dir on cfs with the block and file size of the crash
// tests.
func ackedCrashOpen(cfs *crashFS, dir string) (*DB, error) {
	return Open(dir, WithFS(cfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(16*1024))
}

// ackedCrashAt cuts the power before the k-th filesystem operation from here
// on. The returned function disarms it and reports whether it fired.
func ackedCrashAt(cfs *crashFS, k int) func() bool {
	var mu sync.Mutex
	var ops int
	var crashed bool
	cfs.setHook(func(crashOp, string) {
		mu.Lock()
		defer mu.Unlock()
		ops++
		if ops == k {
			crashed = true
			cfs.setHook(nil)
			cfs.Crash()
		}
	})
	return func() bool {
		cfs.setHook(nil)
		mu.Lock()
		defer mu.Unlock()
		return crashed
	}
}

// TestAcked_InterruptedHoldsKeepTheLostSegment removes the segment the mark
// names and cuts the power before every filesystem operation of the Open that
// holds the shard. The lost segment held one short record, so two holds
// written under its ID would satisfy the mark and leave the third replica
// free.
func TestAcked_InterruptedHoldsKeepTheLostSegment(t *testing.T) {
	const root = "/mnt/acked-lost-segment"
	dir := filepath.Join(root, "wal")
	shardDir := ackedShardDir(dir)
	const third = uint64(33)
	wantHeld := func(db *DB) {
		t.Helper()
		wantShardHeld(t, db, logdb.LogHoldCauseLostAcknowledged, true)
		wantLogHold(t, db, third, ackedReplica,
			logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseLostAcknowledged}, true)
	}
	crashes := 0
	for k := 1; ; k++ {
		cfs := newCrashFS(root)
		db, err := ackedCrashOpen(cfs, dir)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		saveAckedBatch(t, db, []uint64{1, 2, 17, third}, 1, 4)
		closeLogHoldDB(t, db)
		if db, err = ackedCrashOpen(cfs, dir); err != nil {
			t.Fatalf("second session: %v", err)
		}
		if err := db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: ackedReplica,
			State: logdb.State{Term: 2, Vote: 1, Commit: 4}}}); err != nil {
			t.Fatalf("SaveState: %v", err)
		}
		closeLogHoldDB(t, db)
		mark := readAcked(t, cfs, shardDir).mark
		if err := cfs.Remove(filepath.Join(shardDir, segmentFilename(mark.seg))); err != nil {
			t.Fatalf("remove the segment of mark %+v: %v", mark, err)
		}
		if err := syncDirFS(cfs, shardDir); err != nil {
			t.Fatal(err)
		}

		fired := ackedCrashAt(cfs, k)
		db, err = ackedCrashOpen(cfs, dir)
		if !fired() {
			if err != nil {
				t.Fatalf("Open without a crash: %v", err)
			}
			wantHeld(db)
			closeLogHoldDB(t, db)
			break
		}
		crashes++
		if db, err = ackedCrashOpen(cfs, dir); err != nil {
			t.Fatalf("crash before op %d: reopen: %v", k, err)
		}
		t.Logf("crash before op %d", k)
		wantHeld(db)
		closeLogHoldDB(t, db)
	}
	if crashes < 5 {
		t.Fatalf("only %d crash points in the Open", crashes)
	}
}

// ackedWorkloadHold is the hold the workload saves and clears.
var ackedWorkloadHold = logdb.LogHold{Index: 9, Term: 1, Cause: logdb.LogHoldCauseCommitAboveLog}

// ackedWorkload runs every write path that moves the mark: batches on two WAL
// shards, standalone hold writes, rotation, a cut and garbage collection, a
// close, and a second session. It stops at the first error.
func ackedWorkload(cfs *crashFS, dir string) error {
	open := func() (*DB, error) {
		return Open(dir, WithFS(cfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(16*1024))
	}
	db, err := open()
	if err != nil {
		return err
	}
	steps := []func() error{
		func() error { return db.SaveState(ackedBatch([]uint64{1, 2, 17}, 1, 4)) },
		func() error {
			return db.SaveLogHold(1, ackedReplica, ackedWorkloadHold)
		},
		func() error { return db.ClearLogHold(1, ackedReplica) },
		func() error { return db.SaveState(ackedBatch([]uint64{1}, 5, 40)) },
		func() error { return db.RemoveEntriesTo(1, ackedReplica, 30) },
		func() error { return db.Compact(1, ackedReplica) },
		func() error { return db.Close() },
		func() error {
			var err error
			db, err = open()
			return err
		},
		func() error { return db.SaveState(ackedBatch([]uint64{1, 2}, 45, 2)) },
		func() error { return db.Close() },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

// TestAcked_EveryCrashPointNeverHolds cuts the power before every filesystem
// operation of the workload, with no unsynced page surviving and with every
// one surviving. Each crash must reopen with no hold.
func TestAcked_EveryCrashPointNeverHolds(t *testing.T) {
	for _, keep := range []bool{false, true} {
		t.Run(fmt.Sprintf("unsynced pages kept=%v", keep), func(t *testing.T) {
			crashes := 0
			for k := 1; ; k++ {
				const root = "/mnt/acked-crash"
				dir := filepath.Join(root, "wal")
				cfs := newCrashFS(root)
				if keep {
					cfs.setWriteback(0, func(string, int) bool { return true })
				}
				// Shards flush in parallel: the hook counts under a lock.
				var mu sync.Mutex
				var ops int
				var crashed atomic.Bool
				var where string
				cfs.setHook(func(op crashOp, path string) {
					mu.Lock()
					defer mu.Unlock()
					ops++
					if ops == k {
						where = fmt.Sprintf("op %d before %d on %s", k, op, path)
						crashed.Store(true)
						cfs.setHook(nil)
						cfs.Crash()
					}
				})
				werr := ackedWorkload(cfs, dir)
				mu.Lock() // orders the hook's writes before the reads below
				hit := crashed.Load()
				mu.Unlock()
				if !hit {
					if werr != nil {
						t.Fatalf("workload without a crash: %v", werr)
					}
					break
				}
				crashes++
				db, err := Open(dir, WithFS(cfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(16*1024))
				if err != nil {
					t.Fatalf("crash at %s: reopen: %v", where, err)
				}
				herr := wantNoHolds(t, db)
				if cerr := db.Close(); cerr != nil {
					t.Fatalf("crash at %s: Close: %v", where, cerr)
				}
				if herr != nil {
					t.Fatalf("crash at %s: false hold: %v", where, herr)
				}
			}
			if crashes < 50 {
				t.Fatalf("only %d crash points; the workload is not exercised", crashes)
			}
		})
	}
}

// TestAcked_NoSyncIssuesNoFlush: a store opened without flushes issues none
// for its marks either, from the first segment of a new shard directory over
// rotation and close to the next open and the upgrade of an rc.2 directory.
func TestAcked_NoSyncIssuesNoFlush(t *testing.T) {
	const root = "/mnt/acked-nosync"
	dir := filepath.Join(root, "wal")
	cfs := newCrashFS(root)
	var mu sync.Mutex
	var flushed []string
	record := func(op crashOp, path string) {
		if op == crashOpSync || op == crashOpDirSync {
			mu.Lock()
			flushed = append(flushed, path)
			mu.Unlock()
		}
	}
	session := func(from uint64) {
		cfs.setHook(record)
		db := openAckedDB(t, dir, WithFS(cfs), WithNoSync(true), WithMaxFileSize(16*1024))
		saveAckedBatch(t, db, []uint64{1, 2, 17}, from, 40)
		// The mark's own interval passes, so the next batch would flush it.
		shard := db.getShard(1)
		shard.mu.Lock()
		shard.acked.lastSync = time.Time{}
		shard.mu.Unlock()
		saveAckedBatch(t, db, []uint64{1}, from+40, 1)
		closeLogHoldDB(t, db)
		cfs.setHook(nil)
	}
	session(1)
	session(42)
	ackedRemoveMarks(t, cfs, dir)
	session(83)
	if af := readAcked(t, cfs, ackedShardDir(dir)); !af.valid || af.mark.off == 0 {
		t.Fatalf("the mark was not written: %+v", af)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(flushed) != 0 {
		t.Fatalf("a store opened without flushes flushed %v", flushed)
	}
}

func TestAcked_TornSlotUsesTheOther(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 2)
	saveAckedBatch(t, db, []uint64{1}, 3, 2)
	closeLogHoldDB(t, db)

	shardDir := ackedShardDir(dir)
	before := readAcked(t, DefaultFS(), shardDir)
	if !before.valid || before.counter < 2 {
		t.Fatalf("mark %+v: both slots must have been written", before)
	}
	path := filepath.Join(shardDir, ackedFilename)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Tear the newer slot in its last bytes, as a write cut short leaves it.
	raw[before.slot*ackedSlotSize+ackedSlotSize-1] ^= 0xff
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	after := readAcked(t, DefaultFS(), shardDir)
	if !after.valid || after.slot == before.slot || after.counter != before.counter-1 {
		t.Fatalf("after tearing slot %d: %+v, want the other slot with counter %d", before.slot, after, before.counter-1)
	}

	db = openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantShardHeld(t, db, 0, false)
}

func TestAcked_MissingFileHolds(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 2)
	closeLogHoldDB(t, db)
	if err := os.Remove(filepath.Join(ackedShardDir(dir), ackedFilename)); err != nil {
		t.Fatal(err)
	}

	db = openAckedDB(t, dir)
	wantShardHeld(t, db, logdb.LogHoldCauseLostAcknowledged, true)
	closeLogHoldDB(t, db)
	if af := readAcked(t, DefaultFS(), ackedShardDir(dir)); !af.valid {
		t.Fatalf("the mark was not written again after the holds: %+v", af)
	}
}

// TestAcked_MissingFileHoldsAReplicaWithOnlyAMarker: a replica whose only
// record is a compaction marker is held like the others.
func TestAcked_MissingFileHoldsAReplicaWithOnlyAMarker(t *testing.T) {
	const marked = uint64(33)
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 2)
	if err := db.RemoveEntriesTo(marked, ackedReplica, 5); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	closeLogHoldDB(t, db)
	if err := os.Remove(filepath.Join(ackedShardDir(dir), ackedFilename)); err != nil {
		t.Fatal(err)
	}

	db = openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantShardHeld(t, db, logdb.LogHoldCauseLostAcknowledged, true)
	wantLogHold(t, db, marked, ackedReplica,
		logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseLostAcknowledged}, true)
}

// ackedRemoveMarks turns a directory into what an rc.2 build leaves: no
// ACKMARKS and no ACKED file in any shard directory.
func ackedRemoveMarks(t *testing.T, fsys FS, dir string) {
	t.Helper()
	if err := fsys.Remove(filepath.Join(dir, ackMarksFilename)); err != nil {
		t.Fatalf("remove %s: %v", ackMarksFilename, err)
	}
	for i := 0; i < DefaultShardCount; i++ {
		err := fsys.Remove(filepath.Join(dir, shardDirName(i), ackedFilename))
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("remove mark of shard %d: %v", i, err)
		}
		if err == nil {
			if err := syncDirFS(fsys, filepath.Join(dir, shardDirName(i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := syncDirFS(fsys, dir); err != nil {
		t.Fatal(err)
	}
}

func TestAcked_RC2DirectoryOpens(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
	closeLogHoldDB(t, db)
	ackedRemoveMarks(t, DefaultFS(), dir)

	db = openAckedDB(t, dir)
	wantShardHeld(t, db, 0, false)
	closeLogHoldDB(t, db)
	if _, err := os.Stat(filepath.Join(dir, ackMarksFilename)); err != nil {
		t.Fatalf("%s not published by the upgrade: %v", ackMarksFilename, err)
	}
	for _, i := range []int{1, 2} {
		if af := readAcked(t, DefaultFS(), filepath.Join(dir, shardDirName(i))); !af.valid {
			t.Fatalf("shard directory %d has no mark after the upgrade: %+v", i, af)
		}
	}

	// From here the marks are trusted: a lost mark holds.
	if err := os.Remove(filepath.Join(ackedShardDir(dir), ackedFilename)); err != nil {
		t.Fatal(err)
	}
	db = openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantShardHeld(t, db, logdb.LogHoldCauseLostAcknowledged, true)
}

// TestAcked_UpgradeMarkEndsAtTheLastRecord upgrades an rc.2 directory whose
// log ends in bytes nobody was told were saved: the last sync mark, or the
// first chunk of a record whose write was interrupted. Losing only those bytes
// later is no loss, so nothing may be held.
func TestAcked_UpgradeMarkEndsAtTheLastRecord(t *testing.T) {
	for _, incomplete := range []bool{false, true} {
		t.Run(fmt.Sprintf("incomplete record=%v", incomplete), func(t *testing.T) {
			dir := t.TempDir()
			db := openAckedDB(t, dir)
			saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
			seg := db.getShard(1).activeSegment
			last := filepath.Join(ackedShardDir(dir), segmentFilename(seg.id))
			end, size, blockUsed := int64(seg.genStart), seg.Size(), seg.blockOffset
			durSeq, genStart := seg.durabilitySeq, seg.genStart
			closeLogHoldDB(t, db)
			cut := end
			if incomplete {
				// The chunk fills its block, as the first one of a split record does.
				chunk := make([]byte, ackedBlockSize-blockUsed)
				if _, err := encodeRecord(chunk, RecordFirst, durSeq, genStart,
					bytes.Repeat([]byte{0xAB}, len(chunk)-recordHeaderSize)); err != nil {
					t.Fatalf("encodeRecord: %v", err)
				}
				raw, err := os.ReadFile(last)
				if err != nil {
					t.Fatal(err)
				}
				if int64(len(raw)) != size {
					t.Fatalf("closed segment has %d bytes, want %d", len(raw), size)
				}
				if err := os.WriteFile(last, append(raw, chunk...), 0o600); err != nil {
					t.Fatal(err)
				}
				cut = size
			}
			ackedRemoveMarks(t, DefaultFS(), dir)

			db = openAckedDB(t, dir)
			wantShardHeld(t, db, 0, false)
			closeLogHoldDB(t, db)
			info, err := os.Stat(last)
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() <= cut {
				t.Fatalf("the segment has %d bytes, nothing to cut at %d; the test proves nothing", info.Size(), cut)
			}
			if err := os.Truncate(last, cut); err != nil {
				t.Fatal(err)
			}

			db = openAckedDB(t, dir)
			defer closeLogHoldDB(t, db)
			wantShardHeld(t, db, 0, false)
			wantAckedEntries(t, db, 1, 4)
		})
	}
}

// TestAcked_RC2EmptyLastSegmentKeepsTheMark upgrades a directory whose last
// segment holds no record, which an earlier open without writes leaves behind.
// The mark must name the end of the records before it: losing them afterwards
// holds the shard.
func TestAcked_RC2EmptyLastSegmentKeepsTheMark(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	shard := db.getShard(1)
	first := shard.activeSegmentID
	for next := uint64(1); shard.activeSegmentID < first+2; next++ {
		saveAckedBatch(t, db, []uint64{1, 17}, next, 1)
	}
	last := shard.activeSegmentID
	closeLogHoldDB(t, db)
	want := readAcked(t, DefaultFS(), ackedShardDir(dir)).mark
	if want.seg != last || want.off == 0 {
		t.Fatalf("mark %+v before the downgrade, want the end of segment %d", want, last)
	}
	empty := filepath.Join(ackedShardDir(dir), segmentFilename(last+1))
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ackedRemoveMarks(t, DefaultFS(), dir)

	closeLogHoldDB(t, openAckedDB(t, dir))
	got := readAcked(t, DefaultFS(), ackedShardDir(dir))
	if !got.valid || got.mark.seg != last || got.mark.off == 0 {
		t.Fatalf("mark after the upgrade = %+v, want the end of the records in segment %d", got, last)
	}
	if err := os.Remove(filepath.Join(ackedShardDir(dir), segmentFilename(last))); err != nil {
		t.Fatal(err)
	}
	db = openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantShardHeld(t, db, logdb.LogHoldCauseLostAcknowledged, true)
}

// TestAcked_RepairMarksTheOtherShardsAtTheirEnd repairs one shard of a
// directory without marks. Repair publishes ACKMARKS, so it must leave every
// other shard a mark at its readable end: the next open trusts the marks, and
// one that names no record would never notice a loss. A power loss right after
// the repair must not hold those healthy shards either, though the process that
// wrote their last batch was killed before it was flushed.
func TestAcked_RepairMarksTheOtherShardsAtTheirEnd(t *testing.T) {
	const root = "/mnt/acked-repair"
	dir := filepath.Join(root, "wal")
	otherDir := filepath.Join(dir, shardDirName(2))
	others := []uint64{2, 18}
	cfs := newCrashFS(root)
	sfs := &syncFailFS{FS: cfs}
	db, err := Open(dir, WithFS(sfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(16*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	broken, other := db.getShard(1), db.getShard(2)
	next := uint64(1)
	for ; broken.activeSegmentID < 3 || other.activeSegmentID < 3; next++ {
		saveAckedBatch(t, db, []uint64{1, 2, 18}, next, 1)
	}
	want := other.acked.file.mark
	ackedWriteUnflushed(t, db, sfs, 2, next)
	// The process is killed here: db is never closed.
	ackedRemoveMarks(t, cfs, dir)
	damaged := segmentPaths(t, cfs, ackedShardDir(dir))[1]
	f, err := cfs.OpenFile(damaged, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(bytes.Repeat([]byte{0xff}, 16), 200); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		t.Fatal(err)
	}
	_, err = ackedCrashOpen(cfs, dir)
	var ce *SegmentCorruptionError
	if !errors.As(err, &ce) || ce.ShardIndex != ackedWALShard {
		t.Fatalf("Open of a corrupt segment = %v, want *SegmentCorruptionError for shard %d", err, ackedWALShard)
	}

	if _, err := Repair(dir, RepairTarget{ShardIndex: ce.ShardIndex, SegmentID: ce.SegmentID, TruncateAt: ce.CleanEnd},
		WithFS(cfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(16*1024)); err != nil {
		t.Fatalf("Repair: %v", err)
	}
	got := readAcked(t, cfs, otherDir)
	if !got.valid || got.mark.seg != want.seg || got.mark.off <= want.off {
		t.Fatalf("mark of the shard that was not repaired = %+v, want one past %+v that counts the unflushed batch", got, want)
	}
	cfs.Crash()

	if db, err = ackedCrashOpen(cfs, dir); err != nil {
		t.Fatalf("open after the repair: %v", err)
	}
	for _, sid := range others {
		wantLogHold(t, db, sid, ackedReplica, logdb.LogHold{}, false)
	}
	held := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseRepair}
	wantLogHold(t, db, 1, ackedReplica, held, true)
	closeLogHoldDB(t, db)

	if err := cfs.Remove(filepath.Join(otherDir, segmentFilename(want.seg))); err != nil {
		t.Fatal(err)
	}
	if db, err = ackedCrashOpen(cfs, dir); err != nil {
		t.Fatalf("open after the loss: %v", err)
	}
	defer closeLogHoldDB(t, db)
	held.Cause = logdb.LogHoldCauseLostAcknowledged
	for _, sid := range others {
		wantLogHold(t, db, sid, ackedReplica, held, true)
	}
}

// unreadableFS fails every read of the file at path, once it was opened for
// reading scans times.
type unreadableFS struct {
	FS
	path  string
	scans int
}

type unreadableFile struct{ File }

var errAckedRead = errors.New("injected segment read failure")

func (f *unreadableFS) Open(name string) (File, error) {
	file, err := f.FS.Open(name)
	if err != nil || name != f.path {
		return file, err
	}
	if f.scans > 0 {
		f.scans--
		return file, nil
	}
	return unreadableFile{file}, nil
}

func (unreadableFile) ReadAt([]byte, int64) (int, error) { return 0, errAckedRead }

// TestAcked_RepairOfADirectoryWithoutMarks repairs a shard of an rc.2 directory
// whose own newest segment is damaged: corrupt under acknowledged records, or
// unreadable above the corrupt one. Neither may stop the repair, and the next
// open holds that shard alone. The newest segment is read by the scan of the
// segment to cut and by nothing else: a repair that also reads the shard for its
// mark fails here.
func TestAcked_RepairOfADirectoryWithoutMarks(t *testing.T) {
	for name, tc := range map[string]struct {
		corrupt int // index of the corrupt segment, from the newest
		scans   int // reads of the newest segment the repair may do
	}{
		"newest segment corrupt":                {corrupt: 0, scans: 1},
		"newest segment unreadable above a cut": {corrupt: 1, scans: 0},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			db := openAckedDB(t, dir, WithMaxFileSize(16*1024))
			shard := db.getShard(1)
			next := uint64(1)
			for ; shard.activeSegmentID < 3; next++ {
				saveAckedBatch(t, db, []uint64{1, 2, 17}, next, 1)
			}
			for range 4 {
				saveAckedBatch(t, db, []uint64{1, 2, 17}, next, 1)
				next++
			}
			closeLogHoldDB(t, db)
			ackedRemoveMarks(t, DefaultFS(), dir)

			segs := segmentPaths(t, DefaultFS(), ackedShardDir(dir))
			damaged := segs[len(segs)-1-tc.corrupt]
			raw, err := os.ReadFile(damaged)
			if err != nil {
				t.Fatal(err)
			}
			copy(raw[200:], bytes.Repeat([]byte{0xff}, 16))
			if err := os.WriteFile(damaged, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			opts := []Option{WithBlockSize(ackedBlockSize), WithMaxFileSize(16 * 1024)}
			_, err = Open(dir, opts...)
			var ce *SegmentCorruptionError
			if !errors.As(err, &ce) || ce.ShardIndex != ackedWALShard || segmentFilename(ce.SegmentID) != filepath.Base(damaged) {
				t.Fatalf("Open = %v, want *SegmentCorruptionError for %s", err, damaged)
			}

			repairOpts := append(opts, WithFS(&unreadableFS{FS: DefaultFS(), path: segs[len(segs)-1], scans: tc.scans}))
			target := RepairTarget{ShardIndex: ce.ShardIndex, SegmentID: ce.SegmentID, TruncateAt: ce.CleanEnd}
			if _, err := Repair(dir, target, repairOpts...); err != nil {
				t.Fatalf("Repair: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dir, ackMarksFilename)); err != nil {
				t.Fatalf("%s not published by the repair: %v", ackMarksFilename, err)
			}

			db = openAckedDB(t, dir, WithMaxFileSize(16*1024))
			defer closeLogHoldDB(t, db)
			wantShardHeld(t, db, logdb.LogHoldCauseRepair, true)
		})
	}
}

// TestAcked_UpgradeFlushesTheBytesTheMarkCounts upgrades a directory whose
// last process was killed with bytes in the page cache only, and cuts the power
// right after. The mark counts those bytes, so they must be flushed before it:
// nothing acknowledged was lost and nothing may be held. With an empty segment
// above them, recovery's own flush does not reach them.
// ackedWriteUnflushed leaves a batch of one entry for shardID in the page cache
// only: its flush fails, so nobody is told it was saved.
func ackedWriteUnflushed(t *testing.T, db *DB, sfs *syncFailFS, shardID, index uint64) {
	t.Helper()
	sfs.armed.Store(true)
	defer sfs.armed.Store(false)
	if err := db.SaveState(ackedBatch([]uint64{shardID}, index, 1)); !errors.Is(err, errAckedSync) {
		t.Fatalf("SaveState = %v, want the flush failure", err)
	}
}

func TestAcked_UpgradeFlushesTheBytesTheMarkCounts(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprintf("empty segment above=%v", empty), func(t *testing.T) {
			const root = "/mnt/acked-upgrade-tail"
			dir := filepath.Join(root, "wal")
			shardDir := ackedShardDir(dir)
			cfs := newCrashFS(root)
			sfs := &syncFailFS{FS: cfs}
			db, err := Open(dir, WithFS(sfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(16*1024))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
			shard := db.getShard(1)
			last, flushed := shard.activeSegmentID, shard.activeSegment.genStart
			// The process is killed here: db is never closed, and the last
			// batch it wrote was never flushed.
			ackedWriteUnflushed(t, db, sfs, 1, 5)
			ackedRemoveMarks(t, cfs, dir)
			if empty {
				f, err := cfs.OpenFile(filepath.Join(shardDir, segmentFilename(last+1)), os.O_CREATE|os.O_RDWR, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				if err := errors.Join(f.Sync(), f.Close(), syncDirFS(cfs, shardDir)); err != nil {
					t.Fatal(err)
				}
			}

			if _, err := ackedCrashOpen(cfs, dir); err != nil {
				t.Fatalf("upgrade: %v", err)
			}
			if af := readAcked(t, cfs, shardDir); !af.valid || af.mark.seg != last || af.mark.off <= flushed {
				t.Fatalf("mark %+v does not count the unflushed bytes past %d in segment %d; the test proves nothing",
					af, flushed, last)
			}
			cfs.Crash()

			if db, err = ackedCrashOpen(cfs, dir); err != nil {
				t.Fatalf("open after the power loss: %v", err)
			}
			defer closeLogHoldDB(t, db)
			if err := wantNoHolds(t, db); err != nil {
				t.Fatalf("false hold: %v", err)
			}
		})
	}
}

// TestAcked_UpgradeFlushFailureFailsOpen: when the bytes the first mark counts
// cannot be flushed, the upgrade fails and publishes nothing.
func TestAcked_UpgradeFlushFailureFailsOpen(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1}, 1, 4)
	last := db.getShard(1).activeSegmentID
	closeLogHoldDB(t, db)
	ackedRemoveMarks(t, DefaultFS(), dir)
	// recover flushes the empty segment above, settleAcked the one below it.
	empty := filepath.Join(ackedShardDir(dir), segmentFilename(last+1))
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	sfs := &syncFailFS{FS: DefaultFS(), only: segmentFilename(last)}
	sfs.armed.Store(true)
	bad, err := Open(dir, WithFS(sfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(ackedMaxFile))
	if err == nil {
		_ = bad.Close()
	}
	if !errors.Is(err, errAckedSync) {
		t.Fatalf("Open = %v, want the flush failure", err)
	}
	if _, err := os.Stat(filepath.Join(dir, ackMarksFilename)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("%s after the failed upgrade: %v, want it absent", ackMarksFilename, err)
	}
	if af := readAcked(t, DefaultFS(), ackedShardDir(dir)); af.valid {
		t.Fatalf("mark %+v written for bytes that were not flushed", af)
	}
}

// TestAcked_EveryLostSegmentIsReported removes every segment of a shard
// directory and keeps its mark. No replica is known there, so nothing can be
// held, and Open says so at Error level. A new shard directory, whose mark is
// at offset zero, is no loss.
func TestAcked_EveryLostSegmentIsReported(t *testing.T) {
	const report = "lost every segment"
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
	closeLogHoldDB(t, db)
	mark := readAcked(t, DefaultFS(), ackedShardDir(dir)).mark
	removeAll := func() {
		t.Helper()
		for _, seg := range segmentPaths(t, DefaultFS(), ackedShardDir(dir)) {
			if err := os.Remove(seg); err != nil {
				t.Fatal(err)
			}
		}
	}
	reopen := func() string {
		t.Helper()
		var out bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelError})))
		defer slog.SetDefault(prev)
		db := openAckedDB(t, dir)
		defer closeLogHoldDB(t, db)
		wantShardHeld(t, db, 0, false)
		return out.String()
	}

	removeAll()
	out := reopen()
	for _, want := range []string{report, ackedShardDir(dir), fmt.Sprintf("mark_offset=%d", mark.off)} {
		if !strings.Contains(out, want) {
			t.Fatalf("Open reported %q, want %q in it", out, want)
		}
	}

	f, _, err := createAckedFile(DefaultFS(), ackedShardDir(dir), ackedMark{seg: mark.seg}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	removeAll()
	if out := reopen(); strings.Contains(out, report) {
		t.Fatalf("a mark at offset zero was reported as a loss: %q", out)
	}
}

// TestAcked_InterruptedUpgradeNeverHolds cuts the power before every
// filesystem operation of the Open that upgrades an rc.2 directory. The next
// Open must finish the upgrade and hold nothing.
func TestAcked_InterruptedUpgradeNeverHolds(t *testing.T) {
	const root = "/mnt/acked-upgrade"
	dir := filepath.Join(root, "wal")
	open := func(cfs *crashFS) (*DB, error) {
		return Open(dir, WithFS(cfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(ackedMaxFile))
	}
	crashes := 0
	for k := 1; ; k++ {
		cfs := newCrashFS(root)
		db, err := open(cfs)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
		closeLogHoldDB(t, db)
		ackedRemoveMarks(t, cfs, dir)

		var ops int
		var crashed bool
		cfs.setHook(func(crashOp, string) {
			ops++
			if ops == k {
				crashed = true
				cfs.setHook(nil)
				cfs.Crash()
			}
		})
		db, err = open(cfs)
		cfs.setHook(nil)
		if !crashed {
			if err != nil {
				t.Fatalf("upgrade without a crash: %v", err)
			}
			closeLogHoldDB(t, db)
			break
		}
		crashes++
		db, err = open(cfs)
		if err != nil {
			t.Fatalf("crash before op %d of the upgrade: reopen: %v", k, err)
		}
		herr := wantNoHolds(t, db)
		closeLogHoldDB(t, db)
		if herr != nil {
			t.Fatalf("crash before op %d of the upgrade: %v", k, herr)
		}
		if _, err := cfs.Stat(filepath.Join(dir, ackMarksFilename)); err != nil {
			t.Fatalf("crash before op %d: the upgrade was not finished: %v", k, err)
		}
	}
	if crashes < 5 {
		t.Fatalf("only %d crash points in the upgrade", crashes)
	}
}

// TestAcked_NewShardDirectoryHasMarkFirst cuts the power as the first segment
// of a new shard directory is created: its flushed mark is already there.
func TestAcked_NewShardDirectoryHasMarkFirst(t *testing.T) {
	const root = "/mnt/acked-new"
	dir := filepath.Join(root, "wal")
	cfs := newCrashFS(root)
	db, err := Open(dir, WithFS(cfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(ackedMaxFile))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	shardDir := ackedShardDir(dir)
	var crashed bool
	cfs.setHook(func(op crashOp, path string) {
		if op == crashOpCreate && filepath.Dir(path) == shardDir && strings.HasSuffix(path, ".log") {
			crashed = true
			cfs.setHook(nil)
			cfs.Crash()
		}
	})
	if err := db.SaveState(ackedBatch([]uint64{1}, 1, 1)); err == nil {
		t.Fatal("SaveState succeeded across the crash")
	}
	if !crashed {
		t.Fatal("no segment was created in the new shard directory")
	}
	if af := readAcked(t, cfs, shardDir); !af.valid {
		t.Fatalf("the new shard directory has no durable mark before its first segment: %+v", af)
	}
	db, err = Open(dir, WithFS(cfs), WithBlockSize(ackedBlockSize), WithMaxFileSize(ackedMaxFile))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer closeLogHoldDB(t, db)
	if err := wantNoHolds(t, db); err != nil {
		t.Fatal(err)
	}
}

// TestAcked_NewShardDirectoryMarkSyncFailurePoisons checks that a failed
// directory sync while a new shard directory gets its mark is fail-stop, like
// the sync of the WAL root before it: a later sync that succeeds would prove
// nothing about the mark's directory entry.
func TestAcked_NewShardDirectoryMarkSyncFailurePoisons(t *testing.T) {
	dir := t.TempDir()
	ffs := &dirSyncFailFS{FS: defaultFS()}
	db := openAckedDB(t, dir, WithFS(ffs))
	defer db.Close()

	shardDir := ackedShardDir(dir)
	ffs.mu.Lock()
	ffs.failDir = shardDir
	ffs.syncErr = errors.New("simulated directory sync failure")
	ffs.mu.Unlock()
	if err := db.SaveState(ackedBatch([]uint64{1}, 1, 1)); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveState = %v, want ErrDBPoisoned", err)
	}
	if segs, err := filepath.Glob(filepath.Join(shardDir, "*.log")); err != nil || len(segs) != 0 {
		t.Fatalf("segments beside a mark that is not durable: %v (%v)", segs, err)
	}

	ffs.mu.Lock()
	ffs.failDir = ""
	ffs.mu.Unlock()
	if err := db.SaveState(ackedBatch([]uint64{1}, 1, 1)); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveState after the failed directory sync = %v, want ErrDBPoisoned", err)
	}
}

// TestAcked_GarbageCollectionMovesTheMark: before garbage collection deletes
// the segment the mark names, it moves the mark and flushes it.
func TestAcked_GarbageCollectionMovesTheMark(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveRotatingEntries(t, db, 1, ackedReplica, 1, 40)
	shard := db.getShard(1)
	segs := segmentPaths(t, DefaultFS(), shard.dir)
	if len(segs) < 3 {
		t.Fatalf("entries did not rotate: %v", segs)
	}
	var first uint64
	if _, err := fmt.Sscanf(filepath.Base(segs[0]), "%d.log", &first); err != nil {
		t.Fatal(err)
	}
	if err := db.RemoveEntriesTo(1, ackedReplica, 40); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	// A mark that names an old, acknowledged segment is legal: the mark may lag
	// the log, never lead it.
	shard.mu.Lock()
	err := shard.storeAckedMark(ackedMark{seg: first, off: 1}, true)
	shard.mu.Unlock()
	if err != nil {
		t.Fatalf("storeAckedMark: %v", err)
	}
	if err := db.Compact(1, ackedReplica); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if segmentOnDisk(shard, first) {
		t.Fatalf("segment %d was not collected", first)
	}
	af := readAcked(t, DefaultFS(), shard.dir)
	if !af.valid || af.mark.seg == first || !segmentOnDisk(shard, af.mark.seg) {
		t.Fatalf("mark %+v names a collected segment", af)
	}
	closeLogHoldDB(t, db)

	db = openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantLogHold(t, db, 1, ackedReplica, logdb.LogHold{}, false)
}

// TestAcked_CollectionAfterUnflushedMarkNeverHolds collects the segment the
// flushed mark names while the newer mark is not flushed yet, on both paths
// that collect, and cuts the power. A killed process leaves the newer mark in
// the page cache for the next one, which must not take it for flushed. The log
// is healthy: nothing may be held.
func TestAcked_CollectionAfterUnflushedMarkNeverHolds(t *testing.T) {
	for name, collect := range map[string]func(db *DB, last uint64) error{
		"compaction": func(db *DB, last uint64) error {
			if err := db.RemoveEntriesTo(1, ackedReplica, last); err != nil {
				return err
			}
			return db.Compact(1, ackedReplica)
		},
		"node removal": func(db *DB, _ uint64) error {
			return db.RemoveNodeData(1, ackedReplica)
		},
	} {
		for _, killed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/process killed=%v", name, killed), func(t *testing.T) {
				ackedCollectAndCrash(t, killed, collect)
			})
		}
	}
}

func ackedCollectAndCrash(t *testing.T, killed bool, collect func(db *DB, last uint64) error) {
	const root = "/mnt/acked-gc"
	dir := filepath.Join(root, "wal")
	cfs := newCrashFS(root)
	db, err := ackedCrashOpen(cfs, dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 1)
	shard := db.getShard(1)
	first := shard.activeSegmentID
	// The batch that rotates flushes the mark in the segment it closes
	// and leaves the one in the new segment unflushed.
	next := uint64(2)
	for shard.activeSegmentID < first+2 {
		saveAckedBatch(t, db, []uint64{1}, next, 1)
		next++
	}
	named := shard.activeSegmentID - 1
	shard.mu.Lock()
	dirty := shard.acked.dirty
	shard.mu.Unlock()
	if !dirty {
		t.Fatal("the mark in the new segment is already flushed; the test proves nothing")
	}
	if killed {
		// The first session is abandoned as it stands, never closed.
		if db, err = ackedCrashOpen(cfs, dir); err != nil {
			t.Fatalf("open after the kill: %v", err)
		}
		shard = db.getShard(1)
	}
	if err := collect(db, next-2); err != nil {
		t.Fatalf("collect: %v", err)
	}
	if segmentOnDisk(shard, named) {
		t.Fatalf("segment %d was not collected", named)
	}
	cfs.Crash()

	if db, err = ackedCrashOpen(cfs, dir); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer closeLogHoldDB(t, db)
	if err := wantNoHolds(t, db); err != nil {
		t.Fatalf("false hold: %v", err)
	}
}

// TestAcked_UnflushedMarksKeepTheFlushedSlot: until a mark is flushed, later
// ones overwrite its slot and never the flushed one, so a power loss that
// tears every unflushed write still leaves the flushed mark.
func TestAcked_UnflushedMarksKeepTheFlushedSlot(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	saveAckedBatch(t, db, []uint64{1}, 1, 2)
	shard := db.getShard(1)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if err := shard.syncAcked(); err != nil {
		t.Fatalf("syncAcked: %v", err)
	}
	flushed := shard.acked.file
	path := filepath.Join(shard.dir, ackedFilename)
	for i := uint32(1); i <= 3; i++ {
		if err := shard.storeAckedMark(ackedMark{seg: flushed.mark.seg, off: flushed.mark.off + i}, false); err != nil {
			t.Fatalf("storeAckedMark: %v", err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := parseAckedFile(raw); got != shard.acked.file || got.slot == flushed.slot {
			t.Fatalf("write %d: file reads %+v, want %+v in the other slot than %+v", i, got, shard.acked.file, flushed)
		}
		counter, m, ok := decodeAckedSlot(raw[flushed.slot*ackedSlotSize:])
		if !ok || m != flushed.mark || counter != flushed.counter {
			t.Fatalf("write %d overwrote the flushed mark %+v: %+v counter %d valid %v", i, flushed, m, counter, ok)
		}
	}
}

// ackedWriteFailFS fails every write to an open ACKED file.
type ackedWriteFailFS struct{ FS }

type ackedWriteFailFile struct{ File }

var errAckedWrite = errors.New("injected mark write failure")

func (f ackedWriteFailFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil || filepath.Base(name) != ackedFilename {
		return file, err
	}
	return ackedWriteFailFile{file}, nil
}

// LockDir keeps the directory lock of the wrapped file system.
func (f ackedWriteFailFS) LockDir(dir, name string) (io.Closer, error) {
	return f.FS.(DirLocker).LockDir(dir, name)
}

func (ackedWriteFailFile) WriteAt([]byte, int64) (int, error) { return 0, errAckedWrite }

// TestAcked_MarkWriteFailureAtStartupFailsOpen: the open that finishes an
// interrupted node removal collects the segment the mark names. When the mark
// cannot be moved, Open fails and closes the store; it never returns one that
// refuses every write.
func TestAcked_MarkWriteFailureAtStartupFailsOpen(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir)
	saveAckedBatch(t, db, []uint64{1, 2}, 1, 4)
	// The removal stops after the retirement is published.
	if _, err := db.retired.retire(db.opts.fs, dir, []nodeKey{{ShardID: 1, ReplicaID: ackedReplica}}, false, nil); err != nil {
		t.Fatalf("retire: %v", err)
	}
	closeLogHoldDB(t, db)
	mark := readAcked(t, DefaultFS(), ackedShardDir(dir)).mark

	bad, err := Open(dir, WithFS(ackedWriteFailFS{DefaultFS()}), WithBlockSize(ackedBlockSize), WithMaxFileSize(ackedMaxFile))
	if err == nil {
		werr := bad.SaveState(ackedBatch([]uint64{2}, 5, 1))
		_ = bad.Close()
		t.Fatalf("Open returned a store whose mark cannot be written; its first write returns: %v", werr)
	}
	if !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("Open = %v, want ErrDBPoisoned", err)
	}
	if _, err := os.Stat(filepath.Join(ackedShardDir(dir), segmentFilename(mark.seg))); err != nil {
		t.Fatalf("the segment the mark names was removed although the mark did not move: %v", err)
	}

	// The failed open released the directory lock.
	db = openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	if err := wantNoHolds(t, db); err != nil {
		t.Fatal(err)
	}
	saveAckedBatch(t, db, []uint64{2}, 5, 1)
}

// syncFailFS fails every fsync of a segment while armed, or of the segment
// named only when that is set.
type syncFailFS struct {
	FS
	armed atomic.Bool
	only  string
}

type syncFailFile struct {
	File
	fs   *syncFailFS
	path string
}

var errAckedSync = errors.New("injected segment fsync failure")

func (f *syncFailFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &syncFailFile{File: file, fs: f, path: name}, nil
}

func (f *syncFailFile) Sync() error {
	if f.fs.armed.Load() && strings.HasSuffix(f.path, ".log") && strings.HasSuffix(f.path, f.fs.only) {
		return errAckedSync
	}
	return f.File.Sync()
}

// countFS counts the writes and flushes made through each file it opens.
type countFS struct {
	FS
	mu     sync.Mutex
	writes map[string]int
	syncs  map[string]int
}

type countFile struct {
	File
	fs   *countFS
	name string
}

func (c *countFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	f, err := c.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &countFile{File: f, fs: c, name: filepath.Base(name)}, nil
}

func (c *countFS) count(m map[string]int, name string) {
	c.mu.Lock()
	m[name]++
	c.mu.Unlock()
}

func (f *countFile) WriteAt(b []byte, off int64) (int, error) {
	f.fs.count(f.fs.writes, f.name)
	return f.File.WriteAt(b, off)
}

func (f *countFile) Write(b []byte) (int, error) {
	f.fs.count(f.fs.writes, f.name)
	return f.File.Write(b)
}

func (f *countFile) Sync() error {
	f.fs.count(f.fs.syncs, f.name)
	return f.File.Sync()
}

// TestAcked_AppendBatchAddsNoFlush counts what the mark costs one append
// batch: one slot write into the page cache, and no flush of its own beyond
// one a second.
func TestAcked_AppendBatchAddsNoFlush(t *testing.T) {
	dir := t.TempDir()
	cfs := &countFS{FS: DefaultFS(), writes: map[string]int{}, syncs: map[string]int{}}
	db := openAckedDB(t, dir, WithFS(cfs), WithMaxFileSize(64<<20))
	defer closeLogHoldDB(t, db)
	saveAckedBatch(t, db, []uint64{1}, 1, 1)

	cfs.mu.Lock()
	clear(cfs.writes)
	clear(cfs.syncs)
	cfs.mu.Unlock()
	const batches = 40
	start := time.Now()
	for i := uint64(0); i < batches; i++ {
		saveAckedBatch(t, db, []uint64{1}, 2+i, 1)
	}
	elapsed := time.Since(start)

	cfs.mu.Lock()
	defer cfs.mu.Unlock()
	t.Logf("%d batches in %v: ACKED writes %d, ACKED flushes %d, segment flushes %d",
		batches, elapsed, cfs.writes[ackedFilename], cfs.syncs[ackedFilename], cfs.syncs["000000.log"])
	if got := cfs.writes[ackedFilename]; got > batches {
		t.Fatalf("ACKED written %d times for %d batches; want at most one slot write a batch", got, batches)
	}
	if got, limit := cfs.syncs[ackedFilename], 1+int(elapsed/ackedSyncInterval); got > limit {
		t.Fatalf("ACKED flushed %d times in %v; want at most %d (one a second)", got, elapsed, limit)
	}
}

// TestAcked_FailedBatchLeavesTheMark: a batch whose flush fails is never
// acknowledged, so its mark is never written.
func TestAcked_FailedBatchLeavesTheMark(t *testing.T) {
	dir := t.TempDir()
	sfs := &syncFailFS{FS: DefaultFS()}
	db := openAckedDB(t, dir, WithFS(sfs))
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 2)
	path := filepath.Join(ackedShardDir(dir), ackedFilename)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sfs.armed.Store(true)
	if err := db.SaveState(ackedBatch([]uint64{1}, 3, 8)); err == nil {
		t.Fatal("SaveState succeeded with a failed fsync")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("the mark changed for a batch that was never acknowledged")
	}
	_ = db.Close()
	sfs.armed.Store(false)

	db = openAckedDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantShardHeld(t, db, 0, false)
}

// syncMarkFailFS fails the write of a sync mark to the segment named.
type syncMarkFailFS struct {
	FS
	segment string
	failed  atomic.Bool
}

type syncMarkFailFile struct {
	File
	fs *syncMarkFailFS
}

func (f *syncMarkFailFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil || filepath.Base(name) != f.segment {
		return file, err
	}
	return &syncMarkFailFile{File: file, fs: f}, nil
}

func (f *syncMarkFailFile) WriteAt(b []byte, off int64) (int, error) {
	if _, recType, _, _, n, err := decodeRecord(b); err == nil && n == len(b) && recType == RecordSyncMark {
		f.fs.failed.Store(true)
		return 0, errAckedWrite
	}
	return f.File.WriteAt(b, off)
}

// TestAcked_RollbackAfterASyncedRotationNeverHolds: a batch rotates twice, and
// the second rotation fails after its flush, as it writes the sync mark. The
// rollback empties that segment, so closing the store may not leave the mark
// at the end the flush had reached in it.
func TestAcked_RollbackAfterASyncedRotationNeverHolds(t *testing.T) {
	dir := t.TempDir()
	db := openAckedDB(t, dir, WithMaxFileSize(16*1024))
	saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
	first := db.getShard(1).activeSegmentID
	closeLogHoldDB(t, db)

	// The second session starts a segment of its own, and the batch fills it
	// and the one above it.
	ffs := &syncMarkFailFS{FS: DefaultFS(), segment: segmentFilename(first + 2)}
	db = openAckedDB(t, dir, WithFS(ffs), WithMaxFileSize(16*1024))
	saveAckedBatch(t, db, []uint64{1}, 5, 1)
	if got := db.getShard(1).activeSegmentID; got != first+1 {
		t.Fatalf("the second session writes segment %d, want %d", got, first+1)
	}
	if err := db.SaveState(ackedBatch([]uint64{1}, 6, 100)); !errors.Is(err, errAckedWrite) {
		t.Fatalf("SaveState = %v, want the failed sync mark", err)
	}
	if got := db.getShard(1).activeSegmentID; !ffs.failed.Load() || got != first+2 {
		t.Fatalf("the sync mark of segment %d did not fail (active segment %d)", first+2, got)
	}
	closeLogHoldDB(t, db)

	db = openAckedDB(t, dir, WithMaxFileSize(16*1024))
	defer closeLogHoldDB(t, db)
	wantShardHeld(t, db, 0, false)
	wantAckedEntries(t, db, 1, 5)
}

// markFailFS fails the slot writes or the flushes of an open ACKED file while
// armed.
type markFailFS struct {
	FS
	failWrite atomic.Bool
	failSync  atomic.Bool
}

type markFailFile struct {
	File
	fs *markFailFS
}

func (f *markFailFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil || filepath.Base(name) != ackedFilename {
		return file, err
	}
	return &markFailFile{File: file, fs: f}, nil
}

func (f *markFailFile) WriteAt(b []byte, off int64) (int, error) {
	if f.fs.failWrite.Load() {
		return 0, errAckedWrite
	}
	return f.File.WriteAt(b, off)
}

func (f *markFailFile) Sync() error {
	if f.fs.failSync.Load() {
		return errAckedSync
	}
	return f.File.Sync()
}

// TestAcked_MarkFailureAfterTheFlushPoisons fails the mark of an established
// shard once the records are flushed: its slot write, and its once-a-second
// flush. Both write paths are fail-stop: the caller is told, every later write
// is refused, and the flushed records are there after a restart.
func TestAcked_MarkFailureAfterTheFlushPoisons(t *testing.T) {
	batch := func(db *DB) error { return db.SaveState(ackedBatch([]uint64{1}, 5, 2)) }
	standalone := func(db *DB) error { return db.SaveLogHold(1, ackedReplica, ackedWorkloadHold) }
	for _, tc := range []struct {
		name     string
		write    func(db *DB) error
		failSync bool
		last     uint64 // last entry of shard 1 after the restart
		held     bool   // the hold the standalone write saved
	}{
		{name: "SaveState/slot write", write: batch, last: 6},
		{name: "SaveState/periodic flush", write: batch, failSync: true, last: 6},
		{name: "standalone/slot write", write: standalone, last: 4, held: true},
		{name: "standalone/periodic flush", write: standalone, failSync: true, last: 4, held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ffs := &markFailFS{FS: DefaultFS()}
			db := openAckedDB(t, dir, WithFS(ffs))
			saveAckedBatch(t, db, []uint64{1, 2, 17}, 1, 4)
			want := errAckedWrite
			if tc.failSync {
				want = errAckedSync
				// The interval of the flush passes.
				shard := db.getShard(1)
				shard.mu.Lock()
				shard.acked.lastSync = time.Time{}
				shard.mu.Unlock()
				ffs.failSync.Store(true)
			} else {
				ffs.failWrite.Store(true)
			}

			err := tc.write(db)
			var me *AckedMarkError
			if !errors.Is(err, ErrDBPoisoned) || !errors.Is(err, want) || !errors.As(err, &me) {
				t.Fatalf("write = %v, want ErrDBPoisoned and the mark's failure", err)
			}
			// The fault is gone; the store stays stopped.
			ffs.failWrite.Store(false)
			ffs.failSync.Store(false)
			if err := db.SaveState(ackedBatch([]uint64{1}, tc.last+1, 1)); !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("SaveState after the failure = %v, want ErrDBPoisoned", err)
			}
			if err := db.ClearLogHold(1, ackedReplica); !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("ClearLogHold after the failure = %v, want ErrDBPoisoned", err)
			}
			closeLogHoldDB(t, db)

			db = openAckedDB(t, dir)
			defer closeLogHoldDB(t, db)
			wantAckedEntries(t, db, 1, tc.last)
			hold := logdb.LogHold{}
			if tc.held {
				hold = ackedWorkloadHold
			}
			wantLogHold(t, db, 1, ackedReplica, hold, tc.held)
			if err := wantNoHolds(t, db); err != nil {
				t.Fatal(err)
			}
		})
	}
}
