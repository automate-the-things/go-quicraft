// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package waldb

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"maps"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// Messages of the log calls these tests end abnormally.
const (
	msgFallocateFailed = "waldb: fallocate failed"
	msgRepreallocate   = "waldb: re-preallocate after discard failed"
	msgStoreStopped    = "waldb: fsync failure"
)

// abnormalAcked is the number of entries every store below holds, all
// acknowledged, before the write that ends abnormally.
const abnormalAcked = uint64(5)

var errAbnormalFault = errors.New("simulated segment file failure")

// tripOnce ends the first call of trip abnormally and lets later ones return.
type tripOnce struct {
	exit  abnormalExit
	fired atomic.Bool
}

func (o *tripOnce) trip() {
	if !o.fired.CompareAndSwap(false, true) {
		return
	}
	if o.exit == exitGoexit {
		runtime.Goexit()
	}
	panic("application code ended abnormally")
}

// onLog ends the first log call whose message starts with prefix.
func (o *tripOnce) onLog(t *testing.T, prefix string) {
	t.Helper()
	setLogHook(t, func(msg string) {
		if strings.HasPrefix(msg, prefix) {
			o.trip()
		}
	})
}

// hookFile is a segment file with a hook before each call; an error the hook
// returns is the result of the call. It pre-allocates nothing.
type hookFile struct {
	File
	writeAt, sync, truncate func() error
}

func (f *hookFile) Truncate(size int64) error {
	if f.truncate != nil {
		if err := f.truncate(); err != nil {
			return err
		}
	}
	return f.File.Truncate(size)
}

func (f *hookFile) WriteAt(p []byte, off int64) (int, error) {
	if f.writeAt != nil {
		if err := f.writeAt(); err != nil {
			return 0, err
		}
	}
	return f.File.WriteAt(p, off)
}

func (f *hookFile) Sync() error {
	if f.sync != nil {
		if err := f.sync(); err != nil {
			return err
		}
	}
	return f.File.Sync()
}

func (f *hookFile) PreAllocate(int64) error { return errAbnormalFault }

// hookSegment wraps the file of the shard's active segment.
func hookSegment(db *DB, shardID uint64) *hookFile {
	shard := db.getShard(shardID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	f := &hookFile{File: shard.activeSegment.f}
	shard.activeSegment.f = f
	return f
}

// limitSegment leaves room bytes in the shard's active segment.
func limitSegment(db *DB, shardID uint64, room int64) {
	shard := db.getShard(shardID)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	shard.activeSegment.maxFileSize = shard.activeSegment.Size() + room
}

func abnormalEntries(first, last uint64, cmdLen int) []logdb.Entry {
	entries := make([]logdb.Entry, 0, last-first+1)
	for i := first; i <= last; i++ {
		entries = append(entries, syncMetricsEntry(i, cmdLen))
	}
	return entries
}

// abnormalWrite is one public write of the store. room is the space its test
// leaves in the active segment before the write has to rotate.
type abnormalWrite struct {
	name string
	room int64
	run  func(db *DB) error
}

// batchWrite is a SaveState whose first record fits the active segment and
// whose second one does not.
var batchWrite = abnormalWrite{"SaveState", 400, func(db *DB) error {
	return db.SaveState([]logdb.Update{
		{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(6, 6, 16)},
		{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(7, 7, 3000)},
	})
}}

var abnormalWrites = []abnormalWrite{
	batchWrite,
	{"SaveSnapshot", 0, func(db *DB) error {
		return db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 3, Term: 1, Filepath: strings.Repeat("s", 3000)})
	}},
	{"RemoveEntriesTo", 0, func(db *DB) error { return db.RemoveEntriesTo(1, 2, 1) }},
	{"RemoveEntriesTo rewriting a log hold", 0, func(db *DB) error { return db.RemoveEntriesTo(1, 1, 1) }},
	{"SaveBootstrap", 0, func(db *DB) error {
		return db.SaveBootstrap(1, 1, logdb.Bootstrap{Addresses: map[uint64]string{1: "b"}})
	}},
	{"SaveLogHold", 0, func(db *DB) error {
		return db.SaveLogHold(1, 1, logdb.LogHold{Index: 9, Term: 1, Cause: logdb.LogHoldCauseRepair})
	}},
	{"ClearLogHold", 0, func(db *DB) error { return db.ClearLogHold(1, 1) }},
	{"RelocateNode", 0, func(db *DB) error { return db.RelocateNode(1, 1, "moved", "") }},
}

// seedAbnormal acknowledges a bootstrap record, a log hold and abnormalAcked
// entries of replica 1, and one entry of replica 2, which has no log hold.
// The records before the rotation lie in an older segment.
func seedAbnormal(t *testing.T, db *DB) {
	t.Helper()
	if err := db.SaveBootstrap(1, 1, logdb.Bootstrap{Addresses: map[uint64]string{1: "a"}}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if err := db.SaveLogHold(1, 1, logdb.LogHold{Index: 8, Term: 1, Cause: logdb.LogHoldCauseRepair}); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	rotateTo(t, db, 1)
	if err := db.SaveEntries(1, 2, abnormalEntries(1, 1, 16)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	if err := db.SaveEntries(1, 1, abnormalEntries(1, abnormalAcked, 1000)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
}

// runWriteAbnormal runs the write and fails unless trip ended it.
func runWriteAbnormal(t *testing.T, db *DB, w abnormalWrite, trip *tripOnce) {
	t.Helper()
	var returned atomic.Bool
	runAbnormal(t, w.name, func() {
		_ = w.run(db)
		returned.Store(true)
	})
	if !trip.fired.Load() || returned.Load() {
		t.Fatalf("%s: call reached: %v, returned: %v; want true, false", w.name, trip.fired.Load(), returned.Load())
	}
}

// assertStoppedAndReopens checks that every later write is refused, that Close
// returns, and that a reopened store holds every acknowledged record.
func assertStoppedAndReopens(t *testing.T, db *DB, dir string, opts ...Option) {
	t.Helper()
	runAbnormal(t, "a later write", func() {
		for _, w := range abnormalWrites {
			if err := w.run(db); !errors.Is(err, ErrDBPoisoned) {
				t.Errorf("%s after the abnormal exit = %v, want ErrDBPoisoned", w.name, err)
			}
		}
	})
	runAbnormal(t, "Close", func() { _ = db.Close() })

	reopened := openReplacedDB(t, dir, opts...)
	defer func() { _ = reopened.Close() }()
	checkEntries(t, reopened, 1, abnormalAcked)
	if got, err := reopened.GetEntries(1, 2, 1, 2, 0); err != nil || len(got) != 1 {
		t.Errorf("GetEntries(replica 2) = %d entries, %v; want 1, nil", len(got), err)
	}
	if _, ok, err := reopened.GetBootstrap(1, 1); err != nil || !ok {
		t.Errorf("GetBootstrap = %v, %v; want true, nil", ok, err)
	}
	if _, ok, err := reopened.GetLogHold(1, 1); err != nil || !ok {
		t.Errorf("GetLogHold = %v, %v; want true, nil", ok, err)
	}
}

// TestWrite_AbnormalExitInRotationStopsStore ends a log call or a disk monitor
// callback abnormally while a write rotates the segment. The store takes no
// write after it, and a reopened one holds every acknowledged record.
func TestWrite_AbnormalExitInRotationStopsStore(t *testing.T) {
	const diskMax = 1000
	for _, w := range abnormalWrites {
		for _, caller := range []string{"log handler", "disk monitor"} {
			for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
				t.Run(w.name+"/"+caller+"/"+exit.String(), func(t *testing.T) {
					trip := &tripOnce{exit: exit}
					var diskUsed atomic.Uint64
					fsys := &closeCountFS{dirSyncFailFS: &dirSyncFailFS{FS: defaultFS()}}
					dir := t.TempDir()
					db := openReplacedDB(t, dir, WithFS(fsys), WithDiskMonitorOpts(diskMax,
						WithDiskUsageFunc(func(string) (uint64, error) { return diskUsed.Load(), nil }),
						WithOnFull(func(uint64, uint64) { trip.trip() })))
					defer func() { _ = db.Close() }()
					seedAbnormal(t, db)
					limitSegment(db, 1, w.room)
					fsys.arm(func() { fsys.failPrealloc = true })
					if caller == "log handler" {
						trip.onLog(t, msgFallocateFailed)
					} else {
						setLogHook(t, func(msg string) {
							if strings.HasPrefix(msg, msgFallocateFailed) {
								diskUsed.Store(diskMax)
							}
						})
					}

					runWriteAbnormal(t, db, w, trip)
					diskUsed.Store(0)
					assertStoppedAndReopens(t, db, dir)
				})
			}
		}
	}
}

// TestWrite_AbnormalExitInFirstSegmentStopsStore ends a log call abnormally
// while the first write of a shard creates its first segment. The store takes
// no write after it, and a reopened one takes them again.
func TestWrite_AbnormalExitInFirstSegmentStopsStore(t *testing.T) {
	saveState := func(u logdb.Update) func(db *DB) error {
		u.ShardID, u.ReplicaID = 1, 1
		return func(db *DB) error { return db.SaveState([]logdb.Update{u}) }
	}
	for _, w := range []abnormalWrite{
		{name: "SaveState, entries", run: saveState(logdb.Update{Entries: abnormalEntries(1, 1, 16)})},
		{name: "SaveState, state", run: saveState(logdb.Update{State: logdb.State{Term: 1, Vote: 1}})},
		{name: "SaveState, snapshot", run: saveState(logdb.Update{Snapshot: logdb.Snapshot{Index: 3, Term: 1, Filepath: "s"}})},
		{name: "SaveSnapshot", run: abnormalWrites[1].run},
		{name: "SaveBootstrap", run: func(db *DB) error {
			return db.SaveBootstrap(1, 1, logdb.Bootstrap{Addresses: map[uint64]string{1: "a"}})
		}},
	} {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			t.Run(w.name+"/"+exit.String(), func(t *testing.T) {
				trip := &tripOnce{exit: exit}
				fsys := &closeCountFS{dirSyncFailFS: &dirSyncFailFS{FS: defaultFS()}}
				dir := t.TempDir()
				db := openReplacedDB(t, dir, WithFS(fsys))
				defer func() { _ = db.Close() }()
				fsys.arm(func() { fsys.failPrealloc = true })
				trip.onLog(t, msgFallocateFailed)

				runWriteAbnormal(t, db, w, trip)
				for _, shardID := range []uint64{1, 2} {
					if err := db.SaveEntries(shardID, 1, abnormalEntries(1, 1, 16)); !errors.Is(err, ErrDBPoisoned) {
						t.Errorf("SaveEntries to shard %d = %v, want ErrDBPoisoned", shardID, err)
					}
				}
				runAbnormal(t, "Close", func() { _ = db.Close() })

				reopened := openReplacedDB(t, dir)
				defer func() { _ = reopened.Close() }()
				mustSave(t, reopened, 1, makeEntries(1, 5, 1))
				if err := w.run(reopened); err != nil {
					t.Errorf("%s after the reopen = %v, want nil", w.name, err)
				}
			})
		}
	}
}

// TestWrite_AbnormalExitInRollbackStopsStore fails a write part-way, so that
// its records are discarded, and ends a log call of the rollback abnormally.
func TestWrite_AbnormalExitInRollbackStopsStore(t *testing.T) {
	for _, w := range abnormalWrites[:2] {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			t.Run(w.name+"/"+exit.String(), func(t *testing.T) {
				trip := &tripOnce{exit: exit}
				dir := t.TempDir()
				db := openReplacedDB(t, dir)
				defer func() { _ = db.Close() }()
				seedAbnormal(t, db)
				var writes int
				hookSegment(db, 1).writeAt = func() error {
					if writes++; writes == 2 {
						return errAbnormalFault
					}
					return nil
				}
				trip.onLog(t, msgRepreallocate)

				runWriteAbnormal(t, db, w, trip)
				assertStoppedAndReopens(t, db, dir)
			})
		}
	}
}

// TestSaveState_UnfinishedRollbackLeavesNoRecord fails a batch part-way and
// ends its rollback early: in the truncation, in the sync of it or in the log
// call after it. Close runs on what the rollback left, and a reopened store
// holds no record of the batch.
func TestSaveState_UnfinishedRollbackLeavesNoRecord(t *testing.T) {
	inTruncate := func(f *hookFile, end func() error) { f.truncate = end }
	inSync := func(f *hookFile, end func() error) { f.sync = end }
	for _, tc := range []struct {
		name string
		arm  func(f *hookFile, end func() error) // nil: the log call
	}{{"truncation", inTruncate}, {"sync", inSync}, {"log call", nil}} {
		for _, exit := range []abnormalExit{0, exitPanic, exitGoexit} {
			if exit == 0 && tc.arm == nil {
				continue // a log call returns no error
			}
			for failWrite := 1; failWrite <= 2; failWrite++ {
				name := tc.name + "/error"
				if exit != 0 {
					name = tc.name + "/" + exit.String()
				}
				t.Run(name+"/write "+strconv.Itoa(failWrite), func(t *testing.T) {
					trip := &tripOnce{exit: exit}
					dir := t.TempDir()
					db := openReplacedDB(t, dir)
					defer func() { _ = db.Close() }()
					if err := db.SaveEntries(1, 1, abnormalEntries(1, abnormalAcked, 16)); err != nil {
						t.Fatalf("SaveEntries: %v", err)
					}
					f := hookSegment(db, 1)
					var writes int
					f.writeAt = func() error {
						if writes++; writes == failWrite {
							return errAbnormalFault
						}
						return nil
					}
					if tc.arm == nil {
						trip.onLog(t, msgRepreallocate)
					} else {
						tc.arm(f, func() error {
							if exit == 0 {
								if trip.fired.CompareAndSwap(false, true) {
									return errAbnormalFault
								}
								return nil
							}
							trip.trip()
							return nil
						})
					}
					returned := false
					runAbnormal(t, "SaveState", func() {
						_ = db.SaveState([]logdb.Update{
							{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(6, 6, 16)},
							{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(7, 7, 3000)},
						})
						returned = true
					})
					if !trip.fired.Load() || returned != (exit == 0) {
						t.Fatalf("call reached: %v, returned: %v; want true, %v", trip.fired.Load(), returned, exit == 0)
					}
					if !db.poisoned.Load() {
						t.Error("the store still takes writes")
					}
					runAbnormal(t, "Close", func() { _ = db.Close() })

					reopened := openReplacedDB(t, dir)
					defer func() { _ = reopened.Close() }()
					if _, last, err := reopened.EntryRange(1, 1); err != nil || last != abnormalAcked {
						t.Errorf("last entry after the reopen = %d, %v; want %d, nil", last, err, abnormalAcked)
					}
				})
			}
		}
	}
}

// TestSaveState_UnfinishedRollbackOfFirstShardLeavesNoRecord fails a batch over
// two shards and ends the rollback of the first one in its truncation, so that
// the rollback of the second one never begins. Close runs on what is left, and
// a reopened store holds no record of the batch on either shard.
func TestSaveState_UnfinishedRollbackOfFirstShardLeavesNoRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cmdLen int   // of the last entry of the second shard
		room   int64 // in the segment of the second shard; 0: all of it
	}{
		{"records in the open block", 16, 0},
		{"records in the file", 3000, 0},
		{"records in two segments", 3000, 400},
	} {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			t.Run(tc.name+"/"+exit.String(), func(t *testing.T) {
				trip := &tripOnce{exit: exit}
				dir := t.TempDir()
				db := openReplacedDB(t, dir)
				defer func() { _ = db.Close() }()
				for _, shardID := range []uint64{1, 2} {
					if err := db.SaveEntries(shardID, 1, abnormalEntries(1, abnormalAcked, 1000)); err != nil {
						t.Fatalf("SaveEntries: %v", err)
					}
				}
				if tc.room != 0 {
					limitSegment(db, 2, tc.room)
				}
				first := db.getShard(2).activeSegmentID
				f := hookSegment(db, 1)
				var failed bool
				f.writeAt = func() error {
					if failed {
						return nil
					}
					failed = true
					return errAbnormalFault
				}
				f.truncate = func() error { trip.trip(); return nil }

				runWriteAbnormal(t, db, abnormalWrite{name: "SaveState", run: func(db *DB) error {
					return db.SaveState([]logdb.Update{
						{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(6, 6, 16)},
						{ShardID: 2, ReplicaID: 1, Entries: abnormalEntries(6, 6, 16)},
						{ShardID: 2, ReplicaID: 1, Entries: abnormalEntries(7, 7, tc.cmdLen)},
						{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(7, 7, 3000)},
					})
				}}, trip)
				if rotated := db.getShard(2).activeSegmentID != first; rotated != (tc.room != 0) {
					t.Fatalf("the batch rotated the second shard: %v, want %v", rotated, tc.room != 0)
				}
				if !db.poisoned.Load() {
					t.Error("the store still takes writes")
				}
				runAbnormal(t, "Close", func() { _ = db.Close() })

				reopened := openReplacedDB(t, dir)
				defer func() { _ = reopened.Close() }()
				for _, shardID := range []uint64{1, 2} {
					if _, last, err := reopened.EntryRange(shardID, 1); err != nil || last != abnormalAcked {
						t.Errorf("shard %d: last entry after the reopen = %d, %v; want %d, nil", shardID, last, err, abnormalAcked)
					}
					checkEntries(t, reopened, shardID, abnormalAcked)
				}
			})
		}
	}
}

// rollbackRoot is the directory the in-memory file systems below hold.
const rollbackRoot = "/mnt/rollback"

// failWriteFS fails the second write to one segment file.
type failWriteFS struct {
	*crashFS
	name   string
	onFail func()
}

func (f *failWriteFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.crashFS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	hooked := &hookFile{File: file}
	if filepath.Base(name) == f.name {
		var writes int
		hooked.writeAt = func() error {
			if writes++; writes != 2 {
				return nil
			}
			f.onFail()
			return errAbnormalFault
		}
	}
	return hooked, nil
}

// failSpanningBatch acknowledges abnormalAcked entries and then fails a batch
// in the fourth segment it writes to, so that its rollback has two segments
// between the one of the checkpoint and the active one. onOp runs before each
// file operation of the rollback. end receives the error of the
// batch; it is not called when onOp ends the batch.
func failSpanningBatch(t *testing.T, onOp func(c *crashFS), end func(error)) (*DB, *crashFS) {
	t.Helper()
	const active = 3
	cfs := newCrashFS(rollbackRoot)
	fsys := &failWriteFS{crashFS: cfs, name: segmentFilename(active), onFail: func() {
		cfs.setHook(func(crashOp, string) { onOp(cfs) })
	}}
	db := openReplacedDB(t, rollbackRoot, WithFS(fsys), WithMaxFileSize(8*1024))
	t.Cleanup(func() { _ = db.Close() })
	if err := db.SaveEntries(1, 1, abnormalEntries(1, abnormalAcked, 16)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	var updates []logdb.Update
	for i := abnormalAcked + 1; i <= abnormalAcked+12; i++ {
		updates = append(updates, logdb.Update{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(i, i, 3000)})
	}
	runAbnormal(t, "SaveState", func() { end(db.SaveState(updates)) })
	cfs.setHook(nil)
	if got := db.getShard(1).activeSegmentID; got != active {
		t.Fatalf("the batch ended in segment %d, want %d", got, active)
	}
	return db, cfs
}

// diskStates returns every state the disk can be in when the store stops now:
// each file with or without the changes no sync has covered, and each removed
// file gone or, until the directory is synced, still there.
func (c *crashFS) diskStates() []map[string][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	states := []map[string][]byte{{}}
	add := func(path string, n *crashNode, removed bool) {
		var next []map[string][]byte
		for _, st := range states {
			if removed {
				next = append(next, st)
			}
			for i, content := range [][]byte{n.live, n.durable} {
				if i == 1 && bytes.Equal(n.live, n.durable) {
					break
				}
				with := maps.Clone(st)
				with[path] = bytes.Clone(content)
				next = append(next, with)
			}
		}
		states = next
	}
	for path, n := range c.nodes {
		if !n.dir {
			add(path, n, false)
		}
	}
	for path, n := range c.tombs {
		add(path, n, true)
	}
	return states
}

// lastEntryOnDisk opens a store over the files of one disk state and returns
// its last entry. It fails the test when the log does not run without a hole
// from entry 1 to there, or ends before the last acknowledged entry.
func lastEntryOnDisk(t *testing.T, state map[string][]byte) uint64 {
	t.Helper()
	cfs := newCrashFS(rollbackRoot)
	for path, content := range state {
		if err := cfs.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		cfs.nodes[path] = &crashNode{live: bytes.Clone(content), durable: bytes.Clone(content), entryDurable: true}
	}
	db := openReplacedDB(t, rollbackRoot, WithFS(cfs), WithMaxFileSize(8*1024))
	defer func() { _ = db.Close() }()
	_, last, err := db.EntryRange(1, 1)
	if err != nil || last < abnormalAcked {
		t.Fatalf("last entry = %d, %v; want at least %d, nil", last, err, abnormalAcked)
	}
	checkEntries(t, db, 1, last)
	return last
}

// TestSaveState_RollbackOverSegmentsLeavesNoHole fails a batch that spans four
// segments and opens every state the disk can be in before and after each file
// operation of the rollback. Each holds the log before the batch, followed by
// a prefix of the batch or by nothing.
func TestSaveState_RollbackOverSegmentsLeavesNoHole(t *testing.T) {
	var stops [][]map[string][]byte
	var saveErr error
	_, cfs := failSpanningBatch(t,
		func(c *crashFS) { stops = append(stops, c.diskStates()) },
		func(err error) { saveErr = err })
	if !errors.Is(saveErr, errAbnormalFault) || errors.Is(saveErr, ErrDBPoisoned) {
		t.Fatalf("SaveState = %v, want the failed write and a complete rollback", saveErr)
	}
	for i, states := range stops {
		t.Run("before operation "+strconv.Itoa(i+1), func(t *testing.T) {
			for _, state := range states {
				lastEntryOnDisk(t, state)
			}
		})
	}
	t.Run("after the last operation", func(t *testing.T) {
		for _, state := range cfs.diskStates() {
			if last := lastEntryOnDisk(t, state); last != abnormalAcked {
				t.Errorf("last entry = %d, want %d", last, abnormalAcked)
			}
		}
	})
}

// TestSaveState_UnfinishedRollbackOverSegmentsLeavesNoHole ends the same
// rollback abnormally before each of its file operations. The store is stopped,
// and after Close the log has no hole.
func TestSaveState_UnfinishedRollbackOverSegmentsLeavesNoHole(t *testing.T) {
	for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
		t.Run(exit.String(), func(t *testing.T) {
			for stop := 1; ; stop++ {
				trip := &tripOnce{exit: exit}
				var ops int
				db, cfs := failSpanningBatch(t, func(*crashFS) {
					if ops++; ops == stop {
						trip.trip()
					}
				}, func(error) {})
				if !trip.fired.Load() {
					if stop == 1 {
						t.Fatal("the rollback made no file operation")
					}
					return
				}
				t.Run("operation "+strconv.Itoa(stop), func(t *testing.T) {
					if !db.poisoned.Load() {
						t.Error("the store still takes writes")
					}
					runAbnormal(t, "Close", func() { _ = db.Close() })
					for _, state := range cfs.diskStates() {
						lastEntryOnDisk(t, state)
					}
				})
			}
		})
	}
}

// TestRollback_IntermediateSegmentCutFailurePoisonsDB fails the cut of a
// segment between the one of the checkpoint and the active one. The store is
// stopped, and the error names that segment.
func TestRollback_IntermediateSegmentCutFailurePoisonsDB(t *testing.T) {
	ffs := &faultFS{FS: defaultFS()}
	db := openReplacedDB(t, t.TempDir(), WithFS(ffs))
	defer func() { _ = db.Close() }()
	if err := db.SaveEntries(1, 1, abnormalEntries(1, abnormalAcked, 16)); err != nil {
		t.Fatalf("SaveEntries: %v", err)
	}
	shard := db.getShard(1)
	shard.mu.Lock()
	seg := shard.activeSegment
	cp := shardCheckpoint{
		fileOffset:  seg.fileOffset,
		blockOffset: seg.blockOffset,
		recordCount: seg.RecordCount(),
		seg:         seg,
		segID:       shard.activeSegmentID,
		valid:       true,
	}
	shard.mu.Unlock()
	between := rotateTo(t, db, 1)
	rotateTo(t, db, 1)
	ffs.arm(func(f *faultFS) {
		f.failNames = map[string]bool{segmentFilename(between): true}
		f.failOpenFile = errAbnormalFault
	})

	shard.mu.Lock()
	err := rollbackShard(shard, &cp)
	shard.mu.Unlock()

	if !errors.Is(err, ErrDBPoisoned) || !errors.Is(err, errAbnormalFault) {
		t.Errorf("rollbackShard = %v, want ErrDBPoisoned and %v", err, errAbnormalFault)
	}
	var discardErr *SegmentDiscardError
	if !errors.As(err, &discardErr) || discardErr.SegmentID != between {
		t.Errorf("rollbackShard = %v, want a *SegmentDiscardError of segment %d", err, between)
	}
	if !db.poisoned.Load() {
		t.Error("the store still takes writes")
	}
}

// TestSaveState_AbnormalExitOfStopLogCall fails the sync of a batch that
// touches one shard or two and ends the log call of the stop abnormally. The
// exit reaches the goroutine that called SaveState, which waits for nothing.
func TestSaveState_AbnormalExitOfStopLogCall(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shards []uint64
	}{
		{"one shard", []uint64{1}},
		{"two shards", []uint64{1, 2}},
	} {
		for _, exit := range []abnormalExit{exitGoexit, exitPanic} {
			t.Run(tc.name+"/"+exit.String(), func(t *testing.T) {
				trip := &tripOnce{exit: exit}
				dir := t.TempDir()
				db := openReplacedDB(t, dir)
				defer func() { _ = db.Close() }()
				seedAbnormal(t, db)
				var updates []logdb.Update
				for _, shardID := range tc.shards {
					if shardID != 1 {
						if err := db.SaveEntries(shardID, 1, abnormalEntries(1, 5, 16)); err != nil {
							t.Fatalf("SaveEntries: %v", err)
						}
					}
					hookSegment(db, shardID).sync = func() error { return errAbnormalFault }
					updates = append(updates, logdb.Update{ShardID: shardID, ReplicaID: 1, Entries: abnormalEntries(6, 6, 16)})
				}
				trip.onLog(t, msgStoreStopped)

				runWriteAbnormal(t, db, abnormalWrite{name: "SaveState", run: func(db *DB) error {
					return db.SaveState(updates)
				}}, trip)
				assertStoppedAndReopens(t, db, dir)
			})
		}
	}
}

// TestWrite_StoreStoppedBeforeLockReleased ends a write abnormally while a
// second writer waits for the shard. The second writer is refused.
func TestWrite_StoreStoppedBeforeLockReleased(t *testing.T) {
	for _, w := range abnormalWrites[:2] {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			t.Run(w.name+"/"+exit.String(), func(t *testing.T) {
				trip := &tripOnce{exit: exit}
				fsys := &closeCountFS{dirSyncFailFS: &dirSyncFailFS{FS: defaultFS()}}
				db := openReplacedDB(t, t.TempDir(), WithFS(fsys))
				defer func() { _ = db.Close() }()
				seedAbnormal(t, db)
				limitSegment(db, 1, w.room)
				fsys.arm(func() { fsys.failPrealloc = true })

				entered := make(chan struct{})
				var entries atomic.Int64
				db.gateHook = func(stage gateStage) {
					// The second pass of the entry gate is the second writer's.
					if stage == gateEntry && entries.Add(1) == 2 {
						close(entered)
					}
				}
				var second error
				var wg sync.WaitGroup
				setLogHook(t, func(msg string) {
					if !strings.HasPrefix(msg, msgFallocateFailed) || trip.fired.Load() {
						return
					}
					wg.Go(func() { second = db.ClearLogHold(1, 1) })
					<-entered
					trip.trip()
				})

				runWriteAbnormal(t, db, w, trip)
				runAbnormal(t, "the second writer", wg.Wait)
				if !errors.Is(second, ErrDBPoisoned) {
					t.Fatalf("the waiting writer got %v, want ErrDBPoisoned", second)
				}
			})
		}
	}
}

// TestWrite_AbnormalExitKeepsSealEpochs ends the first write of an encrypted
// store abnormally at the points where a record may be on disk. The epoch it
// was sealed under stays below the floor, and no seal pin is lost or released
// twice: once the shard closes, a purge drops the epoch.
func TestWrite_AbnormalExitKeepsSealEpochs(t *testing.T) {
	batch := func(db *DB) error {
		return db.SaveState([]logdb.Update{
			{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(1, 1, 16)},
			{ShardID: 1, ReplicaID: 1, Entries: abnormalEntries(2, 2, 3000)},
		})
	}
	snapshot := func(db *DB) error {
		return db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 3, Term: 1, Filepath: strings.Repeat("s", 3000)})
	}
	onSecondWrite := func(f *hookFile, end func() error) {
		var writes int
		f.writeAt = func() error {
			if writes++; writes == 2 {
				return end()
			}
			return nil
		}
	}
	for _, tc := range []struct {
		name string
		run  func(db *DB) error
		arm  func(t *testing.T, f *hookFile, trip *tripOnce)
	}{
		{"SaveState, in the write", batch, func(_ *testing.T, f *hookFile, trip *tripOnce) {
			onSecondWrite(f, func() error { trip.trip(); return nil })
		}},
		{"SaveSnapshot, in the write", snapshot, func(_ *testing.T, f *hookFile, trip *tripOnce) {
			onSecondWrite(f, func() error { trip.trip(); return nil })
		}},
		{"SaveState, in the rollback", batch, func(t *testing.T, f *hookFile, trip *tripOnce) {
			onSecondWrite(f, func() error { return errAbnormalFault })
			trip.onLog(t, msgRepreallocate)
		}},
		{"SaveState, in the stop after a failed sync", batch, func(t *testing.T, f *hookFile, trip *tripOnce) {
			f.sync = func() error { return errAbnormalFault }
			trip.onLog(t, msgStoreStopped)
		}},
		{"SaveSnapshot, in the stop after a failed sync", snapshot, func(t *testing.T, f *hookFile, trip *tripOnce) {
			f.sync = func() error { return errAbnormalFault }
			trip.onLog(t, msgStoreStopped)
		}},
	} {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			t.Run(tc.name+"/"+exit.String(), func(t *testing.T) {
				ctx := context.Background()
				trip := &tripOnce{exit: exit}
				barrier := newTestBarrier(t)
				db := openReplacedDB(t, t.TempDir(), WithBarrier(barrier))
				defer func() { _ = db.Close() }()
				shard := db.getShard(1)
				shard.mu.Lock()
				err := shard.ensureActiveSegment()
				shard.mu.Unlock()
				if err != nil {
					t.Fatalf("ensureActiveSegment: %v", err)
				}
				assertEpochFloor(t, db, 0)
				tc.arm(t, hookSegment(db, 1), trip)

				runWriteAbnormal(t, db, abnormalWrite{name: tc.name, run: tc.run}, trip)
				if !db.poisoned.Load() {
					t.Error("the store still takes writes")
				}
				assertEpochFloor(t, db, 1)

				if _, err := barrier.Rotate(ctx); err != nil {
					t.Fatalf("barrier.Rotate: %v", err)
				}
				if _, err := barrier.Rotate(ctx); err != nil {
					t.Fatalf("barrier.Rotate: %v", err)
				}
				if n, err := barrier.PurgeEpochsBefore(ctx, 2); err != nil || n != 0 {
					t.Errorf("PurgeEpochsBefore(2) = %d, %v with the shard open; want 0, nil", n, err)
				}
				runAbnormal(t, "Close", func() { _ = db.Close() })
				if n, err := barrier.PurgeEpochsBefore(ctx, 2); err != nil || n != 1 {
					t.Errorf("PurgeEpochsBefore(2) = %d, %v once closed; want 1, nil", n, err)
				}
			})
		}
	}
}
