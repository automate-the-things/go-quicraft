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
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var errReclaimFault = errors.New("simulated reclaim failure")

// reclaimFS injects failures into one shard directory. Each hook gets the
// number of files unlinked there so far and is off while nil.
type reclaimFS struct {
	FS
	mu       sync.Mutex
	dir      string
	unlinked int
	flushes  int
	// failFlush gets the number of this flush of the directory, from 1.
	failFlush   func(flush, unlinked int) bool
	failReadDir func(unlinked int) bool
	failRemove  func(unlinked int) bool
	// beforeReadDir runs before a read of the directory, without mu held.
	beforeReadDir func()
	// afterRemove runs once a file is gone; Remove returns its error.
	afterRemove func() error
}

// arm sets the directory, clears the counts and installs the hooks set does.
func (f *reclaimFS) arm(dir string, set func(f *reclaimFS)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dir, f.unlinked, f.flushes = dir, 0, 0
	f.failFlush, f.failReadDir, f.failRemove, f.afterRemove = nil, nil, nil, nil
	f.beforeReadDir = nil
	if set != nil {
		set(f)
	}
}

func (f *reclaimFS) counts() (unlinked, flushes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.unlinked, f.flushes
}

func (f *reclaimFS) Open(name string) (File, error) {
	file, err := f.FS.Open(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil || name != f.dir {
		return file, err
	}
	return &reclaimDirFile{File: file, owner: f}, nil
}

func (f *reclaimFS) ReadDir(name string) ([]fs.DirEntry, error) {
	f.mu.Lock()
	fail := name == f.dir && f.failReadDir != nil && f.failReadDir(f.unlinked)
	before := f.beforeReadDir
	f.mu.Unlock()
	if before != nil && name == f.dir {
		before()
	}
	if fail {
		return nil, errReclaimFault
	}
	return f.FS.ReadDir(name)
}

func (f *reclaimFS) Remove(name string) error {
	f.mu.Lock()
	in := filepath.Dir(name) == f.dir
	fail := in && f.failRemove != nil && f.failRemove(f.unlinked)
	f.mu.Unlock()
	if fail {
		return errReclaimFault
	}
	err := f.FS.Remove(name)
	if err != nil || !in {
		return err
	}
	f.mu.Lock()
	f.unlinked++
	after := f.afterRemove
	f.mu.Unlock()
	if after != nil {
		return after()
	}
	return nil
}

// reclaimDirFile is a handle of the shard directory whose flush owner counts.
type reclaimDirFile struct {
	File
	owner *reclaimFS
}

func (d *reclaimDirFile) Sync() error {
	d.owner.mu.Lock()
	d.owner.flushes++
	fail := d.owner.failFlush != nil && d.owner.failFlush(d.owner.flushes, d.owner.unlinked)
	d.owner.mu.Unlock()
	if fail {
		return errReclaimFault
	}
	return d.File.Sync()
}

// failFlushAfterUnlink fails every flush once a file is unlinked.
func failFlushAfterUnlink(f *reclaimFS) {
	f.failFlush = func(_, unlinked int) bool { return unlinked > 0 }
}

// hookHandler is a log handler of an application: it runs fn for each record.
type hookHandler struct{ fn func(msg string) }

func (h hookHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h hookHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h hookHandler) WithGroup(string) slog.Handler            { return h }
func (h hookHandler) Handle(_ context.Context, r slog.Record) error {
	h.fn(r.Message)
	return nil
}

// setLogHook installs fn as the default log handler until the test ends.
func setLogHook(t *testing.T, fn func(msg string)) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(slog.New(hookHandler{fn: fn}))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

// reclaimPath is one of the two callers of collectSegmentsLocked.
type reclaimPath struct {
	name string
	run  func(db *DB) error
}

var reclaimPaths = []reclaimPath{
	{"Compact", func(db *DB) error { return db.Compact(replacedShardID, replicaA) }},
	{"RemoveNodeData", func(db *DB) error { return db.RemoveNodeData(replacedShardID, replicaA) }},
}

// buildReclaimable leaves n closed segments that hold nothing but entries of
// replicaA, all removed, and a live replicaB in the active segment.
func buildReclaimable(t *testing.T, fsys FS, n uint64, opts ...Option) *DB {
	t.Helper()
	db := openReplacedDB(t, t.TempDir(), append([]Option{WithFS(fsys)}, opts...)...)
	t.Cleanup(func() { _ = db.Close() })
	for i := range n {
		mustSave(t, db, replicaA, makeEntries(1+10*i, 10, 1))
		rotateTo(t, db, replacedShardID)
	}
	mustSave(t, db, replicaB, makeEntries(1, 5, 1))
	mustRemoveTo(t, db, replicaA, 10*n)
	return db
}

func assertStopped(t *testing.T, db *DB, want bool) {
	t.Helper()
	err := db.SaveEntries(replacedShardID, replicaB, makeEntries(6, 1, 1))
	if want && !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveEntries = %v, want ErrDBPoisoned", err)
	}
	if !want && err != nil {
		t.Fatalf("SaveEntries = %v, want nil", err)
	}
}

// TestReclaim_StoreStoppedBeforeLogCall checks from inside the log handler
// that a failed directory flush has already stopped the store.
func TestReclaim_StoreStoppedBeforeLogCall(t *testing.T) {
	for _, p := range reclaimPaths {
		t.Run(p.name, func(t *testing.T) {
			fsys := &reclaimFS{FS: defaultFS()}
			db := buildReclaimable(t, fsys, 1)
			fsys.arm(db.getShard(replacedShardID).dir, failFlushAfterUnlink)

			var calls int
			var early []string
			setLogHook(t, func(msg string) {
				if n, _ := fsys.counts(); n == 0 {
					return
				}
				calls++
				// Every write passes this gate before it takes a lock.
				if !errors.Is(db.writeGate(), ErrDBPoisoned) {
					early = append(early, msg)
				}
			})
			_ = p.run(db)
			if calls == 0 {
				t.Fatal("the failed flush logged nothing")
			}
			if len(early) > 0 {
				t.Fatalf("logged while the store still took writes: %q", early)
			}
			assertStopped(t, db, true)
		})
	}
}

// TestReclaim_AbnormalLogHandlerLeavesStoreStopped ends the first log call
// after the failed flush abnormally. The store is stopped all the same.
func TestReclaim_AbnormalLogHandlerLeavesStoreStopped(t *testing.T) {
	for _, p := range reclaimPaths {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			t.Run(p.name+"/"+exit.String(), func(t *testing.T) {
				fsys := &reclaimFS{FS: defaultFS()}
				db := buildReclaimable(t, fsys, 1)
				fsys.arm(db.getShard(replacedShardID).dir, failFlushAfterUnlink)

				fired := false
				setLogHook(t, func(string) {
					if n, _ := fsys.counts(); n == 0 || fired {
						return
					}
					fired = true
					if exit == exitGoexit {
						runtime.Goexit()
					}
					panic("abnormal log handler")
				})
				runAbnormal(t, p.name, func() { _ = p.run(db) })
				if !fired {
					t.Fatal("the failed flush logged nothing")
				}
				assertStopped(t, db, true)
			})
		}
	}
}

// TestReclaim_AbnormalReadOwesNoFlush ends the directory read of a collection
// abnormally, before any removal. The pass has unlinked nothing, so the next
// one owes what was owed before it: no flush, or the flush of an earlier
// unlink.
func TestReclaim_AbnormalReadOwesNoFlush(t *testing.T) {
	for _, p := range reclaimPaths {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			for _, owed := range []bool{false, true} {
				name := p.name + "/" + exit.String() + "/nothing owed before"
				if owed {
					name = p.name + "/" + exit.String() + "/flush owed before"
				}
				t.Run(name, func(t *testing.T) {
					fsys := &reclaimFS{FS: defaultFS()}
					db := openReplacedDB(t, t.TempDir(), WithFS(fsys))
					defer func() { _ = db.Close() }()
					// Both replicas share the active segment, so no pass
					// has a segment to unlink.
					mustSave(t, db, replicaA, makeEntries(1, 5, 1))
					mustSave(t, db, replicaB, makeEntries(1, 5, 1))
					shard := db.getShard(replacedShardID)
					shard.mu.Lock()
					shard.unlinkUnsynced = owed
					shard.mu.Unlock()

					trip := &tripOnce{exit: exit}
					fsys.arm(shard.dir, func(f *reclaimFS) { f.beforeReadDir = trip.trip })
					runAbnormal(t, p.name, func() { _ = p.run(db) })
					if !trip.fired.Load() {
						t.Fatal("the pass did not read the directory")
					}

					want := 0
					if owed {
						want = 1
					}
					fsys.arm(shard.dir, func(f *reclaimFS) {
						f.failFlush = func(int, int) bool { return !owed }
					})
					if err := db.Compact(replacedShardID, replicaB); err != nil {
						t.Errorf("Compact: %v", err)
					}
					if n, flushes := fsys.counts(); n != 0 || flushes != want {
						t.Errorf("the next pass unlinked %d segments with %d flushes, want 0 and %d", n, flushes, want)
					}
					assertStopped(t, db, false)
				})
			}
		}
	}
}

// closeFaultFile is a segment file with a failure or a delay in the steps of
// segment.Close. Its Sync never reaches the disk.
type closeFaultFile struct {
	File
	writeErr, syncErr, closeErr        error
	writeDelay, syncDelay, truncateDel time.Duration
}

func (f *closeFaultFile) WriteAt(p []byte, off int64) (int, error) {
	time.Sleep(f.writeDelay)
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	return f.File.WriteAt(p, off)
}

func (f *closeFaultFile) Sync() error {
	time.Sleep(f.syncDelay)
	return f.syncErr
}

func (f *closeFaultFile) Truncate(size int64) error {
	time.Sleep(f.truncateDel)
	return f.File.Truncate(size)
}

func (f *closeFaultFile) Close() error {
	return errors.Join(f.File.Close(), f.closeErr)
}

// newSegmentCloseFS fails the flush of one directory and the close of every
// segment file opened while armed.
type newSegmentCloseFS struct {
	*dirSyncFailFS
}

func (f newSegmentCloseFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil || f.failDir == "" {
		return file, err
	}
	return &failingCloseFile{File: file, closeErr: errReclaimFault}, nil
}

// TestSegmentFailure_StoreStoppedBeforeLogCall covers the failed flushes
// around a segment's creation and close whose file then fails to close: the
// store is stopped before that second failure can reach a log handler.
func TestSegmentFailure_StoreStoppedBeforeLogCall(t *testing.T) {
	check := func(t *testing.T, db *DB, fail func(shard *walShard) error) {
		t.Helper()
		var early []string
		setLogHook(t, func(msg string) {
			if !errors.Is(db.writeGate(), ErrDBPoisoned) {
				early = append(early, msg)
			}
		})
		shard := db.getShard(replacedShardID)
		shard.mu.Lock()
		err := fail(shard)
		shard.mu.Unlock()
		if !errors.Is(err, errReclaimFault) {
			t.Fatalf("err = %v, want the injected failure", err)
		}
		if len(early) > 0 {
			t.Fatalf("logged while the store still took writes: %q", early)
		}
		if !db.poisoned.Load() {
			t.Fatal("the failed flush left the store writable")
		}
	}

	t.Run("directory flush of a new segment", func(t *testing.T) {
		fsys := newSegmentCloseFS{&dirSyncFailFS{FS: defaultFS()}}
		db := openReplacedDB(t, t.TempDir(), WithFS(fsys))
		defer func() { _ = db.Close() }()
		mustSave(t, db, replicaA, makeEntries(1, 1, 1))
		fsys.mu.Lock()
		fsys.failDir, fsys.syncErr = db.getShard(replacedShardID).dir, errReclaimFault
		fsys.mu.Unlock()
		check(t, db, (*walShard).rotateSegment)
	})
	t.Run("closing sync of a segment", func(t *testing.T) {
		db := openReplacedDB(t, t.TempDir())
		defer func() { _ = db.Close() }()
		mustSave(t, db, replicaA, makeEntries(1, 1, 1))
		check(t, db, func(shard *walShard) error {
			seg := shard.activeSegment
			seg.f = &closeFaultFile{File: seg.f, syncErr: errReclaimFault, closeErr: errors.New("close failed")}
			return shard.closeActiveSegment(true)
		})
	})
}

// closeCountFS counts the closes of every segment file opened while armed. The
// pre-allocation of those files fails when failPrealloc is set.
type closeCountFS struct {
	*dirSyncFailFS
	armed, failPrealloc bool
	files               []*closeCountFile
}

type closeCountFile struct {
	File
	owner  *closeCountFS
	closes int
}

func (f *closeCountFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err != nil || !f.armed {
		return file, err
	}
	counted := &closeCountFile{File: file, owner: f}
	f.files = append(f.files, counted)
	return counted, nil
}

// arm starts the count; set installs the failures.
func (f *closeCountFS) arm(set func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed = true
	set()
}

// disarm ends the count and the failures and returns the counts so far.
func (f *closeCountFS) disarm() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.armed, f.failPrealloc, f.failDir = false, false, ""
	return f.countsLocked()
}

func (f *closeCountFS) countsLocked() []int {
	counts := make([]int, 0, len(f.files))
	for _, file := range f.files {
		counts = append(counts, file.closes)
	}
	return counts
}

func (f *closeCountFile) PreAllocate(int64) error {
	f.owner.mu.Lock()
	defer f.owner.mu.Unlock()
	if f.owner.failPrealloc {
		return errReclaimFault
	}
	return nil
}

func (f *closeCountFile) Close() error {
	f.owner.mu.Lock()
	f.closes++
	f.owner.mu.Unlock()
	return f.File.Close()
}

// TestNewSegment_ClosedOnceWhenLogHandlerEndsAbnormally ends each log call
// made between the creation of a segment's file and its installation in the
// shard abnormally. No shard holds the file yet, so nothing but the creation
// itself can close it: it must do so, and only once.
func TestNewSegment_ClosedOnceWhenLogHandlerEndsAbnormally(t *testing.T) {
	const diskMax = 1 << 40
	for _, tc := range []struct {
		name    string
		tripMsg string
		arm     func(fsys *closeCountFS, shardDir string, diskUsed *atomic.Uint64)
		stopped bool
	}{
		{
			name:    "directory flush fails",
			tripMsg: "waldb: fsync failure",
			arm: func(fsys *closeCountFS, shardDir string, _ *atomic.Uint64) {
				fsys.failDir, fsys.syncErr = shardDir, errReclaimFault
			},
			stopped: true,
		},
		{
			name:    "pre-allocation fails",
			tripMsg: "waldb: fallocate failed",
			arm: func(fsys *closeCountFS, _ string, _ *atomic.Uint64) {
				fsys.failPrealloc = true
			},
		},
		{
			name:    "disk check reports pressure",
			tripMsg: "waldb: disk check after fallocate failure",
			arm: func(fsys *closeCountFS, _ string, diskUsed *atomic.Uint64) {
				fsys.failPrealloc = true
				diskUsed.Store(diskMax)
			},
		},
	} {
		for _, exit := range []abnormalExit{exitPanic, exitGoexit} {
			t.Run(tc.name+"/"+exit.String(), func(t *testing.T) {
				var diskUsed atomic.Uint64
				fsys := &closeCountFS{dirSyncFailFS: &dirSyncFailFS{FS: defaultFS()}}
				db := openReplacedDB(t, t.TempDir(), WithFS(fsys), WithDiskMonitorOpts(diskMax,
					WithDiskUsageFunc(func(string) (uint64, error) { return diskUsed.Load(), nil })))
				defer func() { _ = db.Close() }()
				mustSave(t, db, replicaB, makeEntries(1, 5, 1))

				shard := db.getShard(replacedShardID)
				fsys.arm(func() { tc.arm(fsys, shard.dir, &diskUsed) })
				fired := false
				setLogHook(t, func(msg string) {
					if fired || !strings.HasPrefix(msg, tc.tripMsg) {
						return
					}
					fired = true
					if exit == exitGoexit {
						runtime.Goexit()
					}
					panic("abnormal log handler")
				})
				returned := false
				runAbnormal(t, "rotateSegment", func() {
					shard.mu.Lock()
					defer shard.mu.Unlock()
					_ = shard.rotateSegment()
					returned = true
				})
				if !fired || returned {
					t.Fatalf("log call reached: %v, rotateSegment returned: %v; want true, false", fired, returned)
				}
				if got := fsys.disarm(); !slices.Equal(got, []int{1}) {
					t.Fatalf("closes of the new segment files = %v, want one file closed once", got)
				}

				diskUsed.Store(0)
				if err := db.diskMon.ForceCheck(); err != nil {
					t.Fatalf("ForceCheck: %v", err)
				}
				assertStopped(t, db, tc.stopped)
				_ = db.Close()
				if got := fsys.disarm(); !slices.Equal(got, []int{1}) {
					t.Fatalf("closes after DB.Close = %v, want one file closed once", got)
				}
			})
		}
	}
}

// TestReclaim_MissedRecomputeIsMadeUpFor fails the directory read of the
// recompute in a pass that unlinks. The next compaction unlinks nothing and
// raises the epoch floor.
func TestReclaim_MissedRecomputeIsMadeUpFor(t *testing.T) {
	for _, p := range reclaimPaths {
		t.Run(p.name, func(t *testing.T) {
			barrier := newTestBarrier(t)
			fsys := &reclaimFS{FS: defaultFS()}
			db := openReplacedDB(t, t.TempDir(), WithFS(fsys), WithBarrier(barrier))
			defer func() { _ = db.Close() }()
			mustSave(t, db, replicaA, makeEntries(1, 10, 1))
			rotateTo(t, db, replacedShardID)
			if _, err := barrier.Rotate(context.Background()); err != nil {
				t.Fatalf("barrier.Rotate: %v", err)
			}
			mustSave(t, db, replicaB, makeEntries(1, 5, 1))
			mustRemoveTo(t, db, replicaA, 10)

			dir := db.getShard(replacedShardID).dir
			fsys.arm(dir, func(f *reclaimFS) {
				f.failReadDir = func(unlinked int) bool { return unlinked > 0 }
			})
			if err := p.run(db); err != nil {
				t.Fatalf("%s: %v", p.name, err)
			}
			if n, _ := fsys.counts(); n != 1 {
				t.Fatalf("the pass unlinked %d segments, want 1", n)
			}
			assertEpochFloor(t, db, 1)

			fsys.arm(dir, nil)
			mustCompactShard(t, db)
			if n, _ := fsys.counts(); n != 0 {
				t.Fatalf("the second pass unlinked %d segments, want none", n)
			}
			assertEpochFloor(t, db, 2)
			if db.getShard(replacedShardID).floorRecomputeOwed {
				t.Fatal("the recompute is still owed after it ran")
			}
		})
	}
}

func assertEpochFloor(t *testing.T, db *DB, want uint64) {
	t.Helper()
	got, err := db.MinLiveEpoch()
	if err != nil || got != want {
		t.Fatalf("MinLiveEpoch = %d, %v; want %d, nil", got, err, want)
	}
}

func mustCompactShard(t *testing.T, db *DB) {
	t.Helper()
	if err := db.Compact(replacedShardID, replicaB); err != nil {
		t.Fatalf("Compact: %v", err)
	}
}

// TestRemoveNodeData_FlushOnlyAfterUnlink fails every flush of the shard
// directory. A removal that unlinks no segment has nothing to make durable
// and leaves the store writable; one that unlinks a segment stops it.
func TestRemoveNodeData_FlushOnlyAfterUnlink(t *testing.T) {
	for _, tc := range []struct {
		name     string
		rotate   bool
		unlinked int
	}{
		{"shared segment", false, 0},
		{"own segment", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsys := &reclaimFS{FS: defaultFS()}
			db := openReplacedDB(t, t.TempDir(), WithFS(fsys))
			defer func() { _ = db.Close() }()
			mustSave(t, db, replicaA, makeEntries(1, 5, 1))
			if tc.rotate {
				rotateTo(t, db, replacedShardID)
			}
			mustSave(t, db, replicaB, makeEntries(1, 5, 1))

			fsys.arm(db.getShard(replacedShardID).dir, func(f *reclaimFS) {
				f.failFlush = func(int, int) bool { return true }
			})
			if err := db.RemoveNodeData(replacedShardID, replicaA); err != nil {
				t.Fatalf("RemoveNodeData: %v", err)
			}
			if n, flushes := fsys.counts(); n != tc.unlinked || flushes != tc.unlinked {
				t.Fatalf("unlinked %d segments with %d flushes, want %d and %d", n, flushes, tc.unlinked, tc.unlinked)
			}
			assertStopped(t, db, tc.unlinked > 0)
		})
	}
}

// TestOpen_PurgeWithoutUnlinkIssuesNoFlush reopens a store whose removed
// replica shares its segment with a live one. The purge at open unlinks
// nothing, so the only flush of the shard directory is the one for the new
// segment, and an open whose later flushes fail succeeds.
func TestOpen_PurgeWithoutUnlinkIssuesNoFlush(t *testing.T) {
	dir := t.TempDir()
	db := openReplacedDB(t, dir)
	mustSave(t, db, replicaA, makeEntries(1, 5, 1))
	mustSave(t, db, replicaB, makeEntries(1, 5, 1))
	if err := db.RemoveNodeData(replacedShardID, replicaA); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	shardDir := db.getShard(replacedShardID).dir
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fsys := &reclaimFS{FS: defaultFS()}
	fsys.arm(shardDir, func(f *reclaimFS) {
		f.failFlush = func(flush, _ int) bool { return flush > 1 }
	})
	db = openReplacedDB(t, dir, WithFS(fsys))
	defer func() { _ = db.Close() }()
	if n, flushes := fsys.counts(); n != 0 || flushes != 1 {
		t.Fatalf("the open unlinked %d segments with %d flushes, want 0 and 1", n, flushes)
	}
	assertNoEntries(t, db, replicaA)
	assertStopped(t, db, false)
}

// TestReclaim_PartialCollectionIsFlushed stops the collection at the second
// of two segments. The first one is gone, so the directory is flushed although
// the collection returned an error, and a failed flush stops the store.
func TestReclaim_PartialCollectionIsFlushed(t *testing.T) {
	for _, p := range reclaimPaths {
		for _, flushFails := range []bool{false, true} {
			name := p.name + "/flush works"
			if flushFails {
				name = p.name + "/flush fails"
			}
			t.Run(name, func(t *testing.T) {
				fsys := &reclaimFS{FS: defaultFS()}
				db := buildReclaimable(t, fsys, 2)
				shard := db.getShard(replacedShardID)
				var flushedAfterUnlink bool
				fsys.arm(shard.dir, func(f *reclaimFS) {
					f.failRemove = func(unlinked int) bool { return unlinked > 0 }
					f.failFlush = func(_, unlinked int) bool {
						flushedAfterUnlink = flushedAfterUnlink || unlinked > 0
						return flushFails && unlinked > 0
					}
				})
				err := p.run(db)
				if p.name == "Compact" {
					var del *CompactionDeleteError
					if !errors.As(err, &del) {
						t.Fatalf("Compact = %v, want a *CompactionDeleteError", err)
					}
				}
				if n, _ := fsys.counts(); n != 1 {
					t.Fatalf("the pass unlinked %d segments, want 1", n)
				}
				if !flushedAfterUnlink {
					t.Fatal("the unlink before the error was not flushed")
				}
				if shard.unlinkUnsynced != flushFails || !shard.floorRecomputeOwed {
					t.Fatalf("unlinkUnsynced %v, floorRecomputeOwed %v; want %v, true",
						shard.unlinkUnsynced, shard.floorRecomputeOwed, flushFails)
				}
				assertStopped(t, db, flushFails)
			})
		}
	}
}

// TestReclaim_FailedFirstRemoval stops the collection before it counts a
// deleted file. A removal that reported an error may have unlinked the file
// all the same, so the directory is flushed before the epoch floor rises and
// before the note of the replaced suffix goes. A collection that could not
// list the directory removed nothing and flushes nothing.
func TestReclaim_FailedFirstRemoval(t *testing.T) {
	always := func(int) bool { return true }
	for _, tc := range []struct {
		name              string
		set               func(f *reclaimFS)
		unlinked, flushes int
	}{
		{"file gone", func(f *reclaimFS) { f.afterRemove = func() error { return errReclaimFault } }, 1, 1},
		{"file left", func(f *reclaimFS) { f.failRemove = always }, 0, 1},
		{"directory not listed", func(f *reclaimFS) { f.failReadDir = always }, 0, 0},
	} {
		for _, p := range []reclaimPath{
			{"Compact", func(db *DB) error { return db.Compact(replacedShardID, replicaA) }},
			{"RemoveNodeData", func(db *DB) error { return db.RemoveNodeData(replacedShardID, replicaC) }},
		} {
			t.Run(tc.name+"/"+p.name, func(t *testing.T) {
				barrier := newTestBarrier(t)
				fsys := &reclaimFS{FS: defaultFS()}
				db := openReplacedDB(t, t.TempDir(), WithFS(fsys), WithBarrier(barrier))
				defer func() { _ = db.Close() }()

				// The older segment holds epoch 1 and entries 6-10 of
				// replicaA, which the active segment replaces at epoch 2.
				mustSave(t, db, replicaA, makeEntries(1, 10, 1))
				rotateTo(t, db, replacedShardID)
				if _, err := barrier.Rotate(context.Background()); err != nil {
					t.Fatalf("barrier.Rotate: %v", err)
				}
				mustSave(t, db, replicaA, makeEntries(6, 2, 2))
				mustSave(t, db, replicaB, makeEntries(1, 5, 1))
				mustSave(t, db, replicaC, makeEntries(1, 5, 1))
				mustRemoveTo(t, db, replicaA, 5)

				// Publishing the compaction floors flushes the same directory,
				// so it is done before the flushes are counted.
				shard := db.getShard(replacedShardID)
				shard.mu.Lock()
				err := shard.publishCompactionFloorsLocked()
				shard.mu.Unlock()
				if err != nil {
					t.Fatalf("publishCompactionFloorsLocked: %v", err)
				}

				fsys.arm(shard.dir, tc.set)
				err = p.run(db)
				if p.name == "Compact" && !errors.Is(err, errReclaimFault) {
					t.Fatalf("Compact = %v, want the injected failure", err)
				}
				if p.name != "Compact" && err != nil {
					t.Fatalf("%s: %v", p.name, err)
				}
				if n, flushes := fsys.counts(); n != tc.unlinked || flushes != tc.flushes {
					t.Fatalf("unlinked %d segments with %d flushes, want %d and %d",
						n, flushes, tc.unlinked, tc.flushes)
				}
				assertEpochFloor(t, db, 1)
				if notes := replacementNotes(db); len(notes) != 1 {
					t.Fatalf("notes after the failed pass = %+v, want one", notes)
				}
				assertStopped(t, db, false)

				// Only a file the first pass left is unlinked and flushed now.
				fsys.arm(shard.dir, nil)
				mustCompactShard(t, db)
				want := 1 - tc.unlinked
				if n, flushes := fsys.counts(); n != want || flushes != want {
					t.Fatalf("the second pass unlinked %d segments with %d flushes, want %d of each", n, flushes, want)
				}
				assertEpochFloor(t, db, 2)
				if notes := replacementNotes(db); len(notes) != 0 {
					t.Fatalf("notes after the second pass = %+v, want none", notes)
				}
			})
		}
	}
}

// TestReclaim_AbnormalUnlinkIsFlushedByNextPass ends the collection abnormally
// right after its only unlink. The next compaction unlinks nothing and still
// flushes the directory, before it raises the epoch floor.
func TestReclaim_AbnormalUnlinkIsFlushedByNextPass(t *testing.T) {
	for _, p := range reclaimPaths {
		t.Run(p.name, func(t *testing.T) {
			fsys := &reclaimFS{FS: defaultFS()}
			db := buildReclaimable(t, fsys, 1)
			dir := db.getShard(replacedShardID).dir
			fsys.arm(dir, func(f *reclaimFS) {
				f.afterRemove = func() error { panic("abnormal remove") }
			})
			runAbnormal(t, p.name, func() { _ = p.run(db) })
			if n, _ := fsys.counts(); n != 1 {
				t.Fatalf("the pass unlinked %d segments, want 1", n)
			}
			assertStopped(t, db, false)

			fsys.arm(dir, func(f *reclaimFS) {
				f.failFlush = func(int, int) bool { return true }
			})
			if err := db.Compact(replacedShardID, replicaB); !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("Compact = %v, want ErrDBPoisoned from the flush it owed", err)
			}
		})
	}
}

// TestCloseActiveSegment_SampleIsTheClosingSync checks what a close queues as
// fsync latency: the closing fdatasync alone, and nothing when the close
// failed before it.
func TestCloseActiveSegment_SampleIsTheClosingSync(t *testing.T) {
	const (
		syncTime = 20 * time.Millisecond
		slow     = 2 * time.Second
	)
	for _, tc := range []struct {
		name    string
		file    closeFaultFile
		wantErr bool
		samples int
	}{
		{"normal", closeFaultFile{syncDelay: syncTime}, false, 1},
		{"buffer write fails", closeFaultFile{writeErr: errReclaimFault}, true, 0},
		{"sync fails", closeFaultFile{syncDelay: syncTime, syncErr: errReclaimFault}, true, 1},
		{"slow write and truncate", closeFaultFile{syncDelay: syncTime, writeDelay: slow, truncateDel: slow}, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := openReplacedDB(t, t.TempDir())
			defer func() { _ = db.Close() }()
			mustSave(t, db, replicaA, makeEntries(1, 1, 1))

			shard := db.getShard(replacedShardID)
			shard.mu.Lock()
			defer shard.mu.Unlock()
			seg := shard.activeSegment
			// Bytes in the block buffer, so the close has something to write.
			if _, err := seg.Write([]byte{payloadTypeCompact, 0}); err != nil {
				t.Fatalf("segment.Write: %v", err)
			}
			file := tc.file
			file.File = seg.f
			seg.f = &file
			shard.pendingFsync = nil
			err := shard.closeActiveSegment(false)
			if (err != nil) != tc.wantErr {
				t.Fatalf("closeActiveSegment = %v, want an error: %v", err, tc.wantErr)
			}
			samples := slices.Clone(shard.pendingFsync)
			if len(samples) != tc.samples {
				t.Fatalf("samples %v, want %d", samples, tc.samples)
			}
			if tc.samples == 1 && (samples[0] < syncTime || samples[0] >= slow) {
				t.Fatalf("sample %v, want the sync's own time: at least %v and below %v", samples[0], syncTime, slow)
			}
		})
	}
}
