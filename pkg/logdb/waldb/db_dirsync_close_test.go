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
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

var errDirClose = errors.New("simulated directory close failure")

// dirCloseExits are the ways the close of a directory ends in these tests.
var dirCloseExits = []struct {
	name     string
	abnormal bool
	end      func() error
}{
	{"error", false, func() error { return errDirClose }},
	{"panic", true, func() error { panic("abnormal directory close") }},
	{"Goexit", true, func() error {
		runtime.Goexit()
		return nil
	}},
}

// dirCloseFS ends the first close that follows a failed flush of a directory
// with end. The wrapped FS decides which flush fails.
type dirCloseFS struct {
	FS
	end func() error
	// atClose, when set, runs at that close, before end.
	atClose func()

	mu    sync.Mutex
	fired bool
}

func (f *dirCloseFS) Open(name string) (File, error) {
	file, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return &dirCloseFile{File: file, owner: f}, nil
}

func (f *dirCloseFS) closed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fired
}

// dirCloseFile is a handle that remembers whether its flush failed.
type dirCloseFile struct {
	File
	owner       *dirCloseFS
	flushFailed bool
}

func (d *dirCloseFile) Sync() error {
	err := d.File.Sync()
	d.flushFailed = err != nil
	return err
}

func (d *dirCloseFile) Close() error {
	err := d.File.Close()
	if !d.flushFailed {
		return err
	}
	d.owner.mu.Lock()
	first := !d.owner.fired
	d.owner.fired = true
	d.owner.mu.Unlock()
	if !first {
		return err
	}
	if d.owner.atClose != nil {
		d.owner.atClose()
	}
	return d.owner.end()
}

// TestReclaim_DirectoryCloseAfterFailedFlush fails the flush that follows an
// unlink and ends the close of the directory with an error, a panic and
// runtime.Goexit. The store is stopped before the close, the next write and
// the next compaction are refused, and the unlink stays unproven: the epoch
// floor does not move although every later flush works.
func TestReclaim_DirectoryCloseAfterFailedFlush(t *testing.T) {
	for _, p := range reclaimPaths {
		for _, exit := range dirCloseExits {
			t.Run(p.name+"/"+exit.name, func(t *testing.T) {
				barrier := newTestBarrier(t)
				flushFS := &reclaimFS{FS: defaultFS()}
				fsys := &dirCloseFS{FS: flushFS, end: exit.end}
				db := openReplacedDB(t, t.TempDir(), WithFS(fsys), WithBarrier(barrier))
				defer func() { _ = db.Close() }()
				mustSave(t, db, replicaA, makeEntries(1, 10, 1))
				rotateTo(t, db, replacedShardID)
				if _, err := barrier.Rotate(context.Background()); err != nil {
					t.Fatalf("barrier.Rotate: %v", err)
				}
				mustSave(t, db, replicaB, makeEntries(1, 5, 1))
				mustRemoveTo(t, db, replicaA, 10)

				var gateAtClose error
				fsys.atClose = func() { gateAtClose = db.writeGate() }
				shard := db.getShard(replacedShardID)
				flushFS.arm(shard.dir, failFlushAfterUnlink)
				returned := false
				runAbnormal(t, p.name, func() {
					_ = p.run(db)
					returned = true
				})
				if !fsys.closed() || returned == exit.abnormal {
					t.Fatalf("close reached: %v, %s returned: %v; want true, %v",
						fsys.closed(), p.name, returned, !exit.abnormal)
				}
				if n, _ := flushFS.counts(); n != 1 {
					t.Fatalf("the pass unlinked %d segments, want 1", n)
				}
				if !errors.Is(gateAtClose, ErrDBPoisoned) {
					t.Fatalf("write gate at the close = %v, want ErrDBPoisoned", gateAtClose)
				}
				assertStopped(t, db, true)

				flushFS.arm(shard.dir, nil)
				if err := db.Compact(replacedShardID, replicaB); !errors.Is(err, ErrDBPoisoned) {
					t.Fatalf("Compact after the failed flush = %v, want ErrDBPoisoned", err)
				}
				if _, flushes := flushFS.counts(); flushes != 0 {
					t.Fatalf("the refused compaction flushed the directory %d times, want 0", flushes)
				}
				assertEpochFloor(t, db, 1)
				if !shard.unlinkUnsynced {
					t.Fatal("the unlink counts as durable after a failed flush")
				}
			})
		}
	}
}

// TestShard_DirectoryCloseAfterFailedFlush does the same for the other flushes
// that stop the store: the two around the creation of a segment and the one of
// a rollback.
func TestShard_DirectoryCloseAfterFailedFlush(t *testing.T) {
	rotate := func(shard *walShard, _ *shardCheckpoint) error { return shard.rotateSegment() }
	shardDir := func(shard *walShard) string { return shard.dir }
	for _, tc := range []struct {
		name    string
		failDir func(shard *walShard) string
		// rotated rotates once, before the flush is made to fail.
		rotated bool
		run     func(shard *walShard, cp *shardCheckpoint) error
	}{
		{"new segment, WAL root", func(shard *walShard) string { return filepath.Dir(shard.dir) }, false, rotate},
		{"new segment, shard directory", shardDir, false, rotate},
		{"rollback", shardDir, true, rollbackShard},
	} {
		for _, exit := range dirCloseExits {
			t.Run(tc.name+"/"+exit.name, func(t *testing.T) {
				flushFS := &dirSyncFailFS{FS: defaultFS()}
				fsys := &dirCloseFS{FS: flushFS, end: exit.end}
				db := openReplacedDB(t, t.TempDir(), WithFS(fsys))
				defer func() { _ = db.Close() }()
				mustSave(t, db, replicaB, makeEntries(1, 5, 1))

				var gateAtClose error
				fsys.atClose = func() { gateAtClose = db.writeGate() }
				var stepErr, setupErr error
				returned := false
				runAbnormal(t, tc.name, func() {
					shard := db.getShard(replacedShardID)
					shard.mu.Lock()
					defer shard.mu.Unlock()
					if setupErr = shard.activeSegment.flushBlock(); setupErr != nil {
						return
					}
					cp := shardCheckpoint{
						fileOffset:  shard.activeSegment.fileOffset,
						blockOffset: shard.activeSegment.blockOffset,
						seg:         shard.activeSegment,
						segID:       shard.activeSegmentID,
						valid:       true,
					}
					if tc.rotated {
						if setupErr = shard.rotateSegment(); setupErr != nil {
							return
						}
					}
					flushFS.mu.Lock()
					flushFS.failDir, flushFS.syncErr = tc.failDir(shard), errReclaimFault
					flushFS.mu.Unlock()
					stepErr = tc.run(shard, &cp)
					returned = true
				})
				if setupErr != nil {
					t.Fatalf("setup: %v", setupErr)
				}
				if !fsys.closed() || returned == exit.abnormal {
					t.Fatalf("close reached: %v, step returned: %v; want true, %v",
						fsys.closed(), returned, !exit.abnormal)
				}
				if !errors.Is(gateAtClose, ErrDBPoisoned) {
					t.Fatalf("write gate at the close = %v, want ErrDBPoisoned", gateAtClose)
				}
				if returned {
					for _, want := range []error{ErrDBPoisoned, errReclaimFault, errDirClose} {
						if !errors.Is(stepErr, want) {
							t.Fatalf("step = %v, want %v in the chain", stepErr, want)
						}
					}
				}

				flushFS.mu.Lock()
				flushFS.failDir = ""
				flushFS.mu.Unlock()
				assertStopped(t, db, true)
			})
		}
	}
}

// TestPublish_DirectoryCloseAfterFailedFlush does the same for the flushes
// that make a renamed file durable: the retired-replica registry and the
// compaction floors.
func TestPublish_DirectoryCloseAfterFailedFlush(t *testing.T) {
	shardDir := func(db *DB) string { return db.getShard(replacedShardID).dir }
	compact := func(db *DB) error { return db.Compact(replacedShardID, replicaB) }
	remove := func(db *DB) error { return db.RemoveNodeData(replacedShardID, replicaA) }
	for _, tc := range []struct {
		name    string
		failDir func(db *DB) string
		run     func(db *DB) error
		wants   []error // what the call returns when the close reports an error
	}{
		{"registry", func(db *DB) string { return db.dir }, remove, []error{errReclaimFault, errDirClose}},
		{"floors, Compact", shardDir, compact, []error{ErrDBPoisoned, errReclaimFault, errDirClose}},
		// The reclaim is best-effort: the removal itself is durable by then.
		{"floors, RemoveNodeData", shardDir, remove, nil},
	} {
		for _, exit := range dirCloseExits {
			t.Run(tc.name+"/"+exit.name, func(t *testing.T) {
				flushFS := &reclaimFS{FS: defaultFS()}
				fsys := &dirCloseFS{FS: flushFS, end: exit.end}
				db := openReplacedDB(t, t.TempDir(), WithFS(fsys))
				defer func() { _ = db.Close() }()
				mustSave(t, db, replicaA, makeEntries(1, 10, 1))
				rotateTo(t, db, replacedShardID)
				mustSave(t, db, replicaB, makeEntries(1, 5, 1))
				mustRemoveTo(t, db, replicaA, 10)
				mustRemoveTo(t, db, replicaB, 2)

				var gateAtClose error
				fsys.atClose = func() { gateAtClose = db.writeGate() }
				flushFS.arm(tc.failDir(db), func(f *reclaimFS) {
					f.failFlush = func(int, int) bool { return true }
				})
				var stepErr error
				returned := false
				runAbnormal(t, tc.name, func() {
					stepErr = tc.run(db)
					returned = true
				})
				if !fsys.closed() || returned == exit.abnormal {
					t.Fatalf("close reached: %v, step returned: %v; want true, %v",
						fsys.closed(), returned, !exit.abnormal)
				}
				if !errors.Is(gateAtClose, ErrDBPoisoned) {
					t.Fatalf("write gate at the close = %v, want ErrDBPoisoned", gateAtClose)
				}
				if returned && tc.wants == nil && stepErr != nil {
					t.Fatalf("step = %v, want nil", stepErr)
				}
				for _, want := range tc.wants {
					if returned && !errors.Is(stepErr, want) {
						t.Fatalf("step = %v, want %v in the chain", stepErr, want)
					}
				}

				// Every later flush works, and nothing is written or unlinked.
				flushFS.arm(shardDir(db), nil)
				assertStopped(t, db, true)
				for name, run := range map[string]func(*DB) error{"Compact": compact, "RemoveNodeData": remove} {
					if err := run(db); !errors.Is(err, ErrDBPoisoned) {
						t.Fatalf("%s after the failed flush = %v, want ErrDBPoisoned", name, err)
					}
				}
				if n, flushes := flushFS.counts(); n != 0 || flushes != 0 {
					t.Fatalf("the refused calls unlinked %d segments with %d flushes, want none", n, flushes)
				}
				if _, err := defaultFS().Stat(segmentPath(db, replacedShardID, 0)); err != nil {
					t.Fatalf("the segment to reclaim is gone: %v", err)
				}
			})
		}
	}
}

// dirStep is a call on the handle of a directory that a flush makes.
type dirStep int

const (
	stepOpen dirStep = iota + 1
	stepFlush
	stepClose
)

// dirStepFS ends one call of the flush of one directory with end, once.
type dirStepFS struct {
	FS
	end func() error
	// atClose runs before the close of the directory that follows.
	atClose func()

	mu    sync.Mutex
	dir   string
	step  dirStep
	fired bool
	// unlinks is the number of files that must be removed from the directory
	// before the call ends.
	unlinks int
}

func (f *dirStepFS) arm(dir string, step dirStep, unlinks int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dir, f.step, f.unlinks, f.fired = dir, step, unlinks, false
}

func (f *dirStepFS) hasFired() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fired
}

// at ends the call when it is the armed one.
func (f *dirStepFS) at(dir string, step dirStep) error {
	f.mu.Lock()
	hit := dir == f.dir && step == f.step && f.unlinks <= 0 && !f.fired
	f.fired = f.fired || hit
	f.mu.Unlock()
	if !hit {
		return nil
	}
	return f.end()
}

func (f *dirStepFS) Open(name string) (File, error) {
	if err := f.at(name, stepOpen); err != nil {
		return nil, err
	}
	file, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return &dirStepFile{File: file, name: name, owner: f}, nil
}

func (f *dirStepFS) Remove(name string) error {
	err := f.FS.Remove(name)
	f.mu.Lock()
	defer f.mu.Unlock()
	if filepath.Dir(name) == f.dir {
		f.unlinks--
	}
	return err
}

type dirStepFile struct {
	File
	name  string
	owner *dirStepFS
}

func (d *dirStepFile) Sync() error {
	if err := d.owner.at(d.name, stepFlush); err != nil {
		return err
	}
	return d.File.Sync()
}

func (d *dirStepFile) Close() error {
	if d.owner.atClose != nil && d.owner.hasFired() {
		d.owner.atClose()
	}
	err := d.File.Close()
	if stepErr := d.owner.at(d.name, stepClose); stepErr != nil {
		return stepErr
	}
	return err
}

// openReclaimable opens a store with one closed segment that holds nothing but
// removed entries of replicaA, and a raised floor no file holds yet.
func openReclaimable(t *testing.T, dir string, opts ...Option) *DB {
	t.Helper()
	db := openReplacedDB(t, dir, opts...)
	t.Cleanup(func() { _ = db.Close() })
	mustSave(t, db, replicaA, makeEntries(1, 10, 1))
	rotateTo(t, db, replacedShardID)
	mustSave(t, db, replicaB, makeEntries(1, 5, 1))
	mustRemoveTo(t, db, replicaA, 10)
	return db
}

// TestDirectoryFlush_AbnormalEndStopsStore ends the flush of a directory by a
// panic and by runtime.Goexit. The kernel may have dropped the directory state
// with it, so the store is stopped before the directory is closed, and no
// later flush that works raises the epoch floor.
func TestDirectoryFlush_AbnormalEndStopsStore(t *testing.T) {
	shardDir := func(db *DB) string { return db.getShard(replacedShardID).dir }
	rootDir := func(db *DB) string { return db.dir }
	compact, remove := reclaimPaths[0].run, reclaimPaths[1].run
	for _, tc := range []struct {
		name    string
		dir     func(db *DB) string
		unlinks int
		run     func(db *DB) error
	}{
		{"collection, Compact", shardDir, 1, compact},
		{"collection, RemoveNodeData", shardDir, 1, remove},
		{"floors, Compact", shardDir, 0, compact},
		{"registry, RemoveNodeData", rootDir, 0, remove},
	} {
		for _, exit := range dirCloseExits[1:] {
			t.Run(tc.name+"/"+exit.name, func(t *testing.T) {
				barrier := newTestBarrier(t)
				fsys := &dirStepFS{FS: defaultFS(), end: exit.end}
				db := openReclaimable(t, t.TempDir(), WithFS(fsys), WithBarrier(barrier))
				var gateAtClose error
				fsys.atClose = func() {
					if gateAtClose == nil {
						gateAtClose = db.writeGate()
					}
				}
				floor, err := db.MinLiveEpoch()
				if err != nil {
					t.Fatalf("MinLiveEpoch: %v", err)
				}
				fsys.arm(tc.dir(db), stepFlush, tc.unlinks)
				returned := false
				runAbnormal(t, tc.name, func() {
					_ = tc.run(db)
					returned = true
				})
				if !fsys.hasFired() || returned {
					t.Fatalf("flush reached: %v, returned: %v; want true, false", fsys.hasFired(), returned)
				}
				if !errors.Is(gateAtClose, ErrDBPoisoned) {
					t.Errorf("write gate at the close = %v, want ErrDBPoisoned", gateAtClose)
				}
				assertStopped(t, db, true)
				if err := db.Compact(replacedShardID, replicaB); !errors.Is(err, ErrDBPoisoned) {
					t.Errorf("Compact after the flush = %v, want ErrDBPoisoned", err)
				}
				assertEpochFloor(t, db, floor)
				if tc.unlinks > 0 && !db.getShard(replacedShardID).unlinkUnsynced {
					t.Error("the unlink counts as durable")
				}
			})
		}
	}
}

// TestPublishRegistry_AbnormalEndStopsStore ends the open and the close of the
// directory by a panic and by runtime.Goexit after the rename has published a
// new registry. The set in memory lacks the retirement then, so the store is
// stopped while the registry is still locked: no writer that waits for the
// lock rewrites the file without it, and a reopened store has the retirement.
func TestPublishRegistry_AbnormalEndStopsStore(t *testing.T) {
	for _, call := range []struct {
		name string
		run  func(db *DB) error
	}{
		{"RemoveNodeData", func(db *DB) error { return db.RemoveNodeData(replacedShardID, replicaA) }},
		{"retireNodes", func(db *DB) error {
			return db.retireNodes([]logdb.NodeInfo{{ShardID: replacedShardID, ReplicaID: replicaA}})
		}},
	} {
		for _, at := range []struct {
			name string
			step dirStep
		}{{"open", stepOpen}, {"close", stepClose}} {
			for _, exit := range dirCloseExits[1:] {
				t.Run(call.name+"/"+at.name+"/"+exit.name, func(t *testing.T) {
					fsys := &dirStepFS{FS: defaultFS(), end: exit.end}
					dir := t.TempDir()
					db := openReclaimable(t, dir, WithFS(fsys))
					stops, unlocked := 0, false
					db.poisonHook = func(error) {
						stops++
						if db.retired.writeMu.TryLock() {
							db.retired.writeMu.Unlock()
							unlocked = true
						}
					}
					fsys.arm(db.dir, at.step, 0)
					returned := false
					runAbnormal(t, call.name, func() {
						_ = call.run(db)
						returned = true
					})
					if !fsys.hasFired() || returned {
						t.Fatalf("call reached: %v, returned: %v; want true, false", fsys.hasFired(), returned)
					}
					if stops == 0 || unlocked {
						t.Errorf("stops = %d, registry unlocked at the stop: %v; want a stop under the lock", stops, unlocked)
					}
					assertStopped(t, db, true)
					if err := db.RemoveNodeData(replacedShardID, replicaB); !errors.Is(err, ErrDBPoisoned) {
						t.Errorf("RemoveNodeData of another replica = %v, want ErrDBPoisoned", err)
					}
					runAbnormal(t, "Close", func() { _ = db.Close() })

					reopened := openReplacedDB(t, dir)
					defer func() { _ = reopened.Close() }()
					if removed, err := reopened.NodeRemoved(replacedShardID, replicaA); err != nil || !removed {
						t.Errorf("NodeRemoved after the reopen = %v, %v; want true, nil", removed, err)
					}
				})
			}
		}
	}
}
