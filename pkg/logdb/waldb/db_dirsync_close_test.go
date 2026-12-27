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
