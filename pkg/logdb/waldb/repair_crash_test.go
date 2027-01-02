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
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

const (
	repairCrashBlockSize = 1024
	repairCrashMaxFile   = 64 * 1024
	repairCrashOrphans   = 3
)

// repairCrashFS is the crash file system as one process sees it: once power
// is cut (cut), every later call fails, because the process that was running
// the repair is gone with the power. It can also fail one file's Truncate,
// Sync, Close or Remove, to drive the repair's error paths. A failed Close is
// only that of a handle that cut the file and synced the cut. A failSync of a
// shard directory spares the sync that publishes the acknowledged mark
// (acked.go), which Repair issues before it removes anything: it fails the ones
// after it.
type repairCrashFS struct {
	*crashFS
	dead       atomic.Bool
	failTrunc  map[string]error
	failSync   map[string]error
	failClose  map[string]error
	failRemove map[string]error
	failStat   map[string]error
	// markDir is the directory an ACKED file was just renamed into and that
	// was not opened since.
	markDir string
}

func newRepairCrashFS(cfs *crashFS) *repairCrashFS {
	return &repairCrashFS{
		crashFS:    cfs,
		failTrunc:  make(map[string]error),
		failSync:   make(map[string]error),
		failClose:  make(map[string]error),
		failRemove: make(map[string]error),
		failStat:   make(map[string]error),
	}
}

// cut cuts the power: the image reverts to what was durable and this process
// makes no further call.
func (r *repairCrashFS) cut() {
	r.dead.Store(true)
	r.Crash()
}

// wrap gives f the failures set for name.
func (r *repairCrashFS) wrap(name string, f File) File {
	path := filepath.Clean(name)
	return &repairCrashFile{
		File:     f,
		fs:       r,
		truncErr: r.failTrunc[path],
		syncErr:  r.failSync[path],
		closeErr: r.failClose[path],
	}
}

func (r *repairCrashFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	if r.dead.Load() {
		return nil, errCrashedFS
	}
	f, err := r.crashFS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return r.wrap(name, f), nil
}

func (r *repairCrashFS) Open(name string) (File, error) {
	if r.dead.Load() {
		return nil, errCrashedFS
	}
	f, err := r.crashFS.Open(name)
	if err != nil {
		return nil, err
	}
	if filepath.Clean(name) == r.markDir {
		r.markDir = ""
		return &repairCrashFile{File: f, fs: r}, nil
	}
	return r.wrap(name, f), nil
}

func (r *repairCrashFS) MkdirAll(path string, perm fs.FileMode) error {
	if r.dead.Load() {
		return errCrashedFS
	}
	return r.crashFS.MkdirAll(path, perm)
}

func (r *repairCrashFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if r.dead.Load() {
		return nil, errCrashedFS
	}
	return r.crashFS.ReadDir(name)
}

func (r *repairCrashFS) Stat(name string) (fs.FileInfo, error) {
	if r.dead.Load() {
		return nil, errCrashedFS
	}
	if err := r.failStat[filepath.Clean(name)]; err != nil {
		return nil, err
	}
	return r.crashFS.Stat(name)
}

func (r *repairCrashFS) Remove(name string) error {
	if r.dead.Load() {
		return errCrashedFS
	}
	if err := r.failRemove[filepath.Clean(name)]; err != nil {
		return err
	}
	return r.crashFS.Remove(name)
}

func (r *repairCrashFS) Rename(oldpath, newpath string) error {
	if r.dead.Load() {
		return errCrashedFS
	}
	if err := r.crashFS.Rename(oldpath, newpath); err != nil {
		return err
	}
	if filepath.Base(newpath) == ackedFilename {
		r.markDir = filepath.Dir(filepath.Clean(newpath))
	}
	return nil
}

type repairCrashFile struct {
	File
	fs       *repairCrashFS
	truncErr error
	syncErr  error
	closeErr error
	// cut is set by a Truncate that worked, cutSynced by a Sync after it.
	cut       bool
	cutSynced bool
}

func (f *repairCrashFile) Truncate(size int64) error {
	if f.fs.dead.Load() {
		return errCrashedFS
	}
	if f.truncErr != nil {
		return f.truncErr
	}
	if err := f.File.Truncate(size); err != nil {
		return err
	}
	f.cut = true
	return nil
}

func (f *repairCrashFile) Sync() error {
	if f.fs.dead.Load() {
		return errCrashedFS
	}
	if f.syncErr != nil {
		return f.syncErr
	}
	if err := f.File.Sync(); err != nil {
		return err
	}
	f.cutSynced = f.cut
	return nil
}

func (f *repairCrashFile) Close() error {
	if err := f.File.Close(); err != nil {
		return err
	}
	if f.cutSynced {
		return f.closeErr
	}
	return nil
}

// loadIntoCrashFS copies the tree at root into a new crash file system with
// every byte and every directory entry durable, as a WAL closed on a real
// disk is.
func loadIntoCrashFS(t *testing.T, root string) *crashFS {
	t.Helper()
	cfs := newCrashFS(root)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		path = filepath.Clean(path)
		if d.IsDir() {
			cfs.nodes[path] = &crashNode{dir: true, entryDurable: true}
			return nil
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		cfs.nodes[path] = &crashNode{
			live:         append([]byte(nil), b...),
			durable:      append([]byte(nil), b...),
			entryDurable: true,
		}
		return nil
	})
	if err != nil {
		t.Fatalf("loading %s into the crash file system: %v", root, err)
	}
	return cfs
}

// repairCrashCase is a corrupt WAL with segments planted above the corrupt
// one, the authorized target, and what an uninterrupted repair leaves.
type repairCrashCase struct {
	dir      string
	target   RepairTarget
	shardDir string
	segPath  string
	original []byte
	orphans  []uint64
	// repaired is the named segment as an uninterrupted repair leaves it, and
	// kept the entries the WAL then returns.
	repaired []byte
	kept     []logdb.Entry
}

func newRepairCrashCase(t *testing.T) *repairCrashCase {
	t.Helper()
	dir, corrupt := corruptWALForRepair(t, repairCrashBlockSize)
	shardDir := walShardDirByIndex(dir, corrupt.ShardIndex)
	for i := range repairCrashOrphans {
		writeSegmentRecords(t, shardDir, corrupt.SegmentID+5+uint64(i), repairCrashBlockSize, 4, 100)
	}
	c := &repairCrashCase{
		dir: dir,
		target: RepairTarget{
			ShardIndex: corrupt.ShardIndex,
			SegmentID:  corrupt.SegmentID,
			TruncateAt: corrupt.CleanEnd,
		},
		shardDir: filepath.Clean(shardDir),
		segPath:  filepath.Clean(walSegmentPath(dir, corrupt.ShardIndex, corrupt.SegmentID)),
	}

	ref := loadIntoCrashFS(t, dir)
	c.original = append([]byte(nil), ref.nodes[c.segPath].durable...)
	res, err := Repair(dir, c.target, c.opts(ref)...)
	if err != nil {
		t.Fatalf("reference Repair: %v", err)
	}
	if len(res.SegmentsDeleted) < repairCrashOrphans {
		t.Fatalf("reference Repair deleted %v, want at least the %d planted segments",
			res.SegmentsDeleted, repairCrashOrphans)
	}
	c.orphans = res.SegmentsDeleted
	c.repaired = append([]byte(nil), ref.nodes[c.segPath].live...)
	if int64(len(c.repaired)) != c.target.TruncateAt {
		t.Fatalf("reference Repair left %d bytes, want the clean end %d", len(c.repaired), c.target.TruncateAt)
	}
	c.kept = c.entries(t, ref)

	// The kept entries are exactly a prefix of what writeMultiBlockSegment
	// wrote, cut below the damaged block.
	if len(c.kept) == 0 || len(c.kept) >= 15 {
		t.Fatalf("reference Repair kept %d entries, want a proper prefix of 15", len(c.kept))
	}
	for i, e := range c.kept {
		want := bytes.Repeat([]byte{byte(i + 1)}, 200)
		if e.Index != uint64(i+1) || !bytes.Equal(e.Cmd, want) {
			t.Fatalf("reference Repair kept entry %d = index %d, want the written entry %d", i, e.Index, i+1)
		}
	}
	return c
}

func (c *repairCrashCase) opts(fsys FS) []Option {
	return []Option{WithFS(fsys), WithBlockSize(repairCrashBlockSize), WithMaxFileSize(repairCrashMaxFile)}
}

func (c *repairCrashCase) orphanPath(id uint64) string {
	return filepath.Join(c.shardDir, segmentFilename(id))
}

// entries opens the WAL and returns every entry node (1, 1) holds.
func (c *repairCrashCase) entries(t *testing.T, fsys FS) []logdb.Entry {
	t.Helper()
	db, err := Open(c.dir, c.opts(fsys)...)
	if err != nil {
		t.Fatalf("Open after repair: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()
	first, length, err := db.EntryRange(1, 1)
	if err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	got, _, err := db.IterateEntries(nil, 0, 1, 1, first, first+length, 1<<30)
	if err != nil {
		t.Fatalf("IterateEntries: %v", err)
	}
	return got
}

// survivingOrphans lists the planted segments the image still holds.
func (c *repairCrashCase) survivingOrphans(cfs *crashFS) []uint64 {
	var out []uint64
	for _, id := range c.orphans {
		if _, ok := cfs.nodes[c.orphanPath(id)]; ok {
			out = append(out, id)
		}
	}
	return out
}

// checkNoReadmission fails when the post-crash image holds a named segment
// cut to a clean end below a segment above it: the next recovery would
// replay through both and readmit the records the repair destroyed.
func (c *repairCrashCase) checkNoReadmission(t *testing.T, cfs *crashFS) {
	t.Helper()
	seg := cfs.nodes[c.segPath]
	if seg == nil {
		t.Fatalf("the crash lost the named segment %s", c.segPath)
	}
	if !bytes.Equal(seg.live, c.original) && !bytes.Equal(seg.live, c.repaired) {
		t.Fatalf("after the crash the named segment is %d bytes, neither the original %d nor the repaired %d",
			len(seg.live), len(c.original), len(c.repaired))
	}
	if bytes.Equal(seg.live, c.repaired) {
		if left := c.survivingOrphans(cfs); len(left) > 0 {
			t.Fatalf("after the crash the named segment is cut while segments %v above it survive", left)
		}
	}
}

// finish re-runs the same repair, which finds either the same work or
// nothing to do, and checks the WAL then holds exactly the kept prefix.
func (c *repairCrashCase) finish(t *testing.T, cfs *crashFS) {
	t.Helper()
	if _, err := Repair(c.dir, c.target, c.opts(cfs)...); err != nil && !errors.Is(err, ErrRepairNoCorruption) {
		t.Fatalf("Repair after the crash: %v", err)
	}
	if left := c.survivingOrphans(cfs); len(left) > 0 {
		t.Fatalf("segments %v above the cut survive the finished repair", left)
	}
	if got := cfs.nodes[c.segPath].live; !bytes.Equal(got, c.repaired) {
		t.Fatalf("the finished repair left the named segment at %d bytes, want %d", len(got), len(c.repaired))
	}
	got := c.entries(t, cfs)
	if len(got) != len(c.kept) {
		t.Fatalf("after the crash and the finished repair the WAL holds %d entries, want the %d below the cut",
			len(got), len(c.kept))
	}
	for i := range got {
		if got[i].Index != c.kept[i].Index || got[i].Term != c.kept[i].Term || !bytes.Equal(got[i].Cmd, c.kept[i].Cmd) {
			t.Fatalf("entry %d after the crash = index %d, want index %d", i, got[i].Index, c.kept[i].Index)
		}
	}
}

// TestRepair_CrashPoints cuts the power at each point of a repair and checks
// that no crash state readmits records above the cut, that the same repair
// run again finishes the job, and that the WAL then holds exactly the prefix
// below the cut.
func TestRepair_CrashPoints(t *testing.T) {
	type point struct {
		name string
		at   func(c *repairCrashCase, op crashOp, path string) bool
		// after checks the post-crash image before the repair is re-run.
		after func(t *testing.T, c *repairCrashCase, cfs *crashFS)
		// persisted, when set, names the segments whose removal reached the
		// disk before the crash although the directory was never synced.
		persisted func(c *repairCrashCase) []uint64
	}
	// The acknowledged mark's own sync of the shard directory comes before the
	// removals, so the directory sync point waits for the first removal.
	var removing bool
	points := []point{
		{
			name: "after the segments above are deleted",
			at: func(c *repairCrashCase, op crashOp, path string) bool {
				return op == crashOpTruncate && path == c.segPath
			},
			after: func(t *testing.T, c *repairCrashCase, cfs *crashFS) {
				if left := c.survivingOrphans(cfs); len(left) > 0 {
					t.Fatalf("segments %v came back although their removal was made durable", left)
				}
				if !bytes.Equal(cfs.nodes[c.segPath].live, c.original) {
					t.Fatal("the named segment changed before it was cut")
				}
			},
		},
		{
			name: "after the truncation before its sync",
			at: func(c *repairCrashCase, op crashOp, path string) bool {
				return op == crashOpSync && path == c.segPath
			},
			after: func(t *testing.T, c *repairCrashCase, cfs *crashFS) {
				if !bytes.Equal(cfs.nodes[c.segPath].live, c.original) {
					t.Fatal("an unsynced truncation survived the crash")
				}
			},
		},
		{
			name: "at the shard directory sync after the removals",
			at: func(c *repairCrashCase, op crashOp, path string) bool {
				removing = removing || (op == crashOpRemove && path == c.orphanPath(c.orphans[len(c.orphans)-1]))
				return removing && op == crashOpDirSync && path == c.shardDir
			},
		},
	}
	for k := 1; k < repairCrashOrphans; k++ {
		// at is the index in c.orphans of the removal the crash interrupts;
		// the removals before it persist, the rest come back.
		at := func(c *repairCrashCase) int { return len(c.orphans) - repairCrashOrphans + k }
		points = append(points, point{
			name: "with some of the segments above deleted",
			at: func(c *repairCrashCase, op crashOp, path string) bool {
				return op == crashOpRemove && path == c.orphanPath(c.orphans[at(c)])
			},
			persisted: func(c *repairCrashCase) []uint64 { return c.orphans[:at(c)] },
			after: func(t *testing.T, c *repairCrashCase, cfs *crashFS) {
				want := c.orphans[at(c):]
				if left := c.survivingOrphans(cfs); !slices.Equal(left, want) {
					t.Fatalf("after the crash segments %v survive, want exactly %v", left, want)
				}
			},
		})
	}

	for _, p := range points {
		t.Run(p.name, func(t *testing.T) {
			c := newRepairCrashCase(t)
			cfs := loadIntoCrashFS(t, c.dir)
			rfs := newRepairCrashFS(cfs)
			var fired atomic.Bool
			cfs.setHook(func(op crashOp, path string) {
				if !fired.Load() && p.at(c, op, path) {
					fired.Store(true)
					if p.persisted != nil {
						cfs.mu.Lock()
						for _, id := range p.persisted(c) {
							delete(cfs.tombs, c.orphanPath(id))
						}
						cfs.mu.Unlock()
					}
					rfs.cut()
				}
			})
			_, err := Repair(c.dir, c.target, c.opts(rfs)...)
			cfs.setHook(nil)
			if !fired.Load() {
				t.Fatalf("the crash point was never reached (Repair = %v)", err)
			}
			if err == nil {
				t.Fatal("Repair reported success across a power cut")
			}
			c.checkNoReadmission(t, cfs)
			if p.after != nil {
				p.after(t, c, cfs)
			}
			c.finish(t, cfs)
		})
	}
}

// TestRepair_TruncationFailureReportsDeletedSegments verifies a repair whose
// truncation fails after the segments above were removed still names them,
// so the operator's record of what this node lost is complete.
func TestRepair_TruncationFailureReportsDeletedSegments(t *testing.T) {
	c := newRepairCrashCase(t)
	cfs := loadIntoCrashFS(t, c.dir)
	rfs := newRepairCrashFS(cfs)
	truncErr := errors.New("simulated EIO truncating the segment")
	rfs.failTrunc[c.segPath] = truncErr

	res, err := Repair(c.dir, c.target, c.opts(rfs)...)
	if !errors.Is(err, truncErr) {
		t.Fatalf("Repair = %v, want the injected truncation failure", err)
	}
	if !slices.Equal(res.SegmentsDeleted, c.orphans) {
		t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, c.orphans)
	}
	if left := c.survivingOrphans(cfs); len(left) > 0 {
		t.Fatalf("segments %v survive although the repair reported them deleted", left)
	}
	c.finish(t, cfs)
}

// TestRepair_SyncFailureAfterTheCutIsReported fails the sync of the named
// segment after it was cut: the repair reports that failure, and the same
// repair run again finds the work done and the WAL holds exactly the prefix
// below the cut.
func TestRepair_SyncFailureAfterTheCutIsReported(t *testing.T) {
	c := newRepairCrashCase(t)
	cfs := loadIntoCrashFS(t, c.dir)
	rfs := newRepairCrashFS(cfs)
	syncErr := errors.New("simulated EIO syncing the cut segment")
	rfs.failSync[c.segPath] = syncErr

	res, err := Repair(c.dir, c.target, c.opts(rfs)...)
	if !errors.Is(err, syncErr) {
		t.Fatalf("Repair = %v, want the injected sync failure", err)
	}
	if !slices.Equal(res.SegmentsDeleted, c.orphans) {
		t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, c.orphans)
	}
	if want := int64(len(c.original) - len(c.repaired)); res.BytesDiscarded != want {
		t.Fatalf("failed Repair reported %d bytes discarded, want the %d bytes it cut", res.BytesDiscarded, want)
	}
	delete(rfs.failSync, c.segPath)
	c.finish(t, cfs)
}

// TestRepair_CloseFailureAfterTheCutIsReported fails the close of the named
// segment after it was cut and synced: the repair reports that failure beside
// the exact number of bytes it cut and the segments it removed.
func TestRepair_CloseFailureAfterTheCutIsReported(t *testing.T) {
	c := newRepairCrashCase(t)
	cfs := loadIntoCrashFS(t, c.dir)
	rfs := newRepairCrashFS(cfs)
	closeErr := errors.New("simulated EIO closing the cut segment")
	rfs.failClose[c.segPath] = closeErr

	res, err := Repair(c.dir, c.target, c.opts(rfs)...)
	var recErr *RecoveryError
	if !errors.Is(err, closeErr) || !errors.As(err, &recErr) || recErr.SegmentID != c.target.SegmentID {
		t.Fatalf("Repair = %v, want a *RecoveryError for segment %d with the injected close failure",
			err, c.target.SegmentID)
	}
	if want := int64(len(c.original) - len(c.repaired)); res.BytesDiscarded != want {
		t.Fatalf("failed Repair reported %d bytes discarded, want the %d bytes it cut", res.BytesDiscarded, want)
	}
	if !slices.Equal(res.SegmentsDeleted, c.orphans) {
		t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, c.orphans)
	}
	c.finish(t, cfs)
}

// TestRepair_RerunSyncsTheDirectoryWithNoSegmentAbove covers a Repair whose
// directory fsync after the removals failed: the re-run finds no segment above
// and must still make those removals durable before its cut, or a crash brings
// them back above a cut segment.
func TestRepair_RerunSyncsTheDirectoryWithNoSegmentAbove(t *testing.T) {
	// firstRun leaves the segments above removed but their removal not
	// durable: the directory fsync after the removals fails.
	firstRun := func(t *testing.T) (*repairCrashCase, *crashFS, *repairCrashFS) {
		t.Helper()
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		injected := errors.New("simulated EIO on the directory fsync")
		rfs.failSync[c.shardDir] = injected
		if _, err := Repair(c.dir, c.target, c.opts(rfs)...); !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		delete(rfs.failSync, c.shardDir)
		return c, cfs, rfs
	}
	t.Run("a crash at its first directory sync", func(t *testing.T) {
		c, cfs, rfs := firstRun(t)
		var fired atomic.Bool
		cfs.setHook(func(op crashOp, path string) {
			if !fired.Load() && op == crashOpDirSync && path == c.shardDir {
				fired.Store(true)
				rfs.cut()
			}
		})
		_, err := Repair(c.dir, c.target, c.opts(rfs)...)
		cfs.setHook(nil)
		if !fired.Load() {
			t.Fatalf("the second Repair never synced the shard directory (Repair = %v)", err)
		}
		if err == nil {
			t.Fatal("Repair reported success across a power cut")
		}
		c.checkNoReadmission(t, cfs)
		c.finish(t, cfs)
	})
	t.Run("a finished run", func(t *testing.T) {
		c, cfs, rfs := firstRun(t)
		res, err := Repair(c.dir, c.target, c.opts(rfs)...)
		if err != nil {
			t.Fatalf("second Repair: %v", err)
		}
		if len(res.SegmentsDeleted) != 0 {
			t.Fatalf("second Repair deleted %v, want none: the first removed them all", res.SegmentsDeleted)
		}
		cfs.Crash()
		c.checkNoReadmission(t, cfs)
	})
}

// TestRecover_TornTailSyncsTheDirectoryBeforeTheCut covers recovery on open
// cutting a torn tail with no segment above it while removals of segments
// above are not yet durable: the directory fsync must come before the cut, so
// a power cut right after the cut is synced finds none of them back.
func TestRecover_TornTailSyncsTheDirectoryBeforeTheCut(t *testing.T) {
	const shardID = uint64(1)
	opts := func(fsys FS) []Option {
		return []Option{WithFS(fsys), WithBlockSize(crashBlockSize), WithMaxFileSize(repairCrashMaxFile)}
	}
	dir := t.TempDir()
	db, err := Open(dir, WithBlockSize(crashBlockSize), WithMaxFileSize(repairCrashMaxFile))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	writeMultiBlockSegment(t, db, shardID)
	shardDir := filepath.Clean(filepath.Dir(segmentPath(db, shardID, 0)))
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	segPath, _ := crashTearSegment(t, shardDir)
	segPath = filepath.Clean(segPath)
	tornID, ok := parseSegmentFilename(filepath.Base(segPath))
	if !ok {
		t.Fatalf("torn segment %s has no segment name", segPath)
	}
	removed := make([]string, 0, repairCrashOrphans)
	for i := range repairCrashOrphans {
		id := tornID + 5 + uint64(i)
		writeSegmentRecords(t, shardDir, id, crashBlockSize, 4, 100)
		removed = append(removed, filepath.Join(shardDir, segmentFilename(id)))
	}

	cfs := loadIntoCrashFS(t, dir)
	// The segments above are removed, but the directory is never synced.
	for _, p := range removed {
		if err := cfs.Remove(p); err != nil {
			t.Fatalf("removing %s: %v", p, err)
		}
	}
	rfs := newRepairCrashFS(cfs)

	// A failed directory fsync refuses the open with the tail uncut.
	before := append([]byte(nil), cfs.nodes[segPath].live...)
	injected := errors.New("simulated EIO on the directory fsync")
	rfs.failSync[shardDir] = injected
	db, err = Open(dir, opts(rfs)...)
	if err == nil {
		_ = db.Close()
	}
	// The error itself is the *DirSyncError, not one wrapped in another type.
	dirErr, ok := err.(*DirSyncError)
	if !ok || dirErr.Dir != shardDir || !errors.Is(err, injected) {
		t.Fatalf("Open = %v (%T), want a *DirSyncError for %s with the injected failure", err, err, shardDir)
	}
	if !bytes.Equal(cfs.nodes[segPath].live, before) {
		t.Fatal("the torn tail was cut although the directory fsync failed")
	}
	delete(rfs.failSync, shardDir)

	var synced, fired atomic.Bool
	cfs.setHook(func(op crashOp, path string) {
		if op == crashOpSync && path == segPath {
			synced.Store(true)
			return
		}
		if synced.Load() && !fired.Load() {
			fired.Store(true)
			rfs.cut()
		}
	})
	db, err = Open(dir, opts(rfs)...)
	cfs.setHook(nil)
	if err == nil {
		_ = db.Close()
	}
	if !fired.Load() {
		t.Fatalf("recovery never synced the cut segment (Open = %v)", err)
	}
	for _, p := range removed {
		if _, ok := cfs.nodes[p]; ok {
			t.Fatalf("removed segment %s is back after the crash", filepath.Base(p))
		}
	}
	db, err = Open(dir, opts(cfs)...)
	if err != nil {
		t.Fatalf("Open after the crash: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close after the crash: %v", err)
	}
}

// TestRepair_EmptiesASegmentItCannotRemove fails the removal of a segment
// above the cut while emptying it works: the repair succeeds, the segment is
// left empty, and none of its records come back on open.
func TestRepair_EmptiesASegmentItCannotRemove(t *testing.T) {
	c := newRepairCrashCase(t)
	cfs := loadIntoCrashFS(t, c.dir)
	rfs := newRepairCrashFS(cfs)
	stuck := c.orphans[len(c.orphans)-1]
	rfs.failRemove[c.orphanPath(stuck)] = errors.New("simulated EIO removing the segment")

	res, err := Repair(c.dir, c.target, c.opts(rfs)...)
	if err != nil {
		t.Fatalf("Repair with a segment it can only empty: %v", err)
	}
	if !slices.Equal(res.SegmentsDeleted, c.orphans) {
		t.Fatalf("Repair reported deleted segments %v, want %v", res.SegmentsDeleted, c.orphans)
	}
	node, ok := cfs.nodes[c.orphanPath(stuck)]
	if !ok {
		t.Fatalf("segment %d is gone although its removal failed: the test would prove nothing", stuck)
	}
	if len(node.live) != 0 {
		t.Fatalf("segment %d holds %d bytes after the repair, want it emptied", stuck, len(node.live))
	}
	got := c.entries(t, rfs)
	if len(got) != len(c.kept) {
		t.Fatalf("after the repair the WAL holds %d entries, want the %d below the cut", len(got), len(c.kept))
	}
	for i := range got {
		if got[i].Index != c.kept[i].Index || !bytes.Equal(got[i].Cmd, c.kept[i].Cmd) {
			t.Fatalf("entry %d after the repair = index %d, want index %d", i, got[i].Index, c.kept[i].Index)
		}
	}
}

// TestRepair_DiscardFailureReportsSegmentsRemovedSoFar verifies a discard
// that stops part way names exactly the segments it removed before it
// stopped, and a directory fsync failure names all of them.
func TestRepair_DiscardFailureReportsSegmentsRemovedSoFar(t *testing.T) {
	t.Run("a segment that can be neither removed nor emptied", func(t *testing.T) {
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		stuck := c.orphans[len(c.orphans)-1]
		injected := errors.New("simulated EIO on the stuck segment")
		rfs.failRemove[c.orphanPath(stuck)] = injected
		rfs.failTrunc[c.orphanPath(stuck)] = injected

		res, err := Repair(c.dir, c.target, c.opts(rfs)...)
		if !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		want := c.orphans[:len(c.orphans)-1]
		if !slices.Equal(res.SegmentsDeleted, want) {
			t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, want)
		}
		if !bytes.Equal(cfs.nodes[c.segPath].live, c.original) {
			t.Fatal("the named segment was cut although the discard failed")
		}
	})
	t.Run("a segment emptied before the failure", func(t *testing.T) {
		c := newRepairCrashCase(t)
		if len(c.orphans) < 2 {
			t.Fatalf("the case has %d orphans, want at least 2", len(c.orphans))
		}
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		emptied := c.orphans[0]
		rfs.failRemove[c.orphanPath(emptied)] = errors.New("simulated EIO removing the segment")
		stuck := c.orphans[len(c.orphans)-1]
		injected := errors.New("simulated EIO on the stuck segment")
		rfs.failRemove[c.orphanPath(stuck)] = injected
		rfs.failTrunc[c.orphanPath(stuck)] = injected

		res, err := Repair(c.dir, c.target, c.opts(rfs)...)
		if !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		if n, ok := cfs.nodes[c.orphanPath(emptied)]; !ok || len(n.live) != 0 {
			t.Fatalf("segment %d was not emptied: the test would prove nothing", emptied)
		}
		want := c.orphans[:len(c.orphans)-1]
		if !slices.Equal(res.SegmentsDeleted, want) {
			t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, want)
		}
	})
	t.Run("a segment emptied whose sync fails", func(t *testing.T) {
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		emptied := c.orphans[0]
		rfs.failRemove[c.orphanPath(emptied)] = errors.New("simulated EIO removing the segment")
		injected := errors.New("simulated EIO syncing the emptied segment")
		rfs.failSync[c.orphanPath(emptied)] = injected

		res, err := Repair(c.dir, c.target, c.opts(rfs)...)
		if !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		if n, ok := cfs.nodes[c.orphanPath(emptied)]; !ok || len(n.live) != 0 {
			t.Fatalf("segment %d was not emptied: the test would prove nothing", emptied)
		}
		if !slices.Equal(res.SegmentsDeleted, []uint64{emptied}) {
			t.Fatalf("failed Repair reported deleted segments %v, want [%d]", res.SegmentsDeleted, emptied)
		}
	})
	t.Run("a segment emptied whose close fails", func(t *testing.T) {
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		emptied := c.orphans[1]
		rfs.failRemove[c.orphanPath(emptied)] = errors.New("simulated EIO removing the segment")
		injected := errors.New("simulated EIO closing the emptied segment")
		rfs.failClose[c.orphanPath(emptied)] = injected

		res, err := Repair(c.dir, c.target, c.opts(rfs)...)
		if !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		if n, ok := cfs.nodes[c.orphanPath(emptied)]; !ok || len(n.live) != 0 {
			t.Fatalf("segment %d was not emptied: the test would prove nothing", emptied)
		}
		if want := c.orphans[:2]; !slices.Equal(res.SegmentsDeleted, want) {
			t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, want)
		}
		if res.BytesDiscarded != 0 || !bytes.Equal(cfs.nodes[c.segPath].live, c.original) {
			t.Fatalf("the named segment was cut (%d bytes reported) although the discard failed", res.BytesDiscarded)
		}
	})
	t.Run("removed segments that cannot be looked at", func(t *testing.T) {
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		stuck := c.orphans[len(c.orphans)-1]
		injected := errors.New("simulated EIO on the stuck segment")
		rfs.failRemove[c.orphanPath(stuck)] = injected
		rfs.failTrunc[c.orphanPath(stuck)] = injected
		want := c.orphans[:len(c.orphans)-1]
		for _, id := range want {
			rfs.failStat[c.orphanPath(id)] = errors.New("simulated EIO on stat")
		}

		res, err := Repair(c.dir, c.target, c.opts(rfs)...)
		if !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		if !slices.Equal(res.SegmentsDeleted, want) {
			t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, want)
		}
	})
	t.Run("the shard directory fsync", func(t *testing.T) {
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		injected := errors.New("simulated EIO on the directory fsync")
		rfs.failSync[c.shardDir] = injected

		res, err := Repair(c.dir, c.target, c.opts(rfs)...)
		if !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		if !slices.Equal(res.SegmentsDeleted, c.orphans) {
			t.Fatalf("failed Repair reported deleted segments %v, want %v", res.SegmentsDeleted, c.orphans)
		}
	})
}

// TestRepair_RepeatAfterDirectorySyncFailureIsDurable verifies that a repair
// run again after its directory fsync failed, which finds no segment left to
// remove, fsyncs the directory before it cuts the named segment.
func TestRepair_RepeatAfterDirectorySyncFailureIsDurable(t *testing.T) {
	// firstRepair runs the repair whose directory fsync fails once every
	// segment above the cut is unlinked.
	firstRepair := func(t *testing.T) (*repairCrashCase, *crashFS, *repairCrashFS, error) {
		t.Helper()
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		injected := errors.New("simulated EIO on the directory fsync")
		rfs.failSync[c.shardDir] = injected
		if _, err := Repair(c.dir, c.target, c.opts(rfs)...); !errors.Is(err, injected) {
			t.Fatalf("first Repair = %v, want the injected failure", err)
		}
		if left := c.survivingOrphans(cfs); len(left) > 0 {
			t.Fatalf("the first Repair left segments %v, want all of them unlinked", left)
		}
		return c, cfs, rfs, injected
	}
	t.Run("the repeated fsync succeeds", func(t *testing.T) {
		c, cfs, rfs, _ := firstRepair(t)
		delete(rfs.failSync, c.shardDir)
		if _, err := Repair(c.dir, c.target, c.opts(rfs)...); err != nil {
			t.Fatalf("second Repair: %v", err)
		}
		rfs.cut()
		if left := c.survivingOrphans(cfs); len(left) > 0 {
			t.Errorf("segments %v came back after a repair that reported success", left)
		}
		c.checkNoReadmission(t, cfs)
		c.finish(t, cfs)
	})
	t.Run("the repeated fsync fails", func(t *testing.T) {
		c, cfs, rfs, injected := firstRepair(t)
		if _, err := Repair(c.dir, c.target, c.opts(rfs)...); !errors.Is(err, injected) {
			t.Errorf("second Repair = %v, want the injected failure", err)
		}
		if !bytes.Equal(cfs.nodes[c.segPath].live, c.original) {
			t.Error("the named segment was cut although the directory fsync failed")
		}
		rfs.cut()
		c.checkNoReadmission(t, cfs)
		c.finish(t, cfs)
	})
}

// TestOpen_AfterRepairDirectorySyncFailureIsDurable verifies that opening a
// store whose last segment has a torn tail fsyncs the shard directory before
// it cuts that segment, so segments an earlier repair unlinked without a
// durable directory fsync cannot come back above the cut.
func TestOpen_AfterRepairDirectorySyncFailureIsDurable(t *testing.T) {
	// tornAfterRepair runs the repair whose directory fsync fails once every
	// segment above the cut is unlinked, then damages the named segment from
	// its clean end through its last byte: a torn tail to recovery.
	tornAfterRepair := func(t *testing.T) (*repairCrashCase, *crashFS, *repairCrashFS, error) {
		t.Helper()
		c := newRepairCrashCase(t)
		cfs := loadIntoCrashFS(t, c.dir)
		rfs := newRepairCrashFS(cfs)
		injected := errors.New("simulated EIO on the directory fsync")
		rfs.failSync[c.shardDir] = injected
		if _, err := Repair(c.dir, c.target, c.opts(rfs)...); !errors.Is(err, injected) {
			t.Fatalf("Repair = %v, want the injected failure", err)
		}
		if left := c.survivingOrphans(cfs); len(left) > 0 {
			t.Fatalf("the Repair left segments %v, want all of them unlinked", left)
		}
		torn := append([]byte(nil), c.original...)
		for i := c.target.TruncateAt; i < int64(len(torn)); i++ {
			torn[i] = 0xA5
		}
		c.original = torn
		seg := cfs.nodes[c.segPath]
		seg.live = append([]byte(nil), torn...)
		seg.durable = append([]byte(nil), torn...)
		return c, cfs, rfs, injected
	}
	t.Run("the directory fsync succeeds", func(t *testing.T) {
		c, cfs, rfs, _ := tornAfterRepair(t)
		delete(rfs.failSync, c.shardDir)
		// Cut the power at the first call after the cut segment's own fsync:
		// the cut is durable, and no later directory fsync has run.
		var synced, fired atomic.Bool
		cfs.setHook(func(op crashOp, path string) {
			switch {
			case fired.Load():
			case synced.Load():
				fired.Store(true)
				rfs.cut()
			case op == crashOpSync && path == c.segPath:
				synced.Store(true)
			}
		})
		db, err := Open(c.dir, c.opts(rfs)...)
		cfs.setHook(nil)
		if err == nil {
			_ = db.Close()
			t.Fatal("Open reported success across a power cut")
		}
		if !fired.Load() {
			t.Fatalf("the crash point was never reached (Open = %v)", err)
		}
		if !bytes.Equal(cfs.nodes[c.segPath].live, c.repaired) {
			t.Fatal("the crash lost the synced cut of the named segment")
		}
		if left := c.survivingOrphans(cfs); len(left) > 0 {
			t.Errorf("segments %v came back above the cut", left)
		}
		c.checkNoReadmission(t, cfs)
		c.finish(t, cfs)
	})
	t.Run("the directory fsync fails", func(t *testing.T) {
		c, cfs, rfs, injected := tornAfterRepair(t)
		db, err := Open(c.dir, c.opts(rfs)...)
		if err == nil {
			_ = db.Close()
		}
		if _, ok := err.(*DirSyncError); !ok || !errors.Is(err, injected) {
			t.Errorf("Open = %v (%T), want a *DirSyncError with the injected failure", err, err)
		}
		if !bytes.Equal(cfs.nodes[c.segPath].live, c.original) {
			t.Error("the named segment was cut although the directory fsync failed")
		}
		rfs.cut()
		c.checkNoReadmission(t, cfs)
		c.finish(t, cfs)
	})
}
