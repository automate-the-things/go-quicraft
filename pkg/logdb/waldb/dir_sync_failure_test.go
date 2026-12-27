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
	"strings"
	"testing"
)

// TestOpen_TornTailDirSyncFailureRefusesTheOpen pins that the directory sync
// which makes a torn-tail repair durable is not dropped: when it fails, Open is
// refused before any segment is created, and a later Open on a healthy disk
// still recovers the acknowledged prefix.
func TestOpen_TornTailDirSyncFailureRefusesTheOpen(t *testing.T) {
	fx := writeSeqFixture(t)
	losePage(t, fx.segment, fx.batchAt+300)

	shardDir := filepath.Dir(fx.segment)
	injected := errors.New("injected shard directory sync failure")
	rec := &markerRecordingFS{FS: &dirSyncFailFS{
		FS:      defaultFS(),
		failDir: shardDir,
		syncErr: injected,
	}}
	db, err := Open(fx.dir, WithBlockSize(seqTestBlockSize), WithMaxFileSize(1024*1024), WithFS(rec))
	if err == nil {
		_ = db.Close()
		t.Fatal("Open succeeded although the directory sync of the torn-tail repair failed")
	}
	if !errors.Is(err, injected) {
		t.Fatalf("Open error = %v, want it to wrap the injected sync error", err)
	}
	var dse *DirSyncError
	if !errors.As(err, &dse) || dse.Dir != shardDir {
		t.Fatalf("Open error = %v, want a *DirSyncError for %s", err, shardDir)
	}
	// A later directory sync, in ensureActiveSegment, fails as well, so the
	// open would still be refused if the repair's error were dropped; no
	// segment being created proves the refusal came before that point.
	for _, op := range rec.recorded() {
		name, ok := strings.CutPrefix(op, "create ")
		if !ok {
			continue
		}
		if _, isSeg := parseSegmentFilename(name); isSeg {
			t.Fatalf("Open created segment %s after the repair's directory sync failed; ops: %v",
				name, rec.recorded())
		}
	}

	db, err = Open(fx.dir, WithBlockSize(seqTestBlockSize), WithMaxFileSize(1024*1024))
	if err != nil {
		t.Fatalf("Open on a healthy disk: %v", err)
	}
	defer db.Close()
	st, _, err := db.ReadState(1, 1)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if st.Term != 9 || st.Vote != 4 {
		t.Fatalf("recovered state = %+v, want Term 9 Vote 4", st)
	}
	entries, err := db.GetEntries(1, 1, 1, 9, 1<<20)
	if err != nil {
		t.Fatalf("GetEntries: %v", err)
	}
	if len(entries) != 8 {
		t.Fatalf("recovered %d of the 8 acknowledged entries", len(entries))
	}
}

// markerRenameSyncFailFS fails the directory syncs of dstDir, but only once
// the format marker has been renamed into it: a failure armed from the start
// would fire earlier, in createWALRoot.
type markerRenameSyncFailFS struct {
	*dirSyncFailFS
	dstDir string
}

func (f *markerRenameSyncFailFS) Rename(oldpath, newpath string) error {
	if err := f.dirSyncFailFS.Rename(oldpath, newpath); err != nil {
		return err
	}
	if newpath == filepath.Join(f.dstDir, walFormatFilename) {
		f.mu.Lock()
		f.failDir = f.dstDir
		f.mu.Unlock()
	}
	return nil
}

// TestReencrypt_DestDirSyncFailureAfterTheMarkerRename pins that a failed sync
// of the destination directory after the format marker was published is
// reported by the re-encryption as open-dest, that the marker stays, and that
// a second run refuses the now non-empty destination without touching it.
func TestReencrypt_DestDirSyncFailureAfterTheMarkerRename(t *testing.T) {
	srcDir := t.TempDir()
	writePlainWAL(t, srcDir, 3, 1, 6)
	dstDir := filepath.Join(t.TempDir(), "dst")

	injected := errors.New("injected destination directory sync failure")
	wrapper := &markerRenameSyncFailFS{
		dirSyncFailFS: &dirSyncFailFS{FS: defaultFS(), syncErr: injected},
		dstDir:        dstDir,
	}
	count, err := Reencrypt(srcDir, nil, dstDir, nil, nil, WithFS(wrapper))
	if count != 0 {
		t.Fatalf("count = %d, want 0", count)
	}
	var re *ReencryptError
	if !errors.As(err, &re) || re.Op != "open-dest" {
		t.Fatalf("Reencrypt error = %v, want a *ReencryptError with Op open-dest", err)
	}
	if !errors.Is(err, injected) {
		t.Fatalf("Reencrypt error = %v, want it to wrap the injected sync error", err)
	}
	var dse *DirSyncError
	if !errors.As(err, &dse) || dse.Dir != dstDir {
		t.Fatalf("Reencrypt error = %v, want a *DirSyncError for %s", err, dstDir)
	}

	_, present, err := readWALFormat(defaultFS(), dstDir)
	if err != nil {
		t.Fatalf("readWALFormat: %v", err)
	}
	if !present {
		t.Fatal("the format marker renamed into the destination is gone")
	}
	if n := countSegmentFiles(t, dstDir); n != 0 {
		t.Fatalf("destination holds %d segment files, want 0", n)
	}

	before := treeImage(t, dstDir)
	_, err = Reencrypt(srcDir, nil, dstDir, nil, nil)
	requireDestNotEmpty(t, err)
	requireSameTree(t, dstDir, before)

	src, err := Open(srcDir)
	if err != nil {
		t.Fatalf("Open source: %v", err)
	}
	defer src.Close()
	first, length, err := src.EntryRange(3, 1)
	if err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	if first != 1 || length != 6 {
		t.Fatalf("source EntryRange = (%d, %d), want (1, 6)", first, length)
	}
}
