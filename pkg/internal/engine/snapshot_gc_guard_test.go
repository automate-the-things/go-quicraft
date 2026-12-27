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

package engine

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestGCSnapshotDirs_RefusesToDeleteTheRecordedDirectory pins the guard
// the save path has always had (now in publishStagedSave) and GC did not.
//
// GC selects victims by INDEX ORDER alone. Higher-indexed directories that are
// unusable — partial receives left by a crash, for instance — therefore push
// the directory LogDB actually records into the removal window, and deleting
// it leaves the durable record pointing at nothing while every surviving
// directory is a partial.
func TestGCSnapshotDirs_RefusesToDeleteTheRecordedDirectory(t *testing.T) {
	base := t.TempDir()
	const shardID, replicaID = 1, 1

	// Enough directories that GC wants to remove the lowest ones.
	var dirs []string
	for _, idx := range []uint64{4200, 5000, 6000, 7000} {
		d := snapshotSaveDir(base, shardID, replicaID, idx)
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
		dirs = append(dirs, d)
	}
	recorded := filepath.Clean(dirs[0]) // the LOWEST index — first to be culled

	if err := gcSnapshotDirs(base, shardID, replicaID, recorded); err != nil {
		t.Fatalf("gcSnapshotDirs: %v", err)
	}

	if _, err := os.Stat(recorded); err != nil {
		t.Fatalf("GC deleted the directory LogDB records (%s): the durable "+
			"snapshot record now points at nothing, and every surviving "+
			"directory here is a higher-indexed partial", recorded)
	}
}

// TestGCSnapshotDirs_RemoveFailureReturnsError pins that one directory GC
// cannot remove does not keep the others on disk: GC goes on with the next old
// directory and returns the error of every one it could not remove.
func TestGCSnapshotDirs_RemoveFailureReturnsError(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root bypasses file permissions")
	}
	base := t.TempDir()
	const shardID, replicaID = 1, 1

	mkdir := func(idx uint64) string {
		t.Helper()
		d := snapshotSaveDir(base, shardID, replicaID, idx)
		if err := os.MkdirAll(d, 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", d, err)
		}
		return d
	}
	// A file in a directory without write permission cannot be unlinked, so
	// removing that directory fails.
	mkLocked := func(idx uint64) string {
		t.Helper()
		d := mkdir(idx)
		if err := os.WriteFile(filepath.Join(d, "held"), []byte("x"), 0o600); err != nil {
			t.Fatalf("write into %s: %v", d, err)
		}
		t.Cleanup(func() {
			if err := os.Chmod(d, 0o750); err != nil {
				t.Errorf("restore the mode of %s: %v", d, err)
			}
		})
		if err := os.Chmod(d, 0o500); err != nil {
			t.Fatalf("chmod %s: %v", d, err)
		}
		return d
	}

	lockedOldest := mkLocked(1000)
	old := mkdir(2000)
	lockedLater := mkLocked(3000)
	recorded := mkdir(4000)
	kept := []string{recorded}
	for i := range uint64(maxSnapshotsRetained) {
		kept = append(kept, mkdir(5000+i))
	}

	err := gcSnapshotDirs(base, shardID, replicaID, filepath.Clean(recorded))
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("gcSnapshotDirs = %v, want an error matching fs.ErrPermission", err)
	}
	if _, statErr := os.Stat(old); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("old directory %s was not removed after an earlier removal failed (stat: %v)", old, statErr)
	}
	for _, d := range []string{lockedOldest, lockedLater} {
		if !strings.Contains(err.Error(), d) {
			t.Errorf("error %q does not name %s, which could not be removed", err, d)
		}
	}
	for _, d := range kept {
		if _, statErr := os.Stat(d); statErr != nil {
			t.Errorf("recorded or retained directory %s is gone: %v", d, statErr)
		}
	}
}
