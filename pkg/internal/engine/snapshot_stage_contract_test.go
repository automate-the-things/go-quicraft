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
	"os"
	"path/filepath"
	"testing"
)

var (
	errStageOpenRefused   = errors.New("stage data file refused")
	errStageRemoveRefused = errors.New("stage removal refused")
)

// refuseStageOpen makes every open of a stage's data file fail for this test.
func refuseStageOpen(t *testing.T) {
	t.Helper()
	orig := saveStageOpenData
	t.Cleanup(func() { saveStageOpenData = orig })
	saveStageOpenData = func(string) (*os.File, error) { return nil, errStageOpenRefused }
}

// TestOpenSaveStage_DataCreateFailsRemovesStage: a stage whose data file
// cannot be created is removed again, and the caller gets the open error.
func TestOpenSaveStage_DataCreateFailsRemovesStage(t *testing.T) {
	refuseStageOpen(t)
	parent := filepath.Join(t.TempDir(), "replica")
	stageDir, f, cleanupErr, err := openSaveStage(parent)
	if !errors.Is(err, errStageOpenRefused) {
		t.Errorf("err = %v, want %v", err, errStageOpenRefused)
	}
	if cleanupErr != nil {
		t.Errorf("cleanupErr = %v, want nil", cleanupErr)
	}
	if stageDir != "" || f != nil {
		t.Errorf("stageDir = %q, file = %v, want neither", stageDir, f)
	}
	left, readErr := os.ReadDir(parent)
	if readErr != nil {
		t.Fatalf("ReadDir = %v", readErr)
	}
	if len(left) != 0 {
		t.Errorf("the failed open left %v in the stage parent", left)
	}
}

// TestOpenSaveStage_RemoveFailsReturnsBothErrors: when the stage of a failed
// open cannot be removed either, the caller gets both errors and the path of
// the directory left behind.
func TestOpenSaveStage_RemoveFailsReturnsBothErrors(t *testing.T) {
	refuseStageOpen(t)
	orig := saveStageRemoveAll
	t.Cleanup(func() { saveStageRemoveAll = orig })
	saveStageRemoveAll = func(string) error { return errStageRemoveRefused }

	parent := t.TempDir()
	stageDir, f, cleanupErr, err := openSaveStage(parent)
	if !errors.Is(err, errStageOpenRefused) {
		t.Errorf("err = %v, want %v", err, errStageOpenRefused)
	}
	if !errors.Is(cleanupErr, errStageRemoveRefused) {
		t.Errorf("cleanupErr = %v, want %v", cleanupErr, errStageRemoveRefused)
	}
	if f != nil {
		t.Errorf("file = %v, want nil", f)
	}
	if filepath.Dir(stageDir) != parent {
		t.Fatalf("stageDir = %q, want a directory in %q", stageDir, parent)
	}
	if _, statErr := os.Stat(stageDir); statErr != nil {
		t.Errorf("stageDir does not name the directory left behind: %v", statErr)
	}
}

// scriptedScratchFS answers the Remove calls from removeErrs in order, a nil
// entry or a call beyond the script removing the file for real, and counts
// the Close calls of the files it creates.
type scriptedScratchFS struct {
	osScratchFS
	removeErrs []error
	removes    int
	closes     int
}

func (fsys *scriptedScratchFS) CreateTemp(dir, pattern string) (SnapshotFile, error) {
	f, err := fsys.osScratchFS.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	return &closeCountingFile{SnapshotFile: f, closes: &fsys.closes}, nil
}

func (fsys *scriptedScratchFS) Remove(name string) error {
	call := fsys.removes
	fsys.removes++
	if call < len(fsys.removeErrs) && fsys.removeErrs[call] != nil {
		return fsys.removeErrs[call]
	}
	return fsys.osScratchFS.Remove(name)
}

type closeCountingFile struct {
	SnapshotFile
	closes *int
}

func (f *closeCountingFile) Close() error {
	*f.closes++
	return f.SnapshotFile.Close()
}

// TestCreateAnonymousScratch_RefusedUnlinkClosesHandle: a scratch file whose
// unlink fails is not handed out, and its handle is closed exactly once.
func TestCreateAnonymousScratch_RefusedUnlinkClosesHandle(t *testing.T) {
	fsys := &scriptedScratchFS{removeErrs: []error{errScratchRemove}}
	f, err := CreateAnonymousScratch(fsys, t.TempDir(), RecoverDecryptTempPattern)
	if f != nil {
		t.Error("a scratch file was returned although its unlink failed")
	}
	if !errors.Is(err, ErrScratchNotUnlinked) {
		t.Errorf("err = %v, want %v", err, ErrScratchNotUnlinked)
	}
	if fsys.closes != 1 {
		t.Errorf("the handle was closed %d times, want 1", fsys.closes)
	}
}

// TestCreateAnonymousScratch_NotExistIsSuccess: a name that is already gone is
// an unlinked name. On the first removal it makes the scratch usable; on the
// second one the call still fails, but nothing is left to count.
func TestCreateAnonymousScratch_NotExistIsSuccess(t *testing.T) {
	t.Run("first removal", func(t *testing.T) {
		fsys := &scriptedScratchFS{removeErrs: []error{os.ErrNotExist}}
		f, err := CreateAnonymousScratch(fsys, t.TempDir(), RecoverDecryptTempPattern)
		if err != nil || f == nil {
			t.Fatalf("CreateAnonymousScratch = %v, %v, want a file and nil", f, err)
		}
		if fsys.closes != 0 {
			t.Errorf("the returned handle was already closed")
		}
		if err := f.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
	})
	t.Run("second removal", func(t *testing.T) {
		before := StaleDecryptSweepFailures()
		fsys := &scriptedScratchFS{removeErrs: []error{errScratchRemove, os.ErrNotExist}}
		f, err := CreateAnonymousScratch(fsys, t.TempDir(), RecoverDecryptTempPattern)
		if f != nil {
			t.Error("a scratch file was returned although its unlink failed")
		}
		if !errors.Is(err, ErrScratchNotUnlinked) {
			t.Errorf("err = %v, want %v", err, ErrScratchNotUnlinked)
		}
		if fsys.removes != 2 {
			t.Errorf("Remove was called %d times, want 2", fsys.removes)
		}
		if after := StaleDecryptSweepFailures(); after != before {
			t.Errorf("StaleDecryptSweepFailures rose from %d to %d for a name that is gone", before, after)
		}
	})
}
