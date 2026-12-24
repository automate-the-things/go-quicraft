package quicraft

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
)

// stateFileFaultFS fails one step of the temp -> fsync -> rename -> directory
// fsync sequence of the removal intent files, and its removal, when armed.
type stateFileFaultFS struct {
	osSnapshotFS
	failTempSync bool
	failRename   bool
	failRemove   bool
	failDirSync  string
}

var errInjectedStateFile = errors.New("injected state file failure")

type syncFailFile struct{ snapshotFile }

func (syncFailFile) Sync() error { return errInjectedStateFile }

func (f *stateFileFaultFS) CreateTemp(dir, pattern string) (snapshotFile, error) {
	file, err := f.osSnapshotFS.CreateTemp(dir, pattern)
	if err != nil || !f.failTempSync {
		return file, err
	}
	return syncFailFile{file}, nil
}

func (f *stateFileFaultFS) Rename(oldpath, newpath string) error {
	if f.failRename {
		return errInjectedStateFile
	}
	return f.osSnapshotFS.Rename(oldpath, newpath)
}

func (f *stateFileFaultFS) Remove(name string) error {
	if f.failRemove {
		return errInjectedStateFile
	}
	return f.osSnapshotFS.Remove(name)
}

func (f *stateFileFaultFS) Open(name string) (snapshotFile, error) {
	if f.failDirSync != "" && filepath.Clean(name) == filepath.Clean(f.failDirSync) {
		return nil, errInjectedStateFile
	}
	return f.osSnapshotFS.Open(name)
}

// newStateFileHost returns a Host with only the NodeHostDir and snapshot
// filesystem the removal intent files use, and a valid snapshot directory
// for an intent of the shard and replica given.
func newStateFileHost(t *testing.T, fsys snapshotFS, shardID, replicaID uint64) (*Host, string) {
	t.Helper()
	cfg := config.HostConfig{NodeHostDir: t.TempDir()}
	h := &Host{cfg: cfg, fsys: fsys}
	dataDir := t.TempDir()
	snapDir := engine.ReplicaSnapshotDir(shardSnapshotBaseDir("", dataDir, shardID), shardID, replicaID)
	return h, snapDir
}

// tempEntries lists the files the intent writer left in the intent
// directory under a temp name.
func tempEntries(t *testing.T, nodeHostDir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(nodeHostDir, removeDataIntentDir))
	if err != nil {
		t.Fatalf("read intent directory: %v", err)
	}
	var tmps []string
	for _, e := range entries {
		if len(e.Name()) > 0 && e.Name()[0] == '.' {
			tmps = append(tmps, e.Name())
		}
	}
	return tmps
}

// TestStateFile_RemoveDataIntentWriteFailures: a failed sync of the temp
// file, a failed rename and a failed directory sync each return the error,
// and the intent recorded before stays readable: an earlier intent is not
// replaced by a partial one, and none is published when none was recorded.
func TestStateFile_RemoveDataIntentWriteFailures(t *testing.T) {
	const shardID, replicaID = 7, 3
	cases := []struct {
		name string
		arm  func(f *stateFileFaultFS, nodeHostDir string)
		// published reports that the failure comes after the rename, so the
		// new intent is the one readable.
		published bool
	}{
		{"temp sync", func(f *stateFileFaultFS, _ string) { f.failTempSync = true }, false},
		{"rename", func(f *stateFileFaultFS, _ string) { f.failRename = true }, false},
		{"directory sync", func(f *stateFileFaultFS, d string) {
			f.failDirSync = filepath.Join(d, removeDataIntentDir)
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, earlier := range []bool{false, true} {
				fsys := &stateFileFaultFS{}
				h, snapDir := newStateFileHost(t, fsys, shardID, replicaID)
				if earlier {
					if err := h.writeRemoveDataIntent(shardID, replicaID, snapDir); err != nil {
						t.Fatalf("earlier intent: %v", err)
					}
				}
				tc.arm(fsys, h.cfg.NodeHostDir)
				err := h.writeRemoveDataIntent(shardID, replicaID, snapDir)
				if !errors.Is(err, errInjectedStateFile) {
					t.Fatalf("earlier=%v: writeRemoveDataIntent err = %v, want %v", earlier, err, errInjectedStateFile)
				}
				*fsys = stateFileFaultFS{}
				got, pending, readErr := h.readRemoveDataIntent(shardID, replicaID)
				if readErr != nil {
					t.Fatalf("earlier=%v: the intent is not readable after the failure: %v", earlier, readErr)
				}
				wantPending := earlier || tc.published
				if pending != wantPending || (pending && got != snapDir) {
					t.Fatalf("earlier=%v: intent = %q pending %v, want pending %v naming %q",
						earlier, got, pending, wantPending, snapDir)
				}
				if tmps := tempEntries(t, h.cfg.NodeHostDir); len(tmps) != 0 {
					t.Fatalf("earlier=%v: the failed write left temp files %v", earlier, tmps)
				}
			}
		})
	}
}

// TestStateFile_ClearRemoveDataIntentFailures: a failed removal of the intent
// returns the error and leaves the intent readable; a failed sync of its
// directory returns the error.
func TestStateFile_ClearRemoveDataIntentFailures(t *testing.T) {
	const shardID, replicaID = 7, 3
	t.Run("remove", func(t *testing.T) {
		fsys := &stateFileFaultFS{}
		h, snapDir := newStateFileHost(t, fsys, shardID, replicaID)
		if err := h.writeRemoveDataIntent(shardID, replicaID, snapDir); err != nil {
			t.Fatalf("writeRemoveDataIntent: %v", err)
		}
		fsys.failRemove = true
		if err := h.clearRemoveDataIntent(shardID, replicaID); !errors.Is(err, errInjectedStateFile) {
			t.Fatalf("clearRemoveDataIntent err = %v, want %v", err, errInjectedStateFile)
		}
		fsys.failRemove = false
		got, pending, err := h.readRemoveDataIntent(shardID, replicaID)
		if err != nil || !pending || got != snapDir {
			t.Fatalf("after the failed clear: intent %q pending %v err %v, want %q pending",
				got, pending, err, snapDir)
		}
	})
	t.Run("directory sync", func(t *testing.T) {
		fsys := &stateFileFaultFS{}
		h, snapDir := newStateFileHost(t, fsys, shardID, replicaID)
		if err := h.writeRemoveDataIntent(shardID, replicaID, snapDir); err != nil {
			t.Fatalf("writeRemoveDataIntent: %v", err)
		}
		fsys.failDirSync = filepath.Join(h.cfg.NodeHostDir, removeDataIntentDir)
		if err := h.clearRemoveDataIntent(shardID, replicaID); !errors.Is(err, errInjectedStateFile) {
			t.Fatalf("clearRemoveDataIntent err = %v, want %v", err, errInjectedStateFile)
		}
		fsys.failDirSync = ""
		if _, _, err := h.readRemoveDataIntent(shardID, replicaID); err != nil {
			t.Fatalf("after the failed directory sync the intent state is not readable: %v", err)
		}
	})
}
