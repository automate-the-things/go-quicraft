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

package fsutil

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"
)

// TestSyncDirChainWith_WalksToEveryRoot is the regression test for
// SyncDirChainWith silently degrading to a LEAF-ONLY fsync.
//
// Deciding containment with a string prefix over leaf+sep and stopAt+sep
// breaks for exactly the two values DeepestExistingAncestor returns when
// nothing above the leaf pre-exists: stopAt "/" builds the prefix "//" and
// stopAt "." builds "./", and neither prefixes a CLEANED leaf. Both fell
// through to syncing the leaf alone, skipping every ancestor os.MkdirAll had
// just created — so a crash could roll back the directory entries of the tree
// a snapshot or WAL segment had just been fsynced into.
//
// The `stopAt == ""` test also has to run BEFORE Clean, because
// filepath.Clean("") is ".", which is a legitimate stop point (the working
// directory) rather than "no stop point at all".
func TestSyncDirChainWith_WalksToEveryRoot(t *testing.T) {
	cases := []struct {
		name   string
		leaf   string
		stopAt string
		want   []string
	}{
		{"absolute filesystem root", "/a/b/c", "/", []string{"/a/b/c", "/a/b", "/a", "/"}},
		{"relative working directory", "a/b/c", ".", []string{"a/b/c", "a/b", "a", "."}},
		{"empty stopAt means no stop point: leaf only", "/a/b/c", "", []string{"/a/b/c"}},
		{"stopAt equal to leaf syncs just it", "/a/b/c", "/a/b/c", []string{"/a/b/c"}},
		{"ordinary nested stop point", "/a/b/c", "/a", []string{"/a/b/c", "/a/b", "/a"}},
		{"leaf not under stopAt: leaf only", "/a/b", "/x", []string{"/a/b"}},
		{"sibling prefix must not count as containment", "/ab/c", "/a", []string{"/ab/c"}},
		{"uncleaned inputs are normalised", "/a//b/c/", "/a/", []string{"/a/b/c", "/a/b", "/a"}},
		{"relative leaf with absolute stopAt is not comparable: leaf only", "a/b", "/x", []string{"a/b"}},
		{"relative chain under a relative stop point", "data/shard-1/replica-1", "data",
			[]string{"data/shard-1/replica-1", "data/shard-1", "data"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leaf := filepath.FromSlash(tc.leaf)
			stopAt := filepath.FromSlash(tc.stopAt)
			var synced []string
			err := SyncDirChainWith(func(dir string) error {
				synced = append(synced, filepath.ToSlash(dir))
				return nil
			}, leaf, stopAt)
			if err != nil {
				t.Fatalf("SyncDirChainWith returned %v", err)
			}
			if !reflect.DeepEqual(synced, tc.want) {
				t.Fatalf("synced %v, want %v: every directory MkdirAll may have "+
					"created needs its own fsync or its parent's entry is not durable",
					synced, tc.want)
			}
		})
	}
}

// TestSyncDirChainWith_PropagatesError verifies the walk stops at the first
// failing directory and returns its error rather than continuing up the chain.
func TestSyncDirChainWith_PropagatesError(t *testing.T) {
	boom := errors.New("fsync failed")
	var synced []string
	err := SyncDirChainWith(func(dir string) error {
		synced = append(synced, dir)
		if dir == "/a/b" {
			return boom
		}
		return nil
	}, "/a/b/c", "/")
	if !errors.Is(err, boom) {
		t.Fatalf("expected the syncDir error to propagate, got %v", err)
	}
	if want := []string{"/a/b/c", "/a/b"}; !reflect.DeepEqual(synced, want) {
		t.Fatalf("synced %v, want %v: the walk must stop at the first failure", synced, want)
	}
}

// fakeInfo is the minimal fs.FileInfo a stat seam returns for a present path.
type fakeInfo struct{ name string }

func (i fakeInfo) Name() string       { return i.name }
func (i fakeInfo) Size() int64        { return 0 }
func (i fakeInfo) Mode() fs.FileMode  { return fs.ModeDir | 0o750 }
func (i fakeInfo) ModTime() time.Time { return time.Time{} }
func (i fakeInfo) IsDir() bool        { return true }
func (i fakeInfo) Sys() any           { return nil }

// statOver returns a stat seam answering present for the listed paths, the
// given error for paths in errs, and fs.ErrNotExist for everything else.
func statOver(present []string, errs map[string]error) func(string) (fs.FileInfo, error) {
	set := make(map[string]bool, len(present))
	for _, p := range present {
		set[p] = true
	}
	return func(name string) (fs.FileInfo, error) {
		if err, ok := errs[name]; ok {
			return nil, err
		}
		if set[name] {
			return fakeInfo{name: filepath.Base(name)}, nil
		}
		return nil, fs.ErrNotExist
	}
}

// TestDeepestExistingAncestorWith covers the walk that chooses the stopAt for
// the chain sync following a MkdirAll.
//
// A stat error other than fs.ErrNotExist leaves the level's existence unknown
// and the walk continues upward. That makes the chain sync cover MORE
// directories, never fewer: fsyncing a directory that did exist costs one
// fsync, while skipping one that MkdirAll created loses its dirent on a crash.
func TestDeepestExistingAncestorWith(t *testing.T) {
	cases := []struct {
		name    string
		present []string
		errs    map[string]error
		path    string
		want    string
	}{
		{"path exists", []string{"/a", "/a/b", "/a/b/c"}, nil, "/a/b/c", "/a/b/c"},
		{"walks to deepest present ancestor", []string{"/a"}, nil, "/a/b/c", "/a"},
		{"nothing present stops at root", nil, nil, "/a/b/c", "/"},
		{"relative tree stops at the working directory", nil, nil, "a/b", "."},
		{"unknown existence keeps walking", []string{"/a"},
			map[string]error{"/a/b": fs.ErrPermission}, "/a/b/c", "/a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			present := make([]string, len(tc.present))
			for i, p := range tc.present {
				present[i] = filepath.FromSlash(p)
			}
			errs := make(map[string]error, len(tc.errs))
			for p, err := range tc.errs {
				errs[filepath.FromSlash(p)] = err
			}
			got := DeepestExistingAncestorWith(statOver(present, errs), filepath.FromSlash(tc.path))
			if want := filepath.FromSlash(tc.want); got != want {
				t.Fatalf("DeepestExistingAncestorWith(%q) = %q, want %q", tc.path, got, want)
			}
		})
	}
}

// recordingDir is a directory handle that records which flush it received.
type recordingDir struct {
	log      *[]string
	syncErr  error
	closeErr error
}

func (d *recordingDir) Sync() error  { *d.log = append(*d.log, "sync"); return d.syncErr }
func (d *recordingDir) Close() error { *d.log = append(*d.log, "close"); return d.closeErr }

// metadataDir is a handle whose Sync omits metadata and which therefore
// exposes SyncMetadata, as waldb's Linux file does.
type metadataDir struct{ recordingDir }

func (d *metadataDir) SyncMetadata() error {
	*d.log = append(*d.log, "syncmeta")
	return d.syncErr
}

// TestSyncDirWith covers the open/flush/close sequence shared by every
// directory fsync.
func TestSyncDirWith(t *testing.T) {
	errSync := errors.New("sync failed")
	errClose := errors.New("close failed")
	errOpen := errors.New("open failed")

	t.Run("plain handle uses Sync then Close", func(t *testing.T) {
		var log []string
		err := SyncDirWith(func(string) (*recordingDir, error) {
			return &recordingDir{log: &log}, nil
		}, "/d")
		if err != nil {
			t.Fatalf("SyncDirWith: %v", err)
		}
		if want := []string{"sync", "close"}; !reflect.DeepEqual(log, want) {
			t.Fatalf("calls %v, want %v", log, want)
		}
	})

	t.Run("metadata-omitting handle uses SyncMetadata, never Sync", func(t *testing.T) {
		var log []string
		err := SyncDirWith(func(string) (*metadataDir, error) {
			return &metadataDir{recordingDir{log: &log}}, nil
		}, "/d")
		if err != nil {
			t.Fatalf("SyncDirWith: %v", err)
		}
		if want := []string{"syncmeta", "close"}; !reflect.DeepEqual(log, want) {
			t.Fatalf("calls %v, want %v: a directory's dirents are metadata, "+
				"so a data-only Sync does not make them durable", log, want)
		}
	})

	t.Run("sync and close errors are both reported and the handle is closed", func(t *testing.T) {
		var log []string
		err := SyncDirWith(func(string) (*recordingDir, error) {
			return &recordingDir{log: &log, syncErr: errSync, closeErr: errClose}, nil
		}, "/d")
		if !errors.Is(err, errSync) || !errors.Is(err, errClose) {
			t.Fatalf("got %v, want the sync error and the close error", err)
		}
		if want := []string{"sync", "close"}; !reflect.DeepEqual(log, want) {
			t.Fatalf("calls %v, want %v", log, want)
		}
	})

	t.Run("sync error alone is returned unwrapped", func(t *testing.T) {
		var log []string
		err := SyncDirWith(func(string) (*recordingDir, error) {
			return &recordingDir{log: &log, syncErr: errSync}, nil
		}, "/d")
		if err != errSync { //nolint:errorlint // identity is the contract under test
			t.Fatalf("got %v, want the sync error itself", err)
		}
	})

	t.Run("close error surfaces", func(t *testing.T) {
		var log []string
		err := SyncDirWith(func(string) (*recordingDir, error) {
			return &recordingDir{log: &log, closeErr: errClose}, nil
		}, "/d")
		if !errors.Is(err, errClose) {
			t.Fatalf("got %v, want the close error", err)
		}
	})

	t.Run("open error surfaces", func(t *testing.T) {
		var opened string
		err := SyncDirWith(func(name string) (*recordingDir, error) {
			opened = name
			return nil, errOpen
		}, "/d")
		if !errors.Is(err, errOpen) {
			t.Fatalf("got %v, want the open error", err)
		}
		if opened != "/d" {
			t.Fatalf("opened %q, want /d", opened)
		}
	})
}

// seamFS is a filesystem seam for MkdirAllSyncedWith: Stat answers from a set
// of present directories, MkdirAll adds the whole chain to it, and every
// MkdirAll and syncDir call is logged in order.
type seamFS struct {
	present  map[string]bool
	log      []string
	mkdirErr error
	perm     fs.FileMode
}

func newSeamFS(present ...string) *seamFS {
	s := &seamFS{present: make(map[string]bool)}
	for _, p := range present {
		s.present[filepath.FromSlash(p)] = true
	}
	return s
}

func (s *seamFS) Stat(name string) (fs.FileInfo, error) {
	if s.present[name] {
		return fakeInfo{name: filepath.Base(name)}, nil
	}
	return nil, fs.ErrNotExist
}

func (s *seamFS) MkdirAll(path string, perm fs.FileMode) error {
	s.log = append(s.log, "mkdir "+filepath.ToSlash(path))
	if s.mkdirErr != nil {
		return s.mkdirErr
	}
	s.perm = perm
	for p := path; !s.present[p]; p = filepath.Dir(p) {
		s.present[p] = true
	}
	return nil
}

func (s *seamFS) syncDir(dir string) error {
	s.log = append(s.log, "sync "+filepath.ToSlash(dir))
	return nil
}

// TestMkdirAllSyncedWith covers the composition every durable directory
// creation needs: record the deepest pre-existing ancestor, fsync its parent,
// then the ancestor itself, then create each missing level top-down, fsyncing the directory that holds
// its entry before the next level is created, and finally fsync the leaf.
func TestMkdirAllSyncedWith(t *testing.T) {
	t.Run("new chain is created top-down, each entry synced before the next level", func(t *testing.T) {
		s := newSeamFS("/", "/data")
		if err := MkdirAllSyncedWith(s, s.syncDir, filepath.FromSlash("/data/a/b"), 0o750); err != nil {
			t.Fatalf("MkdirAllSyncedWith: %v", err)
		}
		want := []string{"sync /", "sync /data", "mkdir /data/a", "sync /data", "mkdir /data/a/b", "sync /data/a", "sync /data/a/b"}
		if !reflect.DeepEqual(s.log, want) {
			t.Fatalf("calls %v, want %v", s.log, want)
		}
		if s.perm != 0o750 {
			t.Fatalf("perm %v, want 0750", s.perm)
		}
	})

	t.Run("existing directory syncs its parent and itself", func(t *testing.T) {
		s := newSeamFS("/", "/data", "/data/a")
		if err := MkdirAllSyncedWith(s, s.syncDir, filepath.FromSlash("/data/a"), 0o700); err != nil {
			t.Fatalf("MkdirAllSyncedWith: %v", err)
		}
		want := []string{"sync /data", "mkdir /data/a", "sync /data/a"}
		if !reflect.DeepEqual(s.log, want) {
			t.Fatalf("calls %v, want %v", s.log, want)
		}
	})

	t.Run("repeat after a failed parent sync syncs the parent", func(t *testing.T) {
		boom := errors.New("fsync failed")
		s := newSeamFS("/", "/data")
		failed := false
		syncDir := func(dir string) error {
			if err := s.syncDir(dir); err != nil {
				return err
			}
			// Fail the sync that follows the creation, not the one before it.
			if dir == filepath.FromSlash("/data") && !failed && s.present[filepath.FromSlash("/data/a")] {
				failed = true
				return boom
			}
			return nil
		}
		path := filepath.FromSlash("/data/a")
		if err := MkdirAllSyncedWith(s, syncDir, path, 0o700); !errors.Is(err, boom) {
			t.Fatalf("first call: got %v, want the parent's sync error", err)
		}
		s.log = nil
		if err := MkdirAllSyncedWith(s, syncDir, path, 0o700); err != nil {
			t.Fatalf("repeated call: %v", err)
		}
		want := []string{"sync /data", "mkdir /data/a", "sync /data/a"}
		if !reflect.DeepEqual(s.log, want) {
			t.Fatalf("repeated call made %v, want %v: the entry naming the directory was never synced", s.log, want)
		}
	})

	t.Run("existing directory tolerates a parent it may not open", func(t *testing.T) {
		s := newSeamFS("/", "/data", "/data/a")
		syncDir := func(dir string) error {
			if dir == filepath.FromSlash("/data") {
				return &fs.PathError{Op: "open", Path: dir, Err: fs.ErrPermission}
			}
			return nil
		}
		if err := MkdirAllSyncedWith(s, syncDir, filepath.FromSlash("/data/a"), 0o700); err != nil {
			t.Fatalf("MkdirAllSyncedWith: %v, want the permission error on the parent tolerated", err)
		}
	})

	t.Run("existing directory tolerates a parent without directory sync", func(t *testing.T) {
		for _, errno := range []syscall.Errno{syscall.EINVAL, syscall.ENOTSUP} {
			s := newSeamFS("/", "/data", "/data/a")
			syncDir := func(dir string) error {
				if dir == filepath.FromSlash("/data") {
					return &fs.PathError{Op: "sync", Path: dir, Err: errno}
				}
				return nil
			}
			if err := MkdirAllSyncedWith(s, syncDir, filepath.FromSlash("/data/a"), 0o700); err != nil {
				t.Fatalf("MkdirAllSyncedWith: %v, want %v on the parent tolerated", err, errno)
			}
		}
	})

	t.Run("existing directory returns a permission error from the parent's flush", func(t *testing.T) {
		s := newSeamFS("/", "/data", "/data/a")
		syncDir := func(dir string) error {
			if dir == filepath.FromSlash("/data") {
				return &fs.PathError{Op: "sync", Path: dir, Err: fs.ErrPermission}
			}
			return nil
		}
		if err := MkdirAllSyncedWith(s, syncDir, filepath.FromSlash("/data/a"), 0o700); !errors.Is(err, fs.ErrPermission) {
			t.Fatalf("got %v, want the permission error of the parent's flush", err)
		}
	})

	t.Run("repeat after a failed sync of a multi-level creation", func(t *testing.T) {
		boom := errors.New("fsync failed")
		s := newSeamFS("/", "/data")
		failed := false
		dataSynced := false
		syncDir := func(dir string) error {
			if err := s.syncDir(dir); err != nil {
				return err
			}
			// Fail the sync that follows the creation, not the one before it.
			if dir == filepath.FromSlash("/data") && s.present[filepath.FromSlash("/data/a")] {
				if !failed {
					failed = true
					return boom
				}
				dataSynced = true
			}
			return nil
		}
		path := filepath.FromSlash("/data/a/b")
		if err := MkdirAllSyncedWith(s, syncDir, path, 0o700); !errors.Is(err, boom) {
			t.Fatalf("first call: got %v, want the sync error of /data", err)
		}
		if s.present[path] {
			t.Fatalf("calls %v: /data/a/b was created before /data was synced", s.log)
		}
		if err := MkdirAllSyncedWith(s, syncDir, path, 0o700); err != nil {
			t.Fatalf("repeated call: %v", err)
		}
		if !dataSynced {
			t.Fatalf("calls %v: the repeat never synced /data, so the entry naming /data/a is not durable", s.log)
		}
	})

	t.Run("repeat after a creation that stopped half way", func(t *testing.T) {
		s := newSeamFS("/", "/data", "/data/a")
		if err := MkdirAllSyncedWith(s, s.syncDir, filepath.FromSlash("/data/a/b"), 0o700); err != nil {
			t.Fatalf("MkdirAllSyncedWith: %v", err)
		}
		want := []string{"sync /data", "sync /data/a", "mkdir /data/a/b", "sync /data/a", "sync /data/a/b"}
		if !reflect.DeepEqual(s.log, want) {
			t.Fatalf("calls %v, want %v: /data, which holds the entry for /data/a, must be synced", s.log, want)
		}
	})

	t.Run("existing directory returns EIO from its parent", func(t *testing.T) {
		s := newSeamFS("/", "/data", "/data/a")
		syncDir := func(dir string) error {
			if dir == filepath.FromSlash("/data") {
				return &fs.PathError{Op: "sync", Path: dir, Err: syscall.EIO}
			}
			return nil
		}
		if err := MkdirAllSyncedWith(s, syncDir, filepath.FromSlash("/data/a"), 0o700); !errors.Is(err, syscall.EIO) {
			t.Fatalf("got %v, want the parent's EIO", err)
		}
	})

	t.Run("existing directory returns EINVAL from itself", func(t *testing.T) {
		s := newSeamFS("/", "/data", "/data/a")
		syncDir := func(dir string) error {
			if dir == filepath.FromSlash("/data/a") {
				return &fs.PathError{Op: "sync", Path: dir, Err: syscall.EINVAL}
			}
			return nil
		}
		if err := MkdirAllSyncedWith(s, syncDir, filepath.FromSlash("/data/a"), 0o700); !errors.Is(err, syscall.EINVAL) {
			t.Fatalf("got %v, want the directory's own EINVAL", err)
		}
	})

	t.Run("existing directory returns any other parent sync error", func(t *testing.T) {
		boom := errors.New("fsync failed")
		s := newSeamFS("/", "/data", "/data/a")
		syncDir := func(dir string) error {
			if dir == filepath.FromSlash("/data") {
				return boom
			}
			return nil
		}
		if err := MkdirAllSyncedWith(s, syncDir, filepath.FromSlash("/data/a"), 0o700); !errors.Is(err, boom) {
			t.Fatalf("got %v, want the parent's sync error", err)
		}
	})

	t.Run("existing path without a parent is synced once", func(t *testing.T) {
		for _, path := range []string{string(filepath.Separator), "."} {
			s := newSeamFS(path)
			if err := MkdirAllSyncedWith(s, s.syncDir, path, 0o700); err != nil {
				t.Fatalf("MkdirAllSyncedWith(%q): %v", path, err)
			}
			want := []string{"mkdir " + filepath.ToSlash(path), "sync " + filepath.ToSlash(path)}
			if !reflect.DeepEqual(s.log, want) {
				t.Fatalf("calls %v, want %v", s.log, want)
			}
		}
	})

	t.Run("mkdir error propagates and nothing is synced after it", func(t *testing.T) {
		boom := errors.New("mkdir failed")
		s := newSeamFS("/")
		s.mkdirErr = boom
		if err := MkdirAllSyncedWith(s, s.syncDir, filepath.FromSlash("/a"), 0o700); !errors.Is(err, boom) {
			t.Fatalf("got %v, want the mkdir error", err)
		}
		if want := []string{"sync /", "mkdir /a"}; !reflect.DeepEqual(s.log, want) {
			t.Fatalf("calls %v, want %v", s.log, want)
		}
	})

	t.Run("sync error propagates", func(t *testing.T) {
		boom := errors.New("fsync failed")
		s := newSeamFS("/")
		err := MkdirAllSyncedWith(s, func(string) error { return boom }, filepath.FromSlash("/a"), 0o700)
		if !errors.Is(err, boom) {
			t.Fatalf("got %v, want the sync error", err)
		}
	})
}

// TestMkdirAllSyncedWith_RefusesBeforeCreating verifies that a deepest
// existing directory that cannot be opened refuses the first call and its
// repeat, and that neither creates a level.
func TestMkdirAllSyncedWith_RefusesBeforeCreating(t *testing.T) {
	s := newSeamFS("/", "/data")
	base := filepath.FromSlash("/data")
	syncDir := func(dir string) error {
		if dir == base {
			return &fs.PathError{Op: "open", Path: dir, Err: fs.ErrPermission}
		}
		return s.syncDir(dir)
	}
	for _, call := range []string{"first call", "repeat"} {
		err := MkdirAllSyncedWith(s, syncDir, filepath.FromSlash("/data/a/b"), 0o700)
		if !errors.Is(err, fs.ErrPermission) {
			t.Errorf("%s: got %v, want the open error of /data", call, err)
		}
		for _, level := range []string{"/data/a", "/data/a/b"} {
			if s.present[filepath.FromSlash(level)] {
				t.Errorf("%s: %s was created under a directory that cannot be synced", call, level)
			}
		}
	}
}

// TestMkdirAllSyncedWith_RefusesEmptyPath verifies that an empty path is
// refused before anything is created or flushed.
func TestMkdirAllSyncedWith_RefusesEmptyPath(t *testing.T) {
	s := newSeamFS(".")
	if err := MkdirAllSyncedWith(s, s.syncDir, "", 0o700); !errors.Is(err, fs.ErrInvalid) {
		t.Errorf("got %v, want fs.ErrInvalid", err)
	}
	if len(s.log) != 0 {
		t.Errorf("calls %v, want none for an empty path", s.log)
	}
}

// TestMkdirAllSyncedWith_ParentErrors verifies which errors of the parent of
// an existing directory are tolerated: an unsupported flush, but not the same
// errno from the open or the close, nor a close that failed with the flush.
func TestMkdirAllSyncedWith_ParentErrors(t *testing.T) {
	pathErr := func(op string, err error) error {
		return &fs.PathError{Op: op, Path: "/data", Err: err}
	}
	cases := []struct {
		name      string
		err       error
		tolerated bool
	}{
		{"flush EINVAL", pathErr("sync", syscall.EINVAL), true},
		{"flush ENOTSUP", pathErr("sync", syscall.ENOTSUP), true},
		{"bare EINVAL", syscall.EINVAL, true},
		{"open EINVAL", pathErr("open", syscall.EINVAL), false},
		{"open ENOTSUP", pathErr("open", syscall.ENOTSUP), false},
		{"close EINVAL", pathErr("close", syscall.EINVAL), false},
		{"close ENOTSUP", pathErr("close", syscall.ENOTSUP), false},
		{"flush EIO and close EINVAL",
			errors.Join(pathErr("sync", syscall.EIO), pathErr("close", syscall.EINVAL)), false},
		{"flush EINVAL and close EIO",
			errors.Join(pathErr("sync", syscall.EINVAL), pathErr("close", syscall.EIO)), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newSeamFS("/", "/data", "/data/a")
			err := MkdirAllSyncedWith(s, func(dir string) error {
				if dir == filepath.FromSlash("/data") {
					return tc.err
				}
				return nil
			}, filepath.FromSlash("/data/a"), 0o700)
			if tc.tolerated && err != nil {
				t.Fatalf("got %v, want the parent's error tolerated", err)
			}
			if !tc.tolerated && !errors.Is(err, tc.err) {
				t.Fatalf("got %v, want the parent's error %v", err, tc.err)
			}
		})
	}
}

// TestSyncDir_FlushErrorNamesSync pins the Op os.File.Sync reports, which
// tells an error of the flush from one of the open or the close.
func TestSyncDir_FlushErrorNamesSync(t *testing.T) {
	d, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	var pathErr *fs.PathError
	if err := d.Sync(); !errors.As(err, &pathErr) || pathErr.Op != "sync" {
		t.Fatalf("got %v, want a *fs.PathError with Op sync", err)
	}
}

// TestMkdirAllSynced_RealFilesystem exercises the os-backed entry points end
// to end: the tree is created with the requested mode and every directory in
// it can be fsynced.
func TestMkdirAllSynced_RealFilesystem(t *testing.T) {
	root := t.TempDir()
	leaf := filepath.Join(root, "a", "b", "c")
	if err := MkdirAllSynced(leaf, 0o750); err != nil {
		t.Fatalf("MkdirAllSynced: %v", err)
	}
	info, err := os.Stat(leaf)
	if err != nil {
		t.Fatalf("stat leaf: %v", err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", leaf)
	}
	if got := DeepestExistingAncestor(filepath.Join(leaf, "x", "y")); got != leaf {
		t.Fatalf("DeepestExistingAncestor = %q, want %q", got, leaf)
	}
	if err := MkdirAllSynced(leaf, 0o750); err != nil {
		t.Fatalf("MkdirAllSynced on an existing directory: %v", err)
	}
	if err := SyncDirChain(leaf, root); err != nil {
		t.Fatalf("SyncDirChain: %v", err)
	}
}

// TestSyncDir_MissingDirectory verifies the os-backed SyncDir reports a
// missing directory rather than succeeding.
func TestSyncDir_MissingDirectory(t *testing.T) {
	err := SyncDir(filepath.Join(t.TempDir(), "missing"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("got %v, want fs.ErrNotExist", err)
	}
}
