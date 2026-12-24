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
	"strings"
	"syscall"
)

// Dir is the handle SyncDirWith needs from an opened directory.
type Dir interface {
	// Sync flushes the directory to stable storage.
	Sync() error
	// Close releases the directory handle.
	Close() error
}

// MetadataSyncer is implemented by a Dir whose Sync deliberately omits
// metadata, for example one that uses fdatasync on Linux. A directory's
// content IS metadata (the entries created, removed and renamed in it), so
// SyncDirWith uses SyncMetadata when a handle provides it and Sync only when
// Sync already covers metadata, as it does for *os.File.
type MetadataSyncer interface {
	// SyncMetadata flushes the directory, metadata included, to stable
	// storage.
	SyncMetadata() error
}

// FS is the filesystem surface MkdirAllSyncedWith needs to find the deepest
// existing ancestor and create the tree.
type FS interface {
	// Stat returns the file info of the named file, as os.Stat does.
	Stat(name string) (fs.FileInfo, error)
	// MkdirAll creates the directory path and any missing parents with
	// the given permissions, as os.MkdirAll does.
	MkdirAll(path string, perm fs.FileMode) error
}

// osFS implements FS with the os package.
type osFS struct{}

// Stat returns the FileInfo for the named file.
func (osFS) Stat(name string) (fs.FileInfo, error) { return os.Stat(name) }

// MkdirAll creates path and every missing parent directory.
func (osFS) MkdirAll(path string, perm fs.FileMode) error { return os.MkdirAll(path, perm) }

// SyncDir fsyncs dir so changes to its entries (file creates, deletes,
// renames) are durable. Without it, a crash on Linux ext4 can lose a new
// file's directory entry even though the file's own data was fsynced.
func SyncDir(dir string) error {
	return SyncDirWith(os.Open, dir)
}

// SyncDirWith opens dir with open, flushes it and closes it. It flushes with
// SyncMetadata when the handle implements MetadataSyncer, and with Sync
// otherwise. The handle is closed even when the flush fails. A single error is
// returned unwrapped; when the flush and the close both fail, the two are
// joined with errors.Join, so errors.Is matches either.
func SyncDirWith[D Dir](open func(string) (D, error), dir string) error {
	d, err := open(dir)
	if err != nil {
		return err
	}
	var syncErr error
	if ms, ok := any(d).(MetadataSyncer); ok {
		syncErr = ms.SyncMetadata()
	} else {
		syncErr = d.Sync()
	}
	closeErr := d.Close()
	if syncErr != nil && closeErr != nil {
		return errors.Join(syncErr, closeErr)
	}
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// DeepestExistingAncestor returns the deepest ancestor of path that already
// exists, or path itself when it exists. Record it BEFORE an os.MkdirAll(path)
// and pass it as the stopAt of the SyncDirChain that follows: the chain then
// covers every directory the MkdirAll creates, plus the existing ancestor that
// holds the entry for the first of them, and nothing above that.
func DeepestExistingAncestor(path string) string {
	return DeepestExistingAncestorWith(os.Stat, path)
}

// DeepestExistingAncestorWith performs DeepestExistingAncestor's walk with the
// supplied stat in place of os.Stat.
//
// Only a nil error from stat counts as present. Any other error, including
// one other than fs.ErrNotExist, leaves that level's existence unknown, so the
// walk continues upward. That makes the chain sync cover more directories,
// never fewer: fsyncing a directory that already existed costs one extra
// fsync, while skipping one that MkdirAll created loses its entry on a crash.
func DeepestExistingAncestorWith(stat func(string) (fs.FileInfo, error), path string) string {
	dir := path
	for {
		if _, err := stat(dir); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return dir
		}
		dir = parent
	}
}

// SyncDirChain fsyncs leaf and each ancestor directory up to and including
// stopAt. Call it after os.MkdirAll(leaf): each directory that call may have
// created needs its parent's entry made durable, so the whole chain from the
// deepest new directory to the pre-existing ancestor must be synced. When
// stopAt is empty, or leaf is not under stopAt, only leaf is synced.
func SyncDirChain(leaf, stopAt string) error {
	return SyncDirChainWith(SyncDir, leaf, stopAt)
}

// SyncDirChainWith performs SyncDirChain's walk, fsyncing each directory with
// syncDir in place of SyncDir. It stops at the first error and returns it.
//
// Containment is decided with filepath.Rel, NOT a string prefix. The prefix
// form fails for exactly the two values DeepestExistingAncestor returns when
// nothing above the leaf already exists: stopAt "/" builds the prefix "//" and
// stopAt "." builds "./", and a cleaned leaf starts with neither. Both quietly
// fell back to fsyncing only the leaf, skipping every ancestor MkdirAll had
// just created. Rel handles both roots and reports a leaf outside stopAt as a
// ".." prefix.
//
// The emptiness test runs BEFORE Clean because filepath.Clean("") is ".", which
// is a legitimate stopAt (the working directory) rather than "no stop point".
func SyncDirChainWith(syncDir func(string) error, leaf, stopAt string) error {
	if stopAt == "" {
		return syncDir(filepath.Clean(leaf))
	}
	leaf = filepath.Clean(leaf)
	stopAt = filepath.Clean(stopAt)
	rel, err := filepath.Rel(stopAt, leaf)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		// Not under stopAt (or the two are not comparable, e.g. one absolute
		// and one relative): sync the leaf alone, which is all that is known
		// to exist along a chain this function cannot walk.
		return syncDir(leaf)
	}
	for dir := leaf; ; dir = filepath.Dir(dir) {
		if err := syncDir(dir); err != nil {
			return err
		}
		if dir == stopAt {
			return nil
		}
	}
}

// MkdirAllSynced creates path and any missing parents with perm, so that
// the directory entries on the way are durable. path is cleaned with
// filepath.Clean first, as every caller joins names to it with filepath.Join,
// which cleans too; an empty path is refused with an error matching
// fs.ErrInvalid.
//
// It works top-down: it fsyncs the parent of the deepest existing directory
// and, when a level is missing, that directory itself, then creates each
// missing level and fsyncs the directory that holds its entry before it
// creates the next, and finally fsyncs path. A deepest existing directory
// that cannot be opened or flushed therefore refuses the call before anything
// is created, and a level is created only after the entry naming the level
// above it is durable. A call repeated after one that failed or was killed
// part way makes every level durable: the only entry the earlier call can
// have left undurable is the one naming the deepest existing directory, which
// the repeat syncs first. Entries above the parent of the deepest existing
// directory are not flushed: they are taken to be durable already.
//
// A failed sync of that parent is tolerated when the parent cannot be opened
// for lack of permission, or when its flush answers EINVAL or ENOTSUP because
// the filesystem has no directory sync; the entry naming the deepest existing
// directory is then not checked. A path without a parent (the root, ".") is
// synced once.
func MkdirAllSynced(path string, perm fs.FileMode) error {
	return MkdirAllSyncedWith(osFS{}, SyncDir, path, perm)
}

// MkdirAllSyncedWith performs MkdirAllSynced through fsys, fsyncing each
// directory with syncDir, in the order MkdirAllSynced describes.
func MkdirAllSyncedWith(fsys FS, syncDir func(string) error, path string, perm fs.FileMode) error {
	// The test runs before Clean, which turns an empty path into ".".
	if path == "" {
		return &fs.PathError{Op: "mkdir", Path: path, Err: fs.ErrInvalid}
	}
	leaf := filepath.Clean(path)
	base := DeepestExistingAncestorWith(fsys.Stat, leaf)
	// The entry naming base may have been created by an earlier call that
	// failed before it was durable, so base's parent is synced first. base
	// itself was not created by this call, so a parent this process may not
	// open (permission), or whose flush is not supported (EINVAL, ENOTSUP), does not refuse the call; every other error is returned.
	if parent := filepath.Dir(base); parent != base {
		if err := syncDir(parent); err != nil && !parentSyncTolerable(err) {
			return err
		}
	}
	// The missing levels, from the one below base down to leaf.
	var missing []string
	for dir := leaf; dir != base; {
		missing = append(missing, dir)
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	if len(missing) == 0 {
		// path exists. MkdirAll still runs so that a path naming something
		// other than a directory is refused.
		if err := fsys.MkdirAll(leaf, perm); err != nil {
			return err
		}
	} else if err := syncDir(base); err != nil {
		// base holds the entry of the first missing level. If it cannot be
		// synced, that entry can never be made durable, so nothing is created.
		return err
	}
	// Each level is created only after the entry naming the level above it
	// is durable, and its own entry is synced before the next level is
	// created. A repeat after any failure then finds at most one entry not
	// yet durable, the one naming its base, which the sync above covers.
	for i := len(missing) - 1; i >= 0; i-- {
		level := missing[i]
		if err := fsys.MkdirAll(level, perm); err != nil {
			return err
		}
		if err := syncDir(filepath.Dir(level)); err != nil {
			return err
		}
	}
	return syncDir(leaf)
}

// parentSyncTolerable reports whether a failed sync of an existing
// directory's parent is one MkdirAllSyncedWith tolerates: the parent may not
// be opened (a permission error from the open only), or its filesystem does
// not support a directory flush (EINVAL or ENOTSUP from the flush only). Every
// error of the close is returned, also when the flush failed with it.
func parentSyncTolerable(err error) bool {
	// Joined errors are a failed flush and a failed close (SyncDirWith).
	var joined interface{ Unwrap() []error }
	if errors.As(err, &joined) {
		return false
	}
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		switch pathErr.Op {
		case "open":
			return errors.Is(err, fs.ErrPermission)
		case "close":
			return false
		}
	}
	return errors.Is(err, syscall.EINVAL) ||
		errors.Is(err, syscall.ENOTSUP)
}
