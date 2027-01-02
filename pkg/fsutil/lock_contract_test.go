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

//go:build unix

package fsutil

import (
	"errors"
	"io/fs"
	"os"
	"testing"
)

// TestLockDir_SyncFailureReleases: when the lock file is created but its
// directory cannot be synced, LockDir fails with the sync error and keeps no
// lock, so the next opener gets the directory.
func TestLockDir_SyncFailureReleases(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a directory whatever its mode, so the sync cannot be made to fail")
	}
	dir := t.TempDir()
	// Write and search let the lock file be created; without read the
	// directory itself cannot be opened for the sync.
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatalf("Chmod 0300: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	l, err := LockDir(dir, lockName)
	if err == nil {
		_ = l.Close()
		t.Fatal("LockDir succeeded although the directory could not be synced")
	}
	if errors.Is(err, ErrDirLocked) || !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("LockDir = %v, want the permission error of the sync and not ErrDirLocked", err)
	}

	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("Chmod 0700: %v", err)
	}
	if _, err := os.Stat(dir + "/" + lockName); err != nil {
		t.Fatalf("stat of the lock file: %v; LockDir failed before the sync", err)
	}
	l, err = LockDir(dir, lockName)
	if err != nil {
		t.Fatalf("LockDir after the failed one = %v, want the lock", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
