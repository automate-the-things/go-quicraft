// Copyright 2025 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build linux

package waldb

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestStatfsUsedBytes_CountsInFragmentSize verifies the block counts are
// multiplied by f_frsize, the unit statfs(2) gives them in, and not by
// f_bsize when the two differ; f_bsize is used only when f_frsize is 0.
func TestStatfsUsedBytes_CountsInFragmentSize(t *testing.T) {
	// The sizes are set by untyped constants: the field types of
	// syscall.Statfs_t differ between architectures.
	cases := []struct {
		name  string
		sizes func(st *syscall.Statfs_t)
		want  uint64
	}{
		{name: "frsize differs from bsize", sizes: func(st *syscall.Statfs_t) { st.Bsize, st.Frsize = 65536, 4096 }, want: (1000 - 400) * 4096},
		{name: "frsize zero falls back to bsize", sizes: func(st *syscall.Statfs_t) { st.Bsize, st.Frsize = 8192, 0 }, want: (1000 - 400) * 8192},
		{name: "equal sizes", sizes: func(st *syscall.Statfs_t) { st.Bsize, st.Frsize = 4096, 4096 }, want: (1000 - 400) * 4096},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var st syscall.Statfs_t
			st.Blocks = 1000
			st.Bavail = 400
			st.Bfree = 500
			c.sizes(&st)
			if got := statfsUsedBytes(&st); got != c.want {
				t.Fatalf("statfsUsedBytes = %d, want %d", got, c.want)
			}
		})
	}
}

// TestStatfsUsedBytes_AvailableAboveTotal verifies a report whose available
// count exceeds the total reads as no usage, not as a wrapped difference.
func TestStatfsUsedBytes_AvailableAboveTotal(t *testing.T) {
	var st syscall.Statfs_t
	st.Blocks = 10
	st.Bavail = 20
	st.Frsize = 4096
	if got := statfsUsedBytes(&st); got != 0 {
		t.Fatalf("statfsUsedBytes = %d, want 0", got)
	}
}

// TestPlatformDiskUsage_MissingDirectory verifies a statfs failure is
// reported as a DiskUsageError naming the directory.
func TestPlatformDiskUsage_MissingDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "absent")
	_, err := platformDiskUsage(dir)
	var due *DiskUsageError
	if !errors.As(err, &due) {
		t.Fatalf("want *DiskUsageError, got %v", err)
	}
	if due.Dir != dir {
		t.Errorf("DiskUsageError.Dir = %q, want %q", due.Dir, dir)
	}
}

// TestDiskMonitor_DefaultUsageFunc verifies a monitor built without an
// override measures the real filesystem: the statfs-backed default against a
// real directory, which every mocked monitor test bypasses.
func TestDiskMonitor_DefaultUsageFunc(t *testing.T) {
	dir := t.TempDir()
	// A new tmpfs has no block in use until a file holds data.
	if err := os.WriteFile(filepath.Join(dir, "data"), make([]byte, 64<<10), 0o600); err != nil {
		t.Fatalf("write a file to measure: %v", err)
	}
	dm := NewDiskMonitor(dir, 1<<62)
	used, err := dm.diskUsage(dm.dir)
	if err != nil {
		t.Fatalf("default usage func: %v", err)
	}
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		t.Fatalf("statfs %s: %v", dir, err)
	}
	unit := uint64(st.Frsize)
	if unit == 0 {
		unit = uint64(st.Bsize)
	}
	if total := st.Blocks * unit; used == 0 || used > total {
		t.Fatalf("default usage = %d bytes, want above 0 and at most the filesystem's %d", used, total)
	}
}
