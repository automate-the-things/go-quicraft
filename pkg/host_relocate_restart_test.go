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

package quicraft

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// relocateRestartListing maps every path under root to the SHA-256 of its
// content, or to "dir" for a directory.
func relocateRestartListing(t *testing.T, root string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			out[path] = "dir"
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		out[path] = fmt.Sprintf("%x", sha256.Sum256(data))
		return nil
	})
	if err != nil {
		t.Fatalf("list %s: %v", root, err)
	}
	return out
}

// relocateRestartSameListing fails unless root still lists as want.
func relocateRestartSameListing(t *testing.T, when, root string, want map[string]string) {
	t.Helper()
	if got := relocateRestartListing(t, root); !maps.Equal(got, want) {
		t.Fatalf("old directory changed %s:\n got %v\nwant %v", when, got, want)
	}
}

// relocateRestartPropose proposes n more values and returns want with them.
func relocateRestartPropose(ctx context.Context, t *testing.T, h *Host, want []string, n int) []string {
	t.Helper()
	for range n {
		v := fmt.Sprintf("relocate-%02d", len(want))
		if _, err := h.SyncPropose(ctx, relocateShard, []byte(v)); err != nil {
			t.Fatalf("SyncPropose %q: %v", v, err)
		}
		want = append(want, v)
	}
	return want
}

// relocateRestartRecord returns the replica's snapshot record.
func relocateRestartRecord(t *testing.T, h *Host) logdb.Snapshot {
	t.Helper()
	ss, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	return ss
}

// relocateRestartMove relocates the stopped replica from dirA to its copy
// dirB and returns the snapshot record it had before.
func relocateRestartMove(t *testing.T, h *Host, dirA, dirB string) logdb.Snapshot {
	t.Helper()
	before := relocateRestartRecord(t, h)
	if !pathWithin(before.Filepath, dirA) {
		t.Fatalf("snapshot record before the relocation names %s, want a path under %s", before.Filepath, dirA)
	}
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed {
		t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
	}
	return before
}

// relocateRestartRun starts the relocated replica on dirB, where it must hold
// want, proposes three more values and takes a second snapshot, whose record
// must name a path under dirB at a higher index than before. It returns every
// value written so far.
func relocateRestartRun(ctx context.Context, t *testing.T, h *Host, dirB string, want []string, before logdb.Snapshot) []string {
	t.Helper()
	got, err := startRelocated(t, h, dirB)
	if err != nil {
		t.Fatalf("StartShard on B: %v", err)
	}
	assertValues(t, got, want)
	want = relocateRestartPropose(ctx, t, h, want, 3)
	if _, err := h.SyncRequestSnapshot(ctx, relocateShard,
		SnapshotOption{CompactionOverhead: 0, OverrideCompactionOverhead: true}); err != nil {
		t.Fatalf("second SyncRequestSnapshot: %v", err)
	}
	after := relocateRestartRecord(t, h)
	if !pathWithin(after.Filepath, dirB) || after.Index <= before.Index {
		t.Fatalf("second snapshot record = %s at index %d, want a path under %s above index %d",
			after.Filepath, after.Index, dirB, before.Index)
	}
	return want
}

// TestRelocateRestart_OldDirectoryUnchanged: neither the relocation nor a
// later snapshot of the relocated replica adds, removes or changes a file in
// the old directory.
func TestRelocateRestart_OldDirectoryUnchanged(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want := seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	listing := relocateRestartListing(t, dirA)

	h := newRelocateHost(t, d)
	closed := false
	defer func() {
		if !closed {
			mustCloseHost(t, h)
		}
	}()
	before := relocateRestartMove(t, h, dirA, dirB)
	relocateRestartSameListing(t, "by the relocation", dirA, listing)
	relocateRestartRun(ctx, t, h, dirB, want, before)
	relocateRestartSameListing(t, "after the second snapshot", dirA, listing)
	// Closing the host ends any snapshot cleanup still running.
	closed = true
	mustCloseHost(t, h)
	relocateRestartSameListing(t, "by the time the host closed", dirA, listing)
}

// TestRelocateRestart_RunsWithoutOldDirectory: a relocated replica starts in
// its new directory after a reopen of the host and, once it has taken a
// snapshot there, again after the old directory is deleted, with every value
// and without another relocation.
func TestRelocateRestart_RunsWithoutOldDirectory(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plaintext"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			root, d := newRelocateDirs(t)
			// Closing a host seals its barrier.
			unseal := func() {}
			if encrypted {
				barrier, strategy := newRekeyRunbookBarrier(ctx, t, "relocate-restart")
				d.barrier = barrier
				unseal = func() { unsealRekeyRunbookBarrier(ctx, t, barrier, strategy) }
			}
			dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
			want := seedRelocateReplica(t, d, dirA, true)
			unseal()
			copyTree(t, dirA, dirB)

			// The relocation and the first start are in different opens: a
			// start records its own directory, so only a reopen before it
			// depends on the stored relocation.
			var before logdb.Snapshot
			func() {
				h := newRelocateHost(t, d)
				defer mustCloseHost(t, h)
				before = relocateRestartMove(t, h, dirA, dirB)
			}()
			unseal()
			func() {
				h := newRelocateHost(t, d)
				defer mustCloseHost(t, h)
				want = relocateRestartRun(ctx, t, h, dirB, want, before)
				want = relocateRestartPropose(ctx, t, h, want, 2)
			}()
			unseal()
			if err := os.RemoveAll(dirA); err != nil {
				t.Fatalf("delete the old directory: %v", err)
			}

			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			got, err := startRelocated(t, h, dirB)
			if err != nil {
				t.Fatalf("StartShard on B without the old directory: %v", err)
			}
			assertValues(t, got, want)
		})
	}
}
