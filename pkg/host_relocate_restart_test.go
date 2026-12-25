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
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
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

// relocateRestartSpoil overwrites every regular file under root with bytes of
// the same length that are no valid snapshot. It fails unless the snapshot
// directory snapDir lies under root and no longer verifies afterwards.
func relocateRestartSpoil(t *testing.T, root, snapDir string) {
	t.Helper()
	dataPath := filepath.Join(snapDir, "snapshot.dat")
	spoiled := false
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if path == dataPath && info.Size() > 0 {
			spoiled = true
		}
		return os.WriteFile(path, bytes.Repeat([]byte{0xFF}, int(info.Size())), 0o600)
	})
	if err != nil {
		t.Fatalf("overwrite the files under %s: %v", root, err)
	}
	if !spoiled {
		t.Fatalf("%s held no snapshot file %s to overwrite", root, dataPath)
	}
	if err := engine.VerifySnapshotArtifact(snapDir, dataPath); err == nil {
		t.Fatalf("snapshot %s still verifies after it was overwritten", snapDir)
	}
}

// relocateRestartStart starts the relocated replica on dirB, where it must
// hold want and must have recovered its state machine from a snapshot, not
// from log entries alone.
func relocateRestartStart(t *testing.T, h *Host, dirB string, want []string) {
	t.Helper()
	var recoveries atomic.Int64
	create := func(_, _ uint64) interface{} { return &rekeyRunbookSM{recoveries: &recoveries} }
	members := map[uint64]string{relocateReplica: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, create, relocateShardConfig(dirB)); err != nil {
		t.Fatalf("StartShard on B: %v", err)
	}
	waitForLeader(t, h, relocateShard)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	assertValues(t, syncReadRetry(ctx, t, h, relocateShard), want)
	if recoveries.Load() == 0 {
		t.Fatal("the start on B did not recover from a snapshot")
	}
}

// relocateRestartSnapshot proposes three more values to the replica running
// on dirB and takes a second snapshot, whose record must name a path under
// dirB at a higher index than before. It returns every value written so far.
func relocateRestartSnapshot(ctx context.Context, t *testing.T, h *Host, dirB string, want []string, before logdb.Snapshot) []string {
	t.Helper()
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

// relocateRestartReplica is a stopped replica that was relocated from dirA to
// its copy dirB and has not started since. Its host is closed.
type relocateRestartReplica struct {
	dirs       relocateDirs
	dirA, dirB string
	want       []string       // every value written
	before     logdb.Snapshot // the snapshot record before the relocation
	unseal     func()         // readies the barrier for the next open
}

// newRelocateRestartReplica seeds a replica on dirA and relocates it. The
// relocation and the first start are in different opens: a start records its
// own directory, so only a reopen before it depends on the stored relocation.
func newRelocateRestartReplica(ctx context.Context, t *testing.T, encrypted bool) relocateRestartReplica {
	t.Helper()
	root, d := newRelocateDirs(t)
	// Closing a host seals its barrier.
	unseal := func() {}
	if encrypted {
		barrier, strategy := newRekeyRunbookBarrier(ctx, t, "relocate-restart")
		d.barrier = barrier
		unseal = func() { unsealRekeyRunbookBarrier(ctx, t, barrier, strategy) }
	}
	r := relocateRestartReplica{
		dirs: d, dirA: filepath.Join(root, "a"), dirB: filepath.Join(root, "b"), unseal: unseal,
	}
	r.want = seedRelocateReplica(t, d, r.dirA, true)
	unseal()
	copyTree(t, r.dirA, r.dirB)
	h := newRelocateHost(t, d)
	defer unseal()
	defer mustCloseHost(t, h)
	r.before = relocateRestartMove(t, h, r.dirA, r.dirB)
	return r
}

// TestRelocateRestart_OldDirectoryUnchanged proves that nothing is written to
// the old directory: the relocation, the first start and a later snapshot of
// the relocated replica add, remove or change no file there. It does not show
// whether the old directory is read: TestRelocateRestart_OldDirectoryNotOpened
// proves, on Linux, that the first start opens no file there, and
// TestRelocateRestart_RunsWithoutOldDirectory that the content is not used.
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
	relocateRestartStart(t, h, dirB, want)
	relocateRestartSameListing(t, "by the first start on B", dirA, listing)
	relocateRestartSnapshot(ctx, t, h, dirB, want, before)
	relocateRestartSameListing(t, "after the second snapshot", dirA, listing)
	// Closing the host ends any snapshot cleanup still running.
	closed = true
	mustCloseHost(t, h)
	relocateRestartSameListing(t, "by the time the host closed", dirA, listing)
}

// TestRelocateRestart_RunsWithoutOldDirectory proves that a relocated replica
// does not depend on the content of the old directory. Every file there is
// overwritten with invalid bytes before the first start on the new directory,
// in a later open of the host than the relocation, so that start returns every
// value only if it recovered from the snapshot in the new directory. The
// overwritten files stay as they are. Once the replica has taken a snapshot in
// the new directory it starts again with the old directory deleted, with every
// value and without another relocation.
func TestRelocateRestart_RunsWithoutOldDirectory(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "plaintext"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			r := newRelocateRestartReplica(ctx, t, encrypted)
			d, dirA, dirB, want, before, unseal := r.dirs, r.dirA, r.dirB, r.want, r.before, r.unseal
			// The relocation needs the original snapshot to compare the copy
			// with; the start after it does not. An intact original would hide
			// a start that reads it.
			relocateRestartSpoil(t, dirA, before.Filepath)
			listing := relocateRestartListing(t, dirA)
			func() {
				h := newRelocateHost(t, d)
				defer mustCloseHost(t, h)
				relocateRestartStart(t, h, dirB, want)
				relocateRestartSameListing(t, "by the first start on B", dirA, listing)
				want = relocateRestartSnapshot(ctx, t, h, dirB, want, before)
				want = relocateRestartPropose(ctx, t, h, want, 2)
			}()
			relocateRestartSameListing(t, "by the time the host closed", dirA, listing)
			unseal()
			if err := os.RemoveAll(dirA); err != nil {
				t.Fatalf("delete the old directory: %v", err)
			}

			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			relocateRestartStart(t, h, dirB, want)
		})
	}
}
