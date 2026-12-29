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
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
)

// TestImportSnapshot_DirectoryExistsRefusal: the refusal names the shard, the
// replica, the index and the directory, matches no other sentinel, and leaves
// the directory as it was.
func TestImportSnapshot_DirectoryExistsRefusal(t *testing.T) {
	const index uint64 = 900
	f := newLiveImportFixture(t, false)
	dir := engine.SnapshotSaveDir(f.base, f.shardID, f.replicaID, index)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	file := filepath.Join(dir, "snapshot.dat")
	const content = "already here"
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	impErr := f.importArtifact(t, index, []byte("REPLACEMENT"))

	var typed *ImportSnapshotDirExistsError
	if !errors.As(impErr, &typed) {
		t.Fatalf("err = %v (%T), want *ImportSnapshotDirExistsError", impErr, impErr)
	}
	want := ImportSnapshotDirExistsError{ShardID: f.shardID, ReplicaID: f.replicaID, Index: index, Dir: dir}
	if *typed != want {
		t.Errorf("refusal = %+v, want %+v", *typed, want)
	}
	for _, s := range sentinelTable() {
		if got, wanted := errors.Is(impErr, s.err), s.name == "ErrImportSnapshotDirExists"; got != wanted {
			t.Errorf("errors.Is(err, %s) = %v, want %v", s.name, got, wanted)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("directory after the refusal holds %v (%v), want the one file", entries, err)
	}
	if got, err := os.ReadFile(file); err != nil || string(got) != content {
		t.Fatalf("file after the refusal = (%q, %v), want %q", got, err, content)
	}
}

// TestRelocate_AfterCloseRefused: a closed host relocates nothing.
func TestRelocate_AfterCloseRefused(t *testing.T) {
	_, d := newRelocateDirs(t)
	h := newRelocateHost(t, d)
	mustCloseHost(t, h)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, t.TempDir())
	if !errors.Is(err, ErrClosed) || res.Changed {
		t.Fatalf("RelocateReplica after Close = (%+v, %v), want Changed false and ErrClosed", res, err)
	}
}
