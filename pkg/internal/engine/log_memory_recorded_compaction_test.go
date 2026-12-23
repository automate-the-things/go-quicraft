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
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// recordedSaveFixture makes a first byte-triggered save at index 60 of a
// shard holding 60 entries of 1,000 bytes and returns the pool, store, node
// and recorded snapshot. failRemoves is how many removals fail after it.
func recordedSaveFixture(t *testing.T, failRemoves int) (*snapshotPool, *byteLogDB, *Node, logdb.Snapshot) {
	t.Helper()
	ldb := newByteLogDB()
	ldb.setEntries(7, 1, uniformLens(60, 1000))
	ldb.failRemoves = failRemoves
	p, _ := newByteRetryPool(t, ldb)
	cfg := config.Config{ShardID: 7, ReplicaID: 1, SnapshotLogBytes: 20_000, CompactionOverhead: 5}
	node := NewNode(nil, nil, nil, cfg, newSnapshotTestSnapshotter(60), t.TempDir(), nil)
	node.lastApplied.Store(60)
	if !p.maybeSnapshotByBytes(node) {
		t.Fatal("no snapshot requested at the trigger")
	}
	res := awaitSnapshotResult(t, p, "first save")
	if res.index != 60 {
		t.Fatalf("first save = (%d, %v), want index 60", res.index, res.err)
	}
	rec, err := ldb.GetSnapshot(7, 1)
	if err != nil || rec.Index != 60 || rec.Filepath == "" {
		t.Fatalf("recorded snapshot = (%+v, %v), want one at 60 with an artifact", rec, err)
	}
	return p, ldb, node, rec
}

// damageArtifact appends a byte to the data file in dir.
func damageArtifact(t *testing.T, dir string) {
	t.Helper()
	dataPath := filepath.Join(dir, snapshotDataFile)
	data, err := os.ReadFile(dataPath)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	if err := os.WriteFile(dataPath, append(data, 0xff), 0o600); err != nil {
		t.Fatalf("damage artifact: %v", err)
	}
}

// TestRecordedCompaction_NothingToRemoveReadsNoArtifact checks that a
// compaction against the recorded snapshot that has no entry to remove
// returns at once, without an error and without reading the artifact. The
// artifact is damaged, so a read of it would fail the compaction: the
// retries of a shard whose removal already succeeded no longer read the
// whole snapshot each time.
func TestRecordedCompaction_NothingToRemoveReadsNoArtifact(t *testing.T) {
	p, ldb, node, rec := recordedSaveFixture(t, 0)
	removed := ldb.removedTo()
	if removed == 0 {
		t.Fatal("the first save removed nothing")
	}
	damageArtifact(t, rec.Filepath)
	req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true, byteTriggered: true}
	for i := 0; i < 3; i++ {
		compaction, err := p.compactAgainstRecorded(req, node, rec, rec.Index)
		if err != nil {
			t.Fatalf("retry %d with nothing to remove = %v: it read the artifact", i, err)
		}
		if compaction != (LogCompaction{}) {
			t.Fatalf("retry %d compaction = %+v, want none", i, compaction)
		}
	}
	if got := ldb.removedTo(); got != removed {
		t.Fatalf("compacted to %d, want it left at %d", got, removed)
	}
}

// TestRecordedCompaction_DamagedArtifactStillRefused checks that the early
// return is only for nothing to remove: with entries to remove, a damaged
// recorded artifact is still an error and removes nothing.
func TestRecordedCompaction_DamagedArtifactStillRefused(t *testing.T) {
	p, ldb, node, rec := recordedSaveFixture(t, 1)
	damageArtifact(t, rec.Filepath)
	req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true, byteTriggered: true}
	if _, err := p.compactAgainstRecorded(req, node, rec, rec.Index); err == nil {
		t.Fatal("compaction against a damaged artifact reported success")
	}
	if got := ldb.removedTo(); got != 0 {
		t.Fatalf("compacted to %d against a damaged artifact, want nothing removed", got)
	}
}

// TestRecordedCompaction_EmptyFilepathChecksResolvedArtifact checks that a
// record with no Filepath is checked against the directory recovery would
// use, the one named for its index: a missing or damaged artifact removes
// nothing, an intact one compacts. Only a replica with no snapshotter (a
// witness) has no artifact to check.
func TestRecordedCompaction_EmptyFilepathChecksResolvedArtifact(t *testing.T) {
	for _, tc := range []struct {
		name   string
		break_ func(t *testing.T, dir string)
		wantOK bool
	}{
		{"missing", func(t *testing.T, dir string) {
			if err := os.RemoveAll(dir); err != nil {
				t.Fatalf("remove artifact: %v", err)
			}
		}, false},
		{"damaged", damageArtifact, false},
		{"intact", func(*testing.T, string) {}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ldb, node, rec := recordedSaveFixture(t, 1)
			dir := rec.Filepath
			bare := rec
			bare.Filepath = ""
			ldb.snapshotTestLogDB.mu.Lock()
			ldb.snapshotTestLogDB.snapshots[7] = bare
			ldb.snapshotTestLogDB.mu.Unlock()
			tc.break_(t, dir)

			req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true, byteTriggered: true}
			_, err := p.compactAgainstRecorded(req, node, bare, bare.Index)
			removed := ldb.removedTo()
			if tc.wantOK {
				if err != nil || removed == 0 {
					t.Fatalf("intact artifact: err %v, compacted to %d; want a compaction", err, removed)
				}
				return
			}
			if err == nil {
				t.Fatal("a record with no Filepath and an unusable artifact compacted without an error")
			}
			if removed != 0 {
				t.Fatalf("compacted to %d, want nothing removed", removed)
			}
		})
	}
}

// TestKeptSuffix_ExactFitReadsNoFurtherBatch checks that a kept suffix that
// fills the budget exactly stops before the next read: with no budget left
// the read would be unbounded, since IterateEntries takes a size of 0 as no
// limit, and the older entries here are large.
func TestKeptSuffix_ExactFitReadsNoFurtherBatch(t *testing.T) {
	const small, large = 100, 100_000
	ldb := newByteLogDB()
	lens := append(uniformLens(keptSuffixBatch, large), uniformLens(keptSuffixBatch, small)...)
	ldb.setEntries(7, 1, lens)
	p, _ := newByteRetryPool(t, ldb)
	node := NewNode(nil, nil, nil, config.Config{ShardID: 7, ReplicaID: 1}, nil, t.TempDir(), nil)
	req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true}
	budget := keptSuffixBatch * testEntryBytes(small)
	n, ok := p.keptSuffixByBytes(req, 1, uint64(len(lens))+1, budget)
	if !ok || n != keptSuffixBatch {
		t.Fatalf("kept (%d, %v), want (%d, true)", n, ok, keptSuffixBatch)
	}
	if read := ldb.returned.Load(); read >= large {
		t.Fatalf("store returned %d bytes, want none of the large older entries", read)
	}
}

// TestKeptSuffix_CrossesBatchBoundary checks a kept suffix longer than one
// batch: the count goes on into the older batch and stops at the budget.
func TestKeptSuffix_CrossesBatchBoundary(t *testing.T) {
	const size, want = 100, keptSuffixBatch + 6
	ldb := newByteLogDB()
	ldb.setEntries(7, 1, uniformLens(3*keptSuffixBatch, size))
	p, _ := newByteRetryPool(t, ldb)
	node := NewNode(nil, nil, nil, config.Config{ShardID: 7, ReplicaID: 1}, nil, t.TempDir(), nil)
	req := snapshotRequest{shardID: 7, replicaID: 1, node: node, save: true}
	budget := want*testEntryBytes(size) + testEntryBytes(size)/2
	n, ok := p.keptSuffixByBytes(req, 1, 3*keptSuffixBatch+1, budget)
	if !ok || n != want {
		t.Fatalf("kept (%d, %v), want (%d, true)", n, ok, want)
	}
}
