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
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// importCleanupFailDB fails every Compact call and counts them per replica;
// everything else is the log store it wraps.
type importCleanupFailDB struct {
	logdb.LogDB
	err   error
	mu    sync.Mutex
	calls map[[2]uint64]int
}

func (d *importCleanupFailDB) Compact(shardID, replicaID uint64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.calls[[2]uint64{shardID, replicaID}]++
	return d.err
}

func (d *importCleanupFailDB) compactCalls(shardID, replicaID uint64) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.calls[[2]uint64{shardID, replicaID}]
}

// TestImportSnapshot_SegmentCleanupFailureStillSucceeds: removing obsolete log
// segments is the import's last step on the log store, taken once the restore
// is complete and durable. A repeat of the import would be refused, so a failure there must not
// be reported as a failed import.
func TestImportSnapshot_SegmentCleanupFailureStillSucceeds(t *testing.T) {
	const shardID, replicaID uint64 = 7, 3
	const index uint64 = 900

	cfg := testHostConfig(t)
	real := memdb.New()
	db := &importCleanupFailDB{
		LogDB: real,
		err:   errors.New("import cleanup test: segment removal failed"),
		calls: make(map[[2]uint64]int),
	}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })

	if err := real.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{
		Addresses: map[uint64]string{replicaID: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap failed: %v", err)
	}
	// The bootstrap entry StartShard writes before an offline import.
	if err := real.SaveState([]logdb.Update{{
		ShardID:   shardID,
		ReplicaID: replicaID,
		Entries:   []logdb.Entry{{Index: 1, Term: 1}},
	}}); err != nil {
		t.Fatalf("seed bootstrap entry: %v", err)
	}

	artifact := buildSnapshotArtifact(t, index, 5, 0, proto.Membership{},
		snapshotEnvelope([]byte("DISASTER-RECOVERY-RESTORE")))
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("ImportSnapshot whose segment cleanup failed = %v, want nil: the restore is complete", err)
	}
	if db.compactCalls(shardID, replicaID) == 0 {
		t.Fatal("the import never called Compact for the shard, so the injected failure was not reached")
	}

	rec, err := real.GetSnapshot(shardID, replicaID)
	if err != nil {
		t.Fatalf("GetSnapshot after the import: %v", err)
	}
	if rec.Index != index {
		t.Fatalf("recorded snapshot Index = %d, want %d", rec.Index, index)
	}
	if _, err := os.Stat(filepath.Join(rec.Filepath, "snapshot.dat")); err != nil {
		t.Fatalf("the recorded snapshot directory has no data file: %v", err)
	}
	if _, err := os.Stat(filepath.Join(rec.Filepath, importFloorPendingFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Stat of the floor-pending marker = %v, want it absent after a complete import", err)
	}
	first, count, err := real.EntryRange(shardID, replicaID)
	if err != nil {
		t.Fatalf("EntryRange after the import: %v", err)
	}
	if count != 0 && first <= index {
		t.Fatalf("EntryRange = (first=%d, count=%d): an entry at or below the snapshot index %d survived",
			first, count, index)
	}

	err = h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact))
	var outOfDate *ImportSnapshotOutOfDateError
	if !errors.As(err, &outOfDate) {
		t.Fatalf("repeat of the completed import = %v, want *ImportSnapshotOutOfDateError", err)
	}
	after, err := real.GetSnapshot(shardID, replicaID)
	if err != nil {
		t.Fatalf("GetSnapshot after the refused repeat: %v", err)
	}
	if !reflect.DeepEqual(after, rec) {
		t.Fatalf("the refused repeat changed the recorded snapshot: %+v, want %+v", after, rec)
	}
}
