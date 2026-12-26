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

package memdb

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/internal/hardstate"
)

// unknownCompression is a snapshot compression no reader exists for.
const unknownCompression = 0xFFFF

// TestSaveSnapshot_UnknownCompressionRefusalOrder checks which fault
// SaveSnapshot names when a snapshot of unknown compression has a second one:
// a retired replica and a stale snapshot come first. A refusal creates no node.
func TestSaveSnapshot_UnknownCompressionRefusalOrder(t *testing.T) {
	db := New()
	if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 10, Term: 2}); err != nil {
		t.Fatalf("SaveSnapshot(1, 1, 10): %v", err)
	}
	if err := db.RemoveNodeData(2, 1); err != nil {
		t.Fatalf("RemoveNodeData(2, 1): %v", err)
	}
	for _, tc := range []struct {
		name    string
		shardID uint64
		index   uint64
		want    error
	}{
		{"retired replica", 2, 11, logdb.ErrReplicaRetired},
		{"older than the stored snapshot", 1, 5, logdb.ErrSnapshotOutOfDate},
		{"at the stored snapshot", 1, 10, logdb.ErrSnapshotOutOfDate},
		{"newer than the stored snapshot", 1, 11, hardstate.ErrUnsupportedSnapshotCompression},
		{"unknown replica", 3, 11, hardstate.ErrUnsupportedSnapshotCompression},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ss := logdb.Snapshot{Index: tc.index, Term: 2, Compression: unknownCompression}
			if err := db.SaveSnapshot(tc.shardID, 1, ss); !errors.Is(err, tc.want) {
				t.Fatalf("SaveSnapshot(%d, 1, %d) = %v, want %v", tc.shardID, tc.index, err, tc.want)
			}
		})
	}
	if nd, err := db.readNode(3, 1); err != nil || nd != nil {
		t.Fatalf("readNode(3, 1) after a refusal = %v, %v; want no node", nd, err)
	}
	if ss, err := db.GetSnapshot(1, 1); err != nil || ss.Index != 10 {
		t.Fatalf("GetSnapshot(1, 1) = index %d, %v; want 10, nil", ss.Index, err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := db.refuseCompression(1, 1, 11); !errors.Is(err, logdb.ErrClosed) {
		t.Fatalf("refuseCompression after Close = %v, want ErrClosed", err)
	}
}

// TestSaveState_UnknownCompressionStaleInBatch checks that SaveState ignores a
// stale snapshot of unknown compression, and that only the stored snapshot and
// earlier updates for the same replica make one stale.
func TestSaveState_UnknownCompressionStaleInBatch(t *testing.T) {
	update := func(shardID, replicaID, index uint64, unknown bool) logdb.Update {
		ss := logdb.Snapshot{Index: index, Term: 2}
		if unknown {
			ss.Compression = unknownCompression
		}
		return logdb.Update{ShardID: shardID, ReplicaID: replicaID, Snapshot: ss}
	}
	for _, tc := range []struct {
		name    string
		updates []logdb.Update
		refused bool
		index   uint64 // stored for (1, 1) afterwards
	}{
		{"at the stored snapshot", []logdb.Update{update(1, 1, 10, true)}, false, 10},
		{"newer than the stored snapshot", []logdb.Update{update(1, 1, 11, true)}, true, 10},
		{"older than an earlier update", []logdb.Update{update(1, 1, 12, false), update(1, 1, 11, true)}, false, 12},
		{"newer than an earlier update", []logdb.Update{update(1, 1, 11, false), update(1, 1, 12, true)}, true, 10},
		{"earlier update of another replica", []logdb.Update{update(1, 2, 12, false), update(1, 1, 11, true)}, true, 10},
		{"earlier update of another shard", []logdb.Update{update(2, 1, 12, false), update(1, 1, 11, true)}, true, 10},
		{"later update", []logdb.Update{update(1, 1, 11, true), update(1, 1, 12, false)}, true, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := New()
			if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 10, Term: 2}); err != nil {
				t.Fatalf("SaveSnapshot(1, 1, 10): %v", err)
			}
			err := db.SaveState(tc.updates)
			if tc.refused && !errors.Is(err, hardstate.ErrUnsupportedSnapshotCompression) {
				t.Fatalf("SaveState = %v, want ErrUnsupportedSnapshotCompression", err)
			}
			if !tc.refused && err != nil {
				t.Fatalf("SaveState = %v, want nil", err)
			}
			ss, err := db.GetSnapshot(1, 1)
			if err != nil || ss.Index != tc.index || ss.Compression != 0 {
				t.Fatalf("GetSnapshot = index %d compression %d, %v; want %d, 0, nil", ss.Index, ss.Compression, err, tc.index)
			}
		})
	}
}
