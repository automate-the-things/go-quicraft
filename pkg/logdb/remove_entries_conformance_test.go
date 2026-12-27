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

package logdb_test

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestConformanceRemoveEntriesToZeroChangesNothing pins the RemoveEntriesTo
// rule that an index at or below the floor changes nothing, at the floor every
// node starts with: 0. On a node the store has not seen, the call leaves the
// node unlisted and its log still starts at index 1. On a retired node it is
// still refused.
func TestConformanceRemoveEntriesToZeroChangesNothing(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		const shardID, replicaID = 7, 1
		if err := db.RemoveEntriesTo(shardID, replicaID, 0); err != nil {
			t.Fatalf("RemoveEntriesTo(0) on an unknown node: %v", err)
		}
		nodes, err := db.ListNodeInfo()
		if err != nil {
			t.Fatalf("ListNodeInfo: %v", err)
		}
		for _, ni := range nodes {
			if ni.ShardID == shardID && ni.ReplicaID == replicaID {
				t.Fatalf("RemoveEntriesTo(0) made the store list unknown node %d/%d", shardID, replicaID)
			}
		}
		if err := db.SaveState([]logdb.Update{{
			ShardID: shardID, ReplicaID: replicaID,
			Entries: []logdb.Entry{{Index: 1, Term: 1, Cmd: []byte("one")}},
		}}); err != nil {
			t.Fatalf("SaveState from index 1 after RemoveEntriesTo(0): %v", err)
		}
		first, n, err := db.EntryRange(shardID, replicaID)
		if err != nil || first != 1 || n != 1 {
			t.Fatalf("EntryRange = (%d, %d, %v), want (1, 1, nil)", first, n, err)
		}

		const retiredShard = 8
		if err := db.SaveState([]logdb.Update{{
			ShardID: retiredShard, ReplicaID: replicaID,
			Entries: []logdb.Entry{{Index: 1, Term: 1}},
		}}); err != nil {
			t.Fatalf("SaveState on the node to retire: %v", err)
		}
		if err := db.RemoveNodeData(retiredShard, replicaID); err != nil {
			t.Fatalf("RemoveNodeData: %v", err)
		}
		if err := db.RemoveEntriesTo(retiredShard, replicaID, 0); !errors.Is(err, logdb.ErrReplicaRetired) {
			t.Fatalf("RemoveEntriesTo(0) on a retired node = %v, want ErrReplicaRetired", err)
		}
	})
}
