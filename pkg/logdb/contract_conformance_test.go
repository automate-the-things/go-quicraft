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

// Shared tests for the rules of the LogDB interface comments that the
// conformance suite in conformance_test.go does not already cover. Each runs
// against both built-in stores.

package logdb_test

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/internal/hardstate"
)

// TestConformanceRemoveEntriesToUnknownNodeRecordsTheFloor pins that
// RemoveEntriesTo on a node the store has not seen records the floor: a read
// at or below it is compacted and a write at or below it is refused.
func TestConformanceRemoveEntriesToUnknownNodeRecordsTheFloor(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		if err := db.RemoveEntriesTo(7, 7, 5); err != nil {
			t.Fatalf("RemoveEntriesTo unknown node: %v", err)
		}
		if _, _, err := db.IterateEntries(nil, 0, 7, 7, 5, 6, 0); !errors.Is(err, logdb.ErrCompacted) {
			t.Fatalf("IterateEntries at the floor = %v, want ErrCompacted", err)
		}
		err := db.SaveState([]logdb.Update{{ShardID: 7, ReplicaID: 7,
			Entries: []logdb.Entry{{Index: 5, Term: 1}}}})
		if !errors.Is(err, logdb.ErrEntriesBelowCompactionFloor) {
			t.Fatalf("SaveState at the floor = %v, want ErrEntriesBelowCompactionFloor", err)
		}
		saveEntries(t, db, 7, 7, 6, 1, 4)
		got, _, err := db.IterateEntries(nil, 0, 7, 7, 6, 7, 0)
		if err != nil || len(got) != 1 {
			t.Fatalf("IterateEntries above the floor = %d entries, %v; want 1, nil", len(got), err)
		}
	})
}

// TestConformanceRemoveEntriesToRetiredNodeIsRefused pins that the floor is
// not recorded for a node RemoveNodeData retired.
func TestConformanceRemoveEntriesToRetiredNodeIsRefused(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		saveEntries(t, db, 8, 8, 1, 3, 4)
		if err := db.RemoveNodeData(8, 8); err != nil {
			t.Fatalf("RemoveNodeData: %v", err)
		}
		if err := db.RemoveEntriesTo(8, 8, 5); !errors.Is(err, logdb.ErrReplicaRetired) {
			t.Fatalf("RemoveEntriesTo retired node = %v, want ErrReplicaRetired", err)
		}
	})
}

// TestConformanceRemoveEntriesToPastTheLastEntry pins that the floor may be
// set above the last stored entry: every entry is gone, reads to the floor
// are compacted, and the log goes on above it.
func TestConformanceRemoveEntriesToPastTheLastEntry(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		saveEntries(t, db, 1, 1, 1, 3, 4)
		if err := db.RemoveEntriesTo(1, 1, 10); err != nil {
			t.Fatalf("RemoveEntriesTo(10): %v", err)
		}
		if _, _, err := db.IterateEntries(nil, 0, 1, 1, 4, 11, 0); !errors.Is(err, logdb.ErrCompacted) {
			t.Fatalf("IterateEntries below the floor = %v, want ErrCompacted", err)
		}
		saveEntries(t, db, 1, 1, 11, 2, 4)
		got, _, err := db.IterateEntries(nil, 0, 1, 1, 11, 13, 0)
		if err != nil || len(got) != 2 {
			t.Fatalf("IterateEntries above the floor = %d entries, %v; want 2, nil", len(got), err)
		}
	})
}

// TestConformanceIterateEntriesLowZeroUnknownNode pins that low 0 is at or
// below every node's floor, a node the store has not seen included.
func TestConformanceIterateEntriesLowZeroUnknownNode(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		if _, _, err := db.IterateEntries(nil, 0, 99, 99, 0, 5, 0); !errors.Is(err, logdb.ErrCompacted) {
			t.Fatalf("IterateEntries low 0 unknown node = %v, want ErrCompacted", err)
		}
	})
}

// TestConformanceMaxSizeBudgetAlreadyUsed pins that the "at least one entry"
// rule holds for an empty input slice only: a non-empty input whose size has
// used the budget gets nothing appended, and no error.
func TestConformanceMaxSizeBudgetAlreadyUsed(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		const cmdSize = 100
		perEntry := uint64(logdb.EntryOverheadBytes + cmdSize)
		saveEntries(t, db, 1, 1, 1, 3, cmdSize)

		in := []logdb.Entry{{Index: 1, Term: 1}}
		got, size, err := db.IterateEntries(in, perEntry, 1, 1, 2, 4, perEntry)
		if err != nil {
			t.Fatalf("IterateEntries: %v", err)
		}
		if len(got) != 1 || size != perEntry {
			t.Fatalf("got %d entries, size %d; want the input unchanged (1, %d)", len(got), size, perEntry)
		}
	})
}

// TestConformanceSaveSnapshotRefusesNotNewer pins that SaveSnapshot refuses a
// snapshot at index 0, at the stored index, or older, and that a snapshot
// newer than the log leaves the older entries in place.
func TestConformanceSaveSnapshotRefusesNotNewer(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 0, Term: 1}); !errors.Is(err, logdb.ErrSnapshotOutOfDate) {
			t.Fatalf("SaveSnapshot index 0 = %v, want ErrSnapshotOutOfDate", err)
		}
		saveEntries(t, db, 1, 1, 1, 5, 4)
		if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 10, Term: 2}); err != nil {
			t.Fatalf("SaveSnapshot(10): %v", err)
		}
		for _, idx := range []uint64{10, 5} {
			if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: idx, Term: 2}); !errors.Is(err, logdb.ErrSnapshotOutOfDate) {
				t.Fatalf("SaveSnapshot(%d) after 10 = %v, want ErrSnapshotOutOfDate", idx, err)
			}
		}
		ss, err := db.GetSnapshot(1, 1)
		if err != nil || ss.Index != 10 {
			t.Fatalf("GetSnapshot = index %d, %v; want 10, nil", ss.Index, err)
		}
		got, _, err := db.IterateEntries(nil, 0, 1, 1, 1, 6, 0)
		if err != nil || len(got) != 5 {
			t.Fatalf("entries below the snapshot = %d, %v; want 5, nil", len(got), err)
		}
	})
}

// TestConformanceStaleSnapshotWithUnknownCompression gives a snapshot both
// faults. Staleness comes first: SaveSnapshot returns ErrSnapshotOutOfDate and
// SaveState ignores the snapshot. A newer one is refused for its compression
// and leaves nothing behind.
func TestConformanceStaleSnapshotWithUnknownCompression(t *testing.T) {
	const unknown = 0xFFFF
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 10, Term: 2, Compression: unknown})
		if !errors.Is(err, hardstate.ErrUnsupportedSnapshotCompression) {
			t.Fatalf("SaveSnapshot on a fresh replica = %v, want ErrUnsupportedSnapshotCompression", err)
		}
		if infos, err := db.ListNodeInfo(); err != nil || len(infos) != 0 {
			t.Fatalf("ListNodeInfo after a refusal = %v, %v; want none", infos, err)
		}
		if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 10, Term: 2}); err != nil {
			t.Fatalf("SaveSnapshot(10): %v", err)
		}
		save := func(snaps ...logdb.Snapshot) error {
			updates := make([]logdb.Update, len(snaps))
			for i, snap := range snaps {
				updates[i] = logdb.Update{ShardID: 1, ReplicaID: 1, Snapshot: snap}
			}
			return db.SaveState(updates)
		}
		for _, idx := range []uint64{10, 5} {
			stale := logdb.Snapshot{Index: idx, Term: 2, Compression: unknown}
			if err := db.SaveSnapshot(1, 1, stale); !errors.Is(err, logdb.ErrSnapshotOutOfDate) {
				t.Fatalf("SaveSnapshot(%d) after 10 = %v, want ErrSnapshotOutOfDate", idx, err)
			}
			if err := save(stale); err != nil {
				t.Fatalf("SaveState with stale snapshot %d = %v, want nil", idx, err)
			}
		}
		newer := logdb.Snapshot{Index: 11, Term: 2, Compression: unknown}
		if err := db.SaveSnapshot(1, 1, newer); !errors.Is(err, hardstate.ErrUnsupportedSnapshotCompression) {
			t.Fatalf("SaveSnapshot(11) = %v, want ErrUnsupportedSnapshotCompression", err)
		}
		if err := save(newer); !errors.Is(err, hardstate.ErrUnsupportedSnapshotCompression) {
			t.Fatalf("SaveState(11) = %v, want ErrUnsupportedSnapshotCompression", err)
		}
		// Stale against an earlier update of the same batch.
		if err := save(logdb.Snapshot{Index: 12, Term: 2}, newer); err != nil {
			t.Fatalf("SaveState(12, 11) = %v, want nil", err)
		}
		ss, err := db.GetSnapshot(1, 1)
		if err != nil || ss.Index != 12 || ss.Compression != 0 {
			t.Fatalf("GetSnapshot = index %d compression %d, %v; want 12, 0, nil", ss.Index, ss.Compression, err)
		}
	})
}

// TestConformanceOverwriteTruncates pins that an Update whose first entry is
// already stored replaces everything from that index on: the old higher
// entries are gone from IterateEntries and EntryRange.
func TestConformanceOverwriteTruncates(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		saveEntries(t, db, 1, 1, 1, 10, 4)
		if err := db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, Entries: []logdb.Entry{
			{Index: 5, Term: 2}, {Index: 6, Term: 2},
		}}}); err != nil {
			t.Fatalf("SaveState overwrite: %v", err)
		}
		got, _, err := db.IterateEntries(nil, 0, 1, 1, 1, 11, 0)
		if err != nil {
			t.Fatalf("IterateEntries: %v", err)
		}
		if len(got) != 6 || got[5].Index != 6 || got[5].Term != 2 || got[3].Term != 1 {
			t.Fatalf("log after overwrite = %d entries, want 1..4 term 1 then 5..6 term 2", len(got))
		}
		if _, _, err := db.IterateEntries(nil, 0, 1, 1, 7, 11, 0); !errors.Is(err, logdb.ErrUnavailable) {
			t.Fatalf("IterateEntries past the overwrite = %v, want ErrUnavailable", err)
		}
		first, n, err := db.EntryRange(1, 1)
		if err != nil || first != 1 || n != 6 {
			t.Fatalf("EntryRange = (%d, %d, %v), want (1, 6, nil)", first, n, err)
		}
	})
}

// TestConformanceSaveStateIndexZeroIsRefused pins that an entry at index 0 is
// refused on a node with no recorded floor: every floor starts at 0 and a log
// starts at index 1. The whole batch is refused, the update before the bad
// one included, and a later write from index 1 is stored.
func TestConformanceSaveStateIndexZeroIsRefused(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		err := db.SaveState([]logdb.Update{
			{ShardID: 1, ReplicaID: 1, Entries: []logdb.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}},
			{ShardID: 2, ReplicaID: 1, Entries: []logdb.Entry{{Index: 0, Term: 1}, {Index: 1, Term: 1}}},
		})
		var below *logdb.EntriesBelowCompactionFloorError
		if !errors.As(err, &below) {
			t.Fatalf("SaveState from index 0 = %v, want *logdb.EntriesBelowCompactionFloorError", err)
		}
		if below.ShardID != 2 || below.ReplicaID != 1 || below.FirstIndex != 0 || below.CompactedTo != 0 {
			t.Fatalf("refusal = %+v, want shard 2 replica 1, first index 0, floor 0", *below)
		}
		for _, shardID := range []uint64{1, 2} {
			if _, n, err := db.EntryRange(shardID, 1); err != nil || n != 0 {
				t.Fatalf("EntryRange(%d, 1) after the refused batch = %d entries, %v, want 0, nil", shardID, n, err)
			}
		}
		if err := db.SaveState([]logdb.Update{{ShardID: 2, ReplicaID: 1, Entries: []logdb.Entry{
			{Index: 1, Term: 1}, {Index: 2, Term: 1},
		}}}); err != nil {
			t.Fatalf("SaveState from index 1 after the refusal: %v", err)
		}
		if first, n, err := db.EntryRange(2, 1); err != nil || first != 1 || n != 2 {
			t.Fatalf("EntryRange(2, 1) = (%d, %d, %v), want (1, 2, nil)", first, n, err)
		}
	})
}

// TestConformanceRemoveNodeDataRefusesLaterWrites pins that a node removed
// by RemoveNodeData takes no further record.
func TestConformanceRemoveNodeDataRefusesLaterWrites(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		saveEntries(t, db, 1, 1, 1, 3, 4)
		if err := db.RemoveNodeData(1, 1); err != nil {
			t.Fatalf("RemoveNodeData: %v", err)
		}
		if removed, err := db.NodeRemoved(1, 1); err != nil || !removed {
			t.Fatalf("NodeRemoved = %v, %v; want true, nil", removed, err)
		}
		nodes, err := db.ListNodeInfo()
		if err != nil {
			t.Fatalf("ListNodeInfo: %v", err)
		}
		for _, n := range nodes {
			if n == (logdb.NodeInfo{ShardID: 1, ReplicaID: 1}) {
				t.Fatalf("ListNodeInfo lists a removed node: %v", nodes)
			}
		}
		err = db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1,
			State: logdb.State{Term: 1}, Entries: []logdb.Entry{{Index: 1, Term: 1}}}})
		if !errors.Is(err, logdb.ErrReplicaRetired) {
			t.Fatalf("SaveState after RemoveNodeData = %v, want ErrReplicaRetired", err)
		}
		if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 5, Term: 1}); !errors.Is(err, logdb.ErrReplicaRetired) {
			t.Fatalf("SaveSnapshot after RemoveNodeData = %v, want ErrReplicaRetired", err)
		}
	})
}

// TestConformanceListNodeInfoSnapshotOrStateOnly pins that ListNodeInfo
// reports a node that holds only a snapshot, and one that holds only a hard
// state.
func TestConformanceListNodeInfoSnapshotOrStateOnly(t *testing.T) {
	forEachBackend(t, func(t *testing.T, db logdb.LogDB) {
		if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 5, Term: 1}); err != nil {
			t.Fatalf("SaveSnapshot: %v", err)
		}
		if err := db.SaveState([]logdb.Update{{ShardID: 2, ReplicaID: 2,
			State: logdb.State{Term: 1}}}); err != nil {
			t.Fatalf("SaveState: %v", err)
		}
		nodes, err := db.ListNodeInfo()
		if err != nil {
			t.Fatalf("ListNodeInfo: %v", err)
		}
		seen := make(map[logdb.NodeInfo]bool, len(nodes))
		for _, n := range nodes {
			seen[n] = true
		}
		for _, want := range []logdb.NodeInfo{{ShardID: 1, ReplicaID: 1}, {ShardID: 2, ReplicaID: 2}} {
			if !seen[want] {
				t.Fatalf("ListNodeInfo = %v, missing %v", nodes, want)
			}
		}
	})
}

// TestConformanceCompactionFloorSurvivesReopen pins that the floor outlives a
// restart, for a node with entries and for a node known only by its floor.
func TestConformanceCompactionFloorSurvivesReopen(t *testing.T) {
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		saveEntries(t, r.DB(), 1, 1, 1, 10, 4)
		if err := r.DB().RemoveEntriesTo(1, 1, 4); err != nil {
			t.Fatalf("RemoveEntriesTo(4): %v", err)
		}
		if err := r.DB().RemoveEntriesTo(3, 3, 7); err != nil {
			t.Fatalf("RemoveEntriesTo unknown node: %v", err)
		}
		r.Reopen(t)

		if _, _, err := r.DB().IterateEntries(nil, 0, 1, 1, 4, 11, 0); !errors.Is(err, logdb.ErrCompacted) {
			t.Fatalf("IterateEntries at the floor after reopen = %v, want ErrCompacted", err)
		}
		got, _, err := r.DB().IterateEntries(nil, 0, 1, 1, 5, 11, 0)
		if err != nil || len(got) != 6 {
			t.Fatalf("IterateEntries above the floor after reopen = %d, %v; want 6, nil", len(got), err)
		}
		if _, _, err := r.DB().IterateEntries(nil, 0, 3, 3, 7, 8, 0); !errors.Is(err, logdb.ErrCompacted) {
			t.Fatalf("unknown node's floor after reopen = %v, want ErrCompacted", err)
		}
	})
}
