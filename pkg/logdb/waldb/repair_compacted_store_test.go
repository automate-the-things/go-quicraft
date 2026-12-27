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

package waldb

import (
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestRepair_KeepsCompactionFloorAndSnapshotRecord repairs a store that was
// compacted before it was damaged. The record of the compaction floor is above
// the damage and is destroyed with it, so the floor file is the only copy
// left; the snapshot record is below the damage and has to survive too.
func TestRepair_KeepsCompactionFloorAndSnapshotRecord(t *testing.T) {
	const (
		shardID       = uint64(1)
		replicaID     = uint64(1)
		snapshotIndex = uint64(40)
		lastSaved     = uint64(80)
		blockSize     = 1024
	)
	key := nodeKey{ShardID: shardID, ReplicaID: replicaID}
	dir := t.TempDir()
	db := floorTestDB(t, dir)
	defer func() { db.Close() }()

	saveFloorTestEntries(t, db, shardID, replicaID, 1, snapshotIndex)
	if err := db.SaveSnapshot(shardID, replicaID, snapshotWithMembership(snapshotIndex)); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	saveFloorTestEntries(t, db, shardID, replicaID, snapshotIndex+1, lastSaved)

	// The floor and the next index share a segment, so compaction leaves
	// entries on disk that only the floor hides.
	floor := uint64(36)
	for segmentOf(t, db, shardID, replicaID, floor) != segmentOf(t, db, shardID, replicaID, floor+1) {
		floor--
	}
	if err := db.RemoveEntriesTo(shardID, replicaID, floor); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if err := db.Compact(shardID, replicaID); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	// Damage the first segment above both the snapshot record and entry 41.
	shard := db.getShard(shardID)
	shard.mu.Lock()
	meta, active := shard.metaSegments[key], shard.activeSegmentID
	shard.mu.Unlock()
	if !meta.hasSnapshot || !meta.hasCompact {
		t.Fatalf("snapshot record present %v, floor record present %v; want both",
			meta.hasSnapshot, meta.hasCompact)
	}
	kept := max(meta.snapshot, segmentOf(t, db, shardID, replicaID, snapshotIndex+1))
	var damaged uint64
	for i := snapshotIndex + 2; i <= lastSaved; i++ {
		if seg := segmentOf(t, db, shardID, replicaID, i); seg > kept {
			damaged = seg
			break
		}
	}
	if damaged <= kept || damaged >= active || damaged >= meta.compact {
		t.Fatalf("segments out of order: kept %d, damaged %d, floor record %d, last %d",
			kept, damaged, meta.compact, active)
	}
	damagedPath := segmentPath(db, shardID, damaged)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	flipByteAt(t, damagedPath, blockSize+100)

	opts := []Option{WithBlockSize(blockSize), WithMaxFileSize(4096), WithNoSync(true)}
	refused, err := Open(dir, opts...)
	if err == nil {
		refused.Close()
		t.Fatal("Open accepted a damaged segment")
	}
	var corrupt *SegmentCorruptionError
	if !errors.As(err, &corrupt) {
		t.Fatalf("Open = %v, want a *SegmentCorruptionError", err)
	}
	if corrupt.SegmentID != damaged {
		t.Fatalf("Open reports segment %d as damaged, want %d", corrupt.SegmentID, damaged)
	}
	if _, err := Repair(dir, RepairTarget{
		ShardIndex: corrupt.ShardIndex,
		SegmentID:  corrupt.SegmentID,
		TruncateAt: corrupt.CleanEnd,
	}, opts...); err != nil {
		t.Fatalf("Repair: %v", err)
	}

	// check verifies the floor, the entries above it and the snapshot, and
	// returns the last index the store holds.
	check := func(when string) uint64 {
		t.Helper()
		got, err := db.CompactedTo(shardID, replicaID)
		if err != nil {
			t.Fatalf("%s: CompactedTo: %v", when, err)
		}
		if got != floor {
			t.Fatalf("%s: CompactedTo = %d, want the floor %d", when, got, floor)
		}
		first, count, err := db.EntryRange(shardID, replicaID)
		if err != nil {
			t.Fatalf("%s: EntryRange: %v", when, err)
		}
		last := first + count - 1
		if count == 0 || first != floor+1 || last <= snapshotIndex || last >= lastSaved {
			t.Fatalf("%s: EntryRange = first %d, count %d; want entries from %d to an index in [%d, %d)",
				when, first, count, floor+1, snapshotIndex+1, lastSaved)
		}
		assertFloorReads(t, db, shardID, replicaID, floor, last)
		snap, err := db.GetSnapshot(shardID, replicaID)
		if err != nil {
			t.Fatalf("%s: GetSnapshot: %v", when, err)
		}
		if want := snapshotWithMembership(snapshotIndex); !reflect.DeepEqual(snap, want) {
			t.Fatalf("%s: GetSnapshot = %+v, want %+v", when, snap, want)
		}
		return last
	}

	db = floorTestDB(t, dir)
	last := check("after the repair")

	err = db.SaveEntries(shardID, replicaID, makeEntries(floor, 1, 1))
	var below *logdb.EntriesBelowCompactionFloorError
	if !errors.As(err, &below) {
		t.Fatalf("SaveEntries at the floor %d = %v, want a *logdb.EntriesBelowCompactionFloorError", floor, err)
	}
	saveFloorTestEntries(t, db, shardID, replicaID, last+1, last+1)

	if err := db.Close(); err != nil {
		t.Fatalf("Close after the repair: %v", err)
	}
	db = floorTestDB(t, dir)
	if got := check("after another restart"); got != last+1 {
		t.Fatalf("last index after another restart = %d, want the entry saved after the repair, %d", got, last+1)
	}
}
