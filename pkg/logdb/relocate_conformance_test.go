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
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestRelocateNode_SameAsWAL runs one relocation sequence against memdb and
// waldb, reopening waldb between steps, so both backends refuse the same
// inputs and change the same two fields and nothing else.
func TestRelocateNode_SameAsWAL(t *testing.T) {
	const shardID, replicaID = uint64(7), uint64(2)
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		db := r.DB()

		// No bootstrap record: nothing to relocate.
		if err := db.RelocateNode(shardID, replicaID, "/new", ""); !errors.Is(err, logdb.ErrNoBootstrap) {
			t.Fatalf("RelocateNode without bootstrap = %v, want ErrNoBootstrap", err)
		}
		if _, ok, err := db.GetBootstrap(shardID, replicaID); err != nil || ok {
			t.Fatalf("GetBootstrap after refused relocation = ok %v, err %v; want absent", ok, err)
		}

		// A node that joined before joins were recorded: a snapshot record
		// naming a file and no bootstrap record. Its path relocates alone,
		// and no bootstrap record appears.
		const legacyReplica = replicaID + 1
		legacy := logdb.Snapshot{Index: 9, Term: 2, Filepath: "/old/legacy-snap"}
		if err := db.SaveSnapshot(shardID, legacyReplica, legacy); err != nil {
			t.Fatalf("SaveSnapshot (legacy): %v", err)
		}
		if err := db.RelocateNode(shardID, legacyReplica, "/new", "/new/legacy-snap"); err != nil {
			t.Fatalf("RelocateNode of a legacy node: %v", err)
		}
		db = r.Reopen(t)
		if _, ok, err := db.GetBootstrap(shardID, legacyReplica); err != nil || ok {
			t.Fatalf("GetBootstrap after a legacy relocation = ok %v, err %v; want absent", ok, err)
		}
		if ss, err := db.GetSnapshot(shardID, legacyReplica); err != nil || ss.Filepath != "/new/legacy-snap" || ss.Index != 9 {
			t.Fatalf("GetSnapshot after a legacy relocation = %+v, %v; want /new/legacy-snap at 9", ss, err)
		}

		boot := logdb.Bootstrap{Addresses: map[uint64]string{1: "a:1", 2: "b:2"}, Type: 3, DataDir: "/old"}
		if err := db.SaveBootstrap(shardID, replicaID, boot); err != nil {
			t.Fatalf("SaveBootstrap: %v", err)
		}

		// Without a snapshot, a snapshot path is refused and changes nothing.
		if err := db.RelocateNode(shardID, replicaID, "/new", "/new/snap"); !errors.Is(err, logdb.ErrRelocateSnapshotPath) {
			t.Fatalf("RelocateNode with a path and no snapshot = %v, want ErrRelocateSnapshotPath", err)
		}
		db = r.Reopen(t)
		assertBootstrap(t, db, shardID, replicaID, boot)
		if err := db.RelocateNode(shardID, replicaID, "/mid", ""); err != nil {
			t.Fatalf("RelocateNode without snapshot: %v", err)
		}
		db = r.Reopen(t)
		boot.DataDir = "/mid"
		assertBootstrap(t, db, shardID, replicaID, boot)
		if _, err := db.GetSnapshot(shardID, replicaID); !errors.Is(err, logdb.ErrNoSnapshot) {
			t.Fatalf("GetSnapshot after relocation without snapshot = %v, want ErrNoSnapshot", err)
		}

		snap := logdb.Snapshot{Index: 4, Term: 2, Filepath: "/mid/snapshot-4", FileSize: 99}
		if err := db.SaveSnapshot(shardID, replicaID, snap); err != nil {
			t.Fatalf("SaveSnapshot: %v", err)
		}
		snap, err := db.GetSnapshot(shardID, replicaID)
		if err != nil {
			t.Fatalf("GetSnapshot: %v", err)
		}

		// With a snapshot, no path is refused and changes nothing.
		if err := db.RelocateNode(shardID, replicaID, "/new", ""); !errors.Is(err, logdb.ErrRelocateSnapshotPath) {
			t.Fatalf("RelocateNode without a path for a snapshot = %v, want ErrRelocateSnapshotPath", err)
		}
		db = r.Reopen(t)
		assertBootstrap(t, db, shardID, replicaID, boot)
		assertSnapshot(t, db, shardID, replicaID, snap)

		// Both fields change together; nothing else does.
		if err := db.RelocateNode(shardID, replicaID, "/new", "/new/snapshot-4"); err != nil {
			t.Fatalf("RelocateNode: %v", err)
		}
		db = r.Reopen(t)
		boot.DataDir = "/new"
		snap.Filepath = "/new/snapshot-4"
		assertBootstrap(t, db, shardID, replicaID, boot)
		assertSnapshot(t, db, shardID, replicaID, snap)

		// "" is a stated directory, not "unchanged".
		if err := db.RelocateNode(shardID, replicaID, "", "/host/snapshot-4"); err != nil {
			t.Fatalf("RelocateNode to \"\": %v", err)
		}
		db = r.Reopen(t)
		boot.DataDir = ""
		snap.Filepath = "/host/snapshot-4"
		assertBootstrap(t, db, shardID, replicaID, boot)
		assertSnapshot(t, db, shardID, replicaID, snap)

		// A removed replica stays removed.
		if err := db.RemoveNodeData(shardID, replicaID); err != nil {
			t.Fatalf("RemoveNodeData: %v", err)
		}
		if err := db.RelocateNode(shardID, replicaID, "/new", "/new/snapshot-4"); !errors.Is(err, logdb.ErrReplicaRetired) {
			t.Fatalf("RelocateNode of a removed replica = %v, want ErrReplicaRetired", err)
		}
		db = r.Reopen(t)
		if _, ok, err := db.GetBootstrap(shardID, replicaID); err != nil || ok {
			t.Fatalf("GetBootstrap of a removed replica = ok %v, err %v; want absent", ok, err)
		}
	})
}

func assertBootstrap(t *testing.T, db logdb.LogDB, shardID, replicaID uint64, want logdb.Bootstrap) {
	t.Helper()
	got, ok, err := db.GetBootstrap(shardID, replicaID)
	if err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Fatalf("GetBootstrap = %+v ok=%v err=%v, want %+v", got, ok, err, want)
	}
}

func assertSnapshot(t *testing.T, db logdb.LogDB, shardID, replicaID uint64, want logdb.Snapshot) {
	t.Helper()
	got, err := db.GetSnapshot(shardID, replicaID)
	// Replay turns empty membership maps into allocated ones, so the fields
	// are compared one by one; Membership and Compression are not compared.
	if err != nil || got.Index != want.Index || got.Term != want.Term ||
		got.Filepath != want.Filepath || got.FileSize != want.FileSize ||
		got.OnDiskIndex != want.OnDiskIndex || got.Epoch != want.Epoch {
		t.Fatalf("GetSnapshot = %+v err=%v, want %+v", got, err, want)
	}
}
