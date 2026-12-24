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
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// relocateKeepsRecordsFilled fails if any field of the struct v is zero: a
// record field left out here could be lost without the test noticing.
func relocateKeepsRecordsFilled(t *testing.T, v any) {
	t.Helper()
	rv := reflect.ValueOf(v)
	for i := range rv.NumField() {
		if rv.Field(i).IsZero() {
			t.Fatalf("test record %T leaves field %s zero", v, rv.Type().Field(i).Name)
		}
	}
}

// TestRelocateKeepsRecords_OnlyPathsChange: a relocation replaces the
// bootstrap record's DataDir and the snapshot record's Filepath, and leaves
// every other field of both records and the hard state as they were, at once
// and after a reopen.
func TestRelocateKeepsRecords_OnlyPathsChange(t *testing.T) {
	const shardID, replicaID = uint64(7), uint64(2)
	forEachReopenableBackend(t, func(t *testing.T, r *reopener) {
		membership := identityMembership()
		membership.WireVersion = 2
		boot := logdb.Bootstrap{
			Addresses: map[uint64]string{1: "10.0.0.1:5001", 2: "10.0.0.2:5001"},
			Join:      true,
			Type:      3,
			DataDir:   "/old",
		}
		state := logdb.State{Term: 6, Vote: 1, Commit: 42, VoteWindow: 1500}
		snap := logdb.Snapshot{
			Index:       40,
			Term:        5,
			Membership:  membership,
			Filepath:    "/old/snapshot-40",
			FileSize:    99,
			OnDiskIndex: 38,
			Epoch:       4,
			Compression: config.Snappy,
		}
		for _, v := range []any{boot, state, snap, membership} {
			relocateKeepsRecordsFilled(t, v)
		}

		check := func(when string, db logdb.LogDB) {
			t.Helper()
			gotBoot, ok, err := db.GetBootstrap(shardID, replicaID)
			if err != nil || !ok || !reflect.DeepEqual(gotBoot, boot) {
				t.Fatalf("%s: GetBootstrap = %+v ok=%v err=%v, want %+v", when, gotBoot, ok, err, boot)
			}
			gotState, err := readHardState(db, shardID, replicaID)
			if err != nil || !reflect.DeepEqual(gotState, state) {
				t.Fatalf("%s: hard state = %+v err=%v, want %+v", when, gotState, err, state)
			}
			gotSnap, err := db.GetSnapshot(shardID, replicaID)
			if err != nil || !reflect.DeepEqual(gotSnap, snap) {
				t.Fatalf("%s: GetSnapshot = %+v err=%v, want %+v", when, gotSnap, err, snap)
			}
		}

		db := r.DB()
		if err := db.SaveBootstrap(shardID, replicaID, boot); err != nil {
			t.Fatalf("SaveBootstrap: %v", err)
		}
		if err := db.SaveState([]logdb.Update{{ShardID: shardID, ReplicaID: replicaID, State: state}}); err != nil {
			t.Fatalf("SaveState: %v", err)
		}
		if err := db.SaveSnapshot(shardID, replicaID, snap); err != nil {
			t.Fatalf("SaveSnapshot: %v", err)
		}
		db = r.Reopen(t)
		check("before the relocation", db)

		if err := db.RelocateNode(shardID, replicaID, "/new", "/new/snapshot-40"); err != nil {
			t.Fatalf("RelocateNode: %v", err)
		}
		boot.DataDir = "/new"
		snap.Filepath = "/new/snapshot-40"
		check("after the relocation", db)
		check("after the relocation and a reopen", r.Reopen(t))
	})
}
