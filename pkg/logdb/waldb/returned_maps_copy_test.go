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
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// returnedMapsSnapshot builds a snapshot whose membership has two keys in each
// of its six maps. Every call returns new maps.
func returnedMapsSnapshot() logdb.Snapshot {
	return logdb.Snapshot{
		Index:    10,
		Term:     2,
		Filepath: "/snap.dat",
		Membership: logdb.Membership{
			ConfigChangeID:    10,
			Addresses:         map[uint64]string{1: "a1", 2: "a2"},
			Observers:         map[uint64]string{3: "o3", 4: "o4"},
			Witnesses:         map[uint64]string{5: "w5", 6: "w6"},
			Removed:           map[uint64]bool{7: true, 8: true},
			Identities:        map[uint64]string{1: "spki:one", 2: "spki:two"},
			RemovedIdentities: map[uint64]string{7: "spki:seven", 8: "spki:eight"},
		},
	}
}

// scribbleReturnedMap changes one key of m, deletes the others and adds one.
func scribbleReturnedMap[V any](m map[uint64]V, changed V) {
	first := true
	for k := range m {
		if first {
			m[k] = changed
			first = false
			continue
		}
		delete(m, k)
	}
	m[99] = changed
}

func TestReadState_ReturnsAMembershipCopy(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(1)
	db := openTestDB(t)
	state := logdb.State{Term: 2, Vote: 1, Commit: 10}
	if err := db.SaveNodeState(shardID, replicaID, state); err != nil {
		t.Fatalf("SaveNodeState: %v", err)
	}
	if err := db.SaveSnapshot(shardID, replicaID, returnedMapsSnapshot()); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	want := returnedMapsSnapshot()

	_, m, err := db.ReadState(shardID, replicaID)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if !reflect.DeepEqual(m, want.Membership) {
		t.Fatalf("ReadState membership = %+v, want %+v", m, want.Membership)
	}
	scribbleReturnedMap(m.Addresses, "changed")
	scribbleReturnedMap(m.Observers, "changed")
	scribbleReturnedMap(m.Witnesses, "changed")
	scribbleReturnedMap(m.Removed, false)
	scribbleReturnedMap(m.Identities, "changed")
	scribbleReturnedMap(m.RemovedIdentities, "changed")

	gotState, again, err := db.ReadState(shardID, replicaID)
	if err != nil {
		t.Fatalf("second ReadState: %v", err)
	}
	if gotState != state {
		t.Fatalf("second ReadState state = %+v, want %+v", gotState, state)
	}
	if !reflect.DeepEqual(again, want.Membership) {
		t.Fatalf("second ReadState membership = %+v, want %+v", again, want.Membership)
	}
	snap, err := db.GetSnapshot(shardID, replicaID)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if !reflect.DeepEqual(snap, want) {
		t.Fatalf("GetSnapshot = %+v, want %+v", snap, want)
	}
}

func TestGetBootstrap_ReturnsACopy(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(1)
	newBootstrap := func() logdb.Bootstrap {
		return logdb.Bootstrap{Addresses: map[uint64]string{1: "a1", 2: "a2"}, Type: 1}
	}
	db := openTestDB(t)
	assertSaved := func(when string) logdb.Bootstrap {
		t.Helper()
		got, ok, err := db.GetBootstrap(shardID, replicaID)
		if err != nil || !ok {
			t.Fatalf("GetBootstrap %s: found %v, error %v", when, ok, err)
		}
		if want := newBootstrap(); !reflect.DeepEqual(got, want) {
			t.Fatalf("GetBootstrap %s = %+v, want %+v", when, got, want)
		}
		return got
	}

	saved := newBootstrap()
	if err := db.SaveBootstrap(shardID, replicaID, saved); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	scribbleReturnedMap(saved.Addresses, "changed")
	got := assertSaved("after the saved map changed")
	scribbleReturnedMap(got.Addresses, "changed")
	assertSaved("after the returned map changed")
}
