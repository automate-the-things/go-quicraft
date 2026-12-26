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

package raft

import (
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestReconstructMembership_InitialMembershipAboveBootstrapIndexIsSkipped
// asserts that only the founding entry at BootstrapMembershipIndex sets the
// configuration: a founding entry at a later index is skipped, so it does not
// roll back the config changes committed before it.
func TestReconstructMembership_InitialMembershipAboveBootstrapIndexIsSkipped(t *testing.T) {
	founding, err := BuildInitialMembershipEntry(proto.Membership{
		Addresses: map[uint64]string{1: "addr1", 2: "addr2", 3: "addr3"},
	})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	misplaced := founding
	misplaced.Index = 3

	ms, err := ReconstructMembership([]proto.Entry{
		founding,
		{Index: 2, Term: 1, Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t,
			proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: "addr4"})},
		misplaced,
	})
	if err != nil {
		t.Fatalf("ReconstructMembership: %v", err)
	}
	want := map[uint64]string{1: "addr1", 2: "addr2", 3: "addr3", 4: "addr4"}
	if !reflect.DeepEqual(ms.Addresses, want) {
		t.Fatalf("voters = %v, want %v: the founding entry at index 3 replaced the configuration",
			ms.Addresses, want)
	}
	if ms.ConfigChangeID != 2 {
		t.Fatalf("ConfigChangeID = %d, want 2", ms.ConfigChangeID)
	}
}

// TestMembershipApply_RefusalDoesNotAdvanceConfigChangeID asserts that a
// config change the apply path refuses leaves the whole membership as it was,
// configChangeID included.
func TestMembershipApply_RefusalDoesNotAdvanceConfigChangeID(t *testing.T) {
	m := newMembership(proto.Membership{
		Addresses:         map[uint64]string{1: "addr1", 2: "addr2"},
		Observers:         map[uint64]string{4: "addr4"},
		Witnesses:         map[uint64]string{5: "addr5"},
		Removed:           map[uint64]bool{9: true},
		Identities:        map[uint64]string{1: "id1", 5: "id5"},
		RemovedIdentities: map[uint64]string{9: "id9"},
		ConfigChangeID:    42,
	})
	before := m.snapshot().toProto()

	for _, tc := range []struct {
		name  string
		cc    proto.ConfigChange
		index uint64
		want  error
	}{
		{
			name:  "add a witness as a voter",
			cc:    proto.ConfigChange{Type: proto.AddNode, ReplicaID: 5, Address: "addr5", NodeIdentity: "other"},
			index: 50,
			want:  ErrNodeAlreadyExists,
		},
		{
			name:  "remove a replica that is not a member",
			cc:    proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: 7},
			index: 51,
			want:  ErrNodeNotFound,
		},
	} {
		if err := m.apply(tc.cc, tc.index); !errors.Is(err, tc.want) {
			t.Fatalf("%s: apply = %v, want %v", tc.name, err, tc.want)
		}
		if m.configChangeID != 42 {
			t.Fatalf("%s: configChangeID = %d after the refusal, want 42", tc.name, m.configChangeID)
		}
		if after := m.snapshot().toProto(); !reflect.DeepEqual(after, before) {
			t.Fatalf("%s: membership = %+v after the refusal, want %+v", tc.name, after, before)
		}
	}
}
