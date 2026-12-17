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
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// observerSnapshotStep delivers an install snapshot naming m to an observer
// replica self that follows leader 1.
func observerSnapshotStep(t *testing.T, self uint64, m proto.Membership) (*raft, error) {
	t.Helper()
	r := newTestRaft(self)
	r.setObserver(true)
	r.becomeFollower(1, 1)
	err := r.step(proto.Message{
		Type:     proto.InstallSnapshot,
		Origin:   proto.OriginLocal,
		From:     1,
		To:       self,
		Term:     1,
		Snapshot: proto.Snapshot{Index: 10, Term: 1, Membership: m},
	})
	return r, err
}

// TestObserverSnapshotOfFullShardIsAccepted checks that an observer of a shard
// with the maximum number of voters catches up through a snapshot: it holds no
// ackBits position of its own, so the snapshot count does not add one for it,
// as the applied-membership count does not. A membership with one voter more
// is still refused.
func TestObserverSnapshotOfFullShardIsAccepted(t *testing.T) {
	voters := func(n int) map[uint64]string {
		addrs := make(map[uint64]string, n)
		for id := uint64(1); id <= uint64(n); id++ {
			addrs[id] = fmt.Sprintf("addr%d", id)
		}
		return addrs
	}

	t.Run("listed observer of 64 voters", func(t *testing.T) {
		self := uint64(maxVotingMembers) + 1
		m := proto.Membership{
			Addresses: voters(maxVotingMembers),
			Observers: map[uint64]string{self: "obs"},
		}
		r, err := observerSnapshotStep(t, self, m)
		if err != nil {
			t.Fatalf("snapshot to an observer of a %d-voter shard refused: %v", maxVotingMembers, err)
		}
		if r.log.committed != 10 {
			t.Fatalf("committed = %d, want 10: the snapshot was not applied", r.log.committed)
		}
		// A follower holds no ack map until it leads: build it here, so the
		// check below reads a map built from this membership, not a nil one.
		if err := r.rebuildReplicaToBit(); err != nil {
			t.Fatalf("rebuildReplicaToBit over %d voters and an observer: %v", maxVotingMembers, err)
		}
		if len(r.replicaToBit) != maxVotingMembers {
			t.Fatalf("ackBits map holds %d positions, want %d", len(r.replicaToBit), maxVotingMembers)
		}
		for id := uint64(1); id <= uint64(maxVotingMembers); id++ {
			if _, seated := r.replicaToBit[id]; !seated {
				t.Fatalf("voter %d was not seated in the ackBits map", id)
			}
		}
		if _, seated := r.replicaToBit[self]; seated {
			t.Fatal("the observer was seated in the ackBits map")
		}
	})

	t.Run("unlisted observer of 64 voters", func(t *testing.T) {
		self := uint64(maxVotingMembers) + 1
		m := proto.Membership{Addresses: voters(maxVotingMembers)}
		if _, err := observerSnapshotStep(t, self, m); err != nil {
			t.Fatalf("snapshot to an unlisted observer of a %d-voter shard refused: %v", maxVotingMembers, err)
		}
	})

	t.Run("65 voters refused", func(t *testing.T) {
		self := uint64(maxVotingMembers) + 2
		m := proto.Membership{
			Addresses: voters(maxVotingMembers + 1),
			Observers: map[uint64]string{self: "obs"},
		}
		if _, err := observerSnapshotStep(t, self, m); !errors.Is(err, ErrTooManyVotingMembers) {
			t.Fatalf("err = %v, want ErrTooManyVotingMembers", err)
		}
	})
}
