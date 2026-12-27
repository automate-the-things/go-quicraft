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

package engine

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestCommitAfterRemoval_EngineAppliesRecountedEntries: when a removal
// applies and the smaller configuration's majority already holds a later
// entry, Peer.Commit commits that entry, and the engine applies it with no
// further proposal or acknowledgement. Here the leader is the only voter
// left and the removed follower's acknowledgement of the later entry never
// arrives, so nothing but the re-count after the removal can commit it.
//
// A round needs one leader in one term from the settle check to the end. A
// round that sees the leader or the term change starts over on a fresh
// cluster, inside the same bound.
func TestCommitAfterRemoval_EngineAppliesRecountedEntries(t *testing.T) {
	const bound = 30 * time.Second
	deadline := time.Now().Add(bound)
	for attempt := 1; ; attempt++ {
		if commitAfterRemovalRound(t, attempt, deadline) {
			return
		}
		t.Logf("round %d: the leader or its term changed; starting a new round", attempt)
	}
}

// commitAfterRemovalRound runs one round of
// TestCommitAfterRemoval_EngineAppliesRecountedEntries on a fresh cluster. It
// returns false when the leader or its term changed during the round, and
// fails the test at the deadline or on a fault.
func commitAfterRemovalRound(t *testing.T, round int, deadline time.Time) bool {
	t.Helper()
	const (
		shardID = 1
		poll    = 5 * time.Millisecond
	)
	appliers := make(map[uint64]*termApplier, 2)
	for id := uint64(1); id <= 2; id++ {
		appliers[id] = &termApplier{inner: newTestApplier(newTestSM())}
	}
	c := newTestCluster(t, shardID, 2, withApplier(func(id uint64) Applier { return appliers[id] }))

	// Settle: a replica leads its term, has applied everything it
	// committed, and has applied an entry of that term, so the next entry
	// goes at committed+1.
	var leaderID, term uint64
	for leaderID == 0 {
		if time.Now().After(deadline) {
			var states []string
			for id := uint64(1); id <= 2; id++ {
				st := c.replicaState(id)
				states = append(states, fmt.Sprintf("replica %d: leader %d term %d committed %d applied %d applied term %d",
					id, st.leaderID, st.term, st.committed, st.applied, appliers[id].appliedTerm.Load()))
			}
			t.Fatalf("round %d: no leader applied its committed entries and an entry of its own term; %s",
				round, strings.Join(states, "; "))
		}
		for id := uint64(1); id <= 2; id++ {
			st := c.replicaState(id)
			if st.leaderID == id && st.committed > 0 && st.applied == st.committed &&
				appliers[id].appliedTerm.Load() == st.term {
				leaderID, term = id, st.term
				break
			}
		}
		if leaderID == 0 {
			time.Sleep(poll) // poll interval: the deadline is checked above
		}
	}
	followerID := uint64(3) - leaderID
	leader := c.replicas[leaderID]
	current := func() bool {
		l, tm := leader.node.LeaderAndTerm()
		return l == leaderID && tm == term
	}
	// await polls cond until it holds, and returns false as soon as the
	// leader or its term changed.
	await := func(msg string, want uint64, cond func() bool) bool {
		t.Helper()
		for {
			if !current() {
				return false
			}
			if cond() {
				return true
			}
			if time.Now().After(deadline) {
				_, last := leader.node.logReader.IndexRange()
				t.Fatalf("round %d: timed out waiting for %s: leader %d term %d committed %d applied %d last index %d, want index %d",
					round, msg, leaderID, term, leader.node.CommittedIndex(), leader.node.LastApplied(), last, want)
			}
			time.Sleep(poll) // poll interval: the deadline is checked above
		}
	}
	removal := leader.node.CommittedIndex() + 1
	if leader.node.LastApplied() != removal-1 || !current() {
		return false
	}

	// Hold the follower's acknowledgement of the removal, and drop every
	// later one: the later entry is then held by the leader alone.
	var (
		mu   sync.Mutex
		held *proto.Message
	)
	c.router.setDrop(func(m proto.Message) bool {
		if m.Type != proto.ReplicateResp || m.From != followerID || m.LogIndex < removal {
			return false
		}
		mu.Lock()
		defer mu.Unlock()
		if held == nil && m.LogIndex == removal && !m.Reject {
			cp := m
			held = &cp
		}
		return true
	})
	heldAck := func() *proto.Message {
		mu.Lock()
		defer mu.Unlock()
		return held
	}

	if !leader.node.DeliverProposal([]proto.Entry{{
		Type: proto.EntryConfigChange,
		Cmd: recoveryStaleConfigChange(t, proto.ConfigChange{
			Type:      proto.RemoveNode,
			ReplicaID: followerID,
		}),
	}}) {
		t.Fatal("the proposal queue refused the removal")
	}
	leader.engine.NotifyWork(shardID)
	if !await("the follower's acknowledgement of the removal", removal, func() bool {
		return heldAck() != nil
	}) {
		return false
	}

	later := removal + 1
	if !leader.node.DeliverProposal([]proto.Entry{{Cmd: []byte("after-removal")}}) {
		t.Fatal("the proposal queue refused the later entry")
	}
	leader.engine.NotifyWork(shardID)
	// The leader counts the later entry only once it is durable: wait for
	// the commit worker to finish the update that saved it, so the removal
	// commits after that save and the re-count that follows it is the one
	// after the configuration change.
	if !await("the leader to save the later entry", later, func() bool {
		_, last := leader.node.logReader.IndexRange()
		return last >= later && !leader.node.commitPending.Load()
	}) {
		return false
	}
	if committed := leader.node.CommittedIndex(); committed >= removal {
		if !current() {
			return false
		}
		t.Fatalf("precondition: the removal committed at %d before the follower acknowledged it", committed)
	}

	if !leader.engine.DeliverMessage(shardID, *heldAck()) {
		t.Fatal("the leader refused the follower's acknowledgement of the removal")
	}
	return await("the leader to apply the entry after the removal with no further proposal or acknowledgement", later, func() bool {
		return leader.node.LastApplied() >= later
	})
}
