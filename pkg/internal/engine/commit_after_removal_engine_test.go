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
func TestCommitAfterRemoval_EngineAppliesRecountedEntries(t *testing.T) {
	const (
		shardID  = 1
		deadline = 10 * time.Second
		poll     = 5 * time.Millisecond
	)
	c := newTestCluster(t, shardID, 2)
	leaderID := c.waitForLeader(t, deadline)
	if leaderID == 0 {
		t.Fatal("no leader elected")
	}
	followerID := uint64(3) - leaderID
	leader := c.replicas[leaderID]

	// Settle: the leader has applied everything it committed, and has
	// committed its own term's entry, so the next entry goes at committed+1.
	waitFor(t, deadline, poll, "the leader to apply its committed entries", func() bool {
		committed := leader.node.CommittedIndex()
		return committed > 0 && leader.node.LastApplied() == committed
	})
	removal := leader.node.CommittedIndex() + 1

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
	waitFor(t, deadline, poll, "the follower's acknowledgement of the removal", func() bool {
		return heldAck() != nil
	})

	later := removal + 1
	if !leader.node.DeliverProposal([]proto.Entry{{Cmd: []byte("after-removal")}}) {
		t.Fatal("the proposal queue refused the later entry")
	}
	leader.engine.NotifyWork(shardID)
	// The leader counts the later entry only once it is durable: wait for
	// the commit worker to finish the update that saved it, so the removal
	// commits after that save and the re-count that follows it is the one
	// after the configuration change.
	waitFor(t, deadline, poll, "the leader to save the later entry", func() bool {
		_, last := leader.node.logReader.IndexRange()
		return last >= later && !leader.node.commitPending.Load()
	})
	if leader.node.CommittedIndex() >= removal {
		t.Fatalf("precondition: the removal committed at %d before the follower acknowledged it", leader.node.CommittedIndex())
	}

	if !leader.engine.DeliverMessage(shardID, *heldAck()) {
		t.Fatal("the leader refused the follower's acknowledgement of the removal")
	}
	waitFor(t, deadline, poll, "the leader to apply the entry after the removal with no further proposal or acknowledgement", func() bool {
		return leader.node.LastApplied() >= later
	})
}
