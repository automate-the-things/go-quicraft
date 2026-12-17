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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// replicateNormalAt4 appends an application entry at 4 from the leader at
// term 1 and commits it.
func replicateNormalAt4(t *testing.T, p *Peer) {
	t.Helper()
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1,
		LogIndex: 3, LogTerm: 1, Commit: 4, Origin: proto.OriginRemote,
		Entries: []proto.Entry{{Index: 4, Term: 1, Type: proto.EntryNormal, Cmd: []byte("x")}},
	}); err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
}

// inFlightBatchAt4 hands out the batch ending at 4 and leaves it in flight.
func inFlightBatchAt4(t *testing.T, p *Peer) proto.Update {
	t.Helper()
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if n := len(u.CommittedEntries); n == 0 || u.CommittedEntries[n-1].Index != 4 {
		t.Fatalf("fixture: committed entries %v, want a batch ending at 4", u.CommittedEntries)
	}
	return u
}

func transferTimeoutNow() proto.Message {
	return proto.Message{
		Type: proto.TimeoutNow, ShardID: 1, From: 2, To: 1, Term: 1,
		Origin: proto.OriginRemote,
	}
}

// TestCampaignGate_TimeoutNowWaitsForBatchOfApplicationEntries: a caught-up
// follower that receives TimeoutNow while a batch of application entries is
// in flight keeps the fold cap at processed and does not campaign, but
// campaigns once the batch's Commit settles it. Dropping the TimeoutNow would
// abandon the transfer: the leader sends no replacement.
func TestCampaignGate_TimeoutNowWaitsForBatchOfApplicationEntries(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	replicateNormalAt4(t, p)
	u := inFlightBatchAt4(t, p)

	if err := p.Handle(transferTimeoutNow()); err != nil {
		t.Fatalf("Handle(TimeoutNow) with a batch in flight = %v, want nil (deferred)", err)
	}
	if p.r.state != follower || p.r.term != 1 {
		t.Fatalf("state %v term %d with the batch in flight, want a follower at term 1",
			p.r.state, p.r.term)
	}
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d with the batch in flight, want 3: the fold cap moved", got)
	}
	p.Tick()
	if p.r.state != follower {
		t.Fatalf("state %v after a Tick with the batch still in flight, want follower", p.r.state)
	}

	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	p.Tick()
	if p.r.state != candidate || p.r.term != 2 {
		t.Fatalf("state %v term %d after the batch settled, want a candidate at term 2: "+
			"the deferred TimeoutNow was lost", p.r.state, p.r.term)
	}
}

// TestCampaignGate_DeferredTimeoutNowRevalidatedAfterDiscard: the batch is
// discarded, and by then another leader has taken a higher term. The deferred
// TimeoutNow is checked again against the sender and the term and refused.
func TestCampaignGate_DeferredTimeoutNowRevalidatedAfterDiscard(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	replicateNormalAt4(t, p)
	inFlightBatchAt4(t, p)
	if err := p.Handle(transferTimeoutNow()); err != nil {
		t.Fatalf("Handle(TimeoutNow) with a batch in flight = %v, want nil (deferred)", err)
	}
	if err := p.Handle(proto.Message{
		Type: proto.Heartbeat, ShardID: 1, From: 3, To: 1, Term: 2, Commit: 4,
		Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Heartbeat): %v", err)
	}
	p.DiscardCommitInFlight()
	p.Tick()
	if p.r.state != follower || p.r.term != 2 || p.r.leaderID != 3 {
		t.Fatalf("state %v term %d leader %d, want a follower of 3 at term 2: a "+
			"stale deferred TimeoutNow started an election", p.r.state, p.r.term, p.r.leaderID)
	}
	if p.hasDeferredTimeoutNow {
		t.Fatal("the refused TimeoutNow is still deferred")
	}
}
