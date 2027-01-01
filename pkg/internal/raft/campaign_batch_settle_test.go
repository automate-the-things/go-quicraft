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
// TimeoutNow is stepped again and dropped, its term being the lower one.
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

// restartedPeerWithBatchAt4 restarts replica 1 at term 1 with no leader known:
// the entries through 4, a config change at 2 among them, are committed, and
// processed and the fold marker stand at 3, so the batch ending at 4 is
// handed out on the first GetUpdate.
func restartedPeerWithBatchAt4(t *testing.T) *Peer {
	t.Helper()
	base := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: maps(base)})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	bootstrap.Index, bootstrap.Term = 1, 1
	entries := []proto.Entry{bootstrap,
		{Index: 2, Term: 1, Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t,
			proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: "a4"})},
		{Index: 3, Term: 1, Type: proto.EntryNormal},
		{Index: 4, Term: 1, Type: proto.EntryNormal, Cmd: []byte("x")},
	}
	lr := &countingFailingLogReader{rangeFailingLogReader: &rangeFailingLogReader{
		testLogReader: newTestLogReader(entries, proto.State{Term: 1, Commit: 4}),
		failFrom:      2,
	}}
	lr.membership = proto.Membership{Addresses: maps(base)}
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if _, err := p.SetProcessedIndex(3); err != nil {
		t.Fatalf("SetProcessedIndex(3): %v", err)
	}
	if p.r.leaderID != noLeader || p.r.term != 1 {
		t.Fatalf("fixture: leader %d term %d after restart, want no leader at term 1",
			p.r.leaderID, p.r.term)
	}
	return p
}

func heartbeatFrom2At1(t *testing.T, p *Peer) {
	t.Helper()
	if err := p.Handle(proto.Message{
		Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: 1, Commit: 4,
		Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Heartbeat): %v", err)
	}
	if p.r.leaderID != 2 {
		t.Fatalf("leader %d after the heartbeat from 2, want 2", p.r.leaderID)
	}
}

// TestCampaignGate_TimeoutNowDeferredAtRestartWithNoLeaderKnown: a follower
// that has just restarted knows no leader at its term. A TimeoutNow that
// arrives while its first batch is in flight is kept, not refused: the
// sender cannot be checked yet, and the leader sends no second one. Once a
// heartbeat names the leader and the batch settles, the replay checks the
// sender and the election starts.
func TestCampaignGate_TimeoutNowDeferredAtRestartWithNoLeaderKnown(t *testing.T) {
	quietLogs(t)
	p := restartedPeerWithBatchAt4(t)
	u := inFlightBatchAt4(t, p)

	if err := p.Handle(transferTimeoutNow()); err != nil {
		t.Fatalf("Handle(TimeoutNow) at restart with a batch in flight = %v, want nil (deferred)", err)
	}
	if !p.hasDeferredTimeoutNow || p.deferredTimeoutNow.From != 2 {
		t.Fatal("the TimeoutNow from 2 is not deferred: the transfer is lost")
	}
	heartbeatFrom2At1(t, p)
	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	p.Tick()
	if p.r.state != candidate || p.r.term != 2 {
		t.Fatalf("state %v term %d after the batch settled, want a candidate at term 2: "+
			"the deferred TimeoutNow was lost", p.r.state, p.r.term)
	}
}

// TestCampaignGate_DeferredTimeoutNowDroppedByRejoinAfterPause: a TimeoutNow
// deferred while a batch is in flight does not survive a shard pause. The
// batch settles during the pause; RejoinAfterPause grants a fresh election
// timeout, and the first tick after resume must not replay the old transfer
// and start an election against the still-active leader (#1651).
func TestCampaignGate_DeferredTimeoutNowDroppedByRejoinAfterPause(t *testing.T) {
	quietLogs(t)
	p := restartedPeerWithBatchAt4(t)
	u := inFlightBatchAt4(t, p)
	heartbeatFrom2At1(t, p)

	if err := p.Handle(transferTimeoutNow()); err != nil {
		t.Fatalf("Handle(TimeoutNow) with a batch in flight = %v, want nil (deferred)", err)
	}
	if !p.hasDeferredTimeoutNow {
		t.Fatal("fixture: the TimeoutNow from the leader is not deferred")
	}
	// The batch settles during the pause, then the shard resumes.
	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	p.RejoinAfterPause()
	if p.hasDeferredTimeoutNow || p.deferredTimeoutNowChecked {
		t.Fatal("RejoinAfterPause kept the deferred TimeoutNow")
	}
	p.Tick()
	if p.r.state != follower || p.r.term != 1 || p.r.leaderID != 2 {
		t.Fatalf("state %v term %d leader %d at the first tick after resume, want a "+
			"follower of 2 at term 1: the transfer deferred before the pause was replayed",
			p.r.state, p.r.term, p.r.leaderID)
	}
}

// TestCampaignGate_DeferredTimeoutNowFromLeaderNotReplacedByUnknownSender: a
// TimeoutNow kept while no leader was known is replaced by one from the
// leader once a heartbeat names it, and the leader's is never replaced by a
// TimeoutNow whose sender cannot be checked.
func TestCampaignGate_DeferredTimeoutNowFromLeaderNotReplacedByUnknownSender(t *testing.T) {
	quietLogs(t)
	p := restartedPeerWithBatchAt4(t)
	u := inFlightBatchAt4(t, p)

	from3 := transferTimeoutNow()
	from3.From = 3
	if err := p.Handle(from3); err != nil {
		t.Fatalf("Handle(TimeoutNow from 3) with no leader known = %v, want nil (deferred)", err)
	}
	if !p.hasDeferredTimeoutNow || p.deferredTimeoutNow.From != 3 {
		t.Fatal("the TimeoutNow from 3 is not deferred with no leader known")
	}
	heartbeatFrom2At1(t, p)
	if err := p.Handle(transferTimeoutNow()); err != nil {
		t.Fatalf("Handle(TimeoutNow from the leader) = %v, want nil (deferred)", err)
	}
	if !p.hasDeferredTimeoutNow || p.deferredTimeoutNow.From != 2 {
		t.Fatal("the TimeoutNow from the leader did not replace the unchecked one")
	}

	// The follower forgets its leader without leaving the term (as an
	// election timeout that cannot campaign does): a sender is unknown again.
	p.r.leaderID = noLeader
	if err := p.Handle(from3); err != nil {
		t.Fatalf("Handle(TimeoutNow from 3) with no leader known = %v, want nil", err)
	}
	if !p.hasDeferredTimeoutNow || p.deferredTimeoutNow.From != 2 {
		t.Fatalf("deferred TimeoutNow from %d, want the leader's (2): an unchecked "+
			"sender replaced it", p.deferredTimeoutNow.From)
	}

	heartbeatFrom2At1(t, p)
	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	p.Tick()
	if p.r.state != candidate || p.r.term != 2 {
		t.Fatalf("state %v term %d after the batch settled, want a candidate at term 2",
			p.r.state, p.r.term)
	}
}

// TestCampaignGate_TimeoutNowFromNonLeaderOrOtherTermNotDeferred: with a batch
// in flight, a TimeoutNow from a sender other than the known leader at the
// current term, or of another term, is refused and not kept.
func TestCampaignGate_TimeoutNowFromNonLeaderOrOtherTermNotDeferred(t *testing.T) {
	quietLogs(t)
	t.Run("sender is not the known leader", func(t *testing.T) {
		p := restartedPeerWithBatchAt4(t)
		inFlightBatchAt4(t, p)
		heartbeatFrom2At1(t, p)
		msg := transferTimeoutNow()
		msg.From = 3
		if err := p.Handle(msg); !errors.Is(err, ErrTimeoutNowNotFromLeader) {
			t.Fatalf("Handle(TimeoutNow from 3) = %v, want ErrTimeoutNowNotFromLeader", err)
		}
		if p.hasDeferredTimeoutNow {
			t.Fatal("a TimeoutNow from a sender that is not the leader was deferred")
		}
	})
	t.Run("another term with no leader known", func(t *testing.T) {
		p := restartedPeerWithBatchAt4(t)
		inFlightBatchAt4(t, p)
		// With no leader known, raft refuses a TimeoutNow of a higher term
		// before the campaign gate, so the gate's refusal for a message of
		// another term is fed to deferTimeoutNow directly.
		msg := transferTimeoutNow()
		msg.Term = 2
		if err := p.deferTimeoutNow(msg, ErrStaleConfigCannotCampaign); err == nil {
			t.Fatal("deferTimeoutNow kept a TimeoutNow of another term")
		}
		if p.hasDeferredTimeoutNow {
			t.Fatal("a TimeoutNow of another term was deferred")
		}
		if p.r.state != follower || p.r.term != 1 {
			t.Fatalf("state %v term %d, want a follower at term 1", p.r.state, p.r.term)
		}
	})
}
