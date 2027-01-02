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
	"math"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// holdingLogReader is a testLogReader that keeps a saved log hold.
type holdingLogReader struct {
	*testLogReader
	hold logdb.LogHold
	held bool
	err  error
}

func (lr *holdingLogReader) LogHold() (logdb.LogHold, bool, error) {
	return lr.hold, lr.held, lr.err
}

func logHoldMembers(ids ...uint64) proto.Membership {
	m := proto.Membership{Addresses: make(map[uint64]string, len(ids))}
	for _, id := range ids {
		m.Addresses[id] = "addr"
	}
	return m
}

// newLogHoldRaft builds replica id over entries and state, with the given
// voters.
func newLogHoldRaft(t *testing.T, id uint64, lr LogReader) *raft {
	t.Helper()
	r, err := newRaft(raftTestCfg(1, id), lr)
	if err != nil {
		t.Fatalf("newRaft: %v", err)
	}
	return r
}

// votedForLeader makes r a replica that voted for leader in term: the
// fixture of a follower that took part in electing the leader whose messages
// a test sends. The empty-log rule lets such a replica follow that leader at
// once; without the vote an empty-log replica ignores leader messages for its
// first two election timeouts.
func votedForLeader(r *raft, term, leader uint64) {
	r.term = term
	r.vote = leader
}

func logHoldEntries(last, term uint64) []proto.Entry {
	entries := make([]proto.Entry, 0, last)
	for i := uint64(1); i <= last; i++ {
		entries = append(entries, proto.Entry{Index: i, Term: term})
	}
	return entries
}

// clampedLogReader recovers entries 1..3 with a saved commit index of 9.
func clampedLogReader(ids ...uint64) *testLogReader {
	lr := newTestLogReader(logHoldEntries(3, 1), proto.State{Term: 1, Commit: 9})
	lr.membership = logHoldMembers(ids...)
	return lr
}

// sentOfType returns the messages of type typ that r sent.
func sentOfType(r *raft, typ uint64) []proto.Message {
	var out []proto.Message
	for _, m := range r.drainMessages() {
		if m.Type == typ {
			out = append(out, m)
		}
	}
	return out
}

func tickN(r *raft, n int) {
	for range n {
		r.tickFunc(r)
	}
}

func wantHold(t *testing.T, r *raft, cause uint64) {
	t.Helper()
	if !r.logHeld() {
		t.Fatalf("replica not held, want held with cause %d", cause)
	}
	want := logdb.LogHold{Index: math.MaxUint64, Cause: cause}
	if r.logHold.hold != want {
		t.Fatalf("hold = %+v, want %+v", r.logHold.hold, want)
	}
}

// TestLogHold_ClampedReplicaNeverVotes: a replica whose saved commit index is
// above its recovered log is held from construction. It grants neither a
// pre-vote nor a vote, transfer votes included, starts no campaign on its
// election timeout, refuses TimeoutNow before its term moves, and a single
// voter does not elect itself. A hold already saved is in force from
// construction too.
func TestLogHold_ClampedReplicaNeverVotes(t *testing.T) {
	voteFrom2 := func(typ, term uint64, hint uint64) proto.Message {
		return proto.Message{Type: typ, From: 2, To: 1, Term: term, LogIndex: 3, LogTerm: 1, Hint: hint}
	}
	cases := []struct {
		name string
		msg  func(r *raft) proto.Message
		resp uint64
	}{
		{"pre-vote", func(r *raft) proto.Message { return voteFrom2(proto.RequestPreVote, r.term+1, 0) }, proto.RequestPreVoteResp},
		{"vote", func(r *raft) proto.Message { return voteFrom2(proto.RequestVote, r.term+1, 0) }, proto.RequestVoteResp},
		{"transfer vote", func(r *raft) proto.Message { return voteFrom2(proto.RequestVote, r.term+1, 2) }, proto.RequestVoteResp},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newLogHoldRaft(t, 1, clampedLogReader(1, 2, 3))
			wantHold(t, r, logdb.LogHoldCauseCommitAboveLog)
			if err := r.step(tc.msg(r)); err != nil {
				t.Fatalf("step: %v", err)
			}
			resps := sentOfType(r, tc.resp)
			if len(resps) != 1 || !resps[0].Reject {
				t.Fatalf("responses = %+v, want one rejection", resps)
			}
			if r.vote == 2 {
				t.Fatalf("held replica voted for 2")
			}
		})
	}

	t.Run("election timeout", func(t *testing.T) {
		r := newLogHoldRaft(t, 1, clampedLogReader(1, 2, 3))
		term := r.term
		tickN(r, 5*r.electionTimeout)
		if r.state != follower || r.term != term {
			t.Fatalf("state %v term %d after timeouts, want follower at term %d", r.state, r.term, term)
		}
		if n := len(sentOfType(r, proto.RequestPreVote)) + len(sentOfType(r, proto.RequestVote)); n != 0 {
			t.Fatalf("held replica sent %d vote requests", n)
		}
	})

	t.Run("TimeoutNow", func(t *testing.T) {
		r := newLogHoldRaft(t, 1, clampedLogReader(1, 2, 3))
		r.becomeFollower(r.term, 2)
		term := r.term
		_ = r.step(proto.Message{Type: proto.TimeoutNow, From: 2, To: 1, Term: term})
		if r.state != follower || r.term != term {
			t.Fatalf("state %v term %d after TimeoutNow, want follower at term %d", r.state, r.term, term)
		}
	})

	t.Run("single voter", func(t *testing.T) {
		r := newLogHoldRaft(t, 1, clampedLogReader(1))
		term := r.term
		tickN(r, 5*r.electionTimeout)
		if r.state != follower || r.term != term {
			t.Fatalf("single held voter: state %v term %d, want follower at term %d", r.state, r.term, term)
		}
	})

	t.Run("saved hold", func(t *testing.T) {
		lr := newTestLogReader(logHoldEntries(3, 1), proto.State{Term: 1, Commit: 3})
		lr.membership = logHoldMembers(1, 2, 3)
		saved := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseRepair}
		r := newLogHoldRaft(t, 1, &holdingLogReader{testLogReader: lr, hold: saved, held: true})
		if !r.logHeld() || r.logHold.hold != saved || !r.logHold.durable {
			t.Fatalf("saved hold not in force: %+v", r.logHold)
		}
		_ = r.step(voteFrom2(proto.RequestVote, r.term+1, 0))
		if resps := sentOfType(r, proto.RequestVoteResp); len(resps) != 1 || !resps[0].Reject {
			t.Fatalf("responses = %+v, want one rejection", resps)
		}
	})

	t.Run("hold read error fails construction", func(t *testing.T) {
		lr := &holdingLogReader{testLogReader: clampedLogReader(1, 2, 3), err: logdb.ErrInvalidLogHold}
		if _, err := newRaft(raftTestCfg(1, 1), lr); err == nil {
			t.Fatalf("newRaft succeeded with an unreadable hold")
		}
	})
}

// TestLogHold_HeartbeatAboveLogHolds: a leader's heartbeat whose commit index
// is above this replica's last index holds it, and the heartbeat is processed
// no further. The held replica still takes appends from its leader and
// grants no vote.
func TestLogHold_HeartbeatAboveLogHolds(t *testing.T) {
	newFollower := func() *raft {
		lr := newTestLogReader(logHoldEntries(3, 1), proto.State{Term: 1, Commit: 3})
		lr.membership = logHoldMembers(1, 2, 3)
		r := newLogHoldRaft(t, 1, lr)
		r.becomeFollower(1, 2)
		return r
	}

	r := newFollower()
	_ = r.step(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: 1, Commit: 3})
	if r.logHeld() {
		t.Fatalf("held by a heartbeat within the log")
	}

	r = newFollower()
	if err := r.step(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: 1, Commit: 5}); err != nil {
		t.Fatalf("step: %v", err)
	}
	wantHold(t, r, logdb.LogHoldCauseLostAcknowledged)
	if resps := sentOfType(r, proto.HeartbeatResp); len(resps) != 0 {
		t.Fatalf("held by the heartbeat yet answered it: %+v", resps)
	}

	// Still follows its leader.
	if err := r.step(proto.Message{
		Type: proto.Replicate, From: 2, To: 1, Term: 1, LogIndex: 3, LogTerm: 1,
		Entries: []proto.Entry{{Index: 4, Term: 1}}, Commit: 3,
	}); err != nil {
		t.Fatalf("step replicate: %v", err)
	}
	resps := sentOfType(r, proto.ReplicateResp)
	if len(resps) != 1 || resps[0].Reject || r.log.lastIndex() != 4 {
		t.Fatalf("held replica refused an append: %+v, last index %d", resps, r.log.lastIndex())
	}

	// Grants no vote.
	r.becomeFollower(1, noLeader)
	_ = r.step(proto.Message{Type: proto.RequestVote, From: 3, To: 1, Term: 2, LogIndex: 9, LogTerm: 1})
	if v := sentOfType(r, proto.RequestVoteResp); len(v) != 1 || !v[0].Reject {
		t.Fatalf("held replica answered a vote request with %+v", v)
	}
}

// TestLogHold_EmptyVoterRefusesLongerCandidate: a replica whose log ends at
// or below index 1 grants a vote only to a candidate whose log ends there
// too; a longer candidate log holds it at once, with the empty-directory
// cause, or the new-replica cause for a replica that joins. It ignores
// leader messages for its first two election timeouts unless it voted for
// that leader in that term, and after them a leader message holds it.
func TestLogHold_EmptyVoterRefusesLongerCandidate(t *testing.T) {
	newEmpty := func(t *testing.T) *raft {
		lr := newTestLogReader(logHoldEntries(1, 1), proto.State{Term: 1, Commit: 1})
		lr.membership = logHoldMembers(1, 2, 3)
		return newLogHoldRaft(t, 1, lr)
	}

	t.Run("longer candidate", func(t *testing.T) {
		r := newEmpty(t)
		_ = r.step(proto.Message{Type: proto.RequestVote, From: 2, To: 1, Term: 2, LogIndex: 5, LogTerm: 1})
		if v := sentOfType(r, proto.RequestVoteResp); len(v) != 1 || !v[0].Reject {
			t.Fatalf("empty voter answered a longer candidate with %+v", v)
		}
		wantHold(t, r, logdb.LogHoldCauseEmptyDirectory)
		// Held now: an equal candidate is refused too.
		_ = r.step(proto.Message{Type: proto.RequestVote, From: 3, To: 1, Term: 3, LogIndex: 1, LogTerm: 1})
		if v := sentOfType(r, proto.RequestVoteResp); len(v) != 1 || !v[0].Reject {
			t.Fatalf("held voter answered with %+v", v)
		}
	})

	t.Run("longer pre-vote candidate of a joining replica", func(t *testing.T) {
		r := newEmpty(t)
		r.joining = true
		_ = r.step(proto.Message{Type: proto.RequestPreVote, From: 2, To: 1, Term: 2, LogIndex: 5, LogTerm: 1})
		if v := sentOfType(r, proto.RequestPreVoteResp); len(v) != 1 || !v[0].Reject {
			t.Fatalf("empty voter answered a longer pre-vote candidate with %+v", v)
		}
		wantHold(t, r, logdb.LogHoldCauseNewReplica)
	})

	t.Run("equal candidate", func(t *testing.T) {
		r := newEmpty(t)
		_ = r.step(proto.Message{Type: proto.RequestVote, From: 2, To: 1, Term: 2, LogIndex: 1, LogTerm: 1})
		if v := sentOfType(r, proto.RequestVoteResp); len(v) != 1 || v[0].Reject {
			t.Fatalf("empty voter refused an equal candidate: %+v", v)
		}
		if r.logHeld() {
			t.Fatalf("held by an equal candidate")
		}
	})

	t.Run("leader messages in the start window", func(t *testing.T) {
		r := newEmpty(t)
		_ = r.step(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: 2})
		if r.term != 1 || r.leaderID == 2 || r.logHeld() {
			t.Fatalf("leader message in the window was taken: term %d leader %d held %v", r.term, r.leaderID, r.logHeld())
		}
		if resps := sentOfType(r, proto.HeartbeatResp); len(resps) != 0 {
			t.Fatalf("answered a leader in the window: %+v", resps)
		}
	})

	t.Run("leader it voted for", func(t *testing.T) {
		r := newEmpty(t)
		_ = r.step(proto.Message{Type: proto.RequestVote, From: 2, To: 1, Term: 2, LogIndex: 1, LogTerm: 1})
		r.drainMessages()
		_ = r.step(proto.Message{
			Type: proto.Replicate, From: 2, To: 1, Term: 2, LogIndex: 1, LogTerm: 1,
			Entries: []proto.Entry{{Index: 2, Term: 2}}, Commit: 1,
		})
		resps := sentOfType(r, proto.ReplicateResp)
		if len(resps) != 1 || resps[0].Reject || r.logHeld() {
			t.Fatalf("refused the leader it voted for: %+v held %v", resps, r.logHeld())
		}
	})

	t.Run("leader message after the start window", func(t *testing.T) {
		r := newEmpty(t)
		tickN(r, r.emptyLogLeaderWindow())
		r.drainMessages()
		term := r.term
		_ = r.step(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: term + 1})
		wantHold(t, r, logdb.LogHoldCauseEmptyDirectory)
		if resps := sentOfType(r, proto.HeartbeatResp); len(resps) != 0 {
			t.Fatalf("answered the message that held it: %+v", resps)
		}
		// Held: the next leader message is followed.
		_ = r.step(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: term + 1})
		if r.leaderID != 2 || len(sentOfType(r, proto.HeartbeatResp)) != 1 {
			t.Fatalf("held replica does not follow its leader: leader %d", r.leaderID)
		}
	})

	t.Run("start window of a quiesced follower", func(t *testing.T) {
		for _, quiesced := range []bool{false, true} {
			r := newEmpty(t)
			// Neither may campaign within the window: both stay followers.
			r.randomizedElectionTimeout = 10 * r.emptyLogLeaderWindow()
			r.quiesce.active = quiesced
			heartbeat := proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: r.term + 1}

			tickN(r, r.emptyLogLeaderWindow()-1)
			_ = r.step(heartbeat)
			if r.logHeld() || r.leaderID == 2 {
				t.Fatalf("quiesced %v: one tick below the window the leader message was taken: held %v leader %d",
					quiesced, r.logHeld(), r.leaderID)
			}
			if r.state != follower || r.quiesce.active != quiesced {
				t.Fatalf("fixture: quiesced %v: state %v, quiesce active %v", quiesced, r.state, r.quiesce.active)
			}

			tickN(r, 1)
			_ = r.step(heartbeat)
			if !r.logHeld() {
				t.Fatalf("quiesced %v: not held by a leader message after the window of %d ticks (counted %d)",
					quiesced, r.emptyLogLeaderWindow(), r.logHold.startTicks)
			}
			wantHold(t, r, logdb.LogHoldCauseEmptyDirectory)
		}
	})

	t.Run("observer is never held", func(t *testing.T) {
		lr := newTestLogReader(logHoldEntries(1, 1), proto.State{Term: 1, Commit: 1})
		lr.membership = logHoldMembers(2, 3)
		lr.membership.Observers = map[uint64]string{1: "addr"}
		cfg := raftTestCfg(1, 1)
		cfg.IsObserver = true
		r, err := newRaft(cfg, lr)
		if err != nil {
			t.Fatalf("newRaft: %v", err)
		}
		_ = r.step(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: 2})
		if r.logHeld() || r.leaderID != 2 {
			t.Fatalf("observer held %v leader %d", r.logHeld(), r.leaderID)
		}
	})
}

// TestLogHold_FreshFoundersElect: founding members that start together on
// their bootstrap entry elect a leader without a hold, and the followers
// take the leader's entries.
func TestLogHold_FreshFoundersElect(t *testing.T) {
	nodes := make(map[uint64]*raft, 3)
	for id := uint64(1); id <= 3; id++ {
		lr := newTestLogReader(logHoldEntries(1, 1), proto.State{Term: 1, Commit: 1})
		lr.membership = logHoldMembers(1, 2, 3)
		nodes[id] = newLogHoldRaft(t, id, lr)
	}
	pump := func() {
		for range 50 {
			var msgs []proto.Message
			for id := uint64(1); id <= 3; id++ {
				msgs = append(msgs, nodes[id].drainMessages()...)
			}
			if len(msgs) == 0 {
				return
			}
			for _, m := range msgs {
				if to, ok := nodes[m.To]; ok {
					_ = to.step(m)
				}
			}
		}
	}
	nodes[1].startElection()
	pump()
	if nodes[1].state != leader {
		t.Fatalf("founder 1 state %v, want leader", nodes[1].state)
	}
	for _, id := range []uint64{2, 3} {
		n := nodes[id]
		if n.logHeld() {
			t.Fatalf("founder %d held: %+v", id, n.logHold.hold)
		}
		if n.log.lastIndex() != nodes[1].log.lastIndex() {
			t.Fatalf("founder %d last index %d, leader %d", id, n.log.lastIndex(), nodes[1].log.lastIndex())
		}
	}
}

// TestLogHold_ReplayNeverRestoresFoundingMembers: a held replica receives
// entries it already folded again, the bootstrap entry among them. The
// bootstrap entry replaces the whole membership, so folding it again would
// bring the founding members back. Entries at or below the fold marker are
// never applied again, and the hold itself moves neither the fold marker, the
// commit index nor the membership.
func TestLogHold_ReplayNeverRestoresFoundingMembers(t *testing.T) {
	quietLogs(t)
	founders := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	p := staleRestartPeer(t, 1, founders, []proto.ConfigChange{
		{Type: proto.AddNode, ReplicaID: 4, Address: "a4"},
	})
	entries := slices.Clone(p.logReader.(*testLogReader).entries)
	if err := p.processConfigChanges(entries); err != nil {
		t.Fatalf("fold: %v", err)
	}
	if p.configFoldedThrough != 2 || !p.membership.isVoter(4) {
		t.Fatalf("fixture: folded through %d, voter 4 %v; want 2 and true",
			p.configFoldedThrough, p.membership.isVoter(4))
	}
	assertFolded := func(step string) {
		t.Helper()
		if p.configFoldedThrough != 2 {
			t.Fatalf("%s: fold marker = %d, want 2", step, p.configFoldedThrough)
		}
		if p.r.log.committed != 2 {
			t.Fatalf("%s: committed = %d, want 2", step, p.r.log.committed)
		}
		if got := len(p.GetMembership().Addresses); got != 4 || !p.membership.isVoter(4) {
			t.Fatalf("%s: membership %v, want the four voters folded through "+
				"index 2: the founding members are back", step, p.GetMembership().Addresses)
		}
	}

	// Leader 3 names a commit above the log: the replica lost entries it
	// acknowledged and is held.
	if err := p.Handle(proto.Message{
		Type: proto.Heartbeat, From: 3, To: 1, ShardID: 1, Term: 1, Commit: 5,
	}); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if !p.r.logHeld() {
		t.Fatal("fixture: a heartbeat whose commit is above the log did not hold the replica")
	}
	assertFolded("after the hold")

	// The leader sends the log again from index 1.
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 3, To: 1, ShardID: 1, Term: 1,
		LogIndex: 0, LogTerm: 0, Commit: 2, Entries: slices.Clone(entries),
	}); err != nil {
		t.Fatalf("Replicate: %v", err)
	}
	update, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if err := p.Commit(update); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	assertFolded("after the leader resent the log")

	// The bootstrap entry alone handed to the fold once more: applied again,
	// it would replace the folded membership with the founding one.
	if err := p.processConfigChanges(slices.Clone(entries[:1])); err != nil {
		t.Fatalf("replayed fold: %v", err)
	}
	assertFolded("after the replayed fold")
	if !p.r.logHeld() {
		t.Fatal("the replay ended the hold")
	}
}

// TestLogHold_UpdateCarriesHoldUntilCommitted: the peer offers a hold not yet
// on disk in every update until one that carried it is committed; such an
// update is never ReadOnly, the hold keeps HasUpdate true, and no
// conditional HeartbeatResp leaves as a free-order message meanwhile. The
// end of a hold releases the replica only once the update that carried it
// is committed with the end kept.
func TestLogHold_UpdateCarriesHoldUntilCommitted(t *testing.T) {
	cfg := raftTestCfg(1, 1)
	p := newTestPeerWithLog(t, cfg, logHoldEntries(3, 1), proto.State{Term: 1, Commit: 9}, logHoldMembers(1, 2, 3))
	if !p.HasUpdate(0) {
		t.Fatalf("an unsaved hold is not an update")
	}
	want := proto.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseCommitAboveLog}
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if u.LogHold != want || u.ReadOnly {
		t.Fatalf("update hold %+v readOnly %v, want %+v and not ReadOnly", u.LogHold, u.ReadOnly, want)
	}
	// Discarded: offered again.
	p.InvalidatePersistedState()
	if !p.HasUpdate(0) {
		t.Fatalf("a discarded hold is not offered again")
	}
	p.r.becomeFollower(p.r.term, 2)
	_ = p.Handle(proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: p.r.term, Commit: 3})
	for _, m := range p.DrainFreeOrderMessages() {
		if m.Type == proto.HeartbeatResp {
			t.Fatalf("HeartbeatResp released free-order while the hold is not durable")
		}
	}
	u, err = p.GetUpdate(true, 0)
	if err != nil || u.LogHold != want {
		t.Fatalf("second update hold %+v err %v, want %+v", u.LogHold, err, want)
	}
	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if !p.r.logHold.durable {
		t.Fatalf("hold not durable after Commit")
	}
	u, _ = p.GetUpdate(true, 0)
	if u.LogHold.Index != 0 {
		t.Fatalf("a durable hold is offered again: %+v", u.LogHold)
	}
	_ = p.Commit(u)

	// The end: offered, not taken when the commit worker dropped it.
	if !p.r.endLogHold() {
		t.Fatalf("endLogHold refused a durable hold")
	}
	u, _ = p.GetUpdate(true, 0)
	if !u.LogHoldEnd || u.ReadOnly {
		t.Fatalf("end not carried: %+v", u)
	}
	u.LogHoldEnd = false
	_ = p.Commit(u)
	if !p.r.logHeld() {
		t.Fatalf("released though the end did not reach the disk")
	}
	u, _ = p.GetUpdate(true, 0)
	if !u.LogHoldEnd {
		t.Fatalf("end not offered again after a failed end")
	}
	_ = p.Commit(u)
	if p.r.logHeld() {
		t.Fatalf("still held after the end was committed")
	}
}
