package raft

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// A replica names a leader for a term only on evidence of that term. The
// installs the host injects after receiving a snapshot carry no message term,
// so they say nothing about who leads the current term: they install the
// snapshot and reset the election timer, but leave the leader unrecorded until
// a Replicate or Heartbeat of the current term names one.

const leaderRecordTerm = 6

// leaderRecordPeer builds a three-member peer at leaderRecordTerm with no
// leader, in the given role: a follower or pre-candidate that voted for 3, or
// a candidate that voted for itself.
func leaderRecordPeer(t *testing.T, role roleState) *Peer {
	t.Helper()
	quietLogs(t)
	cfg := testConfig()
	cfg.PreVote = config.BoolPtr(false)
	p := newTestPeer(t, cfg, proto.State{}, threeNodeMembership())
	p.r.becomeFollower(leaderRecordTerm, noLeader)
	p.r.vote = 3
	switch role {
	case candidate:
		// Campaign into leaderRecordTerm, voting for itself.
		p.r.becomeFollower(leaderRecordTerm-1, noLeader)
		p.r.becomeCandidate()
	case preCandidate:
		p.r.becomePreCandidate()
	}
	if p.r.state != role || p.r.leaderID != noLeader {
		t.Fatalf("precondition: state=%v leader=%d, want %v and no leader", p.r.state, p.r.leaderID, role)
	}
	p.r.drainMessages()
	return p
}

// termLessInstall is the install as the host builds it: local origin,
// message term 0, from 2.
func termLessInstall(index uint64) proto.Message {
	return localInstallSnapshotMsg(proto.Snapshot{
		Index:      index,
		Term:       leaderRecordTerm - 1,
		Membership: threeNodeMembership(),
	})
}

// checkTermLessInstall delivers a term-less install from 2 and checks that it
// is installed, names no leader, and changes neither term nor vote.
func checkTermLessInstall(t *testing.T, p *Peer) {
	t.Helper()
	term, vote := p.r.term, p.r.vote
	// A running election timer, so the check below proves the install reset it.
	p.r.electionTick = 3
	if err := p.Handle(termLessInstall(50)); err != nil {
		t.Fatalf("Handle install: %v", err)
	}
	if p.r.log.committed != 50 {
		t.Fatalf("committed = %d, want 50: the snapshot was not installed", p.r.log.committed)
	}
	if p.r.term != term || p.r.vote != vote {
		t.Fatalf("term/vote = %d/%d, want %d/%d: a term-less install changed them",
			p.r.term, p.r.vote, term, vote)
	}
	if p.r.state != follower {
		t.Fatalf("state = %v, want follower", p.r.state)
	}
	if p.r.electionTick != 0 {
		t.Fatalf("electionTick = %d, want 0", p.r.electionTick)
	}
	if p.r.leaderID != noLeader {
		t.Fatalf("leaderID = %d, want none: a term-less install is no evidence of "+
			"who leads term %d", p.r.leaderID, p.r.term)
	}
	resps := collectMessages(p.r, proto.ReplicateResp)
	if len(resps) != 1 || resps[0].To != 2 || resps[0].Term != term {
		t.Fatalf("responses = %+v, want one ReplicateResp to 2 at term %d", resps, term)
	}
	if l, tm, ready := p.LeaderTermReady(); l != 0 || tm != term || ready {
		t.Fatalf("LeaderTermReady = (%d, %d, %v), want (0, %d, false)", l, tm, ready, term)
	}
}

func leaderRecordFollowUp(heartbeat bool) proto.Message {
	if heartbeat {
		return proto.Message{Type: proto.Heartbeat, From: 3, To: 1, ShardID: 1,
			Term: leaderRecordTerm, Commit: 50}
	}
	return proto.Message{Type: proto.Replicate, From: 3, To: 1, ShardID: 1,
		Term: leaderRecordTerm, LogIndex: 50, LogTerm: leaderRecordTerm - 1, Commit: 50}
}

func checkLeaderRecordedBy(t *testing.T, p *Peer, heartbeat bool) {
	t.Helper()
	if err := p.Handle(leaderRecordFollowUp(heartbeat)); err != nil {
		t.Fatalf("Handle follow-up from 3: %v", err)
	}
	if p.r.leaderID != 3 {
		t.Fatalf("leaderID = %d, want 3: the leader of the current term was refused", p.r.leaderID)
	}
	if l, tm, _ := p.LeaderTermReady(); l != 3 || tm != leaderRecordTerm {
		t.Fatalf("LeaderTermReady = (%d, %d), want (3, %d)", l, tm, leaderRecordTerm)
	}
}

func TestLeaderRecord_TermLessInstallNamesNoLeader(t *testing.T) {
	for _, role := range []roleState{follower, candidate, preCandidate} {
		for _, heartbeat := range []bool{true, false} {
			name := role.String() + "/replicate"
			if heartbeat {
				name = role.String() + "/heartbeat"
			}
			t.Run(name, func(t *testing.T) {
				p := leaderRecordPeer(t, role)
				checkTermLessInstall(t, p)
				checkLeaderRecordedBy(t, p, heartbeat)
			})
		}
	}
}

func TestLeaderRecord_RejectedTermLessInstallNamesNoLeader(t *testing.T) {
	p := leaderRecordPeer(t, follower)
	// A running election timer before every install, this one included, so
	// that each check of it proves the install reset it.
	p.r.electionTick = 3
	if err := p.Handle(termLessInstall(50)); err != nil {
		t.Fatalf("Handle first install: %v", err)
	}
	if p.r.electionTick != 0 {
		t.Fatalf("first install: electionTick = %d, want 0", p.r.electionTick)
	}
	p.r.leaderID = noLeader
	p.r.drainMessages()
	for _, index := range []uint64{50, 40} {
		// A running election timer, so the check below proves the rejected
		// install reset it.
		p.r.electionTick = 3
		if err := p.Handle(termLessInstall(index)); err != nil {
			t.Fatalf("Handle install at %d: %v", index, err)
		}
		if p.r.leaderID != noLeader {
			t.Fatalf("install at %d (committed 50): leaderID = %d, want none", index, p.r.leaderID)
		}
		if p.r.electionTick != 0 || p.r.term != leaderRecordTerm || p.r.vote != 3 {
			t.Fatalf("install at %d: tick=%d term=%d vote=%d", index, p.r.electionTick, p.r.term, p.r.vote)
		}
	}
	checkLeaderRecordedBy(t, p, true)
}

func TestLeaderRecord_KnownLeaderStaysRecorded(t *testing.T) {
	p := leaderRecordPeer(t, follower)
	p.r.becomeFollower(leaderRecordTerm, 2)
	p.r.electionTick = 3
	if err := p.Handle(termLessInstall(50)); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if p.r.leaderID != 2 || p.r.log.committed != 50 || p.r.electionTick != 0 {
		t.Fatalf("leaderID=%d committed=%d electionTick=%d, want 2, 50 and 0",
			p.r.leaderID, p.r.log.committed, p.r.electionTick)
	}
}

func TestLeaderRecord_OtherKnownLeaderStillRefuses(t *testing.T) {
	p := leaderRecordPeer(t, follower)
	p.r.becomeFollower(leaderRecordTerm, 3)
	err := p.Handle(termLessInstall(50))
	if !errors.Is(err, ErrSnapshotNotFromLeader) {
		t.Fatalf("Handle = %v, want ErrSnapshotNotFromLeader", err)
	}
	if p.r.leaderID != 3 || p.r.log.committed == 50 {
		t.Fatalf("leaderID=%d committed=%d, want 3 and not installed", p.r.leaderID, p.r.log.committed)
	}
}

// A follower that cannot read its own last log term does not campaign when its
// election timer expires, and must then stop naming the leader it has not heard
// from, or it drops the higher-term RequestVote of the replacement candidate.
func TestLeaderRecord_UnreadableLastTermForgetsLeaderOnTimeout(t *testing.T) {
	quietLogs(t)
	r := unreadableLastTermReplica(t)
	r.becomeFollower(5, 2)
	r.vote = 2
	r.drainMessages()
	timeout := r.randomizedElectionTimeout
	for i := 0; i < timeout; i++ {
		r.tickFunc(r)
	}
	if r.leaderID != noLeader {
		t.Fatalf("leaderID = %d after the election timer expired, want none", r.leaderID)
	}
	if r.term != 5 || r.vote != 2 || r.state != follower {
		t.Fatalf("term=%d vote=%d state=%v, want 5, 2, follower", r.term, r.vote, r.state)
	}
	if len(r.msgs) != 0 {
		t.Fatalf("sent %d messages, want 0", len(r.msgs))
	}
	before := r.unreadableLogVoteDenials
	if err := r.step(proto.Message{Type: proto.RequestVote, From: 3, To: 1, Term: 6,
		LogIndex: 10, LogTerm: 5}); err != nil {
		t.Fatalf("step RequestVote: %v", err)
	}
	if r.unreadableLogVoteDenials != before+1 {
		t.Fatalf("unreadableLogVoteDenials = %d, want %d: the RequestVote was not answered",
			r.unreadableLogVoteDenials, before+1)
	}
	resps := collectMessages(r, proto.RequestVoteResp)
	if len(resps) != 1 || !resps[0].Reject {
		t.Fatalf("responses = %+v, want one refusal", resps)
	}
}
