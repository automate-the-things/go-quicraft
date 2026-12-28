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
	mathrand "math/rand"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// A server grants its vote by the candidate's term and log, wherever its own
// configuration places the candidate (thesis 4.1, p. 36). The candidate's
// configuration counts the votes.

// outsideCandidate is the candidate of these tests. No configuration lists it
// as a voter.
const outsideCandidate uint64 = 4

// outsideConfigurations are configurations of voter 2 that do not list the
// candidate as a voter.
func outsideConfigurations() map[string]proto.Membership {
	voters := map[uint64]string{1: "addr1", 2: "addr2", 3: "addr3"}
	return map[string]proto.Membership{
		"unknown":  {Addresses: voters},
		"observer": {Addresses: voters, Observers: map[uint64]string{outsideCandidate: "addr4"}},
	}
}

// newOutsideVoter returns server 2 with the configuration ms and a log of five
// entries of term 1.
func newOutsideVoter(t *testing.T, ms proto.Membership) *raft {
	t.Helper()
	lr := newTestLogReader(contiguousEntries(5), proto.State{Term: 1, Commit: 5})
	lr.membership = ms
	r, err := newRaft(raftTestCfg(1, 2), lr)
	if err != nil {
		t.Fatalf("newRaft: %v", err)
	}
	return r
}

// askOutsideVote delivers a vote request of the candidate for the next term and
// returns the responses.
func askOutsideVote(t *testing.T, r *raft, msgType, logIndex, logTerm, hint uint64) []proto.Message {
	t.Helper()
	respType := proto.RequestVoteResp
	if msgType == proto.RequestPreVote {
		respType = proto.RequestPreVoteResp
	}
	r.drainMessages()
	if err := r.step(proto.Message{
		Type: msgType, From: outsideCandidate, To: r.replicaID, Term: r.term + 1,
		LogIndex: logIndex, LogTerm: logTerm, Hint: hint,
	}); err != nil {
		t.Fatalf("step(%s): %v", proto.MessageTypeName(msgType), err)
	}
	resps := collectMessages(r, respType)
	for _, m := range resps {
		if m.To != outsideCandidate {
			t.Fatalf("response sent to %d, want %d", m.To, outsideCandidate)
		}
	}
	r.drainMessages()
	return resps
}

// TestVote_CandidateOutsideTheConfigurationIsGranted: a candidate with a
// current term and an up-to-date log gets the vote and the pre-vote of a server
// that does not know it, knows it as an observer, or knows no configuration.
func TestVote_CandidateOutsideTheConfigurationIsGranted(t *testing.T) {
	configurations := outsideConfigurations()
	configurations["no configuration"] = proto.Membership{}
	for name, ms := range configurations {
		t.Run(name, func(t *testing.T) {
			t.Run("pre-vote", func(t *testing.T) {
				r := newOutsideVoter(t, ms)
				resps := askOutsideVote(t, r, proto.RequestPreVote, 5, 1, 0)
				if len(resps) != 1 || resps[0].Reject || resps[0].Term != 2 {
					t.Fatalf("responses %+v, want one grant for term 2", resps)
				}
				if r.term != 1 || r.vote != noNode {
					t.Fatalf("term %d, vote %d after a pre-vote, want 1 and none", r.term, r.vote)
				}
			})
			t.Run("vote", func(t *testing.T) {
				r := newOutsideVoter(t, ms)
				resps := askOutsideVote(t, r, proto.RequestVote, 5, 1, 0)
				if len(resps) != 1 || resps[0].Reject {
					t.Fatalf("responses %+v, want one grant", resps)
				}
				if r.term != 2 || r.vote != outsideCandidate {
					t.Fatalf("term %d, vote %d, want 2 and %d", r.term, r.vote, outsideCandidate)
				}
			})
		})
	}
}

// TestVote_CandidateOutsideTheConfigurationNeedsAnUpToDateLog: the log
// comparison decides about such a candidate as about any other.
func TestVote_CandidateOutsideTheConfigurationNeedsAnUpToDateLog(t *testing.T) {
	logs := []struct {
		name        string
		index, term uint64
	}{
		{"shorter log of the same term", 4, 1},
		{"longer log of an older term", 9, 0},
	}
	for name, ms := range outsideConfigurations() {
		for _, log := range logs {
			for _, msgType := range []uint64{proto.RequestPreVote, proto.RequestVote} {
				t.Run(name+"/"+log.name+"/"+proto.MessageTypeName(msgType), func(t *testing.T) {
					r := newOutsideVoter(t, ms)
					resps := askOutsideVote(t, r, msgType, log.index, log.term, 0)
					if len(resps) != 1 || !resps[0].Reject {
						t.Fatalf("responses %+v, want one refusal", resps)
					}
					if r.vote != noNode {
						t.Fatalf("vote = %d after a refusal, want none", r.vote)
					}
				})
			}
		}
	}
}

// TestVote_ActiveLeaderHoldsOffACandidateOutsideTheConfiguration: within the
// minimum election timeout of hearing from the leader, such a candidate changes
// neither the term nor the vote (thesis 4.2.3, p. 42). A leadership transfer is
// the exception.
func TestVote_ActiveLeaderHoldsOffACandidateOutsideTheConfiguration(t *testing.T) {
	for name, ms := range outsideConfigurations() {
		t.Run(name, func(t *testing.T) {
			// follower heard from leader 1 the given number of ticks ago.
			follower := func(t *testing.T, ticks int) *raft {
				t.Helper()
				r := newOutsideVoter(t, ms)
				if err := r.step(proto.Message{Type: proto.Heartbeat, From: 1, To: 2, Term: 5}); err != nil {
					t.Fatalf("heartbeat: %v", err)
				}
				r.randomizedElectionTimeout = 1000 // never a candidate itself
				tickWithoutTime(r, ticks)
				if r.term != 5 || r.leaderID != 1 || r.vote != noNode {
					t.Fatalf("fixture: term %d, leader %d, vote %d", r.term, r.leaderID, r.vote)
				}
				return r
			}
			unchanged := func(t *testing.T, r *raft) {
				t.Helper()
				if r.term != 5 || r.leaderID != 1 || r.vote != noNode {
					t.Fatalf("term %d, leader %d, vote %d, want 5, 1 and none", r.term, r.leaderID, r.vote)
				}
			}
			timeout := int(newOutsideVoter(t, ms).electionTimeout)

			for _, ticks := range []int{0, timeout - 1} {
				r := follower(t, ticks)
				resps := askOutsideVote(t, r, proto.RequestPreVote, 5, 1, 0)
				if len(resps) != 1 || !resps[0].Reject {
					t.Fatalf("pre-vote %d ticks after the leader: %+v, want one refusal", ticks, resps)
				}
				unchanged(t, r)
				if resps := askOutsideVote(t, r, proto.RequestVote, 5, 1, 0); len(resps) != 0 {
					t.Fatalf("vote request %d ticks after the leader: %+v, want no answer", ticks, resps)
				}
				unchanged(t, r)
			}

			r := follower(t, 0)
			resps := askOutsideVote(t, r, proto.RequestVote, 5, 1, outsideCandidate)
			if len(resps) != 1 || resps[0].Reject || r.term != 6 || r.vote != outsideCandidate {
				t.Fatalf("transfer: %+v, term %d, vote %d, want a grant in term 6", resps, r.term, r.vote)
			}

			r = follower(t, timeout)
			resps = askOutsideVote(t, r, proto.RequestPreVote, 5, 1, 0)
			if len(resps) != 1 || resps[0].Reject {
				t.Fatalf("pre-vote after the election timeout: %+v, want a grant", resps)
			}
		})
	}
}

// newFourServerShard starts servers 1 to 4. The first three are the voters.
func newFourServerShard(t *testing.T) *ownTermShard {
	t.Helper()
	base := map[uint64]string{1: simAddress(1), 2: simAddress(2), 3: simAddress(3)}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: base})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	s := &ownTermShard{t: t, clusterSim: &clusterSim{
		seed:    1,
		rng:     mathrand.New(mathrand.NewSource(1)),
		removed: make(map[uint64]bool),
		history: newSimHistory(),
	}}
	for id := uint64(1); id <= 4; id++ {
		st := &simStore{testLogReader: *newTestLogReader(
			[]proto.Entry{bootstrap}, proto.State{Term: 1, Commit: 1})}
		st.membership = proto.Membership{Addresses: maps(base)}
		r := &simReplica{id: id, store: st, durableCommit: 1}
		if err := s.start(r); err != nil {
			t.Fatal(err)
		}
		s.replicas = append(s.replicas, r)
	}
	return s
}

// TestVote_FourVotersOneFailureElectsALeader: voters 1, 2 and 3, and server 4
// is added. The add is committed on 1 and 2, and 3 has not received it. Leader
// 1 sends one more entry, which only 4 stores, and stops. Only 4 can win, and
// it needs three of the four votes: those of 2, of 3 and its own.
func TestVote_FourVotersOneFailureElectsALeader(t *testing.T) {
	t.Run("the slow voter does not know the candidate", func(t *testing.T) {
		runFourVotersOneFailure(t, false)
	})
	t.Run("the slow voter knows the candidate as an observer", func(t *testing.T) {
		runFourVotersOneFailure(t, true)
	})
}

func runFourVotersOneFailure(t *testing.T, observerFirst bool) {
	t.Helper()
	s := newFourServerShard(t)
	one, two := s.replica(1).peer, s.replica(2).peer
	slow, four := s.replica(3).peer, s.replica(4).peer
	leaderTicks := func(n int) {
		t.Helper()
		for range n {
			s.tickOne(1)
			s.settle()
		}
	}

	for range 40 {
		if one.IsLeader() {
			break
		}
		leaderTicks(1)
	}
	if !one.IsLeader() || !one.r.hasCommittedEntryAtCurrentTerm() {
		t.Fatal(s.fail(errors.New("server 1 is not a ready leader")))
	}
	if observerFirst {
		if err := s.ask(1, proto.ConfigChange{
			Type: proto.AddNonVoting, ReplicaID: 4, Address: simAddress(4),
		}); err != nil {
			t.Fatalf("add 4 as an observer: %v", err)
		}
		leaderTicks(3)
	}

	// Server 3 misses the change that makes 4 a voter.
	s.cut(3)
	add := proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: simAddress(4)}
	if err := s.ask(1, add); err != nil {
		t.Fatalf("add 4 as a voter: %v", err)
	}
	leaderTicks(3)
	for _, p := range []*Peer{one, two, four} {
		if _, voter := p.GetMembership().Addresses[4]; !voter {
			t.Fatal(s.fail(errors.New("servers 1, 2 and 4 do not all list 4 as a voter")))
		}
	}
	ms := slow.GetMembership()
	_, voter := ms.Addresses[4]
	_, observer := ms.Observers[4]
	if voter || observer != observerFirst || s.stores(3, add) {
		t.Fatalf("server 3: lists 4 as voter %v, as observer %v, stores the change %v",
			voter, observer, s.stores(3, add))
	}

	// One more entry reaches only 4, and leader 1 stops.
	s.cut(1, 4)
	if _, err := one.Propose([]proto.Entry{{Type: proto.EntryNormal, Cmd: []byte("last")}}); err != nil {
		t.Fatalf("propose: %v", err)
	}
	s.replica(1).viewStale = true
	s.settle()
	last := four.r.log.lastIndex()
	if last != one.r.log.lastIndex() || last != two.r.log.lastIndex()+1 {
		t.Fatalf("last index of 1, 2 and 4: %d, %d, %d; want the entry on 1 and 4 only",
			one.r.log.lastIndex(), two.r.log.lastIndex(), last)
	}
	s.cut(1)

	// Servers 2 and 3 no longer hold off a candidate, and do not campaign.
	for _, id := range []uint64{2, 3} {
		r := s.replica(id).peer.r
		r.randomizedElectionTimeout = 1000
		for range r.electionTimeout + 1 {
			s.tickOne(id)
		}
	}
	for range 100 {
		if four.IsLeader() {
			break
		}
		s.tickOne(4)
		s.settle()
	}
	if got := quorum(four.r.remotes, four.r.witnesses); got != 3 {
		t.Fatalf("server 4 needs %d votes, want 3 of 4", got)
	}
	if !four.IsLeader() {
		t.Fatal(s.fail(errors.New("server 4 did not win: the shard has no leader with three of four voters up")))
	}
	if two.r.vote != 4 || slow.r.vote != 4 {
		t.Fatalf("votes of 2 and 3: %d and %d, want 4 for both", two.r.vote, slow.r.vote)
	}

	// The new leader brings 3 up to date and commits the last entry.
	for range 3 {
		s.tickOne(4)
		s.settle()
	}
	if !s.stores(3, add) || four.r.log.committed < last {
		t.Fatalf("server 3 stores the change %v, commit %d; want the change and a commit of at least %d",
			s.stores(3, add), four.r.log.committed, last)
	}
}
