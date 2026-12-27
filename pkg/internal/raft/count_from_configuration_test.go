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
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// countShape is a voting set that does not list replica 1: voters full
// replicas and witnesses witnesses, all of them other replicas.
type countShape struct{ voters, witnesses int }

// countShapes covers odd and even voting sets of one to five members. Counting
// this replica on top lowers the number of other members a majority needs in
// the even ones and changes whose acknowledgement is enough in the odd ones.
func countShapes() []countShape {
	var shapes []countShape
	for voters := 1; voters <= 4; voters++ {
		shapes = append(shapes, countShape{voters, 0}, countShape{voters, 1})
	}
	return shapes
}

// majority is the number of members a majority of the shape needs, written out
// here so the tests do not take it from the code they check.
func (s countShape) majority() int {
	return map[int]int{1: 1, 2: 2, 3: 2, 4: 3, 5: 3}[s.voters+s.witnesses]
}

// newCountRaft builds replica 1 as a voter beside the shape's members and
// returns it with the other members' IDs, witnesses last.
func newCountRaft(t *testing.T, s countShape, lease bool) (*raft, []uint64) {
	t.Helper()
	cfg := raftTestCfg(1, 1)
	if lease {
		cfg = raftTestCfgLeaseRead(1, 1)
	}
	voters := map[uint64]string{1: "addr1"}
	witnesses := map[uint64]string{}
	var others []uint64
	for i := range s.voters + s.witnesses {
		id := uint64(i + 2)
		others = append(others, id)
		if i < s.voters {
			voters[id] = fmt.Sprintf("addr%d", id)
		} else {
			witnesses[id] = fmt.Sprintf("addr%d", id)
		}
	}
	logdb := newTestLogReaderWithMembership(voters)
	logdb.membership.Witnesses = witnesses
	r, err := newRaft(cfg, logdb)
	if err != nil {
		t.Fatalf("newRaft: %v", err)
	}
	if lease {
		setTestLeaseClock(r)
	}
	return r, others
}

// newUnlistedLeader returns a leader that the configuration no longer lists,
// with its no-op of the term appended and not committed.
func newUnlistedLeader(t *testing.T, s countShape, lease bool) (*raft, []uint64) {
	t.Helper()
	r, others := newCountRaft(t, s, lease)
	r.becomeCandidate()
	if err := r.becomeLeader(); err != nil {
		t.Fatalf("becomeLeader: %v", err)
	}
	r.setSelfMembership(false)
	if err := r.rebuildReplicaToBit(); err != nil {
		t.Fatalf("rebuildReplicaToBit: %v", err)
	}
	return r, others
}

// forEachShape runs f once per voting set of countShapes.
func forEachShape(t *testing.T, f func(t *testing.T, s countShape)) {
	t.Helper()
	for _, s := range countShapes() {
		t.Run(fmt.Sprintf("%d voters %d witnesses", s.voters, s.witnesses), func(t *testing.T) {
			f(t, s)
		})
	}
}

// TestQuorum_CountsThisReplicaOnlyWhenListed builds a leader and a candidate
// that the configuration does not list, and requires every majority to come
// from the listed members alone: one member short of a majority decides
// nothing although this replica agrees, and a majority of them decides without
// it.
func TestQuorum_CountsThisReplicaOnlyWhenListed(t *testing.T) {
	t.Run("commit", func(t *testing.T) {
		forEachShape(t, func(t *testing.T, s countShape) {
			r, others := newUnlistedLeader(t, s, false)
			last := r.log.lastIndex()
			need := s.majority()

			// This replica holds the entry durably; the others are one short.
			r.log.inmem.savedTo = last
			for _, id := range others[:need-1] {
				r.getRemote(id).match = last
			}
			if r.tryCommit() {
				t.Fatalf("index %d committed on %d of %d listed members", last, need-1, len(others))
			}

			// A majority holds it; this replica does not hold it durably.
			r.log.inmem.savedTo = last - 1
			r.getRemote(others[need-1]).match = last
			if !r.tryCommit() || r.log.committed != last {
				t.Fatalf("committed = %d with %d of %d listed members at %d, want %d",
					r.log.committed, need, len(others), last, last)
			}
		})
	})

	for _, round := range []struct {
		name     string
		campaign func(r *raft)
		during   roleState
		won      roleState
	}{
		{"vote", (*raft).becomeCandidate, candidate, leader},
		{"pre-vote", (*raft).becomePreCandidate, preCandidate, candidate},
	} {
		t.Run(round.name, func(t *testing.T) {
			// newRound returns a campaigning replica the configuration does
			// not list, with ownVote recorded or not.
			newRound := func(t *testing.T, s countShape, ownVote bool) (*raft, []uint64) {
				t.Helper()
				r, others := newCountRaft(t, s, false)
				round.campaign(r)
				r.setSelfMembership(false)
				if !ownVote {
					r.purgeDepartedVotes()
				}
				return r, others
			}
			answer := func(t *testing.T, r *raft, reject bool, ids []uint64) {
				t.Helper()
				for _, id := range ids {
					if err := r.handleVoteResp(proto.Message{From: id, Term: r.term, Reject: reject}); err != nil {
						t.Fatalf("handleVoteResp(%d): %v", id, err)
					}
				}
			}
			forEachShape(t, func(t *testing.T, s countShape) {
				need := s.majority()

				r, others := newRound(t, s, true)
				answer(t, r, false, others[:need-1])
				if r.checkElectionResult() || r.state != round.during {
					t.Fatalf("state = %v on %d of %d listed grants, want %v",
						r.state, need-1, len(others), round.during)
				}

				r, others = newRound(t, s, false)
				answer(t, r, false, others[:need])
				if r.state != round.won {
					t.Fatalf("state = %v on %d of %d listed grants, want %v",
						r.state, need, len(others), round.won)
				}

				// The round is lost once the listed members left cannot
				// make a majority, and not before.
				spare := len(others) - need
				r, others = newRound(t, s, false)
				answer(t, r, true, others[:spare])
				if r.state != round.during {
					t.Fatalf("state = %v on %d of %d listed rejections, want %v",
						r.state, spare, len(others), round.during)
				}
				answer(t, r, true, others[spare:spare+1])
				if r.state != follower {
					t.Fatalf("state = %v on %d of %d listed rejections, want follower",
						r.state, spare+1, len(others))
				}
			})
		})
	}

	t.Run("majority check", func(t *testing.T) {
		forEachShape(t, func(t *testing.T, s countShape) {
			r, others := newUnlistedLeader(t, s, false)
			r.resetRemoteActivity()
			need := s.majority()
			for _, id := range others[:need-1] {
				r.getRemote(id).setActive()
			}
			if r.hasQuorumActive() {
				t.Fatalf("%d of %d listed members active counts as a majority", need-1, len(others))
			}
			r.getRemote(others[need-1]).setActive()
			if !r.hasQuorumActive() {
				t.Fatalf("%d of %d listed members active is not a majority", need, len(others))
			}
		})
	})

	t.Run("ReadIndex", func(t *testing.T) {
		forEachShape(t, func(t *testing.T, s countShape) {
			r, others := newUnlistedLeader(t, s, false)
			r.log.commitTo(r.log.lastIndex())
			if err := r.handleLeaderReadIndex(proto.Message{Type: proto.ReadIndex, From: 1, Hint: 7}); err != nil {
				t.Fatalf("handleLeaderReadIndex: %v", err)
			}
			if len(r.pendingReadIndex) != 1 || len(r.readStates) != 0 {
				t.Fatalf("pending = %d, answered = %d before any listed member acknowledged, want 1 and 0",
					len(r.pendingReadIndex), len(r.readStates))
			}
			if p := r.pendingReadIndex[0]; p.ackBits != 0 || p.ackCount != 0 {
				t.Fatalf("a new read holds ackBits %b, ackCount %d, want none: this replica has no bit",
					p.ackBits, p.ackCount)
			}
			if _, seated := r.replicaToBit[r.replicaID]; seated {
				t.Fatal("this replica holds an acknowledgement bit")
			}

			need := s.majority()
			ack := func(ids []uint64) {
				for _, id := range ids {
					if err := r.handleHeartbeatResp(proto.Message{
						Type: proto.HeartbeatResp, From: id, Term: r.term, Hint: r.readIndexCtx,
					}); err != nil {
						t.Fatalf("handleHeartbeatResp(%d): %v", id, err)
					}
				}
			}
			ack(others[:need-1])
			if len(r.readStates) != 0 {
				t.Fatalf("read answered on %d of %d listed acknowledgements", need-1, len(others))
			}
			ack(others[need-1 : need])
			if len(r.readStates) != 1 {
				t.Fatalf("read not answered on %d of %d listed acknowledgements", need, len(others))
			}
		})
	})

	t.Run("lease", func(t *testing.T) {
		forEachShape(t, func(t *testing.T, s countShape) {
			r, others := newUnlistedLeader(t, s, true)
			need := s.majority()
			for _, id := range others[:need-1] {
				r.remoteLastAck[id] = r.now()
			}
			if r.hasValidLease() {
				t.Fatalf("lease valid on %d of %d listed acknowledgements", need-1, len(others))
			}
			r.remoteLastAck[others[need-1]] = r.now()
			if !r.hasValidLease() {
				t.Fatalf("lease not valid on %d of %d listed acknowledgements", need, len(others))
			}
		})
	})
}

// TestQuorum_SingleVoterAnswerNeedsThatVoter requires a read to be answered
// without a round only by the one voter itself. A leader the configuration
// does not list waits for that voter, and with no voter listed it answers
// nothing.
func TestQuorum_SingleVoterAnswerNeedsThatVoter(t *testing.T) {
	read := func(t *testing.T, r *raft) {
		t.Helper()
		r.log.commitTo(r.log.lastIndex())
		if err := r.handleLeaderReadIndex(proto.Message{Type: proto.ReadIndex, From: 1, Hint: 7}); err != nil {
			t.Fatalf("handleLeaderReadIndex: %v", err)
		}
		r.flushReadIndex()
	}

	t.Run("this replica is the voter", func(t *testing.T) {
		r, _ := newCountRaft(t, countShape{}, false)
		r.becomeCandidate()
		if err := r.becomeLeader(); err != nil {
			t.Fatalf("becomeLeader: %v", err)
		}
		read(t, r)
		if len(r.readStates) != 1 || len(r.pendingReadIndex) != 0 {
			t.Fatalf("answered = %d, pending = %d, want 1 and 0", len(r.readStates), len(r.pendingReadIndex))
		}
	})

	for _, s := range []countShape{{voters: 1}, {witnesses: 1}} {
		t.Run(fmt.Sprintf("another replica is the member, %d voters %d witnesses", s.voters, s.witnesses), func(t *testing.T) {
			r, _ := newUnlistedLeader(t, s, false)
			read(t, r)
			if len(r.readStates) != 0 || len(r.pendingReadIndex) != 1 {
				t.Fatalf("answered = %d, pending = %d, want 0 and 1", len(r.readStates), len(r.pendingReadIndex))
			}
			if got := r.pendingReadIndex[0].ackCount; got != 0 {
				t.Fatalf("ackCount = %d before the only voting member acknowledged, want 0", got)
			}
		})
	}

	t.Run("no voter is listed", func(t *testing.T) {
		r, _ := newUnlistedLeader(t, countShape{}, false)
		read(t, r)
		if len(r.readStates) != 0 {
			t.Fatal("a leader with no voter listed answered a read by itself")
		}
	})
}

// TestQuorum_EmptyVotingSetDecidesNothing requires that no majority exists
// when no voter is listed: nothing commits, no round ends, no lease holds.
func TestQuorum_EmptyVotingSetDecidesNothing(t *testing.T) {
	r, _ := newUnlistedLeader(t, countShape{}, true)
	r.log.inmem.savedTo = r.log.lastIndex()
	if r.tryCommit() {
		t.Error("tryCommit committed with no voter listed")
	}
	if r.hasQuorumActive() {
		t.Error("hasQuorumActive = true with no voter listed")
	}
	if r.hasValidLease() {
		t.Error("hasValidLease = true with no voter listed")
	}

	c, _ := newCountRaft(t, countShape{}, false)
	c.becomeCandidate()
	c.setSelfMembership(false)
	if got := c.tallyVotes(); got != votePending {
		t.Errorf("tallyVotes = %d with no voter listed, want votePending", got)
	}
}
