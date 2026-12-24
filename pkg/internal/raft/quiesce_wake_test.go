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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/server"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// quiesceNet is three replicas of one shard, all with quiesce enabled,
// whose messages are delivered in memory after every tick, standing in for
// the transport. While cut is set every message is dropped.
type quiesceNet struct {
	t     *testing.T
	nodes map[uint64]*raft
	cut   bool
}

// newQuiesceNet builds the three replicas with the given heartbeat and
// election RTTs and elects replica 1, whose heartbeat makes the other two its
// followers.
func newQuiesceNet(t *testing.T, heartbeatRTT, electionRTT uint64) *quiesceNet {
	t.Helper()
	members := map[uint64]string{1: "addr1", 2: "addr2", 3: "addr3"}
	n := &quiesceNet{t: t, nodes: make(map[uint64]*raft, len(members))}
	for id := range members {
		cfg := raftTestCfgQuiesce(1, id)
		cfg.HeartbeatRTT = heartbeatRTT
		cfg.ElectionRTT = electionRTT
		r, err := newRaft(cfg, newTestLogReaderWithMembership(members))
		if err != nil {
			t.Fatalf("newRaft %d: %v", id, err)
		}
		n.nodes[id] = r
	}
	electLeader(n.nodes[1])
	n.nodes[1].broadcastHeartbeat()
	n.deliver()
	for id, r := range n.nodes {
		if id != 1 && (r.state != follower || r.leaderID != 1) {
			t.Fatalf("replica %d: state %s leader %d, want follower of 1", id, r.state, r.leaderID)
		}
	}
	return n
}

// deliver hands every outbound message to its target until all replicas are
// quiet, and fails the test if they never are.
func (n *quiesceNet) deliver() {
	n.t.Helper()
	for range 100 {
		quiet := true
		for _, from := range []uint64{1, 2, 3} {
			msgs := slices.Clone(n.nodes[from].drainMessages())
			for _, m := range msgs {
				quiet = false
				to, ok := n.nodes[m.To]
				if n.cut || !ok {
					continue
				}
				if err := to.step(m); err != nil {
					n.t.Fatalf("replica %d step type %d from %d: %v", m.To, m.Type, m.From, err)
				}
			}
		}
		if quiet {
			return
		}
	}
	n.t.Fatal("replicas never went quiet")
}

// tick advances every replica by one tick and delivers what they send.
func (n *quiesceNet) tick() {
	n.t.Helper()
	for _, id := range []uint64{1, 2, 3} {
		r := n.nodes[id]
		r.tickFunc(r)
	}
	n.deliver()
}

// TestQuiesceWake_LeaderThatLosesQuorumCampaignsAtTheNormalTimeout pins that
// a quiesced leader that hears no acknowledgement for one liveness window
// steps down out of quiesce, with its idle count reset, and campaigns within
// twice the election timeout instead of the quiesced one (30 election
// timeouts).
func TestQuiesceWake_LeaderThatLosesQuorumCampaignsAtTheNormalTimeout(t *testing.T) {
	n := newQuiesceNet(t, 1, 10)
	ld := n.nodes[1]
	for i := 0; ld.quiesce.tick < ld.quiesce.threshold-1; i++ {
		if i > ld.quiesce.threshold {
			t.Fatalf("leader idle count %d never reached %d", ld.quiesce.tick, ld.quiesce.threshold-1)
		}
		n.tick()
	}
	// The next tick quiesces the leader; nothing it sends from here on is
	// delivered or answered.
	n.cut = true
	n.tick()
	if !ld.quiesce.active || ld.state != leader {
		t.Fatalf("leader not quiesced: active %v state %s", ld.quiesce.active, ld.state)
	}
	for i := 0; ld.state == leader; i++ {
		if i > ld.quiesce.livenessInterval {
			t.Fatalf("quiesced leader still leads %d ticks after its last acknowledgement", i)
		}
		n.tick()
	}
	if ld.quiesce.active {
		t.Fatal("leader that stepped down is still quiesced")
	}
	if ld.quiesce.tick != 0 {
		t.Fatalf("idle count %d after the step-down, want 0", ld.quiesce.tick)
	}
	for i := 0; ld.state == follower; i++ {
		if i >= 2*ld.electionTimeout {
			t.Fatalf("replica that stepped down has not campaigned after %d ticks", i)
		}
		n.tick()
	}
	if ld.state != preCandidate && ld.state != candidate {
		t.Fatalf("state %s after the election timeout, want a campaign", ld.state)
	}
}

// TestQuiesceWake_LeaderlessFollowerWakesOnAProposal pins that a proposal at
// a quiesced follower with no leader counts as activity before it is refused.
// No code path reaches this state: every path that clears the leader leaves
// quiesce first (TestQuiesceWake_TransitionsEndQuiesce). The test pins the
// second guard in stepFollower.
func TestQuiesceWake_LeaderlessFollowerWakesOnAProposal(t *testing.T) {
	r := newTestRaftQuiesce(2)
	r.becomeFollower(1, noLeader)
	r.quiesce.active = true

	err := r.step(proto.Message{
		Type:    proto.Propose,
		From:    2,
		Origin:  proto.OriginLocal,
		Entries: []proto.Entry{{Cmd: []byte("data")}},
	})
	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("propose without a leader: %v, want NotLeaderError", err)
	}
	if r.quiesce.active {
		t.Fatal("leaderless follower still quiesced after a proposal")
	}
}

// TestQuiesceWake_FollowerThatForwardsAReadWakes pins that a quiesced
// follower that forwards a read to its leader leaves quiesce.
func TestQuiesceWake_FollowerThatForwardsAReadWakes(t *testing.T) {
	r := newTestRaftQuiesce(2)
	if err := r.step(proto.Message{Type: proto.Heartbeat, From: 1, Term: 1}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	if err := r.step(proto.Message{Type: proto.Quiesce, From: 1, Term: 1}); err != nil {
		t.Fatalf("quiesce: %v", err)
	}
	if !r.quiesce.active {
		t.Fatal("precondition: follower not quiesced by its leader")
	}
	r.drainMessages()

	if err := r.step(proto.Message{Type: proto.ReadIndex, From: 3, Term: 1, Hint: 7}); err != nil {
		t.Fatalf("forwarded read: %v", err)
	}
	if fwd := collectMessages(r, proto.ReadIndex); len(fwd) != 1 || fwd[0].To != 1 {
		t.Fatalf("read not forwarded to the leader: %v", fwd)
	}
	if r.quiesce.active {
		t.Fatal("follower still quiesced after forwarding a read")
	}
}

// TestQuiesceWake_LeaderKeepsItsQuorumThroughQuiesceEntry pins that a leader
// with HeartbeatRTT above 1 keeps its live quorum across quiesce entry,
// whatever the offset between its last activity and its heartbeat and
// CheckQuorum cycles: the first quiesced CheckQuorum must see the peers'
// answers to a round sent at entry.
func TestQuiesceWake_LeaderKeepsItsQuorumThroughQuiesceEntry(t *testing.T) {
	// idle covers quiesce entry (ten election timeouts) and two quiesced
	// CheckQuorum windows (ten election timeouts each) after it.
	const heartbeatRTT, electionRTT, idle = 3, 10, 350
	for offset := range heartbeatRTT * electionRTT {
		n := newQuiesceNet(t, heartbeatRTT, electionRTT)
		ld := n.nodes[1]
		term := ld.term
		for range offset {
			n.tick()
		}
		ld.recordActivity()
		for i := range idle {
			n.tick()
			if ld.state != leader || ld.term != term {
				t.Fatalf("offset %d: leader lost leadership at idle tick %d (state %s, term %d, quiesced %v)",
					offset, i, ld.state, ld.term, ld.quiesce.active)
			}
		}
		if !ld.quiesce.active {
			t.Fatalf("offset %d: leader not quiesced after %d idle ticks", offset, idle)
		}
		for id, r := range n.nodes {
			if r.leaderID != 1 {
				t.Fatalf("offset %d: replica %d follows %d, want 1", offset, id, r.leaderID)
			}
		}
	}
}

// quiesceLeader ticks n until its leader, replica 1, has quiesced, and
// returns it.
func quiesceLeader(t *testing.T, n *quiesceNet) *raft {
	t.Helper()
	ld := n.nodes[1]
	for i := 0; !ld.quiesce.active; i++ {
		if i > 2*ld.quiesce.threshold {
			t.Fatalf("leader not quiesced after %d ticks", i)
		}
		n.tick()
	}
	if ld.state != leader {
		t.Fatalf("replica 1 is %s once quiesced, want leader", ld.state)
	}
	return ld
}

// TestQuiesceWake_LeaderWakesOnARefusedForwardedProposal pins that a quiesced
// leader that refuses a forwarded proposal, here because the host-wide log
// memory limit is reached, still leaves quiesce: the follower that forwarded
// it is awake, and a leader that stayed asleep would see it campaign.
func TestQuiesceWake_LeaderWakesOnARefusedForwardedProposal(t *testing.T) {
	n := newQuiesceNet(t, 1, 10)
	ld := quiesceLeader(t, n)
	g := server.NewRateLimiter(100)
	g.SetStoredSource(fullStoredSource)
	ld.log.inmem.globalRL = g

	err := ld.step(forwardedPropose(ld, proto.Entry{Cmd: []byte("forwarded")}))
	if !errors.Is(err, ErrLogMemoryFull) {
		t.Fatalf("forwarded propose at a full leader: %v, want ErrLogMemoryFull", err)
	}
	if ld.quiesce.active {
		t.Fatal("leader still quiesced after refusing a forwarded proposal")
	}
	if ld.quiesce.tick != 0 {
		t.Fatalf("idle count %d after a refused proposal, want 0", ld.quiesce.tick)
	}
}

// TestQuiesceWake_TransitionsEndQuiesce pins, transition by transition, which
// changes of role or leader end quiesce and restart the idle count, and that
// the same leader named again keeps it. Each start state is reached through
// the transitions a running replica takes; the idle count is then set so a
// reset is visible.
func TestQuiesceWake_TransitionsEndQuiesce(t *testing.T) {
	const idleCount = 3
	// quiescedFollower is replica 2 following 1 at term 1, quiesced by it.
	quiescedFollower := func(t *testing.T) *raft {
		r := newTestRaftQuiesce(2)
		if err := r.step(proto.Message{Type: proto.Heartbeat, From: 1, Term: 1}); err != nil {
			t.Fatalf("heartbeat: %v", err)
		}
		if err := r.step(proto.Message{Type: proto.Quiesce, From: 1, Term: 1}); err != nil {
			t.Fatalf("quiesce: %v", err)
		}
		r.drainMessages()
		return r
	}
	cases := []struct {
		name       string
		start      func(t *testing.T) *raft
		transition func(t *testing.T, r *raft)
		wantActive bool
		wantTick   int
	}{
		{
			name: "leaderless read",
			start: func(t *testing.T) *raft {
				r := newTestRaftQuiesce(2)
				r.becomeFollower(1, noLeader)
				return r
			},
			transition: func(t *testing.T, r *raft) {
				if err := r.step(proto.Message{Type: proto.ReadIndex, From: 2, Origin: proto.OriginLocal, Hint: 7}); err == nil {
					t.Fatal("read without a leader was not refused")
				}
			},
		},
		{
			name: "becomeLeader",
			start: func(t *testing.T) *raft {
				r := quiescedFollower(t)
				r.becomeCandidate()
				return r
			},
			transition: func(t *testing.T, r *raft) {
				if err := r.becomeLeader(); err != nil {
					t.Fatalf("becomeLeader: %v", err)
				}
			},
		},
		{
			name:       "becomeCandidate",
			start:      quiescedFollower,
			transition: func(t *testing.T, r *raft) { r.becomeCandidate() },
		},
		{
			name:       "becomePreCandidate",
			start:      quiescedFollower,
			transition: func(t *testing.T, r *raft) { r.becomePreCandidate() },
		},
		{
			name:       "another known leader",
			start:      quiescedFollower,
			transition: func(t *testing.T, r *raft) { r.becomeFollower(r.term, 3) },
		},
		{
			name:       "leader becomes unknown",
			start:      quiescedFollower,
			transition: func(t *testing.T, r *raft) { r.becomeFollower(r.term, noLeader) },
		},
		{
			name:  "same leader in a newer term",
			start: quiescedFollower,
			transition: func(t *testing.T, r *raft) {
				if err := r.step(proto.Message{Type: proto.Heartbeat, From: 1, Term: r.term + 2}); err != nil {
					t.Fatalf("heartbeat: %v", err)
				}
			},
		},
		{
			name:       "same leader again",
			start:      quiescedFollower,
			transition: func(t *testing.T, r *raft) { r.becomeFollower(r.term, 1) },
			wantActive: true,
			wantTick:   idleCount,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.start(t)
			r.quiesce.tick = idleCount
			tc.transition(t, r)
			if r.quiesce.active != tc.wantActive {
				t.Fatalf("quiesce.active = %v after the transition, want %v", r.quiesce.active, tc.wantActive)
			}
			if r.quiesce.tick != tc.wantTick {
				t.Fatalf("quiesce.tick = %d after the transition, want %d", r.quiesce.tick, tc.wantTick)
			}
		})
	}
}
