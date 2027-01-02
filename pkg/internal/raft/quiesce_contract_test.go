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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestQuiesceWake_HealthyQuiescedShardKeepsItsLeaderPastTheFollowerTimeout
// asserts that an idle quiesced shard stays as it is: the leader's liveness
// probes reach the followers before their quiesced election timeout, three
// times over.
func TestQuiesceWake_HealthyQuiescedShardKeepsItsLeaderPastTheFollowerTimeout(t *testing.T) {
	n := newQuiesceNet(t, 1, 10)
	ld := quiesceLeader(t, n)
	term := ld.term
	for id, r := range n.nodes {
		if !r.quiesce.active {
			t.Fatalf("replica %d did not quiesce with its leader", id)
		}
	}

	// 300 ticks is the quiesced election timeout of a follower.
	for i := 1; i <= 901; i++ {
		n.tick()
		if ld.state != leader {
			t.Fatalf("replica 1 is %s after %d idle ticks, want leader", ld.state, i)
		}
		for id, r := range n.nodes {
			if r.term != term || !r.quiesce.active {
				t.Fatalf("replica %d after %d idle ticks: term %d, quiesced %v, want term %d, quiesced",
					id, i, r.term, r.quiesce.active, term)
			}
		}
	}
}

// TestQuiescedFollowerWaitsThreeLivenessIntervals asserts the length of the
// quiesced election timeout: 30 election timeouts, three liveness intervals.
func TestQuiescedFollowerWaitsThreeLivenessIntervals(t *testing.T) {
	q := newQuiesceState(true, 10)
	if got := q.quiesceElectionTimeout(); got != 300 {
		t.Fatalf("quiesceElectionTimeout = %d for an election timeout of 10, want 300", got)
	}

	members := map[uint64]string{1: "addr1", 2: "addr2", 3: "addr3"}
	cfg := raftTestCfgQuiesce(1, 1)
	cfg.HeartbeatRTT = 1
	cfg.ElectionRTT = 10
	r, err := newRaft(cfg, newTestLogReaderWithMembership(members))
	if err != nil {
		t.Fatalf("newRaft: %v", err)
	}
	r.becomeFollower(1, 2)
	r.quiesce.active = true

	for i := 1; i <= 299; i++ {
		r.tickFunc(r)
		if r.state != follower || !r.quiesce.active {
			t.Fatalf("after %d silent ticks: %s, quiesced %v, want a quiesced follower", i, r.state, r.quiesce.active)
		}
	}
	r.tickFunc(r)
	if r.state == follower || r.quiesce.active {
		t.Fatalf("after 300 silent ticks: %s, quiesced %v, want an awake replica that campaigns", r.state, r.quiesce.active)
	}
}

// quiescedReports ticks a quiesced follower of leader 2 for one election
// timeout and returns the sizes it reported to the leader.
func quiescedReports(t *testing.T, r *raft) []uint64 {
	t.Helper()
	var sizes []uint64
	for range r.electionTimeout {
		r.tickFunc(r)
		for _, m := range r.drainMessages() {
			if m.Type != proto.RateLimit || m.To != 2 {
				t.Fatalf("quiesced follower sent type %d to %d, want only reports to leader 2", m.Type, m.To)
			}
			sizes = append(sizes, m.Hint)
		}
	}
	if r.state != follower || !r.quiesce.active {
		t.Fatalf("replica is %s, quiesced %v, want a quiesced follower", r.state, r.quiesce.active)
	}
	return sizes
}

// TestTickQuiescedRateLimit_ReportsWhileFullThenTwice asserts the reports of a
// quiesced follower: one per election timeout while it is above its limit,
// two more once it is below the release level, then none. The second of the
// two follows the first after half an election timeout.
func TestTickQuiescedRateLimit_ReportsWhileFullThenTwice(t *testing.T) {
	r := newTestRaftRateLimited(1, 1000)
	r.becomeFollower(1, 2)
	r.drainMessages()
	r.quiesce.active = true

	r.rl.Set(5000)
	for i := 1; i <= 3; i++ {
		if got := quiescedReports(t, r); len(got) != 1 || got[0] != 5000 {
			t.Fatalf("interval %d while full: reports %v, want one of 5000", i, got)
		}
	}
	r.rl.Set(10)
	for i := 1; i <= 2; i++ {
		if got := quiescedReports(t, r); len(got) != 1 || got[0] != 10 {
			t.Fatalf("interval %d below the release level: reports %v, want one of 10", i, got)
		}
	}
	for i := 3; i <= 5; i++ {
		if got := quiescedReports(t, r); len(got) != 0 {
			t.Fatalf("interval %d below the release level: reports %v, want none", i, got)
		}
	}
}

// TestTickQuiescedRateLimit_RepeatsStartOver asserts that a quiesced follower
// that is no longer below the release level during its last reports owes the
// leader all of them again: each report it sends at or above the level starts
// a new expiry on the leader.
func TestTickQuiescedRateLimit_RepeatsStartOver(t *testing.T) {
	for _, tc := range []struct {
		name string
		held uint64
	}{
		{"above the limit", 5000},
		{"at the release level", 700},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRaftRateLimited(1, 1000)
			r.becomeFollower(1, 2)
			r.drainMessages()
			r.quiesce.active = true

			// The third report takes the place of a repeat, half an interval
			// after the second, so the last two share the fourth interval.
			for i, step := range []struct {
				held    uint64
				reports int
			}{{5000, 1}, {10, 1}, {tc.held, 1}, {10, 2}} {
				r.rl.Set(step.held)
				got := quiescedReports(t, r)
				if want := slices.Repeat([]uint64{step.held}, step.reports); !slices.Equal(got, want) {
					t.Fatalf("interval %d: reports %v, want %v", i+1, got, want)
				}
			}
			for i := 5; i <= 7; i++ {
				if got := quiescedReports(t, r); len(got) != 0 {
					t.Fatalf("interval %d: reports %v, want none", i, got)
				}
			}
		})
	}
}

// TestRaft_RateLimitMessageStoresFollowerState asserts that a follower's size
// report that arrives as a message reaches the leader's limiter, whether it
// raises or lowers the size.
func TestRaft_RateLimitMessageStoresFollowerState(t *testing.T) {
	r := newTestRaftRateLimited(1, 1000)
	electLeader(r)
	r.drainMessages()
	report := func(size uint64) {
		t.Helper()
		if err := r.step(proto.Message{Type: proto.RateLimit, From: 2, To: 1, Term: r.term, Hint: size}); err != nil {
			t.Fatalf("step(RateLimit %d): %v", size, err)
		}
	}
	if r.rateLimited() {
		t.Fatal("leader limited before any report")
	}
	report(5000)
	if !r.rateLimited() {
		t.Fatal("leader not limited after follower 2 reported 5000 of 1000 bytes")
	}
	report(10)
	if r.rateLimited() {
		t.Fatal("leader still limited after follower 2 reported 10 of 1000 bytes")
	}
}

// TestRaft_Unreachable_SnapshotStateUnchanged asserts that an unreachable
// report changes only a replicating peer: a snapshot transfer reports its own
// outcome, and a probing peer waits for its answer.
func TestRaft_Unreachable_SnapshotStateUnchanged(t *testing.T) {
	r := newTestRaftPreVoteDisabled(1)
	electLeader(r)
	r.drainMessages()
	rm := r.remotes[2]

	for _, tc := range []struct {
		name string
		set  func()
		want remoteState
	}{
		{"snapshot", func() { rm.becomeSnapshot(10, 3) }, remoteSnapshot},
		{"probe", func() { rm.becomeProbe(); rm.probeSent = true }, remoteProbe},
	} {
		tc.set()
		before := *rm
		if err := r.step(proto.Message{
			Type: proto.Unreachable, Origin: proto.OriginLocal, From: 2, Term: r.term,
		}); err != nil {
			t.Fatalf("%s: step(Unreachable): %v", tc.name, err)
		}
		if rm.state != tc.want {
			t.Fatalf("%s: peer is in state %s after the report, want %s", tc.name, rm.state, tc.want)
		}
		if *rm != before {
			t.Fatalf("%s: peer = %+v after the report, want %+v", tc.name, *rm, before)
		}
	}
}
