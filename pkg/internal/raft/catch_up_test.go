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

// catchUpLeader is a leader, replica 1, whose only other member is the
// non-voting replica 2, with a catch-up of that replica started.
type catchUpLeader struct {
	t *testing.T
	p *Peer
	c *CatchUp
}

func newCatchUpLeader(t *testing.T) *catchUpLeader {
	t.Helper()
	p := newTestPeer(t, testConfig(), proto.State{}, proto.Membership{
		Addresses: map[uint64]string{1: "addr1"},
		Observers: map[uint64]string{2: "addr2"},
	})
	electSingleNodeLeader(t, p)
	runUpdateCycles(t, p)
	l := &catchUpLeader{t: t, p: p, c: NewCatchUp(2)}
	p.StartCatchUp(l.c)
	return l
}

// observer returns the leader's view of replica 2.
func (l *catchUpLeader) observer() *remote {
	l.t.Helper()
	rm := l.p.r.observers[2]
	if rm == nil {
		l.t.Fatal("replica 2 is not a non-voting member")
	}
	return rm
}

// write appends one entry to the leader's log.
func (l *catchUpLeader) write() {
	l.t.Helper()
	if _, err := l.p.Propose([]proto.Entry{{Type: proto.EntryNormal, Cmd: []byte("x")}}); err != nil {
		l.t.Fatalf("Propose: %v", err)
	}
	runUpdateCycles(l.t, l.p)
}

// ack acknowledges index from replica 2.
func (l *catchUpLeader) ack(index uint64) {
	l.t.Helper()
	if err := l.p.Handle(proto.Message{
		Type: proto.ReplicateResp, From: 2, Term: l.p.r.term, LogIndex: index,
	}); err != nil {
		l.t.Fatalf("acknowledge %d: %v", index, err)
	}
}

// answer is a heartbeat answer from replica 2, which carries no progress.
func (l *catchUpLeader) answer() {
	l.t.Helper()
	if err := l.p.Handle(proto.Message{Type: proto.HeartbeatResp, From: 2, Term: l.p.r.term}); err != nil {
		l.t.Fatalf("heartbeat answer: %v", err)
	}
}

// ended returns the outcome, if there is one.
func (l *catchUpLeader) ended() (bool, error) {
	select {
	case err := <-l.c.Done():
		return true, err
	default:
		return false, nil
	}
}

// requireRunning fails the test if the catch-up has ended.
func (l *catchUpLeader) requireRunning(when string) {
	l.t.Helper()
	if ended, err := l.ended(); ended {
		l.t.Fatalf("%s: catch-up ended with %v after %d rounds, want it running", when, err, l.c.rounds)
	}
}

// runRounds completes n rounds of ticks ticks each: every round ends with an
// acknowledgement of its target while the log has grown past it.
func (l *catchUpLeader) runRounds(n, ticks int) {
	l.t.Helper()
	for range n {
		want, target := l.c.rounds+1, l.c.target
		l.write()
		for i := range ticks {
			if i == ticks-1 {
				l.ack(target)
			}
			l.p.Tick()
		}
		if l.c.rounds != want {
			l.t.Fatalf("completed %d rounds, want %d", l.c.rounds, want)
		}
	}
}

// requireCatchUpError checks that the leader gave the server up, and why.
func requireCatchUpError(t *testing.T, err error, stalled bool) {
	t.Helper()
	var got *CatchUpError
	if !errors.As(err, &got) || !errors.Is(err, ErrCatchUp) {
		t.Fatalf("catch-up ended with %v, want a *CatchUpError matching ErrCatchUp", err)
	}
	if got.Stalled != stalled || got.ReplicaID != 2 {
		t.Fatalf("catch-up ended with %+v, want replica 2 and Stalled=%v", got, stalled)
	}
}

// TestCatchUp_PromotesAfterAShortLastRound pins the rule of thesis 4.2.1: the
// server is ready to be promoted after ten rounds, whatever the earlier ones
// took, when the last was shorter than an election timeout. The promotion the
// leader then accepts makes it a voter.
func TestCatchUp_PromotesAfterAShortLastRound(t *testing.T) {
	l := newCatchUpLeader(t)
	l.p.Tick()

	// A long first round: progress all along, its target reached late.
	for range 3 {
		l.write()
	}
	l.c.target = l.p.r.log.lastIndex()
	for index := uint64(1); index < l.c.target; index++ {
		l.ack(index)
		for range l.p.r.electionTimeout - 1 {
			l.p.Tick()
		}
	}
	if l.c.roundTicks <= l.p.r.electionTimeout || l.c.rounds != 0 {
		t.Fatalf("first round: %d ticks, %d rounds complete; want a long unfinished round", l.c.roundTicks, l.c.rounds)
	}
	l.runRounds(catchUpRounds-1, 2)
	l.requireRunning("after nine rounds")

	target := l.c.target
	for range l.p.r.electionTimeout - 2 {
		l.p.Tick()
	}
	l.requireRunning("in the tenth round")
	l.ack(target)
	l.p.Tick()
	if ended, err := l.ended(); !ended || err != nil {
		t.Fatalf("after ten rounds, the last one short: ended=%v err=%v, want a server that is caught up", ended, err)
	}

	if err := l.p.ProposeConfigChange(proto.ConfigChange{Type: proto.AddNode, ReplicaID: 2, Address: "addr2"}); err != nil {
		t.Fatalf("promotion refused right after the catch-up: %v", err)
	}
	l.ack(l.p.r.log.lastIndex())
	runUpdateCycles(t, l.p)
	if _, voter := l.p.GetMembership().Addresses[2]; !voter {
		t.Fatal("the committed promotion did not make replica 2 a voter")
	}
}

// TestCatchUp_LongLastRoundGivesUp pins that a server whose tenth round takes
// an election timeout is given up although it makes progress all the time.
func TestCatchUp_LongLastRoundGivesUp(t *testing.T) {
	l := newCatchUpLeader(t)
	l.p.Tick()
	l.runRounds(catchUpRounds-1, 2)

	for range l.p.r.electionTimeout {
		l.write()
	}
	l.c.target = l.p.r.log.lastIndex()
	for i := range l.p.r.electionTimeout {
		l.requireRunning("before the tenth round took an election timeout")
		if i%2 == 0 {
			l.ack(l.observer().match + 1)
		}
		l.p.Tick()
	}
	ended, err := l.ended()
	if !ended {
		t.Fatal("the tenth round took an election timeout and the catch-up goes on")
	}
	requireCatchUpError(t, err, false)
}

// TestCatchUp_NoProgressGivesUp pins that a server that acknowledges nothing
// new for an election timeout is given up, silent or not, and also when the
// leader believes from earlier that it holds the whole log.
func TestCatchUp_NoProgressGivesUp(t *testing.T) {
	for name, tc := range map[string]struct {
		answers bool // it answers heartbeats
		held    bool // the leader saw it hold the whole log before
	}{
		"silent":                  {},
		"answers without entries": {answers: true},
		"stopped when up to date": {held: true},
	} {
		t.Run(name, func(t *testing.T) {
			l := newCatchUpLeader(t)
			if tc.held {
				l.ack(l.p.r.log.lastIndex())
			}
			l.p.Tick()
			for range l.p.r.electionTimeout {
				l.requireRunning("before an election timeout without progress")
				if tc.answers {
					l.answer()
				}
				l.p.Tick()
			}
			ended, err := l.ended()
			if !ended {
				t.Fatal("no progress for an election timeout and the catch-up goes on")
			}
			requireCatchUpError(t, err, true)
			if l.c.rounds != 0 {
				t.Fatalf("completed %d rounds without an answer that moves it, want 0", l.c.rounds)
			}
		})
	}
}

// TestCatchUp_SnapshotTransferIsProgress pins that a snapshot on its way to the
// server does not count against it for as long as the transfer's own limit
// allows, and that a transfer reported failed does.
func TestCatchUp_SnapshotTransferIsProgress(t *testing.T) {
	const seq = 7
	report := func(l *catchUpLeader, failed bool) {
		l.t.Helper()
		if err := l.p.Handle(proto.Message{
			Type: proto.SnapshotStatus, From: 2, Hint: seq, Reject: failed, Origin: proto.OriginLocal,
		}); err != nil {
			l.t.Fatalf("SnapshotStatus: %v", err)
		}
	}
	start := func(t *testing.T) *catchUpLeader {
		l := newCatchUpLeader(t)
		l.write()
		l.p.Tick()
		l.observer().becomeSnapshot(l.p.r.log.lastIndex(), seq)
		return l
	}

	t.Run("in transfer", func(t *testing.T) {
		l := start(t)
		for range snapshotTransferTicks - 1 {
			l.p.Tick()
		}
		l.requireRunning("while the snapshot is on its way")
		report(l, false)
		for range l.p.r.electionTimeout + 1 {
			l.p.Tick()
		}
		l.requireRunning("while the server installs the snapshot")
		l.ack(l.p.r.log.lastIndex())
		l.p.Tick()
		if ended, err := l.ended(); !ended || err != nil {
			t.Fatalf("after the snapshot: ended=%v err=%v, want a server that is caught up", ended, err)
		}
	})

	t.Run("failed", func(t *testing.T) {
		l := start(t)
		report(l, true)
		for range l.p.r.electionTimeout {
			l.p.Tick()
		}
		ended, err := l.ended()
		if !ended {
			t.Fatal("the transfer failed an election timeout ago and the catch-up goes on")
		}
		requireCatchUpError(t, err, true)
	})
}

// TestCatchUp_WaitsForAnEarlierChange pins that a server that is caught up is
// not reported ready while another membership change is unfinished, and that
// the wait alone does not give it up.
func TestCatchUp_WaitsForAnEarlierChange(t *testing.T) {
	l := newCatchUpLeader(t)
	l.p.r.pendingConfigChange = true
	for range 3 * l.p.r.electionTimeout {
		l.ack(l.p.r.log.lastIndex())
		l.p.Tick()
	}
	l.requireRunning("while an earlier change is unfinished")
	if l.c.rounds != catchUpRounds {
		t.Fatalf("completed %d rounds, want %d", l.c.rounds, catchUpRounds)
	}
	l.p.r.pendingConfigChange = false
	l.ack(l.p.r.log.lastIndex())
	l.p.Tick()
	if ended, err := l.ended(); !ended || err != nil {
		t.Fatalf("after the earlier change: ended=%v err=%v, want a server that is caught up", ended, err)
	}
}

// TestCatchUp_EndsWithItsReason pins the outcomes that are not a verdict on the
// server: the leader lost its leadership, the member was removed, the replica
// never was one, and nobody waits any more.
func TestCatchUp_EndsWithItsReason(t *testing.T) {
	for name, tc := range map[string]struct {
		replicaID uint64
		disturb   func(*catchUpLeader)
		want      error
	}{
		"leader deposed": {
			disturb: func(l *catchUpLeader) { l.p.r.becomeFollower(l.p.r.term+1, noLeader) },
			want:    ErrCatchUpLeaderChanged,
		},
		"member removed": {
			disturb: func(l *catchUpLeader) { delete(l.p.r.observers, 2) },
			want:    ErrCatchUpNotObserver,
		},
		"never a member": {replicaID: 9, want: ErrCatchUpNotObserver},
		"cancelled": {
			disturb: func(l *catchUpLeader) { l.c.Cancel() },
			want:    errCatchUpCancelled,
		},
	} {
		t.Run(name, func(t *testing.T) {
			l := newCatchUpLeader(t)
			if tc.replicaID != 0 {
				l.c.replicaID = tc.replicaID
			}
			l.p.Tick()
			l.requireRunning("after its first tick")
			ticks := l.p.r.electionTimeout
			if tc.disturb != nil {
				tc.disturb(l)
				ticks = 1
			}
			for range ticks {
				l.p.Tick()
			}
			if ended, err := l.ended(); !ended || !errors.Is(err, tc.want) {
				t.Fatalf("ended=%v err=%v, want %v", ended, err, tc.want)
			}
			if len(l.p.r.catchUps) != 0 {
				t.Fatalf("%d catch-ups left after the outcome, want 0", len(l.p.r.catchUps))
			}
		})
	}
}
