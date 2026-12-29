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

// catchUpKey is the proposal key of the promotions in these tests.
const catchUpKey = 77

// catchUpFixture is a single voter, replica 1, that leads and brings its
// observer, replica 2, up to date.
type catchUpFixture struct {
	t        *testing.T
	p        *Peer
	promoted int   // calls of BeforePromote
	appended int   // calls of Ended without an error
	ended    int   // calls of Ended with an error
	err      error // what Ended received
}

func newCatchUpFixture(t *testing.T) *catchUpFixture {
	t.Helper()
	return newCatchUpFixtureAt(t, 1, nil)
}

// newCatchUpFixtureAt is newCatchUpFixture with the index of the configuration
// and the identities it holds.
func newCatchUpFixtureAt(t *testing.T, configChangeID uint64, identities map[uint64]string) *catchUpFixture {
	t.Helper()
	quietLogs(t)
	p := newTestPeer(t, testConfig(), proto.State{}, proto.Membership{
		ConfigChangeID: configChangeID,
		Addresses:      map[uint64]string{1: "addr1"},
		Observers:      map[uint64]string{2: "addr2"},
		Identities:     identities,
	})
	electSingleNodeLeader(t, p)
	runUpdateCycles(t, p)
	return &catchUpFixture{t: t, p: p}
}

// start asks for the promotion of replica 2.
func (f *catchUpFixture) start() {
	f.startChange(proto.ConfigChange{Type: proto.AddNode, ReplicaID: 2, Address: "addr2"})
}

// startChange asks for the promotion that change makes.
func (f *catchUpFixture) startChange(change proto.ConfigChange) {
	f.p.StartCatchUp(CatchUp{
		Change:        change,
		Key:           catchUpKey,
		Abandoned:     func() bool { return false },
		BeforePromote: func() bool { f.promoted++; return true },
		Ended:         f.end,
	})
}

func (f *catchUpFixture) end(err error) {
	if err == nil {
		f.appended++
		return
	}
	f.ended++
	f.err = err
}

// tick runs one leader tick and everything it leads to, and returns what
// committed.
func (f *catchUpFixture) tick() []proto.Entry {
	f.t.Helper()
	f.p.Tick()
	return runUpdateCycles(f.t, f.p)
}

// ack reports that replica 2 holds the log up to index.
func (f *catchUpFixture) ack(index uint64) {
	f.t.Helper()
	if err := f.p.Handle(proto.Message{
		Type: proto.ReplicateResp, From: 2, Term: f.p.r.term, LogIndex: index,
	}); err != nil {
		f.t.Fatalf("acknowledge %d: %v", index, err)
	}
}

// propose appends and commits one command.
func (f *catchUpFixture) propose() {
	f.t.Helper()
	if _, err := f.p.Propose([]proto.Entry{{Type: proto.EntryNormal, Cmd: []byte("x")}}); err != nil {
		f.t.Fatalf("propose: %v", err)
	}
	runUpdateCycles(f.t, f.p)
}

// round runs one round of a tick: the server acknowledges what the log held
// when the round began, while two further commands keep the next round from
// ending at once.
func (f *catchUpFixture) round() {
	f.t.Helper()
	held := f.p.r.log.lastIndex()
	f.propose()
	f.propose()
	f.ack(held)
	f.tick()
}

// wantRunning fails the test unless the catch-up goes on.
func (f *catchUpFixture) wantRunning(when string) {
	f.t.Helper()
	if f.ended != 0 || f.promoted != 0 || len(f.p.r.catchUps) != 1 {
		f.t.Fatalf("%s: ended=%d (%v) promoted=%d running=%d, want a running catch-up",
			when, f.ended, f.err, f.promoted, len(f.p.r.catchUps))
	}
}

// wantEnded fails the test unless the catch-up ended with want and left
// replica 2 an observer with no promotion in the log.
func (f *catchUpFixture) wantEnded(want error) {
	f.t.Helper()
	if f.ended != 1 || !errors.Is(f.err, want) {
		f.t.Fatalf("ended=%d with %v, want once with %v", f.ended, f.err, want)
	}
	if f.promoted != 0 || len(f.p.r.catchUps) != 0 {
		f.t.Fatalf("promoted=%d running=%d after the end, want 0 and 0", f.promoted, len(f.p.r.catchUps))
	}
	if f.p.r.observers[2] == nil || f.p.r.remotes[2] != nil {
		f.t.Fatal("replica 2 is no longer an observer")
	}
	if f.p.r.hasConfigChangeToApply() {
		f.t.Fatal("a membership change is in the log")
	}
}

// wantVoter fails the test unless replica 2 votes.
func (f *catchUpFixture) wantVoter() {
	f.t.Helper()
	if f.ended != 0 || f.promoted != 1 {
		f.t.Fatalf("ended=%d (%v) promoted=%d, want one promotion", f.ended, f.err, f.promoted)
	}
	if f.p.r.remotes[2] == nil || f.p.r.observers[2] != nil {
		f.t.Fatal("replica 2 is no voter after its promotion committed")
	}
}

// TestCatchUp_PromotesAfterAShortLastRound: nine rounds may be long, the tenth
// decides. Before it ends nothing is appended for the new server, and it stays
// out of the quorum.
func TestCatchUp_PromotesAfterAShortLastRound(t *testing.T) {
	f := newCatchUpFixture(t)
	f.propose()
	f.start()
	f.tick()

	long := f.p.r.electionTimeout + 2
	for n := 1; n < catchUpRounds; n++ {
		held := f.p.r.log.lastIndex()
		f.propose()
		f.propose()
		// Progress within the round keeps it going past an election timeout.
		for i := range long - 1 {
			if i == long/2 {
				f.ack(held - 1)
			}
			f.tick()
		}
		f.ack(held)
		f.tick()
		f.wantRunning("after a long early round")
	}
	if quorum(f.p.r.remotes, f.p.r.witnesses) != 1 {
		t.Fatal("the new server counts toward the majority before its promotion")
	}

	held := f.p.r.log.lastIndex()
	f.ack(held)
	committed := f.tick()
	f.wantVoter()
	if f.appended != 1 {
		t.Fatalf("told %d times that the promotion is in the log, want 1", f.appended)
	}
	if len(committed) != 1 || committed[0].Key != catchUpKey || committed[0].Type != proto.EntryConfigChange {
		t.Fatalf("committed %+v, want the one promotion with its key", committed)
	}
}

// TestCatchUp_LongLastRoundGivesUp: a server that makes progress but takes an
// election timeout for the tenth round is not promoted.
func TestCatchUp_LongLastRoundGivesUp(t *testing.T) {
	f := newCatchUpFixture(t)
	f.start()
	f.tick()
	for range catchUpRounds - 1 {
		f.round()
		f.wantRunning("after a short early round")
	}

	// The last round began with two entries to store; the server stores one.
	first := f.p.r.observers[2].match
	for i := range f.p.r.electionTimeout {
		f.wantRunning("in the last round")
		if i == f.p.r.electionTimeout/2 {
			f.ack(first + 1)
		}
		f.tick()
	}
	f.wantEnded(ErrCatchUpTooSlow)
}

// TestCatchUp_NoProgressGivesUp: a server that never answers, and one that
// stops answering, are given up after an election timeout. What the leader
// knew of a server from before the call counts for nothing.
func TestCatchUp_NoProgressGivesUp(t *testing.T) {
	t.Run("never answers", func(t *testing.T) {
		f := newCatchUpFixture(t)
		// Replica 2 held everything once and is down now.
		f.ack(f.p.r.log.lastIndex())
		f.start()
		for range f.p.r.electionTimeout - 1 {
			f.tick()
			f.wantRunning("before an election timeout")
		}
		f.tick()
		f.wantEnded(ErrCatchUpNoProgress)
	})
	t.Run("stops answering", func(t *testing.T) {
		f := newCatchUpFixture(t)
		f.start()
		f.tick()
		f.round()
		for range f.p.r.electionTimeout {
			f.wantRunning("before an election timeout")
			f.tick()
		}
		f.wantEnded(ErrCatchUpNoProgress)
	})
}

// TestCatchUp_SnapshotTransferIsProgress: the wait for progress stands still
// while a snapshot is on its way, for as long as the transfer runs, and goes
// on when the transfer failed.
func TestCatchUp_SnapshotTransferIsProgress(t *testing.T) {
	// status reports the end of the transfer with sequence seq.
	status := func(f *catchUpFixture, seq uint64, reject bool) {
		f.t.Helper()
		if err := f.p.Handle(proto.Message{
			Type: proto.SnapshotStatus, From: 2, To: 1, Hint: seq, Reject: reject,
			Origin: proto.OriginLocal,
		}); err != nil {
			f.t.Fatalf("snapshot status: %v", err)
		}
	}
	// begin starts a catch-up whose server receives a snapshot as stream 5.
	begin := func(t *testing.T) (f *catchUpFixture, stream *uint64) {
		f = newCatchUpFixture(t)
		stream = new(uint64)
		f.p.SetSnapshotStreamSource(func(id uint64) uint64 {
			if id != 2 {
				t.Errorf("asked for the stream to replica %d", id)
			}
			return *stream
		})
		f.start()
		f.tick()
		*stream = 5
		f.p.r.observers[2].becomeSnapshot(f.p.r.log.lastIndex(), 5)
		return f, stream
	}

	t.Run("a slow stream ends and is installed", func(t *testing.T) {
		f, stream := begin(t)
		for range 3 * snapshotTransferTicks {
			f.tick()
			f.wantRunning("while the stream runs")
		}
		*stream = 0
		for range snapshotAckWaitMultiplier * f.p.r.electionTimeout {
			f.tick()
			f.wantRunning("while the server installs the snapshot")
		}
		f.ack(f.p.r.log.lastIndex())
		f.tick()
		f.wantVoter()
	})

	t.Run("a refused second request leaves the stream running", func(t *testing.T) {
		f, _ := begin(t)
		status(f, 6, true)
		for range 2 * f.p.r.electionTimeout {
			f.tick()
			f.wantRunning("while the first stream runs")
		}
	})

	t.Run("a failed stream is no progress", func(t *testing.T) {
		f, stream := begin(t)
		f.tick()
		status(f, 5, true)
		*stream = 0
		for range f.p.r.electionTimeout {
			f.tick()
		}
		f.wantEnded(ErrCatchUpNoProgress)
	})
}

// TestCatchUp_WaitsForAnEarlierChange: a caught-up server is promoted only
// when no earlier membership change is left to apply, and one that falls
// behind during that wait is given up.
func TestCatchUp_WaitsForAnEarlierChange(t *testing.T) {
	// begin leaves replica 3's addition appended and not committed: it is not
	// persisted before the update cycles run.
	begin := func(t *testing.T) *catchUpFixture {
		f := newCatchUpFixture(t)
		if err := f.p.ProposeConfigChange(proto.ConfigChange{
			Type: proto.AddNonVoting, ReplicaID: 3, Address: "addr3",
		}); err != nil {
			t.Fatalf("the earlier change: %v", err)
		}
		f.start()
		f.p.Tick()
		return f
	}

	t.Run("promoted after it", func(t *testing.T) {
		f := begin(t)
		for range 3 * f.p.r.electionTimeout {
			f.ack(f.p.r.log.lastIndex())
			f.p.Tick()
			f.wantRunning("while the earlier change is uncommitted")
		}
		if f.p.r.catchUps[0].round <= catchUpRounds {
			t.Fatal("the server is not caught up: the test waits for nothing")
		}
		runUpdateCycles(t, f.p)
		if f.p.r.observers[3] == nil {
			t.Fatal("the earlier change did not apply")
		}
		f.ack(f.p.r.log.lastIndex())
		f.tick()
		f.wantVoter()
	})

	t.Run("given up when it falls behind", func(t *testing.T) {
		f := begin(t)
		f.ack(f.p.r.log.lastIndex())
		f.p.Tick()
		f.wantRunning("while the earlier change is uncommitted")
		if _, err := f.p.Propose([]proto.Entry{{Type: proto.EntryNormal, Cmd: []byte("x")}}); err != nil {
			t.Fatalf("propose: %v", err)
		}
		for range f.p.r.electionTimeout + 1 {
			f.p.Tick()
		}
		if f.ended != 1 || f.promoted != 0 {
			t.Fatalf("ended=%d (%v) promoted=%d, want given up", f.ended, f.err, f.promoted)
		}
	})
}

// TestCatchUp_GuardHoldsUntilTheAppend: a promotion that names the
// configuration it was made for is appended while that one is current, and
// refused when another change committed during the catch-up. No binding of its
// key is left in either case.
func TestCatchUp_GuardHoldsUntilTheAppend(t *testing.T) {
	for _, tc := range []struct {
		name  string
		index uint64
		bound bool
	}{
		{"index above 0", 1, false},
		{"bound index 0", 0, true},
	} {
		begin := func(t *testing.T) *catchUpFixture {
			f := newCatchUpFixtureAt(t, tc.index, nil)
			f.startChange(proto.ConfigChange{
				Type: proto.AddNode, ReplicaID: 2, Address: "addr2",
				ConfigChangeID: tc.index, MustMatchConfigChangeID: tc.bound,
			})
			f.tick()
			f.wantRunning("before the server answers")
			return f
		}
		noneBound := func(f *catchUpFixture) {
			f.p.boundConfigChanges.Range(func(key, _ any) bool {
				f.t.Errorf("proposal key %v is still bound", key)
				return true
			})
		}

		t.Run(tc.name+"/current", func(t *testing.T) {
			f := begin(t)
			f.ack(f.p.r.log.lastIndex())
			f.tick()
			f.wantVoter()
			noneBound(f)
		})
		t.Run(tc.name+"/superseded", func(t *testing.T) {
			f := begin(t)
			if err := f.p.ProposeConfigChange(proto.ConfigChange{
				Type: proto.AddNonVoting, ReplicaID: 3, Address: "addr3",
			}); err != nil {
				t.Fatalf("the other change: %v", err)
			}
			runUpdateCycles(t, f.p)
			f.ack(f.p.r.log.lastIndex())
			f.tick()
			f.wantEnded(ErrStaleConfigChange)
			var stale *StaleConfigChangeError
			if current := f.p.membership.configChangeID; !errors.As(f.err, &stale) ||
				stale.Expected != current || stale.Got != tc.index {
				t.Fatalf("ended with %#v, want Expected %d and Got %d", f.err, current, tc.index)
			}
			noneBound(f)
		})
	}
}

// TestCatchUp_OtherIdentityIsNotPromoted: progress is tracked by replica ID, so
// the server that is the observer completes the rounds. That promotes no server
// with another identity.
func TestCatchUp_OtherIdentityIsNotPromoted(t *testing.T) {
	f := newCatchUpFixtureAt(t, 1, map[uint64]string{1: "spki:1", 2: "spki:2"})
	f.startChange(proto.ConfigChange{
		Type: proto.AddNode, ReplicaID: 2, Address: "addr2", NodeIdentity: "spki:other",
	})
	f.tick()
	f.ack(f.p.r.log.lastIndex())
	f.tick()
	f.wantEnded(ErrNodeAlreadyExists)
}

// TestCatchUp_EndsWithoutPromotion covers the ends that are neither a
// promotion nor a limit: each leaves the log alone.
func TestCatchUp_EndsWithoutPromotion(t *testing.T) {
	t.Run("removed meanwhile", func(t *testing.T) {
		f := newCatchUpFixture(t)
		f.start()
		f.tick()
		if err := f.p.ProposeConfigChange(proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: 2}); err != nil {
			t.Fatalf("remove: %v", err)
		}
		runUpdateCycles(t, f.p)
		f.tick()
		if f.ended != 1 || !errors.Is(f.err, ErrNodeRemoved) || f.promoted != 0 {
			t.Fatalf("ended=%d (%v) promoted=%d, want ErrNodeRemoved", f.ended, f.err, f.promoted)
		}
	})
	t.Run("another call promoted it", func(t *testing.T) {
		f := newCatchUpFixture(t)
		f.start()
		f.start()
		f.p.Tick()
		f.ack(f.p.r.log.lastIndex())
		f.tick()
		f.ack(f.p.r.log.lastIndex())
		f.tick()
		if f.promoted != 1 || f.ended != 1 || !errors.Is(f.err, ErrNodeAlreadyExists) {
			t.Fatalf("promoted=%d ended=%d (%v), want one promotion and ErrNodeAlreadyExists",
				f.promoted, f.ended, f.err)
		}
	})
	t.Run("no longer the leader", func(t *testing.T) {
		f := newCatchUpFixture(t)
		f.start()
		f.tick()
		f.p.r.becomeFollower(f.p.r.term+1, noLeader)
		f.p.Tick()
		var notLeader *NotLeaderError
		if f.ended != 1 || !errors.As(f.err, &notLeader) {
			t.Fatalf("ended=%d with %v, want a NotLeaderError", f.ended, f.err)
		}
	})
	t.Run("nobody waits", func(t *testing.T) {
		f := newCatchUpFixture(t)
		abandoned := false
		f.p.StartCatchUp(CatchUp{
			Change:        proto.ConfigChange{Type: proto.AddNode, ReplicaID: 2, Address: "addr2"},
			Abandoned:     func() bool { return abandoned },
			BeforePromote: func() bool { f.promoted++; return true },
			Ended:         f.end,
		})
		f.tick()
		f.wantRunning("before the caller left")
		abandoned = true
		f.ack(f.p.r.log.lastIndex())
		f.tick()
		if f.ended != 0 || f.promoted != 0 || len(f.p.r.catchUps) != 0 {
			t.Fatalf("ended=%d promoted=%d running=%d, want it dropped without a word",
				f.ended, f.promoted, len(f.p.r.catchUps))
		}
	})
}

// TestCatchUp_UnwindingStepWorkerReports: the step worker unwinds while it
// appends a promotion that BeforePromote has registered. The caller waits for
// Ended alone by then, so it is told once that the entry decides, and the
// catch-up does not end a second time when the worker runs again.
func TestCatchUp_UnwindingStepWorkerReports(t *testing.T) {
	f := newCatchUpFixture(t)
	validate := f.p.r.validateConfigChange
	f.p.r.validateConfigChange = func(cc proto.ConfigChange) error {
		if f.promoted > 0 {
			panic("the append unwinds")
		}
		return validate(cc)
	}
	f.start()
	f.tick()
	unwound := false
	for n := 0; n < 2*catchUpRounds && !unwound; n++ {
		func() {
			defer func() { unwound = recover() != nil }()
			f.round()
		}()
	}
	if !unwound {
		t.Fatal("the append of the promotion did not unwind")
	}
	if f.promoted != 1 || f.appended != 1 || f.ended != 0 {
		t.Fatalf("promoted=%d appended=%d ended=%d (%v), want one promotion whose entry decides",
			f.promoted, f.appended, f.ended, f.err)
	}

	f.p.r.validateConfigChange = validate
	f.tick()
	if f.promoted != 1 || f.appended != 1 || f.ended != 0 || len(f.p.r.catchUps) != 0 {
		t.Fatalf("after the next tick promoted=%d appended=%d ended=%d running=%d, want no second end",
			f.promoted, f.appended, f.ended, len(f.p.r.catchUps))
	}
}
