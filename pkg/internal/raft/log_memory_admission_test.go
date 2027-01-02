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
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/server"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// fullStoredSource reports more stored bytes than any limit the tests set.
func fullStoredSource() uint64 { return 1 << 30 }

// forwardedPropose builds a Propose forwarded by follower 2 at r's term.
func forwardedPropose(r *raft, entries ...proto.Entry) proto.Message {
	return proto.Message{
		Type: proto.Propose, From: 2, To: r.replicaID, Term: r.term,
		Origin: proto.OriginRemote, Entries: entries,
	}
}

// TestLeader_RefusesForwardedProposalWhenFull pins that a leader whose
// shard or host limiter is limited refuses a forwarded batch with
// ErrLogMemoryFull and does not grow its log, while a local batch and a
// forwarded batch carrying a membership change are still appended.
func TestLeader_RefusesForwardedProposalWhenFull(t *testing.T) {
	cases := []struct {
		name string
		make func() *raft
	}{
		{"shard", func() *raft {
			r := newTestRaftRateLimited(1, 100)
			r.rl.SetStoredSource(fullStoredSource)
			return r
		}},
		{"host", func() *raft {
			r := newTestRaftRateLimited(1, 0)
			g := server.NewRateLimiter(100)
			g.SetStoredSource(fullStoredSource)
			r.log.inmem.globalRL = g
			return r
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.make()
			electLeader(r)
			commitOwnTermEntry(t, r)
			r.drainMessages()
			r.rateLimited()

			last := r.log.lastIndex()
			err := r.step(forwardedPropose(r, proto.Entry{Cmd: []byte("forwarded")}))
			if !errors.Is(err, ErrLogMemoryFull) {
				t.Fatalf("forwarded propose when full = %v, want ErrLogMemoryFull", err)
			}
			if got := r.log.lastIndex(); got != last {
				t.Fatalf("log grew from %d to %d on a refused forwarded propose", last, got)
			}
			// The forwarding replica is told the leader is full.
			notes := collectMessages(r, proto.RateLimit)
			if len(notes) != 1 || notes[0].To != 2 || notes[0].Hint != logMemoryFullHint {
				t.Fatalf("RateLimit to the forwarder = %+v, want one to 2 with Hint %d", notes, logMemoryFullHint)
			}

			cc := proto.Entry{Type: proto.EntryConfigChange, Cmd: testConfigChangeCmd(4)}
			if err := r.step(forwardedPropose(r, cc)); err != nil {
				t.Fatalf("forwarded membership change when full = %v, want nil", err)
			}
			if got := r.log.lastIndex(); got != last+1 {
				t.Fatalf("lastIndex after membership change = %d, want %d", got, last+1)
			}

			if err := r.step(proto.Message{
				Type: proto.Propose, Origin: proto.OriginLocal,
				Entries: []proto.Entry{{Cmd: []byte("local")}},
			}); err != nil {
				t.Fatalf("local propose when full = %v, want nil", err)
			}
			if got := r.log.lastIndex(); got != last+2 {
				t.Fatalf("lastIndex after local propose = %d, want %d", got, last+2)
			}
		})
	}
}

// TestLeader_FullKeepsOnlyMembershipChangesOfForwardedBatch pins that a
// forwarded batch mixing a membership change with other entries appends
// only the membership change when the leader is full: the change must
// pass, and it must not carry the other entries past the limit.
func TestLeader_FullKeepsOnlyMembershipChangesOfForwardedBatch(t *testing.T) {
	r := newTestRaftRateLimited(1, 100)
	r.rl.SetStoredSource(fullStoredSource)
	electLeader(r)
	commitOwnTermEntry(t, r)
	r.drainMessages()
	r.rateLimited()

	last := r.log.lastIndex()
	cc := proto.Entry{Type: proto.EntryConfigChange, Cmd: testConfigChangeCmd(4)}
	batch := []proto.Entry{{Cmd: []byte("a")}, cc, {Cmd: []byte("b")}}
	if err := r.step(forwardedPropose(r, batch...)); err != nil {
		t.Fatalf("forwarded mixed batch when full = %v, want nil", err)
	}
	if got := r.log.lastIndex(); got != last+1 {
		t.Fatalf("lastIndex = %d, want %d: only the membership change is appended", got, last+1)
	}
	ents, err := r.log.entries(last+1, last+2, 0)
	if err != nil || len(ents) != 1 || ents[0].Type&proto.EntryTypeMask != proto.EntryConfigChange {
		t.Fatalf("appended = %+v (err %v), want the one membership change", ents, err)
	}
	if string(batch[0].Cmd) != "a" || batch[1].Type != proto.EntryConfigChange {
		t.Fatal("the forwarded batch was written in place")
	}
	if notes := collectMessages(r, proto.RateLimit); len(notes) != 1 || notes[0].To != 2 {
		t.Fatalf("RateLimit to the forwarder = %+v, want one to 2", notes)
	}
}

// TestFollower_LearnsForwardedProposalRefused pins that a follower whose
// forwarded proposal the leader refused is limited at once, so the host
// refuses its next proposals with BusyError instead of forwarding them, and
// that the report expires once the leader stops refusing. A report from a
// replica that is not the leader is ignored.
func TestFollower_LearnsForwardedProposalRefused(t *testing.T) {
	r := newTestRaftRateLimited(1, 1000)
	r.becomeFollower(1, 2)
	r.rateLimited()

	if err := r.step(proto.Message{Type: proto.RateLimit, From: 3, To: 1, Term: r.term, Hint: logMemoryFullHint}); err != nil {
		t.Fatalf("step RateLimit from 3 = %v", err)
	}
	if r.rl.IsLimited() {
		t.Fatal("limited by a report from a replica that is not the leader")
	}
	if err := r.step(proto.Message{Type: proto.RateLimit, From: 2, To: 1, Term: r.term, Hint: logMemoryFullHint}); err != nil {
		t.Fatalf("step RateLimit from the leader = %v", err)
	}
	if !r.rl.IsLimited() {
		t.Fatal("not limited after the leader refused a forwarded proposal")
	}
	// The report lives two report intervals; leaving the limited state
	// then waits out the debounce.
	ticks := 2*r.electionTimeout + int(server.ChangeTickThreshold) + 2
	for i := 0; i < ticks; i++ {
		r.tickFunc(r)
	}
	if r.rl.IsLimited() {
		t.Fatalf("still limited %d ticks after the leader's last refusal", ticks)
	}
}

// TestLimiter_QuiescedFollowsFreedBytes pins that a quiesced replica's
// limiter still follows its held bytes: a full shard refuses every
// proposal, so it goes idle and quiesces, and the snapshot that frees its
// log must still end the refusals, or the shard stays full for good.
func TestLimiter_QuiescedFollowsFreedBytes(t *testing.T) {
	for _, role := range []string{"leader", "follower"} {
		t.Run(role, func(t *testing.T) {
			r := newTestRaftRateLimited(1, 1000)
			var stored atomic.Uint64
			stored.Store(1 << 30)
			r.rl.SetStoredSource(stored.Load)
			if role == "leader" {
				electLeader(r)
			} else {
				r.becomeFollower(1, 2)
			}
			r.rateLimited()
			if !r.rl.IsLimited() {
				t.Fatal("not limited with the stored log full")
			}
			r.quiesce.active = true
			stored.Store(10) // a snapshot compacted the log
			for i := 0; i < int(server.ChangeTickThreshold)+2; i++ {
				r.tickFunc(r)
			}
			if r.rl.IsLimited() {
				t.Fatal("quiesced replica still limited after its stored log was freed")
			}
		})
	}
}

// TestLeader_ForwardedProposalAdmittedBelowLimit pins that the refusal
// is tied to the limit: a leader below it appends a forwarded batch.
func TestLeader_ForwardedProposalAdmittedBelowLimit(t *testing.T) {
	r := newTestRaftRateLimited(1, 1<<20)
	electLeader(r)
	r.drainMessages()
	r.rateLimited()
	last := r.log.lastIndex()
	if err := r.step(forwardedPropose(r, proto.Entry{Cmd: []byte("forwarded")})); err != nil {
		t.Fatalf("forwarded propose below the limit = %v, want nil", err)
	}
	if got := r.log.lastIndex(); got != last+1 {
		t.Fatalf("lastIndex = %d, want %d", got, last+1)
	}
}

// TestFollower_RateLimitHintIncludesStoredBytes pins that a follower's
// RateLimit report carries its held bytes: in-memory plus stored.
func TestFollower_RateLimitHintIncludesStoredBytes(t *testing.T) {
	r := newTestRaftRateLimited(1, 1000)
	r.becomeFollower(1, 2)
	r.rl.Set(500)
	r.rl.SetStoredSource(func() uint64 { return 300 })
	for i := 0; i < r.electionTimeout; i++ {
		r.tickRateLimit()
	}
	msgs := collectMessages(r, proto.RateLimit)
	if len(msgs) != 1 {
		t.Fatalf("RateLimit messages = %d, want 1", len(msgs))
	}
	if msgs[0].Hint != 800 {
		t.Fatalf("Hint = %d, want 800 (in-memory 500 + stored 300)", msgs[0].Hint)
	}
}

// TestLeader_BecomeLeaderKeepsHeldBytes pins that a new leader counts the
// entries it still holds in memory instead of starting from zero.
func TestLeader_BecomeLeaderKeepsHeldBytes(t *testing.T) {
	r := newTestRaftRateLimited(1, 1<<20)
	electLeader(r)
	r.drainMessages()
	want := getEntrySliceInMemSize(r.log.inmem.entries)
	if want == 0 {
		t.Fatal("fixture: the new leader holds no unapplied entries")
	}
	r.rl.Set(0)
	r.becomeFollower(r.term+1, noLeader)
	electLeader(r)
	if got, held := r.rl.Get(), getEntrySliceInMemSize(r.log.inmem.entries); got != held {
		t.Fatalf("local size after becoming leader = %d, want %d", got, held)
	}
}

// TestLeader_RefusalLeavesWhileCommitPending pins that a leader's
// log-memory refusal is free-order: the drain the step worker runs while a
// commit is pending, and the split that withholds ordered messages, both
// release it at once, while a follower's own size report and an ordered
// response stay behind.
func TestLeader_RefusalLeavesWhileCommitPending(t *testing.T) {
	refusal := proto.Message{Type: proto.RateLimit, To: 2, Hint: logMemoryFullHint}
	report := proto.Message{Type: proto.RateLimit, To: 1, Hint: 500}
	ordered := proto.Message{Type: proto.ReplicateResp, To: 3}
	if !IsFreeOrder(&refusal) || IsFreeOrder(&report) || IsFreeOrder(&ordered) {
		t.Fatal("IsFreeOrder: want only the refusal free-order")
	}

	r := newTestRaftRateLimited(1, 100)
	r.rl.SetStoredSource(fullStoredSource)
	electLeader(r)
	r.drainMessages()
	r.rateLimited()
	r.send(ordered)
	if err := r.step(forwardedPropose(r, proto.Entry{Cmd: []byte("forwarded")})); !errors.Is(err, ErrLogMemoryFull) {
		t.Fatalf("forwarded propose when full = %v, want ErrLogMemoryFull", err)
	}
	free := r.drainFreeOrderMessages(false)
	var sent bool
	for _, m := range free {
		if m.Type == proto.RateLimit && m.To == 2 && m.Hint == logMemoryFullHint {
			sent = true
		}
		if m.Type == proto.ReplicateResp {
			t.Fatal("an ordered response left with the free-order drain")
		}
	}
	if !sent {
		t.Fatalf("free-order drain = %+v, want the refusal to 2", free)
	}
	if left := collectMessages(r, proto.ReplicateResp); len(left) != 1 {
		t.Fatalf("ordered responses left = %d, want 1", len(left))
	}

	msgs := []proto.Message{ordered, refusal, report}
	r.msgs = r.msgs[:0]
	out := r.withholdOrderedMessages(msgs, true, false)
	if len(out) != 1 || out[0].Hint != logMemoryFullHint {
		t.Fatalf("withholdOrderedMessages released %+v, want only the refusal", out)
	}
	if len(r.msgs) != 2 || r.msgs[0].Type != proto.ReplicateResp || r.msgs[1].Hint != 500 {
		t.Fatalf("withheld %+v, want the response then the report, in order", r.msgs)
	}
}

// TestFollower_RefusalRightAfterReleaseLimitsAtOnce pins that the leader's
// refusal limits a replica at once even when the replica has just left the
// limited state, inside the ten-tick debounce an ordinary report waits out.
func TestFollower_RefusalRightAfterReleaseLimitsAtOnce(t *testing.T) {
	r := newTestRaftRateLimited(1, 1000)
	r.becomeFollower(1, 2)
	var stored atomic.Uint64
	stored.Store(1 << 20)
	r.rl.SetStoredSource(stored.Load)
	// Only the limiter ticks: the election timer must not run out.
	for i := 0; i < int(server.ChangeTickThreshold)+2; i++ {
		r.tickLimiter()
	}
	if !r.rl.IsLimited() {
		t.Fatal("not limited with the stored log full")
	}
	// Freed: tick until the limiter releases, and not one tick more.
	stored.Store(10)
	for i := 0; r.rl.IsLimited(); i++ {
		if i > 4*int(server.ChangeTickThreshold) {
			t.Fatal("still limited after the log was freed")
		}
		r.tickLimiter()
	}
	r.tickLimiter()
	if err := r.step(proto.Message{Type: proto.RateLimit, From: 2, To: 1, Term: r.term, Hint: logMemoryFullHint}); err != nil {
		t.Fatalf("step RateLimit from the leader = %v", err)
	}
	if !r.rl.IsLimited() {
		t.Fatal("the leader's refusal right after the release did not limit the replica")
	}
}

// newFullFollowerPair returns a leader (replica 1) and a follower of it
// (replica 2) that share a shard limit, the follower's stored log full.
// stored sets the bytes the follower's store holds.
func newFullFollowerPair(t *testing.T) (leaderR, f *raft, stored *atomic.Uint64) {
	t.Helper()
	const limit = 1000
	leaderR = newTestRaftRateLimited(1, limit)
	electLeader(leaderR)
	leaderR.drainMessages()
	// Nothing answers the liveness probes here; the quorum check is not
	// what these tests are about.
	leaderR.checkQuorum = false
	f = newTestRaftRateLimited(2, limit)
	f.becomeFollower(leaderR.term, 1)
	stored = new(atomic.Uint64)
	stored.Store(1 << 20)
	f.rl.SetStoredSource(stored.Load)
	return leaderR, f, stored
}

// carryReports ticks the leader and then the follower, ticks times, the
// follower with tickFollower, and steps the follower's rate limit reports
// into the leader. It returns how many reports it carried.
func carryReports(t *testing.T, leaderR, f *raft, ticks int, tickFollower func(*raft)) int {
	t.Helper()
	carried := 0
	for range ticks {
		leaderR.tickFunc(leaderR)
		tickFollower(f)
		for _, m := range f.drainMessages() {
			if m.Type != proto.RateLimit {
				continue
			}
			m.From, m.Term = 2, leaderR.term
			if err := leaderR.step(m); err != nil {
				t.Fatalf("step report = %v", err)
			}
			carried++
		}
		leaderR.drainMessages()
		if leaderR.state != leader {
			t.Fatal("the leader stepped down")
		}
	}
	return carried
}

// TestQuiesce_FullFollowerKeepsLeaderRefusing pins that a quiesced shard
// with one full follower keeps refusing: the follower keeps reporting while
// quiesced and above its limit, the leader records the reports without
// leaving quiesce, and the follower's first report after it compacted makes
// the leader admit again before the last full report expires. The follower
// repeats that report once and is then silent.
func TestQuiesce_FullFollowerKeepsLeaderRefusing(t *testing.T) {
	leaderR, f, stored := newFullFollowerPair(t)

	// The follower's first report, before the shard quiesced.
	if err := leaderR.step(proto.Message{Type: proto.RateLimit, From: 2, To: 1, Term: leaderR.term, Hint: f.rl.HeldBytes()}); err != nil {
		t.Fatalf("step report = %v", err)
	}
	leaderR.quiesce.active = true
	f.quiesce.active = true
	if n := carryReports(t, leaderR, f, 6*leaderR.electionTimeout, f.tickFunc); n < 5 {
		t.Fatalf("a quiesced full follower sent %d reports in six intervals, want one per interval", n)
	}
	if !leaderR.quiesce.active {
		t.Fatal("the follower's reports ended the leader's quiesce")
	}
	if !leaderR.rl.IsLimited() {
		t.Fatal("the quiesced leader admits proposals while a follower is full")
	}

	stored.Store(10) // the follower compacted
	// One interval, and the leader's next tick. A full report lives two
	// intervals, so only the report below the limit can end the refusals.
	if n := carryReports(t, leaderR, f, leaderR.electionTimeout+1, f.tickFunc); n != 1 {
		t.Fatalf("a quiesced follower that compacted sent %d reports, want one", n)
	}
	if leaderR.rl.IsLimited() {
		t.Fatal("the leader still refuses after the follower reported its room")
	}
	if n := carryReports(t, leaderR, f, 3*leaderR.electionTimeout, f.tickFunc); n != 1 {
		t.Fatalf("a quiesced follower below its limit sent %d more reports, want one repeat", n)
	}
	if n := carryReports(t, leaderR, f, 3*leaderR.electionTimeout, f.tickFunc); n != 0 {
		t.Fatalf("a quiesced follower sent %d reports after the repeat, want none", n)
	}
}

// TestQuiesce_CompactionBeforeFirstQuiescedReport pins that a follower whose
// last report before the shard quiesced named a full log still reports its
// room when it compacts before its first quiesced report is due.
func TestQuiesce_CompactionBeforeFirstQuiescedReport(t *testing.T) {
	leaderR, f, stored := newFullFollowerPair(t)

	// Three intervals, so the last report is fresh when the shard quiesces.
	// The first one limits the leader on its next tick; the ticks after that
	// outlast the debounce, which would hide a missing report.
	reports := carryReports(t, leaderR, f, f.electionTimeout+1, (*raft).tickRateLimit)
	if !leaderR.rl.IsLimited() {
		t.Fatal("the leader admits proposals after a follower reported a full log")
	}
	rest := 2*f.electionTimeout - 1
	if rest <= int(server.ChangeTickThreshold) {
		t.Fatalf("fixture: the leader is limited for %d ticks, want more than the debounce of %d", rest, server.ChangeTickThreshold)
	}
	reports += carryReports(t, leaderR, f, rest, (*raft).tickRateLimit)
	if reports != 3 {
		t.Fatalf("a full follower sent %d reports in three intervals, want 3", reports)
	}

	leaderR.quiesce.active = true
	f.quiesce.active = true
	stored.Store(10) // the follower compacted
	if n := carryReports(t, leaderR, f, f.electionTimeout+1, f.tickFunc); n != 1 {
		t.Errorf("the follower sent %d reports after it compacted, want one", n)
	}
	if leaderR.rl.IsLimited() {
		t.Error("the leader still refuses after the follower compacted")
	}
}

// TestQuiesce_FollowerBetweenReleaseAndLimitKeepsReporting pins that a
// quiesced follower that reported a full log keeps reporting every election
// timeout while it holds between the release level and its limit, which the
// leader still refuses on, and reports when it falls below the release level,
// so the leader admits on that report and not when an older one expires. The
// follower repeats that report once and is then silent.
func TestQuiesce_FollowerBetweenReleaseAndLimitKeepsReporting(t *testing.T) {
	leaderR, f, stored := newFullFollowerPair(t)
	interval := f.electionTimeout

	// Active: two reports of a full log, the leader limited past its debounce.
	if n := carryReports(t, leaderR, f, 2*interval+1, (*raft).tickRateLimit); n != 2 {
		t.Fatalf("a full follower sent %d reports in two intervals, want 2", n)
	}
	leaderR.quiesce.active = true
	f.quiesce.active = true

	for _, held := range []uint64{1000, 800, 700} { // the limit, between, the release level
		stored.Store(held)
		if n := carryReports(t, leaderR, f, 3*interval, f.tickFunc); n != 3 {
			t.Fatalf("a quiesced follower holding %d of 1000 bytes sent %d reports in three intervals, want 3", held, n)
		}
		if !leaderR.rl.IsLimited() {
			t.Fatalf("the leader admits proposals while a follower holds %d of 1000 bytes", held)
		}
	}

	stored.Store(699)
	if n := carryReports(t, leaderR, f, interval, f.tickFunc); n != 1 {
		t.Fatalf("a quiesced follower that fell below the release level sent %d reports, want one", n)
	}
	leaderR.tickFunc(leaderR)
	if leaderR.rl.IsLimited() {
		t.Fatal("the leader still refuses after the follower reported less than the release level")
	}
	if n := carryReports(t, leaderR, f, 3*interval, f.tickFunc); n != 1 {
		t.Fatalf("a quiesced follower below the release level sent %d more reports, want one repeat", n)
	}
	if n := carryReports(t, leaderR, f, 3*interval, f.tickFunc); n != 0 {
		t.Fatalf("a quiesced follower sent %d reports after the repeat, want none", n)
	}
}

// TestQuiesce_DroppedReleaseReportIsRepeated pins that a leader admits
// proposals again although a full send queue dropped the first report that
// named room: the quiesced follower repeats it while its last report of a full
// log still counts on the leader. With the repeat dropped too, the follower
// stays silent, and the leader admits when the report of the full log expires.
func TestQuiesce_DroppedReleaseReportIsRepeated(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dropRepeat bool
	}{
		{"the first report dropped", false},
		{"the repeat dropped too", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leaderR, f, stored := newFullFollowerPair(t)
			interval := f.electionTimeout

			// Active: two reports of a full log, the leader limited past its
			// debounce. Then quiesced, up to the tick of the third report.
			if n := carryReports(t, leaderR, f, 2*interval+1, (*raft).tickRateLimit); n != 2 {
				t.Fatalf("a full follower sent %d reports in two intervals, want 2", n)
			}
			leaderR.quiesce.active = true
			f.quiesce.active = true
			if n := carryReports(t, leaderR, f, interval-1, f.tickFunc); n != 1 {
				t.Fatalf("a quiesced full follower sent %d reports up to its third interval, want one", n)
			}

			// dropReports ticks both for one interval and loses what the
			// follower sends. It returns how many reports were lost.
			dropReports := func() int {
				lost := 0
				for range interval {
					leaderR.tickFunc(leaderR)
					f.tickFunc(f)
					lost += len(collectMessages(f, proto.RateLimit))
					f.drainMessages()
					leaderR.drainMessages()
				}
				return lost
			}

			stored.Store(10) // the follower compacted
			if n := dropReports(); n != 1 {
				t.Fatalf("a quiesced follower that compacted sent %d reports in one interval, want one", n)
			}
			var repeats int
			if tc.dropRepeat {
				repeats = dropReports()
			} else {
				repeats = carryReports(t, leaderR, f, interval, f.tickFunc)
			}
			if repeats != 1 {
				t.Errorf("the follower repeated its report %d times in the next interval, want once", repeats)
			}

			// Read before any proposal is stepped: a forwarded proposal
			// refreshes the limiter, a local one reads only this cached state.
			// Both cases are at the same tick, the last one at which the report
			// of the full log counts: only the repeat can release the leader.
			if got := leaderR.rl.IsLimited(); got != tc.dropRepeat {
				t.Fatalf("leader limited before any proposal = %v, want %v", got, tc.dropRepeat)
			}

			last := leaderR.log.lastIndex()
			err := leaderR.step(forwardedPropose(leaderR, proto.Entry{Cmd: []byte("forwarded")}))
			if tc.dropRepeat {
				if !errors.Is(err, ErrLogMemoryFull) {
					t.Fatalf("forwarded propose with every report of room lost = %v, want ErrLogMemoryFull", err)
				}
				leaderR.tickFunc(leaderR)
				if leaderR.rl.IsLimited() {
					t.Fatal("the leader still refuses after the report of the full log expired")
				}
			} else {
				if err != nil {
					t.Errorf("forwarded propose after the repeated report = %v, want nil", err)
				}
				if got := leaderR.log.lastIndex(); got != last+1 {
					t.Errorf("lastIndex = %d, want %d: the proposal was not appended", got, last+1)
				}
			}
			if n := carryReports(t, leaderR, f, 3*interval, f.tickFunc); n != 0 {
				t.Errorf("the quiesced follower sent %d reports after the repeat, want none", n)
			}
		})
	}
}

// TestQuiesce_OneByteLimitReportsEnd pins that a quiesced follower with a
// limit so small that only an empty log is below its release level stops
// reporting once it holds nothing.
// TestQuiesce_RepeatArrivesBeforeExpiryOnFasterLeader pins that the repeat
// leaves with a margin: the first report that names room is lost, and while
// the repeat is in transit the leader ticks on its own. The leader, which
// drops a report by its own ticks, still counts the last report of the full
// log when the repeat arrives, and admits because of the repeat.
func TestQuiesce_RepeatArrivesBeforeExpiryOnFasterLeader(t *testing.T) {
	leaderR, f, stored := newFullFollowerPair(t)
	interval := f.electionTimeout

	// Active: two reports of a full log, the leader limited past its
	// debounce. Then quiesced, up to the tick of the third report.
	if n := carryReports(t, leaderR, f, 2*interval+1, (*raft).tickRateLimit); n != 2 {
		t.Fatalf("a full follower sent %d reports in two intervals, want 2", n)
	}
	leaderR.quiesce.active = true
	f.quiesce.active = true
	if n := carryReports(t, leaderR, f, interval-1, f.tickFunc); n != 1 {
		t.Fatalf("a quiesced full follower sent %d reports up to its third interval, want one", n)
	}

	// nextReport ticks both until the follower hands out a report, which it
	// returns without giving it to the leader.
	nextReport := func() proto.Message {
		for range 2 * interval {
			leaderR.tickFunc(leaderR)
			f.tickFunc(f)
			msgs := collectMessages(f, proto.RateLimit)
			f.drainMessages()
			leaderR.drainMessages()
			if len(msgs) > 0 {
				return msgs[0]
			}
		}
		t.Fatal("the quiesced follower sent no report in two intervals")
		return proto.Message{}
	}
	stored.Store(10) // the follower compacted
	nextReport()     // lost
	repeat := nextReport()
	if repeat.Hint != 10 {
		t.Fatalf("the repeat names %d bytes, want 10", repeat.Hint)
	}
	for range interval / 3 { // the repeat is in transit
		leaderR.tickFunc(leaderR)
		leaderR.drainMessages()
	}

	propose := func() error {
		return leaderR.step(forwardedPropose(leaderR, proto.Entry{Cmd: []byte("forwarded")}))
	}
	if err := propose(); !errors.Is(err, ErrLogMemoryFull) {
		t.Fatalf("forwarded propose before the repeat arrived = %v, want ErrLogMemoryFull: the report of the full log expired first", err)
	}
	repeat.From, repeat.Term = 2, leaderR.term
	if err := leaderR.step(repeat); err != nil {
		t.Fatalf("step the repeat = %v", err)
	}
	if err := propose(); err != nil {
		t.Fatalf("forwarded propose after the repeat = %v, want nil", err)
	}
}

func TestQuiesce_OneByteLimitReportsEnd(t *testing.T) {
	f := newTestRaftRateLimited(2, 1)
	f.becomeFollower(1, 1)
	var stored atomic.Uint64
	stored.Store(100)
	f.rl.SetStoredSource(stored.Load)
	f.quiesce.active = true
	reports := func() int {
		n := 0
		for range 3 * f.electionTimeout {
			f.tickFunc(f)
			n += len(collectMessages(f, proto.RateLimit))
			f.drainMessages()
		}
		return n
	}
	if n := reports(); n != 3 {
		t.Fatalf("a quiesced full follower sent %d reports in three intervals, want 3", n)
	}
	stored.Store(0)
	if n := reports(); n != 2 {
		t.Fatalf("a quiesced follower that holds nothing sent %d reports, want one and its repeat", n)
	}
	if n := reports(); n != 0 {
		t.Fatalf("a quiesced follower that holds nothing sent %d reports after the repeat, want none", n)
	}
}

// TestQuiesce_HeldReleaseReportKeepsItsRepeat pins that the repeat of the
// report that names room leaves in a later drain than the first one. A size
// report is ordered, so it waits in the outbound buffer while the step worker
// drains only free-order messages, or after a drain that had to give it back,
// and the ticks go on meanwhile: two reports in one batch are one chance to
// reach the leader, not two.
func TestQuiesce_HeldReleaseReportKeepsItsRepeat(t *testing.T) {
	for _, tc := range []struct {
		name string
		// giveBack hands the buffer out once and takes the ordered messages
		// back, as the engine does when they may not leave yet. Nil leaves
		// the buffer alone.
		giveBack func(f *raft)
	}{
		{"never handed out", nil},
		{"withheld from a drain", func(f *raft) {
			if out := f.withholdOrderedMessages(f.drainMessages(), true, false); len(out) != 0 {
				t.Fatalf("released %+v, want the report withheld", out)
			}
		}},
		{"requeued after a drain", func(f *raft) { f.requeueMessages(f.drainMessages()) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, f, stored := newFullFollowerPair(t)
			interval := f.electionTimeout
			f.quiesce.active = true

			// drained ticks the follower and hands everything out every tick.
			drained := func(ticks int) []uint64 {
				var sizes []uint64
				for range ticks {
					f.tickFunc(f)
					for _, m := range f.drainMessages() {
						if m.Type == proto.RateLimit {
							sizes = append(sizes, m.Hint)
						}
					}
				}
				return sizes
			}
			if got := drained(interval); len(got) != 1 {
				t.Fatalf("a quiesced full follower reported %v in one interval, want one report", got)
			}

			stored.Store(10) // the follower compacted
			for i := range 3 * interval {
				f.tickFunc(f)
				if free := f.drainFreeOrderMessages(false); len(free) != 0 {
					t.Fatalf("free-order drain released %+v, want nothing", free)
				}
				if tc.giveBack != nil && i == interval {
					tc.giveBack(f)
				}
			}
			held := f.drainMessages()
			if len(held) != 1 || held[0].Type != proto.RateLimit || held[0].Hint != 10 {
				t.Errorf("the held drain = %+v, want one report of 10", held)
			}
			if got := drained(3 * interval); len(got) != 1 || got[0] != 10 {
				t.Errorf("reports after the held drain = %v, want one repeat of 10", got)
			}
			if got := drained(3 * interval); len(got) != 0 {
				t.Errorf("reports after the repeat = %v, want none", got)
			}
		})
	}
}
