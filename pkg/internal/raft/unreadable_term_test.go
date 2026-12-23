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
	"fmt"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// errTestOtherFault is a storage error that names no known cause.
var errTestOtherFault = errors.New("test: unclassified storage fault")

// errTestTermRead is the storage fault the unreadable-term reader returns.
var errTestTermRead = fmt.Errorf("test: term read failed: %w", ErrTermUnreadable)

// unreadableTermReader is a testLogReader whose Term fails, with an error
// other than compacted or unavailable, at the indexes in bad. The error is
// errTestTermRead unless err names another.
type unreadableTermReader struct {
	*testLogReader
	bad map[uint64]bool
	err error
}

func (lr *unreadableTermReader) Term(index uint64) (uint64, error) {
	if lr.bad[index] {
		if lr.err != nil {
			return 0, lr.err
		}
		return 0, errTestTermRead
	}
	return lr.testLogReader.Term(index)
}

// newUnreadableTermPeer builds replica 1 of a three-voter shard whose
// persisted log holds entries, with commit index commit, following leader 2
// at term 2. The term at each index in bad cannot be read.
func newUnreadableTermPeer(t *testing.T, entries []proto.Entry, commit uint64, bad ...uint64) *Peer {
	t.Helper()
	cfg := testConfig()
	cfg.PreVote = config.BoolPtr(false)
	base := newTestLogReader(entries, proto.State{Term: 2, Commit: commit})
	base.membership = threeNodeMembership()
	lr := &unreadableTermReader{testLogReader: base, bad: map[uint64]bool{}}
	for _, i := range bad {
		lr.bad[i] = true
	}
	p, err := NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	setTestLeaseClock(p.r)
	p.r.becomeFollower(2, 2)
	return p
}

// ackedIndexes returns the LogIndex of every accepting ReplicateResp in msgs.
func ackedIndexes(msgs []proto.Message) []uint64 {
	var out []uint64
	for _, m := range msgs {
		if m.Type == proto.ReplicateResp && !m.Reject {
			out = append(out, m.LogIndex)
		}
	}
	return out
}

func TestRestore_UnreadableTermKeepsAcknowledgedEntries(t *testing.T) {
	cases := []struct {
		name    string
		entryAt func(t *testing.T) proto.Entry
	}{
		{"config change at 4", func(t *testing.T) proto.Entry {
			cc := proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: "addr4"}
			return proto.Entry{Index: 4, Term: 2, Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t, cc)}
		}},
		{"plain entry at 4", func(t *testing.T) proto.Entry {
			return proto.Entry{Index: 4, Term: 2, Cmd: []byte("v")}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entries := makeEntries(1, 6, 2)
			entries[3] = tc.entryAt(t)
			p := newUnreadableTermPeer(t, entries, 2, 3)

			snap := proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()}
			err := p.Handle(installSnapshotMsg(snap))
			if !errors.Is(err, ErrSnapshotLogUnreadable) {
				t.Errorf("InstallSnapshot at an unreadable term: err = %v, want %v", err, ErrSnapshotLogUnreadable)
			}
			if acks := ackedIndexes(p.r.msgs); len(acks) != 0 {
				t.Errorf("refused snapshot was acknowledged: %v", acks)
			}
			if last := p.r.log.lastIndex(); last != 5 {
				t.Errorf("log ends at %d after the snapshot, want 5", last)
			}
			p.r.msgs = nil

			// Between the refusal and any resend, C asks for a vote with a
			// log that ends at 3. A log ending at 5 in the same term is more
			// up to date, so the vote is refused.
			if err := p.Handle(proto.Message{
				Type:     proto.RequestVote,
				From:     3,
				To:       1,
				ShardID:  1,
				Term:     3,
				LogIndex: 3,
				LogTerm:  2,
				Hint:     3,
			}); err != nil {
				t.Fatalf("RequestVote: %v", err)
			}
			var answered bool
			for _, m := range p.r.msgs {
				if m.Type == proto.RequestVoteResp && m.To == 3 {
					answered = true
					if !m.Reject {
						t.Fatalf("vote granted to a candidate whose log ends at 3; this log ends at %d",
							p.r.log.lastIndex())
					}
				}
			}
			if !answered {
				t.Fatal("no answer to the vote request")
			}
		})
	}
}

func TestAppend_UnreadableTermNeverTruncates(t *testing.T) {
	p := newUnreadableTermPeer(t, makeEntries(1, 11, 2), 2, 6)

	err := p.Handle(proto.Message{
		Type:     proto.Replicate,
		From:     2,
		To:       1,
		ShardID:  1,
		Term:     2,
		LogIndex: 5,
		LogTerm:  2,
		Commit:   2,
		Entries:  makeEntries(6, 8, 2),
	})
	if !errors.Is(err, errTestTermRead) {
		t.Errorf("Replicate over an unreadable term: err = %v, want %v", err, errTestTermRead)
	}
	if last := p.r.log.lastIndex(); last != 10 {
		t.Fatalf("log ends at %d after the append, want 10", last)
	}
	if len(p.r.msgs) != 0 {
		t.Fatalf("append over an unreadable term was answered: %+v", p.r.msgs)
	}
}

func TestRestore_PendingSnapshotNeverLeavesAnOrphanAck(t *testing.T) {
	cfg := testConfig()
	cfg.PreVote = config.BoolPtr(false)
	p := newTestPeer(t, cfg, proto.State{}, threeNodeMembership())
	p.r.becomeFollower(9, 2)
	p.r.log.inmem.merge(makeEntries(1, 13, 2))

	snapA := proto.Snapshot{Index: 5, Term: 9, Membership: threeNodeMembership()}
	if err := p.Handle(installSnapshotMsg(snapA)); err != nil {
		t.Fatalf("InstallSnapshot A: %v", err)
	}
	if err := p.Handle(proto.Message{
		Type:     proto.Replicate,
		From:     2,
		To:       1,
		ShardID:  1,
		Term:     9,
		LogIndex: snapA.Index,
		LogTerm:  snapA.Term,
		Commit:   snapA.Index,
		Entries:  makeEntries(6, 13, 9),
	}); err != nil {
		t.Fatalf("Replicate: %v", err)
	}
	snapB := proto.Snapshot{Index: 10, Term: 9, Membership: threeNodeMembership()}
	_ = p.Handle(installSnapshotMsg(snapB))

	update, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	saved := update.Snapshot.Index
	if n := len(update.EntriesToSave); n > 0 && update.EntriesToSave[n-1].Index > saved {
		saved = update.EntriesToSave[n-1].Index
	}
	for _, idx := range ackedIndexes(update.Messages) {
		if idx > saved {
			t.Fatalf("acknowledgement names index %d; the update saves only up to %d", idx, saved)
		}
	}
}

func TestRestore_ProvenConflictStillRestores(t *testing.T) {
	p := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 2)

	snap := proto.Snapshot{Index: 3, Term: 3, Membership: threeNodeMembership()}
	msg := installSnapshotMsg(snap)
	msg.Term = 2
	if err := p.Handle(msg); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if last := p.r.log.lastIndex(); last != 3 {
		t.Fatalf("log ends at %d, want 3 after the restore", last)
	}
	if ss := p.r.log.pendingSnapshot(); ss == nil || ss.Index != 3 {
		t.Fatalf("pending snapshot = %+v, want index 3", ss)
	}
	if acks := ackedIndexes(p.r.msgs); len(acks) != 1 || acks[0] != 3 {
		t.Fatalf("acknowledgements = %v, want [3]", acks)
	}
}

func TestRestore_ShortLogStillRestores(t *testing.T) {
	p := newUnreadableTermPeer(t, makeEntries(1, 3, 2), 2)

	snap := proto.Snapshot{Index: 4, Term: 2, Membership: threeNodeMembership()}
	if err := p.Handle(installSnapshotMsg(snap)); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if last := p.r.log.lastIndex(); last != 4 {
		t.Fatalf("log ends at %d, want 4 after the restore", last)
	}
	if ss := p.r.log.pendingSnapshot(); ss == nil || ss.Index != 4 {
		t.Fatalf("pending snapshot = %+v, want index 4", ss)
	}
	if acks := ackedIndexes(p.r.msgs); len(acks) != 1 || acks[0] != 4 {
		t.Fatalf("acknowledgements = %v, want [4]", acks)
	}
}

// TestSnapshotProbe_UnansweredFallsBackToLatestSnapshot drives a leader and
// a follower whose term at the snapshot index cannot be read. The follower
// refuses the snapshot and drops every probe naming that index unanswered,
// while it still answers heartbeats, periodic and ReadIndex ones. Exactly
// the retry countdown after the probe, and not before however many
// heartbeat responses arrive, the leader sends its latest snapshot, which
// lies beyond the follower's tail; the follower installs it and the leader
// sees the acknowledgement.
func TestSnapshotProbe_UnansweredFallsBackToLatestSnapshot(t *testing.T) {
	cfg := testConfig()
	cfg.ReplicaID = 2
	cfg.PreVote = config.BoolPtr(false)
	llr := newTestLogReader(makeEntries(1, 10, 2), proto.State{Term: 2, Commit: 8})
	llr.membership = threeNodeMembership()
	llr.snapshot = proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()}
	lp, err := NewPeer(cfg, llr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	setTestLeaseClock(lp.r)
	electLeader(lp.r)
	lr := lp.r
	if lr.state != leader {
		t.Fatalf("replica 2 is %s, want leader", lr.state)
	}

	follower := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 2, 3)

	// toFollower returns and clears the leader's messages to replica 1.
	toFollower := func() []proto.Message {
		var out []proto.Message
		for _, m := range lr.msgs {
			if m.To == 1 {
				out = append(out, m)
			}
		}
		lr.msgs = nil
		return out
	}
	deliverSnapshot := func(m proto.Message) error {
		msg := installSnapshotMsg(m.Snapshot)
		msg.Term = lr.term
		follower.r.msgs = nil
		return follower.Handle(msg)
	}

	// The follower refuses the snapshot at 3: its log holds 4 and 5 above
	// the unreadable term.
	rm := lr.remotes[1]
	lr.msgs = nil
	lr.sendSnapshot(1)
	msgs := toFollower()
	if len(msgs) != 1 || msgs[0].Type != proto.InstallSnapshot || msgs[0].Snapshot.Index != 3 {
		t.Fatalf("leader sent %+v, want one InstallSnapshot at 3", msgs)
	}
	if err := deliverSnapshot(msgs[0]); !errors.Is(err, ErrSnapshotLogUnreadable) {
		t.Fatalf("InstallSnapshot at 3: err = %v, want %v", err, ErrSnapshotLogUnreadable)
	}
	if acks := ackedIndexes(follower.r.msgs); len(acks) != 0 {
		t.Fatalf("refused snapshot was acknowledged: %v", acks)
	}

	// The transfer reports success; the ack never comes and the wait
	// expires into a probe at the snapshot's index.
	if err := lr.handleSnapshotStatus(proto.Message{Type: proto.SnapshotStatus, From: 1, Hint: rm.snapshotSeq}); err != nil {
		t.Fatalf("SnapshotStatus: %v", err)
	}
	for i := 0; rm.state == remoteSnapshot; i++ {
		if i > 10000 {
			t.Fatal("snapshot wait never expired")
		}
		lr.tickSnapshotWaits()
	}
	if rm.state != remoteProbe || rm.next != 4 {
		t.Fatalf("remote after the wait = %s, want Probe with next 4", rm)
	}

	// The leader compacts past the follower's tail: its latest snapshot is 7.
	llr.snapshot = proto.Snapshot{Index: 7, Term: 2, Membership: threeNodeMembership()}

	// The follower drops each probe at 3 unanswered; collect records the
	// snapshot the leader sends instead.
	var latest *proto.Message
	collect := func() {
		for _, m := range toFollower() {
			switch m.Type {
			case proto.InstallSnapshot:
				latest = &m
			case proto.Replicate:
				if m.LogIndex != 3 {
					t.Fatalf("probe names %d, want 3", m.LogIndex)
				}
				m.From, m.ShardID, m.Term = 2, 1, lr.term
				follower.r.msgs = nil
				if err := follower.Handle(m); !errors.Is(err, errTestTermRead) {
					t.Fatalf("probe at the unreadable term: err = %v, want %v", err, errTestTermRead)
				}
				if len(follower.r.msgs) != 0 {
					t.Fatalf("probe at the unreadable term was answered: %+v", follower.r.msgs)
				}
			}
		}
	}
	// heartbeats steps the responses a busy follower sends between two
	// leader ticks: periodic ones and ReadIndex ones, echoing contexts the
	// leader issued.
	lr.readIndexCtx = 2
	heartbeats := func() {
		for _, hint := range []uint64{0, 1, 0, 2} {
			if err := lr.step(proto.Message{Type: proto.HeartbeatResp, From: 1, To: 2, Term: lr.term, Hint: hint}); err != nil {
				t.Fatalf("heartbeat response: %v", err)
			}
		}
	}

	// The first heartbeat response sends the probe at 3, which arms the
	// retry countdown.
	heartbeats()
	collect()
	if latest != nil {
		t.Fatalf("snapshot at %d sent with the probe, want none", latest.Snapshot.Index)
	}
	retry := snapshotAckWaitMultiplier * lr.electionTimeout
	if rm.snapshotProbeTicks != retry {
		t.Fatalf("retry countdown = %d after the probe, want %d", rm.snapshotProbeTicks, retry)
	}
	// Heartbeat traffic does not resend the snapshot: it goes at exactly the
	// retry-th leader tick after the probe, and not one tick before.
	for tick := 1; tick < retry; tick++ {
		lr.tickSnapshotWaits()
		heartbeats()
		collect()
		if latest != nil {
			t.Fatalf("snapshot at %d sent at tick %d after the probe, want none before tick %d",
				latest.Snapshot.Index, tick, retry)
		}
	}
	lr.tickSnapshotWaits()
	collect()
	if latest == nil {
		t.Fatalf("leader still probes %d ticks after the probe: %s", retry, rm)
	}
	if latest.Snapshot.Index != 7 {
		t.Fatalf("fallback snapshot at %d, want the latest, 7", latest.Snapshot.Index)
	}

	// The follower's log ends at 5, below the snapshot: it installs it.
	if err := deliverSnapshot(*latest); err != nil {
		t.Fatalf("InstallSnapshot at 7: %v", err)
	}
	acks := ackedIndexes(follower.r.msgs)
	if len(acks) != 1 || acks[0] != 7 {
		t.Fatalf("acknowledgements = %v, want [7]", acks)
	}
	if err := lr.step(proto.Message{Type: proto.ReplicateResp, From: 1, To: 2, Term: lr.term, LogIndex: 7}); err != nil {
		t.Fatalf("ReplicateResp: %v", err)
	}
	if rm.match != 7 {
		t.Fatalf("leader's match for the follower = %d, want 7", rm.match)
	}
}

// TestCampaignGate_UnauthorisedTimeoutNowKeepsDeferredTransfer: a TimeoutNow
// from a replica that is not the leader arrives while an authorised transfer
// is deferred behind the batch in flight. It is refused on its sender and
// does not replace the deferred transfer, which campaigns once the batch
// settles.
func TestCampaignGate_UnauthorisedTimeoutNowKeepsDeferredTransfer(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	replicateNormalAt4(t, p)
	u := inFlightBatchAt4(t, p)
	if err := p.Handle(transferTimeoutNow()); err != nil {
		t.Fatalf("Handle(TimeoutNow) with a batch in flight = %v, want nil (deferred)", err)
	}
	forged := transferTimeoutNow()
	forged.From = 3
	if err := p.Handle(forged); !errors.Is(err, ErrTimeoutNowNotFromLeader) {
		t.Fatalf("Handle(TimeoutNow from 3) = %v, want %v", err, ErrTimeoutNowNotFromLeader)
	}
	if !p.hasDeferredTimeoutNow || p.deferredTimeoutNow.From != 2 {
		t.Fatalf("deferred TimeoutNow %+v (held %v), want the leader's from 2",
			p.deferredTimeoutNow, p.hasDeferredTimeoutNow)
	}

	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	p.Tick()
	if p.r.state != candidate || p.r.term != 2 {
		t.Fatalf("state %v term %d after the batch settled, want a candidate at term 2: "+
			"the authorised transfer was lost", p.r.state, p.r.term)
	}
}

// nthTermReader is a testLogReader that, once armed, counts every Term
// lookup and fails the failAt-th one (counting from 1; 0 fails none) with an
// error other than compacted or unavailable. calls is the number of lookups
// made since arming.
type nthTermReader struct {
	*testLogReader
	armed  bool
	failAt int
	calls  int
	// reads counts the lookups of each index made since arming.
	reads map[uint64]int
	// errAt fails every lookup of an index it holds with its error.
	errAt map[uint64]error
}

func (lr *nthTermReader) Term(index uint64) (uint64, error) {
	if lr.armed {
		lr.calls++
		if lr.reads == nil {
			lr.reads = map[uint64]int{}
		}
		lr.reads[index]++
		if lr.calls == lr.failAt {
			return 0, errTestTermRead
		}
	}
	if err := lr.errAt[index]; err != nil {
		return 0, err
	}
	return lr.testLogReader.Term(index)
}

// newNthTermPeer builds the peer newUnreadableTermPeer builds, over a reader
// that fails the failAt-th term lookup once armed. The reader is returned
// unarmed.
func newNthTermPeer(t *testing.T, entries []proto.Entry, commit uint64, failAt int) (*Peer, *nthTermReader) {
	t.Helper()
	cfg := testConfig()
	cfg.PreVote = config.BoolPtr(false)
	base := newTestLogReader(entries, proto.State{Term: 2, Commit: commit})
	base.membership = threeNodeMembership()
	lr := &nthTermReader{testLogReader: base, failAt: failAt}
	p, err := NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	setTestLeaseClock(p.r)
	p.r.becomeFollower(2, 2)
	return p, lr
}

// matchingSnapshotLookups runs the matching install snapshot with no failed
// lookup and returns how many term lookups the path made.
func matchingSnapshotLookups(t *testing.T) int {
	t.Helper()
	p, lr := newNthTermPeer(t, makeEntries(1, 6, 2), 2, 0)
	lr.armed = true
	if err := p.Handle(installSnapshotMsg(proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()})); err != nil {
		t.Fatalf("InstallSnapshot with every lookup answered: %v", err)
	}
	if last := p.r.log.lastIndex(); last != 5 {
		t.Fatalf("matching snapshot left the log ending at %d, want 5", last)
	}
	if lr.calls == 0 {
		t.Fatal("the install snapshot path made no term lookup")
	}
	return lr.calls
}

// checkSnapshotKeepsEntries checks the outcome of the matching install
// snapshot (log 1..5 at term 2, snapshot at 3 term 2) when one lookup failed:
// the log is never restored, and the snapshot is either refused unanswered or
// accepted with the entries above it kept.
func checkSnapshotKeepsEntries(t *testing.T, p *Peer, err error) {
	t.Helper()
	if last := p.r.log.lastIndex(); last != 5 {
		t.Fatalf("log ends at %d after the snapshot, want 5: entries this replica acknowledged were dropped", last)
	}
	if ss := p.r.log.pendingSnapshot(); ss != nil {
		t.Fatalf("snapshot %d restored over a log whose term at the snapshot index matches", ss.Index)
	}
	acks := ackedIndexes(p.r.msgs)
	if err != nil {
		if !errors.Is(err, errTestTermRead) {
			t.Fatalf("InstallSnapshot: err = %v, want the storage fault", err)
		}
		if len(acks) != 0 {
			t.Fatalf("refused snapshot was acknowledged: %v", acks)
		}
		return
	}
	if len(acks) != 1 || acks[0] != 3 {
		t.Fatalf("acknowledgements = %v, want [3]", acks)
	}
}

// TestRestore_SecondTermReadFailsKeepsEntries drives a store that answers
// the first term lookup and fails the second. The install snapshot path may
// read the term at the snapshot index once; a second read whose failure is
// taken as a mismatch would restore and drop acknowledged entries.
func TestRestore_SecondTermReadFailsKeepsEntries(t *testing.T) {
	p, lr := newNthTermPeer(t, makeEntries(1, 6, 2), 2, 2)
	lr.armed = true
	err := p.Handle(installSnapshotMsg(proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()}))
	checkSnapshotKeepsEntries(t, p, err)
}

// TestRestore_NthTermReadFailsKeepsEntries fails each term lookup the
// install snapshot path makes in turn, so a read added later is caught too.
func TestRestore_NthTermReadFailsKeepsEntries(t *testing.T) {
	n := matchingSnapshotLookups(t)
	for failAt := 1; failAt <= n+1; failAt++ {
		t.Run(fmt.Sprintf("fail lookup %d of %d", failAt, n), func(t *testing.T) {
			p, lr := newNthTermPeer(t, makeEntries(1, 6, 2), 2, failAt)
			lr.armed = true
			err := p.Handle(installSnapshotMsg(proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()}))
			checkSnapshotKeepsEntries(t, p, err)
		})
	}
}

// TestAppend_NthTermReadFailsNeverAnswersFalsely fails each term lookup the
// replicate path makes in turn. A failed lookup proves neither a match nor a
// mismatch: the log is never truncated, a read that fails before the
// previous entry's term is known drops the message unanswered, and a
// rejection is sent only for a mismatch read successfully.
func TestAppend_NthTermReadFailsNeverAnswersFalsely(t *testing.T) {
	cases := []struct {
		name    string
		prevTrm uint64
		// mismatch is true when the log holds another term at the previous
		// index, so the answer is a rejection.
		mismatch bool
	}{
		{"previous entry matches", 2, false},
		{"previous entry differs", 1, true},
	}
	replicate := func(prevTerm uint64) proto.Message {
		return proto.Message{
			Type:     proto.Replicate,
			From:     2,
			To:       1,
			ShardID:  1,
			Term:     2,
			LogIndex: 5,
			LogTerm:  prevTerm,
			Commit:   2,
			Entries:  makeEntries(6, 8, 2),
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, lr := newNthTermPeer(t, makeEntries(1, 11, 2), 2, 0)
			lr.armed = true
			if err := p.Handle(replicate(tc.prevTrm)); err != nil {
				t.Fatalf("Replicate with every lookup answered: %v", err)
			}
			n := lr.calls
			if n == 0 {
				t.Fatal("the replicate path made no term lookup")
			}
			for failAt := 1; failAt <= n+1; failAt++ {
				t.Run(fmt.Sprintf("fail lookup %d of %d", failAt, n), func(t *testing.T) {
					p, lr := newNthTermPeer(t, makeEntries(1, 11, 2), 2, failAt)
					lr.armed = true
					err := p.Handle(replicate(tc.prevTrm))
					if last := p.r.log.lastIndex(); last != 10 {
						t.Fatalf("log ends at %d after the append, want 10", last)
					}
					if err != nil {
						if !errors.Is(err, errTestTermRead) {
							t.Fatalf("Replicate: err = %v, want the storage fault", err)
						}
						if len(p.r.msgs) != 0 {
							t.Fatalf("append over an unreadable term was answered: %+v", p.r.msgs)
						}
						return
					}
					if len(p.r.msgs) != 1 || p.r.msgs[0].Type != proto.ReplicateResp {
						t.Fatalf("answers = %+v, want one ReplicateResp", p.r.msgs)
					}
					if got := p.r.msgs[0].Reject; got != tc.mismatch {
						t.Fatalf("Reject = %v, want %v: a failed lookup was taken as a %s",
							got, tc.mismatch, map[bool]string{true: "match", false: "mismatch"}[tc.mismatch])
					}
				})
			}
		})
	}
}

// TestSnapshotProbe_AnsweredAtUnreadableCommittedIndex: the follower's log
// ends at its commit index, 5, and the term there cannot be read. It
// acknowledges a snapshot at 3, below its commit index, with 5. The probe the
// leader sends next checks the entry at 5. That entry is committed, so it
// matches every later leader's entry at 5: the follower answers the probe, the
// leader moves it to replicate and sends no snapshot again.
func TestSnapshotProbe_AnsweredAtUnreadableCommittedIndex(t *testing.T) {
	cfg := testConfig()
	cfg.ReplicaID = 2
	cfg.PreVote = config.BoolPtr(false)
	llr := newTestLogReader(makeEntries(1, 10, 2), proto.State{Term: 2, Commit: 8})
	llr.membership = threeNodeMembership()
	llr.snapshot = proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()}
	lp, err := NewPeer(cfg, llr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	setTestLeaseClock(lp.r)
	electLeader(lp.r)
	lr := lp.r
	if lr.state != leader {
		t.Fatalf("replica 2 is %s, want leader", lr.state)
	}

	follower := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 5, 5)

	toFollower := func() []proto.Message {
		var out []proto.Message
		for _, m := range lr.msgs {
			if m.To == 1 {
				out = append(out, m)
			}
		}
		lr.msgs = nil
		return out
	}
	// toLeader steps the follower's responses on the leader.
	toLeader := func() {
		resps := follower.r.msgs
		follower.r.msgs = nil
		for _, m := range resps {
			if m.To != 2 {
				continue
			}
			m.From, m.Term = 1, lr.term
			if err := lr.step(m); err != nil {
				t.Fatalf("leader step %d: %v", m.Type, err)
			}
		}
	}
	snapshots := 0
	// deliver hands every leader message to the follower and its answers
	// back, failing on a dropped append.
	deliver := func() {
		for _, m := range toFollower() {
			follower.r.msgs = nil
			switch m.Type {
			case proto.InstallSnapshot:
				snapshots++
				msg := installSnapshotMsg(m.Snapshot)
				msg.Term = lr.term
				if err := follower.Handle(msg); err != nil {
					t.Fatalf("InstallSnapshot at %d: %v", m.Snapshot.Index, err)
				}
			case proto.Replicate:
				m.From, m.ShardID, m.Term = 2, 1, lr.term
				if err := follower.Handle(m); err != nil {
					t.Fatalf("append at %d dropped: %v", m.LogIndex, err)
				}
				if len(ackedIndexes(follower.r.msgs)) == 0 {
					t.Fatalf("append at %d not acknowledged: %+v", m.LogIndex, follower.r.msgs)
				}
			default:
				continue
			}
			toLeader()
		}
	}

	rm := lr.remotes[1]
	lr.msgs = nil
	lr.sendSnapshot(1)
	deliver()
	if snapshots != 1 {
		t.Fatalf("snapshots delivered = %d, want 1", snapshots)
	}
	if rm.match != 5 {
		t.Fatalf("leader's match after the snapshot ack = %d, want 5", rm.match)
	}

	lr.readIndexCtx = 2
	heartbeats := func() {
		for _, hint := range []uint64{0, 1, 0, 2} {
			if err := lr.step(proto.Message{Type: proto.HeartbeatResp, From: 1, To: 2, Term: lr.term, Hint: hint}); err != nil {
				t.Fatalf("heartbeat response: %v", err)
			}
		}
	}
	retry := snapshotAckWaitMultiplier * lr.electionTimeout
	for tick := 0; tick <= retry+1; tick++ {
		heartbeats()
		deliver()
		lr.tickSnapshotWaits()
	}
	deliver()
	if snapshots != 1 {
		t.Fatalf("snapshots delivered = %d, want 1: the probe went unanswered", snapshots)
	}
	last := lr.log.lastIndex()
	if rm.state != remoteReplicate || rm.match != last {
		t.Fatalf("remote = %s, want Replicate with match %d", rm, last)
	}
	if got := follower.r.log.lastIndex(); got != last {
		t.Fatalf("follower's last index = %d, want %d", got, last)
	}
}

// TestAppend_AtUnreadableCommittedIndex covers the append whose previous entry
// is the follower's committed entry and whose term the follower cannot read,
// and the cases around it that keep today's handling.
func TestAppend_AtUnreadableCommittedIndex(t *testing.T) {
	tests := []struct {
		name     string
		log      []proto.Entry
		commit   uint64
		bad      []uint64
		termErr  error
		prev     uint64
		prevTerm uint64
		entries  []proto.Entry
		wantErr  error
		wantAck  []uint64
		wantRej  bool
		wantLast uint64
		// wantCommit is the commit index after an accepted append; the
		// leader's commit is two above the follower's, so it moves to the
		// last entry the append covers. A refusal leaves it unchanged.
		wantCommit uint64
	}{
		{name: "probe without entries", log: makeEntries(1, 6, 2), commit: 5, bad: []uint64{5},
			prev: 5, prevTerm: 2, wantAck: []uint64{5}, wantLast: 5, wantCommit: 5},
		{name: "append with entries", log: makeEntries(1, 6, 2), commit: 5, bad: []uint64{5},
			prev: 5, prevTerm: 2, entries: makeEntries(6, 8, 2), wantAck: []uint64{7}, wantLast: 7, wantCommit: 7},
		{name: "entries over a matching tail", log: makeEntries(1, 7, 2), commit: 5, bad: []uint64{5},
			prev: 5, prevTerm: 2, entries: makeEntries(6, 8, 2), wantAck: []uint64{7}, wantLast: 7, wantCommit: 7},
		{name: "readable different term at commit", log: makeEntries(1, 6, 2), commit: 5,
			prev: 5, prevTerm: 3, wantRej: true, wantLast: 5},
		{name: "unreadable term above commit", log: makeEntries(1, 7, 2), commit: 5, bad: []uint64{6},
			prev: 6, prevTerm: 2, wantErr: errTestTermRead, wantLast: 6},
		{name: "missing entry at commit, probe", log: makeEntries(1, 6, 2), commit: 5, bad: []uint64{5},
			termErr: logdb.ErrLogGapDetected, prev: 5, prevTerm: 2,
			wantErr: logdb.ErrLogGapDetected, wantLast: 5},
		{name: "missing entry at commit, append", log: makeEntries(1, 6, 2), commit: 5, bad: []uint64{5},
			termErr: logdb.ErrLogGapDetected, prev: 5, prevTerm: 2, entries: makeEntries(6, 8, 2),
			wantErr: logdb.ErrLogGapDetected, wantLast: 5},
		{name: "missing entry at commit below a tail", log: makeEntries(1, 7, 2), commit: 5, bad: []uint64{5},
			termErr: logdb.ErrLogGapDetected, prev: 5, prevTerm: 2, entries: makeEntries(6, 8, 2),
			wantErr: logdb.ErrLogGapDetected, wantLast: 6},
		{name: "unclassified fault at commit", log: makeEntries(1, 6, 2), commit: 5, bad: []uint64{5},
			termErr: errTestOtherFault, prev: 5, prevTerm: 2, entries: makeEntries(6, 8, 2),
			wantErr: errTestOtherFault, wantLast: 5},
		{name: "unreadable term joined with another fault, append", log: makeEntries(1, 6, 2), commit: 5, bad: []uint64{5},
			termErr: errors.Join(errTestTermRead, errTestOtherFault), prev: 5, prevTerm: 2, entries: makeEntries(6, 8, 2),
			wantErr: errTestOtherFault, wantLast: 5},
		{name: "unreadable term joined with another fault below a tail", log: makeEntries(1, 7, 1), commit: 5, bad: []uint64{5},
			termErr: errors.Join(errTestTermRead, errTestOtherFault), prev: 5, prevTerm: 1, entries: makeEntries(6, 8, 2),
			wantErr: errTestOtherFault, wantLast: 6},
		{name: "unreadable term joined with another fault, probe", log: makeEntries(1, 7, 2), commit: 5, bad: []uint64{5},
			termErr: errors.Join(errTestTermRead, errTestOtherFault), prev: 5, prevTerm: 2,
			wantErr: errTestOtherFault, wantLast: 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newUnreadableTermPeer(t, tt.log, tt.commit, tt.bad...)
			p.r.log.logdb.(*unreadableTermReader).err = tt.termErr
			p.r.msgs = nil
			tailBefore := tailTerms(t, p, tt.commit)
			err := p.Handle(proto.Message{
				Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: 2,
				LogIndex: tt.prev, LogTerm: tt.prevTerm, Commit: tt.commit + 2, Entries: tt.entries,
			})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if got := ackedIndexes(p.r.msgs); fmt.Sprint(got) != fmt.Sprint(tt.wantAck) {
				t.Fatalf("acks = %v, want %v", got, tt.wantAck)
			}
			rejected := false
			for _, m := range p.r.msgs {
				if m.Type == proto.ReplicateResp && m.Reject {
					rejected = true
				}
			}
			if rejected != tt.wantRej {
				t.Fatalf("rejected = %v, want %v (%+v)", rejected, tt.wantRej, p.r.msgs)
			}
			if tt.wantErr != nil && len(p.r.msgs) != 0 {
				t.Fatalf("dropped append was answered: %+v", p.r.msgs)
			}
			if got := p.r.log.lastIndex(); got != tt.wantLast {
				t.Fatalf("last index = %d, want %d", got, tt.wantLast)
			}
			wantCommit := tt.wantCommit
			if wantCommit == 0 {
				wantCommit = tt.commit
			}
			if p.r.log.committed != wantCommit {
				t.Fatalf("committed = %d, want %d", p.r.log.committed, wantCommit)
			}
			if len(tt.wantAck) == 0 {
				if got := tailTerms(t, p, tt.commit); !slices.Equal(got, tailBefore) {
					t.Fatalf("terms above the commit index %v after a refusal, want %v", got, tailBefore)
				}
			}
		})
	}
}

// tailTerms returns the terms of the entries above commit, which a refused
// append must leave as they were; an unreadable one is recorded as 0.
func tailTerms(t *testing.T, p *Peer, commit uint64) []uint64 {
	t.Helper()
	var terms []uint64
	for i := commit + 1; i <= p.r.log.lastIndex(); i++ {
		term, _ := p.r.log.term(i)
		terms = append(terms, term)
	}
	return terms
}

// TestAppend_NthTermReadAtCommittedIndex fails each term lookup in turn of an
// append whose previous entry is the follower's committed entry, with and
// without a tail above it. The previous entry's term is looked up once per
// append, so a second lookup that fails or answers differently cannot change
// the decision, and a failed lookup never produces a false answer: the
// append is acknowledged at its last entry or dropped unanswered. The
// message is stepped directly, so only the append's own lookups are counted
// (Peer.Handle reads the committed term afterwards for read readiness).
func TestAppend_NthTermReadAtCommittedIndex(t *testing.T) {
	const commit = 5
	cases := []struct {
		name     string
		log      []proto.Entry
		entries  []proto.Entry
		prevTerm uint64
		errAt    map[uint64]error
		ackAt    uint64
		// reject is the hint of the rejection the append draws; such a case
		// asserts the one lookup on the reject path and is not failed in turn.
		reject *proto.Message
	}{
		{name: "probe at the log end", log: makeEntries(1, 6, 2), prevTerm: 2, ackAt: 5},
		{name: "entries at the log end", log: makeEntries(1, 6, 2), entries: makeEntries(6, 8, 2), prevTerm: 2, ackAt: 7},
		{name: "entries over a matching tail", log: makeEntries(1, 8, 2), entries: makeEntries(6, 9, 2), prevTerm: 2, ackAt: 8},
		{name: "term mismatch at the committed entry", log: makeEntries(1, 6, 1), prevTerm: 2,
			reject: &proto.Message{Hint: 1, LogTerm: 1}},
		{name: "compacted committed entry", log: makeEntries(1, 6, 2), prevTerm: 2,
			errAt:  map[uint64]error{commit: logdb.ErrCompacted},
			reject: &proto.Message{Hint: commit}},
	}
	replicate := func(prevTerm uint64, ents []proto.Entry) proto.Message {
		return proto.Message{
			Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: 2,
			LogIndex: commit, LogTerm: prevTerm, Commit: commit, Entries: ents,
		}
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, lr := newNthTermPeer(t, tc.log, commit, 0)
			lr.errAt = tc.errAt
			p.r.msgs = nil
			lr.armed = true
			if err := p.r.step(replicate(tc.prevTerm, tc.entries)); err != nil {
				t.Fatalf("Replicate with every lookup answered: %v", err)
			}
			if got := lr.reads[commit]; got != 1 {
				t.Fatalf("previous entry looked up %d times, want once", got)
			}
			if tc.reject != nil {
				var got []proto.Message
				for _, m := range p.r.msgs {
					if m.Type == proto.ReplicateResp {
						got = append(got, m)
					}
				}
				if len(got) != 1 || !got[0].Reject || got[0].LogIndex != commit ||
					got[0].Hint != tc.reject.Hint || got[0].LogTerm != tc.reject.LogTerm {
					t.Fatalf("responses %+v, want one rejection at %d with hint %d term %d",
						got, commit, tc.reject.Hint, tc.reject.LogTerm)
				}
				return
			}
			n := lr.calls
			for failAt := 1; failAt <= n+1; failAt++ {
				t.Run(fmt.Sprintf("fail lookup %d of %d", failAt, n), func(t *testing.T) {
					p, lr := newNthTermPeer(t, tc.log, commit, failAt)
					lastBefore := p.r.log.lastIndex()
					p.r.msgs = nil
					lr.armed = true
					err := p.r.step(replicate(tc.prevTerm, tc.entries))
					if got := lr.reads[commit]; got != 1 {
						t.Fatalf("previous entry looked up %d times, want once", got)
					}
					for idx, got := range lr.reads {
						if got > 1 {
							t.Fatalf("term at %d looked up %d times, want at most once", idx, got)
						}
					}
					if p.r.log.committed != commit {
						t.Fatalf("committed = %d, want %d", p.r.log.committed, commit)
					}
					if err != nil {
						if !errors.Is(err, errTestTermRead) {
							t.Fatalf("Replicate: err = %v, want the storage fault", err)
						}
						if len(p.r.msgs) != 0 {
							t.Fatalf("dropped append was answered: %+v", p.r.msgs)
						}
						if got := p.r.log.lastIndex(); got != lastBefore {
							t.Fatalf("log ends at %d after a dropped append, want %d", got, lastBefore)
						}
						return
					}
					if got := ackedIndexes(p.r.msgs); !slices.Equal(got, []uint64{tc.ackAt}) {
						t.Fatalf("acks = %v (%+v), want [%d]", got, p.r.msgs, tc.ackAt)
					}
				})
			}
		})
	}
}

// TestRestore_UnreadableLastEntryAdoptionIsCommitted: a snapshot at the
// follower's last entry, whose term cannot be read, is acknowledged only
// with a commit index that covers it. Were the acknowledgment sent with the
// commit index behind, the leader would take it as declined.
//
//   - Last entry above the commit index: the snapshot replaces it, the commit
//     index reaches the snapshot's index, and a snapshot is pending.
//   - Last entry at the commit index: the snapshot is answered from the
//     commit index, nothing is restored, nothing is pending.
func TestRestore_UnreadableLastEntryAdoptionIsCommitted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		commit  uint64
		adopted bool
	}{
		{"above commit", 4, true},
		{"committed tip", 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newUnreadableTermPeer(t, makeEntries(1, 6, 2), tc.commit, 5)
			snap := proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}
			if err := p.Handle(installSnapshotMsg(snap)); err != nil {
				t.Fatalf("InstallSnapshot at the unreadable last entry: %v", err)
			}
			if acks := ackedIndexes(p.r.msgs); !slices.Equal(acks, []uint64{5}) {
				t.Fatalf("acknowledged %v, want [5]", acks)
			}
			if got := p.r.log.committed; got != 5 {
				t.Fatalf("committed %d, want 5", got)
			}
			pending := p.r.log.pendingSnapshot()
			if tc.adopted && (pending == nil || pending.Index != 5) {
				t.Fatalf("pending snapshot %v, want the restored one at 5", pending)
			}
			if !tc.adopted && pending != nil {
				t.Fatalf("pending snapshot at %d after a refusal at the committed tip", pending.Index)
			}
		})
	}
}
