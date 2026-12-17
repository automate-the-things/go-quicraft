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
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// errTestTermRead is the storage fault the unreadable-term reader returns.
var errTestTermRead = errors.New("test: term read failed")

// unreadableTermReader is a testLogReader whose Term fails, with an error
// other than compacted or unavailable, at the indexes in bad.
type unreadableTermReader struct {
	*testLogReader
	bad map[uint64]bool
}

func (lr *unreadableTermReader) Term(index uint64) (uint64, error) {
	if lr.bad[index] {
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

// TestRestore_UnreadableLastEntryAdoptionIsCommitted pins that a snapshot
// raft takes at an unreadable last entry advances the commit index, and one at
// the committed tip is refused. Peer.Handle and the engine's install verdict
// detect adoption by the commit index advancing; a restore that left it
// behind would be taken as declined, the membership fold would not be rebased
// and the receiver could delete the artifact the pending snapshot names.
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

// nthTermReader is a testLogReader that, once armed, counts every Term
// lookup and fails the failAt-th one (counting from 1; 0 fails none) with an
// error other than compacted or unavailable. calls is the number of lookups
// made since arming.
type nthTermReader struct {
	*testLogReader
	armed  bool
	failAt int
	calls  int
}

func (lr *nthTermReader) Term(index uint64) (uint64, error) {
	if lr.armed {
		lr.calls++
		if lr.calls == lr.failAt {
			return 0, errTestTermRead
		}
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
