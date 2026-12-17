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
