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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestRestore_UnreadableTermAtLastIndexRestores pins that a snapshot at
// exactly the last index of the log is installed when the term there cannot
// be read. No entry stands above the snapshot, so the restore drops nothing
// this replica acknowledged, and it repairs the unreadable entry. Below the
// last index the refusal stays (TestRestore_UnreadableTermKeepsAcknowledgedEntries).
func TestRestore_UnreadableTermAtLastIndexRestores(t *testing.T) {
	for _, term := range []uint64{2, 3} {
		p := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 2, 5)

		snap := proto.Snapshot{Index: 5, Term: term, Membership: threeNodeMembership()}
		msg := installSnapshotMsg(snap)
		msg.Term = 3
		if err := p.Handle(msg); err != nil {
			t.Fatalf("snapshot term %d: InstallSnapshot at the last index, term unreadable: %v", term, err)
		}
		acks := ackedIndexes(p.r.msgs)
		if len(acks) != 1 || acks[0] != 5 {
			t.Fatalf("snapshot term %d: acknowledged %v, want [5]", term, acks)
		}
		if last := p.r.log.lastIndex(); last != 5 {
			t.Fatalf("snapshot term %d: log ends at %d, want 5", term, last)
		}
		if c := p.r.log.committed; c != 5 {
			t.Fatalf("snapshot term %d: committed %d, want 5", term, c)
		}
		got, err := p.r.log.term(5)
		if err != nil || got != term {
			t.Fatalf("snapshot term %d: term at 5 = %d, %v; want the snapshot's term, readable", term, got, err)
		}
	}
}

// TestRestore_UnreadableTermAtCommittedLastIndexRestores pins that a snapshot
// at the last index of the log is installed when the term there cannot be
// read, also when that index is committed: the state is the same, nothing
// stands above it, and the entry is repaired. A committed index below the last
// index whose term cannot be read is still refused: the log is kept.
func TestRestore_UnreadableTermAtCommittedLastIndexRestores(t *testing.T) {
	p := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 5, 5)
	snap := proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}
	msg := installSnapshotMsg(snap)
	msg.Term = 3
	if err := p.Handle(msg); err != nil {
		t.Fatalf("InstallSnapshot at the committed last index, term unreadable: %v", err)
	}
	if acks := ackedIndexes(p.r.msgs); len(acks) != 1 || acks[0] != 5 {
		t.Fatalf("acknowledged %v, want [5]", acks)
	}
	if last, c := p.r.log.lastIndex(), p.r.log.committed; last != 5 || c != 5 {
		t.Fatalf("log ends at %d committed %d, want 5 and 5", last, c)
	}
	if got, err := p.r.log.term(5); err != nil || got != 2 {
		t.Fatalf("term at 5 = %d, %v; want the snapshot's term, readable", got, err)
	}

	below := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 3, 3)
	snap = proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()}
	msg = installSnapshotMsg(snap)
	msg.Term = 3
	_ = below.Handle(msg) // refused; the answer is today's
	if last, c := below.r.log.lastIndex(), below.r.log.committed; last != 5 || c != 3 {
		t.Fatalf("log ends at %d committed %d after a refused snapshot, want 5 and 3", last, c)
	}
	if _, err := below.r.log.term(3); err == nil {
		t.Fatalf("term at 3 readable: the snapshot below the last index was installed")
	}
}
