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

// savedMarkWant fails the test unless got holds exactly the entries of want,
// by index and term.
func savedMarkWant(t *testing.T, what string, got, want []proto.Entry) {
	t.Helper()
	same := len(got) == len(want)
	for i := 0; same && i < len(want); i++ {
		same = got[i].Index == want[i].Index && got[i].Term == want[i].Term
	}
	if !same {
		t.Fatalf("%s: got entries %v, want %v", what, got, want)
	}
}

// TestInMemory_EntriesToSave_SavedToBelowMarker: a save whose last entry was
// replaced meanwhile leaves savedTo where it was, and the apply that follows
// moves the marker past it. The entry above the marker is still unsaved.
func TestInMemory_EntriesToSave_SavedToBelowMarker(t *testing.T) {
	im := newInMemory(4)
	im.merge(makeEntries(5, 10, 1))
	im.savedLogTo(9, 2)
	im.appliedLogTo(8)

	if im.markerIndex != 9 {
		t.Fatalf("markerIndex = %d, want 9", im.markerIndex)
	}
	savedMarkWant(t, "entries to save", im.entriesToSave(), makeEntries(9, 10, 1))
}

// TestPeer_TailReplacedDuringTwoSaves_StillSaved: new leaders replace the
// last entry of a follower's log during two saves in a row, the second of
// which reports the entries below it applied. The follower must still hand the
// last replacement, and what is appended after it, to the log store.
func TestPeer_TailReplacedDuringTwoSaves_StillSaved(t *testing.T) {
	state := proto.State{Term: 1, Commit: 4}
	lr := &foldFuzzLogReader{rangeFailingLogReader: &rangeFailingLogReader{
		testLogReader: newTestLogReader(makeEntries(1, 5, 1), state),
	}}
	lr.membership = threeNodeMembership()
	p, err := NewPeer(testConfig(), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	p.SetProcessedIndex(4)

	replicate := func(from, term, prev, prevTerm uint64, entries []proto.Entry) {
		t.Helper()
		mustHandle(t, p, proto.Message{
			Type: proto.Replicate, From: from, To: 1, ShardID: 1, Term: term,
			LogIndex: prev, LogTerm: prevTerm, Commit: 8, Entries: entries,
		})
	}
	getUpdate := func(lastApplied uint64) proto.Update {
		t.Helper()
		u, err := p.GetUpdate(true, lastApplied)
		if err != nil {
			t.Fatalf("GetUpdate: %v", err)
		}
		return u
	}

	replicate(2, 1, 4, 1, makeEntries(5, 10, 1))
	first := getUpdate(4)
	savedMarkWant(t, "update 1 saves", first.EntriesToSave, makeEntries(5, 10, 1))
	savedMarkWant(t, "update 1 applies", first.CommittedEntries, makeEntries(5, 9, 1))
	replicate(3, 2, 8, 1, makeEntries(9, 10, 2))
	mustCommit(t, p, first)

	// Entries 5..8 are applied now.
	second := getUpdate(8)
	if n := len(second.EntriesToSave); n == 0 || second.EntriesToSave[n-1].Term != 2 {
		t.Fatalf("update 2 saves %v, want entry 9 of term 2 last", second.EntriesToSave)
	}
	replicate(2, 3, 8, 1, makeEntries(9, 10, 3))
	mustCommit(t, p, second)

	third := getUpdate(8)
	savedMarkWant(t, "update 3 saves", third.EntriesToSave, makeEntries(9, 10, 3))
	mustCommit(t, p, third)

	replicate(2, 3, 9, 3, makeEntries(10, 11, 3))
	savedMarkWant(t, "update 4 saves", getUpdate(8).EntriesToSave, makeEntries(10, 11, 3))
}
