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

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// errTermUnreadable is a term read failure that is not a compaction.
var errTermUnreadable = errors.New("test: term unreadable")

// termFailingLogReader fails Term at failAt while failing is set.
type termFailingLogReader struct {
	*rangeFailingLogReader
	failAt  uint64
	failing bool
}

func (lr *termFailingLogReader) Term(index uint64) (uint64, error) {
	if lr.failing && index == lr.failAt {
		return 0, errTermUnreadable
	}
	return lr.rangeFailingLogReader.Term(index)
}

// campaignedOnProvenView is replica 1 restarted with commit index 1 and a log
// 1-6 holding adds of 4, 5 and 6 at 2, 4 and 6. It campaigns: the changes at 2
// and 4 are proven, so the campaign view runs on {1..5} while the fold, and
// with it the membership, stays at index 1 on {1,2,3}.
func campaignedOnProvenView(t *testing.T) (*Peer, *termFailingLogReader) {
	t.Helper()
	_, inner := foldLogPeer(t, 6, 1, map[uint64]proto.ConfigChange{
		2: recoveryGrowthChanges[0],
		4: recoveryGrowthChanges[1],
		6: {Type: proto.AddNode, ReplicaID: 6, Address: "a6"},
	})
	lr := &termFailingLogReader{rangeFailingLogReader: inner, failAt: 3}
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if _, err := p.SetProcessedIndex(1); err != nil {
		t.Fatalf("SetProcessedIndex(1): %v", err)
	}
	if targets := tickToCampaign(t, p); !slices.Equal(targets, []uint64{2, 3, 4, 5}) {
		t.Fatalf("fixture: solicited %v, want [2 3 4 5]", targets)
	}
	if p.configFoldedThrough != 1 || p.view == nil || p.view.through != 4 {
		t.Fatalf("fixture: fold marker %d, view %v; want marker 1 and a view through 4",
			p.configFoldedThrough, p.view)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("fixture: membership %v, want [1 2 3]: a proven change reached it", got)
	}
	p.DrainMessages()
	return p, lr
}

// snapshotAt3 is leader 2's snapshot at index 3, term 2: the membership as of
// index 3, with the add of 4 at index 2 in it.
func snapshotAt3(term uint64) proto.Message {
	return proto.Message{
		Type: proto.InstallSnapshot, From: 2, To: 1, ShardID: 1, Term: term,
		Origin: proto.OriginLocal,
		Snapshot: proto.Snapshot{
			Index: 3, Term: 2,
			Membership: proto.Membership{
				ConfigChangeID: 2,
				Addresses:      map[uint64]string{1: "a1", 2: "a2", 3: "a3", 4: "a4"},
			},
		},
	}
}

// commitEverything hands every update to Commit until none is left.
func commitEverything(t *testing.T, p *Peer) {
	t.Helper()
	for range 10 {
		if !p.HasUpdate(0) {
			return
		}
		update, err := p.GetUpdate(true, 0)
		if err != nil {
			t.Fatalf("GetUpdate: %v", err)
		}
		if err := p.Commit(update); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}
	t.Fatal("updates still pending after ten rounds")
}

// TestCampaignView_FullRestoreThenCommitFoldsTheResentChanges pins the second
// P1 of #1502: a snapshot between the commit index and the last proven change of
// a campaign, taken by the full-restore path, must not leave the commit path
// skipping the membership changes the leader sends again above it. The fold
// marker moves to the snapshot's index with the snapshot's membership, the
// campaign view is dropped, and the resent changes at 4 and 6 are folded when
// they commit, so the next election runs on {1..6}.
func TestCampaignView_FullRestoreThenCommitFoldsTheResentChanges(t *testing.T) {
	quietLogs(t)
	p, _ := campaignedOnProvenView(t)

	term := p.r.term + 1
	if err := p.Handle(snapshotAt3(term)); err != nil {
		t.Fatalf("Handle(InstallSnapshot): %v", err)
	}
	if p.r.log.lastIndex() != 3 {
		t.Fatalf("fixture: last index %d, want 3: the full-restore path was not taken",
			p.r.log.lastIndex())
	}
	if p.configFoldedThrough != 3 {
		t.Fatalf("fold marker %d after the restore, want 3: the snapshot's index",
			p.configFoldedThrough)
	}
	if p.view != nil {
		t.Fatalf("campaign view through %d kept over a restored log", p.view.through)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
		t.Fatalf("membership %v after the restore, want the snapshot's [1 2 3 4]", got)
	}
	if got := votingIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
		t.Fatalf("voting maps %v after the restore, want [1 2 3 4]", got)
	}

	// Leader 2 resends 4-6 and commits them.
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: term,
		LogIndex: 3, LogTerm: 2, Commit: 6, Origin: proto.OriginRemote,
		Entries: []proto.Entry{
			{Index: 4, Term: term, Type: proto.EntryConfigChange,
				Cmd: marshalConfigChange(t, recoveryGrowthChanges[1])},
			{Index: 5, Term: term, Type: proto.EntryNormal},
			{Index: 6, Term: term, Type: proto.EntryConfigChange,
				Cmd: marshalConfigChange(t, proto.ConfigChange{
					Type: proto.AddNode, ReplicaID: 6, Address: "a6",
				})},
		},
	}); err != nil {
		t.Fatalf("Handle(Replicate 4-6, commit 6): %v", err)
	}
	commitEverything(t, p)

	if p.configFoldedThrough != 6 {
		t.Fatalf("fold marker %d after 4-6 committed, want 6", p.configFoldedThrough)
	}
	want := []uint64{1, 2, 3, 4, 5, 6}
	if got := voterIDs(p); !slices.Equal(got, want) {
		t.Fatalf("membership %v after 4-6 committed, want %v: the commit path "+
			"skipped resent membership changes", got, want)
	}
	if got := votingIDs(p); !slices.Equal(got, want) {
		t.Fatalf("voting maps %v after 4-6 committed, want %v", got, want)
	}
	if targets := nextCampaignTargets(t, p); !slices.Equal(targets, []uint64{2, 3, 4, 5, 6}) {
		t.Fatalf("next election solicited %v, want [2 3 4 5 6]", targets)
	}
}

// TestCampaignView_UnreadableTermRefusesTheSnapshot pins the trigger the
// second P1 of #1502 names: a snapshot whose index the log cannot read a term
// for is refused, not restored, so neither the membership nor the fold marker
// nor the campaign view changes, and the changes commit through the fold.
func TestCampaignView_UnreadableTermRefusesTheSnapshot(t *testing.T) {
	quietLogs(t)
	p, lr := campaignedOnProvenView(t)
	voting := votingIDs(p)

	lr.failing = true
	term := p.r.term + 1
	if err := p.Handle(snapshotAt3(term)); !errors.Is(err, ErrSnapshotLogUnreadable) {
		t.Fatalf("Handle(InstallSnapshot) = %v, want ErrSnapshotLogUnreadable", err)
	}
	lr.failing = false
	if p.r.log.lastIndex() != 6 || p.r.log.committed != 1 {
		t.Fatalf("log last %d commit %d after a refused snapshot, want 6 and 1",
			p.r.log.lastIndex(), p.r.log.committed)
	}
	if p.configFoldedThrough != 1 {
		t.Fatalf("fold marker %d after a refused snapshot, want 1", p.configFoldedThrough)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("membership %v after a refused snapshot, want [1 2 3]", got)
	}
	if got := votingIDs(p); !slices.Equal(got, voting) {
		t.Fatalf("voting maps %v after a refused snapshot, want %v", got, voting)
	}

	// Leader 2 commits the log it shares with replica 1.
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: term,
		LogIndex: 6, LogTerm: 1, Commit: 6, Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Replicate commit 6): %v", err)
	}
	commitEverything(t, p)
	want := []uint64{1, 2, 3, 4, 5, 6}
	if got := voterIDs(p); !slices.Equal(got, want) {
		t.Fatalf("membership %v after 2-6 committed, want %v", got, want)
	}
	if got := votingIDs(p); !slices.Equal(got, want) {
		t.Fatalf("voting maps %v after 2-6 committed, want %v", got, want)
	}
}
