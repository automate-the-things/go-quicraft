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

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// errRangeUnreadable is a read failure that is not a compaction.
var errRangeUnreadable = errors.New("test: log range unreadable")

// rangeFailingLogReader fails every GetRange that reaches failFrom while
// failing is set. Term keeps answering, so term checks still pass.
type rangeFailingLogReader struct {
	*testLogReader
	failFrom uint64
	failing  bool
}

func (lr *rangeFailingLogReader) GetRange(low, high, maxSize uint64) ([]proto.Entry, error) {
	if lr.failing && high > lr.failFrom {
		return nil, errRangeUnreadable
	}
	return lr.testLogReader.GetRange(low, high, maxSize)
}

// restartedPeerWithUnreadableTail is the stale-commit restart of
// restartedPeerWithStaleCommit with the entries above the commit index
// unreadable.
func restartedPeerWithUnreadableTail(t *testing.T) (*Peer, *rangeFailingLogReader) {
	t.Helper()
	p := staleRestartPeer(t, 1, map[uint64]string{1: "a1", 2: "a2", 3: "a3"},
		recoveryGrowthChanges)
	lr := &rangeFailingLogReader{testLogReader: p.logReader.(*testLogReader), failFrom: 2}
	lr.state.Commit = 1
	p2, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	lr.failing = true
	return p2, lr
}

// TestStaleConfigRecovery_ProofScanReadErrorRefusesCampaign pins that a proof
// scan stopped by a read error refuses the campaign for this timeout rather
// than reading as "no later config change found", and that the next timeout
// campaigns once the range reads again.
func TestStaleConfigRecovery_ProofScanReadErrorRefusesCampaign(t *testing.T) {
	quietLogs(t)
	p, lr := restartedPeerWithUnreadableTail(t)

	if targets := tickToCampaign(t, p); len(targets) != 0 {
		t.Fatalf("campaigned with an unread proof range: solicited %v", targets)
	}
	if p.r.state != follower {
		t.Fatalf("state %v, want follower while the proof range is unreadable", p.r.state)
	}

	p.r.leaderID = 2
	err := p.Handle(proto.Message{
		Type: proto.TimeoutNow, From: 2, To: 1, ShardID: 1,
		Term: p.r.term, Origin: proto.OriginRemote,
	})
	if !errors.Is(err, ErrStaleConfigCannotCampaign) {
		t.Fatalf("TimeoutNow = %v, want ErrStaleConfigCannotCampaign", err)
	}
	if p.r.state != follower {
		t.Fatalf("state %v after a refused TimeoutNow, want follower", p.r.state)
	}

	lr.failing = false
	if targets := nextCampaignTargets(t, p); !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("solicited %v once the range reads again, want [2 3 4]", targets)
	}
}

// TestStaleConfigRecovery_FoldedEntriesKeepMembership pins the fold rule: a
// committed entry at or below configFoldedThrough reaches the state machine
// but never changes the membership again; an entry above the fold does.
func TestStaleConfigRecovery_FoldedEntriesKeepMembership(t *testing.T) {
	cases := []struct {
		name       string
		index      uint64
		wantVoters []uint64
	}{
		{"folded bootstrap entry", 1, []uint64{1, 2, 3, 4}},
		{"folded config change", 2, []uint64{1, 2, 3, 4}},
		{"entry above the fold", 3, []uint64{1, 2, 3, 4, 5}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			quietLogs(t)
			p := staleRestartPeer(t, 1, map[uint64]string{1: "a1", 2: "a2", 3: "a3"},
				recoveryGrowthChanges)
			if complete, err := p.replayConfigChangesFrom(1, 2); err != nil || !complete {
				t.Fatalf("fold through 2: complete %v, err %v", complete, err)
			}
			if p.configFoldedThrough != 2 {
				t.Fatalf("fixture: configFoldedThrough %d, want 2", p.configFoldedThrough)
			}
			entries := p.logReader.(*testLogReader).entries
			for i := range tc.index {
				update := proto.Update{CommittedEntries: []proto.Entry{entries[i]}}
				if err := p.Commit(update); err != nil {
					t.Fatalf("Commit(%d): %v", entries[i].Index, err)
				}
				want := []uint64{1, 2, 3, 4}
				if entries[i].Index == tc.index {
					want = tc.wantVoters
				}
				if got := voterIDs(p); !slices.Equal(got, want) {
					t.Fatalf("voters %v after committing entry %d, want %v",
						got, entries[i].Index, want)
				}
			}
			if p.r.log.processed != tc.index {
				t.Fatalf("processed %d, want %d: every committed entry reaches "+
					"the state machine", p.r.log.processed, tc.index)
			}
		})
	}
}


// TestStaleConfigRecovery_ReplaySyncFailureReachesCommit pins that a voting-set
// sync the campaign replay could not complete is not lost when the apply path
// later delivers the folded entries: Peer.Commit reports it, and no campaign
// runs on the voting maps it left stale.
func TestStaleConfigRecovery_ReplaySyncFailureReachesCommit(t *testing.T) {
	quietLogs(t)
	base := make(map[uint64]string, maxVotingMembers)
	for id := uint64(1); id <= uint64(maxVotingMembers); id++ {
		base[id] = fmt.Sprintf("a%d", id)
	}
	over := []proto.ConfigChange{{
		Type: proto.AddNode, ReplicaID: uint64(maxVotingMembers) + 1, Address: "a65",
	}}
	p := staleRestartPeer(t, 1, base, over)
	if p.staleConfigThrough != 2 {
		t.Fatalf("fixture: staleConfigThrough %d, want 2", p.staleConfigThrough)
	}

	if targets := tickToCampaign(t, p); len(targets) != 0 {
		t.Fatalf("campaigned on voting maps the replay could not sync: solicited %d replicas",
			len(targets))
	}
	if targets := tickToCampaign(t, p); len(targets) != 0 {
		t.Fatalf("a later timeout campaigned on voting maps still stale: solicited %d replicas",
			len(targets))
	}

	entries := p.logReader.(*testLogReader).entries
	err := p.Commit(proto.Update{CommittedEntries: entries})
	if !errors.Is(err, ErrTooManyVotingMembers) {
		t.Fatalf("Peer.Commit = %v, want ErrTooManyVotingMembers: the replay's "+
			"sync failure never reaches the engine", err)
	}
}

// TestStaleConfigRecovery_FullRestoreRefoldsResentEntries pins that a full
// snapshot restore ties the fold marker to the membership it installs: the
// entries above the snapshot that a campaign had folded, discarded with the
// replaced log, change the membership again when the leader resends and
// commits them.
func TestStaleConfigRecovery_FullRestoreRefoldsResentEntries(t *testing.T) {
	quietLogs(t)
	tail := []proto.ConfigChange{
		{Type: proto.AddNode, ReplicaID: 4, Address: "a4"},
		{Type: proto.AddNode, ReplicaID: 5, Address: "a5"},
		{Type: proto.AddNode, ReplicaID: 6, Address: "a6"},
		{Type: proto.AddNode, ReplicaID: 7, Address: "a7"},
	}
	p := staleRestartPeer(t, 1, map[uint64]string{1: "a1", 2: "a2", 3: "a3"}, tail)
	lr := p.logReader.(*testLogReader)
	lr.state.Commit = 1
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}

	// The campaign folds the proven change at 4 above the commit index 1.
	if targets := tickToCampaign(t, p); !slices.Equal(targets, []uint64{2, 3, 4, 5, 6}) {
		t.Fatalf("fixture: solicited %v, want [2 3 4 5 6]", targets)
	}
	if p.configFoldedThrough != 4 {
		t.Fatalf("fixture: configFoldedThrough %d, want 4", p.configFoldedThrough)
	}

	// A snapshot at 3, between the commit index and the fold, whose term does
	// not match the local entry: raft takes the full-restore path.
	term := p.r.term + 1
	if err := p.Handle(proto.Message{
		Type: proto.InstallSnapshot, Origin: proto.OriginLocal,
		From: 2, To: 1, ShardID: 1, Term: term,
		Snapshot: proto.Snapshot{
			ShardID: 1, ReplicaID: 1, Index: 3, Term: term,
			Membership: proto.Membership{
				Addresses:      map[uint64]string{1: "a1", 2: "a2", 3: "a3", 4: "a4", 5: "a5"},
				ConfigChangeID: 3,
			},
		},
	}); err != nil {
		t.Fatalf("Handle(InstallSnapshot): %v", err)
	}
	if p.r.log.committed != 3 || p.r.log.lastIndex() != 3 {
		t.Fatalf("fixture: committed %d last %d after the restore, want 3 and 3",
			p.r.log.committed, p.r.log.lastIndex())
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4, 5}) {
		t.Fatalf("fixture: voters %v after the restore, want [1 2 3 4 5]", got)
	}

	// The leader resends and commits the entries the restore discarded.
	resent := []proto.Entry{
		{Index: 4, Term: term, Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t, tail[2])},
		{Index: 5, Term: term, Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t, tail[3])},
	}
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: term,
		LogIndex: 3, LogTerm: term, Commit: 5, Entries: resent,
	}); err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
	for range 10 {
		if !p.HasUpdate(0) {
			break
		}
		update, err := p.GetUpdate(true, 0)
		if err != nil {
			t.Fatalf("GetUpdate: %v", err)
		}
		if err := p.Commit(update); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}
	if p.r.log.processed != 5 {
		t.Fatalf("fixture: processed %d, want 5", p.r.log.processed)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4, 5, 6, 7}) {
		t.Fatalf("voters %v after the resent entries commit, want [1 2 3 4 5 6 7]: "+
			"the fold marker kept the discarded fold and skipped them", got)
	}
}
