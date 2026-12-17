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
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// ---------------------------------------------------------------------------
// #1459: the stale-configuration guard must stay current AFTER construction
// ---------------------------------------------------------------------------
//
// NewPeer arms staleConfigThrough from the RECOVERED commit index only. Two
// ways leave a replica holding a voting set older than the config changes its
// own log proves committed, with nothing armed to stop it campaigning:
//
//   A. The commit index advances while committed entries are withheld from the
//      apply path (the engine's holdEntries during a snapshot recovery calls
//      GetUpdate(false, ...)), so processConfigChanges never sees them. Shard
//      {1,2,3} grows to {1,2,3,4,5}; then a cut {1,2} | {3,4,5}. Replica 1,
//      still on {1,2,3}, wins on the votes of 1 and 2 while 3 leads {3,4,5}.
//
//   B. A restart that kept the entries but lost the state record recovers a
//      stale commit index. A config change followed by a later config change in
//      the log is committed (a leader admits the second only after applying the
//      first), so the voting set must include it; the uncommitted last change
//      must not be required.

// recoveryGrowthChanges is the two one-at-a-time adds that grow {1,2,3} to
// {1,2,3,4,5}.
var recoveryGrowthChanges = []proto.ConfigChange{
	{Type: proto.AddNode, ReplicaID: 4, Address: "a4"},
	{Type: proto.AddNode, ReplicaID: 5, Address: "a5"},
}

// recoveringPeerWithCommittedGrowth builds case A: replica 1 starts current on
// {1,2,3}, then leader 3 replicates and commits both adds while the apply path
// is withheld, exactly as the step worker does during a snapshot recovery.
func recoveringPeerWithCommittedGrowth(t *testing.T) *Peer {
	t.Helper()
	p := staleRestartPeer(t, 1, map[uint64]string{1: "a1", 2: "a2", 3: "a3"}, nil)
	// Startup completed normally: the bootstrap entry is folded and the
	// startup watermark resolved.
	p.processConfigChanges(p.logReader.(*testLogReader).entries)
	if p.staleConfigThrough != 0 {
		t.Fatalf("fixture: startup watermark %d, want resolved", p.staleConfigThrough)
	}

	var entries []proto.Entry
	for i, cc := range recoveryGrowthChanges {
		entries = append(entries, proto.Entry{
			Index: uint64(i) + 2, Term: 1, Type: proto.EntryConfigChange,
			Cmd: marshalConfigChange(t, cc),
		})
	}
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 3, To: 1, ShardID: 1, Term: 1,
		LogIndex: 1, LogTerm: 1, Commit: 3, Entries: entries,
		Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Replicate: %v", err)
	}
	// holdEntries: persist the log, apply nothing.
	update, err := p.GetUpdate(false, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if len(update.CommittedEntries) != 0 {
		t.Fatalf("fixture: %d committed entries delivered while withheld",
			len(update.CommittedEntries))
	}
	if err := p.Commit(update); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	p.DrainMessages()
	if p.r.log.committed != 3 {
		t.Fatalf("fixture: committed %d, want 3", p.r.log.committed)
	}
	if p.membership.isVoter(4) || p.membership.isVoter(5) {
		t.Fatal("fixture: the withheld adds were folded; case A is not exercised")
	}
	return p
}

// restartedPeerWithStaleCommit builds case B: the log holds both adds, the
// recovered state record says only the bootstrap entry is committed.
func restartedPeerWithStaleCommit(t *testing.T) *Peer {
	t.Helper()
	p := staleRestartPeer(t, 1, map[uint64]string{1: "a1", 2: "a2", 3: "a3"},
		recoveryGrowthChanges)
	lr := p.logReader.(*testLogReader)
	lr.state.Commit = 1
	p2, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if p2.r.log.committed != 1 || p2.r.log.lastIndex() != 3 {
		t.Fatalf("fixture: committed %d last %d, want 1 and 3",
			p2.r.log.committed, p2.r.log.lastIndex())
	}
	return p2
}

// grantVotesFrom delivers a vote (or pre-vote) grant from each replica.
func grantVotesFrom(t *testing.T, p *Peer, from ...uint64) {
	t.Helper()
	term := p.r.term
	for _, id := range from {
		if err := p.Handle(proto.Message{
			Type: preVoteRespType(p), From: id, To: 1,
			ShardID: 1, Term: term + preVoteTermBump(p), Origin: proto.OriginRemote,
		}); err != nil {
			t.Fatalf("vote response from %d: %v", id, err)
		}
	}
}

// timeoutNowTargets delivers a TimeoutNow from the leader and returns the
// replicas the resulting campaign solicited.
func timeoutNowTargets(t *testing.T, p *Peer, leader uint64) []uint64 {
	t.Helper()
	p.r.leaderID = leader
	if err := p.Handle(proto.Message{
		Type: proto.TimeoutNow, From: leader, To: 1, ShardID: 1,
		Term: p.r.term, Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("TimeoutNow: %v", err)
	}
	var targets []uint64
	for _, m := range p.DrainMessages() {
		if m.Type == proto.RequestVote {
			targets = append(targets, m.To)
		}
	}
	slices.Sort(targets)
	return targets
}

// assertNoMinorityLeader checks the cut {1,2}: one grant from 2 must not
// elect replica 1.
func assertNoMinorityLeader(t *testing.T, p *Peer, wantQuorum int) {
	t.Helper()
	if got := quorum(p.r.remotes, p.r.witnesses); got < wantQuorum {
		t.Fatalf("quorum %d, want %d: the voting set is older than the "+
			"config changes this replica's log proves committed (voters %v)",
			got, wantQuorum, p.GetMembership().Addresses)
	}
	grantVotesFrom(t, p, 2)
	if p.IsLeader() {
		t.Fatal("elected leader in the cut {1,2}: the committed configuration " +
			"has a disjoint majority that can elect another leader, so " +
			"Election Safety is violated")
	}
}

func TestStaleConfigRecovery_WithheldCommittedGrowthIsNotCampaignedAgainst(t *testing.T) {
	quietLogs(t)
	p := recoveringPeerWithCommittedGrowth(t)

	targets := tickToCampaign(t, p)
	if p.r.state == follower {
		t.Fatal("the replica never campaigned: committed config changes must " +
			"be folded, not wait for the withheld apply path")
	}
	if !slices.Equal(targets, []uint64{2, 3, 4, 5}) {
		t.Fatalf("campaigned against a superseded voting set: solicited %v, "+
			"want [2 3 4 5]; adds 4 and 5 are committed", targets)
	}
	assertNoMinorityLeader(t, p, 3)
}

func TestStaleConfigRecovery_WithheldCommittedGrowthTimeoutNow(t *testing.T) {
	quietLogs(t)
	p := recoveringPeerWithCommittedGrowth(t)

	targets := timeoutNowTargets(t, p, 3)
	if p.r.state != candidate {
		t.Fatalf("TimeoutNow did not start an election: state %v", p.r.state)
	}
	if !slices.Equal(targets, []uint64{2, 3, 4, 5}) {
		t.Fatalf("TimeoutNow campaigned against a superseded voting set: "+
			"solicited %v, want [2 3 4 5]", targets)
	}
	assertNoMinorityLeader(t, p, 3)
}

func TestStaleConfigRecovery_StaleCommitIndexIsNotCampaignedAgainst(t *testing.T) {
	quietLogs(t)
	p := restartedPeerWithStaleCommit(t)

	targets := tickToCampaign(t, p)
	if p.r.state == follower {
		t.Fatal("the replica never campaigned: the uncommitted last change " +
			"must never block an election")
	}
	// AddNode(4) is followed by AddNode(5), so it is committed. AddNode(5)
	// is not proven committed and must not be required.
	if !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("solicited %v, want [2 3 4]: AddNode(4) is proven committed "+
			"by the later AddNode(5) in this log", targets)
	}
	assertNoMinorityLeader(t, p, 3)
}

func TestStaleConfigRecovery_StaleCommitIndexTimeoutNow(t *testing.T) {
	quietLogs(t)
	p := restartedPeerWithStaleCommit(t)

	targets := timeoutNowTargets(t, p, 2)
	if p.r.state != candidate {
		t.Fatalf("TimeoutNow did not start an election: state %v", p.r.state)
	}
	if !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("TimeoutNow solicited %v, want [2 3 4]", targets)
	}
	assertNoMinorityLeader(t, p, 3)
}

// TestStaleConfigRecovery_UncommittedChangeNeverBlocks pins the liveness half:
// a lone uncommitted config change above the commit index is neither folded
// nor a reason to refuse the campaign.
func TestStaleConfigRecovery_UncommittedChangeNeverBlocks(t *testing.T) {
	quietLogs(t)
	p := staleRestartPeer(t, 1, map[uint64]string{1: "a1", 2: "a2", 3: "a3"},
		recoveryGrowthChanges[:1])
	lr := p.logReader.(*testLogReader)
	lr.state.Commit = 1
	p2, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}

	targets := tickToCampaign(t, p2)
	if p2.r.state == follower {
		t.Fatal("an uncommitted config change blocked the election")
	}
	if !slices.Equal(targets, []uint64{2, 3}) {
		t.Fatalf("solicited %v, want [2 3]: the lone AddNode(4) is not "+
			"committed and must not be folded", targets)
	}
}


// voterIDs returns the replica's voters in ascending order.
func voterIDs(p *Peer) []uint64 {
	var ids []uint64
	for id := range p.GetMembership().Addresses {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// nextCampaignTargets ticks until the replica sends vote requests again and
// returns the replicas it solicited.
func nextCampaignTargets(t *testing.T, p *Peer) []uint64 {
	t.Helper()
	p.DrainMessages()
	for range 3 * p.r.electionTimeout {
		p.Tick()
		var targets []uint64
		for _, m := range p.DrainMessages() {
			if m.Type == proto.RequestVote || m.Type == proto.RequestPreVote {
				targets = append(targets, m.To)
			}
		}
		if len(targets) > 0 {
			slices.Sort(targets)
			return targets
		}
	}
	t.Fatal("no campaign within three election timeouts")
	return nil
}

// applyCommittedBeforeVotes runs the apply path on the update produced right
// after a campaign, before any vote answer, and checks that the configuration
// the campaign folded survives it while the state machine still receives
// every committed entry.
func applyCommittedBeforeVotes(t *testing.T, p *Peer) {
	t.Helper()
	foldedBefore := p.configFoldedThrough
	update, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if !slices.ContainsFunc(update.CommittedEntries, func(e proto.Entry) bool {
		return e.Index == 1
	}) {
		t.Fatalf("committed entry 1 not delivered to the state machine: %d entries",
			len(update.CommittedEntries))
	}
	if err := p.Commit(update); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
		t.Fatalf("voters %v after applying committed entries, want [1 2 3 4]: "+
			"a committed entry at or below the fold changed the membership", got)
	}
	if p.configFoldedThrough < foldedBefore {
		t.Fatalf("configFoldedThrough moved backward: %d, was %d",
			p.configFoldedThrough, foldedBefore)
	}
}

func TestStaleConfigRecovery_StaleCommitIndexCommitBeforeVotes(t *testing.T) {
	quietLogs(t)
	p := restartedPeerWithStaleCommit(t)

	if targets := tickToCampaign(t, p); !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("solicited %v, want [2 3 4]", targets)
	}
	applyCommittedBeforeVotes(t, p)
	assertNoMinorityLeader(t, p, 3)
	if targets := nextCampaignTargets(t, p); !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("second campaign solicited %v, want [2 3 4]", targets)
	}
}

func TestStaleConfigRecovery_StaleCommitIndexTimeoutNowCommitBeforeVotes(t *testing.T) {
	quietLogs(t)
	p := restartedPeerWithStaleCommit(t)

	if targets := timeoutNowTargets(t, p, 2); !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("TimeoutNow solicited %v, want [2 3 4]", targets)
	}
	applyCommittedBeforeVotes(t, p)
	assertNoMinorityLeader(t, p, 3)
	if targets := nextCampaignTargets(t, p); !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("second campaign solicited %v, want [2 3 4]", targets)
	}
}
