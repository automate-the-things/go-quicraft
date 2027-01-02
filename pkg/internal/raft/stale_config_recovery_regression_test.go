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
	"strconv"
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
	if p.configStaleThrough() != 0 {
		t.Fatalf("fixture: startup watermark %d, want resolved", p.configStaleThrough())
	}

	// The replica voted for 3, the leader whose entries it now receives.
	votedForLeader(p.r, 1, 3)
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
	// The proven change at 4 lives in the campaign view until the commit index
	// reaches it, so the voting maps hold it and GetMembership does not yet.
	if got := votingIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
		t.Fatalf("voting set %v after applying committed entries, want [1 2 3 4]: "+
			"a committed entry at or below the fold changed the voting maps", got)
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

// ---------------------------------------------------------------------------
// #1478 slice 2: the membership is a fold over a gapless prefix of the
// committed log, and changes the log only proves committed count for a
// campaign only
// ---------------------------------------------------------------------------

// foldLogPeer builds replica 1 recovered from the bootstrap base {1, 2, 3},
// with log entries 1 to last and the given commit index. Index 1 is the
// bootstrap entry, ccs names the config change an index carries, and every
// other index is a plain entry.
func foldLogPeer(t *testing.T, last, commit uint64,
	ccs map[uint64]proto.ConfigChange) (*Peer, *rangeFailingLogReader) {
	t.Helper()
	base := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: base})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	entries := []proto.Entry{bootstrap}
	for i := uint64(2); i <= last; i++ {
		e := proto.Entry{Index: i, Term: 1, Type: proto.EntryNormal, Cmd: []byte("x")}
		if cc, ok := ccs[i]; ok {
			e.Type = proto.EntryConfigChange
			e.Cmd = marshalConfigChange(t, cc)
		}
		entries = append(entries, e)
	}
	lr := &rangeFailingLogReader{
		testLogReader: newTestLogReader(entries, proto.State{Term: 1, Commit: commit}),
	}
	lr.membership = proto.Membership{Addresses: maps(base)}
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	return p, lr
}

// votingIDs returns the replicas raft's voting maps hold, self included.
func votingIDs(p *Peer) []uint64 {
	ids := []uint64{p.replicaID}
	for id := range p.r.remotes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// TestFold_CommitBatchNeverSkipsAGap pins that a commit batch above a window
// the fold could not read leaves the window unfolded: no campaign runs on the
// membership below it, and once the window reads the campaign asks the voters
// it adds.
func TestFold_CommitBatchNeverSkipsAGap(t *testing.T) {
	quietLogs(t)
	p, lr := foldLogPeer(t, 10, 10, map[uint64]proto.ConfigChange{
		2: recoveryGrowthChanges[0], 3: recoveryGrowthChanges[1],
	})
	lr.failing = true
	if _, err := p.SetProcessedIndex(5); err != nil {
		t.Fatalf("SetProcessedIndex(5): %v; an unread window is no error", err)
	}
	if !p.UnfoldedConfig().Recorded() {
		t.Fatal("SetProcessedIndex did not record the unread window")
	}
	if err := p.Commit(proto.Update{CommittedEntries: lr.entries[5:10]}); err != nil {
		t.Fatalf("Commit(6..10): %v", err)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("membership %v after a batch above an unread window, want [1 2 3]", got)
	}
	if targets := tickToCampaign(t, p); len(targets) != 0 {
		t.Fatalf("campaigned over an unread committed window: solicited %v", targets)
	}
	lr.failing = false
	if targets := nextCampaignTargets(t, p); !slices.Equal(targets, []uint64{2, 3, 4, 5}) {
		t.Fatalf("solicited %v once the window reads, want [2 3 4 5]", targets)
	}
}

// TestFold_BootstrapEntryFoldedOnce pins that the bootstrap entry, folded
// before a campaign, does not replace the membership again when the apply path
// delivers it.
func TestFold_BootstrapEntryFoldedOnce(t *testing.T) {
	quietLogs(t)
	p, lr := foldLogPeer(t, 2, 2, map[uint64]proto.ConfigChange{2: recoveryGrowthChanges[0]})
	if targets := tickToCampaign(t, p); !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("solicited %v, want [2 3 4]", targets)
	}
	for i := range 2 {
		if err := p.Commit(proto.Update{CommittedEntries: lr.entries[i : i+1]}); err != nil {
			t.Fatalf("Commit(%d): %v", i+1, err)
		}
		if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
			t.Fatalf("voters %v after the apply path delivered entry %d, want [1 2 3 4]",
				got, i+1)
		}
	}
}

// TestCampaignView_ReplacedTailLeavesNoTrace pins that a change the log only
// proves committed counts for the campaign and nowhere else: the commit index
// and the membership do not move, and once another leader replaces the tail
// the voting maps and the membership hold only what the log now holds.
//
// Within one configuration history no leader can replace the change at 4: the
// change at 6 proves it committed, and a committed entry is never overwritten.
// The history that does replace it is the quorum-loss runbook. The survivors
// import a snapshot at index 3 with a new membership; the import removes the
// log only up to the imported index, and the exporting survivor, replica 1
// here, imports nothing because its own index is refused. It keeps its old
// tail, in which the change at 6 proves the change at 4 committed by the OLD
// voters. The new voters elect leader 2 without that tail, and it replicates
// its own entry 4. That is the state this test drives.
func TestCampaignView_ReplacedTailLeavesNoTrace(t *testing.T) {
	quietLogs(t)
	// Replica 1 after the import: its log 1-6, commit index 3, the old tail
	// above it unchanged.
	p, _ := foldLogPeer(t, 6, 3, map[uint64]proto.ConfigChange{
		4: recoveryGrowthChanges[0],
		6: recoveryGrowthChanges[1],
	})
	if _, err := p.SetProcessedIndex(3); err != nil {
		t.Fatalf("SetProcessedIndex(3): %v", err)
	}
	if targets := tickToCampaign(t, p); !slices.Equal(targets, []uint64{2, 3, 4}) {
		t.Fatalf("solicited %v, want [2 3 4]: the change at 4 is proven by the one at 6", targets)
	}
	if p.r.log.committed != 3 {
		t.Fatalf("commit index %d after the campaign, want 3", p.r.log.committed)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("membership %v after the campaign, want [1 2 3]: a proven change "+
			"reached the membership", got)
	}
	if got := votingIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 4}) {
		t.Fatalf("fixture: voting maps %v during the campaign, want [1 2 3 4]", got)
	}

	// Leader 2 of the new voters replicates its own entry 4 over the old tail.
	term := p.r.term + 1
	err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: term,
		LogIndex: 3, LogTerm: 1, Commit: 3, Origin: proto.OriginRemote,
		Entries: []proto.Entry{{Index: 4, Term: term, Type: proto.EntryNormal}},
	})
	if err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
	if p.r.log.lastIndex() != 4 {
		t.Fatalf("fixture: last index %d after the replacing append, want 4", p.r.log.lastIndex())
	}
	if got := votingIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("voting maps %v after the tail was replaced, want [1 2 3]", got)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("membership %v after the tail was replaced, want [1 2 3]", got)
	}
	for _, m := range p.DrainMessages() {
		if m.LogIndex > p.r.log.lastIndex() {
			t.Fatalf("%v to %d names index %d, above the last index %d",
				m.Type, m.To, m.LogIndex, p.r.log.lastIndex())
		}
	}

	// Leader 2 commits its entry 4: the fold reaches it, and nothing of the
	// old tail reaches the membership or the voting maps.
	commitAll := func() {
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
	}
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: term,
		LogIndex: 4, LogTerm: term, Commit: 4, Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Replicate commit 4): %v", err)
	}
	commitAll()
	if p.configFoldedThrough != 4 {
		t.Fatalf("fold marker %d after the new entry 4 committed, want 4", p.configFoldedThrough)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("membership %v after the new entry 4 committed, want [1 2 3]", got)
	}
	if got := votingIDs(p); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("voting maps %v after the new entry 4 committed, want [1 2 3]", got)
	}

	// Leader 2 then adds voter 6 at index 6, where the old tail held the change
	// that proved its change at 4, and commits it. The fold applies it, and
	// nothing of the old tail: neither replica 4 nor replica 5 appears anywhere.
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, From: 2, To: 1, ShardID: 1, Term: term,
		LogIndex: 4, LogTerm: term, Commit: 6, Origin: proto.OriginRemote,
		Entries: []proto.Entry{
			{Index: 5, Term: term, Type: proto.EntryNormal},
			{Index: 6, Term: term, Type: proto.EntryConfigChange,
				Cmd: marshalConfigChange(t, proto.ConfigChange{
					Type: proto.AddNode, ReplicaID: 6, Address: "a6",
				})},
		},
	}); err != nil {
		t.Fatalf("Handle(Replicate 5-6, commit 6): %v", err)
	}
	commitAll()
	if p.configFoldedThrough != 6 {
		t.Fatalf("fold marker %d after the new entry 6 committed, want 6", p.configFoldedThrough)
	}
	if got := voterIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 6}) {
		t.Fatalf("membership %v after the new entry 6 committed, want [1 2 3 6]", got)
	}
	// The voting maps before another election, and the replicas that
	// election asks.
	if got := votingIDs(p); !slices.Equal(got, []uint64{1, 2, 3, 6}) {
		t.Fatalf("voting maps %v after the new entry 6 committed, want [1 2 3 6]", got)
	}
	if targets := tickToCampaign(t, p); !slices.Equal(targets, []uint64{2, 3, 6}) {
		t.Fatalf("solicited %v in the next election, want [2 3 6]", targets)
	}
}

// TestCampaignView_KeptUntilCommitReachesIt pins that a batch committing
// during the election, below the last change the campaign counted, changes
// neither the voting maps nor the replicas asked.
func TestCampaignView_KeptUntilCommitReachesIt(t *testing.T) {
	quietLogs(t)
	p, lr := foldLogPeer(t, 6, 1, map[uint64]proto.ConfigChange{
		2: recoveryGrowthChanges[0],
		4: recoveryGrowthChanges[1],
		6: {Type: proto.AddNode, ReplicaID: 6, Address: "a6"},
	})
	if _, err := p.SetProcessedIndex(1); err != nil {
		t.Fatalf("SetProcessedIndex(1): %v", err)
	}
	want := []uint64{2, 3, 4, 5}
	if targets := tickToCampaign(t, p); !slices.Equal(targets, want) {
		t.Fatalf("solicited %v, want %v", targets, want)
	}
	voting := votingIDs(p)
	p.r.log.commitTo(3)
	if err := p.Commit(proto.Update{CommittedEntries: lr.entries[1:3]}); err != nil {
		t.Fatalf("Commit(2..3): %v", err)
	}
	if got := votingIDs(p); !slices.Equal(got, voting) {
		t.Fatalf("voting maps %v after a batch below the counted changes, want %v", got, voting)
	}
	if targets := nextCampaignTargets(t, p); !slices.Equal(targets, want) {
		t.Fatalf("solicited %v after a batch below the counted changes, want %v", targets, want)
	}
}

// TestFoldFault_NoCampaignAtTheNextTimeout pins that a configuration fault
// found before a campaign stays: no campaign at this timeout or the next, and
// the fault reaches the engine through GetUpdate without a commit.
func TestFoldFault_NoCampaignAtTheNextTimeout(t *testing.T) {
	quietLogs(t)
	base := make(map[uint64]string, maxVotingMembers)
	for id := uint64(1); id <= uint64(maxVotingMembers); id++ {
		base[id] = "a" + strconv.FormatUint(id, 10)
	}
	over := []proto.ConfigChange{{
		Type: proto.AddNode, ReplicaID: uint64(maxVotingMembers) + 1, Address: "a65",
	}}
	p := staleRestartPeer(t, 1, base, over)
	for i := range 2 {
		if targets := tickToCampaign(t, p); len(targets) != 0 {
			t.Fatalf("timeout %d campaigned after a configuration fault: solicited %d replicas",
				i+1, len(targets))
		}
	}
	if !p.HasUpdate(0) {
		t.Fatal("HasUpdate false with a configuration fault stored")
	}
	if _, err := p.GetUpdate(true, 0); !errors.Is(err, ErrTooManyVotingMembers) {
		t.Fatalf("GetUpdate = %v, want ErrTooManyVotingMembers", err)
	}
}
