package raft

import (
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// leaderPeerOfVoters returns replica 1 as the settled leader of a shard of
// n voters (replicas 1..n), with its no-op committed and applied. The votes
// and acknowledgements come from replicas 2..active, where active is the
// smallest number of replicas that forms a quorum together with replica 1.
func leaderPeerOfVoters(t *testing.T, n int) *Peer {
	t.Helper()
	return leaderPeerOf(t, n, 0)
}

// leaderPeerOf is leaderPeerOfVoters for a shard that also holds witnesses
// (replicas n+1..n+witnesses), which never answer. The quorum counts them.
func leaderPeerOf(t *testing.T, voters, witnesses int) *Peer {
	t.Helper()
	cfg := testConfig()
	cfg.PreVote = config.BoolPtr(false)
	ms := proto.Membership{Addresses: map[uint64]string{}}
	for id := uint64(1); id <= uint64(voters); id++ {
		ms.Addresses[id] = fmt.Sprintf("addr%d", id)
	}
	if witnesses > 0 {
		ms.Witnesses = map[uint64]string{}
		for id := uint64(voters + 1); id <= uint64(voters+witnesses); id++ {
			ms.Witnesses[id] = fmt.Sprintf("addr%d", id)
		}
	}
	n := voters + witnesses
	p := newTestPeer(t, cfg, proto.State{}, ms)
	for range 30 {
		p.Tick()
	}
	active := uint64(n/2 + 1)
	if active > uint64(voters) {
		t.Fatalf("precondition: %d voters cannot form a quorum of %d replicas", voters, n)
	}
	for id := uint64(2); id <= active; id++ {
		mustHandle(t, p, proto.Message{Type: proto.RequestVoteResp, From: id, Term: p.r.term})
	}
	if !p.IsLeader() {
		t.Fatalf("precondition: replica 1 did not become leader of %d replicas", n)
	}
	for id := uint64(2); id <= active; id++ {
		mustHandle(t, p, proto.Message{
			Type:     proto.ReplicateResp,
			From:     id,
			Term:     p.r.term,
			LogIndex: p.r.log.lastIndex(),
		})
	}
	runUpdateCycles(t, p)
	if p.r.log.committed != p.r.log.lastIndex() {
		t.Fatalf("precondition: no-op not committed: committed=%d last=%d",
			p.r.log.committed, p.r.log.lastIndex())
	}
	return p
}

// proposeRemovalThenEntry proposes the removal of replica remove and then one
// command, and persists both on the leader with one update cycle. It returns
// the removal's index; the command is at the next index.
func proposeRemovalThenEntry(t *testing.T, p *Peer, remove uint64) uint64 {
	t.Helper()
	if err := p.ProposeConfigChange(proto.ConfigChange{
		Type:      proto.RemoveNode,
		ReplicaID: remove,
	}); err != nil {
		t.Fatalf("removal proposal: %v", err)
	}
	removal := p.r.log.lastIndex()
	if _, err := p.Propose([]proto.Entry{{Cmd: []byte("after-removal")}}); err != nil {
		t.Fatalf("proposal: %v", err)
	}
	if p.r.log.lastIndex() != removal+1 {
		t.Fatalf("precondition: proposal at %d, want %d", p.r.log.lastIndex(), removal+1)
	}
	update, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if len(update.EntriesToSave) == 0 || len(update.CommittedEntries) != 0 {
		t.Fatalf("precondition: first update must save and commit nothing: save=%d committed=%d",
			len(update.EntriesToSave), len(update.CommittedEntries))
	}
	mustCommit(t, p, update)
	if p.r.log.inmem.savedTo != removal+1 {
		t.Fatalf("precondition: leader durable to %d, want %d", p.r.log.inmem.savedTo, removal+1)
	}
	if p.r.log.committed >= removal {
		t.Fatalf("precondition: removal committed before any acknowledgement (committed=%d)", p.r.log.committed)
	}
	return removal
}

// commitRemovalWithNothingToSave runs the update that carries the committed
// removal, which saves nothing, and checks that its Commit alone commits the
// command the new configuration's majority already holds.
func commitRemovalWithNothingToSave(t *testing.T, p *Peer, removal, removed uint64) {
	t.Helper()
	if p.r.log.committed != removal {
		t.Fatalf("precondition: committed=%d, want the removal at %d", p.r.log.committed, removal)
	}
	update, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if len(update.EntriesToSave) != 0 {
		t.Fatalf("precondition: the removal's update saves %d entries, want none", len(update.EntriesToSave))
	}
	if n := len(update.CommittedEntries); n == 0 || update.CommittedEntries[n-1].Index != removal {
		t.Fatalf("precondition: the update must carry the committed removal at %d", removal)
	}
	mustCommit(t, p, update)
	if _, ok := p.r.remotes[removed]; ok {
		t.Fatalf("precondition: replica %d still a remote after its removal applied", removed)
	}
	if !p.IsLeader() {
		t.Fatal("precondition: the leader stepped down")
	}
	if p.r.log.committed != removal+1 {
		t.Fatalf("after the removal applied, committed=%d; want %d: a majority of the new "+
			"configuration holds the command, so it must commit without a further proposal",
			p.r.log.committed, removal+1)
	}
}

func TestCommitAfterRemoval_TwoVoters(t *testing.T) {
	p := leaderPeerOfVoters(t, 2)
	removal := proposeRemovalThenEntry(t, p, 2)
	// Replica 2 acknowledges only the removal.
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 2, Term: p.r.term, LogIndex: removal})
	commitRemovalWithNothingToSave(t, p, removal, 2)
}

func TestCommitAfterRemoval_FourVotersOneSilent(t *testing.T) {
	p := leaderPeerOfVoters(t, 4)
	// Replica 4 never answers and is the one removed.
	removal := proposeRemovalThenEntry(t, p, 4)
	// Replica 2 holds both entries, replica 3 only the removal: of the four
	// voters only three hold the removal and two the command, so the
	// command cannot commit until the removal applies.
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 2, Term: p.r.term, LogIndex: removal + 1})
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 3, Term: p.r.term, LogIndex: removal})
	commitRemovalWithNothingToSave(t, p, removal, 4)
}

// TestCommitAfterRemoval_WitnessRemoved: a silent witness counts toward the
// quorum, so removing it makes an entry committable that the remaining
// members' majority already holds.
func TestCommitAfterRemoval_WitnessRemoved(t *testing.T) {
	p := leaderPeerOf(t, 3, 1)
	// Replica 4 is the witness. Replica 2 holds both entries, replica 3 only
	// the removal: three of four members hold the removal, two the command.
	removal := proposeRemovalThenEntry(t, p, 4)
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 2, Term: p.r.term, LogIndex: removal + 1})
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 3, Term: p.r.term, LogIndex: removal})
	if p.r.log.committed != removal {
		t.Fatalf("precondition: committed=%d, want the removal at %d", p.r.log.committed, removal)
	}
	commitRemovalWithNothingToSave(t, p, removal, 4)
	if _, ok := p.r.witnesses[4]; ok {
		t.Fatal("the witness is still tracked after its removal applied")
	}
}

// TestCommitAfterRemoval_PiggybackCommit: the committed removal reaches the
// state machine through the commit worker's piggyback update, which saves no
// entries, and that update's Commit commits the command too.
func TestCommitAfterRemoval_PiggybackCommit(t *testing.T) {
	p := leaderPeerOfVoters(t, 2)
	removal := proposeRemovalThenEntry(t, p, 2)
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 2, Term: p.r.term, LogIndex: removal})
	if p.r.log.committed != removal {
		t.Fatalf("precondition: committed=%d, want the removal at %d", p.r.log.committed, removal)
	}
	update, err := p.GetPiggybackUpdate(0)
	if err != nil {
		t.Fatalf("GetPiggybackUpdate: %v", err)
	}
	if n := len(update.CommittedEntries); n == 0 || update.CommittedEntries[n-1].Index != removal {
		t.Fatalf("precondition: the piggyback update must carry the committed removal at %d", removal)
	}
	mustCommit(t, p, update)
	if !p.IsLeader() {
		t.Fatal("precondition: the leader stepped down")
	}
	if p.r.log.committed != removal+1 {
		t.Fatalf("after the piggybacked removal applied, committed=%d; want %d",
			p.r.log.committed, removal+1)
	}
}

// TestCommitAfterRemoval_LeaderRemovedWithLaterEntries: a leader whose own
// removal applies in a batch that also commits later entries steps down in
// that Commit, and then neither commits nor broadcasts, although the new
// configuration's majority holds an entry the old one did not commit.
func TestCommitAfterRemoval_LeaderRemovedWithLaterEntries(t *testing.T) {
	p := leaderPeerOfVoters(t, 2)
	removal := proposeRemovalThenEntry(t, p, 1)
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 2, Term: p.r.term, LogIndex: removal + 1})
	if p.r.log.committed != removal+1 {
		t.Fatalf("precondition: committed=%d, want %d", p.r.log.committed, removal+1)
	}
	if _, err := p.Propose([]proto.Entry{{Cmd: []byte("later")}}); err != nil {
		t.Fatalf("proposal: %v", err)
	}
	later := p.r.log.lastIndex()
	// Replica 2 holds the later entry; the leader has not saved it, so the
	// old configuration cannot commit it, while replica 2 alone is a
	// majority of the new one.
	mustHandle(t, p, proto.Message{Type: proto.ReplicateResp, From: 2, Term: p.r.term, LogIndex: later})
	if p.r.log.committed != removal+1 {
		t.Fatalf("precondition: committed=%d before the leader saved %d, want %d",
			p.r.log.committed, later, removal+1)
	}
	update, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	n := len(update.CommittedEntries)
	if n < 2 || update.CommittedEntries[n-2].Index != removal || update.CommittedEntries[n-1].Index != removal+1 {
		t.Fatalf("precondition: the update must commit the removal and the entry after it")
	}
	if len(update.EntriesToSave) == 0 || update.EntriesToSave[len(update.EntriesToSave)-1].Index != later {
		t.Fatalf("precondition: the update must save the later entry %d", later)
	}
	p.r.drainMessages()
	mustCommit(t, p, update)
	if p.IsLeader() {
		t.Fatal("the leader is still leader after its own removal applied")
	}
	if p.r.log.committed != removal+1 {
		t.Fatalf("the removed leader committed to %d after stepping down, want %d",
			p.r.log.committed, removal+1)
	}
	for _, m := range p.r.msgs {
		if m.Type == proto.Replicate || m.Type == proto.Heartbeat {
			t.Fatalf("the removed leader sent %v to %d after stepping down", m.Type, m.To)
		}
	}
}
