// SPDX-License-Identifier: Apache-2.0

package raft

import (
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// Tests for the durable-term rule: a leader sends no Replicate of a term that
// is not yet on stable storage. A sole voter wins inside the step that raised
// its term, so its first Replicate messages exist before that term is saved.

// soleVoterWithObserver is replica 1, the only voter, beside observer 2.
func soleVoterWithObserver() proto.Membership {
	return proto.Membership{
		Addresses: map[uint64]string{1: "a1"},
		Observers: map[uint64]string{2: "a2"},
	}
}

// durableTermPeer builds replica id of ms from a fresh store holding only
// state, which is what a restart from that state sees.
func durableTermPeer(t *testing.T, id uint64, observer bool, ms proto.Membership, state proto.State) *Peer {
	t.Helper()
	cfg := testConfigWithID(1, id)
	cfg.IsObserver = observer
	return newTestPeer(t, cfg, state, ms)
}

// simDisk is what a replica has saved: the payload at each log index.
type simDisk map[uint64][]byte

// save records u's entries the way a log store does: an append at index i
// replaces everything from i on.
func (d simDisk) save(u proto.Update) {
	if len(u.EntriesToSave) == 0 {
		return
	}
	first := u.EntriesToSave[0].Index
	for i := range d {
		if i >= first {
			delete(d, i)
		}
	}
	for _, e := range u.EntriesToSave {
		d[e.Index] = e.Cmd
	}
}

// settle runs p's update cycles to the end, saving each update to d before
// committing it, and returns every message the cycles produced.
func settle(t *testing.T, p *Peer, d simDisk) []proto.Message {
	t.Helper()
	var out []proto.Message
	for range 50 {
		if !p.HasUpdate(0) {
			return out
		}
		u, err := p.GetUpdate(true, 0)
		if err != nil {
			t.Fatalf("GetUpdate: %v", err)
		}
		d.save(u)
		out = append(out, u.Messages...)
		mustCommit(t, p, u)
	}
	t.Fatal("update cycles did not settle within 50 rounds")
	return nil
}

// deliverTo steps on p every message of msgs addressed to it, as wire messages.
func deliverTo(t *testing.T, p *Peer, msgs []proto.Message) {
	t.Helper()
	for _, m := range msgs {
		if m.To != p.replicaID {
			continue
		}
		m.Origin = proto.OriginRemote
		mustHandle(t, p, m)
	}
}

func replicatesIn(msgs []proto.Message) []proto.Message {
	var out []proto.Message
	for _, m := range msgs {
		if m.Type == proto.Replicate {
			out = append(out, m)
		}
	}
	return out
}

// releasedBeforeSave is what the engine sends before the election update's
// SaveState returns: the early drains while it is in flight, then the
// free-order half of the update itself.
func releasedBeforeSave(t *testing.T, p *Peer) ([]proto.Message, proto.Update) {
	t.Helper()
	out := append([]proto.Message(nil), p.DrainFreeOrderMessages()...)
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	for i := range u.Messages {
		if p.FreeOrder(&u.Messages[i]) {
			out = append(out, u.Messages[i])
		}
	}
	return out, u
}

func TestDurableTerm_SoleVoterHoldsReplicateUntilTermSaved(t *testing.T) {
	p := durableTermPeer(t, 1, false, soleVoterWithObserver(), proto.State{Term: 1})
	electSingleNodeLeader(t, p)
	term := p.r.term
	if term <= 1 {
		t.Fatalf("term after election = %d, want > 1", term)
	}
	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 0 {
		t.Fatalf("drain released %d Replicate of unsaved term %d", len(got), term)
	}
	if _, err := p.Propose([]proto.Entry{{Cmd: []byte("meanwhile")}}); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 0 {
		t.Fatalf("drain released %d Replicate for a proposal of unsaved term %d", len(got), term)
	}
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if u.State.Term != term {
		t.Fatalf("election update saves term %d, want %d", u.State.Term, term)
	}
	held := replicatesIn(u.Messages)
	if len(held) == 0 {
		t.Fatal("election update carries no Replicate for the observer")
	}
	var last uint64
	for i := range held {
		if p.FreeOrder(&held[i]) {
			t.Fatalf("Replicate %+v of unsaved term %d is free-order", held[i], term)
		}
		if held[i].To != 2 || held[i].LogIndex < last {
			t.Fatalf("held Replicate %d = %+v, want to 2 in log order", i, held[i])
		}
		last = held[i].LogIndex
	}
	mustCommit(t, p, u)

	// The term is durable now: a Replicate is free-order again.
	for i := range held {
		if !p.FreeOrder(&held[i]) {
			t.Fatalf("Replicate of durable term %d still ordered", term)
		}
	}
}

// TestDurableTerm_DroppedElectionSaveLeavesNoDivergentEntry crashes a sole
// voter before its election update reaches stable storage. The restart
// campaigns for the same term again and writes another payload at the same
// index; an observer that had received the first one would hold an entry of
// that term the leader never had, and Log Matching would not repair it.
func TestDurableTerm_DroppedElectionSaveLeavesNoDivergentEntry(t *testing.T) {
	ms := soleVoterWithObserver()
	old := proto.State{Term: 1}
	obs := durableTermPeer(t, 2, true, ms, old)
	obsDisk := simDisk{}

	first := durableTermPeer(t, 1, false, ms, old)
	electSingleNodeLeader(t, first)
	// While the election update is in flight the observer's answer to the
	// probe arrives, and a proposal follows it.
	deliverTo(t, obs, first.DrainFreeOrderMessages())
	deliverTo(t, first, settle(t, obs, obsDisk))
	if _, err := first.Propose([]proto.Entry{{Cmd: []byte("lost")}}); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	early, _ := releasedBeforeSave(t, first)
	deliverTo(t, obs, early)
	settle(t, obs, obsDisk)
	// The save is dropped: first never persists, and the restart reads old.

	leader := durableTermPeer(t, 1, false, ms, old)
	leaderDisk := simDisk{}
	electSingleNodeLeader(t, leader)
	if _, err := leader.Propose([]proto.Entry{{Cmd: []byte("kept")}}); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	for range 20 {
		toObs := append(settle(t, leader, leaderDisk), leader.DrainFreeOrderMessages()...)
		deliverTo(t, obs, toObs)
		toLeader := append(settle(t, obs, obsDisk), obs.DrainFreeOrderMessages()...)
		deliverTo(t, leader, toLeader)
		if len(toObs) == 0 && len(toLeader) == 0 {
			break
		}
	}
	if len(obsDisk) == 0 {
		t.Fatal("observer saved nothing; the exchange did not replicate")
	}
	for i, got := range obsDisk {
		want, ok := leaderDisk[i]
		if !ok {
			t.Fatalf("observer holds index %d (%q) the leader never saved", i, got)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("index %d: observer holds %q, leader %q", i, got, want)
		}
	}
}

// TestDurableTerm_DurableLeaderPipelinesReplicate: a leader of three voters
// saved its term before its RequestVote left, so its Replicate stays
// free-order and leaves before the save of the entries it carries.
func TestDurableTerm_DurableLeaderPipelinesReplicate(t *testing.T) {
	p := durableTermPeer(t, 1, false, threeNodeMembership(), proto.State{Term: 1})
	p.r.becomeCandidate()
	p.r.broadcastVote()
	settle(t, p, simDisk{})
	mustHandle(t, p, proto.Message{
		Type: proto.RequestVoteResp, From: 2, To: 1, Term: p.r.term,
		Origin: proto.OriginRemote,
	})
	if !p.IsLeader() {
		t.Fatal("fixture: replica 1 must lead after a vote from 2")
	}
	if _, err := p.Propose([]proto.Entry{{Cmd: []byte("pipelined")}}); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if len(p.r.log.entriesToSave()) == 0 {
		t.Fatal("fixture: the proposal must still be unsaved")
	}
	free := replicatesIn(p.DrainFreeOrderMessages())
	if len(free) == 0 {
		t.Fatal("a leader with a durable term held its Replicate behind the entry save")
	}
}
