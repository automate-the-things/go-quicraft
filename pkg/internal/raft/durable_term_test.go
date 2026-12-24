// SPDX-License-Identifier: Apache-2.0

package raft

import (
	"bytes"
	"slices"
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

// TestDurableTerm_WithholdCombinesBothHolds: the piggyback split withholds
// every ordered message while entries are unsaved and every Replicate while
// the term is not durable, each rule on its own and both together, and puts
// what it withholds back in emission order.
func TestDurableTerm_WithholdCombinesBothHolds(t *testing.T) {
	batch := []proto.Message{
		{Type: proto.Heartbeat, To: 2},
		{Type: proto.Replicate, To: 2, LogIndex: 1},
		{Type: proto.ReplicateResp, To: 3},
		{Type: proto.Replicate, To: 3, LogIndex: 2},
		{Type: proto.RequestVoteResp, To: 3},
	}
	types := func(msgs []proto.Message) []uint64 {
		var out []uint64
		for _, m := range msgs {
			out = append(out, m.Type)
		}
		return out
	}
	for _, tc := range []struct {
		name                       string
		holdOrdered, holdReplicate bool
		sent, held                 []uint64
	}{
		{"neither", false, false,
			[]uint64{proto.Heartbeat, proto.Replicate, proto.ReplicateResp, proto.Replicate, proto.RequestVoteResp}, nil},
		{"ordered", true, false,
			[]uint64{proto.Heartbeat, proto.Replicate, proto.Replicate}, []uint64{proto.ReplicateResp, proto.RequestVoteResp}},
		{"replicate", false, true,
			[]uint64{proto.Heartbeat, proto.ReplicateResp, proto.RequestVoteResp}, []uint64{proto.Replicate, proto.Replicate}},
		{"both", true, true,
			[]uint64{proto.Heartbeat}, []uint64{proto.Replicate, proto.ReplicateResp, proto.Replicate, proto.RequestVoteResp}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := durableTermPeer(t, 1, false, threeNodeMembership(), proto.State{Term: 1})
			p.r.drainMessages()
			msgs := append([]proto.Message(nil), batch...)
			sent := p.r.withholdOrderedMessages(msgs, tc.holdOrdered, tc.holdReplicate)
			if got := types(sent); !slices.Equal(got, tc.sent) {
				t.Fatalf("sent %v, want %v", got, tc.sent)
			}
			if got := types(p.r.msgs); !slices.Equal(got, tc.held) {
				t.Fatalf("held %v, want %v", got, tc.held)
			}
		})
	}
}

// TestDurableTerm_RefusedSaveKeepsReplicateHeld: a save of the election
// update that is refused (the engine requeues its ordered messages and
// invalidates the persisted state, as a seal hold does) leaves the term
// undurable, so no drain releases the requeued Replicate; the next update
// saves the term and carries it, once, as ordered.
func TestDurableTerm_RefusedSaveKeepsReplicateHeld(t *testing.T) {
	p := durableTermPeer(t, 1, false, soleVoterWithObserver(), proto.State{Term: 1})
	electSingleNodeLeader(t, p)
	term := p.r.term
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	var ordered []proto.Message
	for i := range u.Messages {
		if !p.FreeOrder(&u.Messages[i]) {
			ordered = append(ordered, u.Messages[i])
		}
	}
	want := len(replicatesIn(ordered))
	if want == 0 {
		t.Fatal("fixture: the election update must carry an ordered Replicate")
	}
	// The save is refused: nothing is committed.
	p.InvalidatePersistedState()
	p.RequeueMessages(ordered)

	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 0 {
		t.Fatalf("drain after the refused save released %d Replicate of unsaved term %d", len(got), term)
	}
	u2, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate after the refused save: %v", err)
	}
	if u2.State.Term != term {
		t.Fatalf("retried update saves term %d, want %d", u2.State.Term, term)
	}
	again := replicatesIn(u2.Messages)
	if len(again) != want {
		t.Fatalf("retried update carries %d Replicate, want the %d held ones", len(again), want)
	}
	for i := range again {
		if p.FreeOrder(&again[i]) {
			t.Fatalf("Replicate %+v of unsaved term %d is free-order", again[i], term)
		}
	}
	mustCommit(t, p, u2)
	for i := range again {
		if !p.FreeOrder(&again[i]) {
			t.Fatalf("Replicate of durable term %d still ordered after the retried save", term)
		}
	}
}

// TestDurableTerm_HigherTermBeforeCommitKeepsOldReplicateHeld: a sole voter's
// election update is in flight when a step makes a Replicate of that term and
// a message of a higher term then arrives. The Replicate stays held through
// every drain until the higher term is saved: saving the election update
// alone is not enough, because the current term is the higher one.
func TestDurableTerm_HigherTermBeforeCommitKeepsOldReplicateHeld(t *testing.T) {
	p := durableTermPeer(t, 1, false, soleVoterWithObserver(), proto.State{Term: 1})
	electSingleNodeLeader(t, p)
	term := p.r.term
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if u.State.Term != term {
		t.Fatalf("election update saves term %d, want %d", u.State.Term, term)
	}
	// The observer's HeartbeatResp resumes the unanswered probe: a Replicate
	// of the unsaved term waits in raft.
	mustHandle(t, p, proto.Message{Type: proto.HeartbeatResp, From: 2, To: 1, Term: term, Origin: proto.OriginRemote})
	if len(replicatesIn(p.r.msgs)) == 0 {
		t.Fatal("the HeartbeatResp made no Replicate")
	}
	mustHandle(t, p, proto.Message{Type: proto.Heartbeat, From: 2, To: 1, Term: term + 1, Origin: proto.OriginRemote})
	if p.r.term != term+1 {
		t.Fatalf("term after the higher-term message = %d, want %d", p.r.term, term+1)
	}
	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 0 {
		t.Fatalf("drain released %d Replicate before any save", len(got))
	}
	mustCommit(t, p, u)
	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 0 {
		t.Fatalf("drain released %d Replicate with term %d saved but term %d not", len(got), term, term+1)
	}
	u2, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if u2.State.Term != term+1 {
		t.Fatalf("second update saves term %d, want %d", u2.State.Term, term+1)
	}
	if len(replicatesIn(u2.Messages)) == 0 {
		t.Fatal("the second update carries no Replicate: the loop below checks nothing")
	}
	for i := range u2.Messages {
		if u2.Messages[i].Type == proto.Replicate && p.FreeOrder(&u2.Messages[i]) {
			t.Fatalf("Replicate %+v is free-order before term %d is saved", u2.Messages[i], term+1)
		}
	}
	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 0 {
		t.Fatalf("drain released %d Replicate while term %d is being saved", len(got), term+1)
	}
	mustCommit(t, p, u2)
	if !p.termDurable() {
		t.Fatalf("term %d not durable after its save", term+1)
	}
}

// While a sole voter's new term is being saved, every Replicate it makes is
// held. The observer's heartbeat replies go on arriving meanwhile; each must
// not queue another copy of the probe that has not left yet.
func TestDurableTerm_HeartbeatRespsQueueOneProbe(t *testing.T) {
	p := durableTermPeer(t, 1, false, soleVoterWithObserver(), proto.State{Term: 1})
	electSingleNodeLeader(t, p)
	term := p.r.term
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if u.State.Term != term {
		t.Fatalf("election update saves term %d, want %d", u.State.Term, term)
	}
	resp := proto.Message{Type: proto.HeartbeatResp, From: 2, To: 1, Term: term, Origin: proto.OriginRemote}
	for i := 0; i < 50; i++ {
		mustHandle(t, p, resp)
		if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 0 {
			t.Fatalf("HeartbeatResp %d: drain released %d Replicate of unsaved term %d", i, len(got), term)
		}
	}
	if got := len(replicatesIn(p.r.msgs)); got != 1 {
		t.Fatalf("after 50 HeartbeatResp %d Replicate wait in the buffer, want 1", got)
	}
	mustCommit(t, p, u)
	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 1 || got[0].To != 2 {
		t.Fatalf("drain after the save released %+v, want one Replicate to 2", got)
	}
	// The probe has left: the next HeartbeatResp repeats it, in case it was lost.
	mustHandle(t, p, resp)
	if got := replicatesIn(p.DrainFreeOrderMessages()); len(got) != 1 || got[0].To != 2 {
		t.Fatalf("drain after a HeartbeatResp released %+v, want one Replicate to 2", got)
	}
}
