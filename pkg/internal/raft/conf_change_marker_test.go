package raft

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// conflictFixture appends entries 1..20 at term 1 through the follower path,
// with a config change at each index in ccAt, then lets a term-2 leader
// overwrite the tail from index 10.
func conflictFixture(t *testing.T, ccAt ...uint64) *raft {
	t.Helper()
	r := newTestRaft(1)
	isCC := make(map[uint64]bool, len(ccAt))
	for _, i := range ccAt {
		isCC[i] = true
	}
	ents := make([]proto.Entry, 0, 20)
	for i := uint64(1); i <= 20; i++ {
		e := proto.Entry{Index: i, Term: 1}
		if isCC[i] {
			e.Type = proto.EntryConfigChange
		}
		ents = append(ents, e)
	}
	if _, ok, _, err := r.log.tryAppend(0, 0, ents); !ok || err != nil {
		t.Fatalf("fixture: initial append ok=%v err=%v", ok, err)
	}
	r.term = 2
	last, ok, truncated, err := r.log.tryAppend(9, 1, []proto.Entry{{Index: 10, Term: 2}})
	if !ok || err != nil || !truncated || last != 10 {
		t.Fatalf("fixture: overwrite last=%d ok=%v truncated=%v err=%v", last, ok, truncated, err)
	}
	if r.log.lastIndex() != 10 {
		t.Fatalf("fixture: lastIndex = %d after overwrite, want 10", r.log.lastIndex())
	}
	return r
}

func addNodeProposal(t *testing.T) proto.Message {
	t.Helper()
	cc := proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: "a4"}
	return proto.Message{
		Type:   proto.Propose,
		Origin: proto.OriginLocal,
		Entries: []proto.Entry{{
			Type: proto.EntryConfigChange,
			Cmd:  marshalConfigChange(t, cc),
		}},
	}
}

// The pending membership-change marker follows a replaced log tail: a config
// change that was overwritten by a newer leader must not keep the gate shut
// once everything still in the log has been applied.
func TestConfChangeMarker_FollowsReplacedTail(t *testing.T) {
	r := conflictFixture(t, 20)
	r.log.commitTo(10)
	r.log.appliedTo(10)
	if r.hasConfigChangeToApply() {
		t.Fatalf("the gate stayed shut at index %d over a log that ends at %d "+
			"with everything applied: the config change it described was overwritten",
			r.log.confChangeIndex, r.log.lastIndex())
	}

	r.becomeCandidate()
	r.becomeLeader()
	if err := r.step(addNodeProposal(t)); err != nil {
		t.Fatalf("membership change rejected after the overwritten tail: %v", err)
	}
}

// A config change below the conflict point is still in the log; until it is
// applied the gate must stay shut.
func TestConfChangeMarker_KeepsUnappliedChangeBelowConflict(t *testing.T) {
	r := conflictFixture(t, 8, 20)
	r.log.commitTo(10)
	r.log.appliedTo(7)
	if !r.hasConfigChangeToApply() {
		t.Fatalf("the gate opened with the config change at 8 unapplied "+
			"(confChangeIndex=%d processed=%d)", r.log.confChangeIndex, r.log.processed)
	}

	r.becomeCandidate()
	r.becomeLeader()
	if err := r.step(addNodeProposal(t)); !errors.Is(err, ErrPendingConfigChange) {
		t.Fatalf("membership change accepted over an unapplied config change: %v", err)
	}
}
