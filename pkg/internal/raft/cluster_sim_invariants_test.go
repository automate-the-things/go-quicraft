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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// ---------------------------------------------------------------------------
// Invariants of the simulated cluster (cluster_sim_test.go)
// ---------------------------------------------------------------------------
//
// The simulation records, after every step, one view per live replica and every
// entry each replica applies. simHistory checks four Raft safety properties
// over that record:
//
//   - election safety: at most one leader per term, across the whole run;
//   - log matching: two logs holding an entry with the same index and term
//     hold the same entries up to and including it;
//   - committed entries are durable: an entry, once some replica reports it
//     committed, is never changed in any replica that reports it committed,
//     and every leader holds it (leader completeness);
//   - state machine safety: every replica applies the same entry at a given
//     index, and applies index after index: the next index it applies is its
//     last applied index plus one.
//
// The checks see only the record, never a Peer, so each is unit-tested below
// on a hand-built history that breaks it.

// Names of the four invariants, as a violation reports them.
const (
	invElectionSafety     = "election safety"
	invLogMatching        = "log matching"
	invCommittedDurable   = "committed entries durable"
	invStateMachineSafety = "state machine safety"
)

// simEntry is the identity of one log entry: everything but its index, which
// is its position.
type simEntry struct {
	Term uint64
	Type uint64
	Cmd  string
}

func simEntryOf(e proto.Entry) simEntry {
	return simEntry{Term: e.Term, Type: e.Type, Cmd: string(e.Cmd)}
}

// simReplicaView is one replica's state after a step: its term, whether it is
// leader, its log (Log[0] is at FirstIndex) and its commit index.
type simReplicaView struct {
	ID         uint64
	Term       uint64
	Leader     bool
	FirstIndex uint64
	Log        []simEntry
	Committed  uint64
}

func (v *simReplicaView) lastIndex() uint64 {
	return v.FirstIndex + uint64(len(v.Log)) - 1
}

func (v *simReplicaView) entryAt(index uint64) (simEntry, bool) {
	if len(v.Log) == 0 || index < v.FirstIndex || index > v.lastIndex() {
		return simEntry{}, false
	}
	return v.Log[index-v.FirstIndex], true
}

// simViolation is a broken invariant.
type simViolation struct {
	Invariant string
	Detail    string
}

func (v *simViolation) Error() string {
	return "invariant violated: " + v.Invariant + ": " + v.Detail
}

func violation(invariant, format string, args ...any) error {
	return &simViolation{Invariant: invariant, Detail: fmt.Sprintf(format, args...)}
}

// simHistory accumulates what a run has shown so far.
type simHistory struct {
	leaders   map[uint64]uint64   // term -> the replica seen leading it
	committed map[uint64]simEntry // index -> the entry committed there
	// committedSeen is, per committed index, the term of the replica that
	// first reported it committed. The entry was committed in that term or an
	// earlier one, so every leader of that term or a later one must hold it.
	committedSeen map[uint64]uint64
	maxCommitted  uint64
	applied       map[uint64]simEntry // index -> the entry applied there
	appliedBy     map[uint64]uint64   // index -> the replica that applied it first
}

func newSimHistory() *simHistory {
	return &simHistory{
		leaders:       make(map[uint64]uint64),
		committed:     make(map[uint64]simEntry),
		committedSeen: make(map[uint64]uint64),
		applied:       make(map[uint64]simEntry),
		appliedBy:     make(map[uint64]uint64),
	}
}

// observe checks the views taken after one step against each other and
// against everything observed before.
func (h *simHistory) observe(views []simReplicaView) error {
	if err := h.checkElectionSafety(views); err != nil {
		return err
	}
	if err := checkLogMatching(views); err != nil {
		return err
	}
	return h.checkCommitted(views)
}

func (h *simHistory) checkElectionSafety(views []simReplicaView) error {
	for i := range views {
		v := &views[i]
		if !v.Leader {
			continue
		}
		if err := h.recordLeader(v.ID, v.Term); err != nil {
			return err
		}
	}
	return nil
}

// recordLeader records that a replica led a term. The simulation calls it the
// moment a replica becomes leader, not only from the views of a step.
func (h *simHistory) recordLeader(id, term uint64) error {
	if prev, ok := h.leaders[term]; ok && prev != id {
		return violation(invElectionSafety, "replicas %d and %d both led term %d", prev, id, term)
	}
	h.leaders[term] = id
	return nil
}

// checkLogMatching compares every pair of logs. For one pair it is enough to
// find the highest index both hold with the same term and require the two
// prefixes up to it to be equal: every lower index with equal terms lies in
// that prefix.
func checkLogMatching(views []simReplicaView) error {
	for i := range views {
		for j := i + 1; j < len(views); j++ {
			if err := matchPair(&views[i], &views[j]); err != nil {
				return err
			}
		}
	}
	return nil
}

func matchPair(a, b *simReplicaView) error {
	if len(a.Log) == 0 || len(b.Log) == 0 {
		return nil
	}
	low := max(a.FirstIndex, b.FirstIndex)
	high := min(a.lastIndex(), b.lastIndex())
	for idx := high; idx >= low && idx > 0; idx-- {
		ea, _ := a.entryAt(idx)
		eb, _ := b.entryAt(idx)
		if ea.Term != eb.Term {
			continue
		}
		for k := low; k <= idx; k++ {
			pa, _ := a.entryAt(k)
			pb, _ := b.entryAt(k)
			if pa != pb {
				return violation(invLogMatching,
					"replicas %d and %d agree on term %d at index %d but differ "+
						"at index %d (%+v vs %+v)", a.ID, b.ID, ea.Term, idx, k, pa, pb)
			}
		}
		return nil
	}
	return nil
}

func (h *simHistory) checkCommitted(views []simReplicaView) error {
	for i := range views {
		v := &views[i]
		through := min(v.Committed, v.lastIndex())
		for idx := v.FirstIndex; idx <= through && len(v.Log) > 0; idx++ {
			e, _ := v.entryAt(idx)
			if rec, ok := h.committed[idx]; ok {
				if rec != e {
					return violation(invCommittedDurable,
						"replica %d holds %+v at committed index %d, committed "+
							"earlier as %+v", v.ID, e, idx, rec)
				}
				continue
			}
			h.committed[idx] = e
			h.committedSeen[idx] = v.Term
			h.maxCommitted = max(h.maxCommitted, idx)
		}
	}
	// Leader completeness: a leader holds every entry committed in its term or
	// an earlier one. A deposed leader that has not yet heard of a later term
	// may lack what that later term committed.
	for i := range views {
		v := &views[i]
		if !v.Leader {
			continue
		}
		for idx := max(v.FirstIndex, 1); idx <= h.maxCommitted; idx++ {
			rec, ok := h.committed[idx]
			if !ok || h.committedSeen[idx] > v.Term {
				continue
			}
			e, held := v.entryAt(idx)
			if !held {
				return violation(invCommittedDurable,
					"leader %d of term %d lost committed index %d (log ends at %d)",
					v.ID, v.Term, idx, v.lastIndex())
			}
			if e != rec {
				return violation(invCommittedDurable,
					"leader %d of term %d holds %+v at committed index %d, "+
						"committed as %+v", v.ID, v.Term, e, idx, rec)
			}
		}
	}
	return nil
}

// checkDurable checks one replica's durable store, whether the replica is up
// or down: it still holds every entry through the highest commit index it ever
// persisted, each equal to what was committed there. The live views alone
// cannot see a store that lost such an entry: recovery then starts from a
// lower commit index, and a follower never reports the lost index committed.
func (h *simHistory) checkDurable(v simReplicaView) error {
	for idx := max(v.FirstIndex, 1); idx <= v.Committed; idx++ {
		e, held := v.entryAt(idx)
		if !held {
			return violation(invCommittedDurable,
				"replica %d lost durable committed index %d: its store holds %d entries from %d",
				v.ID, idx, len(v.Log), v.FirstIndex)
		}
		if rec, ok := h.committed[idx]; ok && rec != e {
			return violation(invCommittedDurable,
				"replica %d stores %+v at durable committed index %d, committed as %+v",
				v.ID, e, idx, rec)
		}
	}
	return nil
}

// apply records the entries one replica applied, in order, and requires each
// to equal what any replica applied at the same index before.
func (h *simHistory) apply(replica, lastApplied uint64, entries []proto.Entry) error {
	for i := range entries {
		e := simEntryOf(entries[i])
		idx := entries[i].Index
		if want := lastApplied + 1; idx != want {
			return violation(invStateMachineSafety,
				"replica %d applied index %d after index %d, want %d next",
				replica, idx, lastApplied, want)
		}
		lastApplied = idx
		if rec, ok := h.applied[idx]; ok {
			if rec != e {
				return violation(invStateMachineSafety,
					"replica %d applied %+v at index %d, replica %d applied %+v",
					replica, e, idx, h.appliedBy[idx], rec)
			}
			continue
		}
		h.applied[idx] = e
		h.appliedBy[idx] = replica
	}
	return nil
}

// ---------------------------------------------------------------------------
// Each check must see a history that breaks it.
// ---------------------------------------------------------------------------

// testView builds a view whose log holds one entry per term in terms, from
// index 1, each with a command derived from its index and term.
func testView(id, term uint64, leader bool, committed uint64, terms ...uint64) simReplicaView {
	v := simReplicaView{ID: id, Term: term, Leader: leader, FirstIndex: 1, Committed: committed}
	for i, t := range terms {
		v.Log = append(v.Log, simEntry{Term: t, Cmd: fmt.Sprintf("i%d-t%d", i+1, t)})
	}
	return v
}

func requireViolation(t *testing.T, err error, invariant string) {
	t.Helper()
	var v *simViolation
	if !errors.As(err, &v) {
		t.Fatalf("want a %q violation, got %v", invariant, err)
	}
	if v.Invariant != invariant {
		t.Fatalf("want a %q violation, got %v", invariant, v)
	}
}

func TestClusterSim_InvariantConsistentHistoryPasses(t *testing.T) {
	h := newSimHistory()
	steps := [][]simReplicaView{
		{testView(1, 1, true, 1, 1, 1), testView(2, 1, false, 0, 1), testView(3, 1, false, 0)},
		{testView(1, 2, false, 2, 1, 1), testView(2, 2, true, 2, 1, 1, 2), testView(3, 2, false, 2, 1, 1)},
	}
	for i, views := range steps {
		if err := h.observe(views); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	e := []proto.Entry{{Index: 1, Term: 1, Cmd: []byte("i1-t1")}}
	for _, id := range []uint64{1, 2, 3} {
		if err := h.apply(id, 0, e); err != nil {
			t.Fatalf("apply on %d: %v", id, err)
		}
	}
}

func TestClusterSim_InvariantReportsTwoLeadersInOneTerm(t *testing.T) {
	h := newSimHistory()
	// Same step.
	err := h.observe([]simReplicaView{testView(1, 3, true, 0), testView(2, 3, true, 0)})
	requireViolation(t, err, invElectionSafety)

	// Different steps: the first leader has stepped down by the second.
	h = newSimHistory()
	if err := h.observe([]simReplicaView{testView(1, 3, true, 0), testView(2, 3, false, 0)}); err != nil {
		t.Fatalf("first step: %v", err)
	}
	err = h.observe([]simReplicaView{testView(1, 3, false, 0), testView(2, 3, true, 0)})
	requireViolation(t, err, invElectionSafety)

	// One leader per term over successive terms is fine.
	h = newSimHistory()
	for term, id := range []uint64{1, 2, 3} {
		if err := h.observe([]simReplicaView{testView(id, uint64(term)+1, true, 0)}); err != nil {
			t.Fatalf("term %d: %v", term+1, err)
		}
	}
}

func TestClusterSim_InvariantReportsDivergentPrefix(t *testing.T) {
	a := testView(1, 2, false, 0, 1, 1, 2)
	b := testView(2, 2, false, 0, 1, 1, 2)
	b.Log[0].Cmd = "other"
	err := newSimHistory().observe([]simReplicaView{a, b})
	requireViolation(t, err, invLogMatching)

	// Logs that diverge only after their last common term are fine.
	a = testView(1, 3, false, 0, 1, 2, 2)
	b = testView(2, 3, false, 0, 1, 3)
	if err := newSimHistory().observe([]simReplicaView{a, b}); err != nil {
		t.Fatalf("legal divergence reported: %v", err)
	}
}

func TestClusterSim_InvariantReportsChangedCommittedEntry(t *testing.T) {
	h := newSimHistory()
	if err := h.observe([]simReplicaView{testView(1, 1, false, 2, 1, 1)}); err != nil {
		t.Fatalf("first step: %v", err)
	}
	changed := testView(1, 2, false, 2, 1, 2)
	err := h.observe([]simReplicaView{changed})
	requireViolation(t, err, invCommittedDurable)
}

func TestClusterSim_InvariantReportsCommittedEntryLostByLeader(t *testing.T) {
	h := newSimHistory()
	if err := h.observe([]simReplicaView{testView(1, 1, false, 3, 1, 1, 1)}); err != nil {
		t.Fatalf("first step: %v", err)
	}
	// A leader whose log ends before the committed index.
	err := h.observe([]simReplicaView{testView(2, 2, true, 1, 1, 1)})
	requireViolation(t, err, invCommittedDurable)

	// A leader holding a different entry at a committed index.
	h = newSimHistory()
	if err := h.observe([]simReplicaView{testView(1, 1, false, 2, 1, 1)}); err != nil {
		t.Fatalf("first step: %v", err)
	}
	err = h.observe([]simReplicaView{testView(2, 2, true, 1, 1, 2)})
	requireViolation(t, err, invCommittedDurable)

	// A deposed leader of an older term need not hold what a later term
	// committed.
	h = newSimHistory()
	if err := h.observe([]simReplicaView{testView(1, 5, true, 3, 1, 1, 5)}); err != nil {
		t.Fatalf("first step: %v", err)
	}
	if err := h.observe([]simReplicaView{testView(2, 4, true, 1, 1, 1)}); err != nil {
		t.Fatalf("stale leader of an older term reported: %v", err)
	}
}

func TestClusterSim_InvariantReportsDifferentAppliedEntry(t *testing.T) {
	h := newSimHistory()
	if err := h.apply(1, 0, []proto.Entry{{Index: 1, Term: 1, Cmd: []byte("x")}}); err != nil {
		t.Fatalf("first apply: %v", err)
	}
	err := h.apply(2, 0, []proto.Entry{{Index: 1, Term: 1, Cmd: []byte("y")}})
	requireViolation(t, err, invStateMachineSafety)
}

// TestClusterSim_InvariantReportsAnApplyThatSkipsAnIndex checks that a
// replica applying index 1 and then index 3 is a violation: a state machine
// applies the log index after index, from its last applied one.
func TestClusterSim_InvariantReportsAnApplyThatSkipsAnIndex(t *testing.T) {
	h := newSimHistory()
	if err := h.apply(1, 0, []proto.Entry{{Index: 1, Term: 1, Cmd: []byte("a")}}); err != nil {
		t.Fatalf("apply 1: %v", err)
	}
	err := h.apply(1, 1, []proto.Entry{{Index: 3, Term: 1, Cmd: []byte("c")}})
	requireViolation(t, err, invStateMachineSafety)
	// Index 2 after 1 is the next one and passes.
	if err := h.apply(1, 1, []proto.Entry{{Index: 2, Term: 1, Cmd: []byte("b")}}); err != nil {
		t.Fatalf("apply 2 after 1: %v", err)
	}
}
