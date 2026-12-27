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

// Unit tests of the per-peer replication state machine. The snapshot
// transfer outcomes (snapshotDone, snapshotFailed and the countdown that
// follows them) are tested through step in raft_test.go
// (TestRaft_SnapshotStatus_*) and raft_safety_test.go
// (TestSafety_SnapshotFailureRecovery, TestSafety_RemoteState*).

// ---------------------------------------------------------------------------
// newRemote and String
// ---------------------------------------------------------------------------

func TestNewRemoteInitializesCorrectly(t *testing.T) {
	r := newRemote(10, 5)
	if r.next != 10 {
		t.Errorf("expected next 10, got %d", r.next)
	}
	if r.match != 0 {
		t.Errorf("expected match 0, got %d", r.match)
	}
	if r.state != remoteProbe {
		t.Errorf("expected probe state, got %s", r.state)
	}
	if r.active {
		t.Errorf("expected not active")
	}
	if r.inflights == nil {
		t.Errorf("expected inflights to be initialized")
	}
	if r.inflights.size != 5 {
		t.Errorf("expected inflights size 5, got %d", r.inflights.size)
	}
	if r.snapshotIndex != 0 {
		t.Errorf("expected snapshotIndex 0, got %d", r.snapshotIndex)
	}
	if r.probeSent {
		t.Errorf("expected probeSent false")
	}
}

func TestRemoteString(t *testing.T) {
	r := newRemote(11, 5)
	r.match = 10
	r.snapshotIndex = 50
	r.snapshotWaitTicks = 3
	s := r.String()
	if s != "match:10,next:11,state:Probe,snapshot:50,snapshotwait:3" {
		t.Errorf("unexpected String(): %s", s)
	}
}

func TestRemoteStateString(t *testing.T) {
	tests := []struct {
		state remoteState
		name  string
	}{
		{remoteReplicate, "Replicate"},
		{remoteProbe, "Probe"},
		{remoteSnapshot, "Snapshot"},
		{remoteState(99), "Unknown(99)"},
	}
	for _, tt := range tests {
		if tt.state.String() != tt.name {
			t.Errorf("expected %q for state %d, got %q", tt.name, tt.state, tt.state.String())
		}
	}
}

// ---------------------------------------------------------------------------
// State transitions
// ---------------------------------------------------------------------------

func TestBecomeReplicateFromProbe(t *testing.T) {
	r := newRemote(20, 5)
	r.match = 10
	r.probeSent = true
	mustAdd(t, r.inflights, 15)
	mustAdd(t, r.inflights, 16)
	r.becomeReplicate()
	if r.state != remoteReplicate {
		t.Errorf("expected replicate state, got %s", r.state)
	}
	if r.next != 11 {
		t.Errorf("expected next=match+1=11, got %d", r.next)
	}
	if r.probeSent {
		t.Errorf("expected probeSent cleared")
	}
	if r.snapshotIndex != 0 {
		t.Errorf("expected snapshotIndex 0, got %d", r.snapshotIndex)
	}
	if r.inflights.Count() != 0 {
		t.Errorf("expected inflights reset, got count %d", r.inflights.Count())
	}
}

// TestBecomeProbe verifies next is match+1 from replicate and
// max(match+1, snapshotIndex+1) from snapshot, and that the snapshot
// fields, the wait countdown and the inflights are cleared.
func TestBecomeProbe(t *testing.T) {
	tests := []struct {
		name          string
		state         remoteState
		match         uint64
		snapshotIndex uint64
		expNext       uint64
	}{
		{"from_replicate", remoteReplicate, 10, 0, 11},
		{"from_snapshot_uses_snapshot_index", remoteSnapshot, 10, 100, 101},
		{"from_snapshot_match_higher", remoteSnapshot, 200, 100, 201},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRemote(5, 5)
			r.match = tt.match
			r.state = tt.state
			r.snapshotIndex = tt.snapshotIndex
			if tt.state == remoteSnapshot {
				r.snapshotDone(10)
			}
			mustAdd(t, r.inflights, 15)
			r.becomeProbe()
			if r.state != remoteProbe {
				t.Errorf("expected probe state, got %s", r.state)
			}
			if r.next != tt.expNext {
				t.Errorf("expected next=%d, got %d", tt.expNext, r.next)
			}
			if r.snapshotIndex != 0 {
				t.Errorf("expected snapshotIndex cleared, got %d", r.snapshotIndex)
			}
			if r.snapshotWaitTicks != 0 {
				t.Errorf("expected wait countdown cleared, got %d", r.snapshotWaitTicks)
			}
			if r.inflights.Count() != 0 {
				t.Errorf("expected inflights reset, count=%d", r.inflights.Count())
			}
		})
	}
}

func TestBecomeSnapshotRecordsIndex(t *testing.T) {
	tests := []remoteState{remoteReplicate, remoteProbe, remoteSnapshot}
	for _, st := range tests {
		r := newRemote(11, 5)
		r.match = 10
		r.state = st
		mustAdd(t, r.inflights, 12)
		r.becomeSnapshot(50, 1)
		if r.state != remoteSnapshot {
			t.Errorf("from %s: expected snapshot state, got %s", st, r.state)
		}
		if r.snapshotIndex != 50 {
			t.Errorf("from %s: expected snapshotIndex 50, got %d", st, r.snapshotIndex)
		}
		if r.match != 10 {
			t.Errorf("from %s: match should not change, got %d", st, r.match)
		}
		if r.probeSent {
			t.Errorf("from %s: expected probeSent cleared", st)
		}
		if r.inflights.Count() != 0 {
			t.Errorf("from %s: expected inflights reset, count=%d", st, r.inflights.Count())
		}
	}
}

// ---------------------------------------------------------------------------
// update / optimisticUpdate
// ---------------------------------------------------------------------------

func TestUpdate(t *testing.T) {
	tests := []struct {
		name     string
		match    uint64
		next     uint64
		index    uint64
		updated  bool
		expMatch uint64
		expNext  uint64
	}{
		{"advances_match_and_next", 10, 11, 15, true, 15, 16},
		{"stale_index_changes_nothing", 15, 20, 10, false, 15, 20},
		{"index_at_match_advances_next_only", 10, 8, 10, false, 10, 11},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRemote(tt.next, 5)
			r.match = tt.match
			if got := r.update(tt.index); got != tt.updated {
				t.Errorf("expected updated=%v, got %v", tt.updated, got)
			}
			if r.match != tt.expMatch {
				t.Errorf("expected match=%d, got %d", tt.expMatch, r.match)
			}
			if r.next != tt.expNext {
				t.Errorf("expected next=%d, got %d", tt.expNext, r.next)
			}
		})
	}
}

// TestOptimisticUpdate verifies next becomes index+1, also below the
// current next, and match never moves.
func TestOptimisticUpdate(t *testing.T) {
	tests := []struct {
		name    string
		next    uint64
		index   uint64
		expNext uint64
	}{
		{"advances_next", 11, 20, 21},
		{"lower_index_moves_next_back", 20, 5, 6},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRemote(tt.next, 5)
			r.match = 10
			r.optimisticUpdate(tt.index)
			if r.next != tt.expNext {
				t.Errorf("expected next=%d, got %d", tt.expNext, r.next)
			}
			if r.match != 10 {
				t.Errorf("expected match=10 unchanged, got %d", r.match)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// respondedTo
// ---------------------------------------------------------------------------

func TestRespondedToTableDriven(t *testing.T) {
	tests := []struct {
		name          string
		state         remoteState
		match         uint64
		next          uint64
		snapshotIndex uint64
		expectedState remoteState
		expectedNext  uint64
	}{
		{
			name:          "probe_to_replicate",
			state:         remoteProbe,
			match:         10,
			next:          12,
			expectedState: remoteReplicate,
			expectedNext:  11, // match+1
		},
		{
			name:          "replicate_no_change",
			state:         remoteReplicate,
			match:         10,
			next:          12,
			expectedState: remoteReplicate,
			expectedNext:  12,
		},
		{
			name:          "snapshot_caught_up",
			state:         remoteSnapshot,
			match:         10,
			next:          12,
			snapshotIndex: 8,
			expectedState: remoteProbe,
			expectedNext:  11, // max(match+1, snapshotIndex+1) = max(11, 9) = 11
		},
		{
			name:          "snapshot_not_caught_up",
			state:         remoteSnapshot,
			match:         10,
			next:          12,
			snapshotIndex: 50,
			expectedState: remoteSnapshot,
			expectedNext:  12,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRemote(tt.next, 5)
			r.match = tt.match
			r.state = tt.state
			r.snapshotIndex = tt.snapshotIndex
			if tt.state == remoteProbe {
				r.probeSent = true
			}
			if tt.state == remoteSnapshot {
				r.snapshotDone(10)
			}
			r.respondedTo()
			if r.state != tt.expectedState {
				t.Errorf("expected state %s, got %s", tt.expectedState, r.state)
			}
			if r.next != tt.expectedNext {
				t.Errorf("expected next %d, got %d", tt.expectedNext, r.next)
			}
			if tt.state == remoteProbe && r.probeSent {
				t.Errorf("expected probeSent cleared after respondedTo")
			}
			if tt.state == remoteSnapshot && tt.expectedState == remoteProbe && r.snapshotWaitTicks != 0 {
				t.Errorf("expected wait countdown cleared on ack, got %d", r.snapshotWaitTicks)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// declineFrom
// ---------------------------------------------------------------------------

func TestDeclineFromReplicateTableDriven(t *testing.T) {
	tests := []struct {
		name     string
		match    uint64
		next     uint64
		rejected uint64
		changed  bool
		expNext  uint64
	}{
		{"stale_below_match", 10, 15, 9, false, 15},
		{"stale_at_match", 10, 15, 10, false, 15},
		{"valid_above_match", 10, 15, 12, true, 11},
		{"valid_at_next_minus_1", 10, 15, 14, true, 11},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRemote(tt.next, 5)
			r.match = tt.match
			r.state = remoteReplicate
			changed := r.declineFrom(tt.rejected, 100)
			if changed != tt.changed {
				t.Errorf("expected changed=%v, got %v", tt.changed, changed)
			}
			if r.next != tt.expNext {
				t.Errorf("expected next=%d, got %d", tt.expNext, r.next)
			}
		})
	}
}

// TestDeclineFromNonReplicateTableDriven verifies that in probe and
// snapshot state only a rejection of next-1 counts, next becomes
// max(1, min(rejected, hint+1)) and an accepted rejection clears probeSent.
func TestDeclineFromNonReplicateTableDriven(t *testing.T) {
	tests := []struct {
		name      string
		next      uint64
		rejected  uint64
		lastIndex uint64
		changed   bool
		expNext   uint64
	}{
		{"stale_rejected_not_matching", 15, 20, 100, false, 15},
		{"valid_uses_rejected", 15, 14, 100, true, 14},
		{"valid_uses_hint_when_lower", 15, 14, 10, true, 11},
		{"never_below_one", 2, 1, 0, true, 1},
	}
	for _, tt := range tests {
		for _, st := range []remoteState{remoteProbe, remoteSnapshot} {
			t.Run(tt.name+"_"+st.String(), func(t *testing.T) {
				r := newRemote(tt.next, 5)
				r.state = st
				r.probeSent = true
				changed := r.declineFrom(tt.rejected, tt.lastIndex)
				if changed != tt.changed {
					t.Errorf("expected changed=%v, got %v", tt.changed, changed)
				}
				if r.next != tt.expNext {
					t.Errorf("expected next=%d, got %d", tt.expNext, r.next)
				}
				if r.probeSent == tt.changed {
					t.Errorf("probeSent=%v after changed=%v, want cleared only when changed",
						r.probeSent, changed)
				}
			})
		}
	}
}

// ---------------------------------------------------------------------------
// isPaused and the snapshot wait countdown
// ---------------------------------------------------------------------------

// TestIsPausedTableDriven covers the rows no step-level test reaches: a full
// inflight window and an invalid state. Probe and snapshot pausing are
// asserted through sendAppend in TestSafety_RemoteStateRetry and
// TestSafety_RemoteStateSnapshot (raft_safety_test.go), replicate with room
// in TestSafety_RemoteStateReplicate.
func TestIsPausedTableDriven(t *testing.T) {
	tests := []struct {
		name     string
		state    remoteState
		inflFull bool
		expected bool
	}{
		{"replicate_full", remoteReplicate, true, true},
		// An invalid state is paused, not a panic; the remote is retried
		// on the next heartbeat cycle.
		{"invalid_state", remoteState(99), false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			maxInfl := 5
			if tt.inflFull {
				maxInfl = 1
			}
			r := newRemote(11, maxInfl)
			r.state = tt.state
			if tt.inflFull {
				mustAdd(t, r.inflights, 11)
			}
			if r.isPaused() != tt.expected {
				t.Errorf("expected isPaused=%v, got %v", tt.expected, r.isPaused())
			}
		})
	}
}

// TestTickSnapshotWaitNotArmed verifies the countdown is inert while the
// transfer is in flight and outside snapshot state.
func TestTickSnapshotWaitNotArmed(t *testing.T) {
	r := newRemote(5, 5)
	r.state = remoteSnapshot
	r.snapshotIndex = 50
	if r.tickSnapshotWait() {
		t.Fatal("countdown must not fire while transfer is in flight")
	}
	r.becomeProbe()
	if r.tickSnapshotWait() {
		t.Fatal("countdown must not fire outside snapshot state")
	}
}

// TestRemoteSnapshotRetryTable pins the retry owed after a snapshot and its
// timer across the remote states: every path from the snapshot wait into
// probe owes the retry, the first probe sent arms the timer and records the
// last entry it carried, and only an answer covering that entry settles the
// retry; an older answer moves match and leaves it running.
func TestRemoteSnapshotRetryTable(t *testing.T) {
	const wait = 4
	inSnapshot := func(r *remote) {
		r.becomeSnapshot(10, 1)
	}
	owed := func(r *remote) {
		r.becomeSnapshot(10, 1)
		r.snapshotDone(1)
		r.tickSnapshotWait()
		r.becomeProbe()
	}
	armed := func(r *remote) {
		owed(r)
		r.armSnapshotProbe(wait, 13, false)
	}
	answer := func(index uint64) func(*remote) {
		return func(r *remote) {
			answers := r.answersSnapshotProbe(index)
			if answers {
				r.snapshotProbeAnswered()
			}
			r.update(index)
			if answers {
				r.respondedTo()
			}
		}
	}
	tests := []struct {
		name      string
		setup     func(*remote)
		event     func(*remote)
		wantState remoteState
		wantOwed  bool
		wantTicks int
		wantMatch uint64
	}{
		{"snapshot wait expiry", func(r *remote) { r.becomeSnapshot(10, 1); r.snapshotDone(1) },
			func(r *remote) {
				if r.tickSnapshotWait() {
					r.becomeProbe()
				}
			}, remoteProbe, true, 0, 0},
		{"snapshot acknowledgement", inSnapshot,
			func(r *remote) { r.update(10); r.respondedTo() }, remoteProbe, true, 0, 10},
		{"snapshot acknowledgement after the transfer", func(r *remote) { r.becomeSnapshot(10, 1); r.snapshotDone(wait) },
			func(r *remote) { r.update(12); r.respondedTo() }, remoteProbe, true, 0, 12},
		{"first probe arms the timer", owed,
			func(r *remote) { r.armSnapshotProbe(wait, 13, false) }, remoteProbe, false, wait, 0},
		{"later probe leaves the timer", armed,
			func(r *remote) { r.tickSnapshotProbe(); r.armSnapshotProbe(wait, 14, false) }, remoteProbe, false, wait - 1, 0},
		{"probe with no retry owed", func(r *remote) { r.becomeProbe() },
			func(r *remote) { r.armSnapshotProbe(wait, 13, false) }, remoteProbe, false, 0, 0},
		{"timer runs", armed, func(r *remote) { r.tickSnapshotProbe() }, remoteProbe, false, wait - 1, 0},
		{"answer covering the probe's entries", armed, answer(13), remoteReplicate, false, 0, 13},
		{"answer to the checked entry only", armed, answer(10), remoteProbe, false, wait, 10},
		{"answer older than the probe", armed, answer(8), remoteProbe, false, wait, 8},
		{"owed answer at the checked entry", owed, answer(10), remoteProbe, true, 0, 10},
		{"owed answer past the checked entry", owed, answer(12), remoteProbe, true, 0, 12},
		{"duplicate snapshot acknowledgement", inSnapshot,
			func(r *remote) { answer(10)(r); answer(10)(r) }, remoteProbe, true, 0, 10},
		{"duplicate acknowledgement then the first probe", inSnapshot,
			func(r *remote) { answer(10)(r); answer(10)(r); r.armSnapshotProbe(wait, 13, false) },
			remoteProbe, false, wait, 10},
		{"owed answer older than the probe", owed, answer(8), remoteProbe, true, 0, 8},
		{"probe from replicate owes nothing", func(r *remote) { r.becomeReplicate() },
			func(r *remote) { r.becomeProbe() }, remoteProbe, false, 0, 0},
		{"leaving probe clears the retry", armed,
			func(r *remote) { r.becomeReplicate() }, remoteReplicate, false, 0, 0},
		{"a new snapshot clears the retry", armed,
			func(r *remote) { r.becomeSnapshot(20, 2) }, remoteSnapshot, false, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRemote(1, 8)
			tt.setup(r)
			tt.event(r)
			if r.state != tt.wantState || r.snapshotProbeOwed != tt.wantOwed ||
				r.snapshotProbeTicks != tt.wantTicks || r.match != tt.wantMatch {
				t.Fatalf("state %v owed %v ticks %d match %d, want %v %v %d %d",
					r.state, r.snapshotProbeOwed, r.snapshotProbeTicks, r.match,
					tt.wantState, tt.wantOwed, tt.wantTicks, tt.wantMatch)
			}
		})
	}
}

// TestRemoteSnapshotRetry_PartialAckThroughSenders drives the retry after a
// snapshot through the real replication path, for each append sender: the
// snapshot wait expires into probe, the sender sends a probe carrying
// entries past the one it checks, and the leader steps the follower's
// answers. An acknowledgement of the probe's first entry, at or above the
// index the probe checks but below the last entry it carried, moves match
// and leaves the retry armed; only one covering that last entry settles it.
func TestRemoteSnapshotRetry_PartialAckThroughSenders(t *testing.T) {
	for _, tt := range []struct {
		name string
		send func(r *raft, to uint64)
	}{
		{"sendAppend", (*raft).sendAppend},
		{"sendWitnessAppend", (*raft).sendWitnessAppend},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ld, _ := newResendLeader(t)
			rm := ld.remotes[1]
			expireSnapshotWait(t, ld)

			tt.send(ld, 1)
			var probe *proto.Message
			for _, m := range ld.drainMessages() {
				if m.To == 1 && m.Type == proto.Replicate {
					probe = &m
				}
			}
			if probe == nil {
				t.Fatalf("follower remote %s, want a probe sent", rm)
			}
			checked := probe.LogIndex
			if len(probe.Entries) < 2 {
				t.Fatalf("probe carries %d entries, want at least 2", len(probe.Entries))
			}
			last := probe.Entries[len(probe.Entries)-1].Index
			retry := snapshotAckWaitMultiplier * ld.electionTimeout
			if rm.snapshotProbeTicks != retry {
				t.Fatalf("retry countdown = %d after the probe, want %d", rm.snapshotProbeTicks, retry)
			}

			ack := func(index uint64) {
				t.Helper()
				if err := ld.step(proto.Message{
					Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term, LogIndex: index,
				}); err != nil {
					t.Fatalf("ReplicateResp at %d: %v", index, err)
				}
			}

			// A partial acknowledgement: the probe's first entry only.
			partial := checked + 1
			ack(partial)
			if rm.match != partial {
				t.Fatalf("match after a partial acknowledgement = %d, want %d", rm.match, partial)
			}
			if rm.state != remoteProbe || rm.snapshotProbeTicks != retry {
				t.Fatalf("follower remote %s, countdown %d after acknowledging %d of a probe carrying %d..%d, want probe with the retry armed at %d",
					rm, rm.snapshotProbeTicks, partial, checked+1, last, retry)
			}

			// The acknowledgement of the last entry the probe carried
			// settles the retry.
			ack(last)
			if rm.state != remoteReplicate || rm.snapshotProbeTicks != 0 || rm.match != last {
				t.Fatalf("follower remote %s, countdown %d after acknowledging %d, want replicate with match %d and no countdown",
					rm, rm.snapshotProbeTicks, last, last)
			}
		})
	}
}
