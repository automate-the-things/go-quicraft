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

// newResendLeader builds replica 2 of a three-voter shard, leading at term 3,
// whose log holds entries 1 to 5 at term 2 and the term-opening entry 6, and
// whose latest snapshot is at index 3.
func newResendLeader(t *testing.T) (*raft, *testLogReader) {
	t.Helper()
	lr := newTestLogReader(makeEntries(1, 6, 2), proto.State{Term: 2, Commit: 5})
	lr.membership = threeNodeMembership()
	lr.snapshot = proto.Snapshot{Index: 3, Term: 2, Membership: threeNodeMembership()}
	r, err := newRaft(raftTestCfgPreVote(1, 2, false), lr)
	if err != nil {
		t.Fatalf("newRaft: %v", err)
	}
	setTestLeaseClock(r)
	electLeader(r)
	if r.state != leader || r.term != 3 {
		t.Fatalf("leader state %s term %d, want leader at term 3", r.state, r.term)
	}
	r.drainMessages()
	return r, lr
}

// exchangeResend delivers every message between the leader (replica 2) and
// the follower (replica 1) until both are quiet, standing in for the
// transport: an InstallSnapshot is handed to the follower and its transfer
// reported to the leader as done. It returns the index of each snapshot sent.
func exchangeResend(t *testing.T, ld *raft, f *Peer) []uint64 {
	t.Helper()
	var sent []uint64
	for range 100 {
		lm := slices.Clone(ld.drainMessages())
		fm := slices.Clone(f.r.drainMessages())
		if len(lm) == 0 && len(fm) == 0 {
			return sent
		}
		for _, m := range lm {
			if m.To != 1 {
				continue
			}
			if m.Type == proto.InstallSnapshot {
				sent = append(sent, m.Snapshot.Index)
				seq := m.Hint
				m.Hint = 0
				m.Origin = proto.OriginLocal
				_ = f.Handle(m) // a refusal is part of the scenario
				if err := ld.step(proto.Message{
					Type: proto.SnapshotStatus, Origin: proto.OriginLocal,
					From: 1, Term: ld.term, Hint: seq,
				}); err != nil {
					t.Fatalf("SnapshotStatus: %v", err)
				}
				continue
			}
			_ = f.Handle(m) // an append the follower cannot check is dropped
		}
		for _, m := range fm {
			if m.To != 2 {
				continue
			}
			if err := ld.step(m); err != nil {
				t.Fatalf("leader step type %d: %v", m.Type, err)
			}
		}
	}
	t.Fatal("leader and follower never went quiet")
	return nil
}

// TestSnapshotResend_RefusedSnapshotIsSentAgain pins that a follower that
// refused a snapshot gets the leader's latest snapshot again. The follower
// cannot read its term at 3, so it refuses the snapshot at 3 and drops the
// probe that follows it, which checks the same entry; heartbeats are still
// answered. The leader, once the probe has gone unanswered for the snapshot
// retry interval, sends the latest snapshot it has, here at 5, which the
// follower installs; replication then resumes.
func TestSnapshotResend_RefusedSnapshotIsSentAgain(t *testing.T) {
	ld, lr := newResendLeader(t)
	f := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 2, 3)

	ld.sendSnapshot(1)
	if sent := exchangeResend(t, ld, f); !slices.Equal(sent, []uint64{3}) {
		t.Fatalf("snapshots sent %v, want [3]", sent)
	}
	if acks := ackedIndexes(f.r.msgs); len(acks) != 0 {
		t.Fatalf("follower acknowledged %v after refusing the snapshot", acks)
	}
	// The leader compacts: its latest snapshot is now at 5.
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}

	var sent []uint64
	ticks := 4*snapshotAckWaitMultiplier*ld.electionTimeout + 2*ld.electionTimeout
	for range ticks {
		tickLeader(ld)
		sent = append(sent, exchangeResend(t, ld, f)...)
		if ld.state != leader {
			t.Fatalf("leader stepped down to %s", ld.state)
		}
	}
	if len(sent) == 0 || sent[0] != 5 {
		t.Fatalf("snapshots sent after the refusal %v, want the latest, at 5", sent)
	}
	rm := ld.remotes[1]
	if rm.match < 6 || rm.state != remoteReplicate {
		t.Fatalf("follower remote %s, want replicating with match >= 6", rm)
	}
	if last := f.r.log.lastIndex(); last != ld.log.lastIndex() {
		t.Fatalf("follower log ends at %d, leader's at %d", last, ld.log.lastIndex())
	}
}

// TestSnapshotResend_AnsweredProbeSendsNoSnapshot pins the other side: a
// follower that answers the probe after a snapshot gets no snapshot again,
// however long the leader runs.
func TestSnapshotResend_AnsweredProbeSendsNoSnapshot(t *testing.T) {
	ld, lr := newResendLeader(t)
	f := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 2)

	ld.sendSnapshot(1)
	if sent := exchangeResend(t, ld, f); !slices.Equal(sent, []uint64{3}) {
		t.Fatalf("snapshots sent %v, want [3]", sent)
	}
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}

	ticks := 4*snapshotAckWaitMultiplier*ld.electionTimeout + 2*ld.electionTimeout
	for range ticks {
		tickLeader(ld)
		if sent := exchangeResend(t, ld, f); len(sent) != 0 {
			t.Fatalf("snapshot sent again to a follower that answers: %v", sent)
		}
	}
	rm := ld.remotes[1]
	if rm.match < 6 || rm.state != remoteReplicate {
		t.Fatalf("follower remote %s, want replicating with match >= 6", rm)
	}
}

// expireSnapshotWait sends replica 1 the leader's snapshot and runs the
// leader's snapshot countdowns, with no status report and no answer, until
// the snapshot wait expires into probe. It drops every message sent.
func expireSnapshotWait(t *testing.T, ld *raft) {
	t.Helper()
	rm := ld.remotes[1]
	ld.sendSnapshot(1)
	ld.drainMessages()
	if rm.state != remoteSnapshot {
		t.Fatalf("follower remote %s after sendSnapshot, want snapshot", rm)
	}
	for range snapshotTransferTicks + 1 {
		ld.tickSnapshotWaits()
		ld.drainMessages()
		if rm.state == remoteProbe {
			return
		}
	}
	t.Fatalf("follower remote %s, the snapshot wait never expired", rm)
}

// sentSnapshots returns the index of each snapshot in msgs sent to replica 1.
func sentSnapshots(msgs []proto.Message) []uint64 {
	var sent []uint64
	for _, m := range msgs {
		if m.To == 1 && m.Type == proto.InstallSnapshot {
			sent = append(sent, m.Snapshot.Index)
		}
	}
	return sent
}

// TestSnapshotResend_StaleRejectionKeepsRetryArmed pins that a rejection the
// leader does not accept as the answer to the probe after a snapshot leaves
// the retry timer armed: the latest snapshot is still sent when it expires.
func TestSnapshotResend_StaleRejectionKeepsRetryArmed(t *testing.T) {
	ld, lr := newResendLeader(t)
	rm := ld.remotes[1]
	expireSnapshotWait(t, ld)
	ld.sendAppend(1) // the probe after the snapshot
	if !rm.probeSent {
		t.Fatalf("follower remote %s, want a probe sent", rm)
	}
	ld.drainMessages()
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}

	// A rejection of an index the probe did not check: stale.
	stale := proto.Message{
		Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term,
		Reject: true, LogIndex: rm.next - 2, Hint: 1, LogTerm: 2,
	}
	if err := ld.step(stale); err != nil {
		t.Fatalf("stale rejection: %v", err)
	}
	if rm.state != remoteProbe || !rm.probeSent {
		t.Fatalf("follower remote %s after a stale rejection, want the probe still outstanding", rm)
	}

	var sent []uint64
	for range snapshotAckWaitMultiplier*ld.electionTimeout + 1 {
		ld.tickSnapshotWaits()
		sent = append(sent, sentSnapshots(ld.drainMessages())...)
	}
	if !slices.Equal(sent, []uint64{5}) {
		t.Fatalf("snapshots sent after the stale rejection %v, want the latest, at 5", sent)
	}
}

// TestSnapshotResend_StaleAckKeepsRetryArmed pins that an acknowledgement
// below the index the probe after a snapshot checks does not answer that
// probe: the peer stays in probe with the probe outstanding, and the latest
// snapshot is still sent when the retry timer expires.
func TestSnapshotResend_StaleAckKeepsRetryArmed(t *testing.T) {
	ld, lr := newResendLeader(t)
	rm := ld.remotes[1]
	expireSnapshotWait(t, ld)
	ld.sendAppend(1) // the probe after the snapshot
	if !rm.probeSent {
		t.Fatalf("follower remote %s, want a probe sent", rm)
	}
	ld.drainMessages()
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}

	// An acknowledgement of an index below the one the probe checks: it
	// answers an earlier append, not the probe.
	stale := proto.Message{
		Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term,
		LogIndex: rm.next - 2,
	}
	if err := ld.step(stale); err != nil {
		t.Fatalf("stale acknowledgement: %v", err)
	}
	if rm.state != remoteProbe || !rm.probeSent {
		t.Fatalf("follower remote %s after a stale acknowledgement, want the probe still outstanding", rm)
	}

	var sent []uint64
	for range snapshotAckWaitMultiplier*ld.electionTimeout + 1 {
		ld.tickSnapshotWaits()
		sent = append(sent, sentSnapshots(ld.drainMessages())...)
	}
	if !slices.Equal(sent, []uint64{5}) {
		t.Fatalf("snapshots sent after the stale acknowledgement %v, want the latest, at 5", sent)
	}
}

// TestSnapshotResend_QuiescedLeaderWaitsForAProbe pins that the retry timer
// runs from the first probe sent after a snapshot, not from the expiry of the
// snapshot wait: a quiesced leader that sends no probe sends no snapshot
// again, and once a probe is sent and left unanswered for the interval it
// sends the latest one.
func TestSnapshotResend_QuiescedLeaderWaitsForAProbe(t *testing.T) {
	ld, lr := newResendLeader(t)
	// The follower is silent throughout; CheckQuorum would end the term.
	ld.checkQuorum = false
	rm := ld.remotes[1]
	expireSnapshotWait(t, ld)
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}
	ld.quiesce.active = true

	retry := snapshotAckWaitMultiplier * ld.electionTimeout
	for range 2 * retry {
		tickLeader(ld)
		if sent := sentSnapshots(ld.drainMessages()); len(sent) != 0 {
			t.Fatalf("quiesced leader sent snapshots %v with no probe sent", sent)
		}
	}
	if rm.state != remoteProbe || rm.probeSent {
		t.Fatalf("follower remote %s, want probe with no probe sent", rm)
	}

	ld.sendAppend(1) // the first probe after the snapshot
	ld.drainMessages()
	var sent []uint64
	for range retry + 1 {
		tickLeader(ld)
		sent = append(sent, sentSnapshots(ld.drainMessages())...)
	}
	if !slices.Equal(sent, []uint64{5}) {
		t.Fatalf("snapshots sent after an unanswered probe %v, want the latest, at 5", sent)
	}
}

// TestSnapshotResend_LostAnswerTimesOut pins the real time-out: the answer to
// a snapshot is lost (no status report and no follower response reach the
// leader), the snapshot wait expires into probe, the retry timer runs, and
// the probe is then answered. No snapshot is sent again and the follower
// ends replicating with the leader's last index.
func TestSnapshotResend_LostAnswerTimesOut(t *testing.T) {
	ld, _ := newResendLeader(t)
	// The follower is silent through the wait; CheckQuorum would end the term.
	ld.checkQuorum = false
	f := newUnreadableTermPeer(t, makeEntries(1, 6, 2), 2)
	rm := ld.remotes[1]

	ld.sendSnapshot(1)
	sent := 0
	for _, m := range ld.drainMessages() {
		if m.To != 1 || m.Type != proto.InstallSnapshot {
			continue
		}
		sent++
		m.Hint = 0
		m.Origin = proto.OriginLocal
		if err := f.Handle(m); err != nil {
			t.Fatalf("follower InstallSnapshot: %v", err)
		}
	}
	if sent != 1 {
		t.Fatalf("snapshots sent %d, want 1", sent)
	}
	f.r.drainMessages() // the answer is lost

	// Nothing reaches the leader until the snapshot wait expires.
	for i := 0; rm.state == remoteSnapshot; i++ {
		if i > snapshotTransferTicks {
			t.Fatalf("follower remote %s, the snapshot wait never expired", rm)
		}
		tickLeader(ld)
		ld.drainMessages()
	}
	if rm.state != remoteProbe {
		t.Fatalf("follower remote %s after the wait expired, want probe", rm)
	}

	// The follower hears the leader again and answers heartbeats, but its
	// answers to the probe are lost until the retry timer runs.
	retry := snapshotAckWaitMultiplier * ld.electionTimeout
	for i := 0; rm.snapshotProbeTicks == 0 || rm.snapshotProbeTicks == retry; i++ {
		if i > retry {
			t.Fatalf("follower remote %s, the retry timer never ran", rm)
		}
		tickLeader(ld)
		for _, m := range ld.drainMessages() {
			if m.To != 1 {
				continue
			}
			if m.Type == proto.InstallSnapshot {
				t.Fatalf("snapshot at %d sent again while the timer runs", m.Snapshot.Index)
			}
			_ = f.Handle(m)
		}
		for _, m := range f.r.drainMessages() {
			if m.To != 2 || m.Type != proto.HeartbeatResp {
				continue
			}
			if err := ld.step(m); err != nil {
				t.Fatalf("leader step heartbeat response: %v", err)
			}
		}
	}

	// The probe is answered.
	for range 2 * ld.electionTimeout {
		tickLeader(ld)
		if sent := exchangeResend(t, ld, f); len(sent) != 0 {
			t.Fatalf("snapshot sent again after the probe was answered: %v", sent)
		}
	}
	if rm.state != remoteReplicate || rm.match != ld.log.lastIndex() {
		t.Fatalf("follower remote %s, want replicating with match %d", rm, ld.log.lastIndex())
	}
	if last := f.r.log.lastIndex(); last != ld.log.lastIndex() {
		t.Fatalf("follower log ends at %d, leader's at %d", last, ld.log.lastIndex())
	}
}

// retrySnapshots runs the leader's snapshot countdowns for one retry interval
// and a tick, dropping every message, and returns the snapshots sent.
func retrySnapshots(ld *raft) []uint64 {
	var sent []uint64
	for range snapshotAckWaitMultiplier*ld.electionTimeout + 1 {
		ld.tickSnapshotWaits()
		sent = append(sent, sentSnapshots(ld.drainMessages())...)
	}
	return sent
}

// TestSnapshotResend_AckBeforeExpiryOwesRetry pins that a snapshot
// acknowledged before its wait expires still owes the retry: a follower whose
// unreadable last entry is its commit index answers the snapshot at that
// index without installing it, then drops the probe, which checks the same
// entry. The leader sends its latest snapshot once the probe has gone
// unanswered for the interval.
func TestSnapshotResend_AckBeforeExpiryOwesRetry(t *testing.T) {
	ld, lr := newResendLeader(t)
	rm := ld.remotes[1]
	ld.sendSnapshot(1)
	ld.drainMessages()

	// The answer from the follower's commit index, at the snapshot's index.
	ack := proto.Message{Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term, LogIndex: 3}
	if err := ld.step(ack); err != nil {
		t.Fatalf("snapshot acknowledgement: %v", err)
	}
	if rm.state != remoteProbe || !rm.snapshotProbeOwed {
		t.Fatalf("follower remote %s owed %v after the acknowledgement, want probe owing the retry",
			rm, rm.snapshotProbeOwed)
	}
	ld.sendAppend(1) // the probe after the snapshot, dropped by the follower
	ld.drainMessages()
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}
	if sent := retrySnapshots(ld); !slices.Equal(sent, []uint64{5}) {
		t.Fatalf("snapshots sent after the unanswered probe %v, want the latest, at 5", sent)
	}
}

// TestSnapshotResend_AckAtCheckedIndexKeepsRetryArmed pins that an
// acknowledgement at the index the probe after a snapshot checks, arriving
// after the snapshot wait expired, does not answer a probe that carried
// entries past it: it may be the snapshot's late acknowledgement or an older
// append's. The match is recorded, the probe stays outstanding, and the
// latest snapshot is sent when the retry timer expires.
func TestSnapshotResend_AckAtCheckedIndexKeepsRetryArmed(t *testing.T) {
	ld, lr := newResendLeader(t)
	rm := ld.remotes[1]
	expireSnapshotWait(t, ld)
	ld.sendAppend(1) // the probe after the snapshot, checking 3 and carrying 4 to 6
	if !rm.probeSent || rm.snapshotProbeTicks == 0 {
		t.Fatalf("follower remote %s, want a probe sent and the retry armed", rm)
	}
	ld.drainMessages()
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}

	late := proto.Message{Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term, LogIndex: rm.next - 1}
	if err := ld.step(late); err != nil {
		t.Fatalf("late acknowledgement: %v", err)
	}
	if rm.state != remoteProbe || !rm.probeSent || rm.match != 3 {
		t.Fatalf("follower remote %s after an acknowledgement at the checked index, want probe outstanding with match 3", rm)
	}
	if sent := retrySnapshots(ld); !slices.Equal(sent, []uint64{5}) {
		t.Fatalf("snapshots sent after the late acknowledgement %v, want the latest, at 5", sent)
	}
}

// TestSnapshotResend_EmptyProbeKeepsRetryUntilProgress pins the empty probe:
// the leader holds nothing past the snapshot, so the probe after it carries no
// entries and its answer cannot be told from an older append's. The peer
// moves to replicate with the retry still armed. Idle, no snapshot is sent;
// once an entry is sent and goes unacknowledged for the interval, the
// snapshot is sent again, and an acknowledgement of that entry disarms it.
func TestSnapshotResend_EmptyProbeKeepsRetryUntilProgress(t *testing.T) {
	for _, progress := range []bool{false, true} {
		ld, lr := newResendLeader(t)
		rm := ld.remotes[1]
		last := ld.log.lastIndex()
		lr.snapshot = proto.Snapshot{Index: last, Term: ld.term, Membership: threeNodeMembership()}
		expireSnapshotWait(t, ld)
		ld.sendAppend(1) // empty: nothing past the snapshot
		ld.drainMessages()
		ack := proto.Message{Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term, LogIndex: last}
		if err := ld.step(ack); err != nil {
			t.Fatalf("acknowledgement: %v", err)
		}
		if rm.state != remoteReplicate || rm.snapshotProbeTicks == 0 {
			t.Fatalf("follower remote %s after the empty probe's answer, want replicate with the retry armed", rm)
		}
		ld.drainMessages()
		for range 2 {
			if sent := retrySnapshots(ld); len(sent) != 0 {
				t.Fatalf("idle leader sent snapshots %v", sent)
			}
		}

		if err := ld.step(refusalOrderPropose(proto.Entry{Type: proto.EntryNormal, Cmd: []byte("x")})); err != nil {
			t.Fatalf("propose: %v", err)
		}
		ld.drainMessages()
		if progress {
			ack.LogIndex = ld.log.lastIndex()
			if err := ld.step(ack); err != nil {
				t.Fatalf("acknowledgement of the new entry: %v", err)
			}
			if rm.snapshotProbeTicks != 0 || rm.snapshotProbeOwed {
				t.Fatalf("follower remote %s, want the retry disarmed by progress", rm)
			}
		}
		sent := retrySnapshots(ld)
		if progress && len(sent) != 0 {
			t.Fatalf("snapshots sent %v after replication got past the snapshot", sent)
		}
		if !progress && !slices.Equal(sent, []uint64{last}) {
			t.Fatalf("snapshots sent %v with the entry past the snapshot unacknowledged, want [%d]", sent, last)
		}
	}
}
