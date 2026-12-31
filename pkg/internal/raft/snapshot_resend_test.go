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

// TestSnapshotResend_AcceptedRejectionEndsRetry pins that a rejection the
// leader accepts answers the probe after a snapshot: the transfer is reported
// done, the follower, whose log ends at 2, rejects the probe that checks 3,
// and the leader goes on from 2. The retry timer ends with the rejection, so
// no second snapshot is sent when it would have expired.
func TestSnapshotResend_AcceptedRejectionEndsRetry(t *testing.T) {
	ld, lr := newResendLeader(t)
	rm := ld.remotes[1]
	retry := snapshotAckWaitMultiplier * ld.electionTimeout

	ld.sendSnapshot(1)
	ld.drainMessages()
	if err := ld.step(proto.Message{
		Type: proto.SnapshotStatus, Origin: proto.OriginLocal,
		From: 1, Term: ld.term, Hint: rm.snapshotSeq,
	}); err != nil {
		t.Fatalf("SnapshotStatus: %v", err)
	}
	for i := 0; rm.state == remoteSnapshot; i++ {
		if i > retry {
			t.Fatalf("follower remote %s, the snapshot wait never expired", rm)
		}
		ld.tickSnapshotWaits()
	}
	ld.sendAppend(1) // the probe after the snapshot
	ld.drainMessages()
	if rm.state != remoteProbe || !rm.probeSent || rm.next != 4 || rm.snapshotProbeTicks != retry {
		t.Fatalf("follower remote %s with %d retry ticks, want a probe sent at next 4 with %d",
			rm, rm.snapshotProbeTicks, retry)
	}
	lr.snapshot = proto.Snapshot{Index: 5, Term: 2, Membership: threeNodeMembership()}

	if err := ld.step(proto.Message{
		Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term,
		Reject: true, LogIndex: 3, Hint: 2,
	}); err != nil {
		t.Fatalf("rejection: %v", err)
	}
	msgs := slices.Clone(ld.drainMessages())
	if !slices.ContainsFunc(msgs, func(m proto.Message) bool {
		return m.To == 1 && m.Type == proto.Replicate && m.LogIndex == 2
	}) {
		t.Fatalf("follower remote %s, want an append that checks 2 after the accepted rejection", rm)
	}

	sent := sentSnapshots(msgs)
	for range retry + 1 {
		ld.tickSnapshotWaits()
		sent = append(sent, sentSnapshots(ld.drainMessages())...)
	}
	if len(sent) != 0 {
		t.Fatalf("snapshots sent after the accepted rejection %v, want none", sent)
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
	// The timer started with the probe: the snapshot goes at exactly the
	// retry-th tick after it, and not one tick before.
	for tick := 1; tick < retry; tick++ {
		tickLeader(ld)
		if sent := sentSnapshots(ld.drainMessages()); len(sent) != 0 {
			t.Fatalf("snapshots %v sent at tick %d after the probe, want none before tick %d",
				sent, tick, retry)
		}
	}
	tickLeader(ld)
	if sent := sentSnapshots(ld.drainMessages()); !slices.Equal(sent, []uint64{5}) {
		t.Fatalf("snapshots sent at tick %d after an unanswered probe %v, want the latest, at 5",
			retry, sent)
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

// newIdleSnapshotPair returns a leader whose latest snapshot is at the last
// index of its log, so that the probe after it carries no entries, and an
// empty follower to receive it. Nothing is proposed: the shard is idle, and
// the follower, once it holds the snapshot, can only acknowledge the index
// the probe checks (#1459).
func newIdleSnapshotPair(t *testing.T) (*raft, *Peer) {
	t.Helper()
	ld, lr := newResendLeader(t)
	last := ld.log.lastIndex()
	term, err := ld.log.term(last)
	if err != nil {
		t.Fatalf("term at %d: %v", last, err)
	}
	lr.snapshot = proto.Snapshot{Index: last, Term: term, Membership: threeNodeMembership()}
	return ld, newUnreadableTermPeer(t, nil, 0)
}

// TestSnapshotResend_IdleFollowerHoldingSnapshotGetsOne: on an idle shard an
// acknowledgement at the index the empty probe checks is all a follower that
// holds the snapshot can send. It leads to one more probe, whose
// acknowledgement ends the retry: through five waits the leader sends the
// snapshot once and the peer ends in replicate.
func TestSnapshotResend_IdleFollowerHoldingSnapshotGetsOne(t *testing.T) {
	ld, f := newIdleSnapshotPair(t)
	rm := ld.remotes[1]
	last := ld.log.lastIndex()

	ld.sendSnapshot(1)
	sent := exchangeResend(t, ld, f)
	extra := false
	ticks := 5*snapshotAckWaitMultiplier*ld.electionTimeout + 2*ld.electionTimeout
	for range ticks {
		tickLeader(ld)
		extra = extra || rm.snapshotProbeExtra
		sent = append(sent, exchangeResend(t, ld, f)...)
	}
	if !slices.Equal(sent, []uint64{last}) {
		t.Fatalf("snapshots sent %v, want [%d]", sent, last)
	}
	if !extra {
		t.Fatal("the leader never sent the extra probe")
	}
	if rm.state != remoteReplicate || rm.match != last {
		t.Fatalf("follower remote %s, want replicating with match %d", rm, last)
	}
}

// TestSnapshotResend_ExtraProbeUnansweredSendsSnapshot: when the answer to
// the extra probe is lost, the leader sends the snapshot again at the end of
// its countdown.
func TestSnapshotResend_ExtraProbeUnansweredSendsSnapshot(t *testing.T) {
	ld, f := newIdleSnapshotPair(t)
	rm := ld.remotes[1]
	last := ld.log.lastIndex()

	ld.sendSnapshot(1)
	if sent := exchangeResend(t, ld, f); !slices.Equal(sent, []uint64{last}) {
		t.Fatalf("snapshots sent %v, want [%d]", sent, last)
	}
	drop := false
	extraAt, extraWait := 0, 0
	ticks := 3*snapshotAckWaitMultiplier*ld.electionTimeout + 2*ld.electionTimeout
	for tick := range ticks {
		tickLeader(ld)
		if !drop && rm.snapshotProbeExtra {
			drop, extraAt, extraWait = true, tick, rm.snapshotProbeWait
		}
		for range 100 {
			lm := slices.Clone(ld.drainMessages())
			fm := slices.Clone(f.r.drainMessages())
			if len(lm) == 0 && len(fm) == 0 {
				break
			}
			for _, m := range lm {
				if m.To != 1 {
					continue
				}
				if m.Type == proto.InstallSnapshot {
					if !drop {
						t.Fatalf("snapshot sent again before the extra probe")
					}
					if m.Snapshot.Index != last {
						t.Fatalf("snapshot at %d sent again, want %d", m.Snapshot.Index, last)
					}
					if want := snapshotAckWaitMultiplier * ld.electionTimeout; extraWait != want || tick-extraAt != want {
						t.Fatalf("snapshot sent %d ticks after the extra probe (countdown %d), want %d",
							tick-extraAt, extraWait, want)
					}
					return
				}
				_ = f.Handle(m)
			}
			for _, m := range fm {
				if m.To != 2 || (drop && m.Type == proto.ReplicateResp) {
					continue // the answer to the extra probe is lost
				}
				if err := ld.step(m); err != nil {
					t.Fatalf("leader step type %d: %v", m.Type, err)
				}
			}
		}
	}
	t.Fatalf("follower remote %s: the snapshot was never sent again (extra probe sent: %v)", rm, drop)
}

// TestSnapshotResend_ExtraProbeCarryingEntriesRecordsThem: the extra probe
// after an empty probe acknowledged at its index can carry entries the first
// did not. Its own last entry is recorded when it is sent, so the delayed
// acknowledgement at the index the first probe checked does not answer it,
// and the countdown it re-armed keeps running.
func TestSnapshotResend_ExtraProbeCarryingEntriesRecordsThem(t *testing.T) {
	const wait, snap = 4, 10
	rm := newRemote(1, 8)
	rm.becomeSnapshot(snap, 1)
	rm.becomeProbe()
	rm.armSnapshotProbe(wait, snap, true)
	rm.noteSnapshotProbeAck(snap)
	for range wait - 1 {
		rm.tickSnapshotProbe()
	}
	if !rm.tickSnapshotProbe() || !rm.extraSnapshotProbe() {
		t.Fatalf("remote %s: no extra probe at the end of the countdown", rm)
	}
	// The extra probe is sent with the entries proposed meanwhile.
	rm.armSnapshotProbe(wait, snap+2, false)
	if rm.snapshotProbeTicks != wait || !rm.snapshotProbeExtra {
		t.Fatalf("remote %s: sending the extra probe changed its countdown (ticks %d, extra %v)",
			rm, rm.snapshotProbeTicks, rm.snapshotProbeExtra)
	}
	if rm.answersSnapshotProbe(snap) {
		t.Fatalf("acknowledgement at %d answers an extra probe carrying entries to %d", snap, snap+2)
	}
	if rm.answersSnapshotProbe(snap + 1) {
		t.Fatalf("acknowledgement at %d answers an extra probe carrying entries to %d", snap+1, snap+2)
	}
	if !rm.answersSnapshotProbe(snap + 2) {
		t.Fatalf("acknowledgement at %d does not answer the extra probe", snap+2)
	}
	// A later probe leaves the extra probe's record alone.
	rm.armSnapshotProbe(wait, snap+5, false)
	if !rm.answersSnapshotProbe(snap + 2) {
		t.Fatal("a later probe replaced the extra probe's record")
	}
}

// TestSnapshotRetrySurvivesLeadershipRegained pins how a leadership change
// treats the retry after a snapshot. A transfer still unfinished when the
// replica regains leadership owes the new term's first probe a retry, so an
// unanswered probe still ends in a snapshot; a retry armed in the previous
// term is not carried over.
func TestSnapshotRetrySurvivesLeadershipRegained(t *testing.T) {
	for _, tc := range []struct {
		name      string
		setup     func(rm *remote)
		wantRetry bool
	}{
		{"unfinished transfer owes the new term a retry",
			func(rm *remote) { rm.becomeSnapshot(1, 1) }, true},
		{"previous term's armed retry ends with it",
			func(rm *remote) {
				rm.becomeSnapshot(1, 1)
				rm.becomeProbe()
				rm.armSnapshotProbe(4, rm.next, false)
			}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTestRaft(1)
			electLeader(r)
			rm := r.remotes[2]
			tc.setup(rm)
			r.becomeFollower(r.term+1, 3)
			electLeader(r)
			if r.state != leader {
				t.Fatalf("state %v, want leader", r.state)
			}
			if rm.state != remoteProbe {
				t.Fatalf("remote state %v, want probe", rm.state)
			}
			retry := rm.snapshotProbeOwed || rm.snapshotProbeTicks > 0
			if retry != tc.wantRetry {
				t.Fatalf("retry owed %v ticks %d, want retry %v",
					rm.snapshotProbeOwed, rm.snapshotProbeTicks, tc.wantRetry)
			}
		})
	}
}
