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

// remoteTableState builds the leader of newResendLeader with follower 1's
// remote in one snapshot/probe state. latest is the index of the snapshot the
// leader sends when the retry after a snapshot expires.
type remoteTableState struct {
	name   string
	latest uint64
	build  func(t *testing.T, ld *raft, lr *testLogReader)
}

// remoteTableEvent is one input to follower 1's remote.
type remoteTableEvent struct {
	name  string
	apply func(t *testing.T, ld *raft)
}

// remoteTimer is the expected retry countdown after an event: none armed, just
// armed (the full interval), or armed and one tick down.
type remoteTimer int

const (
	timerOff remoteTimer = iota
	timerFull
	timerTicked
)

func (tm remoteTimer) ticks(ld *raft) int {
	full := snapshotAckWaitMultiplier * ld.electionTimeout
	switch tm {
	case timerFull:
		return full
	case timerTicked:
		return full - 1
	default:
		return 0
	}
}

// stepRemoteTable steps msg into the leader and drops what it sends.
func stepRemoteTable(t *testing.T, ld *raft, msg proto.Message) {
	t.Helper()
	if err := ld.step(msg); err != nil {
		t.Fatalf("step message type %d: %v", msg.Type, err)
	}
	ld.drainMessages()
}

// appendAck is follower 1's acknowledgement of an append up to index.
func appendAck(ld *raft, index uint64) proto.Message {
	return proto.Message{Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term, LogIndex: index}
}

// appendReject is follower 1's rejection of the append that checked index.
func appendReject(ld *raft, index, hint uint64) proto.Message {
	return proto.Message{
		Type: proto.ReplicateResp, From: 1, To: 2, Term: ld.term,
		Reject: true, LogIndex: index, Hint: hint,
	}
}

// Events. The leader's log holds 1 to 5 at term 2 and 6 at term 3; the
// snapshot it sends first is at 3 (at 6 for the empty-probe states).
var (
	evSnapshotExpiry = remoteTableEvent{"snapshot expiry", func(t *testing.T, ld *raft) {
		for range snapshotTransferTicks + 1 {
			ld.tickSnapshotWaits()
			ld.drainMessages()
			if ld.remotes[1].state != remoteSnapshot {
				return
			}
		}
		t.Fatalf("follower remote %s, the snapshot wait never expired", ld.remotes[1])
	}}
	// The follower answers the snapshot from its commit index, at the
	// snapshot's index, whether or not it installed it.
	evSnapshotAck = remoteTableEvent{"snapshot acknowledgement", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, appendAck(ld, 3))
	}}
	evFirstProbe = remoteTableEvent{"first probe sent", func(t *testing.T, ld *raft) {
		ld.sendAppend(1)
		ld.drainMessages()
	}}
	// A late acknowledgement of an append sent before the snapshot, arriving
	// before the probe after it is sent.
	evAckBeforeProbe = remoteTableEvent{"acknowledgement before the first probe", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, appendAck(ld, 5))
	}}
	evAckCovering = remoteTableEvent{"acknowledgement covering the probe", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, appendAck(ld, ld.log.lastIndex()))
	}}
	// Above the entry the probe checks (3) but short of the last it carries.
	evAckShort = remoteTableEvent{"acknowledgement short of the probe", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, appendAck(ld, 5))
	}}
	// At the entry the probe checks: the snapshot's late acknowledgement or
	// an older append's, which cannot be told from the probe's answer.
	evAckAtChecked = remoteTableEvent{"acknowledgement at the checked index", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, appendAck(ld, ld.remotes[1].snapshotProbeIndex))
	}}
	evRejectProbe = remoteTableEvent{"rejection of the probe", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, appendReject(ld, ld.remotes[1].snapshotProbeIndex, 3))
	}}
	// The follower rejects the append pipelined after the probe, which checked
	// 7, not the probe's 6.
	evRejectLater = remoteTableEvent{"rejection of a later pipelined append", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, appendReject(ld, 7, 6))
	}}
	evPropose = remoteTableEvent{"entry proposed and sent", func(t *testing.T, ld *raft) {
		stepRemoteTable(t, ld, refusalOrderPropose(proto.Entry{Type: proto.EntryNormal, Cmd: []byte("x")}))
	}}
	evTick = remoteTableEvent{"tick", func(t *testing.T, ld *raft) {
		ld.tickSnapshotWaits()
		ld.drainMessages()
	}}
)

// States, each built from the snapshot by the events above.
var (
	stSnapshotWait = remoteTableState{"snapshot wait", 5, func(t *testing.T, ld *raft, lr *testLogReader) {
		ld.sendSnapshot(1)
		ld.drainMessages()
	}}
	stProbeOwedByExpiry = remoteTableState{"probe before the first probe (expiry)", 5, func(t *testing.T, ld *raft, lr *testLogReader) {
		stSnapshotWait.build(t, ld, lr)
		evSnapshotExpiry.apply(t, ld)
	}}
	stProbeOwedByAck = remoteTableState{"probe before the first probe (acknowledgement)", 5, func(t *testing.T, ld *raft, lr *testLogReader) {
		stSnapshotWait.build(t, ld, lr)
		evSnapshotAck.apply(t, ld)
	}}
	stProbeOwedAfterEarlyAck = remoteTableState{"probe before the first probe, after an early acknowledgement", 5, func(t *testing.T, ld *raft, lr *testLogReader) {
		stProbeOwedByExpiry.build(t, ld, lr)
		evAckBeforeProbe.apply(t, ld)
	}}
	// Probe checking 3 and carrying 4 to 6.
	stProbeOutstanding = remoteTableState{"probe outstanding", 5, func(t *testing.T, ld *raft, lr *testLogReader) {
		stProbeOwedByExpiry.build(t, ld, lr)
		evFirstProbe.apply(t, ld)
	}}
	// The snapshot is at the leader's last index: the probe checks 6 and
	// carries nothing.
	stEmptyProbeOutstanding = remoteTableState{"empty probe outstanding", 6, func(t *testing.T, ld *raft, lr *testLogReader) {
		lr.snapshot = proto.Snapshot{Index: ld.log.lastIndex(), Term: ld.term, Membership: threeNodeMembership()}
		stProbeOutstanding.build(t, ld, lr)
	}}
	stReplicateArmed = remoteTableState{"replicate, retry armed, idle", 6, func(t *testing.T, ld *raft, lr *testLogReader) {
		stEmptyProbeOutstanding.build(t, ld, lr)
		evAckAtChecked.apply(t, ld)
	}}
	stReplicateInflight = remoteTableState{"replicate, retry armed, 7 in flight", 6, func(t *testing.T, ld *raft, lr *testLogReader) {
		stReplicateArmed.build(t, ld, lr)
		evPropose.apply(t, ld)
	}}
	stReplicatePipelined = remoteTableState{"replicate, retry armed, 7 and 8 in flight", 6, func(t *testing.T, ld *raft, lr *testLogReader) {
		stReplicateInflight.build(t, ld, lr)
		evPropose.apply(t, ld)
	}}
)

// resendRemoteTable runs two retry intervals, dropping every message, and
// returns the snapshots sent to follower 1.
func resendRemoteTable(ld *raft) []uint64 {
	var sent []uint64
	for range 2 * (snapshotAckWaitMultiplier*ld.electionTimeout + 1) {
		ld.tickSnapshotWaits()
		sent = append(sent, sentSnapshots(ld.drainMessages())...)
	}
	return sent
}

// TestRemoteSnapshotProbeStates pins the leader's view of a follower from a
// snapshot to replication. Every way out of the snapshot wait (expiry and
// acknowledgement) owes the retry; the first probe sent arms its timer; only
// an answer covering the probe (an acknowledgement covering its entries, or a
// rejection of the probe itself) settles it, while an older answer still moves
// match. Each row then drops every message for two retry intervals: resend
// says whether the leader sends its latest snapshot (once) in that time.
func TestRemoteSnapshotProbeStates(t *testing.T) {
	for _, tc := range []struct {
		from      remoteTableState
		event     remoteTableEvent
		state     remoteState
		probeSent bool // checked in probe only
		owed      bool
		timer     remoteTimer
		match     uint64
		resend    bool
	}{
		// A quiesced leader sends no probe, so nothing is unanswered.
		{stSnapshotWait, evSnapshotExpiry, remoteProbe, false, true, timerOff, 0, false},
		{stSnapshotWait, evSnapshotAck, remoteProbe, false, true, timerOff, 3, false},
		{stProbeOwedByExpiry, evFirstProbe, remoteProbe, true, false, timerFull, 0, true},
		{stProbeOwedByAck, evFirstProbe, remoteProbe, true, false, timerFull, 3, true},
		// #1597: an acknowledgement before the first probe moves match only;
		// the retry stays owed and the first probe arms it.
		{stProbeOwedByExpiry, evAckBeforeProbe, remoteProbe, false, true, timerOff, 5, false},
		{stProbeOwedAfterEarlyAck, evFirstProbe, remoteProbe, true, false, timerFull, 5, true},
		{stProbeOutstanding, evAckCovering, remoteReplicate, false, false, timerOff, 6, false},
		{stProbeOutstanding, evAckShort, remoteProbe, true, false, timerFull, 5, true},
		{stProbeOutstanding, evAckAtChecked, remoteProbe, true, false, timerFull, 3, true},
		{stProbeOutstanding, evRejectProbe, remoteProbe, true, false, timerOff, 0, false},
		{stProbeOutstanding, evTick, remoteProbe, true, false, timerTicked, 0, true},
		// The empty probe's answer cannot be told from an older append's: the
		// peer replicates with the retry armed, idle sends no snapshot, an
		// unacknowledged entry does, and its acknowledgement settles it.
		{stEmptyProbeOutstanding, evAckAtChecked, remoteReplicate, false, false, timerFull, 6, false},
		{stReplicateArmed, evTick, remoteReplicate, false, false, timerFull, 6, false},
		{stReplicateArmed, evPropose, remoteReplicate, false, false, timerFull, 6, true},
		{stReplicateInflight, evAckCovering, remoteReplicate, false, false, timerOff, 7, false},
		// #1597: a rejection of a later append does not answer the probe.
		{stReplicatePipelined, evRejectLater, remoteProbe, true, false, timerFull, 6, true},
	} {
		t.Run(tc.from.name+"/"+tc.event.name, func(t *testing.T) {
			ld, lr := newResendLeader(t)
			rm := ld.remotes[1]
			tc.from.build(t, ld, lr)
			tc.event.apply(t, ld)

			if rm.state != tc.state || (tc.state == remoteProbe && rm.probeSent != tc.probeSent) {
				t.Fatalf("follower remote %s probe sent %v, want %s probe sent %v",
					rm, rm.probeSent, tc.state, tc.probeSent)
			}
			if rm.snapshotProbeOwed != tc.owed {
				t.Fatalf("retry owed %v, want %v", rm.snapshotProbeOwed, tc.owed)
			}
			if want := tc.timer.ticks(ld); rm.snapshotProbeTicks != want {
				t.Fatalf("retry timer %d, want %d", rm.snapshotProbeTicks, want)
			}
			if rm.match != tc.match {
				t.Fatalf("match %d, want %d", rm.match, tc.match)
			}

			lr.snapshot = proto.Snapshot{Index: tc.from.latest, Term: 2, Membership: threeNodeMembership()}
			if tc.from.latest == ld.log.lastIndex() {
				lr.snapshot.Term = ld.term
			}
			sent := resendRemoteTable(ld)
			if tc.resend && !slices.Equal(sent, []uint64{tc.from.latest}) {
				t.Fatalf("snapshots sent %v, want the latest, [%d]", sent, tc.from.latest)
			}
			if !tc.resend && len(sent) != 0 {
				t.Fatalf("snapshots sent %v, want none", sent)
			}
		})
	}
}

// TestSnapshotRetrySurvivesLeadershipRegained pins how a leadership change
// treats the retry after a snapshot (#1657). A transfer still unfinished when
// the replica regains leadership owes the new term's first probe a retry, so
// an unanswered probe still ends in a snapshot; a retry armed in the previous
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
				rm.armSnapshotProbe(4, rm.next)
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
