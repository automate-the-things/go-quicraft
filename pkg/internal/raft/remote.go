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
	"fmt"
	"log/slog"
)

// remoteState represents the replication state for a remote peer.
// Each follower tracked by the leader is in exactly one of these states.
type remoteState uint8

const (
	// remoteReplicate indicates the peer is actively receiving appends.
	// The leader sends entries optimistically using a sliding window
	// controlled by the inflights tracker.
	remoteReplicate remoteState = iota

	// remoteProbe indicates the leader is probing to find the peer's
	// correct next index. Only one message is in-flight at a time;
	// the leader waits for a response before sending the next probe.
	remoteProbe

	// remoteSnapshot indicates the leader is sending a snapshot to
	// the peer because it has fallen too far behind (its next index
	// is below the compacted log boundary).
	remoteSnapshot
)

// remoteStateNames provides human-readable names for remote states.
var remoteStateNames = [...]string{
	remoteReplicate: "Replicate",
	remoteProbe:     "Probe",
	remoteSnapshot:  "Snapshot",
}

// String returns the human-readable name of the remote state.
func (s remoteState) String() string {
	if int(s) < len(remoteStateNames) {
		return remoteStateNames[s]
	}
	return fmt.Sprintf("Unknown(%d)", s)
}

// remote tracks the replication progress of a single follower as seen
// by the leader. It implements a state machine with three states that
// govern how the leader sends entries to this peer.
type remote struct {
	// match is the highest log index known to be replicated on this peer.
	match uint64
	// next is the next log index to send to this peer.
	next uint64
	// state is the current replication state for this peer.
	state remoteState
	// active indicates whether this peer has responded recently.
	// Used by the leader's checkQuorum mechanism.
	active bool
	// inflights tracks in-flight append messages for flow control.
	inflights *inflights

	// snapshotIndex is the log index of the snapshot being sent to
	// this peer. Only meaningful when state is remoteSnapshot.
	snapshotIndex uint64

	// snapshotSeq identifies the specific transfer attempt in flight
	// (raft.nextSnapshotSeq). A SnapshotStatus report is only honored
	// when its sequence matches: the snapshot index alone cannot
	// disambiguate a RE-SENT snapshot at the same index, so a late
	// status from a superseded same-index attempt could otherwise arm
	// the countdown (or force a backoff) for the newer in-flight
	// stream. Only meaningful when state is remoteSnapshot.
	snapshotSeq uint64

	// snapshotWaitTicks is the countdown to the fallback to probe. It is
	// armed when the transfer starts (snapshotTransferTicks) and set again
	// when the transfer reports its outcome; see snapshotDone. Only
	// meaningful when state is remoteSnapshot; zero means no countdown is
	// armed.
	snapshotWaitTicks int

	// snapshotRetry records that the transfer was reported failed, so that
	// snapshotWaitTicks is a retry backoff and no snapshot is on its way. Only
	// meaningful when state is remoteSnapshot.
	snapshotRetry bool

	// probeSent indicates whether a probe message has been sent and
	// the leader is waiting for a response. Only meaningful when
	// state is remoteProbe.
	probeSent bool

	// snapshotProbeOwed records that the peer left the snapshot wait for
	// probe, by expiry or by acknowledgement (becomeProbe), and the retry
	// countdown is armed at the first probe sent (see armSnapshotProbe).
	// Only meaningful when state is remoteProbe.
	snapshotProbeOwed bool

	// snapshotProbeTicks is the countdown armed at the first probe sent
	// after the peer left the snapshot wait (see armSnapshotProbe). Only
	// meaningful when state is remoteProbe; zero means none is armed.
	snapshotProbeTicks int

	// snapshotProbeLast is the index of the last entry the probe that armed
	// the countdown carried, or the index it checked when it carried none:
	// only an answer at or above it settles the retry
	// (answersSnapshotProbe). Only meaningful while snapshotProbeTicks > 0.
	snapshotProbeLast uint64

	// snapshotProbeEmpty records that the probe that armed the countdown
	// carried no entries, so snapshotProbeLast is the index it checked: an
	// acknowledgement at that index may be the snapshot's own, delayed, and
	// proves nothing about the probe (see answersSnapshotProbe).
	snapshotProbeEmpty bool

	// snapshotProbeHeard records that such an acknowledgement came while
	// the countdown ran: at its end the leader sends one more probe, not the
	// snapshot (see extraSnapshotProbe).
	snapshotProbeHeard bool

	// snapshotProbeExtra records that the countdown runs for that one more
	// probe: an acknowledgement at or above the checked index answers it,
	// and at its end, unanswered, the leader sends the snapshot.
	snapshotProbeExtra bool

	// snapshotProbeExtraUnsent records that the extra probe is owed but not
	// yet sent: when it is (armSnapshotProbe), snapshotProbeLast and
	// snapshotProbeEmpty take its values, so an acknowledgement is matched
	// against the probe actually sent, which may carry entries the first
	// did not.
	snapshotProbeExtraUnsent bool

	// snapshotProbeWait is the length of the countdown, kept to re-arm it
	// for the extra probe.
	snapshotProbeWait int
}

// newRemote creates a new remote tracker for a follower. The peer starts
// in the probe state with the given next index and an inflights tracker
// of the given capacity.
func newRemote(next uint64, maxInflight int) *remote {
	return &remote{
		next:      next,
		state:     remoteProbe,
		inflights: newInflights(maxInflight),
	}
}

// String returns a human-readable representation of the remote state.
// snapshotwait is the number of leader ticks left before a peer in Snapshot
// state falls back to probe, both while the transfer is in flight and after
// its outcome was reported; it is 0 in every other state.
func (r *remote) String() string {
	return fmt.Sprintf("match:%d,next:%d,state:%s,snapshot:%d,snapshotwait:%d",
		r.match, r.next, r.state, r.snapshotIndex, r.snapshotWaitTicks)
}

// becomeReplicate transitions to the replicate state. The next index
// is set to match+1 and the inflights tracker is reset. This is called
// when the leader has confirmed the peer's log position and can begin
// optimistic replication.
func (r *remote) becomeReplicate() {
	r.state = remoteReplicate
	r.next = r.match + 1
	r.snapshotIndex = 0
	r.snapshotSeq = 0
	r.snapshotWaitTicks = 0
	r.snapshotProbeTicks = 0
	r.snapshotProbeOwed = false
	r.clearSnapshotProbeAcks()
	r.probeSent = false
	r.inflights.reset()
}

// becomeProbe transitions to the probe state. The next index is set
// based on the current state:
//   - From snapshot state: next = max(match+1, snapshotIndex+1)
//   - From other states: next = match+1
//
// The inflights tracker is reset and probeSent is cleared. Leaving the
// snapshot wait, by its expiry or by an acknowledgement, owes the retry
// countdown (see armSnapshotProbe); entering probe from any other state owes
// none.
func (r *remote) becomeProbe() {
	fromSnapshot := r.state == remoteSnapshot
	if fromSnapshot {
		// When transitioning from snapshot, advance next past the
		// snapshot index if it exceeds match+1, since the peer will
		// have the snapshot data up to snapshotIndex.
		pendingSnapshot := r.snapshotIndex
		r.state = remoteProbe
		r.next = max(r.match+1, pendingSnapshot+1)
	} else {
		r.state = remoteProbe
		r.next = r.match + 1
	}
	r.snapshotIndex = 0
	r.snapshotSeq = 0
	r.snapshotWaitTicks = 0
	r.snapshotProbeTicks = 0
	r.snapshotProbeOwed = fromSnapshot
	r.clearSnapshotProbeAcks()
	r.probeSent = false
	r.inflights.reset()
}

// snapshotTransferTicks bounds how long a transfer may sit in remoteSnapshot
// with no status report before the peer falls back to probe.
//
// remoteSnapshot is the only state whose isPaused() is unconditionally true,
// so becomeSnapshot arms the countdown on entry: snapshotWaitTicks == 0 is
// tickSnapshotWait's sentinel for "do not count down". SnapshotStatus, which
// sets the countdown again, is a one-shot control message with no
// protocol-level retransmission — deliverSnapshotControl gives it 5 attempts
// at 100ms and then discards it. Without this bound, losing it (the leader's
// own inbox saturated for half a second, which is exactly the load that made
// the follower fall behind) would leave a peer that never acknowledges the
// snapshot paused for the rest of the term, its match frozen and out of the
// commit quorum.
//
// The bound is a backstop, not a schedule: a real status report overwrites it
// (snapshotDone/snapshotFailed SET this field rather than adding to it). It
// fires when the report is lost, and also when the transfer is merely slower
// than the bound: nothing cancels the stream, which keeps running in the host
// while the remote falls back to probe. A follower still behind rejects that
// probe and the leader asks for a snapshot again. The host does not open a
// second stream to the same replica while one runs; it reports the request
// rejected, the remote waits out its retry countdown, and the next request
// after the running transfer ended starts a new one. The running transfer's
// own report carries the older snapshotSeq and is ignored as stale.
const snapshotTransferTicks = 60

// becomeSnapshot transitions to the snapshot state, recording the index
// of the snapshot being sent and the sequence identifying this transfer
// attempt (see snapshotSeq). The inflights tracker is reset.
func (r *remote) becomeSnapshot(snapshotIndex, seq uint64) {
	r.state = remoteSnapshot
	r.snapshotIndex = snapshotIndex
	r.snapshotSeq = seq
	// Arm the backstop countdown rather than leaving the sentinel 0. Expiry
	// runs through tickSnapshotWaits -> becomeProbe, which re-derives
	// next = max(match+1, snapshotIndex+1) and resumes the normal retry path.
	r.snapshotWaitTicks = snapshotTransferTicks
	r.snapshotRetry = false
	r.snapshotProbeTicks = 0
	r.snapshotProbeOwed = false
	r.clearSnapshotProbeAcks()
	r.probeSent = false
	r.inflights.reset()
}

// update updates the match and next indices after a successful append
// response. Returns true if the match index was actually advanced.
func (r *remote) update(index uint64) bool {
	updated := false
	if r.match < index {
		r.match = index
		updated = true
	}
	if r.next < index+1 {
		r.next = index + 1
	}
	return updated
}

// optimisticUpdate advances the next index optimistically during
// replication. Unlike update, this does not change the match index
// because the entries have not been acknowledged yet.
func (r *remote) optimisticUpdate(index uint64) {
	r.next = index + 1
}

// respondedTo records that the peer has responded to a message. In
// probe state, this transitions to replicate since we now know the
// peer's position. In snapshot state, this transitions to probe if
// the match has caught up to or passed the snapshot index.
func (r *remote) respondedTo() {
	switch r.state {
	case remoteProbe:
		r.becomeReplicate()
	case remoteSnapshot:
		if r.match >= r.snapshotIndex {
			r.becomeProbe()
		}
	default:
		// In replicate state, nothing to do.
	}
}

// declineFrom handles a rejected append at the given rejected index.
// The hintIndex is the follower's min(msg.LogIndex, lastIndex), used
// for index-based backtracking in probe and snapshot state:
// next = min(rejectedIndex, hintIndex+1), at least 1. In replicate state
// the hint is not used and next falls back to match+1.
// This gives O(entries) convergence, matching the dragonboat reference
// implementation's decreaseTo(rejected, last) formula.
//
// Returns true if the rejection was accepted, even when next keeps its
// value (false means the rejection was stale and should be ignored).
func (r *remote) declineFrom(rejectedIndex, hintIndex uint64) bool {
	if r.state == remoteReplicate {
		// In replicate state, a rejection means our optimistic next
		// was wrong. Fall back to match+1 which is known safe.
		if rejectedIndex <= r.match {
			// Stale rejection -- the entry was already matched.
			return false
		}
		r.next = r.match + 1
		return true
	}
	// In probe/snapshot state, use the hint to skip backward.
	// The rejection must be for next-1 (the index we actually sent).
	if r.next-1 != rejectedIndex {
		// Stale rejection.
		return false
	}
	// Use the hint: next = min(rejectedIndex, hintIndex+1), but never
	// below 1 since log indices start at 1.
	r.next = max(1, min(rejectedIndex, hintIndex+1))
	r.probeSent = false
	return true
}

// isPaused returns whether sending to this peer should be paused.
//   - Probe: paused if a probe has already been sent (waiting for response)
//   - Snapshot: always paused — during the transfer AND during the
//     post-outcome ack/retry wait (see snapshotDone/snapshotFailed)
//   - Replicate: paused if the inflights window is full
func (r *remote) isPaused() bool {
	switch r.state {
	case remoteProbe:
		return r.probeSent
	case remoteReplicate:
		return r.inflights.full()
	case remoteSnapshot:
		return true
	default:
		slog.Error("remote: unexpected state, treating as paused", "state", r.state)
		return true
	}
}

// snapshotDone records that the snapshot TRANSFER completed successfully.
// The peer stays paused in remoteSnapshot: transfer completion only means
// the bytes arrived — the peer's raft layer may still be restoring, and
// probing it before it acknowledges (ReplicateResp with LogIndex >=
// snapshotIndex, via respondedTo) draws a rejection that backtracks next
// into compacted territory and triggers a redundant snapshot re-send.
// Instead, arm a countdown of waitTicks leader ticks as a liveness
// fallback: if the ack never arrives (peer crashed, message lost),
// tickSnapshotWait expires the wait and the peer falls back to probe so
// the normal retry path resumes. This mirrors the dragonboat reference's
// wait state + delayed snapshot ack. This is the canonical description of
// the post-transfer wait; other sites reference it.
//
// waitTicks must be positive: zero collides with the "no countdown armed"
// sentinel and would leave the peer paused forever, so it is clamped to 1
// (immediate expiry on the next tick) rather than silently never expiring.
func (r *remote) snapshotDone(waitTicks int) {
	r.snapshotWaitTicks = max(1, waitTicks)
}

// snapshotFailed records that the snapshot transfer failed. The peer stays
// paused in remoteSnapshot with the countdown armed as a retry backoff:
// probing immediately would draw a rejection that backtracks into compacted
// territory and re-stream the full snapshot with zero pause, so a
// persistently failing transfer (unreachable peer, full receiver disk)
// would saturate the leader's uplink with back-to-back streams. Expiry
// falls back to probe, resuming the retry path. Same clamp rationale as
// snapshotDone.
func (r *remote) snapshotFailed(waitTicks int) {
	r.snapshotWaitTicks = max(1, waitTicks)
	r.snapshotRetry = true
}

// snapshotInTransfer reports whether a snapshot is on its way to the peer or
// waits for its acknowledgement, within the time limits of snapshotWaitTicks.
func (r *remote) snapshotInTransfer() bool {
	return r.state == remoteSnapshot && !r.snapshotRetry
}

// tickSnapshotWait advances the snapshot ack/retry countdown by one leader
// tick. Returns true when the countdown expires, meaning the peer did not
// acknowledge the snapshot in time (the transfer may still be in flight) and
// the caller should fall back to probe. Returns false when no countdown is
// armed or ticks remain.
func (r *remote) tickSnapshotWait() bool {
	if r.state != remoteSnapshot || r.snapshotWaitTicks == 0 {
		return false
	}
	r.snapshotWaitTicks--
	return r.snapshotWaitTicks == 0
}

// armSnapshotProbe is called when a probe is sent, with last the index of the
// last entry it carried (the index it checked when it carried none). On a
// peer that owes the retry countdown (becomeProbe from the snapshot wait) it
// arms one of waitTicks leader ticks and records last; later probes leave it
// running. The extra probe (extraSnapshotProbe) records its own last and
// empty when it is sent, leaving the countdown it re-armed. The probe that follows a snapshot checks the
// entry at the snapshot's index; a follower that refused the snapshot because
// it cannot read its term there cannot answer that probe either, and
// heartbeats keep re-sending it. If no accepted answer arrives before the
// countdown expires (tickSnapshotProbe), the leader sends its latest snapshot
// again. An accepted answer to the probe (snapshotProbeAnswered), or leaving
// probe, disarms it; a stale rejection does not. empty records that the probe
// carried no entries, so last is the index it checked (see
// answersSnapshotProbe and noteSnapshotProbeAck). Same clamp rationale as
// snapshotDone.
func (r *remote) armSnapshotProbe(waitTicks int, last uint64, empty bool) {
	if r.snapshotProbeExtraUnsent {
		// The extra probe (extraSnapshotProbe) is being sent: its countdown
		// is already armed, and what it carries is recorded.
		r.snapshotProbeExtraUnsent = false
		r.snapshotProbeLast = last
		r.snapshotProbeEmpty = empty
		return
	}
	if !r.snapshotProbeOwed {
		return
	}
	r.snapshotProbeOwed = false
	r.snapshotProbeWait = max(1, waitTicks)
	r.snapshotProbeTicks = r.snapshotProbeWait
	r.snapshotProbeLast = last
	r.snapshotProbeEmpty = empty
	r.snapshotProbeHeard = false
	r.snapshotProbeExtra = false
}

// snapshotProbeAnswered disarms the retry countdown, owed or running: the
// peer gave an accepted answer to an append (a success, or a rejection
// declineRemote accepts).
func (r *remote) snapshotProbeAnswered() {
	r.snapshotProbeOwed = false
	r.snapshotProbeTicks = 0
	r.clearSnapshotProbeAcks()
}

// clearSnapshotProbeAcks forgets what the acknowledgements of an empty probe
// after a snapshot recorded (see noteSnapshotProbeAck, extraSnapshotProbe).
func (r *remote) clearSnapshotProbeAcks() {
	r.snapshotProbeEmpty = false
	r.snapshotProbeHeard = false
	r.snapshotProbeExtra = false
	r.snapshotProbeExtraUnsent = false
}

// answersSnapshotProbe reports whether a successful append response
// acknowledging index answers the probe after a snapshot. Once the probe is
// sent (armSnapshotProbe), only an acknowledgement covering the entries it
// carried answers it. Before it is sent (the retry still owed) no success
// answers it: the only acknowledgements that can arrive then answer the
// snapshot or an earlier append (a duplicate snapshot acknowledgement among
// them), and settling the retry on one would move the peer to replicate with
// no fallback timer armed for the probe it has not yet received (#1651). The
// caller still moves match with such an acknowledgement, but it must neither
// disarm the retry nor move the peer to replicate. With no retry owed or
// armed every success answers.
func (r *remote) answersSnapshotProbe(index uint64) bool {
	if r.state != remoteProbe || (!r.snapshotProbeOwed && r.snapshotProbeTicks == 0) {
		return true
	}
	if r.snapshotProbeTicks == 0 {
		return false
	}
	if index != r.snapshotProbeLast {
		return index > r.snapshotProbeLast
	}
	// An empty probe acknowledged at the index it checks: the snapshot's own
	// acknowledgement, delayed, carries the same index, so it answers only
	// the extra probe (noteSnapshotProbeAck, extraSnapshotProbe).
	return !r.snapshotProbeEmpty || r.snapshotProbeExtra
}

// noteSnapshotProbeAck records a successful append response that did not
// answer the probe after a snapshot (answersSnapshotProbe). One at the index
// an empty probe checks may answer the probe or be the snapshot's delayed
// acknowledgement; it leaves the countdown running, and at its end the
// leader sends one more probe rather than the snapshot (extraSnapshotProbe).
// On an idle shard no later entry comes, so a follower that holds the
// snapshot can only ever acknowledge that index: without the extra probe the
// leader would send it the snapshot again at every expiry.
func (r *remote) noteSnapshotProbeAck(index uint64) {
	if r.state == remoteProbe && r.snapshotProbeTicks > 0 && r.snapshotProbeEmpty &&
		!r.snapshotProbeExtra && index == r.snapshotProbeLast {
		r.snapshotProbeHeard = true
	}
}

// extraSnapshotProbe is called when the countdown expires
// (tickSnapshotProbe). If an acknowledgement at the index an empty probe
// checks came while it ran (noteSnapshotProbeAck) and no extra probe was sent
// yet, it re-arms the countdown for one more probe, clears probeSent so that
// probe can be sent, and returns true: the caller sends the probe, not the
// snapshot. When the probe is sent, armSnapshotProbe records the index of its
// last entry (the index it checks when it carries none), which may be above
// the first probe's. An acknowledgement at or above that index then answers
// it; none, and the next expiry sends the snapshot.
func (r *remote) extraSnapshotProbe() bool {
	if !r.snapshotProbeHeard || r.snapshotProbeExtra {
		return false
	}
	r.snapshotProbeHeard = false
	r.snapshotProbeExtra = true
	r.snapshotProbeExtraUnsent = true
	r.snapshotProbeTicks = r.snapshotProbeWait
	r.probeSent = false
	return true
}

// tickSnapshotProbe advances the countdown armed by armSnapshotProbe by one
// leader tick. Returns true when it expires with the peer still in probe,
// meaning the probe after a snapshot went unanswered.
func (r *remote) tickSnapshotProbe() bool {
	if r.state != remoteProbe || r.snapshotProbeTicks == 0 {
		return false
	}
	r.snapshotProbeTicks--
	return r.snapshotProbeTicks == 0
}

// isActive returns whether the peer is considered active (has responded
// recently). Used by the leader's checkQuorum mechanism.
func (r *remote) isActive() bool {
	return r.active
}

// setActive marks the peer as active.
func (r *remote) setActive() {
	r.active = true
}

// setNotActive marks the peer as not active.
func (r *remote) setNotActive() {
	r.active = false
}
