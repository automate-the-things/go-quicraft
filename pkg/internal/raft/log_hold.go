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
	"log/slog"
	"math"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// LogHoldReader is the optional part of a LogReader that hands raft the log
// hold saved for this replica (logdb.LogHold). A reader without it has no
// saved hold. logdb.LogReader implements it.
type LogHoldReader interface {
	// LogHold returns the saved hold; the bool reports whether there is one.
	// An error fails the construction of the replica.
	LogHold() (logdb.LogHold, bool, error)
}

// logHoldState is a replica's log hold: the replica has evidence that it
// lost log entries it may have acknowledged, so it grants no vote, starts no
// campaign and refuses a leadership transfer until the hold ends. A held
// replica still follows its leader: it takes appends, heartbeats and
// snapshots.
//
// The hold is durable before any answer that follows the step that set it:
// the update that carries the hard state of that step carries the hold too,
// and the commit worker saves the hold before the hard state and sends the
// ordered answers after both (see proto.Update.LogHold).
//
// "Log hold" is not the sealed-barrier hold of the engine (an update kept
// back by a sealed barrier); the two are unrelated.
type logHoldState struct {
	// hold is the hold in force; Index is 0 when the replica is not held.
	hold logdb.LogHold
	// durable reports that hold is on disk.
	durable bool
	// ending reports that the end of the hold was asked for: the next
	// update carries it, and the replica stays held until that update has
	// been committed with the end on disk.
	ending bool
	// startTicks counts election ticks since construction, up to
	// emptyLogLeaderWindow. An empty-log replica ignores leader messages
	// while it is below the window.
	startTicks int
}

// held reports whether the replica is held.
func (h *logHoldState) held() bool {
	return h.hold.Index != 0
}

// unsaved reports whether the hold is not yet on disk.
func (h *logHoldState) unsaved() bool {
	return h.held() && !h.durable
}

// logHeld reports whether this replica is held.
func (r *raft) logHeld() bool {
	return r.logHold.held()
}

// loadLogHold puts a saved hold in force at construction. A reader that
// keeps no hold leaves the replica unheld.
func (r *raft) loadLogHold(lr LogReader) error {
	hr, ok := lr.(LogHoldReader)
	if !ok {
		return nil
	}
	hold, held, err := hr.LogHold()
	if err != nil {
		return err
	}
	if held {
		r.logHold.hold = hold
		r.logHold.durable = true
	}
	return nil
}

// logHoldOnRecoveryClamp holds the replica when newRaftLog lowered a
// recovered commit index above the recovered log.
func (r *raft) logHoldOnRecoveryClamp() {
	if r.log.recoveryClamp.Applied() {
		r.setLogHold(logdb.LogHoldCauseCommitAboveLog)
	}
}

// setLogHold holds the replica for cause. A new hold has no known target:
// Index math.MaxUint64 and Term 0. It is saved by the next update. An
// existing hold is kept as it is.
func (r *raft) setLogHold(cause uint64) {
	if r.logHold.held() {
		return
	}
	r.logHold.hold = logdb.LogHold{Index: math.MaxUint64, Cause: cause}
	r.logHold.durable = false
	r.logHold.ending = false
	slog.Error("replica held: it may have lost log entries it acknowledged; it grants no vote and starts no campaign",
		"shard", r.shardID,
		"replica", r.replicaID,
		"cause", cause,
		"term", r.term,
		"last_index", r.log.lastIndex(),
		"committed", r.log.committed)
}

// endLogHold asks for the end of a durable hold. The replica stays held
// until the update that carries the end has been committed (Peer.Commit).
func (r *raft) endLogHold() bool {
	if !r.logHold.held() || !r.logHold.durable {
		return false
	}
	r.logHold.ending = true
	return true
}

// logHoldOwed reports whether the next update owes the commit worker a log
// hold to save or the end of one.
func (r *raft) logHoldOwed() bool {
	return r.logHold.unsaved() || r.logHold.ending
}

// offerLogHold puts a log hold not yet on disk into u, and, when withEnd is
// set and the hold is durable, the end that was asked for. It is offered
// again by every update until an update that carried it is committed, so an
// update that is discarded gives it back.
func (r *raft) offerLogHold(u *proto.Update, withEnd bool) {
	switch {
	case r.logHold.unsaved():
		u.LogHold = proto.LogHold{
			Index: r.logHold.hold.Index,
			Term:  r.logHold.hold.Term,
			Cause: r.logHold.hold.Cause,
		}
	case withEnd && r.logHold.ending:
		u.LogHoldEnd = true
	}
}

// logHoldCommitted records what a committed update carried: the hold it
// saved is durable, and the end it carried releases the replica. The end is
// taken only when it is still asked for and the commit worker kept it, which
// it does only once the end is on disk.
func (r *raft) logHoldCommitted(u *proto.Update) {
	if u.LogHold.Index != 0 && r.logHold.unsaved() &&
		u.LogHold.Index == r.logHold.hold.Index &&
		u.LogHold.Term == r.logHold.hold.Term &&
		u.LogHold.Cause == r.logHold.hold.Cause {
		r.logHold.durable = true
	}
	if u.LogHoldEnd && r.logHold.ending && r.logHold.durable {
		slog.Warn("replica hold ended",
			"shard", r.shardID,
			"replica", r.replicaID,
			"cause", r.logHold.hold.Cause,
			"term", r.term,
			"last_index", r.log.lastIndex())
		r.logHold = logHoldState{startTicks: r.logHold.startTicks}
	}
}

// tickLogHold advances the start window of the empty-log rule.
func (r *raft) tickLogHold() {
	if r.logHold.startTicks < r.emptyLogLeaderWindow() {
		r.logHold.startTicks++
	}
}

// emptyLogLeaderWindow is the number of ticks after construction during
// which an empty-log replica ignores leader messages: two election timeouts.
// By then a deposed leader has stepped down (CheckQuorum).
func (r *raft) emptyLogLeaderWindow() int {
	return 2 * r.electionTimeout
}

// emptyLogRuleApplies reports whether the empty-log rule binds this replica:
// a voter whose log ends at or below index 1, the bootstrap entry. An
// observer never votes and is never held by it.
func (r *raft) emptyLogRuleApplies() bool {
	return !r.isObserver && r.log.lastIndex() <= 1
}

// emptyLogCause is the cause of a hold set by the empty-log rule.
func (r *raft) emptyLogCause() uint64 {
	if r.joining {
		return logdb.LogHoldCauseNewReplica
	}
	return logdb.LogHoldCauseEmptyDirectory
}

// logHoldRefusesVote reports whether the log hold refuses msg, a vote or
// pre-vote request, transfer votes included. A held replica refuses every
// one. An empty-log replica grants only a candidate whose log also ends at
// or below index 1; a longer candidate log is evidence that this replica
// lost its log, and holds it at once.
func (r *raft) logHoldRefusesVote(msg proto.Message) bool {
	if r.logHold.held() {
		return true
	}
	if r.emptyLogRuleApplies() && msg.LogIndex > 1 {
		r.setLogHold(r.emptyLogCause())
		return true
	}
	return false
}

// logHoldAllowsVote returns whether msg, a vote or pre-vote request that the
// other vote rules grant (granted), is still granted under the log hold. It
// asks the hold in either case, because a longer candidate log is evidence of
// a lost log even when the vote is refused for another reason.
func (r *raft) logHoldAllowsVote(msg proto.Message, granted bool) bool {
	refused := r.logHoldRefusesVote(msg)
	if refused && granted {
		slog.Warn("vote refused: this replica is held",
			"shard", r.shardID,
			"replica", r.replicaID,
			"candidate", msg.From,
			"term", r.term,
			"msg_term", msg.Term,
			"pre_vote", msg.Type == proto.RequestPreVote)
	}
	return granted && !refused
}

// logHoldDropsLeaderMessage reports whether the empty-log rule drops msg, a
// message from a leader, before anything of it is processed. An empty-log
// replica ignores leader messages during its start window, unless it voted
// for that leader in that term. After the window a leader message is
// evidence that this replica lost its log: it holds the replica and is
// processed no further. A held replica follows its leader.
func (r *raft) logHoldDropsLeaderMessage(msg proto.Message) bool {
	switch msg.Type {
	case proto.Replicate, proto.Heartbeat, proto.InstallSnapshot:
	default:
		return false
	}
	if r.logHold.held() || msg.Term < r.term || !r.emptyLogRuleApplies() {
		return false
	}
	if msg.Term == r.term && r.vote == msg.From {
		return false
	}
	if r.logHold.startTicks < r.emptyLogLeaderWindow() {
		slog.Debug("empty-log replica ignored a leader message during its start window",
			"shard", r.shardID,
			"replica", r.replicaID,
			"from", msg.From,
			"type", proto.MessageTypeName(msg.Type),
			"msg_term", msg.Term,
			"term", r.term)
		return true
	}
	r.setLogHold(r.emptyLogCause())
	return true
}

// logHoldOnHeartbeat holds the replica when a leader's heartbeat names a
// commit index above its last index. The leader caps that value at what this
// replica acknowledged, so it proves that acknowledged entries were lost.
// The heartbeat is then processed no further.
func (r *raft) logHoldOnHeartbeat(msg proto.Message) bool {
	if r.logHold.held() || msg.Commit <= r.log.lastIndex() {
		return false
	}
	r.setLogHold(logdb.LogHoldCauseLostAcknowledged)
	return true
}
