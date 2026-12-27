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
	"sync/atomic"
)

// catchUpRounds is the number of rounds in which the leader brings a new server
// up to date before it may vote (Raft thesis, section 4.2.1).
const catchUpRounds = 10

var (
	// ErrCatchUp is the sentinel form of CatchUpError.
	ErrCatchUp = errors.New("raft: new server not caught up")

	// ErrCatchUpLeaderChanged ends a catch-up whose leader lost its
	// leadership.
	ErrCatchUpLeaderChanged = errors.New("raft: leader changed during catch-up")

	// ErrCatchUpNotObserver ends the catch-up of a replica that is not, or no
	// longer, a non-voting member.
	ErrCatchUpNotObserver = errors.New("raft: replica to catch up is not a non-voting member")

	// errCatchUpCancelled ends a catch-up nobody waits for any more.
	errCatchUpCancelled = errors.New("raft: catch-up cancelled")
)

// CatchUpError reports a new server the leader gave up catching up. It matches
// ErrCatchUp with errors.Is.
type CatchUpError struct {
	// ReplicaID is the new server.
	ReplicaID uint64

	// Rounds is the number of rounds the new server completed.
	Rounds uint64

	// Match is the last log index the leader knows the new server holds, and
	// LastIndex the last index of the leader's own log.
	Match     uint64
	LastIndex uint64

	// Stalled is set when the new server made no progress for an election
	// timeout, and clear when its last round took too long.
	Stalled bool
}

// Error returns a human-readable description.
func (e *CatchUpError) Error() string {
	reason := "its last round took an election timeout or longer"
	if e.Stalled {
		reason = "it made no progress for an election timeout"
	}
	return fmt.Sprintf("raft: replica %d not caught up: %s (rounds %d of %d, match %d, last index %d)",
		e.ReplicaID, reason, e.Rounds, catchUpRounds, e.Match, e.LastIndex)
}

// Is reports whether target is ErrCatchUp.
func (e *CatchUpError) Is(target error) bool {
	return target == ErrCatchUp
}

// CatchUp is one attempt to bring a non-voting member up to date with the
// leader's log so that it can be made a voter. The leader measures it in its
// own ticks (raft.tickCatchUps).
//
// Cancel and Done are safe from any goroutine. Every other field belongs to the
// goroutine that ticks the Peer.
type CatchUp struct {
	replicaID uint64
	cancelled atomic.Bool
	done      chan error

	// begun is set once the leader has found the member in its configuration,
	// and term is the term in which it first looked.
	begun bool
	term  uint64

	// heard is set once the member has answered since the attempt began. A
	// match the leader learnt earlier says nothing about whether the member
	// still runs, so no round ends before it.
	heard bool

	// rounds counts the completed rounds. target is the last index of the
	// leader's log when the current round began, and roundTicks the ticks
	// since.
	rounds     uint64
	target     uint64
	roundTicks int

	// match is the highest match seen, and idleTicks the ticks since the
	// member last made progress.
	match     uint64
	idleTicks int
}

// NewCatchUp returns an attempt to catch up replicaID, to be handed to
// Peer.StartCatchUp once.
func NewCatchUp(replicaID uint64) *CatchUp {
	return &CatchUp{replicaID: replicaID, done: make(chan error, 1)}
}

// Cancel ends the attempt at the leader's next tick. The member stays a
// non-voting member.
func (c *CatchUp) Cancel() {
	c.cancelled.Store(true)
}

// Done delivers the outcome once: nil when the member is caught up and the
// leader accepts a membership change, a *CatchUpError when the leader gave up,
// ErrCatchUpLeaderChanged or ErrCatchUpNotObserver.
func (c *CatchUp) Done() <-chan error {
	return c.done
}

// StartCatchUp begins c at the next Tick. The caller must exclude Tick, which
// the engine does by holding node.raftMu.
func (p *Peer) StartCatchUp(c *CatchUp) {
	p.r.catchUps = append(p.r.catchUps, c)
}

// tickCatchUps advances every running catch-up by one tick and delivers the
// outcome of each that ended. It runs on every replica, so that a deposed
// leader ends the attempts it began. The leader does not quiesce meanwhile: a
// quiesced leader sends no heartbeat and so replicates nothing to a member
// that is behind.
func (r *raft) tickCatchUps() {
	if len(r.catchUps) == 0 {
		return
	}
	if r.state == leader {
		r.recordActivity()
	}
	running := r.catchUps[:0]
	for _, c := range r.catchUps {
		ended, err := r.tickCatchUp(c)
		if !ended {
			running = append(running, c)
			continue
		}
		c.done <- err
	}
	clear(r.catchUps[len(running):])
	r.catchUps = running
}

// tickCatchUp advances c by one tick and reports whether it ended, and how.
func (r *raft) tickCatchUp(c *CatchUp) (ended bool, err error) {
	if c.cancelled.Load() {
		return true, errCatchUpCancelled
	}
	if c.term == 0 {
		c.term = r.term
	}
	if r.state != leader || r.term != c.term {
		return true, ErrCatchUpLeaderChanged
	}
	rm := r.observers[c.replicaID]
	if rm == nil {
		// The change that adds the member can be reported applied before this
		// replica has taken it into its configuration.
		c.idleTicks++
		if c.begun || c.idleTicks >= r.electionTimeout {
			return true, ErrCatchUpNotObserver
		}
		return false, nil
	}
	r.measureCatchUp(c, rm)

	if c.idleTicks >= r.electionTimeout {
		return true, r.catchUpFailed(c, true)
	}
	if c.rounds == catchUpRounds-1 && c.roundTicks >= r.electionTimeout {
		return true, r.catchUpFailed(c, false)
	}
	for c.heard && c.rounds < catchUpRounds && c.match >= c.target {
		c.rounds++
		c.roundTicks = 0
		c.target = r.log.lastIndex()
	}
	// The caller proposes the promotion next, so the leader must accept a
	// change, and the member must still answer: the wait for an earlier change
	// has no bound of its own.
	return c.rounds == catchUpRounds && rm.isActive() && r.acceptsConfigChange(), nil
}

// measureCatchUp takes the member's progress since the last tick into c.
func (r *raft) measureCatchUp(c *CatchUp, rm *remote) {
	if !c.begun {
		c.begun = true
		c.idleTicks = 0
		c.match = rm.match
		c.target = r.log.lastIndex()
		// Only an answer from now on shows that the member runs. No quorum
		// counts a non-voting member's activity.
		rm.setNotActive()
		return
	}
	c.roundTicks++
	c.heard = c.heard || rm.isActive()
	switch {
	case rm.match > c.match:
		c.match = rm.match
		c.idleTicks = 0
	case rm.isActive() && rm.match >= r.log.lastIndex():
		// Nothing is left to replicate.
		c.idleTicks = 0
	case rm.snapshotInTransfer():
		// A transfer has time limits of its own (snapshotTransferTicks,
		// snapshotDone), after which the peer leaves this state. It does not
		// restart the count, so transfers that fail one after the other do not
		// keep the attempt alive.
	default:
		c.idleTicks++
	}
}

// catchUpFailed describes why the leader gives c up.
func (r *raft) catchUpFailed(c *CatchUp, stalled bool) error {
	return &CatchUpError{
		ReplicaID: c.replicaID,
		Rounds:    c.rounds,
		Match:     c.match,
		LastIndex: r.log.lastIndex(),
		Stalled:   stalled,
	}
}

// acceptsConfigChange reports whether this leader would accept a valid
// membership change now: no earlier one is unfinished, it has committed an
// entry of its term, and it is not handing its leadership over. See
// judgeProposedConfigChange.
func (r *raft) acceptsConfigChange() bool {
	return !r.pendingConfigChange && r.transferTarget == noNode && r.hasCommittedEntryAtCurrentTerm()
}
