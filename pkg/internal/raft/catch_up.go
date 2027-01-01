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
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// catchUpRounds is how many rounds a new server is replicated to before it is
// promoted, the example of the Raft thesis (Section 4.2.1).
const catchUpRounds = 10

var (
	// ErrCatchUpTooSlow ends a catch-up whose last round took an election
	// timeout or longer: the new server cannot keep up with the log.
	ErrCatchUpTooSlow = errors.New("raft: the new server's last catch-up round took longer than an election timeout")

	// ErrCatchUpNoProgress ends a catch-up in which the new server stored
	// nothing for an election timeout: it is not running, not reachable or
	// stuck.
	ErrCatchUpNoProgress = errors.New("raft: the new server made no progress for an election timeout")
)

// CatchUp asks the leader to bring an observer up to date and then promote it
// to a voter (Raft thesis Section 4.2.1). Exactly one of two things ends it:
// Abandoned or BeforePromote drops it, or Ended is called.
//
// The functions are called on the step worker. They must be quick and must not
// call into the Peer.
type CatchUp struct {
	// Change is the AddNode that promotes the observer. When it is bound to a
	// configuration (ConfigChangeID, MustMatchConfigChangeID), that one must
	// still be current when the promotion is appended.
	Change proto.ConfigChange

	// Key is the proposal key of the promotion's entry.
	Key uint64

	// Abandoned reports whether nobody waits for the promotion any more. It is
	// asked at every tick; true drops the catch-up without a call of Ended.
	Abandoned func() bool

	// BeforePromote is called immediately before the promotion is appended.
	// False drops the catch-up without a call of Ended.
	BeforePromote func() bool

	// Ended receives nil when the promotion is in the log, where the outcome
	// of the entry with Key is the outcome of the call. It also receives nil
	// when the step worker unwinds after a BeforePromote that returned true:
	// the entry may be in the log. Otherwise nothing was appended and it
	// receives the reason: a NotLeaderError, ErrCatchUpTooSlow,
	// ErrCatchUpNoProgress, the membership's refusal of the change, or the
	// leader's refusal of the entry, which follows a BeforePromote that
	// returned true.
	Ended func(err error)
}

// catchUpInbox hands the catch-ups of other goroutines to the step worker.
type catchUpInbox struct {
	waiting atomic.Bool
	mu      sync.Mutex
	started []CatchUp
}

// catchUp is one running catch-up. Step worker only.
type catchUp struct {
	CatchUp

	// term is the term the catch-up runs in: a leader of another term starts
	// none of its predecessor's.
	term uint64

	// answered is set by a response of the server and taken by the next tick;
	// heard is set by the first one. Until then what the leader knows of the
	// server is from before the call, and no round ends.
	answered bool
	heard    bool

	// over is set when Ended is called. A step worker that unwound afterwards
	// finds the catch-up here again, and it must not end twice.
	over bool

	round  int    // the running round, counted from 1
	target uint64 // the leader's last index when the round began
	ticks  int    // length of the running round so far
	last   int    // length of the round before it
	match  uint64 // the server's match index at the last progress
	idle   int    // ticks without progress and without a transfer

	stream uint64 // sequence of the last running snapshot stream seen
	grace  int    // ticks left for the acknowledgement of that stream
	failed uint64 // sequence of the last transfer that failed
}

// StartCatchUp starts c at the next Tick. Safe from any goroutine.
func (p *Peer) StartCatchUp(c CatchUp) {
	p.catchUps.mu.Lock()
	p.catchUps.started = append(p.catchUps.started, c)
	p.catchUps.waiting.Store(true)
	p.catchUps.mu.Unlock()
}

// SetSnapshotStreamSource sets the function that returns the sequence of the
// snapshot stream running to a replica, 0 when none runs. A catch-up asks it
// whether a transfer is still on its way: a slow stream outlives the wait the
// leader's own state gives it (snapshotTransferTicks). Call before the peer
// runs; fn must be cheap and safe for concurrent use.
func (p *Peer) SetSnapshotStreamSource(fn func(replicaID uint64) uint64) {
	p.r.snapshotStream = fn
}

// tickCatchUps starts the catch-ups that wait in the inbox and advances every
// running one by a tick.
func (p *Peer) tickCatchUps() {
	if p.catchUps.waiting.Load() {
		p.catchUps.mu.Lock()
		started := p.catchUps.started
		p.catchUps.started = nil
		p.catchUps.waiting.Store(false)
		p.catchUps.mu.Unlock()
		for i := range started {
			p.r.startCatchUp(started[i])
		}
	}
	p.r.tickCatchUps()
}

// startCatchUp begins the first round of c.
func (r *raft) startCatchUp(c CatchUp) {
	run := &catchUp{CatchUp: c, term: r.term, round: 1, target: r.log.lastIndex()}
	if rm := r.observers[c.Change.ReplicaID]; rm != nil {
		run.match = rm.match
	}
	r.catchUps = append(r.catchUps, run)
}

// noteCatchUpAnswer records an append or heartbeat response of replica id for
// its catch-ups.
func (r *raft) noteCatchUpAnswer(id uint64) {
	for _, c := range r.catchUps {
		if c.Change.ReplicaID == id {
			c.answered = true
		}
	}
}

// tickCatchUps advances every running catch-up and forgets those that ended.
func (r *raft) tickCatchUps() {
	// Removed one by one, so that the list is whole whenever a tick unwinds.
	for i := 0; i < len(r.catchUps); {
		if r.tickCatchUp(r.catchUps[i]) {
			i++
			continue
		}
		r.catchUps = slices.Delete(r.catchUps, i, i+1)
	}
}

// end calls Ended with err, unless c has ended.
func (c *catchUp) end(err error) {
	if c.over {
		return
	}
	c.over = true
	c.Ended(err)
}

// tickCatchUp advances c by one tick and reports whether it goes on.
func (r *raft) tickCatchUp(c *catchUp) bool {
	if c.over || c.Abandoned() {
		return false
	}
	id := c.Change.ReplicaID
	if r.state != leader || r.term != c.term {
		c.end(&NotLeaderError{LeaderID: r.leaderID})
		return false
	}
	rm := r.observers[id]
	if rm == nil {
		// Removed meanwhile, or promoted by another call. The membership names
		// the reason, and nothing is appended either way.
		err := r.checkConfigChange(c.Change)
		if err == nil {
			err = ErrNodeNotFound
		}
		c.end(err)
		return false
	}

	// A quiesced leader sends too few heartbeats to tell a server that is
	// down from one that is idle.
	r.recordActivity()

	c.ticks++
	r.noteCatchUpProgress(c, rm)
	for c.heard && c.match >= c.target {
		c.last, c.ticks = c.ticks, 0
		c.target = r.log.lastIndex()
		c.round++
		if c.round > catchUpRounds {
			break
		}
	}

	done := c.round > catchUpRounds
	switch {
	case c.idle >= r.electionTimeout:
		r.endCatchUp(c, ErrCatchUpNoProgress)
		return false
	case done && c.last >= r.electionTimeout,
		c.round >= catchUpRounds && c.ticks >= r.electionTimeout:
		r.endCatchUp(c, ErrCatchUpTooSlow)
		return false
	case done && !r.hasConfigChangeToApply() && r.transferTarget == noNode:
		r.promoteCaughtUp(c)
		return false
	}
	// A caught-up server whose promotion waits for an earlier change goes
	// through further rounds, so that it is still caught up when its turn comes.
	return true
}

// noteCatchUpProgress restarts the wait for progress when the server stored
// entries, answered for the first time, or answered while it lacked nothing,
// and lets it stand still while a snapshot is on its way.
func (r *raft) noteCatchUpProgress(c *catchUp, rm *remote) {
	answered := c.answered
	c.answered = false
	if rm.match > c.match || answered && (!c.heard || rm.match >= c.target) {
		c.heard = c.heard || answered
		c.match = rm.match
		c.idle = 0
		return
	}
	if r.catchUpTransferring(c, rm) {
		return
	}
	c.idle++
}

// catchUpTransferring reports whether a snapshot is on its way to c's server:
// a stream runs, or one has ended and the server has not yet had the time a
// follower gets to install it (snapshotAckWaitMultiplier). A transfer that
// failed is none, until the next one starts.
func (r *raft) catchUpTransferring(c *catchUp, rm *remote) bool {
	if r.snapshotStream != nil {
		if seq := r.snapshotStream(c.Change.ReplicaID); seq != 0 {
			if seq == c.failed {
				return false
			}
			c.stream = seq
			c.grace = snapshotAckWaitMultiplier * r.electionTimeout
			return true
		}
	}
	if c.grace > 0 {
		c.grace--
		return true
	}
	return rm.state == remoteSnapshot && rm.snapshotSeq != c.failed
}

// noteCatchUpSnapshot records a failed transfer to replica id for its
// catch-ups. A request the host refused because an earlier stream to the same
// server still runs is no failure of that stream.
func (r *raft) noteCatchUpSnapshot(id, seq uint64) {
	for _, c := range r.catchUps {
		if c.Change.ReplicaID != id {
			continue
		}
		if r.snapshotStream != nil {
			if running := r.snapshotStream(id); running != 0 && running != seq {
				continue
			}
		}
		c.failed = seq
		if seq == c.stream {
			c.grace = 0
		}
	}
}

// promoteCaughtUp appends the promotion of c's server.
func (r *raft) promoteCaughtUp(c *catchUp) {
	cmd := make([]byte, c.Change.Size())
	if _, err := c.Change.MarshalTo(cmd); err != nil {
		c.end(err)
		return
	}
	// The entry does not carry MustMatchConfigChangeID, so the change itself is
	// checked. This is the step worker: nothing commits before the append.
	if err := r.checkConfigChange(c.Change); err != nil {
		c.end(err)
		return
	}
	if !c.BeforePromote() {
		return
	}
	// The caller now waits for the report alone. When the step worker unwinds
	// first, the entry may be in the log, so its key decides the outcome.
	defer c.end(nil)
	err := r.step(proto.Message{
		Type:    proto.Propose,
		From:    r.replicaID,
		Entries: []proto.Entry{{Type: proto.EntryConfigChange, Key: c.Key, Cmd: cmd}},
		Origin:  proto.OriginLocal,
	})
	var refused *ProposalEntriesRefusedError
	if errors.As(err, &refused) && len(refused.Refused) > 0 {
		err = refused.Refused[0].Err
	}
	if err != nil {
		c.end(err)
		return
	}
	// Reported before the log line, whose handler is the application's.
	c.end(nil)
	slog.Info("new server caught up, promoting it to a voter",
		"shard", r.shardID,
		"replica", r.replicaID,
		"new_replica", c.Change.ReplicaID,
		"last_round_ticks", c.last,
	)
}

// endCatchUp gives up on c's server, which stays an observer.
func (r *raft) endCatchUp(c *catchUp, err error) {
	c.end(err)
	slog.Warn("giving up on a new server, it stays an observer",
		"shard", r.shardID,
		"replica", r.replicaID,
		"new_replica", c.Change.ReplicaID,
		"round", c.round,
		"match", c.match,
		"last_index", r.log.lastIndex(),
		"error", err,
	)
}

// checkConfigChange returns the membership's refusal of cc, nil when it would
// be accepted.
func (r *raft) checkConfigChange(cc proto.ConfigChange) error {
	if r.validateConfigChange == nil {
		return nil
	}
	return r.validateConfigChange(cc)
}
