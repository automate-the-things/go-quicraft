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

// countingFailingLogReader is rangeFailingLogReader that counts its reads.
type countingFailingLogReader struct {
	*rangeFailingLogReader
	reads int
	// skipSecond drops the second entry of every answered read, a reader
	// that answers out of order: the fold stalls there without a failed read.
	skipSecond bool
}

func (lr *countingFailingLogReader) GetRange(low, high, maxSize uint64) ([]proto.Entry, error) {
	lr.reads++
	entries, err := lr.rangeFailingLogReader.GetRange(low, high, maxSize)
	if err == nil && lr.skipSecond && len(entries) > 1 {
		entries = append(entries[:1:1], entries[2:]...)
	}
	return entries, err
}

// foldBehindPeer is a follower of leader 2 restarted over a committed log 1-3
// whose config change at 2 (replica 4 added) could not be read at restart: the
// fold marker stays at 0. The reader still fails when it is returned.
func foldBehindPeer(t *testing.T) (*Peer, *countingFailingLogReader) {
	t.Helper()
	base := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: maps(base)})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	bootstrap.Index, bootstrap.Term = 1, 1
	entries := []proto.Entry{bootstrap,
		{Index: 2, Term: 1, Type: proto.EntryConfigChange, Cmd: marshalConfigChange(t,
			proto.ConfigChange{Type: proto.AddNode, ReplicaID: 4, Address: "a4"})},
		{Index: 3, Term: 1, Type: proto.EntryNormal},
	}
	lr := &countingFailingLogReader{rangeFailingLogReader: &rangeFailingLogReader{
		testLogReader: newTestLogReader(entries, proto.State{Term: 1, Commit: 3}),
		failFrom:      2,
		failing:       true,
	}}
	lr.membership = proto.Membership{Addresses: maps(base)}
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if _, err := p.SetProcessedIndex(3); err != nil {
		t.Fatalf("SetProcessedIndex(3): %v", err)
	}
	if got := p.ConfigFoldedThrough(); got != 0 {
		t.Fatalf("fixture: fold marker %d after a failed read at restart, want 0", got)
	}
	return p, lr
}

// heartbeat steps a heartbeat of leader 2 that names commit index 3.
func heartbeat(t *testing.T, p *Peer) {
	t.Helper()
	if err := p.Handle(proto.Message{
		Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: 1, Commit: 3,
		Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Heartbeat): %v", err)
	}
}

// TestFoldRetry_HeartbeatFoldsAfterAFailedRead pins that a follower whose fold
// stayed behind after a failed read at restart reads again on a heartbeat, with
// no new entry and no campaign: once the store reads again, the marker reaches
// the commit index and a snapshot at it is no longer refused. While the store
// still fails, a heartbeat costs one read and nothing more.
func TestFoldRetry_HeartbeatFoldsAfterAFailedRead(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)

	lr.reads = 0
	heartbeat(t, p)
	if lr.reads > 1 {
		t.Fatalf("a heartbeat on a failing store made %d reads, want at most 1", lr.reads)
	}
	if got := p.ConfigFoldedThrough(); got != 0 {
		t.Fatalf("fold marker %d while the store fails, want 0", got)
	}

	// The store reads again; no entry is added.
	lr.failing = false
	heartbeat(t, p)
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d after a heartbeat on a readable store, want 3: a "+
			"snapshot at the commit index stays refused", got)
	}
	if _, ok := p.GetMembership().Addresses[4]; !ok {
		t.Fatal("the change at 2 did not reach the membership")
	}

	// Caught up: a further heartbeat reads nothing.
	lr.reads = 0
	heartbeat(t, p)
	if lr.reads != 0 {
		t.Fatalf("a heartbeat with the fold caught up made %d reads, want 0", lr.reads)
	}
}

// TestFoldRetry_RequestFoldsOnceAtTheNextTick pins the snapshot pool's path: a
// refused save asks for a fold, and the next Tick reads once, whatever the
// store answers. Without a request a Tick reads nothing.
func TestFoldRetry_RequestFoldsOnceAtTheNextTick(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)

	lr.reads = 0
	p.Tick()
	if lr.reads != 0 {
		t.Fatalf("a Tick without a request made %d reads, want 0", lr.reads)
	}

	// Two requests before the tick are one request; the store still fails.
	p.RequestConfigFold()
	p.RequestConfigFold()
	p.Tick()
	if lr.reads != 1 {
		t.Fatalf("a requested Tick on a failing store made %d reads, want 1", lr.reads)
	}
	p.Tick()
	if lr.reads != 1 {
		t.Fatalf("a Tick after the request was taken made %d more reads, want 0", lr.reads-1)
	}

	// The store reads again; the next request folds through the commit index.
	lr.failing = false
	p.RequestConfigFold()
	p.Tick()
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d after a requested Tick on a readable store, want 3", got)
	}
}

// TestFoldRetry_HeartbeatBetweenDeliveryAndCommit pins that a heartbeat stepped
// between GetUpdate and Commit, as the step worker steps one while the commit
// worker holds a batch, folds no further than the index already delivered to
// Commit: the batch in flight, here a config change at 4, is folded by its own
// Commit and not before it.
func TestFoldRetry_HeartbeatBetweenDeliveryAndCommit(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	if err := p.Handle(proto.Message{
		Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1,
		LogIndex: 3, LogTerm: 1, Commit: 4, Origin: proto.OriginRemote,
		Entries: []proto.Entry{{Index: 4, Term: 1, Type: proto.EntryConfigChange,
			Cmd: marshalConfigChange(t, proto.ConfigChange{
				Type: proto.AddNode, ReplicaID: 5, Address: "a5"})}},
	}); err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if n := len(u.CommittedEntries); n == 0 || u.CommittedEntries[n-1].Index != 4 {
		t.Fatalf("fixture: committed entries %v, want a batch ending at 4", u.CommittedEntries)
	}

	// The heartbeat arrives with the batch in flight.
	if err := p.Handle(proto.Message{
		Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: 1, Commit: 4,
		Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Heartbeat): %v", err)
	}
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d after a heartbeat with the batch ending at 4 in "+
			"flight, want 3: the fold passed the index delivered to Commit", got)
	}
	if _, ok := p.GetMembership().Addresses[5]; ok {
		t.Fatal("the change at 4 reached the membership before its Commit")
	}
	if _, ok := p.GetMembership().Addresses[4]; !ok {
		t.Fatal("the change at 2 did not reach the membership")
	}

	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := p.ConfigFoldedThrough(); got != 4 {
		t.Fatalf("fold marker %d after the batch's Commit, want 4", got)
	}
	if _, ok := p.GetMembership().Addresses[5]; !ok {
		t.Fatal("the change at 4 did not reach the membership at its Commit")
	}
}

// replicateChangeAt4 hands foldBehindPeer the config change at 4 (AddNode 5)
// with the leader's commit index at commit.
func replicateChangeAt4(t *testing.T, p *Peer, commit uint64) {
	t.Helper()
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1,
		LogIndex: 3, LogTerm: 1, Commit: commit, Origin: proto.OriginRemote,
		Entries: []proto.Entry{{Index: 4, Term: 1, Type: proto.EntryConfigChange,
			Cmd: marshalConfigChange(t, proto.ConfigChange{
				Type: proto.AddNode, ReplicaID: 5, Address: "a5"})}},
	}); err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
}

// wantFoldAt3 checks the marker sits at the index delivered to Commit (3) and
// the change at 4 is not in the membership.
func wantFoldAt3(t *testing.T, p *Peer, when string) {
	t.Helper()
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d %s, want 3: the fold passed the index delivered to Commit", got, when)
	}
	if _, ok := p.GetMembership().Addresses[5]; ok {
		t.Fatalf("the change at 4 reached the membership %s, before its Commit", when)
	}
}

// commitBatchAt4 takes the next update, which must carry the batch ending at
// 4, commits it and checks the change at 4 is folded after that Commit.
func commitBatchAt4(t *testing.T, p *Peer) {
	t.Helper()
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if n := len(u.CommittedEntries); n == 0 || u.CommittedEntries[n-1].Index != 4 {
		t.Fatalf("committed entries %v, want a batch ending at 4", u.CommittedEntries)
	}
	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := p.ConfigFoldedThrough(); got != 4 {
		t.Fatalf("fold marker %d after the batch's Commit, want 4", got)
	}
	if _, ok := p.GetMembership().Addresses[5]; !ok {
		t.Fatal("the change at 4 did not reach the membership at its Commit")
	}
}

// TestFoldRetry_PiggybackDiscardedBeforeCommit: a piggyback batch the engine
// drops before Commit takes it is released with DiscardCommitInFlight. The
// fold stays at the delivered index until then; a requested Tick then folds to
// the commit index, and the batch, offered again, goes through its Commit.
func TestFoldRetry_PiggybackDiscardedBeforeCommit(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	// Entry 4 arrives above the leader's commit index and is made durable.
	replicateChangeAt4(t, p, 3)
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	// The leader commits 4 and a piggyback hands it out.
	if err := p.Handle(proto.Message{
		Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1,
		LogIndex: 4, LogTerm: 1, Commit: 4, Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
	pb, err := p.GetPiggybackUpdate(0)
	if err != nil {
		t.Fatalf("GetPiggybackUpdate: %v", err)
	}
	if n := len(pb.CommittedEntries); n == 0 || pb.CommittedEntries[n-1].Index != 4 {
		t.Fatalf("fixture: piggyback entries %v, want a batch ending at 4", pb.CommittedEntries)
	}
	// With the piggyback in flight neither a heartbeat nor a requested Tick
	// folds past processed.
	if err := p.Handle(proto.Message{
		Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: 1, Commit: 4,
		Origin: proto.OriginRemote,
	}); err != nil {
		t.Fatalf("Handle(Heartbeat): %v", err)
	}
	wantFoldAt3(t, p, "after a heartbeat with the piggyback ending at 4 in flight")
	p.RequestConfigFold()
	p.Tick()
	wantFoldAt3(t, p, "after a requested Tick with the piggyback ending at 4 in flight")

	// The engine drops the piggyback before Commit: nothing is in flight, so
	// the requested Tick folds to the commit index.
	p.DiscardCommitInFlight()
	if p.commitInFlight {
		t.Fatal("commitInFlight still set after the piggyback batch was discarded")
	}
	p.RequestConfigFold()
	p.Tick()
	if got := p.ConfigFoldedThrough(); got != 4 {
		t.Fatalf("fold marker %d after a requested Tick with the piggyback discarded, want 4", got)
	}
	if _, ok := p.GetMembership().Addresses[5]; !ok {
		t.Fatal("the change at 4 did not reach the membership with nothing in flight")
	}

	commitBatchAt4(t, p)
}

// TestFoldRetry_RequestedTickBetweenDeliveryAndCommit: a requested Tick folds
// no further than the index delivered to Commit while the batch is in flight.
func TestFoldRetry_RequestedTickBetweenDeliveryAndCommit(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	replicateChangeAt4(t, p, 4)
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if n := len(u.CommittedEntries); n == 0 || u.CommittedEntries[n-1].Index != 4 {
		t.Fatalf("fixture: committed entries %v, want a batch ending at 4", u.CommittedEntries)
	}
	p.RequestConfigFold()
	p.Tick()
	wantFoldAt3(t, p, "after a requested Tick with the batch ending at 4 in flight")

	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := p.ConfigFoldedThrough(); got != 4 {
		t.Fatalf("fold marker %d after the batch's Commit, want 4", got)
	}
	if _, ok := p.GetMembership().Addresses[5]; !ok {
		t.Fatal("the change at 4 did not reach the membership at its Commit")
	}
}

// TestFoldRetry_RequestedTickNothingInFlight: with nothing handed out, a
// requested Tick folds to the commit index.
func TestFoldRetry_RequestedTickNothingInFlight(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	replicateChangeAt4(t, p, 4)
	p.RequestConfigFold()
	p.Tick()
	if got := p.ConfigFoldedThrough(); got != 4 {
		t.Fatalf("fold marker %d after a requested Tick with nothing in flight, want 4", got)
	}
	if _, ok := p.GetMembership().Addresses[5]; !ok {
		t.Fatal("the change at 4 did not reach the membership with nothing in flight")
	}
	if p.configFoldReadFailed {
		t.Fatal("read-failure flag still set once the fold reached the commit index")
	}
}

// TestFoldRetry_CampaignFindsFaultAboveProcessed: an undecodable config
// entry above processed, in a batch in flight, is found by the campaign
// resolver's read-only check and stored, the fold stays at processed and the
// campaign is refused.
func TestFoldRetry_CampaignFindsFaultAboveProcessed(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	if err := p.Handle(proto.Message{
		Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1,
		LogIndex: 3, LogTerm: 1, Commit: 4, Origin: proto.OriginRemote,
		Entries: []proto.Entry{{Index: 4, Term: 1, Type: proto.EntryConfigChange,
			Cmd: []byte{0xff, 0xff, 0xff}}},
	}); err != nil {
		t.Fatalf("Handle(Replicate): %v", err)
	}
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if n := len(u.CommittedEntries); n == 0 || u.CommittedEntries[n-1].Index != 4 {
		t.Fatalf("fixture: committed entries %v, want a batch ending at 4", u.CommittedEntries)
	}
	if p.configFault != nil {
		t.Fatalf("fixture: configuration fault %v stored before the election timeout", p.configFault)
	}
	term := p.r.term
	if targets := tickToCampaign(t, p); len(targets) != 0 {
		t.Fatalf("campaign solicited %v with a faulty config entry in flight, want none", targets)
	}
	if p.r.state != follower || p.r.term != term {
		t.Fatalf("state %v term %d, want a follower at term %d", p.r.state, p.r.term, term)
	}
	if p.configFault == nil {
		t.Fatal("the faulty config entry at 4 above processed was not stored as a configuration fault")
	}
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d, want 3: the read-only check moved the marker", got)
	}
}

// TestFoldRetry_CampaignBetweenDeliveryAndCommit: an election timeout with a
// batch in flight starts no campaign and folds nothing past the delivered
// index; once Commit took the batch, the next timeout campaigns.
func TestFoldRetry_CampaignBetweenDeliveryAndCommit(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false

	replicateChangeAt4(t, p, 4)
	u, err := p.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	if n := len(u.CommittedEntries); n == 0 || u.CommittedEntries[n-1].Index != 4 {
		t.Fatalf("fixture: committed entries %v, want a batch ending at 4", u.CommittedEntries)
	}
	term := p.r.term
	if targets := tickToCampaign(t, p); len(targets) != 0 {
		t.Fatalf("campaign solicited %v with the batch ending at 4 in flight, want none", targets)
	}
	if p.r.state != follower || p.r.term != term {
		t.Fatalf("state %v term %d after an election timeout with a batch in flight, "+
			"want a follower at term %d", p.r.state, p.r.term, term)
	}
	wantFoldAt3(t, p, "after an election timeout with the batch ending at 4 in flight")

	if err := p.Commit(u); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := p.ConfigFoldedThrough(); got != 4 {
		t.Fatalf("fold marker %d after the batch's Commit, want 4", got)
	}
	if targets := tickToCampaign(t, p); len(targets) == 0 {
		t.Fatal("no campaign at the election timeout after the batch's Commit")
	}
}

// TestFoldRetry_ReadFailureFlagHeldBelowProcessed: a good read that stops
// below the delivered index (a reader answering out of order) leaves the
// read-failure flag set, so the next heartbeat still folds.
func TestFoldRetry_ReadFailureFlagHeldBelowProcessed(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	lr.failing = false
	lr.skipSecond = true

	heartbeat(t, p)
	if got := p.ConfigFoldedThrough(); got != 1 {
		t.Fatalf("fixture: fold marker %d after an out-of-order read, want 1", got)
	}
	if !p.configFoldReadFailed {
		t.Fatal("a good read that stopped below the delivered index cleared the read-failure flag")
	}

	lr.skipSecond = false
	heartbeat(t, p)
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d after the next heartbeat on an in-order reader, want 3", got)
	}
	if p.configFoldReadFailed {
		t.Fatal("read-failure flag still set once the fold reached the delivered index")
	}
}

// foldInFlightSeeds are the replayed seeds of FuzzConfigFoldInFlight: byte
// pairs (op, arg), see runFoldInFlightSequence.
func foldInFlightSeeds() [][]byte {
	return [][]byte{
		// Grow, commit, a restart with the fold behind, reads work again, and
		// a committed config change arrives while the fold is still behind.
		{0, 0x16, 2, 2, 3, 1, 4, 0, 3, 0, 0, 0x05, 2, 1},
		// The same with the reads failing while the batch is in flight.
		{0, 0x16, 2, 2, 3, 1, 4, 0, 0, 0x05, 2, 1, 3, 0, 1, 3, 2, 2},
		// Commits in steps, with a snapshot at an index the follower has
		// already committed between them, then more in flight.
		{0, 0x16, 1, 1, 2, 3, 5, 0, 0, 0x26, 2, 2, 1, 0},
	}
}

// handleInFlight is configFoldCase.handle with a heartbeat of the leader
// stepped between each GetUpdate and its Commit, as the step worker steps one
// while the commit worker holds the batch. That heartbeat may fold again, but
// never past the index already delivered to Commit: the batch in flight is
// folded by its own Commit.
func (c *configFoldCase) handleInFlight(msg proto.Message) bool {
	c.t.Helper()
	_ = c.p.Handle(msg)
	for range 10 {
		if !c.p.HasUpdate(0) {
			return true
		}
		u, err := c.p.GetUpdate(true, 0)
		if err != nil {
			if c.lr.failing && errors.Is(err, errRangeUnreadable) {
				return false
			}
			c.t.Fatalf("GetUpdate: %v", err)
		}
		if u.Snapshot.Index > 0 {
			if err := c.lr.ApplySnapshot(u.Snapshot); err != nil {
				c.t.Fatalf("ApplySnapshot: %v", err)
			}
			c.lr.membership = u.Snapshot.Membership
		}
		if u.State.Term != 0 || u.State.Commit != 0 {
			c.lr.state = u.State
		}
		before := c.p.configFoldedThrough
		_ = c.p.Handle(proto.Message{Type: proto.Heartbeat, ShardID: 1, From: c.from, To: 1,
			Term: c.term, Commit: c.commit, Origin: proto.OriginRemote})
		if m := c.p.configFoldedThrough; m > before && m > c.p.r.log.processed {
			c.t.Fatalf("a heartbeat with a batch in flight folded to %d, past the index %d "+
				"delivered to Commit", m, c.p.r.log.processed)
		}
		if err := c.p.Commit(u); err != nil {
			c.t.Fatalf("Commit: %v", err)
		}
		if n := len(u.CommittedEntries); n > 0 && !c.lr.failing {
			if end := u.CommittedEntries[n-1].Index; c.p.configFoldedThrough != end {
				c.t.Fatalf("fold marker %d after a commit of a batch ending at %d on a readable log",
					c.p.configFoldedThrough, end)
			}
		}
	}
	return true
}

// replicateInFlight is configFoldCase.replicate through handleInFlight.
func (c *configFoldCase) replicateInFlight(arg byte) bool {
	prev := c.p.r.log.committed + uint64(arg%3)
	prev = min(prev, c.p.r.log.lastIndex(), uint64(len(c.leader)))
	end := min(prev+uint64(arg%4)+1, uint64(len(c.leader)))
	var prevTerm uint64
	if prev > 0 {
		prevTerm = c.leader[prev-1].Term
	}
	entries := append([]proto.Entry(nil), c.leader[prev:end]...)
	return c.handleInFlight(proto.Message{Type: proto.Replicate, ShardID: 1, From: c.from, To: 1,
		Term: c.term, LogIndex: prev, LogTerm: prevTerm, Commit: c.commit, Entries: entries})
}

// runFoldInFlightSequence is the body of FuzzConfigFoldInFlight: the fold
// case of runConfigFoldSequence with every replication delivered through
// handleInFlight. data is read as byte pairs (op, arg); at most 64 steps run.
func runFoldInFlightSequence(t *testing.T, data []byte) {
	c := newConfigFoldCase(t)
	c.check(-1)
	for step := 0; step+1 < len(data) && step < 128; step += 2 {
		op, arg := data[step], data[step+1]
		alive := true
		switch op % 6 {
		case 0:
			for i := range (arg&3)%3 + 1 {
				c.grow(arg >> (2 + 2*i))
			}
		case 1:
			alive = c.replicateInFlight(arg)
		case 2:
			c.commit = min(uint64(len(c.leader)), c.commit+uint64(arg%3)+1)
			alive = c.replicateInFlight(arg)
		case 3:
			c.lr.failing = !c.lr.failing
			c.lr.failFrom = uint64(arg)%(uint64(len(c.leader))+1) + 1
		case 4:
			c.restart()
		case 5:
			alive = c.snapshot()
		}
		c.check(step / 2)
		if !alive {
			return
		}
	}
}

// TestFoldRetry_InFlightSeeds replays the seeds of FuzzConfigFoldInFlight on
// every ordinary test run.
func TestFoldRetry_InFlightSeeds(t *testing.T) {
	quietLogs(t)
	for i, seed := range foldInFlightSeeds() {
		t.Run(fmt.Sprintf("seed%d", i), func(t *testing.T) {
			runFoldInFlightSequence(t, seed)
		})
	}
}
