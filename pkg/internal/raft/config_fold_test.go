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

// applyMembershipEntry is the test-only form of the single-entry apply the
// tests were written against: it applies e to the peer's membership through
// applyConfigEntry and keeps the result. It moves no fold marker and mirrors
// nothing into raft, as the function it stands in for did not.
func (p *Peer) applyMembershipEntry(e proto.Entry) (bool, error) {
	m, applied, err := p.applyConfigEntry(p.membership, e)
	if err != nil {
		return false, err
	}
	p.membership = m
	return applied, nil
}

// configStaleThrough is the test-only stand-in for the removed staleness
// watermark. The membership is current when the fold marker has reached the
// commit index; otherwise it is behind through the commit index, which is
// what the watermark recorded.
func (p *Peer) configStaleThrough() uint64 {
	if p.configFoldedThrough < p.r.log.committed {
		return p.r.log.committed
	}
	return 0
}

// commitInLog puts batch into the peer's log and commits through its last
// entry, as a replica that folds a batch has it: any index between the log's
// last entry and the batch is filled with an empty application entry of the
// batch's first term, so the fold reads a gapless committed log below the
// batch. It returns batch so a test can pass it straight to the fold.
func commitInLog(t *testing.T, p *Peer, batch ...proto.Entry) []proto.Entry {
	t.Helper()
	if len(batch) == 0 {
		return batch
	}
	first, last := batch[0].Index, batch[len(batch)-1].Index
	if first <= p.r.log.committed {
		t.Fatalf("fixture: batch starts at %d, at or below the commit index %d",
			first, p.r.log.committed)
	}
	var fill []proto.Entry
	for i := p.r.log.lastIndex() + 1; i < first; i++ {
		fill = append(fill, proto.Entry{Index: i, Term: batch[0].Term})
	}
	p.r.log.append(append(fill, batch...))
	p.r.log.commitTo(last)
	return batch
}

// configFoldSeeds are the replayed seeds of FuzzConfigFold. Each byte pair is
// one step (see runConfigFoldSequence): op, then its argument.
func configFoldSeeds() [][]byte {
	return [][]byte{
		// Grow, replicate, commit in steps.
		{0, 0x16, 2, 3, 3, 1, 0, 0x26, 3, 3, 3, 3},
		// An unreadable window, a commit behind it, reads work again.
		{0, 0x16, 2, 3, 5, 2, 3, 3, 3, 3, 5, 0, 3, 3, 0, 0x16, 3, 3},
		// A restart with the fold behind the commit index.
		{0, 0x16, 2, 3, 3, 1, 5, 1, 6, 0, 5, 0, 3, 3, 6, 0, 3, 3},
		// A new leader replaces an uncommitted tail with other changes.
		{0, 0x16, 2, 3, 4, 0, 2, 3, 3, 3, 4, 0x05, 3, 3},
		// A snapshot of the leader's whole log is adopted, then a restart.
		{0, 0x16, 2, 3, 3, 1, 0, 0x26, 3, 4, 3, 4, 7, 0, 2, 3, 3, 3, 6, 0, 3, 3},
		// Everything at once.
		{0, 0x16, 2, 3, 3, 1, 5, 1, 0, 0x26, 4, 1, 3, 2, 6, 0, 3, 4, 7, 0, 5, 3, 3, 3, 6, 1},
	}
}

// foldFuzzLogReader is rangeFailingLogReader with the append of a LogDB: an
// append replaces every stored entry at or above its first index, so a
// replaced tail leaves the stored log contiguous.
type foldFuzzLogReader struct {
	*rangeFailingLogReader
}

func (lr *foldFuzzLogReader) Append(entries []proto.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	kept := lr.entries[:0:0]
	for _, e := range lr.entries {
		if e.Index < first {
			kept = append(kept, e)
		}
	}
	lr.entries = append(kept, entries...)
	return nil
}

// ApplySnapshot is a full restore: like the production reader, it drops every
// stored entry, the suffix above the snapshot included, and the log restarts
// at the snapshot's index.
func (lr *foldFuzzLogReader) ApplySnapshot(ss proto.Snapshot) error {
	if err := lr.testLogReader.ApplySnapshot(ss); err != nil {
		return err
	}
	lr.entries = nil
	return nil
}

// configFoldCase drives one follower through a fuzzed sequence of appends,
// commits, replaced tails, read failures, restarts and snapshots, all through
// the peer's own Handle, GetUpdate and Commit. The leader's log is modelled
// here: its committed prefix never changes, so a plain fold of it is the
// membership every committed prefix of the follower must carry.
type configFoldCase struct {
	t       *testing.T
	lr      *foldFuzzLogReader
	p       *Peer
	leader  []proto.Entry                 // index i at leader[i-1]
	changes map[uint64]proto.ConfigChange // config changes of leader, by index
	base    map[uint64]string
	term    uint64
	from    uint64
	commit  uint64 // the leader's commit index
}

func newConfigFoldCase(t *testing.T) *configFoldCase {
	t.Helper()
	base := map[uint64]string{1: "a1", 2: "a2", 3: "a3"}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: maps(base)})
	if err != nil {
		t.Fatalf("BuildInitialMembershipEntry: %v", err)
	}
	bootstrap.Index, bootstrap.Term = 1, 1
	lr := &foldFuzzLogReader{rangeFailingLogReader: &rangeFailingLogReader{
		testLogReader: newTestLogReader([]proto.Entry{bootstrap}, proto.State{Term: 1, Commit: 1}),
	}}
	lr.membership = proto.Membership{Addresses: maps(base)}
	c := &configFoldCase{
		t: t, lr: lr, leader: []proto.Entry{bootstrap},
		changes: map[uint64]proto.ConfigChange{}, base: base,
		term: 1, from: 2, commit: 1,
	}
	c.restart()
	return c
}

// restart builds a new peer over the persisted reader, and replays the
// committed log as the engine's restart path does with an applied marker.
func (c *configFoldCase) restart() {
	c.t.Helper()
	p, err := NewPeer(testConfigWithID(1, 1), c.lr, nil)
	if err != nil {
		c.t.Fatalf("NewPeer: %v", err)
	}
	c.p = p
	if _, err := p.SetProcessedIndex(c.lr.state.Commit); err != nil {
		c.t.Fatalf("SetProcessedIndex(%d): %v", c.lr.state.Commit, err)
	}
}

// refFold is the plain fold of the leader's entries 1 to through.
func (c *configFoldCase) refFold(through uint64) map[uint64]string {
	m := maps(c.base)
	for i := uint64(1); i <= through; i++ {
		cc, ok := c.changes[i]
		if !ok {
			continue
		}
		switch cc.Type {
		case proto.AddNode:
			m[cc.ReplicaID] = cc.Address
		case proto.RemoveNode:
			delete(m, cc.ReplicaID)
		}
	}
	return m
}

// lastChange is the index of the last config change at or below through.
func (c *configFoldCase) lastChange(through uint64) uint64 {
	var last uint64
	for i := range c.changes {
		if i <= through && i > last {
			last = i
		}
	}
	return last
}

// grow appends one entry to the leader's log: by the low two bits of kind, a
// plain entry (0, 3), an added replica (1) or a removed one (2), valid against
// the fold of the log below it. Each replica ID is added at most once and
// removed at most once, and 1 to 3 are never removed.
func (c *configFoldCase) grow(kind byte) {
	index := uint64(len(c.leader)) + 1
	e := proto.Entry{Index: index, Term: c.term, Type: proto.EntryNormal}
	if k := kind & 3; k == 1 || k == 2 {
		used := make(map[uint64]bool)
		for _, cc := range c.changes {
			used[cc.ReplicaID] = true
		}
		current := c.refFold(index - 1)
		var cc proto.ConfigChange
		if k == 1 {
			for id := uint64(4); id <= 12; id++ {
				if !used[id] {
					cc = proto.ConfigChange{Type: proto.AddNode, ReplicaID: id,
						Address: fmt.Sprintf("a%d", id)}
					break
				}
			}
		} else {
			for id := uint64(4); id <= 12; id++ {
				if _, ok := current[id]; ok {
					cc = proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: id}
					break
				}
			}
		}
		if cc.ReplicaID != 0 {
			e.Type = proto.EntryConfigChange
			e.Cmd = marshalConfigChange(c.t, cc)
			c.changes[index] = cc
		}
	}
	c.leader = append(c.leader, e)
}

// replicate sends the leader's entries above a prefix the follower holds.
func (c *configFoldCase) replicate(arg byte) bool {
	prev := c.p.r.log.committed + uint64(arg%3)
	prev = min(prev, c.p.r.log.lastIndex(), uint64(len(c.leader)))
	end := min(prev+uint64(arg%4)+1, uint64(len(c.leader)))
	var prevTerm uint64
	if prev > 0 {
		prevTerm = c.leader[prev-1].Term
	}
	entries := append([]proto.Entry(nil), c.leader[prev:end]...)
	return c.handle(proto.Message{Type: proto.Replicate, ShardID: 1, From: c.from, To: 1,
		Term: c.term, LogIndex: prev, LogTerm: prevTerm, Commit: c.commit, Entries: entries})
}

// replaceTail is a new leader that replaces the uncommitted tail.
func (c *configFoldCase) replaceTail(arg byte) {
	n := uint64(len(c.leader))
	if n > c.commit {
		cut := c.commit + uint64(arg)%(n-c.commit)
		c.leader = c.leader[:cut]
		for i := range c.changes {
			if i > cut {
				delete(c.changes, i)
			}
		}
	}
	c.term++
	c.from = 5 - c.from
	c.grow(1)
	c.grow(arg >> 2)
}

// snapshot sends a snapshot at the leader's commit index.
func (c *configFoldCase) snapshot() bool {
	k := c.commit
	// The engine injects a received snapshot as a local message once its
	// file has arrived.
	return c.handle(proto.Message{Type: proto.InstallSnapshot, ShardID: 1, From: c.from, To: 1,
		Origin: proto.OriginLocal, Term: c.term, Snapshot: proto.Snapshot{
			ShardID: 1, Index: k, Term: c.leader[k-1].Term,
			Membership: proto.Membership{
				ConfigChangeID: c.lastChange(k),
				Addresses:      c.refFold(k),
			},
		}})
}

// handle steps msg (a refusal is an answer, not a failure) and runs the
// update cycle the engine runs. The peer appends saved entries to the reader
// itself; the snapshot and the state are persisted here. It reports false
// when GetUpdate could not read the log: the engine fails the shard there, so
// the case ends. Any other error is a failure.
func (c *configFoldCase) handle(msg proto.Message) bool {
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
		if err := c.p.Commit(u); err != nil {
			c.t.Fatalf("Commit: %v", err)
		}
		// A commit on a readable log folds the whole delivered batch.
		if n := len(u.CommittedEntries); n > 0 && !c.lr.failing {
			if end := u.CommittedEntries[n-1].Index; c.p.configFoldedThrough != end {
				c.t.Fatalf("fold marker %d after a commit of a batch ending at %d on a readable log",
					c.p.configFoldedThrough, end)
			}
		}
	}
	return true
}

// check asserts the two rules of the fold after every step: the marker is
// never above the commit index, and the membership is the plain fold of the
// committed entries 1 to the marker.
func (c *configFoldCase) check(step int) {
	c.t.Helper()
	p := c.p
	if p.configFoldedThrough > p.r.log.committed {
		c.t.Fatalf("step %d: fold marker %d above the commit index %d",
			step, p.configFoldedThrough, p.r.log.committed)
	}
	if got := p.ConfigFoldedThrough(); got != p.configFoldedThrough {
		c.t.Fatalf("step %d: published marker %d, peer marker %d",
			step, got, p.configFoldedThrough)
	}
	want := c.refFold(p.configFoldedThrough)
	got := p.GetMembership().Addresses
	if len(got) != len(want) {
		c.t.Fatalf("step %d: membership %v at marker %d, want the fold %v",
			step, got, p.configFoldedThrough, want)
	}
	for id, addr := range want {
		if got[id] != addr {
			c.t.Fatalf("step %d: membership %v at marker %d, want the fold %v",
				step, got, p.configFoldedThrough, want)
		}
	}
}

// runConfigFoldSequence is the body of FuzzConfigFold. data is read as byte
// pairs (op, arg); at most 64 steps run.
func runConfigFoldSequence(t *testing.T, data []byte) {
	c := newConfigFoldCase(t)
	c.check(-1)
	for step := 0; step+1 < len(data) && step < 128; step += 2 {
		op, arg := data[step], data[step+1]
		alive := true
		switch op % 8 {
		case 0, 1:
			// arg&3 picks the count, each further bit pair one entry's kind.
			for i := range (arg&3)%3 + 1 {
				c.grow(arg >> (2 + 2*i))
			}
		case 2:
			alive = c.replicate(arg)
		case 3:
			// The leader commits; with bit 2 set the follower does not hear
			// of it, so a later snapshot can lie above its commit index.
			c.commit = min(uint64(len(c.leader)), c.commit+uint64(arg%3)+1)
			if arg&4 == 0 {
				alive = c.replicate(arg)
			}
		case 4:
			c.replaceTail(arg)
		case 5:
			c.lr.failing = !c.lr.failing
			c.lr.failFrom = uint64(arg)%(uint64(len(c.leader))+1) + 1
		case 6:
			c.restart()
		case 7:
			alive = c.snapshot()
		}
		c.check(step / 2)
		if !alive {
			return
		}
	}
}

// repeatingLogReader answers every GetRange with its first entry twice, as a
// misbehaving store could.
type repeatingLogReader struct {
	*testLogReader
}

func (lr *repeatingLogReader) GetRange(low, high, maxSize uint64) ([]proto.Entry, error) {
	entries, err := lr.testLogReader.GetRange(low, high, maxSize)
	if err != nil || len(entries) == 0 {
		return entries, err
	}
	return append([]proto.Entry{entries[0]}, entries...), nil
}

// TestFold_OutOfOrderReadIsAGap: an entry that is not marker + 1 is never
// offered to the membership. The fold stops before it, like at an unread
// entry, and returns.
func TestFold_OutOfOrderReadIsAGap(t *testing.T) {
	quietLogs(t)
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
	lr := &repeatingLogReader{testLogReader: newTestLogReader(entries, proto.State{Term: 1, Commit: 3})}
	lr.membership = proto.Membership{Addresses: maps(base)}
	p, err := NewPeer(testConfigWithID(1, 1), lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if _, err := p.SetProcessedIndex(3); err != nil {
		t.Fatalf("SetProcessedIndex: %v", err)
	}
	if got := p.configFoldedThrough; got != 1 {
		t.Fatalf("fold marker %d after a repeated entry 1, want 1", got)
	}
	if _, ok := p.GetMembership().Addresses[4]; ok {
		t.Fatal("a change behind an out-of-order read reached the membership")
	}
	if !p.UnfoldedConfig().recorded {
		t.Fatal("the stopped fold was not recorded")
	}
}

// TestFold_ReadFailureFlagHeldUntilFailedIndexRead: a read that failed above
// the processed index, with nothing in flight, leaves the flag set while a
// batch is then in flight. The campaign gate's fold pass reaches its target,
// the processed index, without reading the failed index, and must not clear
// the flag: the next heartbeat after the batch is dropped still reads it.
func TestFold_ReadFailureFlagHeldUntilFailedIndexRead(t *testing.T) {
	quietLogs(t)
	p, lr := foldBehindPeer(t)
	// The marker stands at 1 and the processed index with it; the read of 2
	// fails with nothing in flight, so the target is the commit index 3.
	p.configFoldedThrough = 1
	p.configFoldReadFailed = false
	p.r.log.processed = 1
	p.retryConfigFold()
	if got := p.ConfigFoldedThrough(); got != 1 || !p.configFoldReadFailed {
		t.Fatalf("fixture: marker %d flag %v after the failed read of 2, want 1 true",
			got, p.configFoldReadFailed)
	}

	// A batch is handed out: the target drops to the processed index, 1.
	p.commitInFlight = true
	lr.failing = false
	// What the campaign gate does at an election timeout.
	if _, err := p.advanceConfigFold(p.configFoldTarget(), nil); err != nil {
		t.Fatalf("advanceConfigFold: %v", err)
	}
	if !p.configFoldReadFailed {
		t.Fatal("a fold pass that never read the failed index 2 cleared the read-failure flag")
	}

	p.DiscardCommitInFlight()
	heartbeat(t, p)
	if got := p.ConfigFoldedThrough(); got != 3 {
		t.Fatalf("fold marker %d after the heartbeat once the batch was dropped, want 3", got)
	}
	if p.configFoldReadFailed {
		t.Fatal("read-failure flag still set once the fold read the failed index")
	}
}

// TestConfigFold_Seeds replays the seeds of FuzzConfigFold on every ordinary
// test run.
func TestConfigFold_Seeds(t *testing.T) {
	quietLogs(t)
	for i, seed := range configFoldSeeds() {
		t.Run(fmt.Sprintf("seed%d", i), func(t *testing.T) {
			runConfigFoldSequence(t, seed)
		})
	}
}
