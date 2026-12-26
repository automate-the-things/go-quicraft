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

package engine

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// holdLogDB is a testLogDB that keeps log holds and records the order of
// its writes.
type holdLogDB struct {
	*testLogDB
	hmu      sync.Mutex
	calls    []string
	hold     logdb.LogHold
	held     bool
	holdErr  error
	clearErr error
	sealed   bool
	sender   *testSender
	sentAt   []int // messages sent when each write began
}

func (db *holdLogDB) note(call string) {
	db.calls = append(db.calls, call)
	db.sentAt = append(db.sentAt, len(db.sender.sentMessages()))
}

func (db *holdLogDB) SaveState(updates []logdb.Update) error {
	db.hmu.Lock()
	db.note("state")
	db.hmu.Unlock()
	return db.testLogDB.SaveState(updates)
}

func (db *holdLogDB) SaveLogHold(_, _ uint64, hold logdb.LogHold) error {
	db.hmu.Lock()
	defer db.hmu.Unlock()
	db.note("hold")
	if db.sealed {
		return fmt.Errorf("wal: %w", errTestSealed)
	}
	if db.holdErr != nil {
		return db.holdErr
	}
	db.hold, db.held = hold, true
	return nil
}

func (db *holdLogDB) GetLogHold(_, _ uint64) (logdb.LogHold, bool, error) {
	db.hmu.Lock()
	defer db.hmu.Unlock()
	return db.hold, db.held, nil
}

func (db *holdLogDB) ClearLogHold(_, _ uint64) error {
	db.hmu.Lock()
	defer db.hmu.Unlock()
	db.note("clear")
	if db.clearErr != nil {
		return db.clearErr
	}
	db.hold, db.held = logdb.LogHold{}, false
	return nil
}

func (db *holdLogDB) writes() []string {
	db.hmu.Lock()
	defer db.hmu.Unlock()
	return append([]string(nil), db.calls...)
}

type logHoldFixture struct {
	db     *holdLogDB
	sender *testSender
	cw     *commitWorker
	peer   *raft.Peer
	node   *Node
	applyC chan *applyItem
}

// newLogHoldFixture builds a follower of leader 2 whose log ends at index 3
// and holds it with a heartbeat that commits index 5. It then appends
// entry 4, so the next update carries the hold, an entry and an ordered
// ReplicateResp. With piggyback, the hold comes after entry 4 is durable
// and committed.
func newLogHoldFixture(t *testing.T, piggyback bool) *logHoldFixture {
	t.Helper()
	sender := newTestSender()
	db := &holdLogDB{testLogDB: newTestLogDB(), sender: sender}
	lr := logdb.NewLogReader(1, 1, db)
	if err := lr.ApplySnapshot(proto.Snapshot{
		Index: 3, Term: 1,
		Membership: proto.Membership{Addresses: map[uint64]string{
			1: "localhost:0", 2: "localhost:0", 3: "localhost:0",
		}},
	}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	holdNow := func() {
		if err := peer.Handle(proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: 1, Commit: 9}); err != nil {
			t.Fatalf("Handle(Heartbeat): %v", err)
		}
		if !peer.LogHeld() {
			t.Fatal("fixture: the heartbeat above the log did not hold the replica")
		}
	}
	if !piggyback {
		holdNow()
	}
	replicateTo(t, peer, 3, 1, 3, []proto.Entry{{Index: 4, Term: 1, Cmd: []byte("d")}})

	commitC := make(chan *commitItem, 16)
	applyC := make(chan *applyItem, 16)
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	cw := newCommitWorker(0, db, sender, commitC, applyC,
		&sync.Pool{New: func() any { return &applyItem{} }}, NewWorkSignal(64), nil, stopC, nil)
	cw.noRetryDelay = true
	cw.sealHold = SealHold{
		IsSealed:  func(err error) bool { return errors.Is(err, errTestSealed) },
		UnsealedC: func(uint64) <-chan struct{} { return make(chan struct{}) },
	}
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	f := &logHoldFixture{db: db, sender: sender, cw: cw, peer: peer, node: node, applyC: applyC}
	if piggyback {
		// Entry 4 durable and then committed, and only then the hold: the
		// piggyback carries committed entry 4 and the unsaved hold.
		f.processBatch(f.update(t))
		replicateTo(t, peer, 4, 1, 4, nil)
		holdNow()
		db.hmu.Lock()
		db.calls, db.sentAt = nil, nil
		db.hmu.Unlock()
		sender.mu.Lock()
		sender.msgs = nil
		sender.mu.Unlock()
	}
	return f
}

func (f *logHoldFixture) update(t *testing.T) proto.Update {
	t.Helper()
	u, err := f.peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate: %v", err)
	}
	return u
}

func (f *logHoldFixture) processBatch(u proto.Update) {
	f.node.commitPending.Store(true)
	f.cw.batch = append(f.cw.batch[:0], u)
	f.cw.batchNodes = []*Node{f.node}
	for _, m := range u.Messages {
		if !proto.IsFreeOrder(&m) {
			f.cw.orderedMsgsBuf[u.ShardID] = append(f.cw.orderedMsgsBuf[u.ShardID], m)
		}
	}
	f.cw.processBatch()
	clear(f.cw.orderedMsgsBuf)
	select {
	case <-f.applyC:
	default:
	}
}

func orderedSent(s *testSender) int {
	n := 0
	for _, m := range s.sentMessages() {
		if !proto.IsFreeOrderMessage(m.Type) {
			n++
		}
	}
	return n
}

// voteForLeader makes peer a replica that voted for leader in term, through a
// real vote request: the fixture of a follower that took part in electing the
// leader whose messages a test sends. The empty-log rule lets such a replica
// follow that leader at once; without the vote an empty-log replica ignores
// leader messages for its first two election timeouts. The vote and its answer
// stay in the next update, as after any vote.
func voteForLeader(t *testing.T, peer *raft.Peer, term, leader uint64) {
	t.Helper()
	if err := peer.Handle(proto.Message{
		Type: proto.RequestVote, From: leader, Term: term,
	}); err != nil {
		t.Fatalf("Handle(RequestVote): %v", err)
	}
}

var wantLogHold = proto.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseLostAcknowledged}

// TestCommitWorker_HoldDurableBeforeStateAndAnswers: the hold an update
// carries is saved before its SaveState, and the ordered answers leave
// after both, on the batch path and on the piggyback path.
func TestCommitWorker_HoldDurableBeforeStateAndAnswers(t *testing.T) {
	t.Run("batch", func(t *testing.T) {
		f := newLogHoldFixture(t, false)
		u := f.update(t)
		if u.LogHold != wantLogHold || len(u.EntriesToSave) == 0 {
			t.Fatalf("fixture: update hold %+v entries %d", u.LogHold, len(u.EntriesToSave))
		}
		f.processBatch(u)
		if got := f.db.writes(); len(got) != 2 || got[0] != "hold" || got[1] != "state" {
			t.Fatalf("writes = %v, want [hold state]", got)
		}
		if f.db.sentAt[0] != 0 || f.db.sentAt[1] != 0 {
			t.Fatalf("messages left before the writes: %v", f.db.sentAt)
		}
		if orderedSent(f.sender) == 0 {
			t.Fatal("the ordered ReplicateResp was not sent after both writes")
		}
		if f.node.IsFailed() {
			t.Fatal("the shard failed")
		}
		next := f.update(t)
		if next.LogHold.Index != 0 {
			t.Fatalf("a saved hold is offered again: %+v", next.LogHold)
		}
	})

	t.Run("piggyback", func(t *testing.T) {
		f := newLogHoldFixture(t, true)
		pb, err := f.peer.GetPiggybackUpdate(0)
		if err != nil {
			t.Fatalf("GetPiggybackUpdate: %v", err)
		}
		if pb.LogHold != wantLogHold {
			t.Fatalf("fixture: piggyback hold %+v", pb.LogHold)
		}
		f.node.commitPending.Store(true)
		f.cw.executePiggyback(f.node, pb)
		if got := f.db.writes(); len(got) != 2 || got[0] != "hold" || got[1] != "state" {
			t.Fatalf("writes = %v, want [hold state]", got)
		}
		if f.node.IsFailed() {
			t.Fatal("the shard failed")
		}
	})
}

// TestCommitWorker_FailedHoldSendsNothing: a hold that was not saved stops
// its update before SaveState, and none of the update's ordered answers
// leave, on the batch path and on the piggyback path.
func TestCommitWorker_FailedHoldSendsNothing(t *testing.T) {
	diskErr := errors.New("disk full")
	t.Run("batch", func(t *testing.T) {
		f := newLogHoldFixture(t, false)
		f.db.holdErr = diskErr
		f.processBatch(f.update(t))
		for _, w := range f.db.writes() {
			if w != "hold" {
				t.Fatalf("writes = %v, want only hold attempts", f.db.writes())
			}
		}
		if n := orderedSent(f.sender); n != 0 {
			t.Fatalf("%d ordered messages left without a saved hold", n)
		}
		if !f.node.IsFailed() {
			t.Fatal("a failed hold write did not fail the shard as a failed SaveState does")
		}
	})

	t.Run("piggyback", func(t *testing.T) {
		f := newLogHoldFixture(t, true)
		f.db.holdErr = diskErr
		pb, err := f.peer.GetPiggybackUpdate(0)
		if err != nil {
			t.Fatalf("GetPiggybackUpdate: %v", err)
		}
		f.node.commitPending.Store(true)
		f.cw.executePiggyback(f.node, pb)
		for _, w := range f.db.writes() {
			if w != "hold" {
				t.Fatalf("writes = %v, want only hold attempts", f.db.writes())
			}
		}
		if n := orderedSent(f.sender); n != 0 {
			t.Fatalf("%d ordered messages left without a saved hold", n)
		}
		if f.node.commitPending.Load() {
			t.Fatal("commitPending not cleared after the failed piggyback hold")
		}
		if u := f.update(t); u.LogHold != wantLogHold {
			t.Fatalf("the hold is not offered again: %+v", u.LogHold)
		}
	})

	t.Run("no log hold store", func(t *testing.T) {
		f := newLogHoldFixture(t, false)
		f.cw.logdb = f.db.testLogDB
		f.processBatch(f.update(t))
		if !f.node.IsFailed() {
			t.Fatal("a replica that must be held ran on a store that cannot save a hold")
		}
		if n := orderedSent(f.sender); n != 0 {
			t.Fatalf("%d ordered messages left", n)
		}
	})
}

// TestCommitWorker_SealedHoldIsRetried: a sealed refusal of the hold write
// parks the shard as a sealed SaveState does, and the update the step
// worker derives again carries the hold.
func TestCommitWorker_SealedHoldIsRetried(t *testing.T) {
	f := newLogHoldFixture(t, false)
	f.db.sealed = true
	f.processBatch(f.update(t))
	if got := f.db.writes(); len(got) != 1 || got[0] != "hold" {
		t.Fatalf("writes = %v, want one refused hold", got)
	}
	if f.node.IsFailed() || !f.node.sealHeld.Load() {
		t.Fatalf("sealed hold: failed=%v sealHeld=%v, want parked", f.node.IsFailed(), f.node.sealHeld.Load())
	}
	if n := orderedSent(f.sender); n != 0 {
		t.Fatalf("%d ordered messages left without a saved hold", n)
	}
	f.db.sealed = false
	f.node.sealHeld.Store(false)
	u := f.update(t)
	if u.LogHold != wantLogHold {
		t.Fatalf("re-derived update hold %+v, want %+v", u.LogHold, wantLogHold)
	}
	f.processBatch(u)
	if !f.db.held || orderedSent(f.sender) == 0 {
		t.Fatalf("retried hold saved=%v ordered sent=%d", f.db.held, orderedSent(f.sender))
	}
}

// TestCommitWorker_HoldEndsAfterEntriesAreDurable: the end of a hold is a
// separate write after the SaveState of the update that carries it; the
// replica stays held until it returned, and after it failed.
func TestCommitWorker_HoldEndsAfterEntriesAreDurable(t *testing.T) {
	f := newLogHoldFixture(t, false)
	f.processBatch(f.update(t))
	if !f.db.held {
		t.Fatal("fixture: hold not saved")
	}
	if !f.peer.EndLogHold() {
		t.Fatal("EndLogHold refused a durable hold")
	}
	replicateTo(t, f.peer, 4, 1, 4, []proto.Entry{{Index: 5, Term: 1, Cmd: []byte("e")}})

	f.db.clearErr = errors.New("disk full")
	before := len(f.db.writes())
	u := f.update(t)
	if !u.LogHoldEnd {
		t.Fatal("the update does not carry the end")
	}
	f.processBatch(u)
	if got := f.db.writes()[before:]; len(got) != 2 || got[0] != "state" || got[1] != "clear" {
		t.Fatalf("writes = %v, want [state clear]", got)
	}
	if !f.peer.LogHeld() || !f.db.held {
		t.Fatal("released though the end was not saved")
	}

	f.db.clearErr = nil
	if err := f.peer.Handle(proto.Message{Type: proto.Heartbeat, ShardID: 1, From: 2, To: 1, Term: 1, Commit: 5}); err != nil {
		t.Fatalf("Handle(Heartbeat): %v", err)
	}
	u = f.update(t)
	if !u.LogHoldEnd {
		t.Fatal("the end is not offered again after it failed")
	}
	f.processBatch(u)
	if f.peer.LogHeld() || f.db.held {
		t.Fatalf("still held after the end was saved: peer=%v store=%v", f.peer.LogHeld(), f.db.held)
	}
}
