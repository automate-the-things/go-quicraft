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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// walStallLogDB is a MemDB whose SaveState, once armed, blocks until release
// is closed: a WAL write held in its fsync.
type walStallLogDB struct {
	*memdb.MemDB
	armed   atomic.Bool
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (db *walStallLogDB) SaveState(updates []logdb.Update) error {
	if db.armed.Load() {
		db.once.Do(func() { close(db.entered) })
		<-db.release
	}
	return db.MemDB.SaveState(updates)
}

// TestStepWorker_HeartbeatRespLeavesDuringWALStall runs a follower on a real
// engine and holds its WAL write. The step worker must answer a heartbeat
// that arrives during the stall, which is what keeps the leader's CheckQuorum
// satisfied, and must not acknowledge an entry until the write returns.
func TestStepWorker_HeartbeatRespLeavesDuringWALStall(t *testing.T) {
	const (
		shardID  = 1
		leader   = 1
		follower = 2
		term     = 1
		deadline = 15 * time.Second
	)
	ldb := &walStallLogDB{MemDB: memdb.New(), entered: make(chan struct{}), release: make(chan struct{})}
	lr := logdb.NewLogReader(shardID, follower, ldb)
	if err := lr.ApplySnapshot(proto.Snapshot{
		Membership: proto.Membership{Addresses: map[uint64]string{1: "replica-1", 2: "replica-2", 3: "replica-3"}},
	}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	// The test plays the leader, so the follower's own election timeout is
	// set far beyond the test's length.
	cfg := config.Config{ShardID: shardID, ReplicaID: follower, ElectionRTT: 100000, HeartbeatRTT: 1}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	hostCfg := newTestHostConfig()
	hostCfg.NumWorkers = 1
	hostCfg.MaxApplyWorkers = 1
	hostCfg.RTTMillisecond = 10
	sender := newTestSender()
	e := NewEngine(hostCfg, ldb, sender, nil, nil, nil)
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	e.LoadNode(node)
	e.Start()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(ldb.release) }) }
	t.Cleanup(func() {
		release()
		e.Stop()
		if err := ldb.Close(); err != nil {
			t.Errorf("logdb close: %v", err)
		}
	})

	deliver := func(m proto.Message) {
		t.Helper()
		m.ShardID, m.From, m.To, m.Term = shardID, leader, follower, term
		if !e.DeliverMessage(shardID, m) {
			t.Fatalf("follower refused %s", proto.MessageTypeName(m.Type))
		}
		e.NotifyWork(shardID)
	}
	heartbeat := func(hint uint64) { t.Helper(); deliver(proto.Message{Type: proto.Heartbeat, Hint: hint}) }
	replicate := func(index uint64) {
		t.Helper()
		m := proto.Message{Type: proto.Replicate, LogIndex: index - 1, Entries: []proto.Entry{{Index: index, Term: term, Cmd: []byte("x")}}}
		if index > 1 {
			m.LogTerm = term
		}
		deliver(m)
	}
	awaitHeartbeatResp := func(hint uint64, when string) {
		t.Helper()
		waitFor(t, deadline, time.Millisecond, fmt.Sprintf("no HeartbeatResp for heartbeat %d %s", hint, when), func() bool {
			for _, m := range sender.sentMessages() {
				if m.Type == proto.HeartbeatResp && m.Hint == hint {
					return true
				}
			}
			return false
		})
	}
	// ackedIndex is the highest log index the follower has acknowledged.
	ackedIndex := func() uint64 {
		var acked uint64
		for _, m := range sender.sentMessages() {
			if m.Type == proto.ReplicateResp && !m.Reject {
				acked = max(acked, m.LogIndex)
			}
		}
		return acked
	}

	// Positive control, and it makes the term durable: before the stall both
	// replies reach the sender.
	heartbeat(1)
	awaitHeartbeatResp(1, "before the stall")
	replicate(1)
	waitFor(t, deadline, time.Millisecond, "entry 1 was not acknowledged before the stall", func() bool { return ackedIndex() == 1 })

	ldb.armed.Store(true)
	replicate(2)
	select {
	case <-ldb.entered:
	case <-time.After(deadline):
		t.Fatal("the follower never started the WAL write of entry 2")
	}

	heartbeat(2)
	awaitHeartbeatResp(2, "while the WAL write was held")
	// An append stepped inside the stall. The inbox is a queue, so the answer
	// to a heartbeat delivered after it shows the append was stepped. The
	// append's own step holds back a HeartbeatResp stepped with it, so
	// heartbeats are repeated until one is stepped alone.
	replicate(3)
	hint := uint64(100)
	waitFor(t, deadline, 5*time.Millisecond, "no HeartbeatResp left after an append arrived during the WAL stall", func() bool {
		hint++
		heartbeat(hint)
		for _, m := range sender.sentMessages() {
			if m.Type == proto.HeartbeatResp && m.Hint > 100 {
				return true
			}
		}
		return false
	})
	if got := ackedIndex(); got != 1 {
		t.Fatalf("follower acknowledged index %d while the write of entry 2 was held, want 1", got)
	}

	release()
	waitFor(t, deadline, time.Millisecond, "entries 2 and 3 were not acknowledged after the WAL write returned", func() bool { return ackedIndex() == 3 })
}

// TestStepWorker_LeaderHeartbeatsDuringWALStall elects a leader on a real
// engine and holds its own WAL write. The step worker must keep ticking it,
// so that heartbeats go on leaving for every follower while the write is held.
func TestStepWorker_LeaderHeartbeatsDuringWALStall(t *testing.T) {
	const (
		shardID   = 1
		self      = 1
		wantBeats = 5
		deadline  = 15 * time.Second
	)
	followers := []uint64{2, 3}
	ldb := &walStallLogDB{MemDB: memdb.New(), entered: make(chan struct{}), release: make(chan struct{})}
	lr := logdb.NewLogReader(shardID, self, ldb)
	if err := lr.ApplySnapshot(proto.Snapshot{
		Membership: proto.Membership{Addresses: map[uint64]string{1: "replica-1", 2: "replica-2", 3: "replica-3"}},
	}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	// The test plays the followers and answers every heartbeat, so CheckQuorum
	// keeps the leadership. The election timeout of 2 s, which is also the
	// time between two CheckQuorum rounds, leaves room for a busy machine.
	cfg := config.Config{ShardID: shardID, ReplicaID: self, ElectionRTT: 200, HeartbeatRTT: 1}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	hostCfg := newTestHostConfig()
	hostCfg.NumWorkers = 1
	hostCfg.MaxApplyWorkers = 1
	hostCfg.RTTMillisecond = 10
	sender := newTestSender()
	e := NewEngine(hostCfg, ldb, sender, nil, nil, nil)
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	e.LoadNode(node)
	e.Start()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(ldb.release) }) }
	t.Cleanup(func() {
		release()
		e.Stop()
		if err := ldb.Close(); err != nil {
			t.Errorf("logdb close: %v", err)
		}
	})

	// answer plays the followers for every message sent since its last call:
	// it grants each vote and answers each heartbeat.
	answered := 0
	answer := func() {
		t.Helper()
		msgs := sender.sentMessages()
		for _, m := range msgs[answered:] {
			resp := proto.Message{ShardID: shardID, From: m.To, To: self, Term: m.Term}
			switch m.Type {
			case proto.RequestPreVote:
				resp.Type = proto.RequestPreVoteResp
			case proto.RequestVote:
				resp.Type = proto.RequestVoteResp
			case proto.Heartbeat:
				resp.Type = proto.HeartbeatResp
				resp.Hint = m.Hint
			default:
				continue
			}
			if !e.DeliverMessage(shardID, resp) {
				t.Fatalf("the replica refused %s", proto.MessageTypeName(resp.Type))
			}
			e.NotifyWork(shardID)
		}
		answered = len(msgs)
	}
	waitFor(t, deadline, time.Millisecond, "the replica was not elected by the votes of its followers", func() bool {
		answer()
		leaderID, _ := node.LeaderAndTerm()
		return leaderID == self
	})

	// awaitBeats waits until wantBeats more heartbeats have left for each
	// follower than had when it was called.
	awaitBeats := func(when string) {
		t.Helper()
		start := sender.sentCount()
		waitFor(t, deadline, time.Millisecond, fmt.Sprintf("the leader did not send %d heartbeats to each follower %s", wantBeats, when), func() bool {
			answer()
			beats := make(map[uint64]int, len(followers))
			for _, m := range sender.sentMessages()[start:] {
				if m.Type == proto.Heartbeat {
					beats[m.To]++
				}
			}
			for _, id := range followers {
				if beats[id] < wantBeats {
					return false
				}
			}
			return true
		})
	}
	awaitBeats("before the stall")

	ldb.armed.Store(true)
	if !node.DeliverProposal([]proto.Entry{{Cmd: []byte("x")}}) {
		t.Fatal("the leader refused the proposal")
	}
	e.NotifyWork(shardID)
	waitFor(t, deadline, time.Millisecond, "the leader never started the WAL write of its entry", func() bool {
		answer()
		select {
		case <-ldb.entered:
			return true
		default:
			return false
		}
	})
	awaitBeats("while its WAL write was held")
	if !node.DiagState().CommitPending {
		t.Fatal("the leader has no commit pending, so its WAL write was not held")
	}
	if leaderID, _ := node.LeaderAndTerm(); leaderID != self {
		t.Fatalf("the replica reports leader %d during the stall, want itself (%d)", leaderID, self)
	}
}
