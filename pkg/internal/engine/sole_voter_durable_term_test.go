// SPDX-License-Identifier: Apache-2.0

package engine

import (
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

// electionGateLogDB blocks the first SaveState that carries a term above
// startTerm, the sole voter's election update, until release is closed. It
// calls onReturn just before that SaveState returns.
type electionGateLogDB struct {
	logdb.LogDB
	startTerm uint64
	armed     atomic.Bool
	entered   chan struct{}
	release   chan struct{}
	onReturn  func()
}

func (g *electionGateLogDB) SaveState(updates []logdb.Update) error {
	for _, u := range updates {
		if u.State.Term > g.startTerm && g.armed.CompareAndSwap(true, false) {
			g.entered <- struct{}{}
			<-g.release
			err := g.LogDB.SaveState(updates)
			g.onReturn()
			return err
		}
	}
	return g.LogDB.SaveState(updates)
}

// replicatesOfTerm returns the Replicate messages of term among msgs, in
// send order.
func replicatesOfTerm(msgs []proto.Message, term uint64) []proto.Message {
	var out []proto.Message
	for _, m := range msgs {
		if m.Type == proto.Replicate && m.Term == term {
			out = append(out, m)
		}
	}
	return out
}

// TestEngine_SoleVoterSendsNoReplicateBeforeTermIsDurable: a sole voter with
// an observer wins its election inside one step. Nothing of the new term may
// reach the observer before SaveState of that term returns, a proposal that
// arrives meanwhile included; afterwards everything is sent, once and in log
// order.
func TestEngine_SoleVoterSendsNoReplicateBeforeTermIsDurable(t *testing.T) {
	const startTerm = 1
	// The log DB must serve entries: once applied entries leave raft's
	// in-memory log, a Replicate reads them back from it.
	inner := memdb.New()
	sender := newTestSender()
	gate := &electionGateLogDB{
		LogDB:     inner,
		startTerm: startTerm,
		entered:   make(chan struct{}, 1),
		release:   make(chan struct{}),
	}
	gate.armed.Store(true)
	var sentAtReturn atomic.Int64
	sentAtReturn.Store(-1)
	gate.onReturn = func() {
		sentAtReturn.Store(int64(len(replicatesOfTerm(sender.sentMessages(), startTerm+1))))
	}

	hostCfg := newTestHostConfig()
	hostCfg.RTTMillisecond = 1
	hostCfg.NumWorkers = 1
	e := NewEngine(hostCfg, gate, sender, nil, nil, nil)
	e.Start()
	defer e.Stop()
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate.release) }) }
	defer release()

	lr := logdb.NewLogReader(1, 1, inner)
	if err := lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{
		Addresses: map[uint64]string{1: "localhost:0"},
		Observers: map[uint64]string{2: "localhost:0"},
	}}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	lr.SetState(proto.State{Term: startTerm})
	nodeCfg := config.Config{ShardID: 1, ReplicaID: 1, ElectionRTT: 10, HeartbeatRTT: 1}
	nodeCfg.SetDefaults()
	peer, err := raft.NewPeer(nodeCfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	node := NewNode(peer, newTestApplier(newTestSM()), lr, nodeCfg, nil, "", nil)
	e.LoadNode(node)

	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the election update never reached SaveState")
	}
	term := uint64(startTerm + 1)

	// A proposal arrives while the election update is being saved.
	var at uint64
	if !node.DeliverTrackedProposal([]proto.Entry{{Cmd: []byte("meanwhile")}}, &at) {
		t.Fatal("DeliverTrackedProposal refused the proposal")
	}
	e.NotifyWork(1)
	waitFor(t, 10*time.Second, time.Millisecond, "the proposal was never handed to raft", func() bool {
		taken, _ := node.ProposalTaken(&at)
		return taken
	})
	// Handing off and stepping happen under raftMu: once it is free again,
	// raft has appended the proposal.
	node.raftMu.Lock()
	node.raftMu.Unlock() //nolint:staticcheck // an empty critical section waits out the step
	// Ticks keep running meanwhile; a Replicate of the unsaved term would be
	// on the wire by now if anything released it early.
	if got := replicatesOfTerm(sender.sentMessages(), term); len(got) != 0 {
		t.Fatalf("%d Replicate of term %d sent before its SaveState returned: %+v", len(got), term, got)
	}

	release()
	waitFor(t, 10*time.Second, time.Millisecond, "no Replicate of the new term after its SaveState returned", func() bool {
		return len(replicatesOfTerm(sender.sentMessages(), term)) > 0
	})
	if n := sentAtReturn.Load(); n != 0 {
		t.Fatalf("%d Replicate of term %d sent before its SaveState returned", n, term)
	}
	probe := replicatesOfTerm(sender.sentMessages(), term)[0]
	if probe.To != 2 || len(probe.Entries) == 0 {
		t.Fatalf("first Replicate = %+v, want the observer's probe carrying the term's entries", probe)
	}
	// The observer acknowledges the probe; the proposal that arrived meanwhile follows.
	last := probe.Entries[len(probe.Entries)-1].Index
	if !e.DeliverMessage(1, proto.Message{
		Type: proto.ReplicateResp, ShardID: 1, From: 2, To: 1, Term: term, LogIndex: last,
	}) {
		t.Fatal("DeliverMessage refused the observer's ReplicateResp")
	}
	e.NotifyWork(1)
	hasPayload := func() bool {
		for _, m := range replicatesOfTerm(sender.sentMessages(), term) {
			for _, ent := range m.Entries {
				if string(ent.Cmd) == "meanwhile" {
					return true
				}
			}
		}
		return false
	}
	waitFor(t, 10*time.Second, time.Millisecond, "the proposal made during the save was never sent", hasPayload)

	// Every entry of the term went to the observer once, in log order.
	var next uint64
	for _, m := range replicatesOfTerm(sender.sentMessages(), term) {
		for _, ent := range m.Entries {
			if next != 0 && ent.Index != next {
				t.Fatalf("entry %d sent after entry %d: want each entry once, in order", ent.Index, next-1)
			}
			next = ent.Index + 1
		}
	}
}
