// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"context"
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
// an observer wins its election inside one step. No Replicate of the new term
// may reach the observer before SaveState of that term returns, a proposal
// that arrives meanwhile included; afterwards everything is sent, in log
// order with no gap. A proposal made during the save reaches the observer
// only through a Replicate made in a step that runs during the save (the
// observer's HeartbeatResp resumes its unanswered probe), so the step
// worker's free-order drain is what must hold it back.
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
	// The election's probe to the observer is unanswered, which stops further
	// appends to it, so the proposal alone makes no Replicate. The observer's
	// HeartbeatResp of the new term unblocks the probe: the step that handles
	// it makes a Replicate of the unsaved term carrying the proposal, and the
	// step worker's free-order drain must hold it back.
	stepInbox := func(what string) {
		if !e.DeliverMessage(1, proto.Message{Type: proto.HeartbeatResp, ShardID: 1, From: 2, To: 1, Term: term}) {
			t.Fatalf("DeliverMessage refused the observer's %s", what)
		}
		e.NotifyWork(1)
		waitFor(t, 10*time.Second, time.Millisecond, "the observer's "+what+" was never taken", node.inboxQ.Empty)
		// The worker empties the inbox before it takes raftMu to step what it
		// took, so an empty inbox and a free raftMu do not prove the step. The
		// iteration that emptied the inbox does: it ends after the step and
		// after the sends that follow it.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := e.stepWorkers[0].awaitIteration(ctx); err != nil {
			t.Fatalf("the observer's %s was never stepped: %v", what, err)
		}
	}
	// Each message is stepped before the next is delivered, and the last
	// before the save is released: stepped after the save, it would find the
	// held probe gone and rightly resume it once more. The first resumes the
	// probe; the others find it still waiting and must not queue a copy.
	const heartbeatResps = 20
	for i := 0; i < heartbeatResps; i++ {
		stepInbox(fmt.Sprintf("HeartbeatResp %d", i))
	}
	// Ticks keep running meanwhile; a Replicate of the unsaved term would be
	// on the wire by now if anything released it early.
	if got := replicatesOfTerm(sender.sentMessages(), term); len(got) != 0 {
		t.Fatalf("%d Replicate of term %d sent before its SaveState returned", len(got), term)
	}

	release()
	waitFor(t, 10*time.Second, time.Millisecond, "no Replicate of the new term after its SaveState returned", func() bool {
		return len(replicatesOfTerm(sender.sentMessages(), term)) > 0
	})
	if n := sentAtReturn.Load(); n != 0 {
		t.Fatalf("%d Replicate of term %d sent before its SaveState returned", n, term)
	}
	// The election's probe and the one the HeartbeatResps resumed leave once
	// the term is saved; no observer answer has been delivered since, so
	// nothing else may be sent to it.
	toObserver := func() int {
		n := 0
		for _, m := range replicatesOfTerm(sender.sentMessages(), term) {
			if m.To == 2 {
				n++
			}
		}
		return n
	}
	waitFor(t, 10*time.Second, time.Millisecond, "the held probe never left after the save", func() bool {
		return toObserver() >= 2
	})
	node.raftMu.Lock()
	node.raftMu.Unlock() //nolint:staticcheck // an empty critical section waits out the step
	if n := toObserver(); n > 2 {
		t.Fatalf("%d Replicate of term %d sent to the observer after %d HeartbeatResp, want at most 2", n, term, heartbeatResps)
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

	// Every entry of the term went to the observer in log order, with no gap.
	// The probe may be repeated (the HeartbeatResp resumed it while the first
	// was unanswered), so a message may start again at or below the next
	// entry, but never past it.
	var next uint64
	for _, m := range replicatesOfTerm(sender.sentMessages(), term) {
		for i, ent := range m.Entries {
			if next != 0 && (ent.Index > next || (i > 0 && ent.Index != next)) {
				t.Fatalf("entry %d sent after entry %d: want every entry, in log order", ent.Index, next-1)
			}
			next = ent.Index + 1
		}
	}
}

// soleVoterWorker is a sole voter with an observer, loaded on a step worker
// that the test drives by hand. Nothing reads commitC, so an update the
// worker extracts is never saved: the term the voter wins stays not durable.
type soleVoterWorker struct {
	sw      *stepWorker
	node    *Node
	sender  *testSender
	commitC chan *commitItem
	term    uint64 // the term the voter wins
}

func newSoleVoterWorker(t *testing.T, commitCap int) *soleVoterWorker {
	t.Helper()
	const startTerm = 1
	lr := logdb.NewLogReader(1, 1, memdb.New())
	if err := lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{
		Addresses: map[uint64]string{1: "localhost:0"},
		Observers: map[uint64]string{2: "localhost:0"},
	}}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	lr.SetState(proto.State{Term: startTerm})
	cfg := config.Config{ShardID: 1, ReplicaID: 1, ElectionRTT: 10, HeartbeatRTT: 1}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	v := &soleVoterWorker{
		sender:  newTestSender(),
		commitC: make(chan *commitItem, commitCap),
		term:    startTerm + 1,
	}
	v.sw = newStepWorker(0, time.Millisecond, v.sender, NewWorkSignal(1), v.commitC, nil, stopC, nil)
	v.node = NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	v.sw.loadNode(v.node)
	return v
}

// winElection ticks the voter until it leads; the election and its probe to
// the observer happen inside one tick.
func (v *soleVoterWorker) winElection(t *testing.T) {
	t.Helper()
	for i := 0; i < 100 && !v.node.peer.IsLeader(); i++ {
		v.sw.tick()
	}
	if !v.node.peer.IsLeader() || v.node.peer.Term() != v.term {
		t.Fatalf("the sole voter does not lead at term %d (leader %v, term %d)",
			v.term, v.node.peer.IsLeader(), v.node.peer.Term())
	}
}

// heldOrFail fails the test when a Replicate of the unsaved term has been sent.
func (v *soleVoterWorker) heldOrFail(t *testing.T, after string) {
	t.Helper()
	if got := replicatesOfTerm(v.sender.sentMessages(), v.term); len(got) != 0 {
		t.Fatalf("%s: %d Replicate of term %d sent before its SaveState", after, len(got), v.term)
	}
}

// extractElection runs processReady until the election update is handed to
// the commit worker, which leaves commitPending set: the save is in flight.
func (v *soleVoterWorker) extractElection(t *testing.T) {
	t.Helper()
	v.sw.processReady()
	if !v.node.commitPending.Load() || len(v.commitC) == 0 {
		t.Fatal("processReady did not hand the election update to the commit worker")
	}
}

// resumeProbe steps the observer's HeartbeatResp of the new term, which
// resumes the unanswered probe: raft makes a Replicate of the unsaved term.
func (v *soleVoterWorker) resumeProbe(t *testing.T) {
	t.Helper()
	if !v.node.Deliver(proto.Message{Type: proto.HeartbeatResp, ShardID: 1, From: 2, To: 1, Term: v.term}) {
		t.Fatal("Deliver refused the observer's HeartbeatResp")
	}
	v.sw.processCommitPendingInbox(1, v.node)
}

// TestStepWorker_FullCommitChannelHoldsReplicateOfUnsavedTerm: while the
// commit channel is full, processReady skips the update and sends only
// free-order messages (step.go, the outCap check). A Replicate of a term
// not yet saved is not one of them.
func TestStepWorker_FullCommitChannelHoldsReplicateOfUnsavedTerm(t *testing.T) {
	v := newSoleVoterWorker(t, 1)
	v.commitC <- &commitItem{} // the commit worker is behind
	v.winElection(t)
	v.sw.processReady()
	v.heldOrFail(t, "processReady with a full commit channel")
	if v.node.commitPending.Load() {
		t.Fatal("processReady extracted an update into a full commit channel")
	}
	// The Replicate was waiting in raft all along: once the channel has
	// room, the extracted update carries it among its ordered messages.
	<-v.commitC
	v.extractElection(t)
	if item := v.takeCommit(t); len(replicatesOfTerm(item.orderedMsgs, v.term)) == 0 {
		t.Fatalf("no Replicate of term %d waited in raft behind the full commit channel", v.term)
	}
}

// TestStepWorker_CommitPendingPhase2HoldsReplicateOfUnsavedTerm: a proposal
// that arrives after the HeartbeatResp is stepped in phase 2 of the
// commit-pending path, whose free-order drain must hold the Replicate the
// HeartbeatResp made.
func TestStepWorker_CommitPendingPhase2HoldsReplicateOfUnsavedTerm(t *testing.T) {
	v := newSoleVoterWorker(t, 4)
	v.winElection(t)
	v.extractElection(t)
	v.resumeProbe(t)
	v.heldOrFail(t, "phase 1 after the HeartbeatResp")
	var at uint64
	if !v.node.DeliverTrackedProposal([]proto.Entry{{Cmd: []byte("after")}}, &at) {
		t.Fatal("DeliverTrackedProposal refused the proposal")
	}
	v.sw.processCommitPendingInbox(1, v.node)
	if taken, _ := v.node.ProposalTaken(&at); !taken {
		t.Fatal("phase 2 did not hand the proposal to raft")
	}
	v.heldOrFail(t, "phase 2 after the second proposal")
}

// TestStepWorker_TickHoldsReplicateOfUnsavedTerm: while commitPending is set
// every tick drains free-order messages (tickNodeLocked). The Replicate the
// HeartbeatResp made is waiting in raft then, and no tick may send it.
func TestStepWorker_TickHoldsReplicateOfUnsavedTerm(t *testing.T) {
	v := newSoleVoterWorker(t, 4)
	v.winElection(t)
	v.extractElection(t)
	v.resumeProbe(t)
	v.heldOrFail(t, "phase 1 after the HeartbeatResp")
	before := len(v.sender.sentMessages())
	for range 5 {
		v.sw.tick()
	}
	if len(v.sender.sentMessages()) == before {
		t.Fatal("five ticks of a leader under commitPending sent no heartbeat")
	}
	v.heldOrFail(t, "ticks under commitPending")
}

// takeCommit takes the update the step worker handed to the commit worker.
func (v *soleVoterWorker) takeCommit(t *testing.T) *commitItem {
	t.Helper()
	select {
	case item := <-v.commitC:
		return item
	default:
		t.Fatal("the step worker handed no update to the commit worker")
		return nil
	}
}

// TestCommitWorker_SealedSaveHoldsReplicateOfUnsavedTerm: the barrier refuses
// the election update's save, so the commit worker holds the shard
// (holdSealed) and releases it on unseal (releaseHeld). Both workers share one
// sender and the items cross as in production, ordered messages included.
// Neither the hold nor the release saves the term: holdSealed must hand the
// probe Replicate back to raft unsent, the update derived after the release
// must carry it again, and it leaves only once that update is saved.
func TestCommitWorker_SealedSaveHoldsReplicateOfUnsavedTerm(t *testing.T) {
	v := newSoleVoterWorker(t, 4)
	f := newSealHoldFixture(t, 1)
	f.cw.sender = v.sender
	v.winElection(t)
	v.extractElection(t)
	v.heldOrFail(t, "the extraction of the election update")
	v.admitTaken(t, f, "the election update")
	f.cw.processBatch()
	if v.node.IsFailed() || !v.node.sealHeld.Load() {
		t.Fatal("the sealed save of the election update did not hold the shard")
	}
	v.heldOrFail(t, "the refused save")
	v.sw.tick()
	v.heldOrFail(t, "a tick of the held shard")

	close(f.unsealC)
	f.awaitWake(t)
	if v.node.sealHeld.Load() || v.node.commitPending.Load() {
		t.Fatal("the unseal did not release the shard")
	}
	v.sw.processReady()
	v.heldOrFail(t, "the release, before the save")

	// The update derived again is saved now; then the Replicate may go.
	f.ldb.sealed.Store(false)
	v.admitTaken(t, f, "the update derived after the release")
	f.cw.processBatch()
	if v.node.IsFailed() || v.node.sealHeld.Load() {
		t.Fatal("the save after the unseal did not go through")
	}
	if got := replicatesOfTerm(v.sender.sentMessages(), v.term); len(got) == 0 {
		t.Fatalf("no Replicate of term %d after its SaveState", v.term)
	}
}

// admitTaken takes the update the step worker handed over, checks that a
// Replicate of the unsaved term waits among its ordered messages, and admits
// it to the commit worker as the run loop does.
func (v *soleVoterWorker) admitTaken(t *testing.T, f *sealHoldFixture, what string) {
	t.Helper()
	item := v.takeCommit(t)
	if len(replicatesOfTerm(item.orderedMsgs, v.term)) == 0 {
		t.Fatalf("%s carries no Replicate of term %d among its ordered messages", what, v.term)
	}
	f.cw.batch, f.cw.batchNodes = f.cw.batch[:0], f.cw.batchNodes[:0]
	f.cw.batchUnpersisted = true
	f.cw.admit(item)
}
