package engine

import (
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// refusalLeader builds a single-voter leader over its log-memory limit that
// has refused a proposal forwarded by replica 2, and returns the update
// carrying the refusal. The election's own update is committed first, so
// the returned update is the refusal's.
func refusalLeader(t *testing.T) (*Node, proto.Update) {
	t.Helper()
	lr := logdb.NewLogReader(1, 1, newTestLogDB())
	if err := lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{
		Addresses: map[uint64]string{1: "localhost:0"},
	}}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	cfg := config.Config{ShardID: 1, ReplicaID: 1, MaxInMemLogSize: 100}
	cfg.SetDefaults()
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	node := NewNode(peer, newTestApplier(newTestSM()), lr, cfg, nil, "", nil)
	tickPeerToLeader(peer)
	if !peer.IsLeader() {
		t.Fatal("fixture: the single voter did not become leader")
	}
	if peer.HasUpdate(0) {
		up, err := peer.GetUpdate(true, 0)
		if err != nil {
			t.Fatalf("GetUpdate (election): %v", err)
		}
		if err := peer.Commit(up); err != nil {
			t.Fatalf("Commit (election): %v", err)
		}
	}
	peer.SetLogMemorySource(func() uint64 { return 1 << 30 })
	if err := peer.Handle(proto.Message{
		Type: proto.Propose, From: 2, To: 1, Term: peer.Term(),
		Origin: proto.OriginRemote, Entries: []proto.Entry{{Cmd: []byte("forwarded")}},
	}); err == nil {
		t.Fatal("fixture: the full leader admitted the forwarded proposal")
	}
	update, err := peer.GetUpdate(true, node.lastApplied.Load())
	if err != nil {
		t.Fatalf("GetUpdate (refusal): %v", err)
	}
	if countRefusals(update.Messages) != 1 {
		t.Fatalf("fixture: update messages %v, want one refusal to 2", typeNames(update.Messages))
	}
	return node, update
}

// countRefusals counts the log-memory refusals to replica 2 in msgs.
func countRefusals(msgs []proto.Message) int {
	n := 0
	for i := range msgs {
		if msgs[i].Type == proto.RateLimit && msgs[i].To == 2 && msgs[i].Hint == ^uint64(0) {
			n++
		}
	}
	return n
}

// TestEnqueueForCommit_LogMemoryRefusalLeavesBeforeSave: the leader's
// refusal of a forwarded proposal reaches the sender while the SaveState of
// its update is still blocked, and is not sent a second time after it.
func TestEnqueueForCommit_LogMemoryRefusalLeavesBeforeSave(t *testing.T) {
	node, update := refusalLeader(t)
	sender := newTestSender()
	commitC := make(chan *commitItem, 1)
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	sw := newStepWorker(0, time.Millisecond, sender, NewWorkSignal(1), commitC, newTestCallback(), stopC, nil)

	node.commitPending.Store(false)
	if sw.enqueueForCommit(1, node, update) {
		t.Fatal("enqueueForCommit reported shutdown on a live stopC")
	}
	var item *commitItem
	select {
	case item = <-commitC:
	default:
		t.Fatal("enqueueForCommit did not queue a commitItem")
	}

	ldb := newTestLogDB()
	cw, _ := newPiggybackCommitWorker(t, ldb, sender)
	gated := &gatedSaveLogDB{testLogDB: ldb, entered: make(chan struct{}), release: make(chan struct{})}
	cw.logdb = gated
	cw.batch = append(cw.batch[:0], item.update)
	cw.batchNodes = []*Node{node}
	done := make(chan struct{})
	go func() {
		defer close(done)
		cw.processBatch()
	}()
	select {
	case <-gated.entered:
	case <-time.After(10 * time.Second):
		close(gated.release)
		t.Fatal("the commit worker never reached SaveState")
	}
	whileBlocked := countRefusals(sender.sentMessages())
	close(gated.release)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("processBatch did not return after the save was released")
	}
	if whileBlocked != 1 {
		t.Fatalf("refusals sent while SaveState was blocked: %d, want 1", whileBlocked)
	}
	if n := countRefusals(item.orderedMsgs); n != 0 {
		t.Fatalf("%d refusal(s) deferred behind the save", n)
	}
	if got := countRefusals(sender.sentMessages()); got != 1 {
		t.Fatalf("refusals sent in all: %d, want 1", got)
	}
}

// TestCommitMemoryMode_LogMemoryRefusalLeavesBeforeCommit is the
// memory-mode twin: the refusal goes in the send batch before peer.Commit,
// beside a heartbeat, which is free-order by type.
func TestCommitMemoryMode_LogMemoryRefusalLeavesBeforeCommit(t *testing.T) {
	node, update := refusalLeader(t)
	sender := newSequenceSender()
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	sw := newStepWorker(0, time.Millisecond, sender, NewWorkSignal(1), make(chan *commitItem, 1), nil, stopC, nil)
	sw.memoryMode = true
	sw.applyC = make(chan *applyItem, 16)
	sw.applyPool = &sync.Pool{New: func() interface{} { return &applyItem{} }}

	update.Messages = append(update.Messages, proto.Message{Type: proto.Heartbeat, From: 1, To: 3})
	if sw.commitMemoryMode(node, update) {
		t.Fatal("commitMemoryMode reported shutdown on a live stopC")
	}
	events := sender.getEvents()
	if len(events) == 0 || !containsType(events[0].msgs, proto.Heartbeat) {
		t.Fatalf("send batches %d, want the free-order batch first", len(events))
	}
	if n := countRefusals(events[0].msgs); n != 1 {
		t.Fatalf("refusals in the batch sent before Commit: %d, want 1 (batch %v)", n, typeNames(events[0].msgs))
	}
	all := 0
	for _, ev := range events {
		all += countRefusals(ev.msgs)
	}
	if all != 1 {
		t.Fatalf("refusals sent in all: %d, want 1", all)
	}
}
