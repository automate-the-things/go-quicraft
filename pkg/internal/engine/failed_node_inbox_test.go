// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestNode_MarkFailedReleasesInboxAndReadQueue: nothing drains a failed
// node's inbox or read queue again, so failing the node releases what they
// hold, and a peer's later message is refused rather than queued for nobody.
func TestNode_MarkFailedReleasesInboxAndReadQueue(t *testing.T) {
	node := NewNode(nil, nil, nil, config.Config{ShardID: 1, ReplicaID: 1}, nil, "", nil)
	if !node.Deliver(proto.Message{Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1}) {
		t.Fatal("Deliver refused a Replicate before the node failed")
	}
	if !node.DeliverReadIndex(7) {
		t.Fatal("DeliverReadIndex refused a key before the node failed")
	}

	if !node.markFailed() {
		t.Fatal("markFailed did not report failing the node")
	}

	if n := node.inboxQ.Len(); n != 0 {
		t.Fatalf("failed node's inbox holds %d messages, want none", n)
	}
	if got := node.readIndexQ.Swap(nil); len(got) != 0 {
		t.Fatalf("failed node's read queue holds %d keys, want none: %v", len(got), got)
	}
	if node.Deliver(proto.Message{Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1}) {
		t.Fatal("a failed node accepted a Replicate")
	}
	if n := node.inboxQ.Len(); n != 0 {
		t.Fatalf("failed node's inbox holds %d messages after a refused delivery", n)
	}
}

// TestNode_MarkFailedDropsConcurrentDeliveries: a peer's message accepted
// while markFailed runs is released too, not left in the closed inbox until
// the shard is unloaded.
func TestNode_MarkFailedDropsConcurrentDeliveries(t *testing.T) {
	for round := 0; round < 200; round++ {
		node := NewNode(nil, nil, nil, config.Config{ShardID: 1, ReplicaID: 1}, nil, "", nil)
		var wg sync.WaitGroup
		stop := make(chan struct{})
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				msg := proto.Message{Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 1}
				for {
					select {
					case <-stop:
						return
					default:
					}
					node.Deliver(msg)
				}
			}()
		}
		// halt stops the delivering goroutines; the cleanup runs it too, so a
		// wait that times out does not leave them running.
		halt := sync.OnceFunc(func() {
			close(stop)
			wg.Wait()
		})
		t.Cleanup(halt)
		// markFailed must meet deliveries in flight, so wait until one has
		// reached the inbox.
		waitFor(t, 10*time.Second, time.Millisecond, "no delivery reached the inbox before markFailed", func() bool {
			return node.inboxQ.Len() > 0
		})
		node.markFailed()
		halt()
		if n := node.inboxQ.Len(); n != 0 {
			t.Fatalf("round %d: failed node's inbox holds %d messages, want none", round, n)
		}
	}
}

// TestEngine_FailedNodeRefusesWireMessages: once a shard fails (here its
// first SaveState fails), DeliverMessage reports false for a peer's
// Replicate and the node's inbox stays empty.
func TestEngine_FailedNodeRefusesWireMessages(t *testing.T) {
	ldb := newTestLogDB()
	ldb.setSaveError(errors.New("disk failure"))
	hostCfg := newTestHostConfig()
	hostCfg.RTTMillisecond = 1
	hostCfg.NumWorkers = 1
	e := NewEngine(hostCfg, ldb, newTestSender(), nil, nil, nil)
	e.Start()
	defer e.Stop()

	lr := logdb.NewLogReader(1, 1, ldb)
	if err := lr.ApplySnapshot(proto.Snapshot{Membership: proto.Membership{
		Addresses: map[uint64]string{1: "localhost:0"},
		Observers: map[uint64]string{2: "localhost:0"},
	}}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	nodeCfg := config.Config{ShardID: 1, ReplicaID: 1, ElectionRTT: 10, HeartbeatRTT: 1}
	nodeCfg.SetDefaults()
	peer, err := raft.NewPeer(nodeCfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	node := NewNode(peer, newTestApplier(newTestSM()), lr, nodeCfg, nil, "", nil)
	e.LoadNode(node)

	// markFailed sets the failed flag before it closes the inbox, so wait for
	// the delivery to be refused, not for IsFailed.
	msg := proto.Message{Type: proto.Replicate, ShardID: 1, From: 2, To: 1, Term: 5}
	waitFor(t, 10*time.Second, time.Millisecond,
		"DeliverMessage still accepts a Replicate after the failing SaveState",
		func() bool { return node.IsFailed() && !e.DeliverMessage(1, msg) })
	if n := node.inboxQ.Len(); n != 0 {
		t.Fatalf("failed node's inbox holds %d messages, want none", n)
	}
}
