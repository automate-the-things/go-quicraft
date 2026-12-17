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
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// forwardedProposeMsg is a Propose a follower forwarded over the wire.
func forwardedProposeMsg(peer *raft.Peer, cmd string) proto.Message {
	return proto.Message{
		Type: proto.Propose, ShardID: 1, From: 2, To: 1, Term: peer.Term(),
		Origin:  proto.OriginRemote,
		Entries: []proto.Entry{{Cmd: []byte(cmd)}},
	}
}

// savedCmds drains commitC without blocking, then takes and commits the
// peer's pending update, and returns every command they save.
func savedCmds(t *testing.T, commitC chan *commitItem, peer *raft.Peer, node *Node) map[string]bool {
	t.Helper()
	got := make(map[string]bool)
	for {
		select {
		case item := <-commitC:
			for _, e := range item.update.EntriesToSave {
				got[string(e.Cmd)] = true
			}
			continue
		default:
		}
		break
	}
	if peer.HasUpdate(node.lastApplied.Load()) {
		update, err := peer.GetUpdate(true, node.lastApplied.Load())
		if err != nil {
			t.Fatalf("GetUpdate: %v", err)
		}
		for _, e := range update.EntriesToSave {
			got[string(e.Cmd)] = true
		}
		if err := peer.Commit(update); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}
	return got
}

// TestRecovering_HoldsForwardedPropose pins that a forwarded Propose in the
// inbox is not appended while a recovery owns the state machine, on both
// inbox paths, and that a forwarded Propose after recovery is.
func TestRecovering_HoldsForwardedPropose(t *testing.T) {
	sender := newTestSender()
	ws := NewWorkSignal(1)
	commitC := make(chan *commitItem, 16)
	cb := newTestCallback()
	stopC := make(chan struct{})
	defer close(stopC)

	sw := newStepWorker(0, time.Millisecond, sender, ws, commitC, cb, stopC, nil)
	peer, lr := newTestPeer(t, 1, 1)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, nil, lr, cfg, nil, "", nil)
	sw.loadNode(node)
	tickPeerToLeader(peer)
	ws.Notify(1)
	sw.processReady()
	savedCmds(t, commitC, peer, node)
	node.commitPending.Store(false)

	node.SetRecovering(true)

	// Path 1: the ready path's inbox drain.
	if !node.Deliver(forwardedProposeMsg(peer, "ready-path")) {
		t.Fatal("failed to deliver to the inbox")
	}
	ws.Notify(1)
	sw.processReady()
	if got := savedCmds(t, commitC, peer, node); got["ready-path"] {
		t.Fatal("a forwarded Propose was appended while recovering (ready path)")
	}
	node.commitPending.Store(false)

	// Path 2: the commit-pending inbox drain.
	if !node.Deliver(forwardedProposeMsg(peer, "commit-pending-path")) {
		t.Fatal("failed to deliver to the inbox")
	}
	node.commitPending.Store(true)
	sw.processCommitPendingInbox(1, node)
	if got := savedCmds(t, commitC, peer, node); got["commit-pending-path"] {
		t.Fatal("a forwarded Propose was appended while recovering (commit-pending path)")
	}
	node.commitPending.Store(false)

	// Recovery over: a new forwarded Propose is appended.
	node.SetRecovering(false)
	if !node.Deliver(forwardedProposeMsg(peer, "after-recovery")) {
		t.Fatal("failed to deliver to the inbox")
	}
	ws.Notify(1)
	sw.processReady()
	if got := savedCmds(t, commitC, peer, node); !got["after-recovery"] {
		t.Fatal("a forwarded Propose after recovery was not appended")
	}
}
