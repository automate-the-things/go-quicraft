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
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// logRangeAckFixture is a commit worker holding one leader node whose next
// update carries entries to save, with a sender that records the node's
// LogReader range at the moment each ordered message leaves.
type logRangeAckFixture struct {
	cw     *commitWorker
	node   *Node
	peer   *raft.Peer
	lr     *logdb.LogReader
	update proto.Update

	mu       sync.Mutex
	sends    int
	lastSeen uint64
}

func newLogRangeAckFixture(t *testing.T) *logRangeAckFixture {
	t.Helper()
	f := &logRangeAckFixture{}
	sender := &sequencingSender{onSend: func([]proto.Message) {
		_, last := f.lr.IndexRange()
		f.mu.Lock()
		f.sends++
		f.lastSeen = last
		f.mu.Unlock()
	}}
	applyC := make(chan *applyItem, 16)
	applyPool := &sync.Pool{New: func() interface{} { return &applyItem{} }}
	f.cw = newCommitWorker(0, newTestLogDB(), sender, make(chan *commitItem, 16), applyC,
		applyPool, NewWorkSignal(1), nil, make(chan struct{}), nil)
	f.cw.noRetryDelay = true

	f.peer, f.lr = newTestPeer(t, 1, 1)
	cfg := config.Config{ShardID: 1, ReplicaID: 1}
	cfg.SetDefaults()
	f.node = NewNode(f.peer, newTestApplier(newTestSM()), f.lr, cfg, nil, "", nil)
	f.node.commitPending.Store(true)

	tickPeerToLeader(f.peer)
	initial, err := f.peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate (initial) failed: %v", err)
	}
	if err := f.peer.Commit(initial); err != nil {
		t.Fatalf("Commit (initial) failed: %v", err)
	}
	if _, err := f.peer.Propose([]proto.Entry{{Cmd: []byte("ack-order")}}); err != nil {
		t.Fatalf("propose failed: %v", err)
	}
	f.update, err = f.peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate failed: %v", err)
	}
	if len(f.update.EntriesToSave) == 0 {
		t.Fatal("update carries no entries to save")
	}
	return f
}

func (f *logRangeAckFixture) run(u proto.Update) {
	f.cw.batch = append(f.cw.batch[:0], u)
	f.cw.batchNodes = []*Node{f.node}
	f.cw.orderedMsgsBuf[u.ShardID] = []proto.Message{
		{Type: proto.ReplicateResp, From: 1, To: 2, ShardID: 1},
	}
	f.cw.processBatch()
}

// TestCommitWorker_LogRangeCoversEntriesBeforeAck pins the ordering the
// quorum-loss runbook's survivor read depends on: by the time a replica's
// ReplicateResp leaves, the LogReader range (what Host.LogRange reports)
// already covers every entry the batch persisted.
func TestCommitWorker_LogRangeCoversEntriesBeforeAck(t *testing.T) {
	f := newLogRangeAckFixture(t)
	want := f.update.EntriesToSave[len(f.update.EntriesToSave)-1].Index
	f.run(f.update)

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sends != 1 {
		t.Fatalf("ordered sends = %d, want 1", f.sends)
	}
	if f.lastSeen < want {
		t.Fatalf("LogReader last index at ack = %d, want >= %d (acknowledged entry not in range)",
			f.lastSeen, want)
	}
}

// TestCommitWorker_LogRangeRegistrationFailureSendsNoAck pins the failure
// side of the same ordering: when the LogReader refuses the persisted
// entries, the node fails and none of its ordered messages leave.
func TestCommitWorker_LogRangeRegistrationFailureSendsNoAck(t *testing.T) {
	f := newLogRangeAckFixture(t)
	_, processedBefore := f.peer.LogMarkers()

	// An entry past a gap: SaveState accepts it, the LogReader refuses it.
	_, last := f.lr.IndexRange()
	u := f.update
	u.EntriesToSave = []proto.Entry{{Index: last + 10, Term: f.update.EntriesToSave[0].Term}}
	f.run(u)

	f.mu.Lock()
	sends := f.sends
	f.mu.Unlock()
	if sends != 0 {
		t.Fatalf("ordered sends = %d, want 0 after a LogReader registration failure", sends)
	}
	if !f.node.IsFailed() {
		t.Fatal("node not failed after a LogReader registration failure")
	}
	if f.node.commitPending.Load() {
		t.Fatal("commitPending still set after the failure")
	}
	if _, processed := f.peer.LogMarkers(); processed != processedBefore {
		t.Fatalf("processed marker moved from %d to %d on a registration failure",
			processedBefore, processed)
	}
}
