// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package engine

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// commitDrainItem builds a commit item for a single-voter leader on shardID
// carrying one proposed entry to persist.
func commitDrainItem(t *testing.T, shardID uint64) *commitItem {
	t.Helper()
	peer, lr := newTestPeer(t, shardID, 1)
	cfg := config.Config{ShardID: shardID, ReplicaID: 1}
	cfg.SetDefaults()
	node := NewNode(peer, nil, lr, cfg, nil, "", nil)
	node.commitPending.Store(true)
	tickPeerToLeader(peer)
	if _, err := peer.Propose([]proto.Entry{{Cmd: []byte("drain")}}); err != nil {
		t.Fatalf("propose on shard %d: %v", shardID, err)
	}
	update, err := peer.GetUpdate(true, 0)
	if err != nil {
		t.Fatalf("GetUpdate on shard %d: %v", shardID, err)
	}
	return &commitItem{update: update, node: node}
}

// TestCommitWorkerLoop_PanicAfterStopStillDrains verifies that a commit worker
// whose run panics during the shutdown drain still drains what is queued: the
// first shard's SaveState panics after stop, and the second shard's update,
// queued behind it, is persisted and forwarded to the apply worker.
func TestCommitWorkerLoop_PanicAfterStopStillDrains(t *testing.T) {
	_, restore := captureLogOutput(t)
	defer restore()

	cfg := newTestHostConfig()
	cfg.NumWorkers = 1
	e := NewEngine(cfg, newTestLogDB(), newTestSender(), nil, nil, nil)

	ldb := newTestLogDB()
	commitC := make(chan *commitItem, 16)
	applyC := make(chan *applyItem, 16)
	applyPool := &sync.Pool{New: func() interface{} { return &applyItem{} }}
	stopC := make(chan struct{})
	cw := newCommitWorker(0, ldb, nil, commitC, applyC, applyPool, NewWorkSignal(1), nil, stopC, nil)
	cw.noRetryDelay = true

	first := commitDrainItem(t, 1)
	second := commitDrainItem(t, 2)

	// The first batch holds only shard 1: its SaveState fails, and the retry
	// queues shard 2 behind it and panics.
	ldb.setSaveError(errors.New("disk error"))
	var once sync.Once
	cw.retryHookForTest = func(int) {
		once.Do(func() {
			ldb.setSaveError(nil)
			commitC <- second
			panic("injected commit worker panic during the shutdown drain")
		})
	}
	commitC <- first
	close(stopC)

	done := make(chan struct{})
	go func() {
		e.runCommitWorkerLoop(cw)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("runCommitWorkerLoop did not return after stop")
	}

	if n := len(commitC); n != 0 {
		t.Fatalf("%d update(s) left in commitC after the shutdown drain", n)
	}
	ldb.mu.Lock()
	persisted := false
	for _, u := range ldb.saved {
		if u.ShardID == 2 {
			persisted = true
		}
	}
	ldb.mu.Unlock()
	if !persisted {
		t.Fatal("shard 2's update was not persisted by the shutdown drain")
	}
	forwarded := false
	for len(applyC) > 0 {
		if item := <-applyC; item.update.ShardID == 2 {
			forwarded = true
		}
	}
	if !forwarded {
		t.Fatal("shard 2's update was not forwarded to the apply worker")
	}
}
