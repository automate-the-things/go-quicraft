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
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// TestCommitWorker_InvocationLimitFailsShardPastRotation pins the claim of
// docs/threat-model.md T3 and T5 (#1654): a write-ahead log write refused
// because the barrier's AEAD invocation budget is spent is not the sealed
// barrier's hold, so the commit worker exhausts its retries and fails the
// shard. The store then accepting writes again does not clear the failure:
// the shard stays failed until it is stopped and started again. The test
// below drives the same claim through a real barrier rotation.
func TestCommitWorker_InvocationLimitFailsShardPastRotation(t *testing.T) {
	ldb := newTestLogDB()
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	cw := newCommitWorker(0, ldb, newTestSender(), make(chan *commitItem, 16), make(chan *applyItem, 16),
		&sync.Pool{New: func() interface{} { return &applyItem{} }}, NewWorkSignal(1), newTestCallback(), stopC, nil)
	cw.noRetryDelay = true
	// The host binds the hold to the sealed barrier's refusal only.
	cw.sealHold = SealHold{
		IsSealed: func(err error) bool { return errors.Is(err, seal.ErrBarrierSealed) },
	}

	ldb.setSaveError(fmt.Errorf("wal write: %w", seal.ErrInvocationLimitExceeded))

	node := NewNode(nil, nil, nil, config.Config{ShardID: 1, ReplicaID: 1}, nil, "", nil)
	node.commitPending.Store(true)
	cw.batch = append(cw.batch[:0], proto.Update{ShardID: 1, ReplicaID: 1})
	cw.batchNodes = []*Node{node}
	cw.processBatch()

	if got := ldb.saveCount.Load(); got != int64(saveStateMaxRetries) {
		t.Fatalf("SaveState calls = %d, want %d: the invocation limit must not be held as a seal", got, saveStateMaxRetries)
	}
	if !node.IsFailed() {
		t.Fatal("shard not failed after its WAL write was refused at the invocation limit")
	}

	// The store accepts writes again, as after a rotation. Nothing clears the
	// latch, the step worker never steps the shard again, and its proposals
	// are refused with ErrShardFailed until it is stopped and started.
	ldb.setSaveError(nil)
	if !node.IsFailed() {
		t.Fatal("a successful rotation cleared the shard failure; the threat model says it needs a stop and start")
	}
	if err := handOffRefusal(node); !errors.Is(err, ErrShardFailed) {
		t.Fatalf("proposal refusal after rotation = %v, want ErrShardFailed", err)
	}
}

// TestCommitWorker_InvocationLimitShardStaysFailedAfterRealRotation drives the
// same claim through a real barrier and a real write-ahead log: the barrier's
// invocation budget is spent, the shard's WAL write is refused and the shard
// is failed, and the barrier is then really rotated. The WAL accepts writes
// under the new epoch, yet the shard stays failed and refuses proposals with
// ErrShardFailed: rotation does not restore it, a stop and start does.
func TestCommitWorker_InvocationLimitShardStaysFailedAfterRealRotation(t *testing.T) {
	ctx := context.Background()
	t.Cleanup(seal.AllowWeakKDFParams())
	strategy, err := seal.NewSoftwareStrategyFIPS(ctx, []byte("invocation-limit"), 1000)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
	}
	t.Cleanup(func() { strategy.Close() })
	cfg := seal.DefaultBarrierConfig(1)
	cfg.StatePersister = func(*seal.SealedRootKey) error { return nil }
	cfg.InvocationLimit = 64
	b := seal.MustNewBarrier(cfg)
	if err := b.Initialize(ctx, strategy, seal.Credentials{}); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}
	rb := realBarrier{Barrier: b, strategy: strategy}
	db := openBarrierWAL(t, rb)
	w := newRealWALWorker(t, db, map[uint64]realBarrier{1: rb, 2: rb})
	node, u := newLeaderNode(t, 1)
	otherNode, otherU := newLeaderNode(t, 2)

	// Spend the epoch key's budget.
	spent := false
	for i := 0; i < int(cfg.InvocationLimit)+1; i++ {
		if _, err := b.Encrypt(nil, []byte("spend")); err != nil {
			if !errors.Is(err, seal.ErrInvocationLimitExceeded) {
				t.Fatalf("Encrypt while spending the budget = %v, want ErrInvocationLimitExceeded", err)
			}
			spent = true
			break
		}
	}
	if !spent {
		t.Fatalf("Encrypt still succeeds after %d invocations; the limit is not enforced", cfg.InvocationLimit+1)
	}

	w.process([]*Node{node}, []proto.Update{u})
	if !node.IsFailed() {
		t.Fatal("shard not failed after its WAL write was refused at the invocation limit")
	}
	if n := w.cb.shardFailedCount.Load(); n != 1 {
		t.Fatalf("shards failed = %d, want 1", n)
	}

	// Rotate the barrier for real: a fresh epoch key with a fresh budget.
	before := b.CurrentEpoch()
	after, err := b.Rotate(ctx)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if after <= before {
		t.Fatalf("Rotate moved epoch %d to %d, want it to advance", before, after)
	}
	// The WAL accepts writes again: another shard's update persists through
	// the same commit worker.
	w.process([]*Node{otherNode}, []proto.Update{otherU})
	if otherNode.IsFailed() {
		t.Fatal("a shard written after the rotation failed; the rotated barrier must accept writes")
	}
	if term := persistedTerm(t, db, 2); term == 0 {
		t.Fatal("no hard state persisted for the shard written after the rotation")
	}

	// Nothing clears the failed shard.
	if !node.IsFailed() {
		t.Fatal("a successful rotation cleared the shard failure; the threat model says it needs a stop and start")
	}
	if err := handOffRefusal(node); !errors.Is(err, ErrShardFailed) {
		t.Fatalf("proposal refusal after rotation = %v, want ErrShardFailed", err)
	}
}
