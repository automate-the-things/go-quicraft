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
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// TestCommitWorker_InvocationLimitFailsShardPastRotation pins the claim of
// docs/threat-model.md T3 and T5 (#1654): a write-ahead log write refused
// because the barrier's AEAD invocation budget is spent is not the sealed
// barrier's hold, so the commit worker exhausts its retries and fails the
// shard. It runs on a real WAL under a real barrier whose budget is spent:
// the barrier then really rotates and encrypts again, yet a proposal to the
// failed shard is still refused with ErrShardFailed, and only a new
// incarnation of the shard (a stop and start) persists and takes proposals.
func TestCommitWorker_InvocationLimitFailsShardPastRotation(t *testing.T) {
	const limit = 4
	b := newLimitedBarrier(t, limit)
	db := openBarrierWAL(t, b)
	w := newRealWALWorker(t, db, map[uint64]realBarrier{1: b})

	// Spend the epoch key's budget, so the WAL write below is refused by the
	// barrier itself, not by a stubbed error.
	spent := false
	for range limit + 1 {
		if _, err := b.Encrypt(nil, []byte("spend")); err != nil {
			if !errors.Is(err, seal.ErrInvocationLimitExceeded) {
				t.Fatalf("Encrypt while spending the budget: %v", err)
			}
			spent = true
			break
		}
	}
	if !spent {
		t.Fatalf("the barrier never refused within %d encrypts", limit+1)
	}

	node, u := newLeaderNode(t, 1)
	w.process([]*Node{node}, []proto.Update{u})
	if !node.IsFailed() {
		t.Fatal("shard not failed after its WAL write was refused at the invocation limit")
	}
	if got := w.retries.Load(); got != int64(saveStateMaxRetries-1) {
		t.Fatalf("retry backoffs = %d, want %d: the invocation limit must not be held as a seal", got, saveStateMaxRetries-1)
	}
	if persistedTerm(t, db, 1) != 0 {
		t.Fatal("the refused write persisted")
	}

	// The barrier really rotates, and the new epoch key encrypts again.
	before := b.CurrentEpoch()
	after, err := b.Rotate(context.Background())
	if err != nil {
		t.Fatalf("Rotate after the budget was spent: %v", err)
	}
	if after <= before {
		t.Fatalf("Rotate moved the epoch from %d to %d, want a new epoch", before, after)
	}
	if _, err := b.Encrypt(nil, []byte("after rotation")); err != nil {
		t.Fatalf("Encrypt after Rotate: %v", err)
	}

	// A real proposal after the rotation is refused: the failed shard's
	// proposal queue stays closed, and the refusal is ErrShardFailed.
	var at uint64
	if node.DeliverTrackedProposal([]proto.Entry{{Cmd: []byte("after rotation")}}, &at) {
		t.Fatal("the failed shard accepted a proposal after the rotation")
	}
	if !node.IsFailed() {
		t.Fatal("the rotation cleared the shard failure; the threat model says it needs a stop and start")
	}
	if err := handOffRefusal(node); !errors.Is(err, ErrShardFailed) {
		t.Fatalf("proposal refusal after rotation = %v, want ErrShardFailed", err)
	}

	// Stop and start: StopShard and StartShard are Host methods, so the engine
	// harness models the start as what it builds, a new incarnation of the
	// shard on the same WAL and commit worker. It persists through the
	// rotated barrier and takes proposals again.
	restarted, u2 := newLeaderNode(t, 1)
	w.process([]*Node{restarted}, []proto.Update{u2})
	if restarted.IsFailed() {
		t.Fatal("the restarted shard failed after the rotation")
	}
	if persistedTerm(t, db, 1) == 0 {
		t.Fatal("the restarted shard's write did not persist after the rotation")
	}
	if !restarted.DeliverTrackedProposal([]proto.Entry{{Cmd: []byte("after restart")}}, &at) {
		t.Fatal("the restarted shard refused a proposal")
	}
}

// newLimitedBarrier is newRealBarrier with an invocation limit of limit, kept
// by the default in-memory counter.
func newLimitedBarrier(t *testing.T, limit int64) realBarrier {
	t.Helper()
	_ = seal.AllowWeakKDFParams()
	strategy, err := seal.NewSoftwareStrategyFIPS(context.Background(), []byte("invocation-limit"), 1000)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
	}
	t.Cleanup(func() { strategy.Close() })
	cfg := seal.DefaultBarrierConfig(1)
	cfg.StatePersister = func(*seal.SealedRootKey) error { return nil }
	cfg.InvocationCounter = nil
	cfg.InvocationLimit = limit
	b := seal.MustNewBarrier(cfg)
	if err := b.Initialize(context.Background(), strategy, seal.Credentials{}); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}
	return realBarrier{Barrier: b, strategy: strategy}
}
