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
// shard. A later successful rotation, after which the store accepts writes
// again, does not clear the failure: the shard stays failed until it is
// stopped and started again.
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

	// The barrier rotates: the store accepts writes again. Nothing clears the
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
