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

package dragonboat

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dbConfig "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
)

// TestWrapRequestState_FailureBeforeCommit pins that with NotifyCommit on, a
// request that times out before any commit notification delivers one result,
// the timeout. The request is a read: a proposal would be notified as soon as
// its entry is in the leader's own log, even if no quorum ever has it.
func TestWrapRequestState_FailureBeforeCommit(t *testing.T) {
	cfg := testNodeHostConfig(t.TempDir())
	cfg.NotifyCommit = true
	nh := newTestNodeHostWithConfig(t, cfg)
	const shardID = uint64(1)
	// Without CheckQuorum the leader keeps leading when it loses its quorum,
	// so it accepts a read it can never confirm.
	if err := nh.StartReplica(map[uint64]Target{1: nh.RaftAddress()}, false, testSMFactory(),
		dbConfig.Config{ShardID: shardID, ReplicaID: 1, ElectionRTT: 10, HeartbeatRTT: 1}); err != nil {
		t.Fatalf("StartReplica: %v", err)
	}
	waitAsyncMembershipReadable(t, nh, shardID, 1)

	ctx, cancel := context.WithTimeout(context.Background(), concurrentTestTimeout)
	defer cancel()
	// Replica 2 is a voter that never runs: from here on there is no quorum.
	if err := nh.SyncRequestAddReplica(ctx, shardID, 2, "localhost:9998", 0); err != nil {
		t.Fatalf("SyncRequestAddReplica: %v", err)
	}

	readCtx, cancelRead := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelRead()
	inner, err := nh.host.ReadIndex(readCtx, shardID)
	if err != nil {
		t.Fatalf("ReadIndex: %v", err)
	}
	rs := WrapRequestState(inner, true)
	results := rs.ResultC()
	select {
	case r := <-results:
		if r.Committed() || !r.Timeout() {
			t.Errorf("first result: Committed() = %v, Timeout() = %v, want only the timeout", r.Committed(), r.Timeout())
		}
	// The host fails expired requests in a sweep every 10 seconds, so the
	// result can come that long after the read's deadline.
	case <-time.After(3 * concurrentTestTimeout):
		t.Fatal("ResultC delivered nothing for a read whose deadline passed")
	}

	// Release waits for the goroutine that fills results, so a second
	// result would be in the channel now.
	rs.Release()
	select {
	case r := <-results:
		t.Fatalf("second result: Committed() = %v, Timeout() = %v, want none", r.Committed(), r.Timeout())
	default:
	}
}

// TestAsyncOpRequestState_ReleaseCancelsOp pins that Release cancels an
// operation still running and waits for it to return, and that a second
// Release does nothing.
func TestAsyncOpRequestState_ReleaseCancelsOp(t *testing.T) {
	ctx, cancelOp := context.WithCancel(context.Background())
	t.Cleanup(cancelOp)
	var cancels atomic.Int32
	var opReturned atomic.Bool
	started, canceled, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	finishOp := sync.OnceFunc(func() { close(finish) })
	t.Cleanup(finishOp)
	rs := newAsyncOpRequestState(func() {
		cancels.Add(1)
		cancelOp()
	}, func() RequestResult {
		close(started)
		<-ctx.Done()
		close(canceled)
		<-finish
		opReturned.Store(true)
		return RequestResult{code: RequestAborted}
	})
	select {
	case <-started:
	case <-time.After(concurrentTestTimeout):
		t.Fatal("the operation did not start")
	}

	release := func() <-chan struct{} {
		released := make(chan struct{})
		go func() {
			defer close(released)
			rs.Release()
		}()
		return released
	}
	first := release()
	select {
	case <-canceled:
	case <-time.After(concurrentTestTimeout):
		t.Fatal("Release did not cancel the operation")
	}
	select {
	case <-first:
		t.Fatal("Release returned while the operation was still running")
	case <-time.After(100 * time.Millisecond):
	}
	finishOp()
	select {
	case <-first:
	case <-time.After(concurrentTestTimeout):
		t.Fatal("Release did not return after the operation did")
	}
	if !opReturned.Load() {
		t.Fatal("Release returned before the operation did")
	}
	select {
	case <-release():
	case <-time.After(concurrentTestTimeout):
		t.Fatal("the second Release did not return")
	}
	if got := cancels.Load(); got != 1 {
		t.Fatalf("the operation was canceled %d times, want 1", got)
	}
}
