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
	"sync/atomic"
	"testing"
	"time"

	dbConfig "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
)

// TestWrapRequestState_FailureBeforeCommit pins that with NotifyCommit on, a
// request that times out before its entry commits delivers one result, the
// timeout, and no commit notification.
func TestWrapRequestState_FailureBeforeCommit(t *testing.T) {
	nh := newTestNodeHost(t)
	const shardID = uint64(1)
	// Without CheckQuorum the leader keeps leading when it loses its quorum,
	// so it accepts a proposal it can never commit.
	if err := nh.StartReplica(map[uint64]Target{1: nh.RaftAddress()}, false, testSMFactory(),
		dbConfig.Config{ShardID: shardID, ReplicaID: 1, ElectionRTT: 10, HeartbeatRTT: 1}); err != nil {
		t.Fatalf("StartReplica: %v", err)
	}
	waitAsyncMembershipReadable(t, nh, shardID, 1)

	ctx, cancel := context.WithTimeout(context.Background(), concurrentTestTimeout)
	defer cancel()
	// Replica 2 is a voter that never runs: from here on nothing commits.
	if err := nh.SyncRequestAddReplica(ctx, shardID, 2, "localhost:9998", 0); err != nil {
		t.Fatalf("SyncRequestAddReplica: %v", err)
	}

	proposeCtx, cancelPropose := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelPropose()
	inner, err := nh.host.Propose(proposeCtx, shardID, []byte("never committed"))
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	rs := WrapRequestState(inner, true)
	results := rs.ResultC()
	select {
	case r := <-results:
		if r.Committed() || !r.Timeout() {
			t.Errorf("first result: Committed() = %v, Timeout() = %v, want only the timeout", r.Committed(), r.Timeout())
		}
	// The host fails expired requests in a sweep every 10 seconds, so the
	// result can come that long after the proposal's deadline.
	case <-time.After(3 * concurrentTestTimeout):
		t.Fatal("ResultC delivered nothing for a proposal whose context ended")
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
	started := make(chan struct{})
	rs := newAsyncOpRequestState(func() {
		cancels.Add(1)
		cancelOp()
	}, func() RequestResult {
		close(started)
		<-ctx.Done()
		opReturned.Store(true)
		return RequestResult{code: RequestAborted}
	})
	select {
	case <-started:
	case <-time.After(concurrentTestTimeout):
		t.Fatal("the operation did not start")
	}

	for _, call := range []string{"first", "second"} {
		released := make(chan struct{})
		go func() {
			defer close(released)
			rs.Release()
		}()
		select {
		case <-released:
		case <-time.After(concurrentTestTimeout):
			t.Fatalf("the %s Release did not return", call)
		}
		if !opReturned.Load() {
			t.Fatalf("the %s Release returned before the operation did", call)
		}
	}
	if got := cancels.Load(); got != 1 {
		t.Fatalf("the operation was canceled %d times, want 1", got)
	}
}
