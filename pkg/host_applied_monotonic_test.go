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

package quicraft

import (
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// TestOnApplied_AppliedIndexNeverDecreases verifies the host's applied index
// for a shard only rises (#1600): an apply delivered after a snapshot
// recovery at an index below the current applied index leaves lastApplied
// unchanged, a confirmed read the higher index already satisfies still
// completes, and a later, higher apply raises lastApplied again.
func TestOnApplied_AppliedIndexNeverDecreases(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	cb := &hostEngineCallback{h: h}

	cb.OnApplied(1, []proto.Entry{{Key: 999, Index: 100}}, []sm.Result{{}})
	if got := ns.lastApplied.Load(); got != 100 {
		t.Fatalf("lastApplied = %d after apply at 100, want 100", got)
	}

	// A confirmed read at 90 registered before the lower apply: the shard
	// has applied 100, so the lower apply must complete it, not strand it.
	pool := NewRequestStatePool()
	rs := newRequestState(pool, 300, time.Time{}, true)
	rs.acquireRef()
	ns.pendingReadsMu.Lock()
	ns.pendingReads[300] = &pendingRead{rs: rs, confirmed: true, readIndex: 90}
	ns.pendingReadsMu.Unlock()
	h.addPendingOp()

	// The apply that follows a snapshot recovery at index 40.
	cb.OnApplied(1, []proto.Entry{{Key: 999, Index: 40}}, []sm.Result{{}})
	if got := ns.lastApplied.Load(); got != 100 {
		t.Fatalf("lastApplied = %d after a recovery apply at 40, want it to stay 100", got)
	}
	select {
	case result := <-rs.ResultC():
		if result.Err != nil || result.Value != 90 {
			t.Errorf("read result = (%d, %v), want (90, nil)", result.Value, result.Err)
		}
	default:
		t.Fatal("confirmed read at 90 was not completed with the applied index at 100")
	}
	rs.Release()

	// A higher apply raises the applied index.
	cb.OnApplied(1, []proto.Entry{{Key: 999, Index: 120}}, []sm.Result{{}})
	if got := ns.lastApplied.Load(); got != 120 {
		t.Fatalf("lastApplied = %d after apply at 120, want 120", got)
	}
}
