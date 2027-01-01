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
	"context"
	"testing"
	"time"
)

// TestExecuteOnLeader_LocalCallerOnUnreadyLeaderWaits: a request made on the
// leader itself, before the leader has committed an entry of its term, waits
// for that and then runs in-process, once, under the term.
func TestExecuteOnLeader_LocalCallerOnUnreadyLeaderWaits(t *testing.T) {
	c := newExecCluster(t)
	c.serve(nil)
	for id := uint64(1); id <= 3; id++ {
		c.view(id, 1, 5)
	}

	res := c.execute(context.Background(), 1, "req")
	// The absence of an execution in this window is the behaviour under test.
	select {
	case id := <-c.started:
		t.Fatalf("the handler ran on replica %d before the leader was ready", id)
	case r := <-res:
		t.Fatalf("ExecuteOnLeader = (%q, %v) before the leader was ready, want it to wait", r.reply, r.err)
	case <-time.After(100 * time.Millisecond):
	}
	c.wantRuns(map[uint64][]uint64{})

	c.ready(1)
	wantReply(t, c.result(res), "1@5:req")
	c.wantRuns(map[uint64][]uint64{5: {1}})
	c.quiet()
}
