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
	"maps"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// targetedPoisonSM is a poisonApplySM that refuses poisonCmd only on the
// replica target names, so the other voters stay healthy.
type targetedPoisonSM struct {
	poisonApplySM
	replicaID uint64
	target    *atomic.Uint64
}

func (m *targetedPoisonSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	if m.target.Load() == m.replicaID {
		return m.poisonApplySM.Update(ctx, entries, results)
	}
	for i := range results {
		results[i] = sm.Result{Value: entries[i].Index}
	}
	return nil
}

// failLeader trips the failure latch of a leader that had published follower
// progress. It returns the replica and its last ShardInfo before the failure.
// ok is false when the replica lost its leadership before the latch tripped:
// its frozen view then claims nothing, and the caller tries again.
func failLeader(t *testing.T) (c *transferCluster, x uint64, before *ShardInfo, ok bool) {
	t.Helper()
	target := &atomic.Uint64{}
	c = newStatusCluster(t, nil, func(_, replicaID uint64) interface{} {
		return &targetedPoisonSM{replicaID: replicaID, target: target}
	})
	x, _ = c.agreedLeader(transferWait)
	c.awaitLeaderReplicas(x)
	h := c.hosts[x-1]
	before, err := h.ShardInfo(transferShard)
	if err != nil {
		t.Fatalf("ShardInfo before the failure: %v", err)
	}

	target.Store(x)
	ctx, cancel := context.WithTimeout(context.Background(), transferProposeTTL)
	defer cancel()
	_, proposeErr := h.SyncPropose(ctx, transferShard, poisonCmd)
	if proposeErr == nil {
		return c, x, before, false
	}
	failed := waitUntil(transferWait, func() bool {
		info, infoErr := h.ShardInfo(transferShard)
		return infoErr == nil && info.Health == ShardError
	})
	_, term, isLeader := testLoadNode(h, transferShard).leaderAndTerm()
	if !isLeader || term != before.Term {
		return c, x, before, false
	}
	if !failed {
		t.Fatalf("leader %d never reported ShardError; proposal: %v", x, proposeErr)
	}
	return c, x, before, len(h.engine.GetNode(transferShard).ReplicaProgress()) > 0
}

// TestShardInfo_FailedLeaderReportsNoLeadership fails the state machine of a
// leader that had published follower progress. The failed replica reports no
// leader and no follower progress, as a paused one does, with Health
// ShardError; the fields that describe its last state keep their values.
func TestShardInfo_FailedLeaderReportsNoLeadership(t *testing.T) {
	const attempts = 5
	var (
		c      *transferCluster
		x      uint64
		before *ShardInfo
		ok     bool
	)
	for range attempts {
		if c, x, before, ok = failLeader(t); ok {
			break
		}
	}
	if !ok {
		t.Fatalf("no leader failed while it led in %d attempts", attempts)
	}
	h := c.hosts[x-1]
	ns := testLoadNode(h, transferShard)

	c.assertLeadsNothing(x, "failed")

	info, err := h.ShardInfo(transferShard)
	if err != nil {
		t.Fatalf("ShardInfo: %v", err)
	}
	if info.Health != ShardError {
		t.Errorf("Health = %v, want %v", info.Health, ShardError)
	}
	if info.Paused {
		t.Error("Paused = true on a failed replica that was never paused")
	}
	if info.Term != before.Term {
		t.Errorf("Term = %d, want the last published %d", info.Term, before.Term)
	}
	if last := ns.lastApplied.Load(); info.LastApplied != last || last < before.LastApplied {
		t.Errorf("LastApplied = %d, want the last value %d (at least %d)",
			info.LastApplied, last, before.LastApplied)
	}
	if len(info.Nodes) != len(c.hosts) || !maps.Equal(info.Nodes, before.Nodes) {
		t.Errorf("Nodes = %v, want the last value %v", info.Nodes, before.Nodes)
	}

	// The last raft state stays readable for a diagnosis.
	diag, err := h.DiagRaftState(transferShard)
	if err != nil {
		t.Fatalf("DiagRaftState: %v", err)
	}
	if diag.Term != before.Term || !strings.HasPrefix(diag.State, "leader(") {
		t.Errorf("DiagRaftState = %+v, want the last leader state of term %d", diag, before.Term)
	}
	if status := h.HealthCheck().Status; status != "degraded" {
		t.Errorf("HealthCheck Status = %q, want %q", status, "degraded")
	}
}
