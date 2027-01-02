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
	"fmt"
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

// poisonableLeader starts a cluster and waits for a leader x that publishes
// follower progress. before is that leader's ShardInfo; poison fails the state
// machine of the replica victim with a proposal to x and returns the
// proposal's error.
func poisonableLeader(t *testing.T) (c *transferCluster, x uint64, before *ShardInfo, poison func(victim uint64) error) {
	t.Helper()
	target := &atomic.Uint64{}
	c = newStatusCluster(t, nil, func(_, replicaID uint64) interface{} {
		return &targetedPoisonSM{replicaID: replicaID, target: target}
	})
	x, _ = c.leaderWithReplicas()
	h := c.hosts[x-1]
	before, err := h.ShardInfo(transferShard)
	if err != nil {
		t.Fatalf("ShardInfo before the failure: %v", err)
	}
	return c, x, before, func(victim uint64) error {
		target.Store(victim)
		ctx, cancel := context.WithTimeout(context.Background(), transferProposeTTL)
		defer cancel()
		_, proposeErr := h.SyncPropose(ctx, transferShard, poisonCmd)
		return proposeErr
	}
}

// failLeader trips the failure latch of a leader that had published follower
// progress. It returns the replica and its last ShardInfo before the failure.
// ok is false when the replica lost its leadership before the latch tripped:
// its frozen view then claims nothing, and the caller tries again.
func failLeader(t *testing.T) (c *transferCluster, x uint64, before *ShardInfo, ok bool) {
	t.Helper()
	c, x, before, poison := poisonableLeader(t)
	h := c.hosts[x-1]
	proposeErr := poison(x)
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

// failFollower trips the failure latch of a follower that knows its leader and
// returns the follower. ok is false when the proposal failed or the follower
// knew no other replica as leader when the latch tripped; the caller tries
// again.
func failFollower(t *testing.T) (c *transferCluster, y uint64, ok bool) {
	t.Helper()
	c, x, _, poison := poisonableLeader(t)
	y = x%uint64(len(c.hosts)) + 1
	h := c.hosts[y-1]
	if poison(y) != nil {
		return c, y, false
	}
	if !waitUntil(transferWait, h.engine.GetNode(transferShard).IsFailed) {
		t.Fatalf("follower %d never failed on the committed command", y)
	}
	leaderID, _, isLeader := testLoadNode(h, transferShard).leaderAndTerm()
	return c, y, leaderID != 0 && !isLeader
}

// shardReport is one of the Host calls that report a shard, reduced to its
// ShardInfo of transferShard.
type shardReport struct {
	name   string
	report func(h *Host) (*ShardInfo, error)
}

// shardReports returns every Host call that reports a shard.
func shardReports() []shardReport {
	only := func(shards []ShardInfo) (*ShardInfo, error) {
		if len(shards) != 1 {
			return nil, fmt.Errorf("%d shards reported, want 1", len(shards))
		}
		return &shards[0], nil
	}
	return []shardReport{
		{"ShardInfo", func(h *Host) (*ShardInfo, error) { return h.ShardInfo(transferShard) }},
		{"NodeHostInfo", func(h *Host) (*ShardInfo, error) {
			return only(h.NodeHostInfo(NodeHostInfoOption{SkipLogInfo: true}).ShardInfoList)
		}},
		{"HealthCheck", func(h *Host) (*ShardInfo, error) { return only(h.HealthCheck().Shards) }},
	}
}

// assertReportsFailed fails the test unless report shows the failed shard of h
// with Health ShardError, no leader and no follower progress.
func assertReportsFailed(t *testing.T, h *Host, r shardReport) {
	t.Helper()
	info, err := r.report(h)
	if err != nil {
		t.Errorf("%s after the failure: %v", r.name, err)
		return
	}
	if info.Health != ShardError {
		t.Errorf("%s: Health after the failure = %v, want %v", r.name, info.Health, ShardError)
	}
	if info.LeaderID != 0 || info.IsLeader || len(info.Replicas) > 0 {
		t.Errorf("%s: LeaderID = %d, IsLeader = %v, %d Replicas after the failure; want no leadership",
			r.name, info.LeaderID, info.IsLeader, len(info.Replicas))
	}
}

// failDuringReport calls report on a leader that publishes follower progress
// and trips its failure latch inside that call, directly before the report
// decides the shard's health. It returns the replica and what was reported.
// ok is false when the replica did not lead at that point or did not fail as
// leader; the caller tries again.
func failDuringReport(t *testing.T, report func(h *Host) (*ShardInfo, error)) (c *transferCluster, x uint64, got *ShardInfo, ok bool) {
	t.Helper()
	c, x, before, poison := poisonableLeader(t)
	h := c.hosts[x-1]
	ns, engNode := testLoadNode(h, transferShard), h.engine.GetNode(transferShard)
	leads := func() bool {
		_, term, isLeader := ns.leaderAndTerm()
		return isLeader && term == before.Term
	}

	called := false
	testHookBeforeShardHealth = func(uint64) {
		testHookBeforeShardHealth = nil
		called = true
		if engNode.IsFailed() || !leads() || len(engNode.ReplicaProgress()) == 0 {
			return
		}
		proposeErr := poison(x)
		ok = waitUntil(transferWait, engNode.IsFailed)
		if !ok && leads() {
			t.Fatalf("leader %d never failed; proposal: %v", x, proposeErr)
		}
	}
	defer func() { testHookBeforeShardHealth = nil }()
	got, err := report(h)
	if err != nil {
		t.Fatalf("report: %v", err)
	}
	if !called {
		t.Fatal("the report never reached the hook")
	}
	return c, x, got, ok
}

// TestShardInfo_FailureDuringReport trips a leader's failure latch while a
// report on it is being built. The report describes the shard before the
// failure or after it, never ShardError together with a leader or follower
// progress; the next report shows the failed shard.
func TestShardInfo_FailureDuringReport(t *testing.T) {
	const attempts = 5
	for _, tc := range shardReports() {
		t.Run(tc.name, func(t *testing.T) {
			var (
				c   *transferCluster
				x   uint64
				got *ShardInfo
				ok  bool
			)
			for range attempts {
				if c, x, got, ok = failDuringReport(t, tc.report); ok {
					break
				}
			}
			if !ok {
				t.Fatalf("no leader failed during a report in %d attempts", attempts)
			}
			if got.Health == ShardError && (got.LeaderID != 0 || got.IsLeader || len(got.Replicas) > 0) {
				t.Errorf("Health = %v with LeaderID = %d, IsLeader = %v, %d Replicas; want no leadership",
					got.Health, got.LeaderID, got.IsLeader, len(got.Replicas))
			}

			assertReportsFailed(t, c.hosts[x-1], tc)
			c.assertLeadsNothing(x, "failed")
		})
	}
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
	for _, r := range shardReports() {
		assertReportsFailed(t, h, r)
	}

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

// TestShardInfo_FailedFollowerReportsNoLeader fails the state machine of a
// follower that knows its leader. Every report shows the failed replica with no
// leader and no follower progress, though its last view still names the leader.
func TestShardInfo_FailedFollowerReportsNoLeader(t *testing.T) {
	const attempts = 5
	var (
		c  *transferCluster
		y  uint64
		ok bool
	)
	for range attempts {
		if c, y, ok = failFollower(t); ok {
			break
		}
	}
	if !ok {
		t.Fatalf("no follower failed while it knew its leader in %d attempts", attempts)
	}
	for _, r := range shardReports() {
		assertReportsFailed(t, c.hosts[y-1], r)
	}
	c.assertLeadsNothing(y, "failed")
}
