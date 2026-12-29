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

//go:build integration

package integration_test

import (
	"sync"
	"testing"
	"time"

	dbClient "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/client"
)

// TestIntegration_DB_ProposeSurvivesLeaderLoss proposes while the shard cannot
// have a leader, and requires that same call to commit once a successor is
// elected.
//
// It guards the RE-RESOLVE inside tryProposeToLeader, which nothing else can.
// The build gate in the parent module (test/buildgates) enforces that proposals
// go through these helpers; it cannot tell whether the helper still resolves
// the leader on every attempt. Hoist that resolve out of the retry loop and
// every other test in this suite stays green while this one fails.
//
// TestIntegration_DB_LeaderFailover covers the neighbouring case and
// deliberately does not cover this one: it waits for the successor BEFORE
// proposing, so it never enters the window.
//
// The window is held open and not raced for: after the leader, one survivor
// stops too, and one replica of three elects nobody until that survivor is
// back.
func TestIntegration_DB_ProposeSurvivesLeaderLoss(t *testing.T) {
	cluster := newDBTestCluster(t, 3)
	defer cluster.close()

	trackers := cluster.startShard(1)
	cluster.waitForClusterLeader(1, leaderElectionTimeout)

	// Warmup entry: its commit is an entry of the leader's own term (PhD 6.4).
	proposeAndWait(t, cluster, trackers, 1, "warmup", "ok")
	waitForReplication(t, cluster, trackers, 1, "warmup", "ok", defaultTimeout)

	leaderIdx, term := stopLeader(t, cluster, dbTestShardConfig, nil)
	survivors := cluster.liveNodes()
	if len(survivors) != 2 {
		t.Fatalf("live nodes after the leader stopped = %v, want 2", survivors)
	}

	// Stop both survivors and start only one again. A survivor that kept
	// running could have won an election just before the other one stopped, and
	// publish that late. A replica that starts alone can never have a leader.
	aloneIdx, awayIdx := survivors[0], survivors[1]
	for _, idx := range survivors {
		if err := cluster.hosts[idx].StopShard(1); err != nil {
			t.Fatalf("StopShard on survivor node[%d] failed: %v", idx, err)
		}
	}
	startStoppedReplica(t, cluster, aloneIdx)
	requireNoLeader := func(when string) {
		t.Helper()
		if v := viewShard1(cluster.hosts[aloneIdx]); v.err != nil || v.leaderID != 0 {
			t.Fatalf("%s node[%d] reports %v, want no leader", when, aloneIdx, v)
		}
	}
	requireNoLeader("before the proposal")

	type outcome struct {
		proposal dbProposal
		err      error
	}
	// The time without a leader counts against the proposal's own budget, so it
	// gets more than the election alone needs.
	const budgetMargin = defaultTimeout
	lookedUp := make(chan struct{})
	var reportOnce sync.Once
	cluster.onNoLeader = func() { reportOnce.Do(func() { close(lookedUp) }) }
	outcomes := make(chan outcome, 1)
	go func() {
		defer close(outcomes)
		session := dbClient.NewNoOPSession(1, nil)
		proposal, err := cluster.tryProposeToLeader(session, encodeKVPut("post-loss", "committed"), failoverTimeout+budgetMargin)
		outcomes <- outcome{proposal, err}
	}()
	// Runs before cluster.close: the call ends at its budget at the latest.
	defer func() {
		for range outcomes {
		}
	}()

	// The second survivor stays away until the call has looked for a leader and
	// found none. Without that report the first lookup could come after the
	// election, and a call that resolves the leader only once would pass.
	failReturned := func(got outcome) {
		t.Helper()
		t.Fatalf("the proposal returned while the shard had no leader: node index %d, error %v", got.proposal.Index, got.err)
	}
	select {
	case <-lookedUp:
	case got := <-outcomes:
		failReturned(got)
	case <-time.After(defaultTimeout):
		t.Fatalf("the proposal reported no lookup without a leader within %v", defaultTimeout)
	}
	// A call that gives up after that lookup returns in this time.
	select {
	case got := <-outcomes:
		failReturned(got)
	case <-time.After(10 * leaderRetryInterval):
	}
	requireNoLeader("while the proposal waits")
	t.Logf("the proposal waits on a shard without a leader; starting node[%d] again", awayIdx)

	startStoppedReplica(t, cluster, awayIdx)
	got := <-outcomes
	if got.err != nil {
		t.Fatalf("the proposal that waited for the election failed within %v: %v", failoverTimeout+budgetMargin, got.err)
	}
	proposal := got.proposal
	if proposal.Index == leaderIdx {
		t.Fatalf("entry was accepted by the stopped node[%d]", leaderIdx)
	}
	if proposal.Result.Value != uint64(len("committed")) {
		t.Fatalf("result.Value = %d, want %d", proposal.Result.Value, len("committed"))
	}
	t.Logf("entry committed on the successor, node[%d]", proposal.Index)

	waitForSuccessor(t, cluster, leaderIdx, term)

	// And it must be a real commit, visible on every surviving replica.
	waitForReplication(t, cluster, trackers, 1, "post-loss", "committed", failoverTimeout)
}

// startStoppedReplica starts the stopped replica of shard 1 on node idx again,
// from its own log and with a new state machine that the cluster tracks.
func startStoppedReplica(t *testing.T, cluster *dbTestCluster, idx int) {
	t.Helper()

	createFn, tracker := dbKVCreateFunc()
	if err := cluster.hosts[idx].StartReplica(nil, true, createFn, cluster.shardConfig(1, uint64(idx+1))); err != nil {
		t.Fatalf("restart of the replica on node[%d] failed: %v", idx, err)
	}
	cluster.hostsMu.Lock()
	cluster.trackers[idx] = tracker
	cluster.hostsMu.Unlock()
}
