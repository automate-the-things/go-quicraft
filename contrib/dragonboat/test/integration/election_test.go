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
	"fmt"
	"testing"
	"time"
)

// TestIntegration_DB_TermMonotonicity verifies that Raft terms are strictly
// monotonically increasing across leader elections per Raft Section 5.2. After
// a leader failure and new election, the new term must be strictly greater than
// the old term.
func TestIntegration_DB_TermMonotonicity(t *testing.T) {
	cluster := newDBTestCluster(t, 3)
	defer cluster.close()

	trackers := cluster.startShard(1)
	leaderIdx := cluster.waitForClusterLeader(1, leaderElectionTimeout)
	t.Logf("initial leader at node[%d]", leaderIdx)

	// Warmup entry: its commit is an entry of the leader's own term (PhD 6.4).
	proposeAndWait(t, cluster, trackers, 1, "warmup", "ok")
	waitForReplication(t, cluster, trackers, 1, "warmup", "ok", defaultTimeout)

	// Take the old leader and its term from one reading, just before the stop.
	// The leader found above may have been replaced since: observing a leader
	// does not pin it. A change between this reading and the stop is harmless,
	// because any later leader has a higher term than the one read here.
	oldLeaderIdx, oldTerm := waitForLeaderTerm(t, cluster, 1, leaderElectionTimeout)
	if oldTerm == 0 {
		t.Fatal("oldTerm should be > 0 after election")
	}
	t.Logf("old leader node[%d] term = %d", oldLeaderIdx, oldTerm)

	// Stop the leader to force a new election.
	cluster.stopNode(oldLeaderIdx)
	t.Logf("stopped leader node[%d]", oldLeaderIdx)

	// Wait for a new leader among survivors.
	newLeaderIdx := cluster.waitForClusterLeader(1, failoverTimeout)
	if newLeaderIdx == oldLeaderIdx {
		t.Fatal("new leader must not be the stopped node")
	}
	t.Logf("new leader at node[%d]", newLeaderIdx)

	// Get the new term from the new leader.
	newLeaderHost := cluster.hosts[newLeaderIdx]
	_, newTerm, newValid, newErr := newLeaderHost.GetLeaderID(1)
	if newErr != nil {
		t.Fatalf("GetLeaderID on new leader failed: %v", newErr)
	}
	if !newValid {
		t.Fatal("GetLeaderID returned valid=false on new leader")
	}

	// Assert strict monotonicity: newTerm > oldTerm (Raft Section 5.2).
	if newTerm <= oldTerm {
		t.Fatalf("term monotonicity violated: newTerm=%d <= oldTerm=%d", newTerm, oldTerm)
	}
	t.Logf("term monotonicity verified: oldTerm=%d < newTerm=%d", oldTerm, newTerm)
}

// waitForLeaderTerm polls until a live node reports itself as the leader of
// shardID, and returns the index of that node and the term from the same
// GetLeaderID reading. An error or valid=false is tried again. At the timeout
// the test fails with the last value seen.
func waitForLeaderTerm(t *testing.T, cluster *dbTestCluster, shardID uint64, timeout time.Duration) (int, uint64) {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	last := "no live node"
	for {
		for i, nh := range cluster.hosts {
			if cluster.stopped[i].Load() {
				continue
			}
			leaderID, term, valid, err := nh.GetLeaderID(shardID)
			if err == nil && valid && leaderID == uint64(i+1) {
				return i, term
			}
			last = fmt.Sprintf("node[%d]: leaderID=%d term=%d valid=%t err=%v", i, leaderID, term, valid, err)
		}
		select {
		case <-deadline.C:
			t.Fatalf("no node reported itself as leader of shard %d within %v; last reading: %s", shardID, timeout, last)
		case <-ticker.C:
		}
	}
}
