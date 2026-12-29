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
	"context"
	"testing"
	"time"

	dbClient "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/client"
)

// TestIntegration_DB_QuorumLoss_ProposalFails verifies that when a 3-node
// cluster loses quorum (2 of 3 nodes stopped), proposals fail because the
// leader cannot commit entries without a majority. This exercises the
// CheckQuorum behavior per Raft specification.
func TestIntegration_DB_QuorumLoss_ProposalFails(t *testing.T) {
	cluster := newDBTestCluster(t, 3)
	defer cluster.close()

	trackers := cluster.startShard(1)
	leaderIdx := cluster.waitForClusterLeader(1, leaderElectionTimeout)
	t.Logf("leader elected at node[%d]", leaderIdx)

	// Warmup entry required after election (PhD 6.4).
	proposeAndWait(t, cluster, trackers, 1, "warmup", "ok")
	waitForReplication(t, cluster, trackers, 1, "warmup", "ok", defaultTimeout)

	// Verify the cluster is healthy with a successful proposal before quorum loss.
	proposeAndWait(t, cluster, trackers, 1, "pre-quorum-loss", "healthy")
	t.Logf("pre-quorum-loss proposal succeeded")

	// Stop one follower. An election since leaderIdx was read can have moved
	// the leadership, so this may be the leader itself; the two survivors still
	// hold a quorum either way.
	firstStopped := (leaderIdx + 1) % len(cluster.hosts)
	cluster.stopNode(firstStopped)
	t.Logf("stopped node[%d]", firstStopped)

	// The incumbent is the leader the two survivors agree on now, not the one
	// read before the warmup: a node that was already a follower would pass the
	// step-down check below at once.
	survivors := cluster.liveNodes()
	if len(survivors) != 2 {
		t.Fatalf("live nodes after the first stop = %v, want 2", survivors)
	}
	waitForCondition(t, failoverTimeout, "both survivors name one of them as the leader", func() bool {
		leaderIdx = cluster.findLeader(1)
		if leaderIdx < 0 {
			return false
		}
		for _, i := range survivors {
			leaderID, _, valid, err := cluster.hosts[i].GetLeaderID(1)
			if err != nil || !valid || leaderID != uint64(leaderIdx+1) {
				return false
			}
		}
		return true
	})
	t.Logf("incumbent leader is node[%d]", leaderIdx)

	// Stop the incumbent's remaining follower: the quorum is lost.
	for _, i := range survivors {
		if i != leaderIdx {
			cluster.stopNode(i)
			t.Logf("stopped follower node[%d]", i)
		}
	}
	if live := cluster.liveNodes(); len(live) != 1 || live[0] != leaderIdx {
		t.Fatalf("live nodes after the second stop = %v, want only the incumbent node[%d]", live, leaderIdx)
	}

	// Attempt a proposal with a short timeout. Without quorum, this must fail
	// because the leader cannot get acknowledgment from a majority of nodes.
	leaderHost := cluster.hosts[leaderIdx]
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	session := dbClient.NewNoOPSession(1, nil)
	cmd := encodeKVPut("quorum-loss-key", "should-fail")
	//quicraft:direct-propose the stranded INCUMBENT is the subject: it must fail to
	// commit now that its two followers are gone. proposeToLeader would find no
	// leader at all (CheckQuorum steps this replica down) and spin until its own
	// deadline, turning the assertion into a timeout.
	_, err := leaderHost.SyncPropose(ctx, session, cmd)
	if err == nil {
		t.Fatal("SyncPropose should fail when quorum is lost, but it succeeded")
	}
	t.Logf("SyncPropose correctly failed under quorum loss: %v", err)

	// A leader that never steps down fails the proposal by timeout too. With
	// CheckQuorum the incumbent must stop reporting itself as the leader.
	incumbentID := uint64(leaderIdx + 1)
	waitForCondition(t, leaderElectionTimeout, "incumbent steps down after quorum loss", func() bool {
		leaderID, _, valid, idErr := leaderHost.GetLeaderID(1)
		return idErr == nil && (!valid || leaderID != incumbentID)
	})

	// Also verify SyncRead fails without quorum (linearizable read requires
	// leader confirmation which depends on quorum).
	readCtx, readCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer readCancel()

	//quicraft:direct-read the incumbent that LOST QUORUM is the subject: a linearizable read
	// it cannot confirm must fail, and re-resolving would look for a
	// leader this partition is not allowed to have
	_, readErr := leaderHost.SyncRead(readCtx, 1, encodeKVGet("warmup"))
	if readErr == nil {
		t.Fatal("SyncRead should fail when quorum is lost, but it succeeded")
	}
	t.Logf("SyncRead correctly failed under quorum loss: %v", readErr)
}
