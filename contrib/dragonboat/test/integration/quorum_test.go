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
	"fmt"
	"testing"
	"time"

	dragonboat "github.com/jeremyhahn/go-quicraft/contrib/dragonboat"
	dbClient "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/client"
)

// raftView is what one node reports about shard 1.
type raftView struct {
	// leaderID and term are the pair the host published last. It lags the raft
	// peer, and a term that rises while no leader is known is not published.
	leaderID, term uint64
	// raftTerm is the term of the raft peer itself, read after the pair.
	raftTerm uint64
	// lastIndex is the last index of the node's own log.
	lastIndex uint64
	err       error
}

// viewShard1 reads the raftView of nh.
func viewShard1(nh *dragonboat.NodeHost) raftView {
	var v raftView
	if v.leaderID, v.term, _, v.err = nh.GetLeaderID(1); v.err != nil {
		return v
	}
	reader, err := nh.GetLogReader(1)
	if err != nil {
		v.err = err
		return v
	}
	v.lastIndex, v.raftTerm = reader.NodeState()
	return v
}

// reports says whether the node names leaderID (0 for no leader) in term, and
// its raft peer has not moved past that term.
func (v raftView) reports(leaderID, term uint64) bool {
	return v.err == nil && v.leaderID == leaderID && v.term == term && v.raftTerm == term
}

func (v raftView) String() string {
	if v.err != nil {
		return fmt.Sprintf("error %v", v.err)
	}
	return fmt.Sprintf("leader %d in term %d (raft term %d, last index %d)", v.leaderID, v.term, v.raftTerm, v.lastIndex)
}

// pollUntil polls done until it returns true, and reports false at the timeout.
func pollUntil(timeout time.Duration, done func() bool) bool {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for !done() {
		select {
		case <-deadline.C:
			return false
		case <-ticker.C:
		}
	}
	return true
}

// loseQuorum proposes on the incumbent, whose last follower has just stopped,
// and waits until it gives up its role in term. It returns "" when that is
// proven, and otherwise what showed that the incumbent had lost term to an
// election before the cut. An incumbent that keeps its role fails the test.
//
// The proof reads the raft term beside the published leader. With one voter
// stopped, another leader needs the incumbent's vote in a higher term, so an
// incumbent still in term has seen no other leader, and only the quorum check
// ends its role without a new term. PreVote keeps it in term afterwards: it
// cannot win a pre-vote alone. Leader events would not do, because the engine
// samples the leader and can merge two changes into one event.
func loseQuorum(t *testing.T, incumbent *dragonboat.NodeHost, id, term uint64) string {
	t.Helper()

	atCut := viewShard1(incumbent)
	if !atCut.reports(id, term) {
		return fmt.Sprintf("at the cut node[%d] reports %v, want itself in term %d", id-1, atCut, term)
	}

	// Attempt a proposal with a short timeout. Without quorum, this must fail
	// because the leader cannot get acknowledgment from a majority of nodes.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	session := dbClient.NewNoOPSession(1, nil)
	cmd := encodeKVPut("quorum-loss-key", "should-fail")
	//quicraft:direct-propose the stranded INCUMBENT is the subject: it must fail to
	// commit now that its two followers are gone. proposeToLeader would find no
	// leader at all (CheckQuorum steps this replica down) and spin until its own
	// deadline, turning the assertion into a timeout.
	_, err := incumbent.SyncPropose(ctx, session, cmd)
	if err == nil {
		t.Fatalf("SyncPropose on node[%d] in term %d should fail when quorum is lost, but it succeeded; last view: %v",
			id-1, term, viewShard1(incumbent))
	}
	t.Logf("SyncPropose correctly failed under quorum loss: %v", err)

	// Only a leader appends a proposal, and no other node is left to send one:
	// a longer log shows that the incumbent still led after the cut.
	if v := viewShard1(incumbent); v.err != nil || v.lastIndex <= atCut.lastIndex {
		return fmt.Sprintf("node[%d] did not append the proposal as the leader of term %d: %v, at the cut %v", id-1, term, v, atCut)
	}

	// A leader that never steps down fails the proposal by timeout too. With
	// CheckQuorum the incumbent must go from leading term to no leader in it.
	var last raftView
	lostTerm := false
	settled := pollUntil(leaderElectionTimeout, func() bool {
		last = viewShard1(incumbent)
		if last.reports(0, term) {
			return true
		}
		lostTerm = last.err == nil && !last.reports(id, term)
		return lostTerm
	})
	if !settled {
		t.Fatalf("timed out after %v waiting for node[%d] to step down in term %d after quorum loss; last view: %v",
			leaderElectionTimeout, id-1, term, last)
	}
	if lostTerm {
		return fmt.Sprintf("node[%d] left term %d by an election: %v", id-1, term, last)
	}
	t.Logf("node[%d] stepped down in term %d: %v", id-1, term, last)
	return ""
}

// TestIntegration_DB_QuorumLoss_ProposalFails verifies that when a 3-node
// cluster loses quorum (2 of 3 replicas stopped), proposals and linearizable
// reads fail and the leader of that moment gives up its role without another
// leader. This exercises the CheckQuorum behavior per Raft specification.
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

	survivors := cluster.liveNodes()
	if len(survivors) != 2 {
		t.Fatalf("live nodes after the first stop = %v, want 2", survivors)
	}

	// The incumbent is the leader both survivors name in one term now, not the
	// one read before the warmup. They can still name it after the other one has
	// won a newer term. loseQuorum finds that out; the follower's replica then
	// starts again and the new leader is the next incumbent.
	deadline := time.Now().Add(failoverTimeout)
	retryReason := "no earlier attempt"
	var leaderHost *dragonboat.NodeHost
	for {
		var followerIdx int
		var term uint64
		var views [2]raftView
		agreed := pollUntil(time.Until(deadline), func() bool {
			for i, idx := range survivors {
				views[i] = viewShard1(cluster.hosts[idx])
			}
			term = views[0].term
			for i, idx := range survivors {
				id := uint64(idx + 1)
				if views[0].reports(id, term) && views[1].reports(id, term) {
					leaderIdx, followerIdx = idx, survivors[1-i]
					return true
				}
			}
			return false
		})
		if !agreed {
			t.Fatalf("timed out after %v waiting for a leader that led when its quorum was cut: node[%d] reports %v, node[%d] reports %v; last attempt: %s",
				failoverTimeout, survivors[0], views[0], survivors[1], views[1], retryReason)
		}
		t.Logf("incumbent leader is node[%d] in term %d", leaderIdx, term)

		// Stop the incumbent's remaining follower: the quorum is lost. Only its
		// replica stops, so that it can start again with its log.
		leaderHost = cluster.hosts[leaderIdx]
		if err := cluster.hosts[followerIdx].StopShard(1); err != nil {
			t.Fatalf("StopShard on follower node[%d] in term %d failed: %v; last view of node[%d]: %v",
				followerIdx, term, err, leaderIdx, viewShard1(leaderHost))
		}
		t.Logf("stopped follower replica on node[%d]", followerIdx)

		if retryReason = loseQuorum(t, leaderHost, uint64(leaderIdx+1), term); retryReason == "" {
			break
		}
		t.Logf("trying again: %s", retryReason)
		if time.Now().After(deadline) {
			t.Fatalf("no leader led when its quorum was cut within %v; last attempt: %s", failoverTimeout, retryReason)
		}
		createFn, _ := dbKVCreateFunc()
		if err := cluster.hosts[followerIdx].StartReplica(nil, true, createFn, cluster.shardConfig(1, uint64(followerIdx+1))); err != nil {
			t.Fatalf("restart of the replica on node[%d] after term %d failed: %v; last attempt: %s", followerIdx, term, err, retryReason)
		}
	}

	// Also verify SyncRead fails without quorum (linearizable read requires
	// leader confirmation which depends on quorum).
	readCtx, readCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer readCancel()

	//quicraft:direct-read the incumbent that LOST QUORUM is the subject: a linearizable read
	// it cannot confirm must fail, and re-resolving would look for a
	// leader this partition is not allowed to have
	_, readErr := leaderHost.SyncRead(readCtx, 1, encodeKVGet("warmup"))
	if readErr == nil {
		t.Fatalf("SyncRead on node[%d] should fail when quorum is lost, but it succeeded; last view: %v", leaderIdx, viewShard1(leaderHost))
	}
	t.Logf("SyncRead correctly failed under quorum loss: %v", readErr)
}
