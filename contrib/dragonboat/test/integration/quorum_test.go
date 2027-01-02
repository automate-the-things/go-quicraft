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
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	dragonboat "github.com/jeremyhahn/go-quicraft/contrib/dragonboat"
	dbClient "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/client"
	dbConfig "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
	dbSM "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/statemachine"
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

// nodeViews holds one raftView for each live node, by node index.
type nodeViews map[int]raftView

// viewLiveNodes reads the raftView of every live node.
func viewLiveNodes(cluster *dbTestCluster) nodeViews {
	views := make(nodeViews)
	for _, idx := range cluster.liveNodes() {
		views[idx] = viewShard1(cluster.hosts[idx])
	}
	return views
}

// agreedLeader returns the index and term of the leader that every node names
// in one term, and false when they do not agree on one.
func (vs nodeViews) agreedLeader() (idx int, term uint64, ok bool) {
	for i, v := range vs {
		if v.leaderID == uint64(i+1) {
			idx, term, ok = i, v.term, true
			break
		}
	}
	for _, v := range vs {
		ok = ok && v.reports(uint64(idx+1), term)
	}
	return idx, term, ok
}

func (vs nodeViews) String() string {
	parts := make([]string, 0, len(vs))
	for _, idx := range slices.Sorted(maps.Keys(vs)) {
		parts = append(parts, fmt.Sprintf("node[%d] reports %v", idx, vs[idx]))
	}
	return strings.Join(parts, ", ")
}

// stopLeaderAttempts bounds how often stopLeader starts again because an
// election came in between.
const stopLeaderAttempts = 5

// stopLeader stops the node that leads shard 1 and returns its index and the
// term it led in. beforeStop, if not nil, runs on the leader first. cfgFn is
// the configuration the shard was started with.
//
// The leader is the one every live node names in one term, looked at again
// after beforeStop. Its replica stops first, and the survivors' raft terms are
// read right after that. Survivors still in the leader's term have voted for
// nobody in a newer one, so no other leader was elected before the stop. If a
// survivor has moved on, the election can have come before the stop: the
// replica starts again with its log, and the new leader is the next candidate.
//
// One case stays open: a leader that lost contact with its quorum and gave up
// its role between the last look and the stop, while no survivor had voted
// yet. It was still the last leader of its term, and the shard has to elect
// another one in a newer term either way.
func stopLeader(t *testing.T, cluster *dbTestCluster, cfgFn func(shardID, replicaID uint64) dbConfig.Config, beforeStop func(leaderIdx int)) (int, uint64) {
	t.Helper()

	retryReason := "no earlier attempt"
	for range stopLeaderAttempts {
		var views nodeViews
		var idx int
		var term uint64
		if !pollUntil(failoverTimeout, func() bool {
			var ok bool
			views = viewLiveNodes(cluster)
			idx, term, ok = views.agreedLeader()
			return ok
		}) {
			t.Fatalf("timed out after %v waiting for a leader that all live nodes name in one term: %v; last attempt: %s",
				failoverTimeout, views, retryReason)
		}

		if beforeStop != nil {
			beforeStop(idx)
			views = viewLiveNodes(cluster)
			if nowIdx, nowTerm, ok := views.agreedLeader(); !ok || nowIdx != idx || nowTerm != term {
				retryReason = fmt.Sprintf("node[%d] no longer led in term %d just before the stop: %v", idx, term, views)
				t.Logf("trying again: %s", retryReason)
				continue
			}
		}

		if err := cluster.hosts[idx].StopShard(1); err != nil {
			t.Fatalf("StopShard on leader node[%d] in term %d failed: %v; last view: %v", idx, term, err, views)
		}
		views = viewLiveNodes(cluster)
		delete(views, idx)
		moved := false
		for _, v := range views {
			moved = moved || v.err != nil || v.raftTerm != term
		}
		if !moved {
			cluster.stopNode(idx)
			t.Logf("stopped node[%d], the leader of term %d; at the stop %v", idx, term, views)
			return idx, term
		}

		retryReason = fmt.Sprintf("an election came in around the stop of node[%d], the leader of term %d: %v", idx, term, views)
		t.Logf("trying again: %s", retryReason)
		createFn, tracker := dbKVCreateFunc()
		cfg := cfgFn(1, uint64(idx+1))
		cfg.MemberIdentities = cluster.identities()
		if err := cluster.hosts[idx].StartReplica(nil, true, createFn, cfg); err != nil {
			t.Fatalf("restart of the replica on node[%d] after term %d failed: %v; last attempt: %s", idx, term, err, retryReason)
		}
		// The tests hold this same slice, so they see the new state machine.
		cluster.trackers[idx] = tracker
	}
	t.Fatalf("no node led at its stop in %d attempts; last attempt: %s", stopLeaderAttempts, retryReason)
	return -1, 0
}

// waitForSuccessor waits until a live node leads shard 1 in a term above the
// one that stoppedIdx led in, and returns its index.
func waitForSuccessor(t *testing.T, cluster *dbTestCluster, stoppedIdx int, term uint64) int {
	t.Helper()

	successor := -1
	var views nodeViews
	if !pollUntil(failoverTimeout, func() bool {
		views = viewLiveNodes(cluster)
		for idx, v := range views {
			if v.term > term && v.reports(uint64(idx+1), v.term) {
				successor = idx
				return true
			}
		}
		return false
	}) {
		t.Fatalf("timed out after %v waiting for a leader in a term above %d, the term of the stopped node[%d]; last view: %v",
			failoverTimeout, term, stoppedIdx, views)
	}
	t.Logf("node[%d] succeeded node[%d], the leader of term %d: %v", successor, stoppedIdx, term, views[successor])
	return successor
}

// syncProposer is the call commitBeforeCut makes on the incumbent, a
// *dragonboat.NodeHost.
type syncProposer interface {
	SyncPropose(ctx context.Context, session *dbClient.Session, cmd []byte) (dbSM.Result, error)
}

// commitBeforeCut commits one entry on the incumbent, proposer, while it still
// has its quorum. loseQuorum then finds the first entry of the term below the
// index it reads at the cut. Without it that index can miss the first entry:
// the engine publishes a new leader before the log reader counts what the
// leader appended.
//
// One committed entry is enough. The log reader counts an entry before the
// entry is handed to the state machine, and SyncPropose returns only after the
// state machine applied it. The entry follows the first one of its term, and a
// term never falls, so an incumbent that led in term before this call and
// still leads in term at the cut committed the entry in term. The error of the
// proposal after the cut would not do instead: a proposal that still waits in
// the queue at its deadline fails with the same error as an appended one.
//
// The proposal ends after defaultTimeout, or at the caller's deadline if that
// comes first.
func commitBeforeCut(deadline time.Time, proposer syncProposer) error {
	if own := time.Now().Add(defaultTimeout); own.Before(deadline) {
		deadline = own
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	//quicraft:direct-propose the INCUMBENT of this attempt is the subject: an entry
	// that another leader commits says nothing about the incumbent's term. The
	// caller starts the attempt again when this fails.
	_, err := proposer.SyncPropose(ctx, dbClient.NewNoOPSession(1, nil), encodeKVPut("before-cut", "committed"))
	return err
}

// proposerFunc is a syncProposer that only looks at the context it receives.
type proposerFunc func(ctx context.Context) error

func (f proposerFunc) SyncPropose(ctx context.Context, _ *dbClient.Session, _ []byte) (dbSM.Result, error) {
	return dbSM.Result{}, f(ctx)
}

// TestIntegration_DB_QuorumLoss_ProposalBeforeCutDeadline verifies that the
// context commitBeforeCut gives to SyncPropose ends at the caller's deadline
// when that comes first, and after defaultTimeout otherwise. The proposer checks
// the context it receives, so a call with another context fails the test. It
// compares deadlines and measures no duration, so a slow machine cannot fail it.
func TestIntegration_DB_QuorumLoss_ProposalBeforeCutDeadline(t *testing.T) {
	t.Run("caller first", func(t *testing.T) {
		deadline := time.Now().Add(50 * time.Millisecond)
		err := commitBeforeCut(deadline, proposerFunc(func(ctx context.Context) error {
			if got, ok := ctx.Deadline(); !ok || !got.Equal(deadline) {
				t.Fatalf("deadline of the proposal = %v (set: %t), want the caller's %v", got, ok, deadline)
			}
			// The proposal stays open until its context ends.
			<-ctx.Done()
			return ctx.Err()
		}))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("commitBeforeCut with an open proposal = %v, want %v", err, context.DeadlineExceeded)
		}
	})

	t.Run("defaultTimeout first", func(t *testing.T) {
		var got time.Time
		var ok bool
		before := time.Now()
		err := commitBeforeCut(before.Add(time.Hour), proposerFunc(func(ctx context.Context) error {
			got, ok = ctx.Deadline()
			return nil
		}))
		after := time.Now()
		if err != nil {
			t.Fatalf("commitBeforeCut = %v, want no error", err)
		}
		// commitBeforeCut read the clock between before and after.
		earliest, latest := before.Add(defaultTimeout), after.Add(defaultTimeout)
		if !ok || got.Before(earliest) || got.After(latest) {
			t.Fatalf("deadline of the proposal = %v (set: %t), want one from %v to %v", got, ok, earliest, latest)
		}
	})
}

// loseQuorum proposes on the incumbent, whose last follower has just stopped,
// and waits until it gives up its role in term. The caller has run
// commitBeforeCut on the incumbent in term. It returns "" when that is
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

	// Only a leader appends a proposal, and no other node is left to send one.
	// The first entry of the term lies below atCut.lastIndex (see
	// commitBeforeCut), so a longer log is this proposal, appended by an
	// incumbent that still led after the cut.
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

		leaderHost = cluster.hosts[leaderIdx]
		if err := commitBeforeCut(deadline, leaderHost); err != nil {
			retryReason = fmt.Sprintf("node[%d] did not commit an entry in term %d before the cut: %v", leaderIdx, term, err)
			t.Logf("trying again: %s", retryReason)
			if time.Now().After(deadline) {
				t.Fatalf("no leader led when its quorum was cut within %v; last attempt: %s", failoverTimeout, retryReason)
			}
			continue
		}
		if time.Now().After(deadline) {
			t.Fatalf("no leader led when its quorum was cut within %v; last attempt: %s", failoverTimeout, retryReason)
		}

		// Stop the incumbent's remaining follower: the quorum is lost. Only its
		// replica stops, so that it can start again with its log.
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
