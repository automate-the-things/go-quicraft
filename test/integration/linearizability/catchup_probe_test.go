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

package linearizability_test

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestRestartedReplicaResumesReplication asserts that a replica which restarts
// while the leader keeps writing is sent entries again, WITHOUT depending on a
// leader change to rescue it.
//
// This is the isolated form of the rolling-restart soak's "restarted replica
// catches up" assertion. The soak restarts a node every few seconds, so an
// election is usually in flight and a fresh leader rebuilds its per-peer
// replication state from scratch — which masks a leader that has stopped
// sending to one peer. Here the leadership deliberately stays put, so the
// leader's own recovery path is the only thing under test.
//
// The failure it guards against is a leader whose per-peer send window is full
// of messages that were delivered to the peer's PREVIOUS incarnation: those
// acks can never arrive, the window never drains, and the peer is starved
// indefinitely while heartbeats keep it looking healthy. The cluster still
// commits on the remaining majority, so nothing else reports a problem.
//
// Several restart cycles are needed: the first one or two find the leader's
// window for that peer already backed off (a rejection or an eviction moved it
// out of the pipelining state), which recovers on its own. The steady state,
// where the peer is dropped mid-pipeline, is what stalls.
func TestRestartedReplicaResumesReplication(t *testing.T) {
	const (
		numNodes   = 5
		numClients = 6
		numKeys    = 16
		shardID    = 1
		// The replica restarted in every cycle, unless it leads: then the next
		// node in the ring takes its place for that cycle.
		preferredVictim = 4
		// The same lag the soak tolerates: a live cluster taking writes is a
		// moving target, so exact equality would never hold. A counted cycle
		// starts only once the leader is MORE than this past the stopped
		// replica, so the catch-up has a real backlog to send.
		maxLag = 50
		// Entries the leader applies under load before the first restart and
		// after each catch-up, so it is back at steady-state pipelining when
		// the next cycle drops the peer mid-pipeline. A cycle that starts
		// while the leader is still backed off from the previous one re-sends
		// promptly, which is the case that never stalls.
		settleEntries = 4 * maxLag
		settleBudget  = 30 * time.Second
		// The victim stays down at least this long (the fault), and until the
		// leader is maxLag entries past it, within backlogBudget.
		downtime      = 2 * time.Second
		backlogBudget = 20 * time.Second
		// Well above the sub-second catch-up a healthy leader achieves, and
		// below the soak's own 20s budget for the same condition.
		catchUpBudget = 15 * time.Second
		// Cycles in which the leader and its term held from the stop to the
		// end of the catch-up. A cycle with a leader change proves nothing:
		// a fresh leader rebuilds its per-peer state from scratch.
		minCounted = 5
		runBudget  = 3 * time.Minute
	)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()

	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	warmupCluster(t, cluster, shardID)

	// The probe restarts one replica under sustained load and only ever looks
	// at the applied-index gap. A restarted replica that rejoined still
	// believing it leads the current term would satisfy that gap check and go
	// unnoticed, so the election-safety invariant is asserted alongside.
	startLeaderTermGuard(t, cluster, shardID)

	recorder := &opRecorder{}
	done := make(chan struct{})
	var wg sync.WaitGroup
	for i := range numClients {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			clientWorker(t, cluster, shardID, clientID, numKeys, runBudget+time.Minute, recorder, done)
		}(i)
	}
	stopClients := sync.OnceFunc(func() {
		close(done)
		wg.Wait()
	})
	defer stopClients()
	loadStart := time.Now()

	deadline := time.Now().Add(runBudget)
	counted := 0
	for cycle := 0; counted < minCounted; cycle++ {
		if time.Now().After(deadline) {
			dumpClusterState(t, cluster, shardID)
			t.Fatalf("only %d of %d restart cycles kept one leader and term with a "+
				"backlog of more than %d entries within %v (%d cycles tried, %d ops)",
				counted, minCounted, maxLag, runBudget, cycle, recorder.completed())
		}
		ok, reason := catchUpCycle(t, cluster, shardID, catchUpParams{
			preferredVictim: preferredVictim,
			maxLag:          maxLag,
			settleEntries:   settleEntries,
			settleBudget:    settleBudget,
			downtime:        downtime,
			backlogBudget:   backlogBudget,
			catchUpBudget:   catchUpBudget,
		}, recorder)
		if !ok {
			t.Logf("cycle %d not counted: %s", cycle, reason)
			continue
		}
		counted++
		t.Logf("cycle %d counted (%d of %d): %s", cycle, counted, minCounted, reason)
	}

	stopClients()
	requireEveryClientCompleted(t, recorder, numClients)
	// Half the loaded time: every stop drains the stopped host's client
	// operations, so the clients spend part of each cycle retrying.
	checkLinearizability(t, recorder, floorFor(numClients, time.Since(loadStart)/2))
}

// catchUpParams are the bounds of one restart cycle of
// TestRestartedReplicaResumesReplication.
type catchUpParams struct {
	preferredVictim int
	maxLag          uint64
	settleEntries   uint64
	settleBudget    time.Duration
	downtime        time.Duration
	backlogBudget   time.Duration
	catchUpBudget   time.Duration
}

// replicaView is what one live replica reports for a shard.
type replicaView struct {
	applied  uint64
	term     uint64
	isLeader bool
}

// viewOf returns what node idx reports for shardID, and false while it is
// stopped or does not answer.
func viewOf(c *testCluster, idx int, shardID uint64) (replicaView, bool) {
	c.hostsMu.RLock()
	defer c.hostsMu.RUnlock()
	if c.stopped[idx].Load() {
		return replicaView{}, false
	}
	info, err := c.hosts[idx].ShardInfo(shardID)
	if err != nil {
		return replicaView{}, false
	}
	return replicaView{applied: info.LastApplied, term: info.Term, isLeader: info.IsLeader}, true
}

// pollUntil calls cond every 20ms until it returns true or budget runs out,
// and reports whether it returned true.
func pollUntil(budget time.Duration, cond func() bool) bool {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(budget)
	defer timer.Stop()
	for {
		if cond() {
			return true
		}
		select {
		case <-timer.C:
			return cond()
		case <-ticker.C:
		}
	}
}

// catchUpCycle runs one restart cycle and reports whether it counts, with the
// reason. It counts only when one leader in one term held from before the
// stop to the end of the catch-up, the leader was more than maxLag entries
// past the stopped replica at the restart, and the replica then reached the
// leader's applied index of the moment of restart. A replica that does not
// catch up under a leader that held fails the test.
func catchUpCycle(t *testing.T, c *testCluster, shardID uint64, p catchUpParams, recorder *opRecorder) (bool, string) {
	t.Helper()
	leaderIdx := c.waitForClusterLeader(shardID, failoverTimeout)
	leader, ok := viewOf(c, leaderIdx, shardID)
	if !ok || !leader.isLeader {
		return false, fmt.Sprintf("node[%d] lost the leadership before the cycle began", leaderIdx)
	}
	held := func() (replicaView, bool) {
		v, ok := viewOf(c, leaderIdx, shardID)
		return v, ok && v.isLeader && v.term == leader.term
	}

	// Settle: the leader applies settleEntries under load before the stop.
	settleFrom := leader.applied
	if !pollUntil(p.settleBudget, func() bool {
		v, ok := held()
		return ok && v.applied >= settleFrom+p.settleEntries
	}) {
		return false, fmt.Sprintf("leader node[%d] term %d did not apply %d entries in %v",
			leaderIdx, leader.term, p.settleEntries, p.settleBudget)
	}

	victim := p.preferredVictim
	if victim == leaderIdx {
		victim = (victim + 1) % len(c.stopped)
	}
	base, ok := viewOf(c, victim, shardID)
	if !ok {
		return false, fmt.Sprintf("node[%d] did not answer before the stop", victim)
	}
	c.stopNode(victim)
	downSince := time.Now()
	// The victim stays down at least downtime (the fault) and until the
	// leader is more than maxLag entries past it.
	backlog := pollUntil(p.backlogBudget, func() bool {
		v, ok := held()
		return ok && time.Since(downSince) >= p.downtime && v.applied > base.applied+p.maxLag
	})
	c.restartNode(victim, shardID)
	at, ok := held()
	if !backlog || !ok || at.applied <= base.applied+p.maxLag {
		return false, fmt.Sprintf("no backlog of more than %d entries under leader node[%d] "+
			"term %d at the restart of node[%d] (leader at %d, replica stopped at %d)",
			p.maxLag, leaderIdx, leader.term, victim, at.applied, base.applied)
	}
	target := at.applied

	// Arm the per-node diagnostics before the wait: the accessors publish a
	// snapshot only once asked, so a dump taken for the first time at the
	// moment of failure reports nothing but "warming up".
	c.hostsMu.RLock()
	for _, h := range c.hosts {
		_, _ = h.DiagRemotes(shardID)
		_, _ = h.DiagRaftState(shardID)
	}
	c.hostsMu.RUnlock()

	start := time.Now()
	var last replicaView
	caughtUp := pollUntil(p.catchUpBudget, func() bool {
		v, ok := viewOf(c, victim, shardID)
		if ok {
			last = v
		}
		return ok && v.applied >= target
	})
	took := time.Since(start)
	_, stillHeld := held()
	if !stillHeld {
		return false, fmt.Sprintf("leader node[%d] term %d did not hold through the catch-up of node[%d]",
			leaderIdx, leader.term, victim)
	}
	if !caughtUp {
		t.Logf("node[%d] at %d, short of leader node[%d]'s index %d at its restart, after %v; final state:",
			victim, last.applied, leaderIdx, target, p.catchUpBudget)
		dumpClusterState(t, c, shardID)
		t.Fatalf("restarted replica node[%d] was never sent entries again: at %d of %d after %v "+
			"with leader node[%d] holding term %d (%d ops)",
			victim, last.applied, target, p.catchUpBudget, leaderIdx, leader.term, recorder.completed())
	}
	return true, fmt.Sprintf("node[%d] reached index %d (backlog %d) in %v under leader node[%d] term %d",
		victim, target, target-base.applied, took.Round(time.Millisecond), leaderIdx, leader.term)
}

// requireEveryClientCompleted fails the test unless each of the numClients
// clients completed at least one operation determinately: a client that
// never did contributed nothing the checker could judge.
func requireEveryClientCompleted(t *testing.T, recorder *opRecorder, numClients int) {
	t.Helper()
	perClient := make([]int, numClients)
	recorder.mu.Lock()
	for _, op := range recorder.ops {
		if op.determinate && op.clientID >= 0 && op.clientID < numClients {
			perClient[op.clientID]++
		}
	}
	recorder.mu.Unlock()
	for id, n := range perClient {
		if n == 0 {
			t.Errorf("client %d completed no operation (per client: %v)", id, perClient)
		}
	}
}
