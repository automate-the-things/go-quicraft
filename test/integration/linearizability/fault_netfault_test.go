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

//go:build integration && quicraft_netfault

// Linearizability under live network faults (docs/plans/1466.md, slice 3).
//
// The rest of this package injects faults by stopping nodes. Here every
// replica stays alive while test/netfault drops, delays, duplicates and
// reorders its messages and cuts partitions between live replicas, under
// client load, combined with membership changes, snapshot recovery and
// leadership transfer. Each history goes through checkLinearizability, which
// fails on any verdict other than Ok: an "unknown" (checker timeout) is a
// failure, never a pass.
//
// A seed drives every case. It fixes the fault schedule (which links carry
// which faults, which replica is cut off, which node is added, removed or
// promoted, and the per-link drop/delay/duplicate decisions), not the timing:
// when a delayed message lands still depends on the scheduler and the
// network. Replay a failure with QUICRAFT_FAULT_SEED=<seed>.
//
// Every case asserts its faults happened (netfault.BlockedCount and
// netfault.Injected), because every netfault call is inert in a build without
// the quicraft_netfault tag and a fault suite that silently exercised a
// healthy network would prove nothing.
//
// These cases run real-time faults, so they are not in the pull-request gate:
// `make ci-fault-linearizability` runs them (the nightly of slice 4).

package linearizability_test

import (
	"context"
	"io"
	"math/rand/v2"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/netfault"
)

// faultSeedEnv replays a fault schedule.
const faultSeedEnv = "QUICRAFT_FAULT_SEED"

// faultFloorDivisor scales the throughput floor down for runs whose links
// lose, delay and duplicate messages: the floor exists so a collapsed
// history cannot pass as trivially linearizable, not to measure throughput
// under faults.
const faultFloorDivisor = 3

// snapshotLead is how far, in applied entries, the leader must run past an
// isolated follower before it rejoins. With SnapshotEntries 50 and
// CompactionOverhead 10 the leader's log no longer holds the follower's next
// entry, so the follower can only catch up from a snapshot.
const snapshotLead = 150

// startFaults clears the injector, seeds it and returns a generator for the case's own schedule choices. The injector is healed on
// cleanup: its state is process-global.
func startFaults(t *testing.T) *rand.Rand {
	t.Helper()
	seed := time.Now().UnixNano()
	if raw := os.Getenv(faultSeedEnv); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			t.Fatalf("%s=%q is not an integer: %v", faultSeedEnv, raw, err)
		}
		seed = v
	}
	t.Logf("netfault seed %d (replay with %s=%d); the seed fixes the fault schedule, not the timing",
		seed, faultSeedEnv, seed)
	netfault.Heal()
	t.Cleanup(netfault.Heal)
	netfault.SetSeed(seed)
	return rand.New(rand.NewPCG(uint64(seed), 0x1466))
}

// faultFloor is floorFor divided by faultFloorDivisor, never below one.
func faultFloor(numClients int, active time.Duration) opsFloor {
	f := floorFor(numClients, active)
	f.writes = max(1, f.writes/faultFloorDivisor)
	f.reads = max(1, f.reads/faultFloorDivisor)
	return f
}

// randomLinkFaults draws a link plan from the case's generator: loss and
// duplication up to maxLoss and maxDup, a fixed delay up to maxDelay and a
// jitter of at least 2ms (so the link reorders) up to maxJitter.
func randomLinkFaults(rng *rand.Rand, maxLoss, maxDup float64, maxDelay, maxJitter time.Duration) netfault.LinkFaults {
	return netfault.LinkFaults{
		Loss:      rng.Float64() * maxLoss,
		Duplicate: 0.01 + rng.Float64()*maxDup,
		Delay:     time.Duration(rng.Int64N(int64(maxDelay) + 1)),
		Jitter:    2*time.Millisecond + time.Duration(rng.Int64N(int64(maxJitter))),
	}
}

// faultEveryLink installs a drawn plan on every directed link among replicas
// 1..n, including replicas a case adds later: a plan on a link to a replica
// that does not exist yet is inert until it does.
func faultEveryLink(t *testing.T, rng *rand.Rand, n uint64, maxLoss, maxDup float64, maxDelay, maxJitter time.Duration) {
	t.Helper()
	for from := uint64(1); from <= n; from++ {
		for to := uint64(1); to <= n; to++ {
			if from == to {
				continue
			}
			f := randomLinkFaults(rng, maxLoss, maxDup, maxDelay, maxJitter)
			netfault.SetLinkFaults(from, to, f)
			t.Logf("link %d->%d: %+v", from, to, f)
		}
	}
	requireInstalled(t)
}

// requireInstalled fails unless a fault is installed in the injector.
func requireInstalled(t *testing.T) {
	t.Helper()
	if got := netfault.BlockedCount(); got < 1 {
		t.Fatalf("netfault.BlockedCount() = %d after installing faults: built without the quicraft_netfault tag?", got)
	}
}

// requireInjected fails unless the injector dropped messages and, when
// linkFaults is set, delayed and duplicated them too.
func requireInjected(t *testing.T, linkFaults bool) {
	t.Helper()
	c := netfault.Injected()
	t.Logf("netfault injected: %d dropped, %d delayed, %d duplicated", c.Dropped, c.Delayed, c.Duplicated)
	if c.Dropped == 0 {
		t.Errorf("netfault dropped no message: the faults did not happen")
	}
	if linkFaults && (c.Delayed == 0 || c.Duplicated == 0) {
		t.Errorf("netfault delayed %d and duplicated %d messages: the link faults did not happen", c.Delayed, c.Duplicated)
	}
}

// liveFollowers returns the node indices below n that are running and not
// the current leader.
func liveFollowers(c *testCluster, shardID uint64, n int) []int {
	leader := c.findLeader(shardID)
	var out []int
	for i := range n {
		if i != leader && !c.stopped[i].Load() {
			out = append(out, i)
		}
	}
	return out
}

// shardApplied returns node idx's last applied index, or 0.
func shardApplied(c *testCluster, idx int, shardID uint64) uint64 {
	c.hostsMu.RLock()
	h := c.hosts[idx]
	c.hostsMu.RUnlock()
	info, err := h.ShardInfo(shardID)
	if err != nil {
		return 0
	}
	return info.LastApplied
}

// recoveryCountingSM counts the snapshot recoveries of one replica's state
// machine, the evidence that a snapshot-recovery case recovered from one.
type recoveryCountingSM struct {
	*kvStateMachine
	recoveries *atomic.Uint64
}

// RecoverFromSnapshot recovers the wrapped machine and counts a success.
func (r *recoveryCountingSM) RecoverFromSnapshot(ctx context.Context, rd io.Reader, stopper <-chan struct{}) error {
	err := r.kvStateMachine.RecoverFromSnapshot(ctx, rd, stopper)
	if err == nil {
		r.recoveries.Add(1)
	}
	return err
}

// snapshotShardConfig compacts often, so a lagging replica needs a snapshot.
func snapshotShardConfig(shardID, replicaID uint64) config.Config {
	c := config.Config{
		ShardID:            shardID,
		ReplicaID:          replicaID,
		SnapshotEntries:    50,
		CompactionOverhead: 10,
	}
	c.SetDefaults()
	return c
}

// startCountingShard starts the shard on every founder with snapshotShardConfig
// and state machines that count their snapshot recoveries, indexed by node.
// It is startShardWithConfig with the create function wrapped.
func startCountingShard(t *testing.T, c *testCluster, shardID uint64) []*atomic.Uint64 {
	t.Helper()
	members := c.members()
	trackers := make([]*smTracker, len(c.hosts))
	counts := make([]*atomic.Uint64, len(c.hosts))
	for i, h := range c.hosts {
		replicaID := uint64(i + 1)
		inner, tracker := kvCreateFunc()
		trackers[i] = tracker
		counts[i] = new(atomic.Uint64)
		n := counts[i]
		createFn := func(sid, rid uint64) interface{} {
			return &recoveryCountingSM{kvStateMachine: inner(sid, rid).(*kvStateMachine), recoveries: n}
		}
		scfg := snapshotShardConfig(shardID, replicaID)
		scfg.MemberIdentities = c.identities()
		if err := h.StartShard(members, false, createFn, scfg); err != nil {
			t.Fatalf("StartShard[%d] shard=%d failed: %v", i, shardID, err)
		}
	}
	c.trackers = trackers
	return counts
}

// isolateUntilSnapshot cuts node idx off, waits until the leader has applied
// snapshotLead entries past it, rejoins it and waits until it has recovered
// from a snapshot and caught up.
func isolateUntilSnapshot(t *testing.T, c *testCluster, shardID uint64, idx int, recoveries *atomic.Uint64) {
	t.Helper()
	replica := uint64(idx + 1)
	before := recoveries.Load()
	behind := shardApplied(c, idx, shardID)
	netfault.Isolate(replica)
	requireInstalled(t)
	t.Logf("isolated node[%d](replica=%d) at applied=%d", idx, replica, behind)

	waitForCondition(t, 60*time.Second, "leader runs past the isolated follower", func() bool {
		l := c.findLeader(shardID)
		return l >= 0 && l != idx && shardApplied(c, l, shardID) > behind+snapshotLead
	})
	netfault.Rejoin(replica)
	t.Logf("rejoined node[%d]", idx)

	waitForCondition(t, 60*time.Second, "isolated follower recovers from a snapshot", func() bool {
		return recoveries.Load() > before
	})
	waitForCondition(t, 60*time.Second, "isolated follower catches up", func() bool {
		l := c.findLeader(shardID)
		return l >= 0 && shardApplied(c, idx, shardID)+snapshotLead/2 >= shardApplied(c, l, shardID)
	})
}

// transferLeadership moves leadership to node target, asking again every two
// seconds until it lands or failoverTimeout passes.
func transferLeadership(t *testing.T, c *testCluster, shardID uint64, target int) {
	t.Helper()
	deadline := time.Now().Add(failoverTimeout)
	for {
		if c.findLeader(shardID) == target {
			t.Logf("leadership transferred to node[%d]", target)
			return
		}
		if time.Now().After(deadline) {
			c.logShardState(shardID)
			t.Fatalf("leadership did not transfer to node[%d] within %v", target, failoverTimeout)
		}
		if h := c.leaderHost(shardID); h != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if err := h.RequestLeaderTransfer(ctx, shardID, uint64(target+1)); err != nil {
				t.Logf("RequestLeaderTransfer to node[%d]: %v (retrying)", target, err)
			}
			cancel()
		}
		for i := 0; i < 20 && c.findLeader(shardID) != target; i++ {
			sleepFor(100 * time.Millisecond)
		}
	}
}

// sleepFor waits d; the cases pace their fault phases with it.
func sleepFor(d time.Duration) {
	tm := time.NewTimer(d)
	<-tm.C
}

// TestFaults_Partitions cuts live replicas off under load: an isolated
// leader that keeps believing it leads, a minority/majority split and an
// asymmetric cut, each chosen and timed by the seed.
func TestFaults_Partitions(t *testing.T) {
	const (
		numNodes   = 5
		numClients = 6
		numKeys    = 12
		shardID    = 1
		testDur    = 24 * time.Second
		phases     = 4
	)
	rng := startFaults(t)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	warmupCluster(t, cluster, shardID)

	recorder := &opRecorder{}
	wait := runClients(t, cluster, shardID, numClients, numKeys, testDur, recorder)

	for p := range phases {
		sleepFor(time.Second)
		leader := cluster.findLeader(shardID)
		hold := 2*time.Second + time.Duration(rng.Int64N(int64(2*time.Second)))
		switch kind := rng.IntN(3); {
		case kind == 0 && leader >= 0:
			r := uint64(leader + 1)
			t.Logf("phase %d: isolate leader replica %d for %v", p, r, hold)
			netfault.Isolate(r)
			requireInstalled(t)
			sleepFor(hold)
			netfault.Rejoin(r)
		case kind == 1:
			perm := rng.Perm(numNodes)
			var minority, majority []uint64
			for i, n := range perm {
				if i < numNodes/2 {
					minority = append(minority, uint64(n+1))
				} else {
					majority = append(majority, uint64(n+1))
				}
			}
			t.Logf("phase %d: partition %v | %v for %v", p, minority, majority, hold)
			netfault.Partition(minority, majority)
			requireInstalled(t)
			sleepFor(hold)
			for _, a := range minority {
				for _, b := range majority {
					netfault.HealLink(a, b)
					netfault.HealLink(b, a)
				}
			}
		default:
			from := uint64(rng.IntN(numNodes) + 1)
			if leader >= 0 {
				from = uint64(leader + 1)
			}
			to := uint64(rng.IntN(numNodes-1) + 1)
			if to >= from {
				to++
			}
			t.Logf("phase %d: block link %d->%d for %v", p, from, to, hold)
			netfault.BlockLink(from, to)
			requireInstalled(t)
			sleepFor(hold)
			netfault.HealLink(from, to)
		}
		cluster.waitForClusterLeader(shardID, failoverTimeout)
	}

	wait()
	requireInjected(t, false)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/2))
}

// TestFaults_LossDelayReorder puts a seeded loss, delay, duplicate and
// jitter plan on every link of a three-node cluster for the whole run.
func TestFaults_LossDelayReorder(t *testing.T) {
	const (
		numNodes   = 3
		numClients = 6
		numKeys    = 10
		shardID    = 1
		testDur    = 15 * time.Second
	)
	rng := startFaults(t)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	warmupCluster(t, cluster, shardID)

	faultEveryLink(t, rng, numNodes, 0.10, 0.10, 3*time.Millisecond, 15*time.Millisecond)

	recorder := &opRecorder{}
	wait := runClients(t, cluster, shardID, numClients, numKeys, testDur, recorder)
	wait()

	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur))
}

// TestFaults_MembershipChurn adds a node and removes a follower while every
// link loses, delays, duplicates and reorders messages.
func TestFaults_MembershipChurn(t *testing.T) {
	const (
		numNodes   = 5
		numClients = 4
		numKeys    = 10
		shardID    = 1
		testDur    = 20 * time.Second
	)
	rng := startFaults(t)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	warmupCluster(t, cluster, shardID)

	// numNodes+1 covers the replica added below.
	faultEveryLink(t, rng, numNodes+1, 0.05, 0.05, 2*time.Millisecond, 10*time.Millisecond)

	recorder := &opRecorder{}
	wait := runClients(t, cluster, shardID, numClients, numKeys, testDur, recorder)

	sleepFor(2*time.Second + time.Duration(rng.Int64N(int64(2*time.Second))))
	newIdx := cluster.addNode(shardID)
	t.Logf("added node[%d]", newIdx)
	waitForCondition(t, failoverTimeout, "new node joins", func() bool {
		cluster.hostsMu.RLock()
		h := cluster.hosts[newIdx]
		cluster.hostsMu.RUnlock()
		_, err := h.ShardInfo(shardID)
		return err == nil
	})

	sleepFor(time.Second + time.Duration(rng.Int64N(int64(2*time.Second))))
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	candidates := liveFollowers(cluster, shardID, numNodes)
	if len(candidates) == 0 {
		t.Fatalf("no removable follower among the founders")
	}
	removeIdx := candidates[rng.IntN(len(candidates))]
	t.Logf("removing follower node[%d]", removeIdx)
	cluster.removeNode(removeIdx, shardID)
	cluster.waitForClusterLeader(shardID, failoverTimeout)

	wait()
	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur-4*time.Second))
}

// TestFaults_SnapshotRecovery isolates a live follower until the leader has
// compacted past it, rejoins it, and requires it to recover from a snapshot
// while the other links reorder and duplicate messages.
func TestFaults_SnapshotRecovery(t *testing.T) {
	const (
		numNodes   = 3
		numClients = 8
		numKeys    = 10
		shardID    = 1
		testDur    = 20 * time.Second
	)
	rng := startFaults(t)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()
	recoveries := startCountingShard(t, cluster, shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	warmupCluster(t, cluster, shardID)

	faultEveryLink(t, rng, numNodes, 0, 0.05, 2*time.Millisecond, 8*time.Millisecond)

	recorder := &opRecorder{}
	wait := runClients(t, cluster, shardID, numClients, numKeys, testDur, recorder)

	sleepFor(time.Second)
	followers := liveFollowers(cluster, shardID, numNodes)
	if len(followers) == 0 {
		t.Fatalf("no follower to isolate")
	}
	idx := followers[rng.IntN(len(followers))]
	isolateUntilSnapshot(t, cluster, shardID, idx, recoveries[idx])

	wait()
	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/2))
}

// TestFaults_LeadershipTransfer moves leadership to seeded targets under
// load while every link loses, delays, duplicates and reorders messages.
func TestFaults_LeadershipTransfer(t *testing.T) {
	const (
		numNodes   = 3
		numClients = 6
		numKeys    = 10
		shardID    = 1
		testDur    = 20 * time.Second
		transfers  = 3
	)
	rng := startFaults(t)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	warmupCluster(t, cluster, shardID)

	faultEveryLink(t, rng, numNodes, 0.03, 0.05, 2*time.Millisecond, 10*time.Millisecond)

	recorder := &opRecorder{}
	wait := runClients(t, cluster, shardID, numClients, numKeys, testDur, recorder)

	for range transfers {
		sleepFor(2 * time.Second)
		cluster.waitForClusterLeader(shardID, failoverTimeout)
		targets := liveFollowers(cluster, shardID, numNodes)
		if len(targets) == 0 {
			t.Fatalf("no transfer target")
		}
		transferLeadership(t, cluster, shardID, targets[rng.IntN(len(targets))])
	}

	wait()
	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/2))
}

// TestFaults_AllAtOnce runs every fault of this file in one history: link
// loss, delay, duplication and reordering throughout, a follower isolated
// into snapshot recovery, a leadership transfer, a node added, a minority
// partitioned off and healed, and a follower removed.
func TestFaults_AllAtOnce(t *testing.T) {
	const (
		numNodes   = 5
		numClients = 6
		numKeys    = 12
		shardID    = 1
		testDur    = 40 * time.Second
	)
	rng := startFaults(t)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()
	recoveries := startCountingShard(t, cluster, shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	warmupCluster(t, cluster, shardID)

	faultEveryLink(t, rng, numNodes+1, 0.03, 0.05, 2*time.Millisecond, 8*time.Millisecond)

	recorder := &opRecorder{}
	wait := runClients(t, cluster, shardID, numClients, numKeys, testDur, recorder)

	// Snapshot recovery of a seeded follower.
	sleepFor(time.Second)
	followers := liveFollowers(cluster, shardID, numNodes)
	if len(followers) == 0 {
		t.Fatalf("no follower to isolate")
	}
	isolated := followers[rng.IntN(len(followers))]
	isolateUntilSnapshot(t, cluster, shardID, isolated, recoveries[isolated])

	// Leadership transfer to a seeded follower.
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	targets := liveFollowers(cluster, shardID, numNodes)
	if len(targets) == 0 {
		t.Fatalf("no transfer target")
	}
	transferLeadership(t, cluster, shardID, targets[rng.IntN(len(targets))])

	// Membership: add a node.
	newIdx := cluster.addNode(shardID)
	t.Logf("added node[%d]", newIdx)

	// A seeded minority of the founders partitioned off and healed.
	perm := rng.Perm(numNodes)
	var minority, majority []uint64
	for i, n := range perm {
		if i < 2 {
			minority = append(minority, uint64(n+1))
		} else {
			majority = append(majority, uint64(n+1))
		}
	}
	majority = append(majority, uint64(newIdx+1))
	t.Logf("partition %v | %v", minority, majority)
	netfault.Partition(minority, majority)
	requireInstalled(t)
	sleepFor(2*time.Second + time.Duration(rng.Int64N(int64(time.Second))))
	for _, a := range minority {
		for _, b := range majority {
			netfault.HealLink(a, b)
			netfault.HealLink(b, a)
		}
	}
	cluster.waitForClusterLeader(shardID, failoverTimeout)

	// Membership: remove a seeded founder follower.
	candidates := liveFollowers(cluster, shardID, numNodes)
	if len(candidates) == 0 {
		t.Fatalf("no removable follower among the founders")
	}
	removeIdx := candidates[rng.IntN(len(candidates))]
	t.Logf("removing follower node[%d]", removeIdx)
	cluster.removeNode(removeIdx, shardID)
	cluster.waitForClusterLeader(shardID, failoverTimeout)

	wait()
	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/4))
}
