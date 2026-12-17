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
// which faults, which kind of cut each phase makes and for how long, which
// candidate is isolated, added, removed or promoted, and the per-link
// drop/delay/duplicate decisions), not the timing: when a delayed message
// lands still depends on the scheduler and the network. Every choice is drawn
// whatever the live cluster looks like, so a replay draws the same schedule;
// the endpoints a choice resolves to at run time (the leader of the moment, a
// follower among the live ones) are logged. Replay a failure with
// QUICRAFT_FAULT_SEED=<seed>.
//
// The clients have no deadline: they run until the last fault has healed and
// postFaultWindow has passed, so no fault lands after the history stopped
// growing, and each phase fails unless a client operation overlapped it.
// Half of them send to the leader and half rotate over every live replica,
// and a cut pins one more client to each of its sides.
//
// Every case asserts its faults happened: a cut must add to
// netfault.BlockedCount and drop messages counted as Cut (not as link loss),
// and a link plan must delay, duplicate and lose messages and let one message
// overtake another on its link (netfault.Injected). Every netfault call is
// inert in a build without the quicraft_netfault tag, and a fault suite that
// silently exercised a healthy network would prove nothing.
//
// These cases run real-time faults, so they are not in the pull-request gate:
// `make ci-fault-linearizability` runs them (the nightly of slice 4).

package linearizability_test

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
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

// postFaultWindow is how long the clients keep running after a case's last
// fault, so the history holds what the cluster did once it healed.
const postFaultWindow = 3 * time.Second

// maxFaultNodes bounds the node indices whose attempts a faultLoad counts:
// the founders plus the replica a case adds.
const maxFaultNodes = 8

// sideClientBase numbers the extra clients a faultLoad starts (pinned to a
// side of a cut, or reading a restored replica) apart from its workload's.
const sideClientBase = 1000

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

// pickIndex draws an index below n with exactly one draw from rng. How many
// candidates a choice has can depend on the live cluster (which replica
// leads, which are up), and rand.IntN's draw count depends on its argument;
// one Uint64 per choice keeps every later draw of the schedule where the seed
// put it. It returns -1, after drawing, when n is not positive.
func pickIndex(rng *rand.Rand, n int) int {
	v := rng.Uint64()
	if n <= 0 {
		return -1
	}
	return int(v % uint64(n))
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

// installCut runs install, which cuts links with BlockLink, Isolate or
// Partition, fails unless that added faults to the injector, and returns the
// Cut count from before it for requireCutDropped. It compares the count with
// the one before install, not with zero, so the link plans a case already
// installed cannot stand in for a cut that was never made.
func installCut(t *testing.T, install func()) (cutBefore uint64) {
	t.Helper()
	before := netfault.BlockedCount()
	cutBefore = netfault.Injected().Cut
	install()
	if got := netfault.BlockedCount(); got <= before {
		t.Fatalf("netfault.BlockedCount() = %d after installing a cut, %d before: built without the quicraft_netfault tag?", got, before)
	}
	return cutBefore
}

// requireCutDropped fails unless a cut dropped a message since the Cut count
// was cutBefore. Link loss counts as Lost, so it cannot stand in for a cut
// that dropped nothing.
func requireCutDropped(t *testing.T, cutBefore uint64, what string) {
	t.Helper()
	got := netfault.Injected().Cut - cutBefore
	t.Logf("%s: the cut dropped %d messages", what, got)
	if got == 0 {
		t.Errorf("%s: the cut dropped no message, so it did not happen", what)
	}
}

// requireInjected fails unless the case's link plans took effect: messages
// delayed and duplicated, at least one observed overtaking an earlier message
// of its link, and, when lossy, messages lost.
func requireInjected(t *testing.T, lossy bool) {
	t.Helper()
	c := netfault.Injected()
	t.Logf("netfault injected: %d dropped (%d by cuts, %d lost), %d delayed, %d duplicated, %d reordered",
		c.Dropped, c.Cut, c.Lost, c.Delayed, c.Duplicated, c.Reordered)
	if c.Delayed == 0 || c.Duplicated == 0 {
		t.Errorf("netfault delayed %d and duplicated %d messages: the link faults did not happen", c.Delayed, c.Duplicated)
	}
	if c.Reordered == 0 {
		t.Errorf("no message overtook an earlier one on its link: the reordering did not happen")
	}
	if lossy && c.Lost == 0 {
		t.Errorf("netfault lost no message: the link loss did not happen")
	}
}

// logInjected logs the injector's counters, for a case without link plans.
func logInjected(t *testing.T) {
	t.Helper()
	c := netfault.Injected()
	t.Logf("netfault injected: %d dropped (%d by cuts, %d lost)", c.Dropped, c.Cut, c.Lost)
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

// faultLoad is a case's client workload. Unlike runClients it has no
// deadline: the clients run until finish, which the case calls after its last
// fault, so no fault can land after the history stopped growing. Even
// clients send to the leader; odd ones rotate over every live replica, so
// followers, a deposed leader and a side without quorum see traffic too.
type faultLoad struct {
	t        *testing.T
	cluster  *testCluster
	shardID  uint64
	numKeys  int
	recorder *opRecorder
	start    time.Time
	stop     chan struct{}
	halt     sync.Once
	wg       sync.WaitGroup
	// sent counts the attempts sent to each node index.
	sent [maxFaultNodes]atomic.Uint64
	// nextClient numbers the next extra client.
	nextClient atomic.Int64
}

// startFaultLoad starts numClients clients on the cluster. The clients stop
// at finish, or when the test ends.
func startFaultLoad(t *testing.T, cluster *testCluster, shardID uint64, numClients, numKeys int, recorder *opRecorder) *faultLoad {
	t.Helper()
	l := &faultLoad{
		t:        t,
		cluster:  cluster,
		shardID:  shardID,
		numKeys:  numKeys,
		recorder: recorder,
		start:    time.Now(),
		stop:     make(chan struct{}),
	}
	l.nextClient.Store(sideClientBase)
	t.Cleanup(l.stopClients)
	for i := range numClients {
		pick := l.leaderOrAny
		if i%2 == 1 {
			turn := i
			pick = func() *quicraft.Host {
				turn++
				return l.rotate(turn)
			}
		}
		l.run(i, l.stop, clientDrive{active: stillOpen(l.stop), pick: pick, window: "the fault run"})
	}
	return l
}

// stillOpen reports whether stop is still open.
func stillOpen(stop <-chan struct{}) func() bool {
	return func() bool {
		select {
		case <-stop:
			return false
		default:
			return true
		}
	}
}

// run starts one client.
func (l *faultLoad) run(clientID int, stop <-chan struct{}, d clientDrive) {
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		driveClient(l.t, l.shardID, clientID, l.numKeys, l.recorder, stop, d)
	}()
}

// stopClients stops the workload's clients and waits for them.
func (l *faultLoad) stopClients() {
	l.halt.Do(func() { close(l.stop) })
	l.wg.Wait()
}

// host returns node idx's host and counts an attempt to it, or nil when the
// node is not up.
func (l *faultLoad) host(idx int) *quicraft.Host {
	c := l.cluster
	c.hostsMu.RLock()
	defer c.hostsMu.RUnlock()
	if idx < 0 || idx >= len(c.hosts) || c.stopped[idx].Load() {
		return nil
	}
	if idx < maxFaultNodes {
		l.sent[idx].Add(1)
	}
	return c.hosts[idx]
}

// leaderOrAny returns the leader's host, or a live one when none leads.
func (l *faultLoad) leaderOrAny() *quicraft.Host {
	if idx := l.cluster.findLeader(l.shardID); idx >= 0 {
		if h := l.host(idx); h != nil {
			return h
		}
	}
	return l.rotate(0)
}

// rotate returns the host of the n-th live node, wrapping, or nil.
func (l *faultLoad) rotate(n int) *quicraft.Host {
	c := l.cluster
	c.hostsMu.RLock()
	var live []int
	for i := range c.hosts {
		if !c.stopped[i].Load() {
			live = append(live, i)
		}
	}
	c.hostsMu.RUnlock()
	if len(live) == 0 {
		return nil
	}
	return l.host(live[n%len(live)])
}

// phase marks the start of a fault phase and returns the function that ends
// it. Ending fails the test unless a client operation was in flight during
// the phase, so no phase falls outside the checked history.
func (l *faultLoad) phase(name string) func() {
	from := l.recorder.mark()
	l.t.Logf("phase %s: begins at history mark %d", name, from)
	return func() {
		to := l.recorder.mark()
		n := l.recorder.activeBetween(from, to)
		l.t.Logf("phase %s: ends at history mark %d; %d operations overlap it", name, to, n)
		if n == 0 {
			l.t.Errorf("no client operation overlapped phase %s: the history does not cover it", name)
		}
	}
}

// exerciseSides pins one more client to each side of a cut, sending only to
// that side's replicas (replica IDs), and returns the function that stops
// them. Stopping fails the test unless each side received an attempt: a
// workload that only follows the leader would leave the side without quorum,
// and a deposed leader on it, out of the history. A pinned client may
// complete nothing (its side cannot commit), so it skips the wedge check.
func (l *faultLoad) exerciseSides(sides ...[]uint64) func() {
	stop := make(chan struct{})
	counts := make([]*atomic.Uint64, len(sides))
	var wg sync.WaitGroup
	for i, side := range sides {
		n := new(atomic.Uint64)
		counts[i] = n
		turn := 0
		pick := func() *quicraft.Host {
			for range side {
				turn++
				if h := l.host(int(side[turn%len(side)]) - 1); h != nil {
					n.Add(1)
					return h
				}
			}
			return nil
		}
		clientID := int(l.nextClient.Add(1))
		wg.Add(1)
		go func() {
			defer wg.Done()
			driveClient(l.t, l.shardID, clientID, l.numKeys, l.recorder, stop,
				clientDrive{active: stillOpen(stop), pick: pick, window: "the cut", mayStall: true})
		}()
	}
	return func() {
		close(stop)
		wg.Wait()
		for i, side := range sides {
			got := counts[i].Load()
			l.t.Logf("side %v of the cut received %d pinned attempts", side, got)
			if got == 0 {
				l.t.Errorf("no attempt reached side %v of the cut", side)
			}
		}
	}
}

// cut installs a cut, pins a client to each of sides for hold, heals it and
// requires that it dropped messages and that each side was exercised.
func (l *faultLoad) cut(name string, hold time.Duration, install, heal func(), sides ...[]uint64) {
	l.t.Helper()
	end := l.phase(name)
	cutBefore := installCut(l.t, install)
	stopSides := l.exerciseSides(sides...)
	sleepFor(hold)
	heal()
	stopSides()
	requireCutDropped(l.t, cutBefore, name)
	end()
}

// requireRestoredReads reads every key through node idx, the replica that
// recovered from a snapshot, and records each read in the history. A
// SyncRead there confirms the read index with the leader and answers from
// idx's own state machine, so the checker holds the restored values to every
// write of the run. It fails unless every key was read and one read returned
// a written value.
func (l *faultLoad) requireRestoredReads(idx int) {
	t := l.t
	t.Helper()
	clientID := int(l.nextClient.Add(1))
	written := 0
	for k := range l.numKeys {
		key := fmt.Sprintf("key-%d", k)
		read := false
		for attempt := 0; attempt < 10 && !read; attempt++ {
			h := l.host(idx)
			if h == nil {
				t.Fatalf("the recovered node[%d] is down", idx)
			}
			rec := l.recorder.begin(clientID, kvInput{Op: "get", Key: key})
			ctx, cancel := context.WithTimeout(context.Background(), readTimeout)
			//quicraft:direct-read the recovered replica on purpose: its own restored state machine is what this read checks
			result, err := h.SyncRead(ctx, l.shardID, encodeKVGet(key))
			cancel()
			if err != nil {
				l.recorder.indeterminate(rec, err)
				sleepFor(100 * time.Millisecond)
				continue
			}
			val, ok := result.(string)
			if result != nil && !ok {
				l.recorder.violation("get(%s) on node[%d] returned %T, want string", key, idx, result)
				l.recorder.indeterminate(rec, nil)
				continue
			}
			l.recorder.finish(rec, kvOutput{Value: val})
			read = true
			if val != "" {
				written++
			}
		}
		if !read {
			t.Errorf("the recovered node[%d] served no read of %s", idx, key)
		}
	}
	t.Logf("the recovered node[%d] served reads of %d keys, %d holding a written value", idx, l.numKeys, written)
	if written == 0 {
		t.Errorf("the recovered node[%d] holds no written value: no restored state was checked", idx)
	}
}

// finish keeps the clients running for postFaultWindow after the last fault,
// and until minRun has passed since they started, then stops them. It fails
// unless the cluster acknowledged a write and a read begun after the last
// fault.
func (l *faultLoad) finish(minRun time.Duration) {
	l.t.Helper()
	healed := l.recorder.mark()
	sleepFor(max(postFaultWindow, minRun-time.Since(l.start)))
	l.stopClients()
	requireServedSince(l.t, l.recorder, healed, "the last fault")
}

// isolateUntilSnapshot cuts node idx off, waits until the leader has applied
// snapshotLead entries past it, rejoins it and waits until it has recovered
// from a snapshot and caught up.
func isolateUntilSnapshot(t *testing.T, c *testCluster, shardID uint64, idx int, recoveries *atomic.Uint64) {
	t.Helper()
	replica := uint64(idx + 1)
	before := recoveries.Load()
	behind := shardApplied(c, idx, shardID)
	cutBefore := installCut(t, func() { netfault.Isolate(replica) })
	t.Logf("isolated node[%d](replica=%d) at applied=%d", idx, replica, behind)

	waitForCondition(t, 60*time.Second, "leader runs past the isolated follower", func() bool {
		l := c.findLeader(shardID)
		return l >= 0 && l != idx && shardApplied(c, l, shardID) > behind+snapshotLead
	})
	netfault.Rejoin(replica)
	t.Logf("rejoined node[%d]", idx)
	requireCutDropped(t, cutBefore, fmt.Sprintf("isolating node[%d]", idx))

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

// cutPhase is one seeded phase of TestFaults_Partitions. Every field is drawn
// for every phase, whatever its kind, so no draw depends on another phase's
// kind or on the live cluster, and a replayed seed makes the same cuts.
type cutPhase struct {
	// kind is 0 to isolate the leader, 1 to split a minority off from a
	// majority, 2 to block one direction of a link from the leader.
	kind int
	hold time.Duration
	// perm orders the replicas for a split: the first numNodes/2 are the
	// minority.
	perm []int
	// offset places the blocked link's destination that many replicas
	// after the leader, 1 <= offset < numNodes.
	offset int
}

// drawCutPhases draws the whole schedule of TestFaults_Partitions before the
// cluster starts.
func drawCutPhases(rng *rand.Rand, numNodes, phases int) []cutPhase {
	out := make([]cutPhase, phases)
	for i := range out {
		out[i] = cutPhase{
			kind:   rng.IntN(3),
			hold:   2*time.Second + time.Duration(rng.Int64N(int64(2*time.Second))),
			perm:   rng.Perm(numNodes),
			offset: 1 + rng.IntN(numNodes-1),
		}
	}
	return out
}

// healCut heals both directions of every link between a and b.
func healCut(a, b []uint64) {
	for _, x := range a {
		for _, y := range b {
			netfault.HealLink(x, y)
			netfault.HealLink(y, x)
		}
	}
}

// splitFounders divides the founders 1..numNodes by perm: the first size are one
// side, the rest the other.
func splitFounders(perm []int, size int) (first, rest []uint64) {
	for i, n := range perm {
		if i < size {
			first = append(first, uint64(n+1))
		} else {
			rest = append(rest, uint64(n+1))
		}
	}
	return first, rest
}

// waitLeaderReplica waits for a leader and returns its replica ID.
func waitLeaderReplica(t *testing.T, c *testCluster, shardID uint64) uint64 {
	t.Helper()
	idx := c.waitForClusterLeader(shardID, failoverTimeout)
	if idx < 0 {
		t.Fatalf("no leader within %v", failoverTimeout)
	}
	return uint64(idx + 1)
}

// TestFaults_ScheduleIgnoresTheLiveCluster pins what makes a printed seed
// replay a run: the schedule is drawn from the seed alone. Two draws from one
// seed agree, and pickIndex consumes one draw whatever the number of
// candidates the live cluster offered, so the draws after it do not move.
func TestFaults_ScheduleIgnoresTheLiveCluster(t *testing.T) {
	seed := uint64(time.Now().UnixNano())
	t.Logf("seed %d", seed)
	a := drawCutPhases(rand.New(rand.NewPCG(seed, 0x1466)), 5, 8)
	b := drawCutPhases(rand.New(rand.NewPCG(seed, 0x1466)), 5, 8)
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatalf("one seed drew two schedules:\n%v\n%v", a, b)
	}
	for _, n := range []int{0, 1, 2, 3, 5, 7, 1 << 40} {
		x := rand.New(rand.NewPCG(seed, 0x1466))
		y := rand.New(rand.NewPCG(seed, 0x1466))
		got := pickIndex(x, n)
		y.Uint64()
		if n > 0 && (got < 0 || got >= n) {
			t.Fatalf("pickIndex(%d) = %d, out of range", n, got)
		}
		if n <= 0 && got != -1 {
			t.Fatalf("pickIndex(%d) = %d, want -1", n, got)
		}
		if p, q := x.Uint64(), y.Uint64(); p != q {
			t.Fatalf("pickIndex(%d) moved the next draw: %d, want %d", n, p, q)
		}
	}
}

// TestFaults_Partitions cuts live replicas off under load: an isolated
// leader that keeps believing it leads, a minority/majority split and an
// asymmetric cut, each chosen and timed by the seed. Each side of a cut gets
// a pinned client, so the history holds what both sides answered.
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
	schedule := drawCutPhases(rng, numNodes, phases)

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	warmupCluster(t, cluster, shardID)

	recorder := &opRecorder{}
	load := startFaultLoad(t, cluster, shardID, numClients, numKeys, recorder)

	for p, ph := range schedule {
		sleepFor(time.Second)
		leader := waitLeaderReplica(t, cluster, shardID)
		switch ph.kind {
		case 0:
			var others []uint64
			for r := uint64(1); r <= numNodes; r++ {
				if r != leader {
					others = append(others, r)
				}
			}
			name := fmt.Sprintf("%d: isolate leader replica %d for %v", p, leader, ph.hold)
			load.cut(name, ph.hold,
				func() { netfault.Isolate(leader) }, func() { netfault.Rejoin(leader) },
				[]uint64{leader}, others)
		case 1:
			minority, majority := splitFounders(ph.perm, numNodes/2)
			name := fmt.Sprintf("%d: partition %v | %v for %v", p, minority, majority, ph.hold)
			load.cut(name, ph.hold,
				func() { netfault.Partition(minority, majority) }, func() { healCut(minority, majority) },
				minority, majority)
		default:
			to := (leader-1+uint64(ph.offset))%numNodes + 1
			name := fmt.Sprintf("%d: block link %d->%d from the leader for %v", p, leader, to, ph.hold)
			load.cut(name, ph.hold,
				func() { netfault.BlockLink(leader, to) }, func() { netfault.HealLink(leader, to) },
				[]uint64{leader}, []uint64{to})
		}
		cluster.waitForClusterLeader(shardID, failoverTimeout)
	}

	load.finish(testDur)
	logInjected(t)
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
	load := startFaultLoad(t, cluster, shardID, numClients, numKeys, recorder)
	end := load.phase("lossy, delaying, duplicating and reordering links")
	sleepFor(testDur - postFaultWindow)
	end()
	load.finish(testDur)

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
	load := startFaultLoad(t, cluster, shardID, numClients, numKeys, recorder)

	sleepFor(2*time.Second + time.Duration(rng.Int64N(int64(2*time.Second))))
	end := load.phase("add a node")
	newIdx := cluster.addNode(shardID)
	t.Logf("added node[%d]", newIdx)
	waitForCondition(t, failoverTimeout, "new node joins", func() bool {
		cluster.hostsMu.RLock()
		h := cluster.hosts[newIdx]
		cluster.hostsMu.RUnlock()
		_, err := h.ShardInfo(shardID)
		return err == nil
	})
	end()

	sleepFor(time.Second + time.Duration(rng.Int64N(int64(2*time.Second))))
	end = load.phase("remove a follower")
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	candidates := liveFollowers(cluster, shardID, numNodes)
	i := pickIndex(rng, len(candidates))
	if i < 0 {
		t.Fatalf("no removable follower among the founders")
	}
	removeIdx := candidates[i]
	t.Logf("removing follower node[%d] (seeded choice %d of %v)", removeIdx, i, candidates)
	cluster.removeNode(removeIdx, shardID)
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	end()

	load.finish(testDur)
	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur-4*time.Second))
}

// TestFaults_SnapshotRecovery isolates a live follower until the leader has
// compacted past it, rejoins it, requires it to recover from a snapshot
// while the other links reorder and duplicate messages, and then reads every
// key through it, so the history checks the state it restored.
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
	load := startFaultLoad(t, cluster, shardID, numClients, numKeys, recorder)

	sleepFor(time.Second)
	end := load.phase("snapshot recovery")
	followers := liveFollowers(cluster, shardID, numNodes)
	i := pickIndex(rng, len(followers))
	if i < 0 {
		t.Fatalf("no follower to isolate")
	}
	idx := followers[i]
	t.Logf("isolating follower node[%d] (seeded choice %d of %v)", idx, i, followers)
	isolateUntilSnapshot(t, cluster, shardID, idx, recoveries[idx])
	load.requireRestoredReads(idx)
	end()

	load.finish(testDur)
	requireInjected(t, false)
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
	load := startFaultLoad(t, cluster, shardID, numClients, numKeys, recorder)

	for n := range transfers {
		sleepFor(2 * time.Second)
		end := load.phase(fmt.Sprintf("leadership transfer %d", n))
		cluster.waitForClusterLeader(shardID, failoverTimeout)
		targets := liveFollowers(cluster, shardID, numNodes)
		i := pickIndex(rng, len(targets))
		if i < 0 {
			t.Fatalf("no transfer target")
		}
		t.Logf("transfer %d to node[%d] (seeded choice %d of %v)", n, targets[i], i, targets)
		transferLeadership(t, cluster, shardID, targets[i])
		end()
	}

	load.finish(testDur)
	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/2))
}

// TestFaults_AllAtOnce runs every fault of this file in one history: link
// loss, delay, duplication and reordering throughout, a follower isolated
// into snapshot recovery and read back, a leadership transfer, a node added,
// a minority partitioned off and healed, and a follower removed. The clients
// run until postFaultWindow after the removal.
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
	load := startFaultLoad(t, cluster, shardID, numClients, numKeys, recorder)

	// Snapshot recovery of a seeded follower, read back through it.
	sleepFor(time.Second)
	end := load.phase("snapshot recovery")
	followers := liveFollowers(cluster, shardID, numNodes)
	i := pickIndex(rng, len(followers))
	if i < 0 {
		t.Fatalf("no follower to isolate")
	}
	isolated := followers[i]
	t.Logf("isolating follower node[%d] (seeded choice %d of %v)", isolated, i, followers)
	isolateUntilSnapshot(t, cluster, shardID, isolated, recoveries[isolated])
	load.requireRestoredReads(isolated)
	end()

	// Leadership transfer to a seeded follower.
	end = load.phase("leadership transfer")
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	targets := liveFollowers(cluster, shardID, numNodes)
	i = pickIndex(rng, len(targets))
	if i < 0 {
		t.Fatalf("no transfer target")
	}
	t.Logf("transfer to node[%d] (seeded choice %d of %v)", targets[i], i, targets)
	transferLeadership(t, cluster, shardID, targets[i])
	end()

	// Membership: add a node.
	end = load.phase("add a node")
	newIdx := cluster.addNode(shardID)
	t.Logf("added node[%d]", newIdx)
	end()

	// A seeded minority of the founders partitioned off and healed.
	minority, majority := splitFounders(rng.Perm(numNodes), 2)
	majority = append(majority, uint64(newIdx+1))
	hold := 2*time.Second + time.Duration(rng.Int64N(int64(time.Second)))
	load.cut(fmt.Sprintf("partition %v | %v for %v", minority, majority, hold), hold,
		func() { netfault.Partition(minority, majority) }, func() { healCut(minority, majority) },
		minority, majority)
	cluster.waitForClusterLeader(shardID, failoverTimeout)

	// Membership: remove a seeded founder follower.
	end = load.phase("remove a follower")
	candidates := liveFollowers(cluster, shardID, numNodes)
	i = pickIndex(rng, len(candidates))
	if i < 0 {
		t.Fatalf("no removable follower among the founders")
	}
	removeIdx := candidates[i]
	t.Logf("removing follower node[%d] (seeded choice %d of %v)", removeIdx, i, candidates)
	cluster.removeNode(removeIdx, shardID)
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	end()

	load.finish(testDur)
	requireInjected(t, true)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/4))
}
