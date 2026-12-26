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
// network. Every choice is drawn from the seed before the live cluster is
// observed, so a replay draws the same phases in the same order; a cut whose
// endpoint is the live leader logs the replica it cut. Replay a failure with
// QUICRAFT_FAULT_SEED=<seed>.
//
// The clients (faultWorkload) run until the last fault has healed and
// faultObserveWindow after it, send each operation to a chosen replica rather
// than the leader, so both sides of a cut and a recovered follower serve
// operations, and the case fails unless operations were in flight in every
// fault phase and on every side of each cut.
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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/test/membership"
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

// inversionReporter is the part of a test requireInversions reports to.
type inversionReporter interface {
	Helper()
	Logf(format string, args ...any)
	Errorf(format string, args ...any)
}

// requireInversions logs, for every directed link among replicas 1..n, how
// many messages the receiver first received after a distinct one sent later
// on that link, judged at the receiver against each send's own identity and
// not from the send queue (inversions reads a link's count, netfault.Inversions
// in the cases), and fails the case when the jittered links reordered nothing.
// Read it while the plans stand, so the inversions fall within the fault
// window: faultWorkload.stop reads it as the window ends, before the heal.
func requireInversions(t inversionReporter, n uint64, inversions func(from, to uint64) uint64) {
	t.Helper()
	var total uint64
	for from := uint64(1); from <= n; from++ {
		for to := uint64(1); to <= n; to++ {
			if from == to {
				continue
			}
			inv := inversions(from, to)
			t.Logf("link %d->%d: %d messages first received out of send order", from, to, inv)
			total += inv
		}
	}
	if total == 0 {
		t.Errorf("no message was first received out of send order on the jittered links among replicas 1..%d", n)
	}
}

// linkFaultKind is what a case put on its links besides any partition.
type linkFaultKind int

const (
	// noLinkFaults: partitions only.
	noLinkFaults linkFaultKind = iota
	// losslessLinks: delay, jitter and duplication on every link, no random
	// loss.
	losslessLinks
	// lossyLinks: random loss as well.
	lossyLinks
)

// requireInjected fails unless the injector dropped messages and, with link
// faults, delayed and duplicated them too and, with lossyLinks, lost some to
// random loss.
func requireInjected(t *testing.T, links linkFaultKind) {
	t.Helper()
	c := netfault.Injected()
	t.Logf("netfault injected: %d dropped (%d by partition, %d by random loss), %d delayed, %d duplicated",
		c.Dropped, c.Partitioned, c.Lost, c.Delayed, c.Duplicated)
	if c.Dropped == 0 {
		t.Errorf("netfault dropped no message: the faults did not happen")
	}
	if links != noLinkFaults && (c.Delayed == 0 || c.Duplicated == 0) {
		t.Errorf("netfault delayed %d and duplicated %d messages: the link faults did not happen", c.Delayed, c.Duplicated)
	}
	if links == lossyLinks && c.Lost == 0 {
		t.Errorf("netfault lost no message to random loss: the loss fault did not happen")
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

// shardApplied returns node idx's last applied index, or 0 when it cannot
// be read.
func shardApplied(c *testCluster, idx int, shardID uint64) uint64 {
	applied, err := readShardApplied(c, idx, shardID)
	if err != nil {
		return 0
	}
	return applied
}

// readShardApplied returns node idx's last applied index, or the error
// ShardInfo returned.
func readShardApplied(c *testCluster, idx int, shardID uint64) (uint64, error) {
	c.hostsMu.RLock()
	h := c.hosts[idx]
	c.hostsMu.RUnlock()
	info, err := h.ShardInfo(shardID)
	if err != nil {
		return 0, err
	}
	return info.LastApplied, nil
}

// recoveryCounter records the snapshot recoveries of one replica's state
// machine, the evidence that a snapshot-recovery case recovered from one.
// Every recovery takes a start number when it begins; ok holds the start
// number of each recovery that succeeded, so a case can tell a
// recovery that began after a point (its start number is above started read
// at that point) from one that began earlier and finished late. Each
// success also records the index of the snapshot it installed, so a case can
// require a snapshot newer than the state the replica already held: a
// recovery from an older snapshot is not evidence of a new transfer.
type recoveryCounter struct {
	started atomic.Uint64
	mu      sync.Mutex
	// ok holds, for each recovery that succeeded, its start number and the
	// index of the snapshot it installed.
	ok []recoveredSnapshot
	// ended counts the recoveries that returned, whatever their result.
	ended atomic.Uint64
}

// idle reports whether every recovery that began has returned.
func (c *recoveryCounter) idle() bool {
	return c.ended.Load() == c.started.Load()
}

// begin numbers a recovery as it starts.
func (c *recoveryCounter) begin() uint64 {
	return c.started.Add(1)
}

// recoveredSnapshot is one successful recovery: its start number, the index
// of the snapshot it installed, and that snapshot's serial and the replica
// that created it (see snapshotSerial).
type recoveredSnapshot struct {
	n, index        uint64
	serial, creator uint64
}

// succeeded records that the recovery numbered n installed the snapshot at
// index, created by replica creator under serial.
func (c *recoveryCounter) succeeded(n, index, serial, creator uint64) {
	c.mu.Lock()
	c.ok = append(c.ok, recoveredSnapshot{n: n, index: index, serial: serial, creator: creator})
	c.mu.Unlock()
}

// mark returns the start number of the latest recovery begun so far.
func (c *recoveryCounter) mark() uint64 {
	return c.started.Load()
}

// recoveredSince reports whether a recovery of replica self that began after
// mark succeeded with a snapshot above applied, the index the replica already
// held, that another replica created after serialMark (a snapshotSerial read):
// an older snapshot, recovered late or sent again, does not count, and neither
// does a snapshot created before serialMark, which a stream opened before the
// mark may have carried. The recovery is thereby tied to the stream that
// supplied its snapshot: a snapshot another replica created after the mark
// can only reach self over a snapshot stream opened after it existed.
func (c *recoveryCounter) recoveredSince(mark, applied, serialMark, self uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.ok {
		if r.n > mark && r.index > applied && r.serial > serialMark && r.creator != self {
			return true
		}
	}
	return false
}

// snapshotSerial numbers every snapshot a recoveryCountingSM saves, over the
// life of the process: a snapshot saved after a read of it has a serial above
// the value read. The serial and the saving replica lead the snapshot's data,
// so the replica that recovers from it knows which snapshot it installed.
var snapshotSerial atomic.Uint64

// snapshotTagLen is the length of the serial and creator ahead of a
// recoveryCountingSM snapshot.
const snapshotTagLen = 16

// recoveryCountingSM counts the snapshot recoveries of one replica's state
// machine in a recoveryCounter.
type recoveryCountingSM struct {
	*kvStateMachine
	recoveries *recoveryCounter
}

// SaveSnapshot writes a fresh snapshotSerial and this replica's ID ahead of
// the wrapped machine's snapshot.
func (r *recoveryCountingSM) SaveSnapshot(ctx context.Context, w io.Writer, stopper <-chan struct{}) error {
	tag := make([]byte, snapshotTagLen)
	binary.BigEndian.PutUint64(tag[:8], snapshotSerial.Add(1))
	binary.BigEndian.PutUint64(tag[8:], r.replicaID)
	if _, err := w.Write(tag); err != nil {
		return err
	}
	return r.kvStateMachine.SaveSnapshot(ctx, w, stopper)
}

// RecoverFromSnapshot numbers the recovery as it starts, reads the serial and
// creator SaveSnapshot wrote, recovers the wrapped machine and records a
// success under that number with the index the wrapped snapshot carries in
// its leading 8 bytes (see kvStateMachine.SaveSnapshot), the serial and the
// creator.
func (r *recoveryCountingSM) RecoverFromSnapshot(ctx context.Context, rd io.Reader, stopper <-chan struct{}) error {
	n := r.recoveries.begin()
	defer r.recoveries.ended.Add(1)
	tag := make([]byte, snapshotTagLen)
	if _, err := io.ReadFull(rd, tag); err != nil {
		return err
	}
	head := make([]byte, 8)
	if _, err := io.ReadFull(rd, head); err != nil {
		return err
	}
	err := r.kvStateMachine.RecoverFromSnapshot(ctx, io.MultiReader(bytes.NewReader(head), rd), stopper)
	if err == nil {
		r.recoveries.succeeded(n, binary.BigEndian.Uint64(head),
			binary.BigEndian.Uint64(tag[:8]), binary.BigEndian.Uint64(tag[8:]))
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

// countingCreateFunc is kvCreateFunc with every machine wrapped in a
// recoveryCountingSM counting into n. Every replica of a counting shard,
// founder or added later, takes its machines from here, so all of them save
// and recover the same tagged snapshot format.
func countingCreateFunc(n *recoveryCounter) (sm.CreateFunc, *smTracker) {
	inner, tracker := kvCreateFunc()
	createFn := func(sid, rid uint64) interface{} {
		return &recoveryCountingSM{kvStateMachine: inner(sid, rid).(*kvStateMachine), recoveries: n}
	}
	return createFn, tracker
}

// startCountingShard starts the shard on every founder with snapshotShardConfig
// and state machines that count their snapshot recoveries, indexed by node.
// It is startShardWithConfig with the create function wrapped.
func startCountingShard(t *testing.T, c *testCluster, shardID uint64) []*recoveryCounter {
	t.Helper()
	members := c.members()
	trackers := make([]*smTracker, len(c.hosts))
	counts := make([]*recoveryCounter, len(c.hosts))
	for i, h := range c.hosts {
		replicaID := uint64(i + 1)
		counts[i] = new(recoveryCounter)
		createFn, tracker := countingCreateFunc(counts[i])
		trackers[i] = tracker
		scfg := snapshotShardConfig(shardID, replicaID)
		scfg.MemberIdentities = c.identities()
		if err := h.StartShard(members, false, createFn, scfg); err != nil {
			t.Fatalf("StartShard[%d] shard=%d failed: %v", i, shardID, err)
		}
		recordCountingReplica(t, h, scfg, tracker)
	}
	c.trackers = trackers
	return counts
}

// countingReplica is what startCountingShard or addCountingNode gave one
// host: the shard config and the tracker of its counting machines.
type countingReplica struct {
	cfg     config.Config
	tracker *smTracker
}

// countingReplicas records, per host, the countingReplica it was started
// with. requireCountingReplica reads it to check that a joiner runs what
// the founders run.
var countingReplicas sync.Map // *quicraft.Host -> countingReplica

// recordCountingReplica records what h was started with and drops the
// record when the test ends.
func recordCountingReplica(t *testing.T, h *quicraft.Host, cfg config.Config, tracker *smTracker) {
	t.Helper()
	countingReplicas.Store(h, countingReplica{cfg: cfg, tracker: tracker})
	t.Cleanup(func() { countingReplicas.Delete(h) })
}

// requireCountingReplica fails unless node idx was started by
// addCountingNode or startCountingShard: its shard config must compact like
// node 0's, and its machine for the shard must come from countingCreateFunc.
// A joiner started by testCluster.addNode has no record and fails here.
func requireCountingReplica(t *testing.T, c *testCluster, shardID uint64, idx int) {
	t.Helper()
	c.hostsMu.RLock()
	founder, h, tracker := c.hosts[0], c.hosts[idx], c.trackers[idx]
	c.hostsMu.RUnlock()
	want, ok := countingReplicas.Load(founder)
	if !ok {
		t.Fatal("node[0] was not started by startCountingShard")
	}
	v, ok := countingReplicas.Load(h)
	if !ok {
		t.Fatalf("node[%d] was not started by addCountingNode", idx)
	}
	got, wantCfg := v.(countingReplica), want.(countingReplica).cfg
	if got.cfg.ShardID != shardID || got.cfg.SnapshotEntries != wantCfg.SnapshotEntries ||
		got.cfg.CompactionOverhead != wantCfg.CompactionOverhead {
		t.Fatalf("node[%d] shard config %d/%d/%d, want shard %d with snapshot entries %d and overhead %d",
			idx, got.cfg.ShardID, got.cfg.SnapshotEntries, got.cfg.CompactionOverhead,
			shardID, wantCfg.SnapshotEntries, wantCfg.CompactionOverhead)
	}
	if tracker != got.tracker {
		t.Fatalf("node[%d] tracker is not the one countingCreateFunc returned", idx)
	}
	if tracker.Get(shardID, got.cfg.ReplicaID) == nil {
		t.Fatalf("node[%d] did not create its machine with countingCreateFunc", idx)
	}
}

// addCountingNode is testCluster.addNode for a shard started with
// startCountingShard: the joiner runs countingCreateFunc's machines and
// snapshotShardConfig, so a founder's tagged snapshot, which the joiner may
// receive as its bootstrap, is read in the format it was written in. It
// returns the new node's index and its recovery counter.
func addCountingNode(t *testing.T, c *testCluster, shardID uint64) (int, *recoveryCounter) {
	t.Helper()
	cfg := testHostConfig(t, kernelAddr, c.ca.Leaf(t))
	cfg.EventListener = c.timeline.listener()
	h, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("addCountingNode: NewHost failed: %v", err)
	}
	addr := h.RaftAddress()
	cfg.RaftAddress = addr
	cfg.ListenAddress = addr
	newReplicaID := uint64(len(c.addrs) + 1)
	if err := membership.TryAddNode(c.leaderHost, shardID, newReplicaID, addr, h.NodeIdentity(), membershipTimeout); err != nil {
		h.Close()
		t.Fatalf("addCountingNode: %v", err)
	}
	counts := new(recoveryCounter)
	createFn, tracker := countingCreateFunc(counts)
	scfg := snapshotShardConfig(shardID, newReplicaID)
	scfg.MemberIdentities = c.identities()
	if err := h.StartShard(nil, true, createFn, scfg); err != nil {
		h.Close()
		t.Fatalf("addCountingNode: StartShard(join=true) replica=%d failed: %v", newReplicaID, err)
	}
	recordCountingReplica(t, h, scfg, tracker)
	c.hostsMu.Lock()
	idx := len(c.hosts)
	c.hosts = append(c.hosts, h)
	c.addrs = append(c.addrs, addr)
	c.configs = append(c.configs, cfg)
	c.trackers = append(c.trackers, tracker)
	c.stopped = append(c.stopped, atomic.Bool{})
	c.ids = append(c.ids, h.NodeIdentity())
	c.hostsMu.Unlock()
	return idx, counts
}

// isolateUntilSnapshot cuts node idx off, waits until the leader has applied
// snapshotLead entries past it, rejoins it and waits until it has recovered
// from a snapshot transferred after the rejoin and caught up, isolating it
// again with a longer lead when it caught up from the log instead. Each round
// is its own fault window of w, from the cut to the rejoin, served by the
// rest; the drops the injector counted within it must be above zero, and the
// isolated node's applied index, read once more as the cut ends, must still be
// behind the leader's.
func isolateUntilSnapshot(t *testing.T, w *faultWorkload, shardID uint64, idx int, recoveries *recoveryCounter) {
	t.Helper()
	c := w.cluster
	replica := uint64(idx + 1)
	// The leader snapshots and compacts asynchronously, so running
	// snapshotLead entries past the follower does not guarantee its next entry
	// is gone: a short isolation can end before the compaction lands and the
	// follower then catches up from the log. Such a round proves nothing, so
	// it is repeated with a longer lead and hold; a follower that never
	// recovers from a snapshot sent after a rejoin fails the case.
	const rounds = 4
	for round := range rounds {
		lead := uint64(snapshotLead) << round
		hold := time.Duration(round+1) * 2 * time.Second
		behind := shardApplied(c, idx, shardID)
		c.hostsMu.RLock()
		nodes := len(c.hosts)
		c.hostsMu.RUnlock()
		rest := otherNodes(nodes, []int{idx})
		dropped := cutDrops([]int{idx}, rest)
		begun := recoveries.mark()
		cut := netfault.IsolateMark(replica)
		// Taken once the cut is in: the transport checks the cut before it
		// numbers a stream and again before every chunk, so a stream numbered
		// above cutMark meets the cut at its first chunk and cannot reach the
		// node before the rejoin. A stream numbered below the mark and still
		// in progress is stopped at its next chunk, its final chunk included;
		// this case cannot place a cut between two chunks, so the transport's
		// own tests pin that stop on both send paths
		// (TestNetFaultSnapshotStream_CutMidTransfer...,
		// TestNetFaultSendSnapshot_CutAfterOpen...,
		// TestNetFaultSnapshotSend_FinalChunkBoundary). cut, the cut's own
		// snapshot event number, divides the streams numbered below cutMark:
		// one whose final chunk was written before the cut completed before
		// it, and may be received during the isolation; one still in
		// progress may not (SnapshotLeaks, checked once the rejoin is in). A
		// final chunk is written and recorded finished in one step against
		// the cut, so the cut cannot land mid-write.
		cutMark := netfault.SnapshotMark()
		requireInstalled(t)
		requireCut(t, shardID, []int{idx}, rest)
		end := w.phase(fmt.Sprintf("isolation round %d of node[%d]", round, idx), rest, []int{idx})
		start := time.Now()
		t.Logf("round %d: isolated node[%d](replica=%d) at applied=%d until the leader is %d entries past it and %v passed",
			round, idx, replica, behind, lead, hold)

		waitForCondition(t, 60*time.Second, "leader runs past the isolated follower", func() bool {
			l := c.findLeader(shardID)
			return l >= 0 && l != idx && shardApplied(c, l, shardID) > behind+lead
		})
		if rest := hold - time.Since(start); rest > 0 {
			sleepFor(rest)
		}
		// The window closes before the rejoin starts.
		end()
		roundDropped := cutDrops([]int{idx}, rest) - dropped
		if roundDropped == 0 {
			t.Fatalf("round %d: the isolation of node[%d] dropped no message on its own edges", round, idx)
		}
		caughtUp := func() bool {
			l := c.findLeader(shardID)
			return l >= 0 && shardApplied(c, idx, shardID)+snapshotLead/2 >= shardApplied(c, l, shardID)
		}
		// The applied index read once more at the end of the cut: the node
		// must still be behind a leader, or the cut held nothing back. With
		// no leader there is nothing to be behind, so the check fails rather
		// than passes.
		leader := -1
		waitForCondition(t, 10*time.Second, "a leader other than the cut node at the end of its isolation", func() bool {
			leader = c.findLeader(shardID)
			return leader >= 0 && leader != idx
		})
		if applied, led := shardApplied(c, idx, shardID), shardApplied(c, leader, shardID); applied+snapshotLead/2 >= led {
			t.Fatalf("round %d: node[%d] applied %d by the end of its isolation, leader node[%d] %d: the cut held nothing back",
				round, idx, applied, leader, led)
		}
		// A recovery still running on the cut node began from a snapshot
		// received before the cut; it ends before the baselines, so it cannot
		// be taken for a transfer the rejoin started. The transport stops a
		// stream at the first chunk after the cut, so none is received now.
		waitForCondition(t, 60*time.Second, "no snapshot recovery in flight on the cut node", recoveries.idle)
		// Both baselines are taken while the node is still cut off: the
		// transport refuses a snapshot stream to a cut node before it opens
		// one, so only a stream the rejoin opened is above the mark. A stream
		// opened earlier and still queued, or a stream attempt that never
		// reaches the node, does not count: only a stream opened after the
		// mark and delivered to the node's recovery does.
		streams := netfault.SnapshotStreams(replica)
		mark := netfault.SnapshotMark()
		before := recoveries.mark()
		// Snapshots saved from here on have a serial above serialMark. The
		// leader saves one now, so the snapshot it sends after the rejoin
		// is one: a recovery from it is tied to a stream opened after the
		// mark, while a snapshot received before the cut and recovered
		// late cannot pass for it.
		serialMark := snapshotSerial.Load()
		if h := c.leaderHost(shardID); h != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			if _, err := h.SyncRequestSnapshot(ctx, shardID, quicraft.SnapshotOption{}); err != nil {
				t.Logf("round %d: snapshot request on the leader: %v", round, err)
			}
			cancel()
		}
		// The applied index the node rejoins at, read again after the wait
		// for an in-flight recovery, right before the rejoin.
		atEnd := shardApplied(c, idx, shardID)
		if netfault.SnapshotDeliveredAfter(replica, cutMark) {
			t.Fatalf("round %d: a snapshot stream opened during the isolation of node[%d] reached it: the cut leaked", round, idx)
		}
		t.Logf("round %d: %d snapshot recoveries began on node[%d] during its isolation (from streams opened before the cut; none is credited, only one begun after the rejoin baseline is)",
			round, recoveries.mark()-begun, idx)
		rejoin := netfault.RejoinMark(replica)
		// Bounded by the rejoin's own mark, the check covers every reception
		// up to the moment the cut was lifted: none falls between the check
		// and the rejoin. A reception is reported before its handler runs,
		// so a handler still waiting on the Raft verdict at the rejoin
		// cannot move it past the window.
		if leaks := netfault.SnapshotLeaks(replica, cut, rejoin); len(leaks) != 0 {
			t.Fatalf("round %d: snapshot streams %v, in progress when node[%d] was isolated, reached it during the isolation: the cut leaked",
				round, leaks, idx)
		}
		t.Logf("round %d: rejoined node[%d] after %v at applied=%d; %d messages dropped, %d snapshot streams to it before the rejoin",
			round, idx, time.Since(start), atEnd, roundDropped, streams)

		transferred := func() bool {
			return netfault.SnapshotDeliveredAfter(replica, mark) && recoveries.recoveredSince(before, atEnd, serialMark, replica)
		}
		waitForCondition(t, 60*time.Second, "isolated follower recovers from a snapshot or catches up", func() bool {
			return transferred() || caughtUp()
		})
		// A recovery publishes the applied index as the count lands; let it.
		sleepFor(500 * time.Millisecond)
		if transferred() {
			t.Logf("round %d: node[%d] recovered from a snapshot sent after the rejoin (%d streams since)",
				round, idx, netfault.SnapshotStreams(replica)-streams)
			waitForCondition(t, 60*time.Second, "isolated follower catches up", caughtUp)
			return
		}
		t.Logf("round %d: node[%d] caught up without a snapshot sent after the rejoin; isolating it again", round, idx)
	}
	t.Fatalf("node[%d] caught up without recovering from a snapshot sent after a rejoin in %d isolations: %d snapshot streams to it, %d recoveries begun",
		idx, rounds, netfault.SnapshotStreams(replica), recoveries.mark())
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

// faultObserveWindow is how long the clients keep running after the last
// fault of a case, so the history records the cluster serving once every
// fault is over.
const faultObserveWindow = 3 * time.Second

// cutMargin is how far, in applied entries, the side of a cut that holds a
// quorum must run past everything applied when the cut went in before the
// case checks that none of it reached the side cut off.
const cutMargin = 50

// cutCatchUp is how long the side cut off gets to receive the entries the
// quorum committed behind the cut. A link that only loses a few per cent of
// its messages delivers them well within it, so a replica still behind after
// it was held back by the cut.
const cutCatchUp = time.Second

// faultReadTimeout bounds one read attempt. A follower's forwarded ReadIndex
// lost on a lossy link is bounded only by the context, so the full readTimeout
// would idle a client for seconds per lost message; a timed-out read is
// recorded as indeterminate and retried on the next node.
const faultReadTimeout = 2 * time.Second

// errFaultResult marks an attempt whose result the state machine could not
// have produced; the attempt is recorded as a violation.
var errFaultResult = errors.New("state machine returned an unexpected result")

// faultOp is one recorded attempt and the node it was sent to.
type faultOp struct {
	node int
	rec  *opRecord
}

// faultWindowServed is how many operations the serving side of a fault
// must complete within its window, counted in the history the checker keeps
// after pruning.
const faultWindowServed = 5

// faultPhase is the recorder window of one fault: it opens when the fault
// is installed and closes when healing starts.

type faultPhase struct {
	name       string
	begin, end int64
	// serving are the nodes that must complete operations within the
	// window; nil means every node.
	serving []int
	// cut are the nodes the fault cut off; operations sent to them that
	// overlap the window are counted as attempts, apart from the serving
	// side.
	cut []int
	// settle, when set, marks a handoff phase (transferPhase): end is the
	// mark taken as the new leader reported and settle the mark taken
	// transferServeWindow later. Attempts are the operations that overlap
	// [begin, end]; served are those called after end and completed by
	// settle.
	settle int64
}

// transferServeWindow bounds the window after a leadership handoff in which
// the cluster must complete faultWindowServed operations.
const transferServeWindow = 2 * time.Second

// faultWorkload is the client load of a fault case. The workers of runClients
// stop at a fixed deadline, so a fault phase that ran late could happen after
// the history stopped growing; these run until stop, which waits out
// faultObserveWindow after the last fault. halt, registered with t.Cleanup when
// the workload starts, is the only way the workers stop: it cancels their
// context and joins every one, so a case that fails part-way leaves no client
// running against a closed cluster. Each attempt goes to a chosen node,
// not to the leader: client i sends the first attempt of an operation to node
// i mod n and each retry to the next live node, so both sides of a cut and a
// recovered follower serve operations, and the history records which node
// served each one.
type faultWorkload struct {
	t        *testing.T
	cluster  *testCluster
	shardID  uint64
	numKeys  int
	recorder *opRecorder
	start    time.Time
	// begin is the recorder mark taken as the clients started.
	begin   int64
	ctx     context.Context
	cancel  context.CancelFunc
	halted  sync.Once
	wg      sync.WaitGroup
	readers atomic.Int64

	mu     sync.Mutex
	ops    []faultOp
	phases []faultPhase
}

// startFaultWorkload starts numClients workers on keys key-0..key-numKeys-1
// and registers halt with t.Cleanup. Register the cluster's close with
// t.Cleanup before calling it, so the workers stop before the cluster closes.
func startFaultWorkload(t *testing.T, c *testCluster, shardID uint64, numClients, numKeys int, recorder *opRecorder) *faultWorkload {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &faultWorkload{
		t:        t,
		cluster:  c,
		shardID:  shardID,
		numKeys:  numKeys,
		recorder: recorder,
		start:    time.Now(),
		begin:    recorder.mark(),
		ctx:      ctx,
		cancel:   cancel,
	}
	t.Cleanup(w.halt)
	w.readers.Store(int64(numClients))
	for i := range numClients {
		w.wg.Add(1)
		go w.client(i)
	}
	return w
}

// halt cancels the workers' context and waits for every worker to return. It
// is the workload's one stop function: stop calls it, and t.Cleanup calls it
// when a case ends early. Calls after the first only wait.
func (w *faultWorkload) halt() {
	w.halted.Do(w.cancel)
	w.wg.Wait()
}

// client runs alternating puts and gets on the same key, as clientWorker does,
// until stop. Every attempt is recorded.
func (w *faultWorkload) client(clientID int) {
	defer w.wg.Done()
	opIdx, attempt, completed := 0, 0, 0
	var pacer retryPacer
	var nextOp time.Time
	defer func() {
		if completed == 0 {
			w.t.Errorf("client %d completed no operations in %v", clientID, time.Since(w.start))
		}
	}()
	for {
		select {
		case <-w.ctx.Done():
			return
		default:
		}
		if wait := time.Until(nextOp); wait > 0 {
			pause(wait, w.ctx.Done())
			continue
		}
		nextOp = time.Now().Add(minOpInterval + rand.N(minOpInterval))

		key := fmt.Sprintf("key-%d", (opIdx/2)%w.numKeys)
		node, host := w.target(clientID + attempt)
		if host == nil {
			pause(10*time.Millisecond, w.ctx.Done())
			continue
		}
		var err error
		if opIdx%2 == 0 {
			// Every retry writes a distinct value, as in clientWorker.
			err = w.put(clientID, node, host, key, fmt.Sprintf("v-%d-%d-%d", clientID, opIdx, attempt))
		} else {
			err = w.get(clientID, node, host, key)
		}
		if err != nil {
			attempt++
			pause(pacer.wait(err), w.ctx.Done())
			if attempt >= maxAttemptsPerOp {
				opIdx++
				attempt = 0
			}
			continue
		}
		completed++
		opIdx++
		attempt = 0
		pacer.reset()
	}
}

// target returns the k-th live node counting from node k mod n, or -1 and nil
// when every node is stopped.
func (w *faultWorkload) target(k int) (int, *quicraft.Host) {
	c := w.cluster
	c.hostsMu.RLock()
	defer c.hostsMu.RUnlock()
	n := len(c.hosts)
	for i := range n {
		idx := (k + i) % n
		if !c.stopped[idx].Load() {
			return idx, c.hosts[idx]
		}
	}
	return -1, nil
}

// track records that rec was sent to node.
func (w *faultWorkload) track(node int, rec *opRecord) {
	w.mu.Lock()
	w.ops = append(w.ops, faultOp{node: node, rec: rec})
	w.mu.Unlock()
}

// put proposes key=value through node and records the attempt.
func (w *faultWorkload) put(clientID, node int, host *quicraft.Host, key, value string) error {
	rec := w.recorder.begin(clientID, kvInput{Op: "put", Key: key, Value: value})
	w.track(node, rec)
	ctx, cancel := context.WithTimeout(w.ctx, proposeTimeout)
	//quicraft:direct-propose the chosen node on purpose: the case sends each
	// attempt to a given replica and records it, so a helper that re-resolved
	// the leader would bypass the replicas the faults affect
	result, err := host.SyncPropose(ctx, w.shardID, encodeKVPut(key, value))
	cancel()
	if err != nil {
		w.recorder.indeterminate(rec, err)
		return err
	}
	if want := uint64(len(value)); result.Value != want {
		w.recorder.violation("put(%s,%q) on node[%d] reported success but the state machine returned Value=%d, want %d",
			key, value, node, result.Value, want)
		w.recorder.indeterminate(rec, nil)
		return errFaultResult
	}
	w.recorder.finish(rec, kvOutput{Value: value, Ok: true})
	return nil
}

// get reads key through node, from that node's own state machine once it has
// applied the read index, and records the attempt.
func (w *faultWorkload) get(clientID, node int, host *quicraft.Host, key string) error {
	rec := w.recorder.begin(clientID, kvInput{Op: "get", Key: key})
	w.track(node, rec)
	ctx, cancel := context.WithTimeout(w.ctx, faultReadTimeout)
	//quicraft:direct-read the chosen node on purpose: the read must be served
	// by the replica the case targets, so a transparent re-resolve would erase
	// what it checks
	result, err := host.SyncRead(ctx, w.shardID, encodeKVGet(key))
	cancel()
	return w.finishGet(rec, node, key, result, err)
}

// probeGet is get in the three public steps SyncRead is made of, because only
// ReadIndex hands out the request key the replica's records name. It returns
// that key, zero when ReadIndex itself failed.
func (w *faultWorkload) probeGet(clientID, node int, host *quicraft.Host, key string) (uint64, error) {
	rec := w.recorder.begin(clientID, kvInput{Op: "get", Key: key})
	w.track(node, rec)
	ctx, cancel := context.WithTimeout(w.ctx, faultReadTimeout)
	defer cancel()
	//quicraft:direct-read the chosen node on purpose: the read must be served
	// by the replica the case targets, so a transparent re-resolve would erase
	// what it checks
	rs, err := host.ReadIndex(ctx, w.shardID)
	if err != nil {
		return 0, w.finishGet(rec, node, key, nil, err)
	}
	requestKey := rs.Key()
	_, err = rs.Wait(ctx)
	rs.Release()
	var result any
	if err == nil {
		//quicraft:direct-read the Lookup half of SyncRead, on the host that confirmed the read index
		result, err = host.StaleRead(ctx, w.shardID, encodeKVGet(key))
	}
	return requestKey, w.finishGet(rec, node, key, result, err)
}

// finishGet records the outcome of the read rec of key on node.
func (w *faultWorkload) finishGet(rec *opRecord, node int, key string, result any, err error) error {
	if err != nil {
		w.recorder.indeterminate(rec, err)
		return err
	}
	val := ""
	if result != nil {
		v, ok := result.(string)
		if !ok {
			w.recorder.violation("get(%s) on node[%d] returned %T, want string", key, node, result)
			w.recorder.indeterminate(rec, nil)
			return errFaultResult
		}
		val = v
	}
	w.recorder.finish(rec, kvOutput{Value: val})
	return nil
}

// phase opens the recorder window of a fault and returns the function that
// closes it. Call phase once the fault's cut is installed, so the window
// opens on a network that is already cut, and the returned function when
// healing starts. stop fails the case unless
// serving completed faultWindowServed operations within the window and, when
// cut is set, an operation was sent to a node of cut within it.
func (w *faultWorkload) phase(name string, serving, cut []int) func() {
	begin := w.recorder.mark()
	w.t.Logf("phase %q begins", name)
	return func() {
		end := w.recorder.mark()
		w.mu.Lock()
		w.phases = append(w.phases, faultPhase{name: name, begin: begin, end: end, serving: serving, cut: cut})
		w.mu.Unlock()
	}
}

// transferPhase opens the window of a leadership transfer to node target and
// returns the function to call once the new leader reports. A correct,
// prompt handoff completes few operations while it runs, so the window is
// judged on both sides of the handoff: stop fails the case unless an
// operation overlapped the transfer and faultWindowServed operations called
// after the new leader reported completed within transferServeWindow.
func (w *faultWorkload) transferPhase(target int) func() {
	name := fmt.Sprintf("transfer leadership to node[%d]", target)
	begin := w.recorder.mark()
	w.t.Logf("phase %q begins", name)
	return func() {
		end := w.recorder.mark()
		sleepFor(transferServeWindow)
		settle := w.recorder.mark()
		w.mu.Lock()
		w.phases = append(w.phases, faultPhase{name: name, begin: begin, end: end, settle: settle})
		w.mu.Unlock()
	}
}

// readBack reads from node idx every key the cluster acknowledged a put for,
// the recorded warmup puts included, each read recorded in the history under a client id
// no worker uses, so the checker validates the state that node holds. Each
// key must be served once with success; a read that fails or times out is
// retried against the same node up to readBackAttempts times, after which the
// case fails naming the key and the node.
func (w *faultWorkload) readBack(idx int) {
	w.t.Helper()
	c := w.cluster
	c.hostsMu.RLock()
	host := c.hosts[idx]
	c.hostsMu.RUnlock()
	clientID := int(w.readers.Add(1))
	keys := w.ackedKeys()
	for _, key := range keys {
		var err error
		for attempt := 1; attempt <= readBackAttempts; attempt++ {
			if err = w.get(clientID, idx, host, key); err == nil {
				break
			}
			w.t.Logf("node[%d] read-back of %s attempt %d of %d failed: %v", idx, key, attempt, readBackAttempts, err)
		}
		if err != nil {
			w.t.Fatalf("node[%d] did not serve a read of %s in %d attempts: %v", idx, key, readBackAttempts, err)
		}
	}
	w.t.Logf("node[%d] served a read-back of each of %d acknowledged keys", idx, len(keys))
}

// readBackAttempts bounds the reads readBack sends one node for one key
// before the case fails: a read that times out or fails is retried against
// the same node, since the node under test must serve it.
const readBackAttempts = 5

// ackedKeys returns, sorted, every key the recorder holds an acknowledged put
// for, the warmup keys among them: the cases record their warmup.
func (w *faultWorkload) ackedKeys() []string {
	seen := make(map[string]struct{})
	w.recorder.mu.Lock()
	for _, op := range w.recorder.ops {
		if op.determinate && op.input.Op == "put" {
			seen[op.input.Key] = struct{}{}
		}
	}
	w.recorder.mu.Unlock()
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// awaitFaultsEnd keeps the faults and the clients running until minRun less
// faultObserveWindow has passed since the clients started, the end of the
// fault window. With link faults, whose jitter reorders messages, it then
// fails the case (requireInversions; inversions as there) unless a receiver
// among replicas 1..replicas got a message out of send order at some point
// of that whole window: it reads the counts after the wait and before stop
// heals the faults. A case without link faults is not judged on reordering.
func (w *faultWorkload) awaitFaultsEnd(t inversionReporter, minRun time.Duration, links linkFaultKind, replicas uint64, inversions func(from, to uint64) uint64) {
	t.Helper()
	if rest := minRun - faultObserveWindow - time.Since(w.start); rest > 0 {
		sleepFor(rest)
	}
	if links != noLinkFaults {
		requireInversions(t, replicas, inversions)
	}
}

// stop keeps the faults and the clients running until minRun less
// faultObserveWindow has passed since the clients started and, with link
// faults, requires a reordering among replicas 1..replicas within that window
// (awaitFaultsEnd), then reads the
// fault counters (requireInjected; links as there), clears every fault
// plan and partition and lets the delayed copies drain, and only then opens
// the observation window: faultObserveWindow of a healed network, which must
// see no fault decided and must acknowledge both writes and reads. It then
// halts the clients and fails the case unless every phase's window, and
// with link faults the window of the link faults from the start of the clients
// to the heal, holds faultWindowServed operations completed by its serving
// side and an attempt at its cut side.
func (w *faultWorkload) stop(minRun time.Duration, links linkFaultKind, replicas uint64) {
	w.t.Helper()
	w.awaitFaultsEnd(w.t, minRun, links, replicas, netfault.Inversions)
	requireInjected(w.t, links)
	if links != noLinkFaults {
		// The link faults stood on every link from the start of the
		// clients; their window closes as the heal starts.
		end := w.recorder.mark()
		w.mu.Lock()
		w.phases = append(w.phases, faultPhase{name: "link faults on every link", begin: w.begin, end: end})
		w.mu.Unlock()
	}
	netfault.Heal()
	if got := netfault.BlockedCount(); got != 0 {
		w.t.Fatalf("netfault.BlockedCount() = %d after Heal: a fault plan survived", got)
	}
	// The window opens only once every copy decided under a fault plan is
	// released: written to its stream or discarded. A written copy may still
	// arrive at the peer shortly afterwards, so no check of the window may
	// rest on its absence.
	waitForCondition(w.t, 30*time.Second, "every held copy is written or discarded", func() bool {
		return netfault.Pending() == 0
	})
	holds := netfault.Holds()
	observed := w.recorder.mark()
	sleepFor(faultObserveWindow)
	// The window closes at a recorder mark taken while the clients still
	// run: only an operation that began after observed and returned by
	// closed counts as served within it.
	closed := w.recorder.mark()
	if got := netfault.Holds(); got != holds || netfault.Pending() != 0 {
		w.t.Errorf("netfault held %d copies during the observation window (%d pending)", got-holds, netfault.Pending())
	}
	if c := netfault.Injected(); c != (netfault.Counters{}) {
		w.t.Errorf("netfault applied faults during the observation window: %+v", c)
	}
	w.halt()
	w.t.Logf("clients ran %v", time.Since(w.start))

	// The windows are counted in the history the checker keeps.
	pruned, _, _ := pruneHistory(w.recorder.events())
	kept := make(map[int]bool, len(pruned))
	for _, ev := range pruned {
		kept[ev.Id] = true
	}
	w.mu.Lock()
	phases := w.phases
	w.mu.Unlock()
	for _, p := range phases {
		served, attempts := w.window(p, kept)
		w.t.Logf("phase %q: %d operations completed by nodes %v, %d attempts at the cut %v", p.name, served, p.serving, attempts, p.cut)
		if served < faultWindowServed {
			w.t.Errorf("phase %q: the serving side completed %d operations within the window, want at least %d", p.name, served, faultWindowServed)
		}
		if p.cut != nil && attempts == 0 {
			w.t.Errorf("phase %q: no operation was sent to the cut nodes %v within the window", p.name, p.cut)
		}
		if p.settle != 0 && attempts == 0 {
			w.t.Errorf("phase %q: no operation overlapped the transfer", p.name)
		}
	}
	writes, reads := servedWithin(w.recorder, observed, closed)
	w.t.Logf("acknowledged within the observation window after the faults were cleared: writes=%d reads=%d", writes, reads)
	if writes == 0 || reads == 0 {
		w.t.Errorf("the observation window after the faults were cleared acknowledged writes=%d reads=%d, want both above 0", writes, reads)
	}
}

// window counts, for the window of p, the operations sent to p.serving (any
// node when nil) that were called after p.begin, completed by p.end and kept
// in the pruned history, and apart from them the attempts sent to p.cut that
// overlap the window (called by p.end and not returned by p.begin, so one
// already in flight when the cut began counts), whatever their outcome. For a handoff phase
// (p.settle set) the attempts are the operations that overlap the transfer and
// served those called after p.end and completed by p.settle. Call it only
// after the clients stopped.
func (w *faultWorkload) window(p faultPhase, kept map[int]bool) (served, attempts int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.recorder.mu.Lock()
	defer w.recorder.mu.Unlock()
	for _, op := range w.ops {
		if p.settle != 0 {
			if op.rec.callSeq <= p.end && (op.rec.endSeq == 0 || op.rec.endSeq > p.begin) {
				attempts++
			}
			if op.rec.callSeq > p.end && op.rec.determinate && op.rec.endSeq != 0 && op.rec.endSeq <= p.settle && kept[op.rec.id] {
				served++
			}
			continue
		}
		if p.cut != nil && containsNode(p.cut, op.node) {
			// An attempt overlaps the window: one already in flight when
			// the cut began counts as much as one called within it.
			if op.rec.callSeq <= p.end && (op.rec.endSeq == 0 || op.rec.endSeq > p.begin) {
				attempts++
			}
			continue
		}
		if op.rec.callSeq <= p.begin || op.rec.callSeq > p.end {
			continue
		}
		if !op.rec.determinate || op.rec.endSeq == 0 || op.rec.endSeq > p.end || !kept[op.rec.id] {
			continue
		}
		if p.serving == nil || containsNode(p.serving, op.node) {
			served++
		}
	}
	return served, attempts
}

// servedWithin counts the writes and reads called after begin that returned
// a determinate result by end. It lives beside its only caller,
// faultWorkload.window, so both carry the quicraft_netfault build tag.
func servedWithin(r *opRecorder, begin, end int64) (writes, reads int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, op := range r.ops {
		if op.callSeq <= begin || !op.determinate || op.endSeq == 0 || op.endSeq > end {
			continue
		}
		if op.input.Op == "get" {
			reads++
		} else {
			writes++
		}
	}
	return writes, reads
}

// containsNode reports whether idx is in nodes.
func containsNode(nodes []int, idx int) bool {
	for _, n := range nodes {
		if n == idx {
			return true
		}
	}
	return false
}

// otherNodes returns the nodes below n that are not in cut.
func otherNodes(n int, cut []int) []int {
	var out []int
	for i := range n {
		if !containsNode(cut, i) {
			out = append(out, i)
		}
	}
	return out
}

// replicas maps node indices to replica IDs.
func replicas(nodes []int) []uint64 {
	out := make([]uint64, len(nodes))
	for i, n := range nodes {
		out[i] = uint64(n + 1)
	}
	return out
}

// cutDrops returns the messages the partition dropped on the edges between
// cut and rest, both directions, over the life of the process. Random loss
// and drops on any other edge are not in it, so the rise across a cut window
// is the cut's own evidence.
func cutDrops(cut, rest []int) uint64 {
	var n uint64
	for _, a := range replicas(cut) {
		for _, b := range replicas(rest) {
			n += netfault.CutDropped(a, b) + netfault.CutDropped(b, a)
		}
	}
	return n
}

// requireCut fails unless the injector drops every message between cut and
// rest in both directions. Unlike requireInstalled, link plans installed for
// the whole run cannot satisfy it.
func requireCut(t *testing.T, shardID uint64, cut, rest []int) {
	t.Helper()
	for _, a := range replicas(cut) {
		for _, b := range replicas(rest) {
			if !netfault.Drop(shardID, a, b) || !netfault.Drop(shardID, b, a) {
				t.Fatalf("the cut between replica %d and replica %d is not installed", a, b)
			}
		}
	}
}

// requireApplied reads node idx's last applied index, retrying for up to
// faultReadTimeout, and fails the case without a successful read: an error
// from ShardInfo is not an applied index of zero.
func requireApplied(t *testing.T, c *testCluster, idx int, shardID uint64) uint64 {
	t.Helper()
	deadline := time.Now().Add(faultReadTimeout)
	for {
		applied, err := readShardApplied(c, idx, shardID)
		if err == nil {
			return applied
		}
		if time.Now().After(deadline) {
			t.Fatalf("node[%d]: no successful ShardInfo read within %v: %v", idx, faultReadTimeout, err)
		}
		sleepFor(50 * time.Millisecond)
	}
}

// errCutWriteApplied is the verdict of cutEvidence that a node of cut applied
// the write made after the cut.
var errCutWriteApplied = errors.New("the cut held nothing back")

// holdCut requires the cut between cut and rest to be installed (requireCut),
// keeps it in place at least hold and fails unless cutEvidence shows that it
// held.
func holdCut(t *testing.T, c *testCluster, shardID uint64, cut, rest []int, hold time.Duration) {
	t.Helper()
	requireCut(t, shardID, cut, rest)
	if err := cutEvidence(t, c, shardID, cut, rest, hold); err != nil {
		t.Fatal(err)
	}
}

// cutEvidence waits at least hold and until rest, which holds a quorum, has
// applied cutMargin entries past everything applied anywhere when it was
// called; it then waits cutCatchUp and returns an error if a node of cut has
// applied a write the quorum side acknowledged after the cut
// (ackPostCutWrite; the error is errCutWriteApplied) or the entry rest had
// reached, or if the injector dropped nothing meanwhile. That attributes the
// drops to the cut: loss on the links alone does not keep a replica cutMargin
// entries behind. A read or a wait that fails (requireLocalValue,
// requireApplied) ends the test. Every node of cut must run the data state
// machine: a witness has none to read the write from. It does not check that
// a cut is installed; that is holdCut's part.
func cutEvidence(t *testing.T, c *testCluster, shardID uint64, cut, rest []int, hold time.Duration) error {
	t.Helper()
	start := time.Now()
	dropped := cutDrops(cut, rest)
	var base uint64
	for _, i := range append(append([]int(nil), cut...), rest...) {
		base = max(base, requireApplied(t, c, i, shardID))
	}
	// The evidence that the cut side missed entries committed after the cut
	// is a write proposed only once the cut stood and acknowledged by the
	// quorum side: a backlog committed before the cut cannot stand in for it.
	key, value := ackPostCutWrite(t, c, shardID, rest)
	var reached uint64
	waitForCondition(t, 60*time.Second, "the side with a quorum commits past the cut", func() bool {
		for _, i := range rest {
			if a := shardApplied(c, i, shardID); a > base+cutMargin {
				reached = a
				return true
			}
		}
		return false
	})
	sleepFor(max(cutCatchUp, hold-time.Since(start)))
	for _, i := range cut {
		if got := requireLocalValue(t, c, i, shardID, key); got == value {
			return fmt.Errorf("node[%d] applied %s=%q, written and acknowledged after the cut went in: %w", i, key, value, errCutWriteApplied)
		}
		a := requireApplied(t, c, i, shardID)
		if a >= reached {
			return fmt.Errorf("node[%d] applied %d, at or past %d which was committed behind the cut (applied %d when it went in): the cut dropped nothing",
				i, a, reached, base)
		}
	}
	if got := cutDrops(cut, rest); got == dropped {
		return errors.New("the cut dropped no message on its own edges while it stood")
	}
	t.Logf("cut %v | %v held %v: quorum side reached %d from %d and acknowledged %s, which the cut side did not apply",
		replicas(cut), replicas(rest), time.Since(start), reached, base, key)
	return nil
}

// cutWriteSerial numbers the writes ackPostCutWrite makes, so each cut has a
// key of its own.
var cutWriteSerial atomic.Uint64

// ackPostCutWrite writes a fresh key through the nodes of rest, retrying
// until one acknowledges it, and waits until a node of rest serves it from
// its own state machine. Call it only once the cut is installed: the write is
// then proposed, and so committed, after the cut, and a node of cut that
// holds the value received an entry the cut should have held back. The key
// is outside the workload's key space and the write is not recorded.
func ackPostCutWrite(t *testing.T, c *testCluster, shardID uint64, rest []int) (key, value string) {
	t.Helper()
	n := cutWriteSerial.Add(1)
	key = fmt.Sprintf("cut-evidence-%d", n)
	value = fmt.Sprintf("written-after-cut-%d", n)
	waitForCondition(t, 60*time.Second, "a write acknowledged by the quorum side after the cut", func() bool {
		for _, i := range rest {
			c.hostsMu.RLock()
			h := c.hosts[i]
			c.hostsMu.RUnlock()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			//quicraft:direct-propose through the quorum side on purpose: a
			// helper that re-resolved the leader could reach the cut side
			result, err := h.SyncPropose(ctx, shardID, encodeKVPut(key, value))
			cancel()
			if err == nil && result.Value == uint64(len(value)) {
				return true
			}
		}
		return false
	})
	waitForCondition(t, 30*time.Second, "the quorum side serves the write made after the cut", func() bool {
		for _, i := range rest {
			if v, err := localValue(c, i, shardID, key); err == nil && v == value {
				return true
			}
		}
		return false
	})
	return key, value
}

// localValue reads key from node idx's own state machine (StaleRead), with
// no quorum: "" when the node has not applied a write of it.
func localValue(c *testCluster, idx int, shardID uint64, key string) (string, error) {
	c.hostsMu.RLock()
	h := c.hosts[idx]
	c.hostsMu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), faultReadTimeout)
	defer cancel()
	result, err := h.StaleRead(ctx, shardID, encodeKVGet(key))
	if err != nil {
		return "", err
	}
	if result == nil {
		return "", nil
	}
	v, ok := result.(string)
	if !ok {
		return "", fmt.Errorf("StaleRead(%s) returned %T, want string", key, result)
	}
	return v, nil
}

// requireLocalValue is localValue retried for up to faultReadTimeout; it
// fails the case without a successful read, so a node that cannot be read
// does not pass for one that missed the write.
func requireLocalValue(t *testing.T, c *testCluster, idx int, shardID uint64, key string) string {
	t.Helper()
	deadline := time.Now().Add(faultReadTimeout)
	for {
		v, err := localValue(c, idx, shardID, key)
		if err == nil {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("node[%d]: no successful StaleRead of %s within %v: %v", idx, key, faultReadTimeout, err)
		}
		sleepFor(50 * time.Millisecond)
	}
}

// pickFollower waits for a leader and returns a live non-leader node below n,
// chosen by draw, a value the case drew from its seed before observing the
// cluster, so the number of draws does not depend on what it observed.
// waitForJoin waits until the node added at idx runs the shard and has
// applied cutMargin entries committed after it joined: the window of the
// change spans operations the new membership committed, not only the
// configuration change itself.
func waitForJoin(t *testing.T, c *testCluster, shardID uint64, idx int) {
	t.Helper()
	waitForCondition(t, failoverTimeout, "new node joins", func() bool {
		c.hostsMu.RLock()
		h := c.hosts[idx]
		c.hostsMu.RUnlock()
		_, err := h.ShardInfo(shardID)
		return err == nil
	})
	commitsPast(t, c, shardID, func() int { return idx })
}

// commitsPast waits until the node at returns has applied cutMargin
// entries past the highest index any live node had applied when it was
// called. The membership phases end with it so their windows hold the
// operations the changed membership served.
func commitsPast(t *testing.T, c *testCluster, shardID uint64, at func() int) {
	t.Helper()
	c.hostsMu.RLock()
	n := len(c.hosts)
	c.hostsMu.RUnlock()
	var base uint64
	for i := range n {
		if !c.stopped[i].Load() {
			base = max(base, shardApplied(c, i, shardID))
		}
	}
	waitForCondition(t, 60*time.Second, "the changed membership commits past the change", func() bool {
		i := at()
		return i >= 0 && shardApplied(c, i, shardID) > base+cutMargin
	})
}

func pickFollower(t *testing.T, c *testCluster, shardID uint64, n int, draw int) int {
	t.Helper()
	c.waitForClusterLeader(shardID, failoverTimeout)
	followers := liveFollowers(c, shardID, n)
	if len(followers) == 0 {
		t.Fatalf("no live follower among nodes 0..%d", n-1)
	}
	return followers[draw%len(followers)]
}

// staleReadKey is the key the stale-read probe rewrites and reads back.
const staleReadKey = "key-0"

// staleReadProbe runs from the moment a cut isolates the old leader, which
// led oldTerm. Once a majority node leads a later term it writes a fresh
// value of staleReadKey through the majority side, retrying until a write is
// acknowledged, and then reads the key from the old leader, still cut off,
// for as long as the old leader reports that it leads oldTerm, and once more
// after. Every read is called after the write returned, so the checker orders
// it after that commit: an old leader that served a read from its own state
// (a lease it still trusted, a read index it confirmed alone) returns the
// value the write replaced and fails the case. A refused or timed-out read is
// the correct outcome and still counts as called.
//
// It returns the recorder mark taken as the write returned and the reads:
// whileLeader+1 of them, unless a stale read or a held lease ended the probe
// early. whileLeader is the number of reads sent while the old leader still
// reported that it led. That is no evidence that its lease was tested: it can
// step down, or refuse the read for another reason, before the lease check.
// refusals is the evidence: the number of reads for which decisions has the
// old leader's Raft refusing the lease. A read it served from its lease is an
// error whatever value it returned: a later term's write was acknowledged
// before the read was called, so no lease of oldTerm may still be valid.
func (w *faultWorkload) staleReadProbe(phase, oldLeader int, oldTerm uint64, majority []int, decisions *leaseDecisions) (written int64, reads []*opRecord, whileLeader, refusals int) {
	w.t.Helper()
	c := w.cluster
	clientID := int(w.readers.Add(1))
	newLeader := -1
	var newTerm uint64
	waitForCondition(w.t, failoverTimeout, "a majority node leads a term past the old leader's", func() bool {
		for _, i := range majority {
			if v, ok := viewOf(c, i, w.shardID); ok && v.isLeader && v.term > oldTerm {
				newLeader, newTerm = i, v.term
				return true
			}
		}
		return false
	})
	attempt := 0
	var value string
	waitForCondition(w.t, failoverTimeout, "the majority side acknowledges a write of "+staleReadKey, func() bool {
		node := newLeader
		if attempt > 0 {
			node = majority[attempt%len(majority)]
		}
		c.hostsMu.RLock()
		host := c.hosts[node]
		c.hostsMu.RUnlock()
		// clientID is new for every probe, so a repeat of the phase writes a
		// value no earlier probe wrote.
		value = fmt.Sprintf("probe-%d-%d-%d", phase, clientID, attempt)
		attempt++
		return w.put(clientID, node, host, staleReadKey, value) == nil
	})
	written = w.recorder.mark()
	c.hostsMu.RLock()
	host := c.hosts[oldLeader]
	c.hostsMu.RUnlock()
	// Read the old leader for as long as it reports that it leads oldTerm,
	// and once more after: the loop ends after the first read sent once the
	// old leader no longer reports that it leads, so the reads number one
	// more than whileLeader. Every read is called after the write returned.
	deadline := time.Now().Add(failoverTimeout)
	for {
		v, ok := viewOf(c, oldLeader, w.shardID)
		leading := ok && v.isLeader && v.term == oldTerm
		if leading && time.Now().After(deadline) {
			w.t.Fatalf("phase %d: node[%d], cut off, still reports that it leads term %d %v after a write in term %d",
				phase, oldLeader, oldTerm, failoverTimeout, newTerm)
		}
		if leading {
			whileLeader++
		}
		requestKey, err := w.probeGet(clientID, oldLeader, host, staleReadKey)
		read := w.lastGet(oldLeader, clientID)
		if read == nil {
			w.t.Fatalf("the stale-read probe's read on node[%d] was not recorded", oldLeader)
		}
		reads = append(reads, read)
		replica := uint64(oldLeader + 1)
		decision := decisions.decision(replica, requestKey)
		refusals += leaseRefusals(w.t, replica, requestKey, decision, leading)
		if decision == leaseDecisionHeld {
			w.t.Errorf("phase %d: replica %d, cut off, held a valid lease of term %d for read %d, called after a write in term %d was acknowledged",
				phase, replica, oldTerm, requestKey, newTerm)
		}
		switch {
		case err != nil:
		case read.output.Value != value:
			// One stale read fails the case; the checker sees it too.
			w.t.Errorf("phase %d: node[%d], cut off (leading=%v), served a stale read of %s: %q, after the majority acknowledged %q",
				phase, oldLeader, leading, staleReadKey, read.output.Value, value)
			return written, reads, whileLeader, refusals
		default:
			w.t.Logf("phase %d: node[%d], cut off (leading=%v), served %s=%q", phase, oldLeader, leading, staleReadKey, value)
		}
		if decision == leaseDecisionHeld {
			return written, reads, whileLeader, refusals
		}
		if !leading {
			break
		}
	}
	w.t.Logf("phase %d: node[%d] led term %d; node[%d] led term %d and wrote %s=%q; %d reads on the old leader, %d sent while it reported that it led, %d refused by its lease check",
		phase, oldLeader, oldTerm, newLeader, newTerm, staleReadKey, value, len(reads), whileLeader, refusals)
	return written, reads, whileLeader, refusals
}

// lastGet returns the record of the latest get clientID sent to node, or nil.
func (w *faultWorkload) lastGet(node, clientID int) *opRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	for i := len(w.ops) - 1; i >= 0; i-- {
		if op := w.ops[i]; op.node == node && op.rec.clientID == clientID && op.rec.input.Op == "get" {
			return op.rec
		}
	}
	return nil
}

// TestFaults_Partitions cuts live replicas off under load: an isolated
// leader that keeps believing it leads, a minority/majority split and an
// asymmetric cut, each run once in an order the seed chooses and a fourth
// phase drawn from them. It runs with ReadIndex reads and with LeaseRead on;
// every cut outlasts any lease. From the moment the leader is cut off, the
// case waits for a new leader, rewrites a key through the majority and reads
// it from the old leader until that one steps down, and once more after (see
// staleReadProbe). With LeaseRead on, the isolated-leader phase repeats, a
// bounded number of times, until the old leader's Raft has refused the lease
// for a probe read; a run in which it never did is skipped, as it did not test
// the lease. That the old leader still reported that it led when a read was
// sent does not count: the read may never have reached the lease check.
func TestFaults_Partitions(t *testing.T) {
	t.Run("ReadIndex", func(t *testing.T) { runPartitions(t, false) })
	t.Run("LeaseRead", func(t *testing.T) { runPartitions(t, true) })
}

// runPartitions is TestFaults_Partitions with LeaseRead set as given.
func runPartitions(t *testing.T, leaseRead bool) {
	const (
		numNodes   = 5
		numClients = 6
		numKeys    = 12
		shardID    = 1
		testDur    = 24 * time.Second
		phases     = 4
	)
	rng := startFaults(t)

	// Every phase's choices are drawn here, before the cluster is observed,
	// so each phase takes the same draws whatever it observes and a replay
	// runs the same phases. The leader a phase cuts is the live one; its
	// replica is logged.
	plan := partitionPlan(rng, phases, numNodes)
	for p := range plan {
		t.Logf("phase %d plan: %+v", p, plan[p])
	}

	decisions := installLeaseDecisions(t)
	cluster := newTestCluster(t, numNodes)
	t.Cleanup(cluster.close)
	cluster.startShardWithConfig(shardID, func(sid, rid uint64) config.Config {
		c := config.Config{ShardID: sid, ReplicaID: rid, LeaseRead: leaseRead}
		c.SetDefaults()
		return c
	})
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	recorder := &opRecorder{}
	warmupRecorded(t, cluster, shardID, recorder)

	w := startFaultWorkload(t, cluster, shardID, numClients, numKeys, recorder)

	// isolateLeader cuts the live leader off for at least ph.hold, runs the
	// stale-read probe against it and rejoins it. It returns the number of
	// probe reads for which the old leader's lease check found no valid lease.
	isolateLeader := func(p, attempt int, ph partitionPhase) int {
		leader := cluster.waitForClusterLeader(shardID, failoverTimeout)
		rest := otherNodes(numNodes, []int{leader})
		r := uint64(leader + 1)
		lv, ok := viewOf(cluster, leader, shardID)
		if !ok || !lv.isLeader {
			t.Fatalf("phase %d: node[%d] did not report that it leads before the cut", p, leader)
		}
		t.Logf("phase %d (attempt %d): isolate leader replica %d (term %d) for at least %v (LeaseRead=%v)",
			p, attempt, r, lv.term, ph.hold, leaseRead)
		netfault.Isolate(r)
		cutAt := time.Now()
		requireInstalled(t)
		end := w.phase(fmt.Sprintf("%d.%d: isolate leader replica %d", p, attempt, r), rest, []int{leader})
		written, reads, whileLeader, refusals := w.staleReadProbe(p, leader, lv.term, rest, decisions)
		for _, read := range reads {
			if read.callSeq <= written {
				t.Fatalf("phase %d: a read on the old leader was called at %d, not after the write returned at %d",
					p, read.callSeq, written)
			}
		}
		if !t.Failed() && len(reads) != whileLeader+1 {
			t.Fatalf("phase %d: the probe sent %d reads on the old leader, %d of them while it led: not one read after the step-down",
				p, len(reads), whileLeader)
		}
		holdCut(t, cluster, shardID, []int{leader}, rest, ph.hold-time.Since(cutAt))
		if held := time.Since(cutAt); held <= partitionLeaseCeiling {
			t.Fatalf("phase %d: the cut stood %v, not past the lease ceiling %v", p, held, partitionLeaseCeiling)
		}
		end()
		netfault.Rejoin(r)
		return refusals
	}

	// With LeaseRead on, a run tests the lease only if the old leader's Raft
	// refused it for a probe read; until it has, an isolated-leader phase is
	// repeated, up to leaseAttempts runs of each. With LeaseRead off the same
	// record says only that the read went to the quorum round.
	const leaseAttempts = 4
	probes, refusals, leaseRepeats := 0, 0, 0
	for p, ph := range plan {
		sleepFor(time.Second)
		switch ph.kind {
		case 0:
			for attempt := 0; ; attempt++ {
				probes++
				refusals += isolateLeader(p, attempt, ph)
				if !repeatLeasePhase(leaseRead, refusals, attempt, leaseAttempts) {
					break
				}
				leaseRepeats++
				t.Logf("phase %d: no probe read has been refused by the old leader's lease check yet; repeating the isolated-leader phase", p)
				cluster.waitForClusterLeader(shardID, failoverTimeout)
				sleepFor(time.Second)
			}
		case 1:
			cut, rest := ph.perm[:numNodes/2], ph.perm[numNodes/2:]
			minority, majority := replicas(cut), replicas(rest)
			t.Logf("phase %d: partition %v | %v for at least %v", p, minority, majority, ph.hold)
			netfault.Partition(minority, majority)
			requireInstalled(t)
			end := w.phase(fmt.Sprintf("%d: partition %v | %v", p, minority, majority), rest, cut)
			holdCut(t, cluster, shardID, cut, rest, ph.hold)
			end()
			for _, a := range minority {
				for _, b := range majority {
					netfault.HealLink(a, b)
					netfault.HealLink(b, a)
				}
			}
		default:
			leader := cluster.waitForClusterLeader(shardID, failoverTimeout)
			to := otherNodes(numNodes, []int{leader})[ph.to]
			from, toR := uint64(leader+1), uint64(to+1)
			t.Logf("phase %d: block link %d->%d for %v", p, from, toR, ph.hold)
			dropped := netfault.CutDropped(from, toR)
			netfault.BlockLink(from, toR)
			requireInstalled(t)
			end := w.phase(fmt.Sprintf("%d: block link %d->%d", p, from, toR), nil, []int{to})
			if !netfault.Drop(shardID, from, toR) {
				t.Fatalf("link %d->%d is not blocked", from, toR)
			}
			sleepFor(ph.hold)
			if netfault.CutDropped(from, toR) == dropped {
				t.Fatalf("netfault dropped no message on the blocked link %d->%d itself", from, toR)
			}
			end()
			netfault.HealLink(from, toR)
		}
		cluster.waitForClusterLeader(shardID, failoverTimeout)
	}
	if probes == 0 {
		t.Fatalf("no phase isolated the leader, so no read was sent to a cut-off leader")
	}
	if leaseRead {
		t.Logf("in %d isolated-leader probes the old leader's lease check refused %d reads; the phase was repeated %d times",
			probes, refusals, leaseRepeats)
	} else {
		t.Logf("in %d isolated-leader probes the old leader sent %d reads to the quorum round (LeaseRead off)", probes, refusals)
	}

	w.stop(testDur, noLinkFaults, numNodes)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/2))
	if leaseRead && refusals == 0 {
		t.Skipf("no probe read was refused by the old leader's lease check, in %d isolated-leader probes (%d repeats): this run did not test the lease",
			probes, leaseRepeats)
	}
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
	t.Cleanup(cluster.close)
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	recorder := &opRecorder{}
	warmupRecorded(t, cluster, shardID, recorder)

	faultEveryLink(t, rng, numNodes, 0.10, 0.10, 3*time.Millisecond, 15*time.Millisecond)

	w := startFaultWorkload(t, cluster, shardID, numClients, numKeys, recorder)
	// The plans stay on every link until the observation window; stop
	// requires the jitter to have reordered what a receiver got before it
	// clears them.
	w.stop(testDur, lossyLinks, numNodes)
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
	t.Cleanup(cluster.close)
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	recorder := &opRecorder{}
	warmupRecorded(t, cluster, shardID, recorder)

	// numNodes+1 covers the replica added below.
	faultEveryLink(t, rng, numNodes+1, 0.05, 0.05, 2*time.Millisecond, 10*time.Millisecond)
	addAfter := 2*time.Second + time.Duration(rng.Int64N(int64(2*time.Second)))
	removeAfter := time.Second + time.Duration(rng.Int64N(int64(2*time.Second)))
	removeDraw := rng.IntN(1 << 30)
	t.Logf("plan: add after %v, remove after %v, removal draw %d", addAfter, removeAfter, removeDraw)

	w := startFaultWorkload(t, cluster, shardID, numClients, numKeys, recorder)

	sleepFor(addAfter)
	end := w.phase("add a node", nil, nil)
	newIdx := cluster.addNode(shardID)
	t.Logf("added node[%d]", newIdx)
	waitForJoin(t, cluster, shardID, newIdx)
	end()

	sleepFor(removeAfter)
	removeIdx := pickFollower(t, cluster, shardID, numNodes, removeDraw)
	t.Logf("removing follower node[%d]", removeIdx)
	end = w.phase(fmt.Sprintf("remove node[%d]", removeIdx), nil, nil)
	cluster.removeNode(removeIdx, shardID)
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	commitsPast(t, cluster, shardID, func() int { return cluster.findLeader(shardID) })
	end()

	// stop requires the link jitter to have reordered what a receiver got,
	// as in TestFaults_LossDelayReorder; numNodes+1 counts the added node.
	w.stop(testDur, lossyLinks, numNodes+1)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur-4*time.Second))
}

// TestFaults_SnapshotRecovery isolates a live follower until the leader has
// compacted past it, rejoins it, and requires it to recover from a snapshot
// while the other links reorder and duplicate messages, then reads every key
// from it so the checker validates the state it restored.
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
	t.Cleanup(cluster.close)
	recoveries := startCountingShard(t, cluster, shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	recorder := &opRecorder{}
	warmupRecorded(t, cluster, shardID, recorder)

	faultEveryLink(t, rng, numNodes, 0, 0.05, 2*time.Millisecond, 8*time.Millisecond)
	isolateDraw := rng.IntN(1 << 30)
	t.Logf("plan: isolation draw %d", isolateDraw)

	w := startFaultWorkload(t, cluster, shardID, numClients, numKeys, recorder)

	sleepFor(time.Second)
	idx := pickFollower(t, cluster, shardID, numNodes, isolateDraw)
	isolateUntilSnapshot(t, w, shardID, idx, recoveries[idx])
	end := w.phase(fmt.Sprintf("read back node[%d]", idx), []int{idx}, nil)
	w.readBack(idx)
	end()

	// stop requires the other links' jitter to have reordered what a
	// receiver got.
	w.stop(testDur, losslessLinks, numNodes)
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
	t.Cleanup(cluster.close)
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	recorder := &opRecorder{}
	warmupRecorded(t, cluster, shardID, recorder)

	faultEveryLink(t, rng, numNodes, 0.03, 0.05, 2*time.Millisecond, 10*time.Millisecond)
	draws := make([]int, transfers)
	for i := range draws {
		draws[i] = rng.IntN(1 << 30)
	}
	t.Logf("plan: transfer draws %v", draws)

	w := startFaultWorkload(t, cluster, shardID, numClients, numKeys, recorder)

	for _, draw := range draws {
		sleepFor(2 * time.Second)
		target := pickFollower(t, cluster, shardID, numNodes, draw)
		end := w.transferPhase(target)
		transferLeadership(t, cluster, shardID, target)
		end()
	}

	// stop requires the link jitter to have reordered what a receiver got.
	w.stop(testDur, lossyLinks, numNodes)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/2))
}

// TestFaults_AllAtOnce runs every fault of this file in one history: link
// loss, delay, duplication and reordering throughout, a follower isolated
// into snapshot recovery and read back, a leadership transfer, a node added,
// a minority partitioned off and healed, and a follower removed. The clients
// run until faultObserveWindow after the removal.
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
	t.Cleanup(cluster.close)
	recoveries := startCountingShard(t, cluster, shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	startLeaderTermGuard(t, cluster, shardID)
	recorder := &opRecorder{}
	warmupRecorded(t, cluster, shardID, recorder)

	faultEveryLink(t, rng, numNodes+1, 0.03, 0.05, 2*time.Millisecond, 8*time.Millisecond)
	// Every choice is drawn before the cluster is observed.
	isolateDraw := rng.IntN(1 << 30)
	transferDraw := rng.IntN(1 << 30)
	perm := rng.Perm(numNodes)
	hold := 2*time.Second + time.Duration(rng.Int64N(int64(time.Second)))
	removeDraw := rng.IntN(1 << 30)
	t.Logf("plan: isolation draw %d, transfer draw %d, partition order %v held at least %v, removal draw %d",
		isolateDraw, transferDraw, perm, hold, removeDraw)

	w := startFaultWorkload(t, cluster, shardID, numClients, numKeys, recorder)

	// Snapshot recovery of a seeded follower, then its state read back.
	sleepFor(time.Second)
	isolated := pickFollower(t, cluster, shardID, numNodes, isolateDraw)
	isolateUntilSnapshot(t, w, shardID, isolated, recoveries[isolated])
	end := w.phase(fmt.Sprintf("read back node[%d]", isolated), []int{isolated}, nil)
	w.readBack(isolated)
	end()

	// Leadership transfer to a seeded follower.
	target := pickFollower(t, cluster, shardID, numNodes, transferDraw)
	end = w.transferPhase(target)
	transferLeadership(t, cluster, shardID, target)
	end()

	// Membership: add a node.
	end = w.phase("add a node", nil, nil)
	// The founders run the tagged snapshot format, so the joiner must too.
	newIdx, _ := addCountingNode(t, cluster, shardID)
	t.Logf("added node[%d]", newIdx)
	waitForJoin(t, cluster, shardID, newIdx)
	requireCountingReplica(t, cluster, shardID, newIdx)
	end()

	// A seeded minority of the founders partitioned off and healed. holdCut
	// requires the cut, not the link loss, to hold the minority back.
	cut := perm[:2]
	rest := append(otherNodes(numNodes, cut), newIdx)
	minority, majority := replicas(cut), replicas(rest)
	t.Logf("partition %v | %v for at least %v", minority, majority, hold)
	netfault.Partition(minority, majority)
	requireInstalled(t)
	end = w.phase(fmt.Sprintf("partition %v | %v", minority, majority), rest, cut)
	holdCut(t, cluster, shardID, cut, rest, hold)
	end()
	for _, a := range minority {
		for _, b := range majority {
			netfault.HealLink(a, b)
			netfault.HealLink(b, a)
		}
	}
	cluster.waitForClusterLeader(shardID, failoverTimeout)

	// Membership: remove a seeded founder follower.
	removeIdx := pickFollower(t, cluster, shardID, numNodes, removeDraw)
	t.Logf("removing follower node[%d]", removeIdx)
	end = w.phase(fmt.Sprintf("remove node[%d]", removeIdx), nil, nil)
	cluster.removeNode(removeIdx, shardID)
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	commitsPast(t, cluster, shardID, func() int { return cluster.findLeader(shardID) })
	end()

	// stop requires the link jitter to have reordered what a receiver got,
	// as in TestFaults_LossDelayReorder; numNodes+1 counts the added node.
	w.stop(testDur, lossyLinks, numNodes+1)
	checkLinearizability(t, recorder, faultFloor(numClients, testDur/4))
}

// TestFaults_RecoveryCounter_OldSnapshotIsNotEvidence checks that the snapshot
// evidence isolateUntilSnapshot waits for needs a recovery that began after
// the mark AND installed a snapshot above the index the replica rejoined at:
// a recovery from an older snapshot does not satisfy it.
// TestFaults_RecoveryWindow_CountsCutAttemptInFlight checks that window counts
// as an attempt at the cut every operation sent to a cut node that overlaps
// the window, including one already in flight when the cut began, and none
// that ended before the window or was called after it. It starts no cluster,
// so NETFAULT_EVIDENCE_RUN runs it in the pull-request gate.
func TestFaults_RecoveryWindow_CountsCutAttemptInFlight(t *testing.T) {
	const cutNode, servingNode = 3, 1
	op := func(node int, id int, callSeq, endSeq int64) faultOp {
		return faultOp{node: node, rec: &opRecord{id: id, callSeq: callSeq, endSeq: endSeq, determinate: endSeq != 0}}
	}
	w := &faultWorkload{recorder: &opRecorder{}}
	w.ops = []faultOp{
		op(cutNode, 1, 5, 0),       // in flight at the cut, never returned: attempt
		op(cutNode, 2, 5, 12),      // in flight at the cut, returned within it: attempt
		op(cutNode, 3, 5, 8),       // returned before the cut: not an attempt
		op(cutNode, 4, 15, 0),      // called within the window: attempt
		op(cutNode, 5, 25, 30),     // called after the window: not an attempt
		op(servingNode, 6, 12, 18), // served within the window
	}
	p := faultPhase{name: "cut", begin: 10, end: 20, serving: []int{servingNode}, cut: []int{cutNode}}
	kept := map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true, 6: true}
	served, attempts := w.window(p, kept)
	if served != 1 || attempts != 3 {
		t.Errorf("window = served %d, attempts %d; want served 1, attempts 3", served, attempts)
	}
}

// failRecorder is an inversionReporter that records a failure.
type failRecorder struct {
	failed bool
	msgs   []string
}

func (r *failRecorder) Helper()             {}
func (r *failRecorder) Logf(string, ...any) {}
func (r *failRecorder) Errorf(f string, a ...any) {
	r.failed = true
	r.msgs = append(r.msgs, fmt.Sprintf(f, a...))
}

// TestFaults_Inversions_JudgedOverTheWholeFaultWindow checks that a case with
// link faults is judged on reordering over its whole fault window: a link that
// reorders only late in the window passes, a window with no reordering fails,
// and a case without link faults is not judged. It starts no cluster.
func TestFaults_Inversions_JudgedOverTheWholeFaultWindow(t *testing.T) {
	const late = 100 * time.Millisecond
	const replicas = 3
	minRun := faultObserveWindow + late

	w := &faultWorkload{start: time.Now()}
	var lateReorder failRecorder
	w.awaitFaultsEnd(&lateReorder, minRun, lossyLinks, replicas, func(from, to uint64) uint64 {
		if from == 2 && to == 3 && time.Since(w.start) >= late {
			return 1
		}
		return 0
	})
	if lateReorder.failed {
		t.Errorf("a reordering late in the fault window was not counted: %v", lateReorder.msgs)
	}

	none := func(from, to uint64) uint64 { return 0 }
	w = &faultWorkload{start: time.Now()}
	var noReorder failRecorder
	w.awaitFaultsEnd(&noReorder, minRun, losslessLinks, replicas, none)
	if !noReorder.failed {
		t.Error("a fault window with link faults and no reordering passed")
	}

	w = &faultWorkload{start: time.Now()}
	var partitionsOnly failRecorder
	w.awaitFaultsEnd(&partitionsOnly, minRun, noLinkFaults, replicas, none)
	if partitionsOnly.failed {
		t.Errorf("a case without link faults was judged on reordering: %v", partitionsOnly.msgs)
	}
}

func TestFaults_RecoveryCounter_OldSnapshotIsNotEvidence(t *testing.T) {
	const self, peer, serialMark = 3, 1, 10
	var c recoveryCounter
	early := c.begin()
	c.succeeded(early, 500, serialMark+1, peer)
	before := c.mark()
	const atEnd = 100
	old := c.begin()
	c.succeeded(old, atEnd, serialMark+2, peer)
	if c.recoveredSince(before, atEnd, serialMark, self) {
		t.Fatal("a recovery from a snapshot at the rejoin index counted as a new transfer")
	}
	fresh := c.begin()
	c.succeeded(fresh, atEnd+1, serialMark+3, peer)
	if !c.recoveredSince(before, atEnd, serialMark, self) {
		t.Fatal("a recovery begun after the mark from a newer snapshot did not count")
	}
	if c.recoveredSince(fresh, atEnd, serialMark, self) {
		t.Fatal("a recovery begun before the mark counted")
	}
}

// TestFaults_PostCutWriteReachesAnUncutNode shows the evidence holdCut takes
// is not vacuous: with no cut, the write ackPostCutWrite makes through some
// nodes is applied and read back on the others, so a cut node that lacks it
// missed an entry rather than a read that can never see one.
func TestFaults_PostCutWriteReachesAnUncutNode(t *testing.T) {
	const shardID = 1
	cluster := newTestCluster(t, 3)
	t.Cleanup(cluster.close)
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	key, value := ackPostCutWrite(t, cluster, shardID, []int{0, 1})
	waitForCondition(t, 30*time.Second, "the node outside rest applies the write", func() bool {
		return requireLocalValue(t, cluster, 2, shardID, key) == value
	})
	if got := requireLocalValue(t, cluster, 2, shardID, "cut-evidence-never-written"); got != "" {
		t.Fatalf("a key never written read back as %q, want empty", got)
	}
}

// TestFaults_HoldCut_WriteCheckFailsWithDeliveryOn shows that the write check
// of holdCut can fail: with every message delivered, the node taken for the
// cut side applies the write made after the cut, and cutEvidence says so.
func TestFaults_HoldCut_WriteCheckFailsWithDeliveryOn(t *testing.T) {
	const shardID = 1
	netfault.Heal()
	t.Cleanup(netfault.Heal)
	if n := netfault.BlockedCount(); n != 0 {
		t.Fatalf("%d faults are installed after Heal, want 0", n)
	}
	cluster := newTestCluster(t, 3)
	t.Cleanup(cluster.close)
	cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	// cutEvidence waits until the quorum side has applied more than cutMargin
	// further entries.
	startFaultWorkload(t, cluster, shardID, 6, 12, &opRecorder{})
	err := cutEvidence(t, cluster, shardID, []int{2}, []int{0, 1}, 3*time.Second)
	if !errors.Is(err, errCutWriteApplied) || !strings.Contains(err.Error(), "node[2]") {
		t.Fatalf("cutEvidence with every message delivered = %v, want node[2] and %q", err, errCutWriteApplied)
	}
}

// TestFaults_RecoveryCounter_EarlierStreamIsNotEvidence checks that a recovery begun
// after the mark from a newer snapshot still does not count when that
// snapshot was created before the serial mark, so a stream opened before the
// mark may have carried it (a snapshot received before the cut and recovered
// late), nor when the recovering replica created the snapshot itself.
func TestFaults_RecoveryCounter_EarlierStreamIsNotEvidence(t *testing.T) {
	const self, peer, atEnd, serialMark = 3, 1, 100, 10
	var c recoveryCounter
	before := c.mark()
	c.succeeded(c.begin(), atEnd+50, serialMark, peer)
	if c.recoveredSince(before, atEnd, serialMark, self) {
		t.Fatal("a recovery from a snapshot created before the serial mark counted")
	}
	c.succeeded(c.begin(), atEnd+50, serialMark+1, self)
	if c.recoveredSince(before, atEnd, serialMark, self) {
		t.Fatal("a recovery from a snapshot the replica created itself counted")
	}
	c.succeeded(c.begin(), atEnd+50, serialMark+2, peer)
	if !c.recoveredSince(before, atEnd, serialMark, self) {
		t.Fatal("a recovery from a peer's snapshot created after the serial mark did not count")
	}
}

// TestFaults_RecoveryCountingSM_SnapshotNamesItsCreator saves a snapshot on one
// replica's counting machine and recovers it on another's: the recovery must
// record the serial the save took, above a mark read before it, the creating
// replica, and the wrapped machine's index and data.
func TestFaults_RecoveryCountingSM_SnapshotNamesItsCreator(t *testing.T) {
	ctx := context.Background()
	src := &recoveryCountingSM{kvStateMachine: newKVStateMachine(1, 1), recoveries: new(recoveryCounter)}
	cmd := encodeKVCmd(opPut, "k", "v")
	if err := src.Update(ctx, []sm.Entry{{Index: 7, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	serialMark := snapshotSerial.Load()
	var buf bytes.Buffer
	if err := src.SaveSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	dst := &recoveryCountingSM{kvStateMachine: newKVStateMachine(1, 2), recoveries: new(recoveryCounter)}
	if err := dst.RecoverFromSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	ok := dst.recoveries.ok
	if len(ok) != 1 || ok[0].index != 7 || ok[0].serial <= serialMark || ok[0].creator != 1 {
		t.Fatalf("recorded %+v, want index 7, a serial above %d and creator 1", ok, serialMark)
	}
	if v, err := dst.Lookup(ctx, "k"); err != nil || v != "v" {
		t.Fatalf("recovered k=%v (%v), want v", v, err)
	}
	if !dst.recoveries.recoveredSince(0, 6, serialMark, 2) {
		t.Fatal("the recovery of a peer's snapshot saved after the mark did not count")
	}
}

// TestFaults_CountingJoinerReadsFounderSnapshot saves a snapshot on a founder
// machine of a counting shard and recovers it on the machine addCountingNode
// gives a joiner: the joiner must read the tagged format, recovering the
// founder's index and data and recording the founder as the creator.
func TestFaults_CountingJoinerReadsFounderSnapshot(t *testing.T) {
	ctx := context.Background()
	founderFn, _ := countingCreateFunc(new(recoveryCounter))
	founder := founderFn(1, 1).(*recoveryCountingSM)
	cmd := encodeKVCmd(opPut, "k", "v")
	if err := founder.Update(ctx, []sm.Entry{{Index: 9, Cmd: cmd}}, make([]sm.Result, 1)); err != nil {
		t.Fatalf("Update: %v", err)
	}
	var buf bytes.Buffer
	if err := founder.SaveSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	joinerCounts := new(recoveryCounter)
	joinerFn, tracker := countingCreateFunc(joinerCounts)
	m := joinerFn(1, 6)
	joiner, ok := m.(*recoveryCountingSM)
	if !ok {
		t.Fatalf("joiner machine is %T, want *recoveryCountingSM", m)
	}
	if tracker.Get(1, 6) == nil {
		t.Fatal("the joiner's wrapped machine is not tracked")
	}
	if err := joiner.RecoverFromSnapshot(ctx, &buf, nil); err != nil {
		t.Fatalf("RecoverFromSnapshot: %v", err)
	}
	if got := joinerCounts.ok; len(got) != 1 || got[0].index != 9 || got[0].creator != 1 {
		t.Fatalf("recorded %+v, want index 9 and creator 1", got)
	}
	if v, err := joiner.Lookup(ctx, "k"); err != nil || v != "v" {
		t.Fatalf("recovered k=%v (%v), want v", v, err)
	}
}
