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

package e2e_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/test/applyorder"
	"github.com/jeremyhahn/go-quicraft/test/proposer"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// TestE2E_QuorumLossRunbook walks the quorum-loss runbook in
// docs/multi-group-host/engineering.md step by step through the public API,
// with one survivor and with two, and proves the shard serves linearizable
// reads and writes afterwards.
//
// Five replicas lose all but the survivors, who cannot elect. The runbook
// then: picks the most advanced survivor by ShardInfo.LastApplied, closes
// the other survivors' hosts, reads the commit index K the survivor knows,
// restarts its shard as the processing fence, requires the drained boundary
// after the restart to reach K, exports a snapshot from it, reads the artifact's index
// from its header, stops it, imports
// the artifact on another host under a new replica ID as the only member,
// starts it and checks the data, and adds the survivors back, their old data
// removed, with new IDs one at a time.
func TestE2E_QuorumLossRunbook(t *testing.T) {
	for _, survivors := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d survivors", survivors), func(t *testing.T) {
			runQuorumLossRunbook(t, runbookScenario{survivors: survivors})
		})
	}
	// The exporter already holds a durable snapshot at its applied index, so
	// step 2.4's SyncRequestSnapshot skips the save and returns (0, nil). The
	// runbook takes that as success and exports the recorded snapshot; a
	// runbook that compared the 0 against the applied index would ask for
	// another snapshot forever.
	t.Run("snapshot already covers the applied index", func(t *testing.T) {
		runQuorumLossRunbook(t, runbookScenario{survivors: 1, alreadyCovered: true})
	})
	// A committed entry the exporter has not finished applying when quorum
	// is lost: its state machine holds the apply open. LastApplied then sits
	// still below the committed index, so a check of LastApplied alone would
	// take a boundary the artifact does not cover. The drain check of step
	// 2.3 must refuse every boundary until the apply completes, and the
	// boundary it then returns, and the artifact, carry the entry.
	t.Run("committed entry pending apply holds the boundary back", func(t *testing.T) {
		runQuorumLossRunbook(t, runbookScenario{survivors: 1, pendingApply: true})
	})
	// The exporter's step worker stalls in a synchronous metrics callback
	// (IncElection, on its first campaign after quorum loss). Its
	// DiagRaftState copy stays frozen at what it last published, and the
	// copy alone passes the drain check: nothing in it says how old it is.
	// The runbook's processing fence, the restart of step 2.2, cannot get
	// past a stalled worker (StopShard waits for it), so no boundary is taken
	// until the worker has resumed and the new incarnation has published.
	t.Run("stalled step worker gives no boundary before the restart fence", func(t *testing.T) {
		runQuorumLossRunbook(t, runbookScenario{survivors: 1, stalledWorker: true})
	})
}

// runbookScenario is one walk of the runbook: how many replicas survive, and
// which hazard is staged on the exporter, node[0], before step 2.
type runbookScenario struct {
	survivors int
	// alreadyCovered takes a durable snapshot at the boundary before 2.4.
	alreadyCovered bool
	// pendingApply holds node[0]'s apply of one committed entry open across
	// the quorum loss.
	pendingApply bool
	// stalledWorker blocks node[0]'s step worker in a metrics callback from
	// its first campaign after the quorum loss.
	stalledWorker bool
}

func runQuorumLossRunbook(t *testing.T, sc runbookScenario) {
	const (
		shardID  = uint64(1)
		numNodes = 5
		// restoreID is the replica ID the restored replica takes; the IDs
		// after it are the ones the survivors rejoin under. The shard has
		// never used any of them.
		restoreID = uint64(numNodes + 1)
	)
	numSurvivors := sc.survivors
	survivorIdx := make([]int, numSurvivors)
	for i := range survivorIdx {
		survivorIdx[i] = i
	}

	var cluster *testCluster
	var stall *runbookApplyGate
	if sc.stalledWorker {
		// node[0], the survivor and so the exporter, counts elections with a
		// collector that can hold its step worker.
		stall = newRunbookApplyGate()
		cluster = runbookNewCluster(t, numNodes, quicraft.WithMetrics(&runbookStallMetrics{gate: stall}))
	} else {
		cluster = newTestCluster(t, numNodes)
	}
	defer cluster.close()
	if stall != nil {
		// Deferred after close, so it runs first: a stalled worker would hold
		// Close.
		defer stall.release()
	}
	members := make(map[uint64]string, numNodes)
	for i, addr := range cluster.addrs {
		members[uint64(i+1)] = addr
	}

	var trackers []*smTracker
	var gate *runbookApplyGate
	if sc.pendingApply {
		// node[0], the survivor and so the exporter, runs a state machine
		// whose apply can be held open.
		gate = newRunbookApplyGate()
		defer gate.release()
		trackers = runbookStartGated(t, cluster, shardID, gate)
	} else {
		trackers = cluster.startShard(shardID)
	}
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)

	expected := make(map[string]string)
	for i := range 5 {
		key := fmt.Sprintf("pre-loss-%03d", i)
		value := fmt.Sprintf("pre-val-%03d", i)
		proposeAndWait(t, cluster, trackers, shardID, key, value)
		expected[key] = value
	}
	verifyAllData(t, cluster, trackers, shardID, expected)

	if sc.pendingApply {
		// One more entry commits on the quorum while node[0]'s apply of it
		// is held open: node[0] knows it committed (it was handed to the
		// state machine) but has not applied it.
		gate.arm()
		runbookProposeNoWait(t, cluster, shardID, "pending-apply", "held")
		expected["pending-apply"] = "held"
		select {
		case <-gate.entered:
		case <-time.After(defaultTimeout):
			t.Fatalf("node[0] never began applying the pending entry")
		}
	}
	if sc.stalledWorker {
		// node[0] publishes its diagnostics from its first DiagRaftState
		// call on; this drain check enables that and waits for a drained
		// copy. node[0] then campaigns once the quorum is gone, and that
		// campaign stalls its step worker.
		if _, obs, ok := runbookTryDrainedBoundary(cluster.hosts[0], shardID, failoverTimeout, runbookDrainOpts{}); !ok {
			t.Fatalf("node[0] not drained before the stall: %s", obs)
		}
		stall.arm()
	}

	// Lose quorum: every replica but the survivors goes, and the survivors
	// cannot elect a leader among themselves.
	runbookLoseQuorum(t, cluster, trackers, shardID, numSurvivors, expected)
	waitForCondition(t, failoverTimeout, "no leader after quorum loss", func() bool {
		return cluster.findLeader(shardID) < 0
	})

	// Step 1: the most up-to-date survivor, by ShardInfo.LastApplied, with
	// the survivors' shards still started.
	exporter := -1
	var bestApplied uint64
	for _, idx := range survivorIdx {
		info, err := cluster.hosts[idx].ShardInfo(shardID)
		if err != nil {
			t.Fatalf("ShardInfo on survivor node[%d]: %v", idx, err)
		}
		if exporter < 0 || info.LastApplied > bestApplied {
			exporter, bestApplied = idx, info.LastApplied
		}
	}
	exportHost := cluster.hosts[exporter]
	t.Logf("exporter is node[%d] (replica=%d) at applied index %d", exporter, exporter+1, bestApplied)

	// Step 2.1: isolate the exporter. Every other survivor's host is closed,
	// which stops its transport, so nothing it sent or queued can reach the
	// exporter afterwards; StopShard alone would leave that transport
	// running. Its data stays on disk until step 6. Before each close, the
	// survivor's writes are fenced by a restart, and the end of the log it
	// stored, which the new incarnation rebuilds from LogDB, is kept for the
	// comparison with L in 2.3. The running shard's LogRange may lag an
	// entry the commit worker stored and acknowledged but has not yet
	// registered with the log reader.
	var peersLast []uint64
	for _, idx := range survivorIdx {
		if idx != exporter {
			if err := cluster.hosts[idx].StopShard(shardID); err != nil {
				t.Fatalf("StopShard on survivor node[%d] for the fence: %v", idx, err)
			}
			runbookStartExporter(t, cluster, shardID, idx, members)
			lr, err := cluster.hosts[idx].LogRange(shardID)
			if err != nil {
				t.Fatalf("LogRange on survivor node[%d] after the fence: %v", idx, err)
			}
			peersLast = append(peersLast, lr.LastIndex)
			cluster.stopNode(idx)
		}
	}

	if sc.pendingApply {
		// While the committed entry waits in the apply pipeline, LastApplied
		// holds still across a window as long as the drain check's, yet no
		// boundary may be accepted.
		before, err := exportHost.ShardInfo(shardID)
		if err != nil {
			t.Fatalf("ShardInfo on the exporter: %v", err)
		}
		if b, obs, ok := runbookTryDrainedBoundary(exportHost, shardID, 2*runbookQuiescentWindow, runbookDrainOpts{}); ok {
			t.Fatalf("drain check accepted boundary %d with a committed entry pending apply (%s)", b, obs)
		}
		after, err := exportHost.ShardInfo(shardID)
		if err != nil {
			t.Fatalf("ShardInfo on the exporter: %v", err)
		}
		if after.LastApplied != before.LastApplied {
			t.Fatalf("LastApplied moved from %d to %d with the apply held", before.LastApplied, after.LastApplied)
		}
		raft, err := exportHost.DiagRaftState(shardID)
		if err != nil {
			t.Fatalf("DiagRaftState on the exporter: %v", err)
		}
		gates, err := exportHost.DiagShardGates(shardID)
		if err != nil {
			t.Fatalf("DiagShardGates on the exporter: %v", err)
		}
		if raft.Committed <= after.LastApplied && gates.ApplyInFlight == 0 {
			t.Fatalf("held apply not visible: committed=%d applied=%d inFlight=%d",
				raft.Committed, after.LastApplied, gates.ApplyInFlight)
		}
		gate.release()
	}

	// Step 2.2, first half: K, the commit index the exporter knows before the
	// fence, read with the drain check of step 2.3. The restart keeps only the
	// commit index the replica stored, so the boundary after it must reach K.
	if sc.stalledWorker {
		select {
		case <-stall.entered:
		case <-time.After(failoverTimeout):
			t.Fatalf("node[0]'s step worker never reached the stalling campaign")
		}
	}
	known, obs, ok := runbookTryDrainedBoundary(exportHost, shardID, failoverTimeout, runbookDrainOpts{})
	if !ok {
		if sc.stalledWorker {
			// The copy the stalled worker last published passes the drain
			// check on its own: nothing in it is dated.
			t.Fatalf("the frozen copy did not pass the copy-only drain check: %s", obs)
		}
		t.Fatalf("drain check before the fence on exporter node[%d]: %s", exporter, obs)
	}

	// Step 2.2, second half: the processing fence. The exporter's shard is
	// stopped and started again under its old replica ID. StopShard returns
	// only once the step worker has let go of the shard, and the new
	// incarnation's DiagRaftState reads 0 until it first publishes, so every
	// non-zero copy read from here on is one the new incarnation published,
	// and no peer is left to raise its commit index.
	if sc.stalledWorker {
		stopped := make(chan error, 1)
		go func() { stopped <- exportHost.StopShard(shardID) }()
		select {
		case err := <-stopped:
			t.Fatalf("StopShard returned (%v) through a stalled step worker: the fence proves nothing", err)
		case <-time.After(2 * runbookQuiescentWindow):
		}
		stall.release()
		if err := <-stopped; err != nil {
			t.Fatalf("StopShard on exporter node[%d] after the stall: %v", exporter, err)
		}
		runbookStartExporter(t, cluster, shardID, exporter, members)
	} else {
		if err := exportHost.StopShard(shardID); err != nil {
			t.Fatalf("StopShard on exporter node[%d] for the fence: %v", exporter, err)
		}
		runbookStartExporter(t, cluster, shardID, exporter, members)
	}

	// Step 2.3: the boundary B is the exporter's known committed index once
	// the apply pipeline has drained to it, held across the quiet window.
	boundary := runbookDrainedBoundary(t, exportHost, shardID)
	// B below K means the restart dropped a commit index the exporter knew.
	// K is a floor only, so B is also compared with L, the end of every
	// survivor's stored log: a commit index the fence dropped unstored leaves
	// its entries there. Either way the runbook refuses and exports nothing.
	exporterRange, err := exportHost.LogRange(shardID)
	if err != nil {
		t.Fatalf("LogRange on exporter node[%d] after the fence: %v", exporter, err)
	}
	if err := runbookBoundaryCheck(known, boundary, append([]uint64{exporterRange.LastIndex}, peersLast...)...); err != nil {
		t.Fatalf("exporter node[%d]: %v", exporter, err)
	}
	t.Logf("boundary %d after the fence reaches K=%d and the stored logs %d/%v",
		boundary, known, exporterRange.LastIndex, peersLast)
	if boundary < bestApplied {
		t.Fatalf("applied boundary %d is below the index %d seen at selection", boundary, bestApplied)
	}
	if sc.alreadyCovered {
		// A durable snapshot at the boundary, taken before the runbook's.
		if idx := requestSnapshotSync(t, exportHost, shardID); idx < boundary {
			t.Fatalf("pre-existing snapshot at %d does not cover the boundary %d", idx, boundary)
		}
	}
	// Step 2.4: ExportSnapshot exports the latest snapshot recorded in
	// LogDB, so one is taken first and awaited. (0, nil) means a recorded
	// snapshot already covers the applied index: success, not a reason to
	// ask again.
	snapIndex := runbookSyncRequestSnapshot(t, exportHost, shardID)
	if sc.alreadyCovered && snapIndex != 0 {
		t.Fatalf("SyncRequestSnapshot over a covering snapshot = %d, want 0 (the save is skipped)", snapIndex)
	}
	if snapIndex != 0 && snapIndex < boundary {
		t.Fatalf("snapshot index %d does not cover the applied boundary %d", snapIndex, boundary)
	}
	var artifact bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	err = exportHost.ExportSnapshot(ctx, shardID, &artifact)
	cancel()
	if err != nil {
		t.Fatalf("ExportSnapshot on node[%d]: %v", exporter, err)
	}
	// Step 2.5: the same drain check after the export, which must find the
	// same boundary: an entry committed or applied while the export streamed
	// is not in the artifact.
	if after := runbookDrainedBoundary(t, exportHost, shardID); after != boundary {
		t.Fatalf("drained boundary moved from %d to %d during the export", boundary, after)
	}
	// Step 2.6: the artifact's index, read from its header, covers B.
	artifactIndex := runbookArtifactHeaderIndex(t, artifact.Bytes())
	if artifactIndex < boundary {
		t.Fatalf("artifact header index %d does not cover the drained boundary %d", artifactIndex, boundary)
	}

	// Step 2.7: stop the exporter. The other survivors were closed in step
	// 2.1. Nothing may start any of them again under their old replica IDs.
	if err := exportHost.StopShard(shardID); err != nil {
		t.Fatalf("StopShard on exporter node[%d]: %v", exporter, err)
	}

	// The recovery the runbook used to describe, every survivor importing
	// one member list naming them all, is refused before it writes.
	if numSurvivors > 1 {
		old := make(map[uint64]string, numSurvivors)
		for _, idx := range survivorIdx {
			old[uint64(idx+1)] = cluster.addrs[idx]
		}
		ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
		err := cluster.hosts[exporter].ImportSnapshot(ctx, shardID, bytes.NewReader(artifact.Bytes()),
			quicraft.WithImportMembership(old))
		cancel()
		if !errors.Is(err, quicraft.ErrImportMembershipUnsafe) {
			t.Fatalf("ImportSnapshot of every survivor's member list = %v, want ErrImportMembershipUnsafe", err)
		}
	}

	// Step 4: on another host, the shard is started once under the new
	// replica ID as its only member, so the host records it, and stopped.
	// The artifact is then imported there with a member list naming only
	// that replica.
	restoreIdx := runbookAppendHost(t, cluster)
	restoreHost := cluster.hosts[restoreIdx]
	restoreAddr := cluster.addrs[restoreIdx]
	restoreIdentity := restoreHost.NodeIdentity()
	alone := map[uint64]string{restoreID: restoreAddr}
	identities := map[uint64]string{restoreID: restoreIdentity}
	startRestore := func() *smTracker {
		createFn, tracker := kvCreateFunc()
		scfg := testShardConfig(shardID, restoreID)
		scfg.MemberIdentities = maps.Clone(identities)
		if err := restoreHost.StartShard(alone, false, createFn, scfg); err != nil {
			t.Fatalf("StartShard on the restore host: %v", err)
		}
		return tracker
	}
	startRestore()
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	if err := restoreHost.StopShard(shardID); err != nil {
		t.Fatalf("StopShard on the restore host: %v", err)
	}
	// The importing host reads the header of the artifact it is about to
	// import and requires its index to cover B, before the restored replica
	// starts and before step 6 deletes anything. Nothing the restored
	// replica publishes (LastApplied, LeaderID) stands in for it: it may
	// apply its own leader's empty entry before LeaderID is published.
	if idx := runbookArtifactHeaderIndex(t, artifact.Bytes()); idx < boundary {
		t.Fatalf("artifact header index %d to import does not cover the drained boundary %d", idx, boundary)
	}
	ctx, cancel = context.WithTimeout(context.Background(), defaultTimeout)
	err = restoreHost.ImportSnapshot(ctx, shardID, bytes.NewReader(artifact.Bytes()),
		quicraft.WithImportMembership(alone),
		quicraft.WithImportMemberIdentities(identities))
	cancel()
	if err != nil {
		t.Fatalf("ImportSnapshot on the restore host: %v", err)
	}

	// Step 5: start it and check the data before anything else joins.
	tracker := startRestore()
	cluster.hostsMu.Lock()
	cluster.trackers[restoreIdx] = tracker
	cluster.hostsMu.Unlock()
	leaderIdx := cluster.waitForClusterLeader(shardID, failoverTimeout)
	if leaderIdx != restoreIdx {
		t.Fatalf("leader after the import is node[%d], want the restore host node[%d]", leaderIdx, restoreIdx)
	}
	for key, value := range expected {
		assertLinearizableRead(t, cluster, shardID, key, value)
	}
	proposeAndWait(t, cluster, cluster.trackers, shardID, "post-recovery", "restored")
	expected["post-recovery"] = "restored"
	assertLinearizableRead(t, cluster, shardID, "post-recovery", "restored")

	// Step 6: each survivor's old data is removed, and it is added back
	// under a new replica ID, one at a time. A survivor closed in step 2.1
	// is brought back up first, its data still on disk.
	for k, idx := range survivorIdx {
		h := cluster.hosts[idx]
		if idx != exporter {
			h = runbookReopenHost(t, cluster, idx)
		}
		ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
		err := h.SyncRemoveData(ctx, shardID, uint64(idx+1))
		cancel()
		if err != nil {
			t.Fatalf("SyncRemoveData on survivor node[%d]: %v", idx, err)
		}
		newID := restoreID + uint64(k+1)
		syncAddNode(t, cluster, shardID, newID, cluster.addrs[idx], h.NodeIdentity(), membershipTimeout)
		identities[newID] = h.NodeIdentity()
		createFn, tracker := kvCreateFunc()
		scfg := testShardConfig(shardID, newID)
		scfg.MemberIdentities = maps.Clone(identities)
		if err := h.StartShard(nil, true, createFn, scfg); err != nil {
			t.Fatalf("StartShard(join) of replica %d on node[%d]: %v", newID, idx, err)
		}
		cluster.hostsMu.Lock()
		cluster.trackers[idx] = tracker
		cluster.hostsMu.Unlock()
		waitForMembershipSize(t, h, shardID, k+2, membershipTimeout)
		key := fmt.Sprintf("post-readd-%d", newID)
		proposeAndWait(t, cluster, cluster.trackers, shardID, key, "grown")
		expected[key] = "grown"
	}

	assertLinearizableRead(t, cluster, shardID, "pre-loss-000", expected["pre-loss-000"])
	verifyAllData(t, cluster, cluster.trackers, shardID, expected)
}

// runbookLoseQuorum stops every node but the first numSurvivors without an
// election on the way. A leader elected while the nodes stop appends an entry
// that can reach a survivor's log and never commit; the runbook then rightly
// refuses the boundary, and the walk ends before the steps it is here to prove.
//
// A closing host hands leadership off, so the leader must not close while the
// nodes left can elect:
//   - survivors who with one more node are a quorum: one of them leads first,
//     and an entry of its term is applied everywhere before any node stops.
//     It is added to expected.
//   - fewer survivors: the leader closes last, when no quorum is left.
//
// The others close at once, which keeps the time with a bare quorum short.
func runbookLoseQuorum(t *testing.T, cluster *testCluster, trackers []*smTracker, shardID uint64, numSurvivors int, expected map[string]string) {
	t.Helper()
	numNodes := len(cluster.hosts)
	if numSurvivors+1 >= numNodes/2+1 {
		ctx, cancel := context.WithTimeout(context.Background(), growShrinkBudget)
		defer cancel()
		for try := 0; ; try++ {
			growShrinkTransferLeader(ctx, t, cluster, shardID, uint64(numSurvivors))
			key := fmt.Sprintf("survivor-leads-%d", try)
			proposeAndWait(t, cluster, trackers, shardID, key, "yes")
			expected[key] = "yes"
			verifyAllData(t, cluster, trackers, shardID, expected)
			if cluster.findLeader(shardID) == numSurvivors-1 {
				break
			}
		}
	}

	leader := cluster.findLeader(shardID)
	var wg sync.WaitGroup
	for idx := numSurvivors; idx < numNodes; idx++ {
		if idx != leader {
			wg.Go(func() { cluster.stopNode(idx) })
		}
	}
	wg.Wait()
	if leader >= numSurvivors {
		cluster.stopNode(leader)
	}
}

// runbookAppendHost builds a host that holds no data, under its own leaf from
// the cluster's CA, and appends it to the cluster. It returns its index.
func runbookAppendHost(t *testing.T, cluster *testCluster) int {
	t.Helper()
	leaf := cluster.ca.Leaf(t)
	hostCfg := testHostConfig(t, kernelAddr, leaf)
	h, err := quicraft.NewHost(hostCfg, quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost for the restore host: %v", err)
	}
	cluster.hostsMu.Lock()
	defer cluster.hostsMu.Unlock()
	idx := len(cluster.hosts)
	cluster.hosts = append(cluster.hosts, h)
	cluster.addrs = append(cluster.addrs, h.RaftAddress())
	cluster.configs = append(cluster.configs, hostCfg)
	cluster.trackers = append(cluster.trackers, nil)
	cluster.stopped = append(cluster.stopped, atomic.Bool{})
	cluster.leaves = append(cluster.leaves, leaf)
	cluster.ids = append(cluster.ids, h.NodeIdentity())
	return idx
}

// runbookDrainedBoundary is the runbook's step 2.3 boundary B: the
// exporter's known committed index once the apply pipeline has drained to
// it. It reads DiagRaftState, DiagShardGates and ShardInfo until Committed is
// non-zero, Committed == Processed == LastApplied and ApplyInFlight is 0, and
// returns that index once every read across runbookQuiescentReads reads
// spaced runbookQuiescentInterval apart, spanning runbookQuiescentWindow
// (several election timeouts of the configured timing), has found it
// unchanged. It is sound only after the processing fence of step 2.2: a
// stalled step worker keeps returning its last copy. DiagRaftState is published from the tick path only,
// which skips a failed, seal-held or paused shard, so a read that finds the
// shard paused or the host's barrier sealed does not count towards the
// window, and a read that finds it failed (Health ShardError) fails the
// test: a failed replica yields no boundary.
func runbookDrainedBoundary(t *testing.T, h *quicraft.Host, shardID uint64) uint64 {
	t.Helper()
	b, obs, ok := runbookTryDrainedBoundary(h, shardID, failoverTimeout, runbookDrainOpts{})
	if !ok {
		t.Fatalf("shard %d not drained after %v: %s", shardID, failoverTimeout, obs)
	}
	return b
}

// runbookQuiescentInterval spaces the drain check's reads.
const runbookQuiescentInterval = 200 * time.Millisecond

var (
	// runbookElectionTimeout is the shortest election timeout of the run's
	// mode: testElectionRTT ticks of raftTick (500ms with NoSyncWAL, 5s with
	// the WAL synced).
	runbookElectionTimeout = time.Duration(testElectionRTT) * raftTick
	// runbookQuiescentWindow is the time from the first to the last read of
	// the drain check's quiet window: several election timeouts of the
	// configured timing, and never less than a few seconds, so a held shard
	// whose commit worker retries its refused write within one second has
	// retried inside it.
	runbookQuiescentWindow = max(3*runbookElectionTimeout, 3*time.Second)
	// runbookQuiescentReads drain-check reads spaced runbookQuiescentInterval
	// apart span runbookQuiescentWindow from the first to the last.
	runbookQuiescentReads = int(runbookQuiescentWindow/runbookQuiescentInterval) + 1
)

// runbookDrainOpts are the per-host inputs of the drain check.
type runbookDrainOpts struct {
	// sealed reports whether the barrier that guards the shard's log is
	// sealed. nil reads the host barrier, Host.IsSealed. On a host built with
	// WithShardBarriers, it is IsSealed of the barrier the resolver returns
	// for the shard. These tests build no such host.
	sealed func() bool
	// held reports whether the host has logged runbookSealHoldLine for the
	// shard since the procedure began. nil means the log is not read.
	held func() bool
}

// runbookTryDrainedBoundary runs the drain check of runbookDrainedBoundary
// for up to timeout. It returns the boundary and true once the quiet window
// holds, or false with the last observation when it does not within
// timeout. Each read takes ShardInfo after DiagRaftState and
// DiagShardGates, so a shard that failed, and stopped publishing, before the
// diagnostic copy was read reports ShardError in the same read. A read that
// finds the seal-hold line logged for the shard refuses at once: the shard
// was held on a sealed write, even if no read found the barrier sealed.
func runbookTryDrainedBoundary(h *quicraft.Host, shardID uint64, timeout time.Duration,
	opts runbookDrainOpts) (uint64, string, bool) {
	sealed := opts.sealed
	if sealed == nil {
		sealed = h.IsSealed
	}
	deadline := time.Now().Add(timeout)
	var last uint64
	steady := 0
	for {
		raft, err := h.DiagRaftState(shardID)
		if err != nil {
			return 0, fmt.Sprintf("DiagRaftState: %v", err), false
		}
		gates, err := h.DiagShardGates(shardID)
		if err != nil {
			return 0, fmt.Sprintf("DiagShardGates: %v", err), false
		}
		info, err := h.ShardInfo(shardID)
		if err != nil {
			return 0, fmt.Sprintf("ShardInfo: %v", err), false
		}
		if info.Health == quicraft.ShardError {
			// A failed replica yields no boundary: its diagnostic copy can
			// be frozen below an entry that committed and failed to apply.
			return 0, fmt.Sprintf("shard failed (ShardError) at committed=%d processed=%d applied=%d",
				raft.Committed, raft.Processed, info.LastApplied), false
		}
		if opts.held != nil && opts.held() {
			// A held shard is frozen while entries wait behind its refused
			// write, so no read since the hold gives a boundary.
			return 0, fmt.Sprintf("host logged %q for the shard at committed=%d processed=%d applied=%d sealed=%v",
				runbookSealHoldLine, raft.Committed, raft.Processed, info.LastApplied, sealed()), false
		}
		ticked := !info.Paused && !sealed()
		drained := ticked && raft.Committed != 0 &&
			raft.Committed == raft.Processed && raft.Processed == info.LastApplied &&
			gates.ApplyInFlight == 0
		switch {
		case !drained:
			steady = 0
		case steady > 0 && raft.Committed == last:
			steady++
		default:
			last, steady = raft.Committed, 1
		}
		if steady >= runbookQuiescentReads {
			return last, "", true
		}
		if time.Now().After(deadline) {
			return 0, fmt.Sprintf("committed=%d processed=%d applied=%d inFlight=%d health=%v paused=%v sealed=%v",
				raft.Committed, raft.Processed, info.LastApplied,
				gates.ApplyInFlight, info.Health, info.Paused, sealed()), false
		}
		time.Sleep(runbookQuiescentInterval)
	}
}

// runbookFenceLossError is the refusal of step 2.3 when the boundary after
// the fence is below K, the commit index the exporter knew before it.
type runbookFenceLossError struct {
	Known     uint64
	Recovered uint64
}

// Error names both indexes and what the runbook does next.
func (e *runbookFenceLossError) Error() string {
	return fmt.Sprintf("boundary %d after the fence is below the commit index %d known before it: "+
		"export nothing and keep every survivor's data", e.Recovered, e.Known)
}

// runbookFenceFloor is the comparison of step 2.3: it refuses a boundary
// recovered after the fence that is below K.
func runbookFenceFloor(known, recovered uint64) error {
	if recovered < known {
		return &runbookFenceLossError{Known: known, Recovered: recovered}
	}
	return nil
}

// TestE2E_QuorumLossRunbook_FenceFloor checks the comparison of step 2.3:
// a boundary after the fence at or above K passes, and one below K is
// refused with a *runbookFenceLossError naming both indexes.
func TestE2E_QuorumLossRunbook_FenceFloor(t *testing.T) {
	tests := []struct {
		name      string
		known     uint64
		recovered uint64
		refused   bool
	}{
		{name: "equal", known: 10, recovered: 10},
		{name: "above", known: 10, recovered: 12},
		{name: "below", known: 10, recovered: 9, refused: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := runbookFenceFloor(tc.known, tc.recovered)
			if !tc.refused {
				if err != nil {
					t.Fatalf("runbookFenceFloor(%d, %d) = %v, want nil", tc.known, tc.recovered, err)
				}
				return
			}
			var loss *runbookFenceLossError
			if !errors.As(err, &loss) {
				t.Fatalf("runbookFenceFloor(%d, %d) = %v, want *runbookFenceLossError", tc.known, tc.recovered, err)
			}
			if loss.Known != tc.known || loss.Recovered != tc.recovered {
				t.Fatalf("refusal names known=%d recovered=%d, want %d and %d",
					loss.Known, loss.Recovered, tc.known, tc.recovered)
			}
		})
	}
}

// runbookStoredLossError is the refusal of step 2.3 when the boundary after
// the fence is below L, the end of a survivor's stored log.
type runbookStoredLossError struct {
	Boundary uint64
	Stored   uint64
}

// Error implements error.
func (e *runbookStoredLossError) Error() string {
	return fmt.Sprintf("boundary %d is below the end %d of a survivor's stored log: "+
		"the entries past it may be committed; export nothing and keep every survivor's data",
		e.Boundary, e.Stored)
}

// runbookStoredFloor is the comparison of step 2.3 with the stored logs: L
// is the highest LogRange LastIndex among the exporter, read after the
// fence, and each other survivor, read just before 2.1 closed it. A
// boundary below L is refused.
func runbookStoredFloor(boundary uint64, lastIndexes ...uint64) error {
	stored := uint64(0)
	for _, last := range lastIndexes {
		stored = max(stored, last)
	}
	if boundary < stored {
		return &runbookStoredLossError{Boundary: boundary, Stored: stored}
	}
	return nil
}

// runbookBoundaryCheck is every refusal step 2.3 makes of a drained
// boundary, in the runbook's order: B below K, then B below L.
func runbookBoundaryCheck(known, boundary uint64, lastIndexes ...uint64) error {
	if err := runbookFenceFloor(known, boundary); err != nil {
		return err
	}
	return runbookStoredFloor(boundary, lastIndexes...)
}

// TestE2E_QuorumLossRunbook_UnpublishedCommitAdvance is the regression for a
// commit advance the exporter's step worker learned but never published or
// stored. The worker processes an update that raises the commit index from
// 10 to 12 and enters its synchronous callbacks before handing the update to
// the commit worker. No tick runs meanwhile, so the DiagRaftState copy, and
// with it K, stays at 10. StopShard marks the incarnation unloaded, and the
// commit worker drops the update unstored; the new incarnation recovers
// commit index 10, so B is 10 and equals K. Entries 11 and 12 committed on
// the quorum and survive in a stored log: the exporter's own when it had
// appended them before learning they committed, or another survivor's when
// it had not. Comparing B with K alone exports an artifact that ends at 10,
// and step 6 then deletes the last surviving copy of 11 and 12. The runbook
// must refuse.
func TestE2E_QuorumLossRunbook_UnpublishedCommitAdvance(t *testing.T) {
	const (
		known    = uint64(10) // the frozen copy before the fence
		learned  = uint64(12) // learned by the step worker, dropped by the fence
		boundary = known      // recovered by the new incarnation
	)
	tests := []struct {
		name string
		// exporterLast is the exporter's LogRange LastIndex after the fence;
		// peersLast are the other survivors' LastIndex read in 2.1.
		exporterLast uint64
		peersLast    []uint64
	}{
		{name: "entries stored on the exporter", exporterLast: learned},
		{name: "entries stored only on another survivor", exporterLast: known, peersLast: []uint64{learned}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := runbookFenceFloor(known, boundary); err != nil {
				t.Fatalf("setup: B=%d already below K=%d, the regression needs K to miss the advance", boundary, known)
			}
			err := runbookBoundaryCheck(known, boundary, append([]uint64{tc.exporterLast}, tc.peersLast...)...)
			var loss *runbookStoredLossError
			if !errors.As(err, &loss) {
				t.Fatalf("boundary check with K=%d B=%d after an unpublished advance to %d = %v, "+
					"want *runbookStoredLossError: the artifact would lack the committed entries past B",
					known, boundary, learned, err)
			}
			if loss.Boundary != boundary || loss.Stored != learned {
				t.Fatalf("refusal names boundary=%d stored=%d, want %d and %d",
					loss.Boundary, loss.Stored, boundary, learned)
			}
		})
	}
}

// TestE2E_QuorumLossRunbook_StoredLogFloor checks the comparison of step 2.3
// with the stored logs: a boundary at or above every survivor's stored
// LastIndex passes, and one below any of them is refused with a
// *runbookStoredLossError naming B and L, whichever survivor holds L.
func TestE2E_QuorumLossRunbook_StoredLogFloor(t *testing.T) {
	tests := []struct {
		name         string
		known        uint64
		boundary     uint64
		exporterLast uint64
		peersLast    []uint64
		refused      bool
		stored       uint64
	}{
		{name: "equal to every stored log", known: 10, boundary: 10, exporterLast: 10, peersLast: []uint64{10}},
		{name: "peer stored less", known: 10, boundary: 10, exporterLast: 10, peersLast: []uint64{8}},
		{name: "no other survivor", known: 10, boundary: 10, exporterLast: 10},
		{name: "exporter stored past B", known: 10, boundary: 10, exporterLast: 11, refused: true, stored: 11},
		{name: "peer stored past B", known: 10, boundary: 10, exporterLast: 10, peersLast: []uint64{9, 13}, refused: true, stored: 13},
		{name: "above K below L", known: 10, boundary: 11, exporterLast: 11, peersLast: []uint64{12}, refused: true, stored: 12},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := runbookBoundaryCheck(tc.known, tc.boundary, append([]uint64{tc.exporterLast}, tc.peersLast...)...)
			if !tc.refused {
				if err != nil {
					t.Fatalf("boundary check K=%d B=%d = %v, want nil", tc.known, tc.boundary, err)
				}
				return
			}
			var loss *runbookStoredLossError
			if !errors.As(err, &loss) {
				t.Fatalf("boundary check K=%d B=%d below L=%d = %v, want *runbookStoredLossError",
					tc.known, tc.boundary, tc.stored, err)
			}
			if loss.Boundary != tc.boundary || loss.Stored != tc.stored {
				t.Fatalf("refusal names boundary=%d stored=%d, want %d and %d",
					loss.Boundary, loss.Stored, tc.boundary, tc.stored)
			}
		})
	}
}

// runbookSealHoldLine is the message the commit worker logs when a sealed
// barrier refuses a shard's log write and holds the shard
// (pkg/internal/engine/seal_hold.go).
const runbookSealHoldLine = "log write refused: barrier sealed; shard held until unseal"

// runbookLogTap passes every log line through to inner and records whether
// one reports a seal hold for its shard and replica. The engine logs through
// the default slog handler, which writes through the log package, so the tap
// sits on log.SetOutput (see armEngineFailureDetector).
type runbookLogTap struct {
	inner io.Writer
	match string
	seen  atomic.Bool
}

// Write records a seal-hold line for the tapped shard and forwards p.
func (w *runbookLogTap) Write(p []byte) (int, error) {
	line := string(p)
	if strings.Contains(line, runbookSealHoldLine) && strings.Contains(line, w.match) {
		w.seen.Store(true)
	}
	return w.inner.Write(p)
}

// runbookTapSealHold installs a runbookLogTap for shardID on replicaID until
// the test ends.
func runbookTapSealHold(t *testing.T, shardID, replicaID uint64) *runbookLogTap {
	t.Helper()
	prev := log.Writer()
	tap := &runbookLogTap{inner: prev, match: fmt.Sprintf(" shard=%d replica=%d", shardID, replicaID)}
	log.SetOutput(tap)
	t.Cleanup(func() { log.SetOutput(prev) })
	return tap
}

// runbookApplyGate holds a state machine's Update open once armed, until
// released, and reports on entered when the held Update begins.
type runbookApplyGate struct {
	armed    atomic.Bool
	entered  chan struct{}
	released chan struct{}
	once     sync.Once
	enter    sync.Once
}

func newRunbookApplyGate() *runbookApplyGate {
	return &runbookApplyGate{entered: make(chan struct{}), released: make(chan struct{})}
}

func (g *runbookApplyGate) arm() { g.armed.Store(true) }

// release lets every held and later Update through. It is idempotent.
func (g *runbookApplyGate) release() { g.once.Do(func() { close(g.released) }) }

// runbookGatedKV is the e2e KV state machine with its Update behind a gate.
type runbookGatedKV struct {
	*kvStateMachine
	gate *runbookApplyGate
}

// Update waits for the gate's release once the gate is armed, then applies.
func (g *runbookGatedKV) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	if g.gate.armed.Load() {
		g.gate.enter.Do(func() { close(g.gate.entered) })
		<-g.gate.released
	}
	return g.kvStateMachine.Update(ctx, entries, results)
}

// runbookStartGated starts the shard on every node as startShard does, with
// node[0]'s state machine behind gate.
func runbookStartGated(t *testing.T, cluster *testCluster, shardID uint64, gate *runbookApplyGate) []*smTracker {
	t.Helper()
	return runbookStartWrapped(t, cluster, shardID, func(i int, kv *kvStateMachine) interface{} {
		if i == 0 {
			return &runbookGatedKV{kvStateMachine: kv, gate: gate}
		}
		return kv
	})
}

// runbookStartWrapped starts the shard on every node as startShard does, with
// node i's KV state machine replaced by wrap(i, kv).
func runbookStartWrapped(t *testing.T, cluster *testCluster, shardID uint64,
	wrap func(i int, kv *kvStateMachine) interface{}) []*smTracker {
	t.Helper()
	members := make(map[uint64]string, len(cluster.hosts))
	for i, addr := range cluster.addrs {
		members[uint64(i+1)] = addr
	}
	trackers := make([]*smTracker, len(cluster.hosts))
	for i, h := range cluster.hosts {
		inner, tracker := kvCreateFunc()
		createFn := func(shardID, replicaID uint64) interface{} {
			return wrap(i, inner(shardID, replicaID).(*kvStateMachine))
		}
		trackers[i] = tracker
		scfg := testShardConfig(shardID, uint64(i+1))
		scfg.MemberIdentities = cluster.identities()
		if err := h.StartShard(members, false, createFn, scfg); err != nil {
			t.Fatalf("StartShard[%d] shard=%d: %v", i, shardID, err)
		}
	}
	cluster.trackers = trackers
	return trackers
}

// runbookProposeNoWait proposes key=value through the current leader and
// waits only for the proposal to be accepted, not for its result: a leader
// whose apply is held could not return it.
func runbookProposeNoWait(t *testing.T, cluster *testCluster, shardID uint64, key, value string) {
	t.Helper()
	deadline := time.Now().Add(defaultTimeout)
	for {
		if idx := cluster.findLeader(shardID); idx >= 0 {
			ctx, cancel := context.WithTimeout(context.Background(), failoverTimeout)
			//quicraft:direct-propose resolved at the top of this same retry iteration
			rs, err := cluster.hosts[idx].Propose(ctx, shardID, applyorder.EncodeKVPut(key, value))
			if err == nil {
				t.Cleanup(func() { rs.Release(); cancel() })
				return
			}
			cancel()
			if !isTransientLeadershipError(err) {
				t.Fatalf("Propose(%q=%q): %v", key, value, err)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out proposing %q", key)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// runbookArtifactHeaderIndex is the runbook's step 2.5 read: the Index field
// of an exported artifact's header. The layout is the one
// marshalSnapshotArtifactHeader writes and docs/snapshots/architecture.md
// documents: the 8-byte magic "QRSNAP01", a little-endian u32 version, then
// Index as a little-endian u64.
func runbookArtifactHeaderIndex(t *testing.T, artifact []byte) uint64 {
	t.Helper()
	const (
		magic      = "QRSNAP01"
		versionLen = 4
		indexOff   = len(magic) + versionLen
		indexEnd   = indexOff + 8
	)
	if len(artifact) < indexEnd || string(artifact[:len(magic)]) != magic {
		t.Fatalf("exported artifact (%d bytes) does not begin with the %q magic and an index", len(artifact), magic)
	}
	return binary.LittleEndian.Uint64(artifact[indexOff:indexEnd])
}

// runbookSyncRequestSnapshot is the runbook's step 2 snapshot:
// SyncRequestSnapshot, retried while an automatic snapshot is in progress.
// It returns 0 when a recorded snapshot already covers the applied index,
// which the runbook treats as success.
func runbookSyncRequestSnapshot(t *testing.T, h *quicraft.Host, shardID uint64) uint64 {
	t.Helper()
	deadline := time.Now().Add(failoverTimeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
		idx, err := h.SyncRequestSnapshot(ctx, shardID, quicraft.SnapshotOption{})
		cancel()
		if err == nil {
			return idx
		}
		if !errors.Is(err, quicraft.ErrSnapshotInProgress) || time.Now().After(deadline) {
			t.Fatalf("SyncRequestSnapshot(shard=%d): %v", shardID, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// assertLinearizableRead reads key through the shard's current leader and
// fails unless it returns want.
func assertLinearizableRead(t *testing.T, cluster *testCluster, shardID uint64, key, want string) {
	t.Helper()
	result := proposer.Read(t, cluster.leaderHost, shardID, encodeKVGet(key), defaultTimeout)
	got, ok := result.(string)
	if !ok {
		t.Fatalf("SyncRead(%q) returned type %T, want string", key, result)
	}
	if got != want {
		t.Fatalf("SyncRead(%q) = %q, want %q", key, got, want)
	}
}

// runbookNewCluster is newTestCluster with opts0 added to node[0]'s host.
func runbookNewCluster(t *testing.T, numNodes int, opts0 ...quicraft.HostOption) *testCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, numNodes)
	addrs := make([]string, numNodes)
	hosts := make([]*quicraft.Host, numNodes)
	configs := make([]config.HostConfig, numNodes)
	for i := range numNodes {
		cfg := testHostConfig(t, kernelAddr, leaves[i])
		opts := []quicraft.HostOption{quicraft.WithoutEncryption()}
		if i == 0 {
			opts = append(opts, opts0...)
		}
		h, err := quicraft.NewHost(cfg, opts...)
		if err != nil {
			for j := range i {
				hosts[j].Close()
			}
			t.Fatalf("NewHost[%d] failed: %v", i, err)
		}
		addrs[i], hosts[i], configs[i] = h.RaftAddress(), h, cfg
	}
	c := &testCluster{
		hosts:   hosts,
		addrs:   addrs,
		configs: configs,
		stopped: make([]atomic.Bool, numNodes),
		ca:      ca,
		leaves:  leaves,
		ids:     nodeIdentities(hosts),
		t:       t,
	}
	setDiagCluster(t, c)
	return c
}

// runbookStallMetrics counts nothing; once its gate is armed, IncElection,
// which the step worker calls inline from its tick, holds the worker until
// the gate is released.
type runbookStallMetrics struct {
	quicraft.NoOpMetricsCollector
	gate *runbookApplyGate
}

// IncElection holds the calling step worker while the gate is armed.
func (m *runbookStallMetrics) IncElection(uint64) {
	if m.gate.armed.Load() {
		m.gate.enter.Do(func() { close(m.gate.entered) })
		<-m.gate.released
	}
}

// runbookStartExporter is the second half of the runbook's step 2.2 fence:
// the exporter's shard, stopped, is started again under its old replica ID
// and old member list, with a fresh state machine that recovers from its
// own snapshot and log.
func runbookStartExporter(t *testing.T, cluster *testCluster, shardID uint64, idx int, members map[uint64]string) {
	t.Helper()
	createFn, tracker := kvCreateFunc()
	scfg := testShardConfig(shardID, uint64(idx+1))
	scfg.MemberIdentities = cluster.identities()
	if err := cluster.hosts[idx].StartShard(maps.Clone(members), false, createFn, scfg); err != nil {
		t.Fatalf("StartShard of node[%d] for the fence: %v", idx, err)
	}
	cluster.hostsMu.Lock()
	cluster.trackers[idx] = tracker
	cluster.hostsMu.Unlock()
}

// runbookReopenHost builds node idx's host again from its config and leaf,
// over the data the closed host left, and puts it back in the cluster. The
// new host listens on a new port, which becomes the node's address.
func runbookReopenHost(t *testing.T, cluster *testCluster, idx int) *quicraft.Host {
	t.Helper()
	lk := cluster.nodeLock(idx)
	lk.Lock()
	defer lk.Unlock()
	h, err := quicraft.NewHost(cluster.configs[idx], quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost reopening node[%d]: %v", idx, err)
	}
	cluster.hostsMu.Lock()
	cluster.hosts[idx] = h
	cluster.addrs[idx] = h.RaftAddress()
	cluster.stopped[idx].Store(false)
	cluster.hostsMu.Unlock()
	return h
}

// TestE2E_QuorumLossRunbook_DrainCheckRefusals stages each state in which a
// replica stops publishing its DiagRaftState copy and is left at a
// drained-looking but stale boundary: an entry the quorum committed after
// it is missing from the replica's Committed, Processed and LastApplied.
// The quorum is then lost, and the drain check of step 2.3 must refuse a
// boundary across twice its quiet window. Each case reaches the condition
// that names it: without the Paused, barrier or ShardError check the frozen
// copy would be accepted. Each case checks the refusal names its own reason,
// so a refusal for another reason fails it.
//
// In the "sealed then unsealed" case the barrier is sealed while the replica
// receives the entry, which holds the shard, and unsealed before the first
// read. No read finds the barrier sealed, so only the log line the host
// writes for the hold shows it. The test captures the log and the check
// refuses on that line.
func TestE2E_QuorumLossRunbook_DrainCheckRefusals(t *testing.T) {
	for _, kind := range []string{"paused", "sealed", "failed", "sealed then unsealed"} {
		t.Run(kind, func(t *testing.T) {
			runRunbookDrainRefusal(t, kind)
		})
	}
}

// runbookRefusalReason is the text the drain check's observation carries for
// each refusal case of TestE2E_QuorumLossRunbook_DrainCheckRefusals.
var runbookRefusalReason = map[string]string{
	"paused":               "paused=true",
	"sealed":               "sealed=true",
	"failed":               "ShardError",
	"sealed then unsealed": runbookSealHoldLine,
}

func runRunbookDrainRefusal(t *testing.T, kind string) {
	const shardID = uint64(1)
	cluster := newBarrierTestCluster(t, 3)
	defer cluster.close()

	fail := make([]*atomic.Bool, len(cluster.hosts))
	trackers := runbookStartWrapped(t, cluster.testCluster, shardID, func(i int, kv *kvStateMachine) interface{} {
		fail[i] = new(atomic.Bool)
		return &runbookFailingKV{kvStateMachine: kv, fail: fail[i]}
	})
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	for i := range 3 {
		proposeAndWait(t, cluster.testCluster, trackers, shardID, fmt.Sprintf("k%d", i), "v")
	}
	target := cluster.findFollower(shardID)
	if target < 0 {
		t.Fatalf("no follower")
	}
	h := cluster.hosts[target]
	// The drain check before the hazard: the copy is published and drained.
	stale, obs, ok := runbookTryDrainedBoundary(h, shardID, failoverTimeout, runbookDrainOpts{})
	if !ok {
		t.Fatalf("node[%d] not drained before the hazard: %s", target, obs)
	}

	unseal := func() error {
		strategy, err := newTestSealStrategy([]byte(fmt.Sprintf("test-passphrase-%d", target)))
		if err != nil {
			return err
		}
		return cluster.barriers[target].Unseal(context.Background(), strategy, seal.Credentials{})
	}
	var opts runbookDrainOpts
	var tap *runbookLogTap
	switch kind {
	case "paused":
		ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
		err := h.PauseShard(ctx, shardID)
		cancel()
		if err != nil {
			t.Fatalf("PauseShard on node[%d]: %v", target, err)
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
			defer cancel()
			_ = h.ResumeShard(ctx, shardID)
		}()
	case "sealed":
		if err := cluster.barriers[target].Seal(); err != nil {
			t.Fatalf("Seal node[%d]: %v", target, err)
		}
		defer func() {
			if err := unseal(); err != nil {
				t.Errorf("Unseal node[%d]: %v", target, err)
			}
		}()
	case "sealed then unsealed":
		tap = runbookTapSealHold(t, shardID, uint64(target+1))
		opts.held = tap.seen.Load
		if err := cluster.barriers[target].Seal(); err != nil {
			t.Fatalf("Seal node[%d]: %v", target, err)
		}
	case "failed":
		fail[target].Store(true)
	}

	// One entry commits on the other two replicas.
	if _, err := proposer.Try(cluster.leaderHost, shardID, applyorder.EncodeKVPut("after-hazard", "v"), defaultTimeout); err != nil {
		t.Fatalf("propose after the hazard: %v", err)
	}
	switch kind {
	case "failed":
		// The shard failure is the point here, so this waits by hand:
		// waitForCondition aborts on any engine failure.
		for deadline := time.Now().Add(defaultTimeout); ; time.Sleep(50 * time.Millisecond) {
			if info, err := h.ShardInfo(shardID); err == nil && info.Health == quicraft.ShardError {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node[%d]'s shard never failed", target)
			}
		}
	case "sealed then unsealed":
		// The replica's write of the entry is refused and the shard held.
		// The barrier is then unsealed before any drain-check read.
		for deadline := time.Now().Add(defaultTimeout); !tap.seen.Load(); time.Sleep(50 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("node[%d] never logged %q for shard %d", target, runbookSealHoldLine, shardID)
			}
		}
		if err := unseal(); err != nil {
			t.Fatalf("Unseal node[%d]: %v", target, err)
		}
	}

	// Lose quorum: the other two replicas go.
	for i := range cluster.hosts {
		if i != target {
			cluster.stopNode(i)
		}
	}

	switch kind {
	case "sealed then unsealed":
		// Unsealed, the held shard writes the entry and may move on, so its
		// copy is not frozen. Every read finds the barrier unsealed.
		if h.IsSealed() {
			t.Fatalf("node[%d]'s barrier still reads sealed after the unseal", target)
		}
	default:
		raft, err := h.DiagRaftState(shardID)
		if err != nil {
			t.Fatalf("DiagRaftState on node[%d]: %v", target, err)
		}
		info, err := h.ShardInfo(shardID)
		if err != nil {
			t.Fatalf("ShardInfo on node[%d]: %v", target, err)
		}
		if info.LastApplied != stale {
			t.Fatalf("LastApplied=%d, want the stale boundary %d: the hazard did not hold the replica back",
				info.LastApplied, stale)
		}
		if kind != "failed" && (raft.Committed != stale || raft.Processed != stale) {
			t.Fatalf("copy committed=%d processed=%d is not frozen at the stale boundary %d",
				raft.Committed, raft.Processed, stale)
		}
	}

	b, obs, ok := runbookTryDrainedBoundary(h, shardID, 2*runbookQuiescentWindow, opts)
	if ok {
		t.Fatalf("drain check accepted boundary %d on a %s replica", b, kind)
	}
	if want := runbookRefusalReason[kind]; !strings.Contains(obs, want) {
		t.Fatalf("%s replica refused for another reason (want %q): %s", kind, want, obs)
	}
	if kind != "failed" && strings.Contains(obs, "ShardError") {
		t.Fatalf("%s replica refused as failed: %s", kind, obs)
	}
	t.Logf("%s replica refused at stale boundary %d: %s", kind, stale, obs)
}

// runbookFailingKV is the e2e KV state machine with an Update that fails
// once fail is set, which fails the shard.
type runbookFailingKV struct {
	*kvStateMachine
	fail *atomic.Bool
}

// Update returns an error once fail is set, and applies otherwise.
func (f *runbookFailingKV) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	if f.fail.Load() {
		return errors.New("runbook test: state machine refuses the entry")
	}
	return f.kvStateMachine.Update(ctx, entries, results)
}
