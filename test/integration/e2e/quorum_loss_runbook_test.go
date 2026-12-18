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
	"maps"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/test/proposer"
)

// TestE2E_QuorumLossRunbook walks the quorum-loss runbook in
// docs/multi-group-host/engineering.md step by step through the public API,
// with one survivor and with two, and proves the shard serves linearizable
// reads and writes afterwards.
//
// Five replicas lose all but the survivors, who cannot elect. The runbook
// then: picks the most advanced survivor by ShardInfo.LastApplied, exports a
// snapshot from it while its shard is loaded and the other survivors are
// stopped, reads the artifact's index from its header, stops it, imports
// the artifact on another host under a new replica ID as the only member,
// starts it and checks the data, and adds the survivors back, their old data
// removed, with new IDs one at a time.
func TestE2E_QuorumLossRunbook(t *testing.T) {
	for _, survivors := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d survivors", survivors), func(t *testing.T) {
			runQuorumLossRunbook(t, survivors, false)
		})
	}
	// The exporter already holds a durable snapshot at its applied index, so
	// step 2's SyncRequestSnapshot skips the save and returns (0, nil). The
	// runbook takes that as success and exports the recorded snapshot; a
	// runbook that compared the 0 against the applied index would ask for
	// another snapshot forever.
	t.Run("snapshot already covers the applied index", func(t *testing.T) {
		runQuorumLossRunbook(t, 1, true)
	})
}

func runQuorumLossRunbook(t *testing.T, numSurvivors int, alreadyCovered bool) {
	const (
		shardID  = uint64(1)
		numNodes = 5
		// restoreID is the replica ID the restored replica takes; the IDs
		// after it are the ones the survivors rejoin under. The shard has
		// never used any of them.
		restoreID = uint64(numNodes + 1)
	)
	survivorIdx := make([]int, numSurvivors)
	for i := range survivorIdx {
		survivorIdx[i] = i
	}

	cluster := newTestCluster(t, numNodes)
	defer cluster.close()

	trackers := cluster.startShard(shardID)
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)

	expected := make(map[string]string)
	for i := range 5 {
		key := fmt.Sprintf("pre-loss-%03d", i)
		value := fmt.Sprintf("pre-val-%03d", i)
		proposeAndWait(t, cluster, trackers, shardID, key, value)
		expected[key] = value
	}
	verifyAllData(t, cluster, trackers, shardID, expected)

	// Lose quorum: every replica but the survivors goes, and the survivors
	// cannot elect a leader among themselves.
	for idx := numSurvivors; idx < numNodes; idx++ {
		cluster.stopNode(idx)
	}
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

	// Step 2.1: isolate the exporter. Every other survivor is stopped first,
	// so no peer can tell it of a higher commit index; it keeps its data
	// until step 6.
	for _, idx := range survivorIdx {
		if idx == exporter {
			continue
		}
		if err := cluster.hosts[idx].StopShard(shardID); err != nil {
			t.Fatalf("StopShard on survivor node[%d]: %v", idx, err)
		}
	}

	// Step 2.2: the boundary B is the exporter's known committed index once
	// the apply pipeline has drained to it, held across the quiet window.
	boundary := runbookDrainedBoundary(t, exportHost, shardID)
	if boundary < bestApplied {
		t.Fatalf("applied boundary %d is below the index %d seen at selection", boundary, bestApplied)
	}
	if alreadyCovered {
		// A durable snapshot at the boundary, taken before the runbook's.
		if idx := requestSnapshotSync(t, exportHost, shardID); idx < boundary {
			t.Fatalf("pre-existing snapshot at %d does not cover the boundary %d", idx, boundary)
		}
	}
	// ExportSnapshot exports the latest snapshot recorded in LogDB, so one
	// is taken first and awaited. (0, nil) means a recorded snapshot already
	// covers the applied index: success, not a reason to ask again.
	snapIndex := runbookSyncRequestSnapshot(t, exportHost, shardID)
	if alreadyCovered && snapIndex != 0 {
		t.Fatalf("SyncRequestSnapshot over a covering snapshot = %d, want 0 (the save is skipped)", snapIndex)
	}
	if snapIndex != 0 && snapIndex < boundary {
		t.Fatalf("snapshot index %d does not cover the applied boundary %d", snapIndex, boundary)
	}
	var artifact bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	err := exportHost.ExportSnapshot(ctx, shardID, &artifact)
	cancel()
	if err != nil {
		t.Fatalf("ExportSnapshot on node[%d]: %v", exporter, err)
	}
	// Step 2.4: the same drain check after the export, which must find the
	// same boundary: an entry committed or applied while the export streamed
	// is not in the artifact.
	if after := runbookDrainedBoundary(t, exportHost, shardID); after != boundary {
		t.Fatalf("drained boundary moved from %d to %d during the export", boundary, after)
	}
	// Step 2.5: the artifact's index, read from its header, covers B.
	artifactIndex := runbookArtifactHeaderIndex(t, artifact.Bytes())
	if artifactIndex < boundary {
		t.Fatalf("artifact header index %d does not cover the drained boundary %d", artifactIndex, boundary)
	}

	// Step 2.6: stop the exporter. The other survivors were stopped in step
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
	members := map[uint64]string{restoreID: restoreIdentity}
	startRestore := func() *smTracker {
		createFn, tracker := kvCreateFunc()
		scfg := testShardConfig(shardID, restoreID)
		scfg.MemberIdentities = maps.Clone(members)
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
	ctx, cancel = context.WithTimeout(context.Background(), defaultTimeout)
	err = restoreHost.ImportSnapshot(ctx, shardID, bytes.NewReader(artifact.Bytes()),
		quicraft.WithImportMembership(alone),
		quicraft.WithImportMemberIdentities(members))
	cancel()
	if err != nil {
		t.Fatalf("ImportSnapshot on the restore host: %v", err)
	}

	// Step 5: start it and check the data before anything else joins.
	tracker := startRestore()
	// Before step 6 deletes anything, the header index of the artifact
	// imported here must cover the boundary.
	if idx := runbookArtifactHeaderIndex(t, artifact.Bytes()); idx < boundary {
		t.Fatalf("imported artifact header index %d does not cover the drained boundary %d", idx, boundary)
	}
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
	// under a new replica ID, one at a time.
	for k, idx := range survivorIdx {
		h := cluster.hosts[idx]
		ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
		err := h.SyncRemoveData(ctx, shardID, uint64(idx+1))
		cancel()
		if err != nil {
			t.Fatalf("SyncRemoveData on survivor node[%d]: %v", idx, err)
		}
		newID := restoreID + uint64(k+1)
		syncAddNode(t, cluster, shardID, newID, cluster.addrs[idx], h.NodeIdentity(), membershipTimeout)
		members[newID] = h.NodeIdentity()
		createFn, tracker := kvCreateFunc()
		scfg := testShardConfig(shardID, newID)
		scfg.MemberIdentities = maps.Clone(members)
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

// runbookDrainedBoundary is the runbook's step 2.2 boundary B: the
// exporter's known committed index once the apply pipeline has drained to
// it. It reads DiagRaftState, DiagShardGates and ShardInfo until Committed is
// non-zero, Committed == Processed == LastApplied and ApplyInFlight is 0, and
// returns that index once every read across runbookQuiescentReads reads
// spaced runbookQuiescentInterval apart, several election timeouts in all,
// has found it unchanged. DiagRaftState is published from the tick path only,
// which skips a failed, seal-held or paused shard, so a read that finds the
// shard failed (Health ShardError), paused or the host's barrier sealed does
// not count towards the window.
func runbookDrainedBoundary(t *testing.T, h *quicraft.Host, shardID uint64) uint64 {
	t.Helper()
	const (
		runbookQuiescentReads    = 10
		runbookQuiescentInterval = 200 * time.Millisecond
	)
	deadline := time.Now().Add(failoverTimeout)
	var last uint64
	steady := 0
	for {
		raft, err := h.DiagRaftState(shardID)
		if err != nil {
			t.Fatalf("DiagRaftState(shard=%d): %v", shardID, err)
		}
		gates, err := h.DiagShardGates(shardID)
		if err != nil {
			t.Fatalf("DiagShardGates(shard=%d): %v", shardID, err)
		}
		info, err := h.ShardInfo(shardID)
		if err != nil {
			t.Fatalf("ShardInfo(shard=%d): %v", shardID, err)
		}
		ticked := info.Health != quicraft.ShardError && !info.Paused && !h.IsSealed()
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
			return last
		}
		if time.Now().After(deadline) {
			t.Fatalf("shard %d not drained after %v: committed=%d processed=%d applied=%d inFlight=%d health=%v paused=%v sealed=%v",
				shardID, failoverTimeout, raft.Committed, raft.Processed, info.LastApplied,
				gates.ApplyInFlight, info.Health, info.Paused, h.IsSealed())
		}
		time.Sleep(runbookQuiescentInterval)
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
