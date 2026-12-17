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
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"testing"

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
// snapshot from it while its shard is loaded, stops every survivor, imports
// the artifact on another host under a new replica ID as the only member,
// starts it and checks the data, and adds the survivors back, their old data
// removed, with new IDs one at a time.
func TestE2E_QuorumLossRunbook(t *testing.T) {
	for _, survivors := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d survivors", survivors), func(t *testing.T) {
			runQuorumLossRunbook(t, survivors)
		})
	}
}

func runQuorumLossRunbook(t *testing.T, numSurvivors int) {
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

	// Step 2: export a snapshot from it while its shard is loaded.
	// ExportSnapshot exports the latest snapshot recorded in LogDB, so one
	// is taken first and awaited, and it must cover the exporter's applied
	// index: an export racing an unfinished save ships an older snapshot, and
	// step 6 deletes the log holding what that snapshot lacks.
	snapIndex := requestSnapshotSync(t, exportHost, shardID)
	exportInfo, err := exportHost.ShardInfo(shardID)
	if err != nil {
		t.Fatalf("ShardInfo on exporter node[%d]: %v", exporter, err)
	}
	if snapIndex < exportInfo.LastApplied || snapIndex < bestApplied {
		t.Fatalf("snapshot index %d does not cover the exporter's applied index %d "+
			"(%d at selection)", snapIndex, exportInfo.LastApplied, bestApplied)
	}
	var artifact bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	err = exportHost.ExportSnapshot(ctx, shardID, &artifact)
	cancel()
	if err != nil {
		t.Fatalf("ExportSnapshot on node[%d]: %v", exporter, err)
	}

	// Step 3: stop every surviving replica. Nothing may start them again
	// under their old replica IDs.
	for _, idx := range survivorIdx {
		if err := cluster.hosts[idx].StopShard(shardID); err != nil {
			t.Fatalf("StopShard on survivor node[%d]: %v", idx, err)
		}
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
