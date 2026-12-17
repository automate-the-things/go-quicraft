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
// for a shard left with one survivor and for one left with two, and proves
// the shard serves linearizable reads and writes afterwards.
//
// The runbook picks the most advanced survivor by ShardInfo.LastApplied,
// exports a snapshot from it, stops every survivor, and imports the artifact
// on another host as the only member of the shard. An import naming more than
// one member is refused (#1556). Once the data is checked on the restored
// replica, each survivor removes its data and is added back under a new
// replica ID, one at a time.
func TestE2E_QuorumLossRunbook(t *testing.T) {
	t.Run("one survivor", func(t *testing.T) { runQuorumLossRunbook(t, 3, 1) })
	t.Run("two survivors", func(t *testing.T) { runQuorumLossRunbook(t, 5, 2) })
}

// runQuorumLossRunbook loses all but survivors of numNodes replicas and walks
// the runbook.
func runQuorumLossRunbook(t *testing.T, numNodes, survivors int) {
	const shardID = uint64(1)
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

	// Lose quorum: every replica but the survivors goes.
	for idx := survivors; idx < numNodes; idx++ {
		cluster.stopNode(idx)
	}
	waitForCondition(t, failoverTimeout, "no leader after quorum loss", func() bool {
		return cluster.findLeader(shardID) < 0
	})

	// Step 1: the most up-to-date survivor, by ShardInfo.LastApplied, with
	// the survivors' shards still started.
	exporter := -1
	var bestApplied uint64
	for idx := range survivors {
		info, err := cluster.hosts[idx].ShardInfo(shardID)
		if err != nil {
			t.Fatalf("ShardInfo on survivor node[%d]: %v", idx, err)
		}
		if exporter < 0 || info.LastApplied > bestApplied {
			exporter, bestApplied = idx, info.LastApplied
		}
	}
	exportHost := cluster.hosts[exporter]

	// Step 2: export a snapshot from it while its shard is loaded. A
	// snapshot is local and needs no quorum.
	requestSnapshotSync(t, exportHost, shardID)
	var artifact bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	err := exportHost.ExportSnapshot(ctx, shardID, &artifact)
	cancel()
	if err != nil {
		t.Fatalf("ExportSnapshot on node[%d]: %v", exporter, err)
	}

	// Step 3: stop every surviving replica.
	for idx := range survivors {
		if err := cluster.hosts[idx].StopShard(shardID); err != nil {
			t.Fatalf("StopShard on survivor node[%d]: %v", idx, err)
		}
	}

	// An import naming every survivor is refused before it writes anything.
	if survivors > 1 {
		all := make(map[uint64]string, survivors)
		for idx := range survivors {
			all[uint64(idx+1)] = cluster.addrs[idx]
		}
		ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
		err := exportHost.ImportSnapshot(ctx, shardID, bytes.NewReader(artifact.Bytes()),
			quicraft.WithImportMembership(all))
		cancel()
		if !errors.Is(err, quicraft.ErrImportRestartFromOneReplica) {
			t.Fatalf("ImportSnapshot naming %d survivors = %v, want ErrImportRestartFromOneReplica",
				survivors, err)
		}
	}

	// Step 4: import on another host as the only member, under a replica ID
	// the shard has never used. The host records the shard first by starting
	// it alone and stopping it.
	nextID := uint64(numNodes + 1)
	restored, restoredIdx := addEmptyHost(t, cluster)
	restoredID := nextID
	nextID++
	members := map[uint64]string{restoredID: cluster.addrs[restoredIdx]}
	identities := map[uint64]string{restoredID: restored.NodeIdentity()}
	startRestored := func() {
		t.Helper()
		createFn, tracker := kvCreateFunc()
		scfg := testShardConfig(shardID, restoredID)
		scfg.MemberIdentities = identities
		if err := restored.StartShard(members, false, createFn, scfg); err != nil {
			t.Fatalf("StartShard on the restored host: %v", err)
		}
		cluster.hostsMu.Lock()
		cluster.trackers[restoredIdx] = tracker
		cluster.hostsMu.Unlock()
	}
	startRestored()
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	if err := restored.StopShard(shardID); err != nil {
		t.Fatalf("StopShard on the restored host: %v", err)
	}
	ctx, cancel = context.WithTimeout(context.Background(), defaultTimeout)
	err = restored.ImportSnapshot(ctx, shardID, bytes.NewReader(artifact.Bytes()),
		quicraft.WithImportMembership(members),
		quicraft.WithImportMemberIdentities(identities))
	cancel()
	if err != nil {
		t.Fatalf("ImportSnapshot on the restored host: %v", err)
	}
	startRestored()

	// Step 5: check the data on the restored replica before anything joins.
	cluster.waitForClusterLeader(shardID, failoverTimeout)
	for key, value := range expected {
		assertLinearizableRead(t, cluster, shardID, key, value)
	}
	proposeAndWait(t, cluster, cluster.trackers, shardID, "post-recovery", "restored")
	expected["post-recovery"] = "restored"

	// Step 6: add each survivor back under a new replica ID, one at a time,
	// after removing its old replica's data.
	for idx := range survivors {
		h := cluster.hosts[idx]
		ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
		err := h.SyncRemoveData(ctx, shardID, uint64(idx+1))
		cancel()
		if err != nil {
			t.Fatalf("SyncRemoveData on survivor node[%d]: %v", idx, err)
		}
		newID := nextID
		nextID++
		syncAddNode(t, cluster, shardID, newID, cluster.addrs[idx], h.NodeIdentity(), membershipTimeout)
		identities[newID] = h.NodeIdentity()
		createFn, tracker := kvCreateFunc()
		scfg := testShardConfig(shardID, newID)
		scfg.MemberIdentities = maps.Clone(identities)
		if err := h.StartShard(nil, true, createFn, scfg); err != nil {
			t.Fatalf("StartShard(join) for survivor node[%d] as replica %d: %v", idx, newID, err)
		}
		cluster.hostsMu.Lock()
		cluster.trackers[idx] = tracker
		cluster.hostsMu.Unlock()
		waitForMembershipSize(t, restored, shardID, idx+2, membershipTimeout)
		key := fmt.Sprintf("post-join-%d", newID)
		proposeAndWait(t, cluster, cluster.trackers, shardID, key, "grown")
		expected[key] = "grown"
	}

	verifyAllData(t, cluster, cluster.trackers, shardID, expected)
}

// addEmptyHost starts a host with no shard under its own leaf from the
// cluster's CA and tracks it in the cluster. It returns the host and its index.
func addEmptyHost(t *testing.T, cluster *testCluster) (*quicraft.Host, int) {
	t.Helper()
	leaf := cluster.ca.Leaf(t)
	hostCfg := testHostConfig(t, kernelAddr, leaf)
	h, err := quicraft.NewHost(hostCfg, quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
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
	return h, idx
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
