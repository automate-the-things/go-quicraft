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
	"testing"
	"time"

	dragonboat "github.com/jeremyhahn/go-quicraft/contrib/dragonboat"
	dbConfig "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
)

// snapshotShard1 requests a snapshot of shard 1 on nh and returns the index of
// the completed snapshot. It asks again, for defaultTimeout at most, while
// another snapshot holds the shard's slot or every snapshot worker is busy.
// Any other error is final, and so is the last one when the time is up.
func snapshotShard1(t *testing.T, nh *dragonboat.NodeHost) (uint64, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	defer cancel()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()
	for {
		index, err := nh.SyncRequestSnapshot(ctx, 1, dragonboat.DefaultSnapshotOption)
		if !errors.Is(err, dragonboat.ErrSnapshotInProgress) && !errors.Is(err, dragonboat.ErrSystemBusy) {
			return index, err
		}
		t.Logf("snapshot request has to wait: %v", err)
		select {
		case <-ctx.Done():
			return 0, err
		case <-retry.C:
		}
	}
}

// TestIntegration_DB_LeaderCrashDuringSnapshot verifies the remaining nodes
// elect a leader and keep committed data when the leader stops right after it
// completed a requested snapshot.
func TestIntegration_DB_LeaderCrashDuringSnapshot(t *testing.T) {
	cluster := newDBTestCluster(t, 3)
	defer cluster.close()

	// Configure with snapshot support.
	snapshotCfg := func(shardID, replicaID uint64) dbConfig.Config {
		return dbTestShardConfigWithSnapshot(shardID, replicaID, 100, 10)
	}
	trackers := cluster.startShardWithConfig(1, snapshotCfg)

	leaderIdx := cluster.waitForClusterLeader(1, leaderElectionTimeout)
	t.Logf("leader elected at node[%d]", leaderIdx)

	// Warmup entry required after election (PhD 6.4).
	proposeAndWait(t, cluster, trackers, 1, "warmup", "ok")
	waitForReplication(t, cluster, trackers, 1, "warmup", "ok", defaultTimeout)

	// Propose 25 entries before the crash.
	preData := proposeNEntries(t, cluster, trackers, 1, 25, "crash-pre")
	verifyAllData(t, cluster, trackers, 1, preData)
	t.Logf("25 pre-crash entries verified on all nodes")

	// Snapshot the leader and stop it once the snapshot is complete. If the
	// leadership moves in between, stopLeader comes back with the next leader,
	// so the outcome is kept by node and checked for the one that stopped.
	type snapshotOutcome struct {
		index uint64
		err   error
	}
	snapshots := make(map[int]snapshotOutcome)
	requestSnapshot := func(idx int) {
		index, err := snapshotShard1(t, cluster.hosts[idx])
		if errors.Is(err, dragonboat.ErrRejected) && snapshots[idx].index != 0 {
			t.Logf("node[%d] has applied nothing since its snapshot at index %d", idx, snapshots[idx].index)
			return
		}
		snapshots[idx] = snapshotOutcome{index, err}
		t.Logf("snapshot request on leader node[%d]: index %d, error %v", idx, index, err)
	}
	oldLeaderIdx, oldTerm := stopLeader(t, cluster, snapshotCfg, requestSnapshot)
	if got := snapshots[oldLeaderIdx]; got.err != nil || got.index == 0 {
		t.Fatalf("node[%d] stopped as the leader of term %d without a completed snapshot: index %d, error %v",
			oldLeaderIdx, oldTerm, got.index, got.err)
	}

	// Wait for a new leader to be elected among the surviving nodes.
	newLeaderIdx := waitForSuccessor(t, cluster, oldLeaderIdx, oldTerm)
	t.Logf("new leader elected at node[%d]", newLeaderIdx)

	// Verify all pre-crash data is intact on the surviving nodes.
	for key, val := range preData {
		for i := range cluster.hosts {
			if cluster.stopped[i].Load() || i >= len(trackers) || trackers[i] == nil {
				continue
			}
			replicaID := uint64(i + 1)
			nodeSM := trackers[i].Get(1, replicaID)
			if nodeSM == nil {
				continue
			}
			waitForCondition(t, defaultTimeout,
				fmt.Sprintf("surviving node[%d] has key=%q", i, key),
				func() bool {
					got, ok := nodeSM.Get(key)
					return ok && got == val
				},
			)
		}
	}
	t.Logf("all pre-crash data intact on surviving nodes")

	// Verify the cluster continues operating by proposing new entries.
	for i := range 10 {
		key := fmt.Sprintf("crash-post-%03d", i)
		value := fmt.Sprintf("val-crash-post-%03d", i)
		proposeAndWait(t, cluster, trackers, 1, key, value)
		preData[key] = value
	}
	t.Logf("10 post-crash entries proposed and committed")

	// Verify post-crash entries replicated to all surviving nodes.
	for i := range cluster.hosts {
		if cluster.stopped[i].Load() || i >= len(trackers) || trackers[i] == nil {
			continue
		}
		replicaID := uint64(i + 1)
		nodeSM := trackers[i].Get(1, replicaID)
		if nodeSM == nil {
			continue
		}
		for key, val := range preData {
			waitForCondition(t, defaultTimeout,
				fmt.Sprintf("surviving node[%d] post-crash has key=%q", i, key),
				func() bool {
					got, ok := nodeSM.Get(key)
					return ok && got == val
				},
			)
		}
	}
	t.Logf("all 35 entries verified on surviving nodes after leader crash")
}
