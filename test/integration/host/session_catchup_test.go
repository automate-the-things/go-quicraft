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

package host_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/jeremyhahn/go-quicraft/test/applyorder"
)

// TestHostAPI_SessionCatchUp_SameResults writes more client-session entries
// than one session's response cache holds while a follower is down, then
// restarts the follower. The follower catches up in whatever batch shape it
// forms locally and must end with every entry the running replicas applied.
func TestHostAPI_SessionCatchUp_SameResults(t *testing.T) {
	applyorder.Assert(t)

	cluster, nodeConfigs := newTestClusterWithRestart(t, 3)
	t.Cleanup(func() { cluster.close() })

	const shardID uint64 = 1
	const nEntries = 200

	trackers := cluster.startShard(shardID)
	leaderIdx := cluster.waitForClusterLeader(shardID, leaderElectionTimeout)

	ctx, cancel := context.WithTimeout(context.Background(), failoverTimeout)
	defer cancel()
	leader := cluster.hosts[leaderIdx]
	sess, err := leader.NewSession(ctx, shardID)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	followerIdx := (leaderIdx + 1) % len(nodeConfigs)
	cluster.stopNode(followerIdx)

	expected := make(map[string]string, nEntries)
	for i := 0; i < nEntries; i++ {
		key, val := fmt.Sprintf("catchup-%03d", i), fmt.Sprintf("v%03d", i)
		pctx, pcancel := context.WithTimeout(context.Background(), defaultTimeout)
		_, err := leader.SyncProposeWithSession(pctx, sess, applyorder.EncodeKVPut(key, val))
		pcancel()
		if err != nil {
			t.Fatalf("SyncProposeWithSession(%s): %v", key, err)
		}
		expected[key] = val
	}
	verifyAllData(t, cluster, trackers, shardID, expected)

	restartNode(t, cluster, followerIdx, nodeConfigs[followerIdx], shardID, testShardConfig)
	cluster.hostsMu.RLock()
	tracker := cluster.trackers[followerIdx]
	cluster.hostsMu.RUnlock()
	waitForNodeData(t, tracker, shardID, uint64(followerIdx+1), expected, failoverTimeout)
}
