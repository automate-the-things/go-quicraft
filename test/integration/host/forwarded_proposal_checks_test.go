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
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/applyorder"
)

// forwardedLimitShard is the shard TestForwardedProposal_PayloadLimit starts.
const forwardedLimitShard uint64 = 1

// TestForwardedProposal_PayloadLimit pins that the leader validates a
// forwarded proposal against its own payload limit, as the host validates a
// local one. Replica 1 is configured with the default limits; replicas 2 and
// 3 with a smaller one, all with Snappy entry compression. Replica 1, a
// follower, forwards a payload above the leader's limit. Afterwards no
// replica reports a failed shard and a later proposal is applied everywhere.
func TestForwardedProposal_PayloadLimit(t *testing.T) {
	const smallLimit = 64 * 1024

	cluster := newTestCluster(t, 3)
	defer cluster.close()

	trackers := cluster.startShardWithConfig(forwardedLimitShard, func(shardID, replicaID uint64) config.Config {
		cfg := testShardConfig(shardID, replicaID)
		cfg.EntryCompressionType = config.Snappy
		if replicaID != 1 {
			cfg.MaxProposalPayloadSize = smallLimit
			cfg.MaxEntrySize = smallLimit
		}
		return cfg
	})
	leaderIdx := cluster.waitForClusterLeader(forwardedLimitShard, leaderElectionTimeout)
	if leaderIdx == 0 {
		transferLeadershipTo(t, cluster, forwardedLimitShard, 1, failoverTimeout)
	}
	proposeAndWait(t, cluster, trackers, forwardedLimitShard, "warmup", "ok")

	// Replica 1 must be a follower that knows the leader, so its Propose is
	// forwarded rather than refused for want of one.
	forwarder := cluster.hosts[0]
	waitForCondition(t, failoverTimeout, "replica 1 follows a known leader", func() bool {
		info, err := forwarder.ShardInfo(forwardedLimitShard)
		if err != nil || info.IsLeader {
			return false
		}
		id, known, err := forwarder.LeaderID(forwardedLimitShard)
		return err == nil && known && id != 1
	})

	// Compressible on purpose: the payload is above the leader's limit
	// before Snappy and below it after, so the outcome shows that the limit
	// applies to the uncompressed payload.
	big := applyorder.EncodeKVPut("forwarded-big", strings.Repeat("a", 2*smallLimit))
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	//quicraft:direct-propose replica 1 is chosen as the forwarding follower above
	_, err := forwarder.SyncPropose(ctx, forwardedLimitShard, big)
	cancel()
	if err == nil {
		t.Fatalf("forwarded payload above the leader's limit was acknowledged")
	}

	proposeAndWait(t, cluster, trackers, forwardedLimitShard, "after", "ok")
	waitForReplication(t, cluster, trackers, forwardedLimitShard, "after", "ok", defaultTimeout)

	for i, h := range cluster.hosts {
		info, err := h.ShardInfo(forwardedLimitShard)
		if err != nil {
			t.Fatalf("ShardInfo[%d]: %v", i, err)
		}
		if info.Health == quicraft.ShardError {
			t.Fatalf("replica %d reports a failed shard", i+1)
		}
		if v, ok := trackers[i].Get(forwardedLimitShard, uint64(i+1)).Get("forwarded-big"); ok {
			t.Fatalf("replica %d applied the refused payload (%d bytes)", i+1, len(v))
		}
	}
}

// TestForwardedProposal_SmallerFollowerLimitApplies pins that the limit that
// decides the apply path is the same on every replica. Replica 1, configured
// with the default limits, leads; replicas 2 and 3 have a smaller local
// MaxEntrySize, all with Snappy entry compression. The leader accepts a
// compressible payload above the followers' local limit; it commits, every
// replica applies it, and no replica reports a failed shard.
func TestForwardedProposal_SmallerFollowerLimitApplies(t *testing.T) {
	const smallLimit = 64 * 1024

	cluster := newTestCluster(t, 3)
	defer cluster.close()

	trackers := cluster.startShardWithConfig(forwardedLimitShard, func(shardID, replicaID uint64) config.Config {
		cfg := testShardConfig(shardID, replicaID)
		cfg.EntryCompressionType = config.Snappy
		if replicaID != 1 {
			cfg.MaxProposalPayloadSize = smallLimit
			cfg.MaxEntrySize = smallLimit
		}
		return cfg
	})
	if leaderIdx := cluster.waitForClusterLeader(forwardedLimitShard, leaderElectionTimeout); leaderIdx != 0 {
		transferLeadershipTo(t, cluster, forwardedLimitShard, 0, failoverTimeout)
	}
	proposeAndWait(t, cluster, trackers, forwardedLimitShard, "warmup", "ok")

	leader := cluster.hosts[0]
	waitForCondition(t, failoverTimeout, "replica 1 leads", func() bool {
		info, err := leader.ShardInfo(forwardedLimitShard)
		return err == nil && info.IsLeader
	})

	value := strings.Repeat("a", 2*smallLimit)
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	//quicraft:direct-propose replica 1 is chosen as the large-limit leader above
	_, err := leader.SyncPropose(ctx, forwardedLimitShard, applyorder.EncodeKVPut("leader-big", value))
	cancel()
	if err != nil {
		t.Fatalf("leader refused a payload within its own limit: %v", err)
	}
	waitForReplication(t, cluster, trackers, forwardedLimitShard, "leader-big", value, defaultTimeout)

	proposeAndWait(t, cluster, trackers, forwardedLimitShard, "after", "ok")
	waitForReplication(t, cluster, trackers, forwardedLimitShard, "after", "ok", defaultTimeout)
	for i, h := range cluster.hosts {
		info, err := h.ShardInfo(forwardedLimitShard)
		if err != nil {
			t.Fatalf("ShardInfo[%d]: %v", i, err)
		}
		if info.Health == quicraft.ShardError {
			t.Fatalf("replica %d reports a failed shard", i+1)
		}
	}
}
