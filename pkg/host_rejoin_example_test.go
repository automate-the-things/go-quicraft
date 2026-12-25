// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// rejoinReplica is the rejoin example of docs/multi-group-host/engineering.md
// (quorum-loss recovery, step 6): its body makes the example's calls in the
// example's order, and TestRejoinExample_AddsTheJoinerUnderItsNewReplicaID runs it.
func rejoinReplica(ctx context.Context, leader, joiner *Host, shardID uint64, joinerAddr string,
	members map[uint64]string, create sm.CreateFunc, cfg config.Config) error {
	members[9] = joiner.NodeIdentity() // members: replica ID -> identity of every member
	addErr := leader.SyncRequestAddNodeWithIdentity(ctx, shardID, 9, joinerAddr, members[9], 0)
	if addErr != nil && !MaybeApplied(addErr) {
		return addErr // refused: this call changed nothing
	}
	// The add committed, or it may have: start the joiner in both cases.
	cfg.ReplicaID = 9
	cfg.MemberIdentities = maps.Clone(members)
	if err := joiner.StartShard(nil, true, create, cfg); err != nil {
		return errors.Join(err, addErr)
	}
	return addErr // not nil: reconcile the membership before any other add
}

// TestRejoinExample_AddsTheJoinerUnderItsNewReplicaID runs the documented
// rejoin example: a replica added under replica ID 9 starts as replica 9 and
// every member lists it.
func TestRejoinExample_AddsTheJoinerUnderItsNewReplicaID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	c := newRemoveDataClusterWith(t, nil)
	scfg := testShardConfig(removeDataShard, 1)
	scfg.MemberIdentities = map[uint64]string{1: c.hosts[0].NodeIdentity()}
	if err := c.hosts[0].StartShard(map[uint64]string{1: c.addrs[0]}, false,
		kv.NewMemoryCreateFunc(), scfg); err != nil {
		t.Fatalf("StartShard(alone): %v", err)
	}
	c.waitServing(ctx, []int{0})

	members := map[uint64]string{1: c.hosts[0].NodeIdentity()}
	// cfg is the joiner's shard config before the example sets its replica ID
	// and identities: the replica ID it holds here is not the joiner's.
	cfg := testShardConfig(removeDataShard, 1)
	if err := rejoinReplica(ctx, c.hosts[0], c.hosts[1], removeDataShard, c.addrs[1],
		members, kv.NewMemoryCreateFunc(), cfg); err != nil {
		t.Fatalf("rejoin example: %v", err)
	}
	if got := c.replicaOf(1); got != 9 {
		t.Fatalf("the joiner runs replica %d, want 9", got)
	}
	var last error
	for {
		done := true
		for _, i := range []int{0, 1} {
			m, err := c.membershipOf(ctx, i)
			if err != nil {
				last, done = err, false
				break
			}
			if _, ok := m.Nodes[9]; !ok {
				last, done = fmt.Errorf("host %d does not list replica 9", i), false
				break
			}
		}
		if done {
			return
		}
		c.pollTick(ctx, "replica 9 listed on hosts 0 and 1", last)
	}
}
