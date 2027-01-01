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
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// rejoinReplica is the rejoin example of docs/multi-group-host/engineering.md
// (quorum-loss recovery, step 6): its body makes the example's calls in the
// example's order, and TestRejoinExample_AddsTheJoinerUnderItsNewReplicaID runs it.
func rejoinReplica(ctx context.Context, leader, joiner *Host, shardID uint64, joinerAddr string,
	members map[uint64]string, create sm.CreateFunc, cfg config.Config) error {
	members[9] = joiner.NodeIdentity() // members: replica ID -> identity of every member
	cfg.ReplicaID = 9
	cfg.MemberIdentities = maps.Clone(members)
	// Start the joiner first: the add waits until it has caught up.
	if err := joiner.StartShard(nil, true, create, cfg); err != nil {
		return err
	}
	// Not nil: leave the joiner running, read the membership, and make this
	// call again unless replica 9 is a voter.
	return leader.SyncRequestAddNodeWithIdentity(ctx, shardID, 9, joinerAddr, members[9], 0)
}

// TestRejoinExample_AddsTheJoinerUnderItsNewReplicaID runs the documented
// rejoin example: a replica added under replica ID 9 starts as replica 9 and
// every member lists it.
func TestRejoinExample_AddsTheJoinerUnderItsNewReplicaID(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	c := newRejoinExampleCluster(ctx, t)
	members := map[uint64]string{1: c.hosts[0].NodeIdentity()}
	// cfg is the joiner's shard config before the example sets its replica ID
	// and identities: the replica ID it holds here is not the joiner's.
	cfg := testShardConfig(removeDataShard, 1)
	err := rejoinReplica(ctx, c.hosts[0], c.hosts[1], removeDataShard, c.addrs[1],
		members, kv.NewMemoryCreateFunc(), cfg)
	if errors.Is(err, ErrCatchUp) {
		// The joiner runs and is an observer: only the add is made again.
		addRunningVoter(ctx, t, c.hosts[0], removeDataShard, 9, c.addrs[1], members[9])
	} else if err != nil {
		t.Fatalf("rejoin example: %v", err)
	}
	if got := c.replicaOf(1); got != 9 {
		t.Fatalf("the joiner runs replica %d, want 9", got)
	}
	c.waitRejoinedListed(ctx)
}

// TestRejoinExample_StartsTheJoinerWhenTheAddMayHaveCommitted runs the example
// with an add whose deadline passes before raft takes its first change, which
// commits after that: the example returns the add's error with the joiner
// running as an observer. The same call then makes it a voter, and the two
// members commit a proposal together.
func TestRejoinExample_StartsTheJoinerWhenTheAddMayHaveCommitted(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	c := newRejoinExampleCluster(ctx, t)
	leader := c.hosts[0]
	ns, err := leader.getNode(removeDataShard)
	if err != nil {
		t.Fatalf("getNode: %v", err)
	}
	expired := false
	testHookBeforeConfigChangeDeliver = func(cc proto.ConfigChange) {
		if cc.ReplicaID != 9 {
			return
		}
		testHookBeforeConfigChangeDeliver = nil
		expired = true
		// Fail the caller as its deadline does; the entry is delivered after.
		leader.sweepPendingProposals(ns, time.Now().Add(time.Hour))
	}
	t.Cleanup(func() { testHookBeforeConfigChangeDeliver = nil })

	members := map[uint64]string{1: leader.NodeIdentity()}
	err = rejoinReplica(ctx, leader, c.hosts[1], removeDataShard, c.addrs[1],
		members, kv.NewMemoryCreateFunc(), testShardConfig(removeDataShard, 1))
	if !expired {
		t.Fatal("the add never reached the hook that expires it")
	}
	if !errors.Is(err, ErrTimeout) || !MaybeApplied(err) {
		t.Fatalf("rejoin example = %v, want the add's ErrTimeout with MaybeApplied true", err)
	}
	if got := c.replicaOf(1); got != 9 {
		t.Fatalf("the joiner runs replica %d, want 9", got)
	}
	awaitLocalMembership(ctx, t, leader, removeDataShard, isObserver(9))
	addRunningVoter(ctx, t, leader, removeDataShard, 9, c.addrs[1], members[9])
	// With replica 9 a voter the quorum is both hosts.
	c.waitRejoinedListed(ctx)
	c.waitServing(ctx, []int{0, 1})
}

// newRejoinExampleCluster starts the shard on host 0 as its only member and
// returns once it commits.
func newRejoinExampleCluster(ctx context.Context, t *testing.T) *removeDataCluster {
	t.Helper()
	c := newRemoveDataClusterWith(t, nil)
	scfg := testShardConfig(removeDataShard, 1)
	// The leader gives a joiner up after an election timeout. A long one lets
	// the example's first add succeed on most loaded machines; the tests make
	// the add again when it does not.
	scfg.ElectionRTT = 100
	scfg.MemberIdentities = map[uint64]string{1: c.hosts[0].NodeIdentity()}
	if err := c.hosts[0].StartShard(map[uint64]string{1: c.addrs[0]}, false,
		kv.NewMemoryCreateFunc(), scfg); err != nil {
		t.Fatalf("StartShard(alone): %v", err)
	}
	c.waitServing(ctx, []int{0})
	return c
}

// waitRejoinedListed returns once hosts 0 and 1 both list replica 9.
func (c *removeDataCluster) waitRejoinedListed(ctx context.Context) {
	c.t.Helper()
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
