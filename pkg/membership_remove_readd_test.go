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

package quicraft

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// Remove a follower, then re-add the same replica ID: the add fails with ErrNodeRemoved and the shard keeps committing.

const removeReaddShard uint64 = 1

type removeReaddCluster struct {
	t     *testing.T
	hosts []*Host
	addrs map[uint64]string
	ids   map[uint64]string
}

func newRemoveReaddCluster(t *testing.T) *removeReaddCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &removeReaddCluster{t: t, addrs: make(map[uint64]string, 3), ids: make(map[uint64]string, 3)}
	t.Cleanup(func() {
		for _, h := range c.hosts {
			h.Close()
		}
	})
	for i := range 3 {
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  5,
			DeploymentID:    1,
			NoSyncWAL:       true,
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		c.addrs[uint64(i+1)] = h.RaftAddress()
		c.ids[uint64(i+1)] = h.NodeIdentity()
	}
	for i, h := range c.hosts {
		scfg := testShardConfig(removeReaddShard, uint64(i+1))
		scfg.MemberIdentities = c.ids
		if err := h.StartShard(c.addrs, false, testCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	return c
}

// leader returns the replica ID and Host of the current leader, waiting
// across an election.
func (c *removeReaddCluster) leader() (uint64, *Host) {
	c.t.Helper()
	var id uint64
	var lh *Host
	if !waitUntil(20*time.Second, func() bool {
		for i, h := range c.hosts {
			info, err := h.ShardInfo(removeReaddShard)
			if err == nil && info.IsLeader {
				id, lh = uint64(i+1), h
				return true
			}
		}
		return false
	}) {
		c.t.Fatal("the shard never elected a leader")
	}
	return id, lh
}

// propose commits one entry through whichever replica leads, retrying across
// an election, and returns the replica that completed it.
func (c *removeReaddCluster) propose(tag string) uint64 {
	c.t.Helper()
	var id uint64
	var lastErr error
	if waitUntil(20*time.Second, func() bool {
		var h *Host
		id, h = c.leader()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, lastErr = h.SyncPropose(ctx, removeReaddShard, []byte(tag))
		return lastErr == nil
	}) {
		return id
	}
	c.t.Fatalf("proposal %q never committed: %v", tag, lastErr)
	return 0
}

func (c *removeReaddCluster) lastApplied(replicaID uint64) (uint64, error) {
	info, err := c.hosts[replicaID-1].ShardInfo(removeReaddShard)
	if err != nil {
		return 0, err
	}
	return info.LastApplied, nil
}

// mustLastApplied returns replicaID's LastApplied and fails the test on any
// ShardInfo error.
func (c *removeReaddCluster) mustLastApplied(replicaID uint64) uint64 {
	c.t.Helper()
	got, err := c.lastApplied(replicaID)
	if err != nil {
		c.t.Fatalf("ShardInfo(replica %d): %v", replicaID, err)
	}
	return got
}

// checkRemovedNotPast fails the test unless the removed replica reports a
// LastApplied at or below bound, or ErrShardNotFound because its node has
// stopped.
func (c *removeReaddCluster) checkRemovedNotPast(removed, bound uint64, when string) {
	c.t.Helper()
	got, err := c.lastApplied(removed)
	switch {
	case errors.Is(err, ErrShardNotFound):
	case err != nil:
		c.t.Fatalf("ShardInfo(removed replica %d) %s: %v", removed, when, err)
	case got > bound:
		c.t.Fatalf("removed replica %d applied index %d %s, past the bound %d read after its removal",
			removed, got, when, bound)
	}
}

// membership reads the shard's membership linearizably from its current
// leader. A membership change can start an election, so the host that was
// leader may answer ErrNotLeader with the leader unknown: wait for a known
// leader and retry until ctx's deadline.
func (c *removeReaddCluster) membership(ctx context.Context) *Membership {
	c.t.Helper()
	for {
		_, lh := c.leader()
		m, err := lh.SyncGetShardMembership(ctx, removeReaddShard)
		if err == nil {
			return m
		}
		// A newly elected leader answers ErrReadIndexNotReady until it
		// commits its first entry of the term; retry it like ErrNotLeader.
		retryable := errors.Is(err, ErrNotLeader) || errors.Is(err, ErrReadIndexNotReady)
		if !retryable || ctx.Err() != nil {
			c.t.Fatalf("SyncGetShardMembership: %v", err)
		}
		select {
		case <-ctx.Done():
			c.t.Fatalf("SyncGetShardMembership: %v (last error %v)", ctx.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func TestRemoveReadd_RemovedReplicaStopsServingAndItsIDCannotBeAddedBack(t *testing.T) {
	c := newRemoveReaddCluster(t)
	for i := range 3 {
		c.propose(fmt.Sprintf("before-%d", i))
	}

	leaderID, lh := c.leader()
	removed := leaderID%3 + 1 // a follower

	// The initial proposals commit on two of three replicas, so the chosen
	// follower may not have applied anything yet: wait until it has caught up
	// with the leader, so a stalled follower cannot pass the later
	// upper-bound checks at LastApplied 0.
	beforeRemoval := c.mustLastApplied(leaderID)
	if beforeRemoval == 0 {
		t.Fatalf("leader %d has applied nothing after the initial proposals", leaderID)
	}
	if !waitUntil(10*time.Second, func() bool {
		return c.mustLastApplied(removed) >= beforeRemoval
	}) {
		t.Fatalf("follower %d did not apply up to %d before its removal", removed, beforeRemoval)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// Leadership can move between the leader lookup and the request (an
	// election under load): a not-leader answer means the request was not
	// proposed, so re-resolve the current leader and ask it instead.
	accepter := leaderID
	for {
		err := lh.SyncRequestRemoveNode(ctx, removeReaddShard, removed, 0)
		if err == nil {
			break
		}
		if !errors.Is(err, ErrNotLeader) || ctx.Err() != nil {
			t.Fatalf("SyncRequestRemoveNode(%d) on leader %d: %v", removed, accepter, err)
		}
		t.Logf("SyncRequestRemoveNode(%d) on %d: %v; re-resolving the leader", removed, accepter, err)
		accepter, lh = c.leader()
	}

	m := c.membership(ctx)
	if _, ok := m.Nodes[removed]; ok {
		t.Fatalf("membership still lists removed replica %d as a voter: %v", removed, m.Nodes)
	}
	if _, ok := m.Removed[removed]; !ok {
		t.Fatalf("membership does not record replica %d as removed: %v", removed, m.Removed)
	}
	if len(m.Nodes) != 2 {
		t.Fatalf("membership has %d voters after the removal, want 2: %v", len(m.Nodes), m.Nodes)
	}
	survivors := make([]uint64, 0, 2)
	for id := uint64(1); id <= 3; id++ {
		if id != removed {
			survivors = append(survivors, id)
		}
	}
	if !waitUntil(10*time.Second, func() bool {
		for _, id := range survivors {
			local, err := c.hosts[id-1].ShardMembership(removeReaddShard)
			if err != nil {
				t.Fatalf("ShardMembership(replica %d): %v", id, err)
			}
			if _, ok := local.Removed[removed]; !ok {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the remaining replicas %v did not both apply the removal of %d", survivors, removed)
	}
	// The removed replica may lead until it learns that its removal committed.
	// Once both others applied this marker, it cannot win a vote without it; if
	// it has the marker, it led it and stepped down on committing its removal.
	via := c.propose("bound")
	// The waits above have limits of their own and can outlast ctx, so the
	// retries get a deadline that starts here.
	markerCtx, markerCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer markerCancel()
	for via == removed {
		if markerCtx.Err() != nil {
			t.Fatalf("removed replica %d still completes proposals: %v", removed, markerCtx.Err())
		}
		via = c.propose("bound")
	}
	bound := c.mustLastApplied(via)
	if !waitUntil(10*time.Second, func() bool {
		for _, id := range survivors {
			if c.mustLastApplied(id) < bound {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the remaining replicas did not apply up to the bound %d", bound)
	}

	for i := range 3 {
		c.propose(fmt.Sprintf("between-%d", i))
	}
	if !waitUntil(10*time.Second, func() bool {
		for _, id := range survivors {
			if c.mustLastApplied(id) <= bound {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("the remaining replicas did not apply past the bound %d", bound)
	}
	c.checkRemovedNotPast(removed, bound, "while the survivors advanced")

	// The waits since the removal can outlast ctx, and an ended context would
	// hide ErrNodeRemoved behind a timeout: the re-add phase has its own.
	readdCtx, readdCancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer readdCancel()
	// The removed replica may still report itself as leader: ask a remaining
	// one, and re-resolve the leader on a not-leader answer.
	var err error
	for {
		var id uint64
		id, lh = c.leader()
		err = ErrNotLeader
		if id != removed {
			err = lh.SyncRequestAddNode(readdCtx, removeReaddShard, removed, c.addrs[removed], 0)
		}
		if !errors.Is(err, ErrNotLeader) || readdCtx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !errors.Is(err, ErrNodeRemoved) {
		t.Fatalf("SyncRequestAddNode(%d) after its removal = %v, want ErrNodeRemoved", removed, err)
	}

	m = c.membership(readdCtx)
	if _, ok := m.Nodes[removed]; ok {
		t.Fatalf("refused add still put replica %d back in the membership: %v", removed, m.Nodes)
	}
	for i := range 3 {
		c.propose(fmt.Sprintf("after-%d", i))
	}
	c.checkRemovedNotPast(removed, bound, "after the refused add")
}
