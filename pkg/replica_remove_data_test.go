// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/test/netport"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// removeDataCluster is three in-process hosts on loopback mTLS, each with its
// own on-disk WAL, running one shard.
type removeDataCluster struct {
	t     *testing.T
	ca    *testpki.CA
	hosts []*Host
	cfgs  []config.HostConfig
	addrs []string
}

const removeDataShard = 1

func newRemoveDataCluster(t *testing.T, opts ...HostOption) *removeDataCluster {
	t.Helper()
	return newRemoveDataClusterWith(t, nil, opts...)
}

// newRemoveDataClusterWith is newRemoveDataCluster with perHost, when not nil,
// adding host i's own options (a LogDB wrapper, say) after opts.
func newRemoveDataClusterWith(t *testing.T, perHost func(i int, cfg config.HostConfig) []HostOption, opts ...HostOption) *removeDataCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &removeDataCluster{t: t, ca: ca}
	for i := range 3 {
		addr := netport.MustReserveUDP(t.Fatalf)
		cfg := testHostConfig(t)
		// testHostConfig's 1 ms RTT gives a ~10 ms election timeout, which
		// churns elections on a loaded 2-CPU -race runner. Use the RTT the
		// other multi-host cluster tests use.
		cfg.RTTMillisecond = 10
		cfg.RaftAddress = addr
		cfg.ListenAddress = addr
		cfg.TransportConfig.MTLSConfig = leaves[i]
		cfg.ShutdownTimeout = 2 * time.Second
		hopts := append([]HostOption{WithoutEncryption()}, opts...)
		if perHost != nil {
			hopts = append(hopts, perHost(i, cfg)...)
		}
		h, err := NewHost(cfg, hopts...)
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		t.Cleanup(func() { _ = h.Close() })
		c.hosts = append(c.hosts, h)
		c.cfgs = append(c.cfgs, cfg)
		c.addrs = append(c.addrs, addr)
	}
	return c
}

// shardConfig is replica i+1's shard config; the same value restarts it.
func (c *removeDataCluster) shardConfig(replicaID uint64) config.Config {
	scfg := testShardConfig(removeDataShard, replicaID)
	scfg.MemberIdentities = map[uint64]string{}
	for i, h := range c.hosts {
		scfg.MemberIdentities[uint64(i+1)] = h.NodeIdentity()
	}
	return scfg
}

func (c *removeDataCluster) members() map[uint64]string {
	m := map[uint64]string{}
	for i, a := range c.addrs {
		m[uint64(i+1)] = a
	}
	return m
}

// leader returns the index of the host leading the shard, polling until the
// live hosts agree on one.
// replicaOf is the replica ID host i runs (0 when it runs none).
func (c *removeDataCluster) replicaOf(i int) uint64 {
	v, ok := c.hosts[i].nodes.Load(uint64(removeDataShard))
	if !ok {
		return 0
	}
	ns, ok := v.(*nodeState)
	if !ok || ns.stopped.Load() {
		return 0
	}
	return ns.replicaID
}

// propose commits n entries through the leader among live, retrying across a
// leader change; a failure means the live replicas stopped serving.
// waitHashMatch waits until host i's state machine hash equals the leader's
// at the same applied index.
// pollTick waits for one poll interval or for ctx to end, and fails the test
// with what it was waiting for when ctx ends first.
func (c *removeDataCluster) pollTick(ctx context.Context, what string, last error) {
	c.t.Helper()
	select {
	case <-ctx.Done():
		c.t.Fatalf("waiting for %s: %v (last error: %v)", what, ctx.Err(), last)
	case <-time.After(10 * time.Millisecond):
	}
}

// waitServing returns once a replica among live is leader and a proposal
// through it commits, bounded by ctx rather than a fixed deadline: a loaded
// machine can take far longer than one proposal timeout to elect a leader.
func (c *removeDataCluster) waitServing(ctx context.Context, live []int) {
	c.t.Helper()
	var last error
	for k := 0; ; k++ {
		for _, i := range live {
			id, ok, err := c.hosts[i].LeaderID(removeDataShard)
			if err != nil || !ok || id == 0 {
				continue
			}
			for _, j := range live {
				if c.replicaOf(j) != id {
					continue
				}
				actx, cancel := context.WithTimeout(ctx, 3*time.Second)
				_, err := c.hosts[j].SyncPropose(actx, removeDataShard, []byte(fmt.Sprintf("set:serving-%d=%d", k, k)))
				cancel()
				if err == nil {
					return
				}
				last = err
			}
		}
		c.pollTick(ctx, fmt.Sprintf("a leader serving proposals among %v", live), last)
	}
}

// membershipOf reads host i's linearizable view of the shard's membership.
func (c *removeDataCluster) membershipOf(ctx context.Context, i int) (*Membership, error) {
	actx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return c.hosts[i].SyncGetShardMembership(actx, removeDataShard)
}

// waitRemovedEverywhere returns once every replica in live reads a
// membership without id, with the read confirmed by the current leader: the
// removal is then applied on the leader, so it holds no pending membership
// change and a following add is not rejected for one.
func (c *removeDataCluster) waitRemovedEverywhere(ctx context.Context, live []int, id uint64) {
	c.t.Helper()
	var last error
	for {
		done := true
		for _, i := range append([]int{c.leaderCtx(ctx, live)}, live...) {
			m, err := c.membershipOf(ctx, i)
			if err != nil {
				last, done = err, false
				break
			}
			if _, ok := m.Nodes[id]; ok {
				last, done = fmt.Errorf("host %d still lists replica %d", i, id), false
				break
			}
		}
		if done {
			return
		}
		c.pollTick(ctx, fmt.Sprintf("replica %d removed on %v", id, live), last)
	}
}

// leaderCtx returns the index of the replica among live that a live host
// reports as leader, polling until one does or ctx ends.
func (c *removeDataCluster) leaderCtx(ctx context.Context, live []int) int {
	c.t.Helper()
	var last error
	for {
		for _, i := range live {
			id, ok, err := c.hosts[i].LeaderID(removeDataShard)
			if err != nil {
				last = fmt.Errorf("host %d LeaderID: %w", i, err)
				continue
			}
			if !ok || id == 0 {
				if last == nil {
					last = fmt.Errorf("host %d knows no leader", i)
				}
				continue
			}
			for _, j := range live {
				if c.replicaOf(j) == id {
					return j
				}
			}
			last = fmt.Errorf("host %d reports leader %d, not among hosts %v", i, id, live)
		}
		c.pollTick(ctx, fmt.Sprintf("a leader among hosts %v", live), last)
	}
}

// commitCtx proposes cmd through the current leader until it commits,
// bounded by ctx. A leadership move (ErrNotLeader, ErrDropped), a refusal
// (ErrRejected) or an attempt that outlived its own bound is retried; any
// other error fails the test.
func (c *removeDataCluster) commitCtx(ctx context.Context, live []int, cmd []byte) {
	c.t.Helper()
	err := retryAttempts(ctx, 5*time.Second,
		func() int { return c.leaderCtx(ctx, live) },
		func(actx context.Context, l int) error {
			_, err := c.hosts[l].SyncPropose(actx, removeDataShard, cmd)
			return err
		})
	if err != nil {
		c.t.Fatalf("replicas %v stopped serving: propose %q: %v", live, cmd, err)
	}
}

// retryAttempts runs attempt until it returns nil, bounded by ctx. Each
// attempt gets its own deadline of per, started after pick chooses the
// replica it goes through, so a slow election does not use up the
// attempt's bound and an attempt that outlived its bound is followed by
// one with a fresh bound. It returns the first error attemptRetryable
// refuses, or, once ctx ends, ctx's error wrapping the last attempt's.
func retryAttempts(ctx context.Context, per time.Duration, pick func() int,
	attempt func(actx context.Context, lead int) error) error {
	for {
		lead := pick()
		actx, cancel := context.WithTimeout(ctx, per)
		err := attempt(actx, lead)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		}
		if !attemptRetryable(ctx, err) {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// attemptRetryable reports whether err, returned by one bounded attempt,
// may be retried: a leadership move (ErrNotLeader, ErrDropped), a refusal
// (ErrRejected), a read before a new leader committed in its term
// (ErrReadIndexNotReady), a new voter the leader gave up on
// (ErrVoterNotCaughtUp: a loaded machine can take longer than the election
// timeout to connect it, and the next add goes on from the observer), or the
// attempt's own deadline (ErrTimeout or context.DeadlineExceeded) while the
// parent ctx is still live.
func attemptRetryable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	return errors.Is(err, ErrNotLeader) || errors.Is(err, ErrRejected) ||
		errors.Is(err, ErrDropped) || errors.Is(err, ErrTimeout) ||
		errors.Is(err, ErrReadIndexNotReady) ||
		errors.Is(err, ErrVoterNotCaughtUp) ||
		errors.Is(err, context.DeadlineExceeded)
}

// TestRetryAttempts_DeadlineErrorsGetFreshAttempt proves an attempt that
// ends in its own deadline (context.DeadlineExceeded from the attempt's
// bound, or ErrTimeout) is retried while the parent is live, and that the
// retry runs under a fresh bound: commitCtx and changeMembership must not
// stop at a slow attempt.
func TestRetryAttempts_DeadlineErrorsGetFreshAttempt(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	calls := 0
	err := retryAttempts(ctx, 20*time.Millisecond, func() int { return 7 },
		func(actx context.Context, lead int) error {
			calls++
			if lead != 7 {
				t.Fatalf("attempt %d through %d, want the picked 7", calls, lead)
			}
			if err := actx.Err(); err != nil {
				t.Fatalf("attempt %d started with an ended bound: %v", calls, err)
			}
			switch calls {
			case 1:
				<-actx.Done()
				return actx.Err()
			case 2:
				return fmt.Errorf("propose: %w", ErrTimeout)
			case 3:
				return ErrReadIndexNotReady
			}
			return nil
		})
	if err != nil {
		t.Fatalf("retryAttempts = %v, want nil", err)
	}
	if calls != 4 {
		t.Fatalf("attempts = %d, want 4 (three deadline-class failures, then success)", calls)
	}
}

// TestRetryAttempts_ExpiredParentStops proves retries stop once the parent
// ends: a parent deadline that passes while attempts keep timing out, and a
// parent cancelled during an attempt, each end the loop with the parent's
// error wrapping the last attempt's.
func TestRetryAttempts_ExpiredParentStops(t *testing.T) {
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		calls := 0
		err := retryAttempts(ctx, time.Hour, func() int { return 0 },
			func(context.Context, int) error { calls++; return ErrTimeout })
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ErrTimeout) {
			t.Fatalf("retryAttempts = %v, want the parent's DeadlineExceeded wrapping ErrTimeout", err)
		}
		if ctx.Err() == nil {
			t.Fatal("retryAttempts returned before the parent ended")
		}
		if calls == 0 {
			t.Fatal("no attempt ran")
		}
	})
	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		calls := 0
		err := retryAttempts(ctx, time.Hour, func() int { return 0 },
			func(actx context.Context, _ int) error {
				calls++
				cancel()
				<-actx.Done()
				return actx.Err()
			})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("retryAttempts = %v, want context.Canceled", err)
		}
		if calls != 1 {
			t.Fatalf("attempts = %d, want 1: a cancelled parent is not retried", calls)
		}
	})
	t.Run("not retryable", func(t *testing.T) {
		calls := 0
		err := retryAttempts(context.Background(), time.Hour, func() int { return 0 },
			func(context.Context, int) error { calls++; return ErrNodeAlreadyExists })
		if !errors.Is(err, ErrNodeAlreadyExists) || calls != 1 {
			t.Fatalf("retryAttempts = %v after %d attempts, want ErrNodeAlreadyExists after 1", err, calls)
		}
	})
}

// leaderMembership reads the shard's membership through the leader of the
// moment, bounded by ctx. A read that fails transiently (a leadership
// move, ErrReadIndexNotReady during an election, or the read's own
// deadline) is retried through a freshly selected leader; any other error
// fails the test.
func (c *removeDataCluster) leaderMembership(ctx context.Context, live []int) *Membership {
	c.t.Helper()
	var m *Membership
	err := retryAttempts(ctx, 3*time.Second,
		func() int { return c.leaderCtx(ctx, live) },
		func(actx context.Context, lead int) error {
			var err error
			m, err = c.hosts[lead].SyncGetShardMembership(actx, removeDataShard)
			return err
		})
	if err != nil {
		c.t.Fatalf("membership read through the leader of %v: %v", live, err)
	}
	return m
}

// changeMembership runs op, a membership change requested through the
// current leader, until the current leader's membership satisfies done.
// Each attempt has its own deadline, started after the leader is chosen.
// An error leaves the change's outcome unknown (it may still commit after
// its deadline), so membership is read through the leader of that moment,
// retrying a transient read failure, and op is resubmitted only after a
// successful read shows the change is still needed. A resubmission can
// then be refused for a change already made (ErrNodeAlreadyExists,
// ErrNodeNotFound): it is settled by the same read. onRejected, when set,
// runs after a refusal (ErrRejected) before the retry.
func (c *removeDataCluster) changeMembership(ctx context.Context, live []int, what string,
	op func(actx context.Context, lead int) error, done func(*Membership) bool, onRejected func()) {
	c.t.Helper()
	err := retryAttempts(ctx, 5*time.Second,
		func() int { return c.leaderCtx(ctx, live) },
		func(actx context.Context, lead int) error {
			err := op(actx, lead)
			if err == nil {
				return nil
			}
			if done(c.leaderMembership(ctx, live)) {
				return nil
			}
			if onRejected != nil && errors.Is(err, ErrRejected) && ctx.Err() == nil {
				onRejected()
			}
			return err
		})
	if err != nil {
		c.t.Fatalf("%s: %v", what, err)
	}
}

// proposeCtx commits n entries tagged tag, each bounded by ctx.
func (c *removeDataCluster) proposeCtx(ctx context.Context, live []int, tag string, n int) {
	c.t.Helper()
	for k := range n {
		c.commitCtx(ctx, live, []byte(fmt.Sprintf("set:%s-%d=%d", tag, k, k)))
	}
}

// waitMatchCtx returns once host i has applied the leader's index (and, with
// sameHash, holds the leader's state machine hash), bounded by ctx.
func (c *removeDataCluster) waitMatchCtx(ctx context.Context, i int, live []int, sameHash bool) {
	c.t.Helper()
	for {
		l := c.leaderCtx(ctx, live)
		lh, li, lok, lerr := c.hosts[l].StateMachineHash(removeDataShard)
		fh, fi, fok, ferr := c.hosts[i].StateMachineHash(removeDataShard)
		if lerr == nil && ferr == nil && lok && fok && li == fi && (!sameHash || lh == fh) {
			return
		}
		c.pollTick(ctx, fmt.Sprintf("host %d at the leader's state: leader (%d,%d,%v,%v) host (%d,%d,%v,%v)",
			i, lh, li, lok, lerr, fh, fi, fok, ferr), nil)
	}
}

// waitAppliedMatch waits until host i has applied the leader's index. It is
// waitHashMatch for a replica restarted from its own snapshot: the hashing
// state machine keeps its digest out of its snapshot, so such a replica
// reaches the leader's index with a digest of only the entries after it.
// replicaSnapshotDir is the snapshot directory StartShard creates for the
// replica on host i (the shard config sets no DataDir).
func (c *removeDataCluster) replicaSnapshotDir(i int, replicaID uint64) string {
	base := shardSnapshotBaseDir(c.cfgs[i].NodeHostDir, "", removeDataShard)
	return engine.ReplicaSnapshotDir(base, removeDataShard, replicaID)
}

type replicaLogState struct {
	first, length uint64
	term, commit  uint64
	bootstrapped  bool
}

func readReplicaLogState(t *testing.T, h *Host, replicaID uint64) replicaLogState {
	t.Helper()
	var s replicaLogState
	var err error
	if s.first, s.length, err = h.logdb.EntryRange(removeDataShard, replicaID); err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	st, _, err := h.logdb.ReadState(removeDataShard, replicaID)
	if err != nil && s.length > 0 {
		t.Fatalf("ReadState: %v", err)
	}
	s.term, s.commit = st.Term, st.Commit
	if _, s.bootstrapped, err = h.logdb.GetBootstrap(removeDataShard, replicaID); err != nil {
		t.Fatalf("GetBootstrap: %v", err)
	}
	return s
}

// TestSyncRemoveData_RefusesRunningRemovesStoppedReplica drives RemoveData and
// SyncRemoveData against a follower of a live three-replica shard: both refuse
// while it runs and leave its data alone; once stopped, SyncRemoveData drops
// its WAL data and retires its ID, and it rejoins under a new ID and catches
// up while the other two replicas keep serving.
func TestSyncRemoveData_RefusesRunningRemovesStoppedReplica(t *testing.T) {
	c := newRemoveDataCluster(t)
	for i, h := range c.hosts {
		if err := h.StartShard(c.members(), false, hashingCreateFunc, c.shardConfig(uint64(i+1))); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	// Every wait below is bounded by the test's own context and ends on an
	// event (a leader serving, a membership read), never on a fixed delay:
	// under -race on a loaded machine the cluster can take far longer than
	// one proposal timeout to elect its first leader.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	all := []int{0, 1, 2}
	c.waitServing(ctx, all)
	c.proposeCtx(ctx, all, "before", 10)

	leader := c.leaderCtx(ctx, all)
	f := (leader + 1) % 3
	fid := uint64(f + 1)
	var live []int
	for _, i := range all {
		if i != f {
			live = append(live, i)
		}
	}
	c.waitMatchCtx(ctx, f, all, true)
	fh := c.hosts[f]

	// A running follower is refused by both entry points, and its data stays.
	before := readReplicaLogState(t, fh, fid)
	if before.length == 0 || !before.bootstrapped {
		t.Fatalf("follower holds no WAL data before removal: %+v", before)
	}
	snapDir := c.replicaSnapshotDir(f, fid)
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("follower snapshot directory missing before removal: %v", err)
	}
	err := fh.SyncRemoveData(context.Background(), removeDataShard, fid)
	if !errors.Is(err, ErrShardNotStopped) {
		t.Fatalf("SyncRemoveData on a running replica = %v, want ErrShardNotStopped", err)
	}
	if err := fh.RemoveData(removeDataShard, fid); !errors.Is(err, ErrShardNotStopped) {
		t.Fatalf("RemoveData on a running replica = %v, want ErrShardNotStopped", err)
	}
	if after := readReplicaLogState(t, fh, fid); after.first != before.first ||
		after.length < before.length || after.term < before.term || !after.bootstrapped {
		t.Fatalf("a refused removal changed the running replica's WAL: before %+v after %+v", before, after)
	}
	if removed, err := fh.logdb.NodeRemoved(removeDataShard, fid); err != nil || removed {
		t.Fatalf("a refused removal retired the running replica: removed=%v err=%v", removed, err)
	}
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("a refused removal touched the snapshot directory: %v", err)
	}
	c.proposeCtx(ctx, all, "refused", 5)
	c.waitMatchCtx(ctx, f, all, true)

	// Stopped, the follower's data goes.
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}
	c.proposeCtx(ctx, live, "stopped", 5)
	if err := fh.SyncRemoveData(context.Background(), removeDataShard, fid); err != nil {
		t.Fatalf("SyncRemoveData on a stopped replica: %v", err)
	}
	if got := readReplicaLogState(t, fh, fid); got.length != 0 || got.bootstrapped || got.term != 0 || got.commit != 0 {
		t.Fatalf("the WAL still holds the removed replica's data: %+v", got)
	}
	if removed, err := fh.logdb.NodeRemoved(removeDataShard, fid); err != nil || !removed {
		t.Fatalf("the WAL does not report the replica removed: removed=%v err=%v", removed, err)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the removed replica's snapshot directory remains (stat err %v): %s", err, snapDir)
	}
	c.proposeCtx(ctx, live, "removed", 5)

	// The ID is retired (RemoveData's contract): the same config is refused.
	err = fh.StartShard(c.members(), false, hashingCreateFunc, c.shardConfig(fid))
	if !errors.Is(err, ErrReplicaRetired) {
		t.Fatalf("restart of a removed replica under its old ID = %v, want ErrReplicaRetired", err)
	}

	// It rejoins under a new ID from the same address and data directory and
	// catches up. The removed replica's key is tombstoned by the shard
	// (raft.ErrRemovedMemberIdentity), so the host restarts with a new one.
	// A leadership move can refuse the removal (or leave its commit unknown),
	// so it is retried until the current leader reads the replica gone.
	c.changeMembership(ctx, live, fmt.Sprintf("SyncRequestRemoveNode(%d)", fid),
		func(actx context.Context, lead int) error {
			return c.hosts[lead].SyncRequestRemoveNode(actx, removeDataShard, fid, 0)
		},
		func(m *Membership) bool { _, ok := m.Nodes[fid]; return !ok }, nil)
	// The add below is refused while the removal is a pending membership
	// change: wait until it is applied on the leader and every live replica.
	c.waitRemovedEverywhere(ctx, live, fid)
	if err := fh.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	rcfg := c.cfgs[f]
	rcfg.TransportConfig.MTLSConfig = c.ca.Leaves(t, 1)[0]
	fh, err = NewHost(rcfg, WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost(rejoin): %v", err)
	}
	t.Cleanup(func() { _ = fh.Close() })
	c.hosts[f] = fh
	// It starts before the add, which waits until it has caught up.
	newID := uint64(4)
	rejoin := testShardConfig(removeDataShard, newID)
	rejoin.MemberIdentities = map[uint64]string{newID: fh.NodeIdentity()}
	for _, i := range live {
		rejoin.MemberIdentities[uint64(i+1)] = c.hosts[i].NodeIdentity()
	}
	if err := fh.StartShard(nil, true, hashingCreateFunc, rejoin); err != nil {
		t.Fatalf("StartShard(join, %d): %v", newID, err)
	}
	// The removal can move leadership while the add is in flight; a
	// not-leader refusal may still commit, and a new leader holds the
	// removal as a pending change until it applies it (ErrRejected), so
	// retry, after a membership read, until it is a member.
	c.changeMembership(ctx, live, fmt.Sprintf("SyncRequestAddNodeWithIdentity(%d)", newID),
		func(actx context.Context, lead int) error {
			return c.hosts[lead].SyncRequestAddNodeWithIdentity(actx, removeDataShard, newID, c.addrs[f], fh.NodeIdentity(), 0)
		},
		func(m *Membership) bool { _, ok := m.Nodes[newID]; return ok },
		func() { c.waitRemovedEverywhere(ctx, live, fid) })
	c.proposeCtx(ctx, live, "rejoined", 5)
	c.waitMatchCtx(ctx, f, live, true)
}

// TestSyncRemoveData_RemovesSnapshotDirUnderDataDir: a replica whose shard
// roots its snapshot tree off Config.DataDir has that tree's replica
// directory removed, resolved from the bootstrap record after the replica
// has been stopped and unloaded.
func TestSyncRemoveData_RemovesSnapshotDirUnderDataDir(t *testing.T) {
	c := newRemoveDataCluster(t)
	dataDirs := make([]string, len(c.hosts))
	for i, h := range c.hosts {
		dataDirs[i] = t.TempDir()
		scfg := c.shardConfig(uint64(i + 1))
		scfg.DataDir = dataDirs[i]
		if err := h.StartShard(c.members(), false, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	const f = 1
	fid := uint64(f + 1)
	fh := c.hosts[f]
	snapDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dataDirs[f], removeDataShard), removeDataShard, fid)
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("snapshot directory missing before removal: %v", err)
	}
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}
	if err := fh.SyncRemoveData(context.Background(), removeDataShard, fid); err != nil {
		t.Fatalf("SyncRemoveData on a stopped replica: %v", err)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the removed replica's snapshot directory remains (stat err %v): %s", err, snapDir)
	}
}

// A replica started with join=true and a custom DataDir roots its snapshot
// tree under that DataDir; RemoveData must find it there, not under
// NodeHostDir, so the joined replica's snapshots do not outlive its removal.
func TestSyncRemoveData_RemovesJoinedReplicaSnapshotsUnderDataDir(t *testing.T) {
	c := newRemoveDataCluster(t)
	const f = 2
	fid := uint64(f + 1)
	dataDir := t.TempDir()
	for i, h := range c.hosts {
		scfg := c.shardConfig(uint64(i + 1))
		members, join := c.members(), false
		if i == f {
			scfg.DataDir = dataDir
			members, join = nil, true
		}
		if err := h.StartShard(members, join, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d] (join=%v): %v", i, join, err)
		}
	}
	fh := c.hosts[f]
	snapDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dataDir, removeDataShard), removeDataShard, fid)
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("joined replica's snapshot directory missing before removal: %v", err)
	}
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}
	if err := fh.SyncRemoveData(context.Background(), removeDataShard, fid); err != nil {
		t.Fatalf("SyncRemoveData on a stopped joined replica: %v", err)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the removed joined replica's snapshot directory remains under its "+
			"DataDir (stat err %v): %s", err, snapDir)
	}
}

// failRemoveAllFS is the OS snapshot filesystem whose first RemoveAll of the
// armed path fails with errInjectedRemoveAll and has no effect.
type failRemoveAllFS struct {
	osSnapshotFS
	mu     sync.Mutex
	target string
	fired  bool
}

var errInjectedRemoveAll = errors.New("injected RemoveAll failure")

func (f *failRemoveAllFS) arm(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.target = filepath.Clean(path)
}

func (f *failRemoveAllFS) RemoveAll(path string) error {
	f.mu.Lock()
	fail := !f.fired && f.target != "" && filepath.Clean(path) == f.target
	if fail {
		f.fired = true
	}
	f.mu.Unlock()
	if fail {
		return errInjectedRemoveAll
	}
	return f.osSnapshotFS.RemoveAll(path)
}

// A RemoveData whose snapshot removal fails must leave the removal
// retryable: it reports the error with the replica already retired (the
// retirement comes before any snapshot is touched) and its bootstrap record
// dropped, and keeps the durable removal intent that still locates the
// snapshot tree, so a second RemoveData removes the directory under the
// shard's DataDir and clears the intent.
func TestSyncRemoveData_RetriesAfterSnapshotRemovalFails(t *testing.T) {
	fsys := &failRemoveAllFS{}
	c := newRemoveDataCluster(t, withSnapshotFS(fsys))
	dataDirs := make([]string, len(c.hosts))
	for i, h := range c.hosts {
		dataDirs[i] = t.TempDir()
		scfg := c.shardConfig(uint64(i + 1))
		scfg.DataDir = dataDirs[i]
		if err := h.StartShard(c.members(), false, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	const f = 1
	fid := uint64(f + 1)
	fh := c.hosts[f]
	snapDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dataDirs[f], removeDataShard), removeDataShard, fid)
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("snapshot directory missing before removal: %v", err)
	}
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}

	fsys.arm(snapDir)
	if err := fh.RemoveData(removeDataShard, fid); !errors.Is(err, errInjectedRemoveAll) {
		t.Fatalf("RemoveData with a failing snapshot removal: err = %v, want %v",
			err, errInjectedRemoveAll)
	}
	// The replica is retired before its snapshots are touched, and the
	// durable intent names the directory the retry must still remove.
	removed, err := fh.logdb.NodeRemoved(removeDataShard, fid)
	if err != nil {
		t.Fatalf("NodeRemoved: %v", err)
	}
	if !removed {
		t.Fatal("RemoveData reached the snapshot removal without retiring the replica first")
	}
	intent := removeDataIntentFile(c.cfgs[f].NodeHostDir, removeDataShard, fid)
	if _, err := os.Stat(intent); err != nil {
		t.Fatalf("the failed snapshot removal left no removal intent at %s: %v", intent, err)
	}

	if err := fh.RemoveData(removeDataShard, fid); err != nil {
		t.Fatalf("RemoveData retry: %v", err)
	}
	if _, err := os.Stat(intent); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retried removal left its intent (stat err %v): %s", err, intent)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retried removal left the snapshot directory under the DataDir "+
			"(stat err %v): %s", err, snapDir)
	}
	removed, err = fh.logdb.NodeRemoved(removeDataShard, fid)
	if err != nil || !removed {
		t.Fatalf("after the retry NodeRemoved = %v (err %v), want true", removed, err)
	}
}

// removeDataIntentFile is where RemoveData records its removal intent for
// the replica, as the test expects it (NodeHostDir/remove-data).
func removeDataIntentFile(nodeHostDir string, shardID, replicaID uint64) string {
	return filepath.Join(nodeHostDir, "remove-data",
		fmt.Sprintf("shard-%d-replica-%d", shardID, replicaID))
}

// errInjectedRetire is the RemoveNodeData failure removeDataLogDB injects.
var errInjectedRetire = errors.New("injected RemoveNodeData failure")

// removeDataLogDB wraps the LogDB a host uses: RemoveNodeData fails
// failRetire times, and GetBootstrap reports no record while hideBootstrap
// is set (a replica joined, or imported into, before joins were recorded).
type removeDataLogDB struct {
	logdb.LogDB
	mu            sync.Mutex
	failRetire    int
	hideBootstrap bool
	// snapshotPath, when set, is the Filepath GetSnapshot reports.
	snapshotPath string
	// onRetire, when set, runs before each RemoveNodeData that is passed
	// through to the LogDB.
	onRetire func()
}

func (w *removeDataLogDB) GetSnapshot(shardID, replicaID uint64) (logdb.Snapshot, error) {
	w.mu.Lock()
	p := w.snapshotPath
	w.mu.Unlock()
	if p != "" {
		return logdb.Snapshot{Index: 1, Term: 1, Filepath: p}, nil
	}
	return w.LogDB.GetSnapshot(shardID, replicaID)
}

func (w *removeDataLogDB) setSnapshotPath(p string) {
	w.mu.Lock()
	w.snapshotPath = p
	w.mu.Unlock()
}

func (w *removeDataLogDB) RemoveNodeData(shardID, replicaID uint64) error {
	w.mu.Lock()
	onRetire := w.onRetire
	if w.failRetire > 0 {
		w.failRetire--
		w.mu.Unlock()
		return errInjectedRetire
	}
	w.mu.Unlock()
	if onRetire != nil {
		onRetire()
	}
	return w.LogDB.RemoveNodeData(shardID, replicaID)
}

func (w *removeDataLogDB) GetBootstrap(shardID, replicaID uint64) (logdb.Bootstrap, bool, error) {
	w.mu.Lock()
	hide := w.hideBootstrap
	w.mu.Unlock()
	if hide {
		return logdb.Bootstrap{}, false, nil
	}
	return w.LogDB.GetBootstrap(shardID, replicaID)
}

func (w *removeDataLogDB) set(failRetire int, hideBootstrap bool) {
	w.mu.Lock()
	w.failRetire, w.hideBootstrap = failRetire, hideBootstrap
	w.mu.Unlock()
}

// walWrapperFor returns a perHost option set giving host f a removeDataLogDB
// over its own WAL (opened where NewHost would open it) and storing the
// wrapper in *out.
func walWrapperFor(t *testing.T, f int, out **removeDataLogDB) func(int, config.HostConfig) []HostOption {
	return func(i int, cfg config.HostConfig) []HostOption {
		if i != f {
			return nil
		}
		wal, err := waldb.Open(cfg.WALDir)
		if err != nil {
			t.Fatalf("waldb.Open: %v", err)
		}
		*out = &removeDataLogDB{LogDB: wal}
		return []HostOption{WithLogDB(*out)}
	}
}

// TestSyncRemoveData_FailedRetirementKeepsCompactedSnapshot: a RemoveData
// whose retirement fails leaves the replica unretired, so it must also leave
// the snapshot its compacted log depends on; the replica then restarts.
func TestSyncRemoveData_FailedRetirementKeepsCompactedSnapshot(t *testing.T) {
	const f = 1
	fid := uint64(f + 1)
	var w *removeDataLogDB
	c := newRemoveDataClusterWith(t, walWrapperFor(t, f, &w))
	for i, h := range c.hosts {
		scfg := c.shardConfig(uint64(i + 1))
		scfg.CompactionOverhead = 10
		if err := h.StartShard(c.members(), false, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	// Every wait is bounded by the test's own context and ends on an event
	// (a leader that commits, the follower at the leader's state), never on
	// a fixed deadline: under -race on a loaded machine the first election
	// alone can outlast one proposal timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	all := []int{0, 1, 2}
	c.waitServing(ctx, all)
	c.proposeCtx(ctx, all, "before", 60)
	c.waitMatchCtx(ctx, f, all, true)
	fh := c.hosts[f]
	snapIndex, err := fh.SyncRequestSnapshot(ctx, removeDataShard, SnapshotOption{})
	if err != nil {
		t.Fatalf("SyncRequestSnapshot on the follower: %v", err)
	}
	if lr, err := fh.LogRange(removeDataShard); err != nil || lr.FirstIndex <= 1 {
		t.Fatalf("follower log after the snapshot at %d = %+v (err %v), want it compacted",
			snapIndex, lr, err)
	}
	snapDir := c.replicaSnapshotDir(f, fid)
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}

	w.set(1, false)
	if err := fh.RemoveData(removeDataShard, fid); !errors.Is(err, errInjectedRetire) {
		t.Fatalf("RemoveData with a failing retirement: err = %v, want %v", err, errInjectedRetire)
	}
	if removed, err := fh.logdb.NodeRemoved(removeDataShard, fid); err != nil || removed {
		t.Fatalf("after the failed retirement NodeRemoved = %v (err %v), want false", removed, err)
	}
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("a RemoveData that did not retire the replica deleted its snapshot "+
			"directory %s (stat err %v): its compacted log can no longer start", snapDir, err)
	}

	if err := fh.StartShard(c.members(), false, hashingCreateFunc, c.shardConfig(fid)); err != nil {
		t.Fatalf("StartShard of the unretired replica: %v", err)
	}
	c.waitMatchCtx(ctx, f, all, false)
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica (second): %v", err)
	}
	if err := fh.RemoveData(removeDataShard, fid); err != nil {
		t.Fatalf("RemoveData retry: %v", err)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the second RemoveData left the snapshot directory (stat err %v): %s", err, snapDir)
	}
}

// TestSyncRemoveData_RemovesImportedSnapshotUnderDataDir: a snapshot imported
// with WithImportDataDir for a replica this host never started (no bootstrap
// record) lives under that DataDir; RemoveData finds it from the LogDB
// snapshot record, removes it and retires the replica.
func TestSyncRemoveData_RemovesImportedSnapshotUnderDataDir(t *testing.T) {
	const shardID, replicaID uint64 = 7, 3
	const index uint64 = 900
	cfg := testHostConfig(t)
	real := memdb.New()
	db := &removeDataLogDB{LogDB: real}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()
	// The replica's only trace on this host: LogDB data without a bootstrap
	// record the host can read.
	if err := real.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{
		Addresses: map[uint64]string{replicaID: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	db.set(0, true)

	custom := t.TempDir()
	artifact := buildSnapshotArtifact(t, index, 5, 0, proto.Membership{},
		snapshotEnvelope([]byte("IMPORTED-UNDER-DATADIR")))
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact),
		WithImportDataDir(custom)); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	replicaDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(cfg.NodeHostDir, custom, shardID), shardID, replicaID)
	if _, err := os.Stat(replicaDir); err != nil {
		t.Fatalf("imported replica directory missing: %v", err)
	}

	if err := h.SyncRemoveData(context.Background(), shardID, replicaID); err != nil {
		t.Fatalf("SyncRemoveData: %v", err)
	}
	if _, err := os.Stat(replicaDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the imported snapshot under the DataDir survived the removal "+
			"(stat err %v): %s", err, replicaDir)
	}
	if removed, err := h.logdb.NodeRemoved(shardID, replicaID); err != nil || !removed {
		t.Fatalf("NodeRemoved = %v (err %v), want true", removed, err)
	}
}

// TestSyncRemoveData_RemovesPreRecordJoinedReplicaSnapshots: a replica joined
// with a custom DataDir before joins were recorded (no bootstrap record) took
// a snapshot; RemoveData finds its directory from the snapshot record.
func TestSyncRemoveData_RemovesPreRecordJoinedReplicaSnapshots(t *testing.T) {
	const f = 2
	fid := uint64(f + 1)
	var w *removeDataLogDB
	c := newRemoveDataClusterWith(t, walWrapperFor(t, f, &w))
	dataDir := t.TempDir()
	for i, h := range c.hosts {
		scfg := c.shardConfig(uint64(i + 1))
		members, join := c.members(), false
		if i == f {
			scfg.DataDir = dataDir
			members, join = nil, true
		}
		if err := h.StartShard(members, join, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d] (join=%v): %v", i, join, err)
		}
	}
	// Every wait is bounded by the test's own context and ends on an event
	// (a leader that commits, the follower at the leader's state), never on
	// a fixed deadline: under -race on a loaded machine the first election
	// alone can outlast one proposal timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	all := []int{0, 1, 2}
	c.waitServing(ctx, all)
	c.proposeCtx(ctx, all, "joined", 20)
	c.waitMatchCtx(ctx, f, all, true)
	fh := c.hosts[f]
	if _, err := fh.SyncRequestSnapshot(ctx, removeDataShard, SnapshotOption{}); err != nil {
		t.Fatalf("SyncRequestSnapshot on the joined replica: %v", err)
	}
	snapDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dataDir, removeDataShard), removeDataShard, fid)
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}

	w.set(0, true)
	if err := fh.SyncRemoveData(context.Background(), removeDataShard, fid); err != nil {
		t.Fatalf("SyncRemoveData on a pre-record joined replica: %v", err)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the pre-record joined replica's snapshots survived under its DataDir "+
			"(stat err %v): %s", err, snapDir)
	}
}

// TestReplicaSnapshotDirFromRecord: the helper finds the replica directory a
// snapshot record's Filepath lies in only when it is the layout StartShard
// creates for that shard and replica.
func TestReplicaSnapshotDirFromRecord(t *testing.T) {
	const shardID, replicaID uint64 = 5, 2
	root := filepath.Join(t.TempDir(), "data")
	dataDirLayout := engine.ReplicaSnapshotDir(shardSnapshotBaseDir("", root, shardID), shardID, replicaID)
	nhLayout := engine.ReplicaSnapshotDir(shardSnapshotBaseDir(root, "", shardID), shardID, replicaID)
	cases := []struct {
		name string
		path string
		want string
		ok   bool
	}{
		{"snapshot dir under a DataDir", filepath.Join(dataDirLayout, "snapshot-0000000384"), dataDirLayout, true},
		{"data file under a DataDir", filepath.Join(dataDirLayout, "snapshot-0000000384", "snapshot.dat"), dataDirLayout, true},
		{"the replica directory itself", dataDirLayout, dataDirLayout, true},
		{"NodeHostDir layout", filepath.Join(nhLayout, "snapshot-0000000001"), nhLayout, true},
		{"outside any replica layout", filepath.Join(root, "elsewhere", "snapshot.dat"), "", false},
		{"another replica", filepath.Join(root, "shard-5", "shard-5", "replica-9", "snapshot-1"), "", false},
		{"another shard", filepath.Join(root, "shard-6", "shard-6", "replica-2", "snapshot-1"), "", false},
		{"no shard base directory", filepath.Join(root, "x", "shard-5", "replica-2", "snapshot-1"), "", false},
		{"right replica, DataDir layout differs", filepath.Join(root, "shard-5", "x", "shard-5", "replica-2", "snapshot-1"), "", false},
		{"empty", "", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := replicaSnapshotDirFromRecord(tc.path, shardID, replicaID)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("replicaSnapshotDirFromRecord(%q) = (%q, %v), want (%q, %v)",
					tc.path, got, ok, tc.want, tc.ok)
			}
		})
	}
}

// TestSyncRemoveData_RefusesUnknownSnapshotLayout: with no bootstrap record,
// no intent and a snapshot record whose Filepath lies outside any replica
// layout, RemoveData cannot locate the snapshot directory. It refuses before
// anything is retired or recorded, rather than reporting a success that
// leaves the snapshots behind.
func TestSyncRemoveData_RefusesUnknownSnapshotLayout(t *testing.T) {
	const f = 1
	fid := uint64(f + 1)
	var w *removeDataLogDB
	c := newRemoveDataClusterWith(t, walWrapperFor(t, f, &w))
	for i, h := range c.hosts {
		scfg := c.shardConfig(uint64(i + 1))
		if i == f {
			scfg.DataDir = t.TempDir()
		}
		if err := h.StartShard(c.members(), false, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	fh := c.hosts[f]
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}

	stray := filepath.Join(t.TempDir(), "elsewhere", "snapshot.dat")
	w.set(0, true)
	w.setSnapshotPath(stray)
	err := fh.RemoveData(removeDataShard, fid)
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("RemoveData with an unknown snapshot layout: err = %v, want %v",
			err, ErrInvalidOperation)
	}
	var le *removeDataLayoutUnknownError
	if !errors.As(err, &le) {
		t.Fatalf("RemoveData error %v is not a *removeDataLayoutUnknownError", err)
	}
	if le.shardID != removeDataShard || le.replicaID != fid || le.filepath != stray {
		t.Fatalf("removeDataLayoutUnknownError = %+v, want shard %d replica %d filepath %q",
			*le, removeDataShard, fid, stray)
	}
	if removed, err := fh.logdb.NodeRemoved(removeDataShard, fid); err != nil || removed {
		t.Fatalf("after the refusal NodeRemoved = %v (err %v), want false", removed, err)
	}
	intent := removeDataIntentFile(c.cfgs[f].NodeHostDir, removeDataShard, fid)
	if _, err := os.Stat(intent); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused removal recorded an intent (stat err %v): %s", err, intent)
	}
}

// TestSyncRemoveData_RefusesSnapshotUnderOtherDataDir covers the upgrade
// sequence the merge base allowed: a replica snapshotted under DataDir A,
// then restarted under DataDir B, which recovered the snapshot from A but
// rewrote the bootstrap record to state B. Its snapshot record still points
// into A. RemoveData must not trust the bootstrap record alone: deleting B
// and retiring the replica would report success while the snapshot under A
// survives. It is refused before anything is retired, deleted or recorded.
func TestSyncRemoveData_RefusesSnapshotUnderOtherDataDir(t *testing.T) {
	const f = 1
	fid := uint64(f + 1)
	var w *removeDataLogDB
	c := newRemoveDataClusterWith(t, walWrapperFor(t, f, &w))
	dirA, dirB := t.TempDir(), t.TempDir()
	for i, h := range c.hosts {
		scfg := c.shardConfig(uint64(i + 1))
		if i == f {
			scfg.DataDir = dirB
		}
		if err := h.StartShard(c.members(), false, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	fh := c.hosts[f]
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}

	// The snapshot the base left under A, named by the snapshot record.
	snapDirA := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dirA, removeDataShard), removeDataShard, fid)
	snapFileA := filepath.Join(snapDirA, "snapshot-0000000000000001", "snapshot.dat")
	if err := os.MkdirAll(filepath.Dir(snapFileA), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(snapFileA, []byte("snapshot under A"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	snapDirB := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dirB, removeDataShard), removeDataShard, fid)
	if err := os.MkdirAll(snapDirB, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	w.setSnapshotPath(snapFileA)

	err := fh.RemoveData(removeDataShard, fid)
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("RemoveData with the snapshot under another DataDir: err = %v, want %v",
			err, ErrInvalidOperation)
	}
	if !errors.Is(err, errRemoveDataLayoutConflict) {
		t.Fatalf("RemoveData error %v does not match errRemoveDataLayoutConflict", err)
	}
	var ce *removeDataLayoutConflictError
	if !errors.As(err, &ce) {
		t.Fatalf("RemoveData error %v is not a *removeDataLayoutConflictError", err)
	}
	if ce.ShardID != removeDataShard || ce.ReplicaID != fid ||
		ce.BootstrapDir != snapDirB || ce.SnapshotDir != snapDirA {
		t.Fatalf("removeDataLayoutConflictError = %+v, want shard %d replica %d bootstrap %q snapshot %q",
			*ce, removeDataShard, fid, snapDirB, snapDirA)
	}
	if removed, err := fh.logdb.NodeRemoved(removeDataShard, fid); err != nil || removed {
		t.Fatalf("after the refusal NodeRemoved = %v (err %v), want false", removed, err)
	}
	if _, ok, err := fh.logdb.GetBootstrap(removeDataShard, fid); err != nil || !ok {
		t.Fatalf("after the refusal GetBootstrap = ok %v err %v, want the record kept", ok, err)
	}
	intent := removeDataIntentFile(c.cfgs[f].NodeHostDir, removeDataShard, fid)
	if _, err := os.Stat(intent); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refused removal recorded an intent (stat err %v): %s", err, intent)
	}
	for _, p := range []string{snapFileA, snapDirB} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("the refused removal deleted %s: %v", p, err)
		}
	}

	// The repair the refusal documents: once the snapshot record names the
	// bootstrap record's tree (a snapshot taken under B), RemoveData removes
	// the replica.
	w.setSnapshotPath(filepath.Join(snapDirB, "snapshot-0000000000000002", "snapshot.dat"))
	if err := fh.RemoveData(removeDataShard, fid); err != nil {
		t.Fatalf("RemoveData once the records agree: %v", err)
	}
	if _, err := os.Stat(snapDirB); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RemoveData left %s (stat err %v)", snapDirB, err)
	}
}

// TestRemoveData_RefusesIntentOutsideReplica: a pending removal intent is
// trusted only when it names the requested replica's own snapshot
// directory. A damaged intent naming an ancestor (NodeHostDir), another
// replica's directory or a path below the replica directory is refused
// with ErrInvalidOperation, and nothing it names is deleted.
func TestRemoveData_RefusesIntentOutsideReplica(t *testing.T) {
	const shardID, replicaID uint64 = 7, 3
	cases := []struct {
		name   string
		target func(nodeHostDir string) string
	}{
		{"NodeHostDir", func(nh string) string { return nh }},
		{"shard base directory", func(nh string) string {
			return shardSnapshotBaseDir(nh, "", shardID)
		}},
		{"another replica", func(nh string) string {
			return engine.ReplicaSnapshotDir(shardSnapshotBaseDir(nh, "", shardID), shardID, replicaID+1)
		}},
		{"another shard", func(nh string) string {
			return engine.ReplicaSnapshotDir(shardSnapshotBaseDir(nh, "", shardID+1), shardID+1, replicaID)
		}},
		{"below the replica directory", func(nh string) string {
			return filepath.Join(engine.ReplicaSnapshotDir(
				shardSnapshotBaseDir(nh, "", shardID), shardID, replicaID), "snapshot-1")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testHostConfig(t)
			db := &removeDataLogDB{LogDB: memdb.New()}
			h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			defer h.Close()
			db.set(0, true)

			target := tc.target(cfg.NodeHostDir)
			canary := filepath.Join(target, "canary")
			if err := os.MkdirAll(target, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			if err := os.WriteFile(canary, []byte("keep"), 0o600); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
			intent := removeDataIntentFile(cfg.NodeHostDir, shardID, replicaID)
			if err := os.MkdirAll(filepath.Dir(intent), 0o700); err != nil {
				t.Fatalf("MkdirAll intent dir: %v", err)
			}
			if err := os.WriteFile(intent, []byte(target), 0o600); err != nil {
				t.Fatalf("WriteFile intent: %v", err)
			}

			err = h.RemoveData(shardID, replicaID)
			if !errors.Is(err, ErrInvalidOperation) {
				t.Fatalf("RemoveData with an intent naming %s: err = %v, want %v",
					target, err, ErrInvalidOperation)
			}
			if _, err := os.Stat(canary); err != nil {
				t.Fatalf("RemoveData followed an intent outside the replica and deleted %s: %v",
					target, err)
			}
			if _, err := os.Stat(intent); err != nil {
				t.Fatalf("the refused intent was dropped (stat err %v): %s", err, intent)
			}
		})
	}
}

// failParentSyncFS removes the armed directory for real, then fails the
// next Open of its parent once: the directory sync that makes the removal
// durable.
type failParentSyncFS struct {
	osSnapshotFS
	mu     sync.Mutex
	target string
	parent string
	fired  bool
}

var errInjectedParentSync = errors.New("injected parent directory sync failure")

func (f *failParentSyncFS) arm(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.target = filepath.Clean(path)
}

func (f *failParentSyncFS) RemoveAll(path string) error {
	if err := f.osSnapshotFS.RemoveAll(path); err != nil {
		return err
	}
	f.mu.Lock()
	if !f.fired && f.target != "" && filepath.Clean(path) == f.target {
		f.parent = filepath.Dir(f.target)
	}
	f.mu.Unlock()
	return nil
}

func (f *failParentSyncFS) Open(name string) (snapshotFile, error) {
	f.mu.Lock()
	fail := !f.fired && f.parent != "" && filepath.Clean(name) == f.parent
	if fail {
		f.fired = true
	}
	f.mu.Unlock()
	if fail {
		return nil, errInjectedParentSync
	}
	return f.osSnapshotFS.Open(name)
}

// TestSyncRemoveData_SyncFailureKeepsIntent: the snapshot removal is durable
// only once its parent directory is synced, so a failed sync returns the
// error and keeps the intent; a retry finishes and drops it.
func TestSyncRemoveData_SyncFailureKeepsIntent(t *testing.T) {
	fsys := &failParentSyncFS{}
	c := newRemoveDataCluster(t, withSnapshotFS(fsys))
	dataDirs := make([]string, len(c.hosts))
	for i, h := range c.hosts {
		dataDirs[i] = t.TempDir()
		scfg := c.shardConfig(uint64(i + 1))
		scfg.DataDir = dataDirs[i]
		if err := h.StartShard(c.members(), false, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	const f = 1
	fid := uint64(f + 1)
	fh := c.hosts[f]
	snapDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dataDirs[f], removeDataShard), removeDataShard, fid)
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}

	fsys.arm(snapDir)
	if err := fh.RemoveData(removeDataShard, fid); !errors.Is(err, errInjectedParentSync) {
		t.Fatalf("RemoveData with a failing parent sync: err = %v, want %v",
			err, errInjectedParentSync)
	}
	intent := removeDataIntentFile(c.cfgs[f].NodeHostDir, removeDataShard, fid)
	if _, err := os.Stat(intent); err != nil {
		t.Fatalf("the unsynced snapshot removal dropped its intent %s: %v", intent, err)
	}

	if err := fh.RemoveData(removeDataShard, fid); err != nil {
		t.Fatalf("RemoveData retry: %v", err)
	}
	if _, err := os.Stat(intent); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retried removal left its intent (stat err %v): %s", err, intent)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retried removal left the snapshot directory (stat err %v): %s", err, snapDir)
	}
}

// intentSyncFS records each directory sync (an Open of a watched
// directory) of the removal intent directory and of NodeHostDir, and fails
// the next sync of the intent directory once when armed.
type intentSyncFS struct {
	osSnapshotFS
	mu        sync.Mutex
	intentDir string
	hostDir   string
	failNext  bool
	events    []string
}

var errInjectedIntentDirSync = errors.New("injected removal intent directory sync failure")

func (f *intentSyncFS) watch(hostDir string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hostDir = filepath.Clean(hostDir)
	f.intentDir = filepath.Join(f.hostDir, removeDataIntentDir)
	f.failNext = true
}

func (f *intentSyncFS) record(event string) {
	f.mu.Lock()
	f.events = append(f.events, event)
	f.mu.Unlock()
}

// take returns the recorded events and starts a new record.
func (f *intentSyncFS) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	ev := f.events
	f.events = nil
	return ev
}

func (f *intentSyncFS) Open(name string) (snapshotFile, error) {
	name = filepath.Clean(name)
	f.mu.Lock()
	var fail bool
	switch {
	case f.intentDir != "" && name == f.intentDir:
		f.events = append(f.events, "sync remove-data")
		fail = f.failNext
		f.failNext = false
	case f.hostDir != "" && name == f.hostDir:
		f.events = append(f.events, "sync NodeHostDir")
	}
	f.mu.Unlock()
	if fail {
		return nil, errInjectedIntentDirSync
	}
	return f.osSnapshotFS.Open(name)
}

// TestSyncRemoveData_IntentDirSyncFailureDoesNotRetire: a removal intent is
// durable only once the intent directory and NodeHostDir are synced, so a
// failed sync of the intent directory returns the error with the replica
// unretired and its snapshots kept; a retry from the pending intent syncs
// both directories before it retires the replica. "rewrite" retries with
// the bootstrap record still present, so the retry writes the intent again;
// "pending" hides the record, as after a crash past the retirement or for a
// replica joined before joins were recorded, so the retry reads the pending
// intent and skips the write.
func TestSyncRemoveData_IntentDirSyncFailureDoesNotRetire(t *testing.T) {
	t.Run("rewrite", func(t *testing.T) { testIntentDirSyncFailure(t, false) })
	t.Run("pending", func(t *testing.T) { testIntentDirSyncFailure(t, true) })
}

func testIntentDirSyncFailure(t *testing.T, pendingOnRetry bool) {
	const f = 1
	fid := uint64(f + 1)
	fsys := &intentSyncFS{}
	var w *removeDataLogDB
	c := newRemoveDataClusterWith(t, walWrapperFor(t, f, &w), withSnapshotFS(fsys))
	w.mu.Lock()
	w.onRetire = func() { fsys.record("retire") }
	w.mu.Unlock()
	dataDirs := make([]string, len(c.hosts))
	for i, h := range c.hosts {
		dataDirs[i] = t.TempDir()
		scfg := c.shardConfig(uint64(i + 1))
		scfg.DataDir = dataDirs[i]
		if err := h.StartShard(c.members(), false, hashingCreateFunc, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	fh := c.hosts[f]
	snapDir := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(c.cfgs[f].NodeHostDir, dataDirs[f], removeDataShard), removeDataShard, fid)
	if err := fh.StopReplica(removeDataShard, fid); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("snapshot directory before RemoveData: %v", err)
	}

	fsys.watch(c.cfgs[f].NodeHostDir)
	if err := fh.RemoveData(removeDataShard, fid); !errors.Is(err, errInjectedIntentDirSync) {
		t.Fatalf("RemoveData with a failing intent directory sync: err = %v, want %v",
			err, errInjectedIntentDirSync)
	}
	if removed, err := fh.logdb.NodeRemoved(removeDataShard, fid); err != nil || removed {
		t.Fatalf("after the failed intent sync NodeRemoved = %v (err %v), want false", removed, err)
	}
	if _, err := os.Stat(snapDir); err != nil {
		t.Fatalf("the failed intent sync removed the snapshot directory %s: %v", snapDir, err)
	}
	fsys.take()

	if pendingOnRetry {
		w.set(0, true)
		if _, pending, err := fh.readRemoveDataIntent(removeDataShard, fid); err != nil || !pending {
			t.Fatalf("after the failed intent sync pending = %v (err %v), want a pending intent", pending, err)
		}
	}
	if err := fh.RemoveData(removeDataShard, fid); err != nil {
		t.Fatalf("RemoveData retry: %v", err)
	}
	ev := fsys.take()
	var upToRetire []string
	for _, e := range ev {
		upToRetire = append(upToRetire, e)
		if e == "retire" {
			break
		}
	}
	want := []string{"sync remove-data", "sync NodeHostDir", "retire"}
	if len(upToRetire) != len(want) {
		t.Fatalf("retry events before the retirement = %v, want %v", upToRetire, want)
	}
	for i := range want {
		if upToRetire[i] != want[i] {
			t.Fatalf("retry events before the retirement = %v, want %v", upToRetire, want)
		}
	}
	if removed, err := fh.logdb.NodeRemoved(removeDataShard, fid); err != nil || !removed {
		t.Fatalf("after the retry NodeRemoved = %v (err %v), want true", removed, err)
	}
	if _, err := os.Stat(snapDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the retried removal left the snapshot directory (stat err %v): %s", err, snapDir)
	}
}
