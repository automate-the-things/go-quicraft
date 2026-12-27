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
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// newStatusCluster is newTransferClusterWith with hosts[i] given the host
// options opts(i) after WithoutEncryption, and every replica built by create.
// A nil opts gives no extra option.
func newStatusCluster(t *testing.T, opts func(i int) []HostOption, create sm.CreateFunc) *transferCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &transferCluster{t: t}
	t.Cleanup(func() {
		for _, h := range c.hosts {
			h.Close()
		}
	})
	members := make(map[uint64]string, 3)
	ids := make(map[uint64]string, 3)
	for i := range 3 {
		hostOpts := []HostOption{WithoutEncryption()}
		if opts != nil {
			hostOpts = append(hostOpts, opts(i)...)
		}
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  transferRTTMillis,
			DeploymentID:    1,
			NoSyncWAL:       true,
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, hostOpts...)
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		members[uint64(i+1)] = h.RaftAddress()
		ids[uint64(i+1)] = h.NodeIdentity()
	}
	for i, h := range c.hosts {
		scfg := testShardConfig(transferShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if err := h.StartShard(members, false, create, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	return c
}

// awaitLeaderReplicas enables diagnostics on hosts[x-1], the leader, and
// waits until its ShardInfo reports follower progress.
func (c *transferCluster) awaitLeaderReplicas(x uint64) {
	c.t.Helper()
	h := c.hosts[x-1]
	if _, err := h.DiagRemotes(transferShard); err != nil {
		c.t.Fatalf("DiagRemotes on the leader: %v", err)
	}
	if !waitUntil(transferWait, func() bool {
		info, err := h.ShardInfo(transferShard)
		return err == nil && info.IsLeader && len(info.Replicas) > 0
	}) {
		c.t.Fatalf("leader %d never reported follower progress in ShardInfo.Replicas", x)
	}
}

// leadsNothing reads hosts[x-1] once and reports whether it shows no
// leader, no follower progress, a health other than ShardHealthy and "not
// leader" from DiagRemotes. why lists every check that failed.
func (c *transferCluster) leadsNothing(x uint64, what string) (ok bool, why []string) {
	c.t.Helper()
	info, err := c.hosts[x-1].ShardInfo(transferShard)
	if err != nil {
		c.t.Fatalf("ShardInfo on the %s replica: %v", what, err)
	}
	if info.LeaderID != 0 || info.IsLeader {
		why = append(why, fmt.Sprintf("%s replica reports LeaderID %d, IsLeader %v; want 0, false",
			what, info.LeaderID, info.IsLeader))
	}
	if len(info.Replicas) != 0 {
		why = append(why, fmt.Sprintf("%s replica reports Replicas %+v; want none", what, info.Replicas))
	}
	if info.Health == ShardHealthy {
		why = append(why, fmt.Sprintf("%s replica reports Health %v; want not healthy", what, info.Health))
	}
	diag, err := c.hosts[x-1].DiagRemotes(transferShard)
	if err != nil {
		c.t.Fatalf("DiagRemotes on the %s replica: %v", what, err)
	}
	if diag.Text != "not leader" {
		why = append(why, fmt.Sprintf("DiagRemotes on the %s replica = %q; want \"not leader\"", what, diag.Text))
	}
	return len(why) == 0, why
}

// assertLeadsNothing fails the test unless one leadsNothing read of
// hosts[x-1] passes.
func (c *transferCluster) assertLeadsNothing(x uint64, what string) {
	c.t.Helper()
	if _, why := c.leadsNothing(x, what); len(why) > 0 {
		for _, w := range why {
			c.t.Error(w)
		}
	}
}

// TestHostStatus_PausedLeaderLeadsNothing pauses a leader whose ShardInfo
// reports follower progress. The pause's ctx is done on entry, so the pause
// does not wait for the hand-off and the frozen replica keeps the progress it
// last published; it reports none of it.
func TestHostStatus_PausedLeaderLeadsNothing(t *testing.T) {
	c := newStatusCluster(t, nil, kv.NewMemoryCreateFunc())
	x, _ := c.agreedLeader(transferWait)
	c.awaitLeaderReplicas(x)

	done, cancel := context.WithCancel(context.Background())
	cancel()
	_ = c.hosts[x-1].PauseShard(done, transferShard)
	// The second call finds the shard paused and waits for the engine to
	// stop stepping it.
	ctx, cancelWait := context.WithTimeout(context.Background(), transferWait)
	defer cancelWait()
	if err := c.hosts[x-1].PauseShard(ctx, transferShard); err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	c.assertLeadsNothing(x, "paused")
	// HealthCheck counts no paused shard as not-ready.
	if hs := c.hosts[x-1].HealthCheck(); slices.Contains(hs.NotReadyShards, uint64(transferShard)) {
		t.Errorf("HealthCheck lists paused shard %d as not-ready: %+v", transferShard, hs.NotReadyShards)
	}
}

// sealingLogDB refuses every SaveState with the barrier's sealed refusal
// while armed, as a log store under a sealed barrier does.
type sealingLogDB struct {
	*memdb.MemDB
	armed atomic.Bool
}

func (d *sealingLogDB) SaveState(updates []logdb.Update) error {
	if d.armed.Load() {
		return ErrBarrierSealed
	}
	return d.MemDB.SaveState(updates)
}

// TestHostStatus_SealHeldLeaderLeadsNothing holds the leader on a log write
// the sealed barrier refused. The held replica reports no leader and no
// follower progress while the other two elect a new leader.
func TestHostStatus_SealHeldLeaderLeadsNothing(t *testing.T) {
	dbs := make([]*sealingLogDB, 3)
	for i := range dbs {
		dbs[i] = &sealingLogDB{MemDB: memdb.New()}
	}
	c := newStatusCluster(t, func(i int) []HostOption {
		return []HostOption{WithLogDB(dbs[i])}
	}, kv.NewMemoryCreateFunc())
	x, _ := c.agreedLeader(transferWait)
	c.awaitLeaderReplicas(x)
	held := c.hosts[x-1]
	t.Cleanup(func() { dbs[x-1].armed.Store(false) })
	dbs[x-1].armed.Store(true)

	cmd, err := kv.EncodePut([]byte("held"), []byte("held"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	var proposer sync.WaitGroup
	defer proposer.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), transferProposeTTL)
	defer cancel()
	proposer.Go(func() { _, _ = held.SyncPropose(ctx, transferShard, cmd) })

	if !waitUntil(transferWait, func() bool {
		return held.engine.GetNode(transferShard).IsSealHeld()
	}) {
		t.Fatalf("leader %d was never held on the refused log write", x)
	}
	if !waitUntil(transferWait, func() bool {
		var agreed uint64
		for i := range c.hosts {
			if uint64(i+1) == x {
				continue
			}
			id, _ := c.leader(i)
			if id == 0 || id == x || (agreed != 0 && id != agreed) {
				return false
			}
			agreed = id
		}
		return true
	}) {
		t.Fatalf("no other voter took over from held replica %d", x)
	}
	// A barrier without an unseal notification is retried once a second, and
	// during each retry the replica is briefly not held and reports its own
	// view. One sample must find it held before and after every read.
	node := held.engine.GetNode(transferShard)
	var why []string
	if !waitUntil(transferWait, func() bool {
		if !node.IsSealHeld() {
			return false
		}
		var ok bool
		ok, why = c.leadsNothing(x, "held")
		return node.IsSealHeld() && ok
	}) {
		if len(why) == 0 {
			t.Fatalf("replica %d was never held for a whole sample", x)
		}
		for _, w := range why {
			t.Error(w)
		}
		t.FailNow()
	}
}

// listFailingLogDB fails ListNodeInfo.
type listFailingLogDB struct {
	*memdb.MemDB
}

var errListInjected = errors.New("injected ListNodeInfo failure")

func (listFailingLogDB) ListNodeInfo() ([]logdb.NodeInfo, error) {
	return nil, errListInjected
}

// TestHostStatus_NodeHostInfoLogsFailedListing: a failed log store listing
// leaves LogInfo nil and logs one WARN line on the host's logger.
func TestHostStatus_NodeHostInfoLogsFailedListing(t *testing.T) {
	logs := &hostLogs{}
	h, err := NewHost(testHostConfig(t), WithLogDB(listFailingLogDB{MemDB: memdb.New()}),
		WithoutTransport(), WithoutEncryption(), WithLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })

	const msg = "NodeHostInfo: listing the log store's replicas failed"
	info := h.NodeHostInfo(NodeHostInfoOption{})
	if info.LogInfo != nil {
		t.Fatalf("LogInfo = %+v after a failed listing; want nil", info.LogInfo)
	}
	logs.mu.Lock()
	defer logs.mu.Unlock()
	var warns int
	for _, r := range logs.records {
		if r.Message != msg {
			continue
		}
		if r.Level != slog.LevelWarn {
			t.Errorf("%q logged at %v; want WARN", msg, r.Level)
		}
		warns++
	}
	if warns != 1 {
		t.Fatalf("%q logged %d times; want once", msg, warns)
	}
}

// failOneShard proposes poisonCmd to the current leader until some replica's
// failure latch trips, and returns that replica. A proposal's error is no
// proof of that: a leader that steps down fails it uncommitted. Committing
// the command twice is harmless, as a replica halts on the first one.
func (c *transferCluster) failOneShard() uint64 {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	var failed uint64
	lastErr := errors.New("no replica led, so nothing was proposed")
	if !waitUntil(transferWait, func() bool {
		var leader, leaderTerm uint64
		for i, h := range c.hosts {
			x := uint64(i + 1)
			if h.engine.GetNode(transferShard).IsFailed() {
				failed = x
				return true
			}
			// A deposed leader may still name itself, at a lower term.
			if id, term := c.leader(i); id == x && term > leaderTerm {
				leader, leaderTerm = x, term
			}
		}
		if leader == 0 || ctx.Err() != nil {
			return false
		}
		attempt, cancelAttempt := context.WithTimeout(ctx, transferProposeTTL)
		defer cancelAttempt()
		_, lastErr = c.hosts[leader-1].SyncPropose(attempt, transferShard, poisonCmd)
		if lastErr == nil {
			c.t.Fatalf("leader %d applied the poisoned command; want its shard failed", leader)
		}
		return false
	}) {
		c.t.Fatalf("no replica's failure latch tripped within %v; last proposal: %v", transferWait, lastErr)
	}
	return failed
}

// TestHostStatus_LeaderTransferOnFailedShard: a replica whose shard's failure
// latch has tripped refuses a transfer with ErrShardFailed.
func TestHostStatus_LeaderTransferOnFailedShard(t *testing.T) {
	c := newStatusCluster(t, nil, func(_, _ uint64) interface{} { return &poisonApplySM{} })
	x := c.failOneShard()

	// The latch is checked before leadership, so x need not lead any more.
	target := x%3 + 1
	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	if err := c.hosts[x-1].RequestLeaderTransfer(ctx, transferShard, target); !errors.Is(err, ErrShardFailed) {
		t.Fatalf("RequestLeaderTransfer on a failed shard = %v (%T); want ErrShardFailed", err, err)
	}
}

// sweepGoexitHandler records every record and ends the calling goroutine,
// once, on the record whose message is exitOn.
type sweepGoexitHandler struct {
	exitOn string
	exited chan struct{}
	once   atomic.Bool
	logs   hostLogs
}

func (h *sweepGoexitHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *sweepGoexitHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == h.exitOn && h.once.CompareAndSwap(false, true) {
		close(h.exited)
		runtime.Goexit()
	}
	return h.logs.Handle(ctx, r)
}

func (h *sweepGoexitHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *sweepGoexitHandler) WithGroup(string) slog.Handler { return h }

// TestHostStatus_PendingSweepRestartsAfterGoexit: a logger handler that ends
// its goroutine on a log line of the pending sweep ends the sweep goroutine.
// The sweep is restarted, so a later expired proposal still times out.
func TestHostStatus_PendingSweepRestartsAfterGoexit(t *testing.T) {
	// Each wait spans the sweep's interval and its restart, with room for a
	// loaded machine.
	const sweepWait = 3 * pendingSweepInterval
	handler := &sweepGoexitHandler{
		exitOn: "sweepExpiredPending: nodes map value type assertion failed",
		exited: make(chan struct{}),
	}
	h := newLoggedTestHost(t, handler)

	// A malformed nodes entry makes the sweep log that line on its own
	// goroutine.
	const malformed = uint64(1 << 40)
	h.nodes.Store(malformed, "malformed")
	select {
	case <-handler.exited:
	case <-time.After(sweepWait):
		t.Fatal("the pending sweep never logged the malformed nodes entry")
	}
	h.nodes.Delete(malformed)

	addTestNodeState(h, 1, 1)
	ns := testLoadNode(h, 1)
	past := time.Now().Add(-time.Second)
	rs := newRequestState(NewRequestStatePool(), 1, past, false)
	rs.acquireRef()
	ns.pendingProposals.Store(uint64(1), &pendingProposal{rs: rs, deadline: past})
	h.addPendingOp()

	select {
	case res := <-rs.ResultC():
		if !errors.Is(res.Err, ErrTimeout) {
			t.Fatalf("expired proposal ended with %v; want ErrTimeout", res.Err)
		}
	case <-time.After(sweepWait):
		t.Fatal("an expired proposal never timed out after the sweep goroutine ended")
	}
}

// TestHostStatus_ImportWarningsReachHostLogger: an import that rewrites the
// membership and whose floor-pending marker is not removed logs both WARN
// lines on the logger given by WithLogger.
func TestHostStatus_ImportWarningsReachHostLogger(t *testing.T) {
	const index uint64 = 900
	cfg := testHostConfig(t)
	db := memdb.New()
	cfs := newCrashFS(cfg.NodeHostDir)
	logs := &hostLogs{}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), withSnapshotFS(cfs),
		WithoutEncryption(), WithLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	const addr = "127.0.0.1:5000"
	if err := db.SaveBootstrap(importRetryShard, importRetryReplica, logdb.Bootstrap{
		Addresses: map[uint64]string{importRetryReplica: addr},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID:   importRetryShard,
		ReplicaID: importRetryReplica,
		Entries:   []logdb.Entry{{Index: 1, Term: 1}},
	}}); err != nil {
		t.Fatalf("seed bootstrap entry: %v", err)
	}
	base := shardSnapshotBaseDir(cfg.NodeHostDir, "", importRetryShard)
	snapDir := engine.SnapshotSaveDir(base, importRetryShard, importRetryReplica, index)
	marker := filepath.Join(snapDir, importFloorPendingFile)
	cfs.setHook(func(op crashOp, path string) error {
		if op == opRemove && path == marker {
			return errImportTransient
		}
		return nil
	})
	artifact := buildSnapshotArtifact(t, index, 5, 0, proto.Membership{},
		snapshotEnvelope([]byte("DISASTER-RECOVERY-RESTORE")))
	if err := h.ImportSnapshot(context.Background(), importRetryShard, bytes.NewReader(artifact),
		WithImportMembership(map[uint64]string{importRetryReplica: addr})); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	cfs.setHook(nil)

	for _, msg := range []string{
		"quicraft: importing a snapshot with REWRITTEN membership; " +
			"committed entries held only by the excluded replicas are discarded",
		"quicraft: snapshot import complete but its floor-pending marker was not removed",
	} {
		if r := logs.await(t, msg); r.Level != slog.LevelWarn {
			t.Errorf("%q logged at %v; want WARN", msg, r.Level)
		}
	}
}
