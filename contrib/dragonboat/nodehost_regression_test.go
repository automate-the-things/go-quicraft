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

package dragonboat

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	dbClient "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/client"
	dbConfig "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
	dbSM "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/statemachine"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// testNodeHostConfig returns the standard test NodeHostConfig rooted at dir.
func testNodeHostConfig(dir string) dbConfig.NodeHostConfig {
	return dbConfig.NodeHostConfig{
		DeploymentID: 1,
		WALDir:       filepath.Join(dir, "wal"),
		NodeHostDir:  filepath.Join(dir, "data"),
		// A real port: dragonboat's address validator rejects port 0,
		// and initial-member targets are validated at Start*Replica.
		RaftAddress:    "localhost:63001",
		ListenAddress:  "localhost:0",
		RTTMillisecond: 1,
	}
}

// newTestNodeHostWithConfig creates a test NodeHost from an explicit
// configuration, backed by an in-memory LogDB and no transport.
func newTestNodeHostWithConfig(t *testing.T, nhConfig dbConfig.NodeHostConfig) *NodeHost {
	t.Helper()
	nh, err := NewNodeHostWithOptions(nhConfig,
		quicraft.WithMemoryLogDB(),
		quicraft.WithoutTransport(), quicraft.WithoutEncryption(),
	)
	if err != nil {
		t.Fatalf("NewNodeHostWithOptions: %v", err)
	}
	t.Cleanup(func() { nh.Close() })
	return nh
}

// ---------------------------------------------------------------------------
// Release must wait for the bridge goroutines to exit before
// releasing (and thereby recycling) the inner pooled RequestState. A
// stale bridge selecting on the recycled channel could otherwise steal a
// successor request's result.
// ---------------------------------------------------------------------------

func TestRequestState_Release_WaitsForBridgeGoroutines(t *testing.T) {
	// Every bridge ends: synctest.Test fails when a goroutine of its bubble
	// is still blocked after the function returned.
	synctest.Test(t, func(*testing.T) {
		pool := quicraft.NewRequestStatePool()
		states := make([]*RequestState, 100)
		for i := range states {
			inner := pool.Get().(*quicraft.RequestState)
			states[i] = WrapRequestState(inner, false)
		}
		for _, rs := range states {
			rs.Release()
		}
	})

	// Release waits for each bridge before it releases the inner request. Each
	// case holds one bridge open: a bridge ends on the doneC it was started
	// with, so Release closes another one and the test closes that of the
	// bridge. synctest.Wait returns when Release and the bridges can go no
	// further. The inner ResultC is nil once the inner request is released.
	for _, tc := range []struct {
		name string
		// start returns a wrapper with one bridge that Release does not end,
		// and the channel that ends it.
		start func(inner *quicraft.RequestState) (*RequestState, chan struct{})
	}{
		{"apply bridge", func(inner *quicraft.RequestState) (*RequestState, chan struct{}) {
			rs := WrapRequestState(inner, false)
			synctest.Wait() // the bridge has read doneC
			held := rs.doneC
			rs.doneC = make(chan struct{})
			return rs, held
		}},
		{"ResultC bridge", func(inner *quicraft.RequestState) (*RequestState, chan struct{}) {
			rs := WrapRequestState(inner, true)
			synctest.Wait() // the apply bridge has read doneC, and Release ends it
			applyDone, held := rs.doneC, make(chan struct{})
			rs.doneC = held
			rs.ResultC()
			synctest.Wait()
			rs.doneC = applyDone
			return rs, held
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inner := quicraft.NewRequestStatePool().Get().(*quicraft.RequestState)
				rs, held := tc.start(inner)
				var returned atomic.Bool
				go func() {
					rs.Release()
					returned.Store(true)
				}()
				synctest.Wait()
				if returned.Load() {
					t.Error("Release returned while the bridge was still running")
				}
				if inner.ResultC() == nil {
					t.Error("Release released the inner request while the bridge was still running")
				}
				close(held)
				synctest.Wait()
				if !returned.Load() {
					t.Error("Release did not return after the bridge had ended")
				}
				if inner.ResultC() != nil {
					t.Error("Release returned without releasing the inner request")
				}
			})
		})
	}
}

func TestRequestState_ReleaseWithoutRead_DoesNotStealSuccessorResult(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)
	session := nh.GetNoOPSession(1)

	// Releasing a RequestState without reading its result recycles the
	// pooled inner object. The next proposal receives the recycled
	// object; its result must reach the new wrapper, never the released
	// one. Iterate to give a stale bridge many
	// chances to steal.
	for i := 0; i < 200; i++ {
		abandoned, err := nh.Propose(session, []byte("abandoned"), 5*time.Second)
		if err != nil {
			t.Fatalf("iteration %d: Propose(abandoned): %v", i, err)
		}
		abandoned.Release()

		rs, err := nh.Propose(session, []byte("watched"), 5*time.Second)
		if err != nil {
			t.Fatalf("iteration %d: Propose(watched): %v", i, err)
		}
		select {
		case r := <-rs.ResultC():
			if !r.Completed() {
				t.Fatalf("iteration %d: result code = %v, want Completed()", i, r.code)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: result never delivered: stolen by a released request's bridge", i)
		}
		rs.Release()
	}
}

// ---------------------------------------------------------------------------
// The RemoveData guard must survive a NodeHost restart. Dragonboat
// persists a marker; a restarted host must keep rejecting StartReplica
// with ErrReplicaRemoved.
// ---------------------------------------------------------------------------

func TestNodeHost_RemoveData_GuardSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	nhConfig := testNodeHostConfig(dir)

	nh1, err := NewNodeHostWithOptions(nhConfig,
		quicraft.WithMemoryLogDB(),
		quicraft.WithoutTransport(), quicraft.WithoutEncryption(),
	)
	if err != nil {
		t.Fatalf("NewNodeHostWithOptions: %v", err)
	}
	startTestShard(t, nh1, 1, 1)

	if err := nh1.StopShard(1); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	if err := nh1.RemoveData(1, 1); err != nil {
		t.Fatalf("RemoveData: %v", err)
	}

	// The durable marker must exist on disk.
	marker := nh1.removedMarkerPath(1, 1)
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("removal marker not persisted at %s: %v", marker, err)
	}

	// Same process: restart must be rejected.
	cfg := dbConfig.Config{
		ShardID: 1, ReplicaID: 1,
		ElectionRTT: 5, HeartbeatRTT: 1,
	}
	members := map[uint64]Target{1: nh1.RaftAddress()}
	if err := nh1.StartReplica(members, false, testSMFactory(), cfg); !errors.Is(err, ErrReplicaRemoved) {
		t.Fatalf("StartReplica after RemoveData = %v, want ErrReplicaRemoved", err)
	}
	nh1.Close()

	// New NodeHost over the same NodeHostDir: the guard must persist.
	nh2 := newTestNodeHostWithConfig(t, nhConfig)
	members = map[uint64]Target{1: nh2.RaftAddress()}
	err = nh2.StartReplica(members, false, testSMFactory(), cfg)
	if !errors.Is(err, ErrReplicaRemoved) {
		t.Fatalf("StartReplica after restart = %v, want ErrReplicaRemoved", err)
	}
	if errors.Is(err, ErrReplicaNotFound) {
		t.Error("removal guard must report ErrReplicaRemoved, not ErrReplicaNotFound")
	}

	// A different replica of the same shard is unaffected by the marker.
	if nh2.isRemoved(1, 2) {
		t.Error("marker for replica 1 must not cover replica 2")
	}
}

func TestNodeHost_SyncRemoveData_PersistsMarker(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 3, 1)
	if err := nh.StopShard(3); err != nil {
		t.Fatalf("StopShard: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := nh.SyncRemoveData(ctx, 3, 1); err != nil {
		t.Fatalf("SyncRemoveData: %v", err)
	}
	if _, err := os.Stat(nh.removedMarkerPath(3, 1)); err != nil {
		t.Fatalf("removal marker not persisted: %v", err)
	}
}

func TestParseRemovedMarkerName(t *testing.T) {
	tests := []struct {
		name      string
		shardID   uint64
		replicaID uint64
		ok        bool
	}{
		{"shard-1-replica-2", 1, 2, true},
		{"shard-18446744073709551615-replica-7", 18446744073709551615, 7, true},
		{"shard-1-replica-", 0, 0, false},
		{"shard--replica-2", 0, 0, false},
		{"shard-1", 0, 0, false},
		{"replica-2", 0, 0, false},
		{"garbage", 0, 0, false},
		{"shard-x-replica-2", 0, 0, false},
		{"shard-1-replica-y", 0, 0, false},
	}
	for _, tt := range tests {
		shardID, replicaID, ok := parseRemovedMarkerName(tt.name)
		if ok != tt.ok || shardID != tt.shardID || replicaID != tt.replicaID {
			t.Errorf("parseRemovedMarkerName(%q) = (%d, %d, %v), want (%d, %d, %v)",
				tt.name, shardID, replicaID, ok, tt.shardID, tt.replicaID, tt.ok)
		}
	}
}

// ---------------------------------------------------------------------------
// The register path returns without blocking on consensus and does
// not corrupt the session's series tracking when the caller follows the
// documented dragonboat pattern (register → wait → PrepareForPropose).
// ---------------------------------------------------------------------------

func TestNodeHost_ProposeSession_RegisterAsyncPattern(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	session := dbClient.NewSession(1, nil)
	session.PrepareForRegister()

	rs, err := nh.ProposeSession(session, 5*time.Second)
	if err != nil {
		t.Fatalf("ProposeSession(register): %v", err)
	}
	defer rs.Release()

	select {
	case r := <-rs.ResultC():
		if !r.Completed() {
			t.Fatalf("register result code = %v, want Completed()", r.code)
		}
		if r.GetResult().Value != session.ClientID() {
			t.Fatalf("register result value = %d, want client ID %d",
				r.GetResult().Value, session.ClientID())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for register result")
	}

	// Documented dragonboat pattern: the caller advances the session
	// after a successful registration. This must be an idempotent no-op
	// (never a series regression) even though quicraft's RegisterSession
	// prepared the session internally.
	session.PrepareForPropose()
	if session.SeriesID() != quicraft.SeriesIDFirstProposal {
		t.Fatalf("SeriesID after PrepareForPropose = %d, want %d",
			session.SeriesID(), quicraft.SeriesIDFirstProposal)
	}

	// Two distinct tracked proposals must both be applied: a series
	// regression would make the second look like a retransmission of the
	// first and silently return the cached result.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res1, err := nh.SyncPropose(ctx, session, []byte("a"))
	if err != nil {
		t.Fatalf("SyncPropose #1: %v", err)
	}
	if res1.Value != 1 { // testStateMachine returns len(cmd)
		t.Fatalf("first proposal Value = %d, want 1", res1.Value)
	}
	session.ProposalCompleted()

	res2, err := nh.SyncPropose(ctx, session, []byte("bb"))
	if err != nil {
		t.Fatalf("SyncPropose #2: %v", err)
	}
	if res2.Value != 2 {
		t.Fatalf("second proposal Value = %d, want 2 (got a deduplicated cached result: series regressed)", res2.Value)
	}
	session.ProposalCompleted()
}

// ---------------------------------------------------------------------------
// A live in-use session passed to ProposeSession must be rejected
// with ErrInvalidSession, never silently unregistered.
// ---------------------------------------------------------------------------

func TestNodeHost_ProposeSession_LiveSessionRejected(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	session, err := nh.SyncGetSession(ctx, 1)
	if err != nil {
		t.Fatalf("SyncGetSession: %v", err)
	}

	// The registered session's series is in the normal proposal range:
	// it is NOT valid for a session operation.
	rs, err := nh.ProposeSession(session, 5*time.Second)
	if !errors.Is(err, ErrInvalidSession) {
		if rs != nil {
			rs.Release()
		}
		t.Fatalf("ProposeSession(live session) = %v, want ErrInvalidSession", err)
	}

	// The session must remain intact and usable for proposals.
	if _, err := nh.SyncPropose(ctx, session, []byte("still-alive")); err != nil {
		t.Fatalf("SyncPropose after rejected ProposeSession: %v (session was destroyed)", err)
	}
	session.ProposalCompleted()
}

func TestNodeHost_ProposeSession_NoOPSessionRejected(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	session := nh.GetNoOPSession(1)
	_, err := nh.ProposeSession(session, time.Second)
	if !errors.Is(err, ErrInvalidSession) {
		t.Fatalf("ProposeSession(noop session) = %v, want ErrInvalidSession", err)
	}
}

// ---------------------------------------------------------------------------
// A node user must reject sessions belonging to a different shard.
// ---------------------------------------------------------------------------

func TestNodeUser_Propose_ForeignSessionRejected(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	user, err := nh.GetNodeUser(1)
	if err != nil {
		t.Fatalf("GetNodeUser: %v", err)
	}

	foreign := nh.GetNoOPSession(2)
	rs, err := user.Propose(foreign, []byte("cmd"), time.Second)
	if !errors.Is(err, ErrInvalidSession) {
		if rs != nil {
			rs.Release()
		}
		t.Fatalf("Propose with foreign session = %v, want ErrInvalidSession", err)
	}
}

// ---------------------------------------------------------------------------
// Start*Replica must validate the shard config and reject
// join=true with non-empty initialMembers (dragonboat's
// ErrInvalidShardSettings).
// ---------------------------------------------------------------------------

func TestNodeHost_StartReplica_JoinWithInitialMembersRejected(t *testing.T) {
	nh := newTestNodeHost(t)
	cfg := dbConfig.Config{
		ShardID: 1, ReplicaID: 1,
		ElectionRTT: 5, HeartbeatRTT: 1,
	}
	members := map[uint64]Target{1: nh.RaftAddress()}

	if err := nh.StartReplica(members, true, testSMFactory(), cfg); !errors.Is(err, ErrInvalidShardSettings) {
		t.Errorf("StartReplica(join+members) = %v, want ErrInvalidShardSettings", err)
	}
	if err := nh.StartConcurrentReplica(members, true, nil, cfg); !errors.Is(err, ErrInvalidShardSettings) {
		t.Errorf("StartConcurrentReplica(join+members) = %v, want ErrInvalidShardSettings", err)
	}
	if err := nh.StartOnDiskReplica(members, true, nil, cfg); !errors.Is(err, ErrInvalidShardSettings) {
		t.Errorf("StartOnDiskReplica(join+members) = %v, want ErrInvalidShardSettings", err)
	}
}

func TestNodeHost_StartReplica_InvalidConfigRejected(t *testing.T) {
	nh := newTestNodeHost(t)
	// ElectionRTT must be > 2 * HeartbeatRTT; this violates it.
	cfg := dbConfig.Config{
		ShardID: 1, ReplicaID: 1,
		ElectionRTT: 2, HeartbeatRTT: 1,
	}
	members := map[uint64]Target{1: nh.RaftAddress()}

	err := nh.StartReplica(members, false, testSMFactory(), cfg)
	if !errors.Is(err, ErrInvalidShardSettings) {
		t.Fatalf("StartReplica(invalid config) = %v, want ErrInvalidShardSettings", err)
	}
	var vErr *dbConfig.ValidationError
	if !errors.As(err, &vErr) {
		t.Errorf("error should preserve the underlying *config.ValidationError, got %T", err)
	}
}

// ---------------------------------------------------------------------------
// ErrReplicaRemoved must be distinct from quicraft's "replica not
// found" so an unrelated lookup miss is never reported as a permanent
// removal.
// ---------------------------------------------------------------------------

func TestErrReplicaRemoved_DistinctFromReplicaNotFound(t *testing.T) {
	if errors.Is(ErrReplicaRemoved, quicraft.ErrReplicaNotFound) {
		t.Error("ErrReplicaRemoved must not alias quicraft.ErrReplicaNotFound")
	}
	if errors.Is(ErrReplicaNotFound, ErrReplicaRemoved) {
		t.Error("ErrReplicaNotFound must not match ErrReplicaRemoved")
	}
	if got := translateError(quicraft.ErrReplicaNotFound); !errors.Is(got, ErrReplicaNotFound) {
		t.Errorf("translateError(quicraft.ErrReplicaNotFound) = %v, want ErrReplicaNotFound", got)
	}
	if got := translateError(quicraft.ErrReplicaNotFound); errors.Is(got, ErrReplicaRemoved) {
		t.Error("translateError(quicraft.ErrReplicaNotFound) must not report ErrReplicaRemoved")
	}
}

// ---------------------------------------------------------------------------
// NewNodeHost must validate the NodeHostConfig
// ---------------------------------------------------------------------------

func TestNewNodeHost_RejectsInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	tests := []struct {
		name   string
		mutate func(*dbConfig.NodeHostConfig)
	}{
		{"EmptyNodeHostDir", func(c *dbConfig.NodeHostConfig) { c.NodeHostDir = "" }},
		{"EmptyWALDir", func(c *dbConfig.NodeHostConfig) { c.WALDir = "" }},
		{"EmptyRaftAddress", func(c *dbConfig.NodeHostConfig) { c.RaftAddress = "" }},
		{"ZeroRTT", func(c *dbConfig.NodeHostConfig) { c.RTTMillisecond = 0 }},
		{"Gossip", func(c *dbConfig.NodeHostConfig) {
			c.Gossip = dbConfig.GossipConfig{BindAddress: "localhost:9000"}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testNodeHostConfig(dir)
			tt.mutate(&cfg)

			nh, err := NewNodeHost(cfg)
			if err == nil {
				nh.Close()
				t.Fatal("NewNodeHost accepted an invalid config")
			}
			var ce *NodeHostConstructionError
			if !errors.As(err, &ce) {
				t.Fatalf("expected *NodeHostConstructionError, got %T: %v", err, err)
			}

			nh, err = NewNodeHostWithOptions(cfg,
				quicraft.WithMemoryLogDB(), quicraft.WithoutTransport(), quicraft.WithoutEncryption())
			if err == nil {
				nh.Close()
				t.Fatal("NewNodeHostWithOptions accepted an invalid config")
			}
			if !errors.As(err, &ce) {
				t.Fatalf("expected *NodeHostConstructionError, got %T: %v", err, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// quicraft's not-leader error must never reach the caller as ErrNotLeader, an
// error dragonboat does not have.
// ---------------------------------------------------------------------------

func TestNodeHost_NotLeaderSurfacesAsShardNotReady(t *testing.T) {
	nh := newTestNodeHost(t)

	// A shard that is joining has no leader, so every proposal path fails
	// fast with quicraft's not-leader error.
	cfg := dbConfig.Config{
		ShardID:      7,
		ReplicaID:    2,
		ElectionRTT:  10,
		HeartbeatRTT: 1,
	}
	if err := nh.StartReplica(nil, true, testSMFactory(), cfg); err != nil {
		t.Fatalf("StartReplica(join): %v", err)
	}

	session := nh.GetNoOPSession(7)
	_, err := nh.Propose(session, []byte("cmd"), time.Second)
	if err == nil {
		// This is a failure, not a t.Skip, which would disarm the whole test:
		// the ONE outcome that makes the three assertions below unreachable
		// must not be treated as a reason not to run them. And the
		// skipped outcome is not a benign "path not exercised" -- replica 2
		// was started with join=true, so it is in no committed configuration
		// and has no leader. A proposal it ACCEPTS is a raft safety defect on
		// its own, well before anything about the error mapping matters.
		t.Fatal("Propose succeeded on a joining, leaderless replica: a replica " +
			"in no committed configuration must never accept a proposal")
	}
	if errors.Is(err, ErrNotLeader) {
		t.Fatalf("Propose returned ErrNotLeader, an error dragonboat never returns: %v", err)
	}
	if !errors.Is(err, ErrShardNotReady) {
		t.Fatalf("Propose = %v, want ErrShardNotReady", err)
	}
	if !IsTempError(err) {
		t.Error("a leaderless proposal failure must be a temporary error")
	}
}

// ---------------------------------------------------------------------------
// configChangeIndex is ignored unless OrderedConfigChange is true
// ---------------------------------------------------------------------------

func TestNodeHost_ConfigChangeIndexIgnoredWhenUnordered(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	// The shard was started with OrderedConfigChange false (the dragonboat
	// default), so a stale cached index must not be forwarded.
	if got := nh.effectiveConfigChangeIndex(1, 99); got != 0 {
		t.Errorf("effectiveConfigChangeIndex = %d, want 0 when unordered", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A stale index must not produce dragonboat's non-existent
	// ErrStaleConfigChange.
	err := nh.SyncRequestAddNonVoting(ctx, 1, 2, "localhost:63002", 99)
	if errors.Is(err, ErrStaleConfigChange) {
		t.Fatalf("stale index rejected despite OrderedConfigChange=false: %v", err)
	}
}

// ---------------------------------------------------------------------------
// M: QueryRaftLog out-of-range resolves with RequestOutOfRange
// ---------------------------------------------------------------------------

func TestNodeHost_QueryRaftLog_OutOfRange(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	rs, err := nh.QueryRaftLog(1, 1_000_000, 1_000_010, 1024)
	if err != nil {
		t.Fatalf("QueryRaftLog must resolve out-of-range through the RequestState, got %v", err)
	}
	defer rs.Release()

	select {
	case r := <-rs.ResultC():
		if !r.RequestOutOfRange() {
			t.Fatalf("result code = %v, want RequestOutOfRange", r.code)
		}
		entries, lr := r.RaftLogs()
		if entries != nil {
			t.Errorf("expected nil entries, got %d", len(entries))
		}
		if lr.LastIndex == 0 {
			t.Error("expected the available LogRange so a paginating caller can re-anchor")
		}
	case <-time.After(time.Second):
		t.Fatal("pre-resolved RequestState must never block")
	}
}

// The range an out-of-range query reports is half-open, like the range of a
// completed query: passed straight back to QueryRaftLog it covers the retained
// entries up to the last applied one, that one included. The few entries of
// this test fit one read; a longer range can take several, because maxSize and
// the entry limit of a log read each end a query early.
func TestNodeHost_QueryRaftLog_OutOfRangeLogRangeIsHalfOpen(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	session := nh.GetNoOPSession(1)
	for i := 0; i < 5; i++ {
		if _, err := nh.SyncPropose(ctx, session, []byte("range")); err != nil {
			t.Fatalf("SyncPropose %d: %v", i, err)
		}
	}
	hostRange, err := nh.host.LogRange(1)
	if err != nil {
		t.Fatalf("host LogRange: %v", err)
	}

	reported := queryRaftLogResult(t, nh, 1_000_000, 1_000_010)
	if !reported.RequestOutOfRange() {
		t.Fatalf("result code = %v, want RequestOutOfRange", reported.code)
	}
	_, lr := reported.RaftLogs()
	want := LogRange{FirstIndex: hostRange.FirstIndex, LastIndex: hostRange.LastIndex + 1}
	if lr != want {
		t.Fatalf("reported LogRange = %+v, want %+v (host range %+v)", lr, want, hostRange)
	}

	completed := queryRaftLogResult(t, nh, lr.FirstIndex, lr.LastIndex)
	if !completed.Completed() {
		t.Fatalf("query over the reported range: code = %v, want RequestCompleted", completed.code)
	}
	entries, _ := completed.RaftLogs()
	if len(entries) == 0 {
		t.Fatal("query over the reported range returned no entries")
	}
	if got := entries[len(entries)-1].Index; got != hostRange.LastIndex {
		t.Fatalf("newest entry returned = %d, want %d", got, hostRange.LastIndex)
	}
}

// A replica whose log never held an entry reports the zero range, and so
// does a shard the host does not have.
func TestNodeHost_AvailableLogRange_EmptyLogIsZeroRange(t *testing.T) {
	nh := newTestNodeHost(t)
	if lr := nh.availableLogRange(7); lr != (LogRange{}) {
		t.Fatalf("availableLogRange(missing shard) = %+v, want the zero range", lr)
	}

	cfg := dbConfig.Config{
		ShardID: 2, ReplicaID: 2,
		ElectionRTT: 5, HeartbeatRTT: 1, CheckQuorum: true,
	}
	if err := nh.StartReplica(nil, true, testSMFactory(), cfg); err != nil {
		t.Fatalf("StartReplica(join): %v", err)
	}
	hostRange, err := nh.host.LogRange(2)
	if err != nil {
		t.Fatalf("host LogRange: %v", err)
	}
	if hostRange.FirstIndex != 0 || hostRange.LastIndex != 0 {
		t.Fatalf("host LogRange of a joining replica = %+v, want 0 and 0", hostRange)
	}
	if lr := nh.availableLogRange(2); lr != (LogRange{}) {
		t.Fatalf("availableLogRange(empty log) = %+v, want the zero range", lr)
	}
}

// queryRaftLogResult runs QueryRaftLog and returns its pre-resolved result.
func queryRaftLogResult(t *testing.T, nh *NodeHost, first, last uint64) RequestResult {
	t.Helper()
	rs, err := nh.QueryRaftLog(1, first, last, 1<<20)
	if err != nil {
		t.Fatalf("QueryRaftLog(%d, %d): %v", first, last, err)
	}
	defer rs.Release()
	select {
	case r := <-rs.ResultC():
		return r
	case <-time.After(time.Second):
		t.Fatal("pre-resolved RequestState must never block")
	}
	return RequestResult{}
}

// ---------------------------------------------------------------------------
// L: Sync* methods reject an already-expired deadline
// ---------------------------------------------------------------------------

func TestNodeHost_SyncMethodsRejectExpiredDeadline(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	session := nh.GetNoOPSession(1)
	if _, err := nh.SyncPropose(expired, session, []byte("x")); !errors.Is(err, ErrInvalidDeadline) {
		t.Errorf("SyncPropose = %v, want ErrInvalidDeadline", err)
	}
	if _, err := nh.SyncRead(expired, 1, nil); !errors.Is(err, ErrInvalidDeadline) {
		t.Errorf("SyncRead = %v, want ErrInvalidDeadline", err)
	}
	if _, err := nh.SyncGetShardMembership(expired, 1); !errors.Is(err, ErrInvalidDeadline) {
		t.Errorf("SyncGetShardMembership = %v, want ErrInvalidDeadline", err)
	}
	if err := nh.SyncRequestDeleteReplica(expired, 1, 2, 0); !errors.Is(err, ErrInvalidDeadline) {
		t.Errorf("SyncRequestDeleteReplica = %v, want ErrInvalidDeadline", err)
	}
	if _, err := nh.SyncRequestSnapshot(expired, 1, DefaultSnapshotOption); !errors.Is(err, ErrInvalidDeadline) {
		t.Errorf("SyncRequestSnapshot = %v, want ErrInvalidDeadline", err)
	}

	noDeadline := context.Background()
	if _, err := nh.SyncPropose(noDeadline, session, []byte("x")); !errors.Is(err, ErrDeadlineNotSet) {
		t.Errorf("SyncPropose(no deadline) = %v, want ErrDeadlineNotSet", err)
	}
}

// ---------------------------------------------------------------------------
// L: a timeout shorter than one RTT is rejected with ErrTimeoutTooSmall
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// L: Start*Replica validates initial member targets
// ---------------------------------------------------------------------------

func TestNodeHost_StartReplica_RejectsInvalidTarget(t *testing.T) {
	nh := newTestNodeHost(t)
	cfg := dbConfig.Config{
		ShardID:      5,
		ReplicaID:    1,
		ElectionRTT:  5,
		HeartbeatRTT: 1,
	}
	members := map[uint64]Target{1: "localhost:0"}
	if err := nh.StartReplica(members, false, testSMFactory(), cfg); !errors.Is(err, ErrInvalidTarget) {
		t.Errorf("StartReplica = %v, want ErrInvalidTarget", err)
	}
}

// ---------------------------------------------------------------------------
// L: GetLogReader reports ErrLogDBNotCreatedOrClosed for an unknown shard
// ---------------------------------------------------------------------------

func TestNodeHost_GetLogReader_UnknownShard(t *testing.T) {
	nh := newTestNodeHost(t)
	if _, err := nh.GetLogReader(4242); !errors.Is(err, ErrLogDBNotCreatedOrClosed) {
		t.Errorf("GetLogReader = %v, want ErrLogDBNotCreatedOrClosed", err)
	}
}

// ---------------------------------------------------------------------------
// L: RequestLeaderTransfer to an invalid target reports ErrInvalidTarget
// ---------------------------------------------------------------------------

func TestNodeHost_RequestLeaderTransfer_InvalidTarget(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)

	if err := nh.RequestLeaderTransfer(1, 0); !errors.Is(err, ErrInvalidTarget) {
		t.Errorf("RequestLeaderTransfer(0) = %v, want ErrInvalidTarget", err)
	}
}

// ---------------------------------------------------------------------------
// M: ShardInfo.Pending carries dragonboat's meaning, not a count
// ---------------------------------------------------------------------------

func TestShardInfo_PendingIsNothingAppliedYet(t *testing.T) {
	si := fromQuicraftShardInfo(quicraft.ShardInfo{
		ShardID:     1,
		LastApplied: 0,
		Pending:     4,
	})
	if !si.Pending {
		t.Error("Pending must be true while nothing has been applied")
	}
	if si.PendingProposals != 4 {
		t.Errorf("PendingProposals = %d, want 4", si.PendingProposals)
	}

	si = fromQuicraftShardInfo(quicraft.ShardInfo{
		ShardID:     1,
		LastApplied: 12,
		Pending:     0,
	})
	if si.Pending {
		t.Error("Pending must be false once entries have been applied")
	}
}

// ---------------------------------------------------------------------------
// ResultC must aggregate committed+applied when NotifyCommit is on
// ---------------------------------------------------------------------------

// TestRequestState_ResultC_OrdersCorrectlyWhenBothNotificationsAlreadyBuffered
// deterministically targets the commit-notification race window, instead of
// relying on production goroutine scheduling the way a consumer that
// calls ResultC immediately after Propose does (TestIntegration_DB_NotifyCommit_ProposalCommitted; so whether the commit
// notification has actually landed on the source channel by the time the
// aggregator's select runs is a scheduling accident -- under mutation testing
// it catches a relay-bridge design in only ~2% of individual runs).
//
// Each iteration busy-waits until BOTH rs.inner.CommittedC() and
// rs.CompletedC already have a buffered value -- i.e. the source-of-truth
// channels are populated with zero remaining asynchronous hop -- before
// ResultC is called for the first time. A relay bridge reading a separate,
// not-yet-relayed output channel would need its own extra goroutine
// schedule to catch up and could still lose the commit notification here;
// reading the source directly cannot. Under mutation testing a relay bridge
// fails ~39% of iterations; the test loops enough iterations in one run
// (<1-in-10000 chance of a false pass against a relay bridge)
// that a single `go test` invocation reliably catches a regression without
// depending on an external -count flag.
func TestRequestState_ResultC_OrdersCorrectlyWhenBothNotificationsAlreadyBuffered(t *testing.T) {
	cfg := testNodeHostConfig(t.TempDir())
	cfg.NotifyCommit = true
	nh := newTestNodeHostWithConfig(t, cfg)
	startTestShard(t, nh, 1, 1)
	session := nh.GetNoOPSession(1)

	const iterations = 20
	for i := 0; i < iterations; i++ {
		rs, err := nh.Propose(session, []byte("cmd"), 5*time.Second)
		if err != nil {
			t.Fatalf("iteration %d: Propose: %v", i, err)
		}

		deadline := time.Now().Add(5 * time.Second)
		for len(rs.inner.CommittedC()) == 0 || len(rs.CompletedC) == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("iteration %d: timed out waiting for both the commit and apply notifications to buffer on the source channels", i)
			}
			runtime.Gosched()
		}

		// Both source channels are buffered now; ResultC is called for the
		// very first time only after this point, so its aggregator
		// goroutine (and, in a relay-bridge design, the separate
		// commit-bridge goroutine) starts from a cold, unscheduled state
		// racing against already-ready data -- exactly the scenario that
		// can drop the commit notification.
		resultC := rs.ResultC()
		if resultC != rs.ResultC() {
			t.Fatalf("iteration %d: ResultC must return the same aggregate channel on every call", i)
		}

		select {
		case first := <-resultC:
			if first.code != RequestCommitted {
				t.Fatalf("iteration %d: first value = %v, want RequestCommitted", i, first.code)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: timed out waiting for the commit notification", i)
		}

		select {
		case second := <-resultC:
			if !second.Completed() {
				t.Fatalf("iteration %d: second value = %v, want Completed", i, second.code)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: timed out waiting for the apply result", i)
		}

		rs.Release()
	}
}

// TestRequestState_CommitBridgeIsLazy verifies no commit-notification
// goroutine is spawned until the caller asks for one. Dragonboat spawns
// its aggregate goroutine only when ResultC is called with NotifyCommit
// enabled; the adapter must not create a permanently parked goroutine per
// request.
func TestRequestState_CommitBridgeIsLazy(t *testing.T) {
	pool := quicraft.NewRequestStatePool()
	inner := pool.Get().(*quicraft.RequestState)
	rs := WrapRequestState(inner, true)
	defer rs.Release()

	rs.mu.Lock()
	created := rs.aggrC != nil
	rs.mu.Unlock()
	if created {
		t.Fatal("the aggregate bridge must not be created before ResultC is called")
	}

	if rs.ResultC() == nil {
		t.Fatal("ResultC must be non-nil once requested")
	}
	rs.mu.Lock()
	created = rs.aggrC != nil
	rs.mu.Unlock()
	if !created {
		t.Error("ResultC must create the aggregate bridge on first use")
	}
}

// ---------------------------------------------------------------------------
// L: on-disk state machines must reject tracked sessions
// ---------------------------------------------------------------------------

func TestNodeHost_OnDiskReplicaRejectsTrackedSession(t *testing.T) {
	nh := newTestNodeHost(t)

	members := map[uint64]Target{1: nh.RaftAddress()}
	cfg := dbConfig.Config{
		ShardID:      3,
		ReplicaID:    1,
		ElectionRTT:  5,
		HeartbeatRTT: 1,
		CheckQuorum:  true,
		// Also covers the WaitReady fix: dragonboat's startShard blocks
		// until the replica is initialized, so a proposal issued right
		// after the call must not fail as not ready.
		WaitReady: true,
	}
	if err := nh.StartOnDiskReplica(members, false, testOnDiskSMFactory(), cfg); err != nil {
		t.Fatalf("StartOnDiskReplica: %v", err)
	}
	if _, _, valid, err := nh.GetLeaderID(3); err != nil || !valid {
		t.Fatalf("WaitReady returned before a leader was known: valid=%v err=%v", valid, err)
	}

	tracked := dbClient.NewSession(3, nil)
	if _, err := nh.Propose(tracked, []byte("cmd"), time.Second); !errors.Is(err, ErrRejected) {
		t.Errorf("Propose(tracked session on on-disk SM) = %v, want ErrRejected", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := nh.SyncPropose(ctx, tracked, []byte("cmd")); !errors.Is(err, ErrRejected) {
		t.Errorf("SyncPropose(tracked session on on-disk SM) = %v, want ErrRejected", err)
	}

	tracked.Inner().PrepareForRegister()
	if _, err := nh.ProposeSession(tracked, time.Second); !errors.Is(err, ErrRejected) {
		t.Errorf("ProposeSession(tracked session on on-disk SM) = %v, want ErrRejected", err)
	}
}

// The on-disk session check must report a failed shard lookup, translated,
// rather than answer nil: a nil there told the caller the session was
// acceptable for a shard whose state machine type was never learned.
func TestNodeHost_RequireNoOPSessionOnDisk_ReportsLookupFailure(t *testing.T) {
	nh := newTestNodeHost(t)

	tracked := dbClient.NewSession(99, nil)
	if err := nh.requireNoOPSessionOnDisk(tracked); !errors.Is(err, ErrShardNotFound) {
		t.Errorf("requireNoOPSessionOnDisk(unknown shard) = %v, want ErrShardNotFound", err)
	}
	if err := nh.requireNoOPSessionOnDisk(nh.GetNoOPSession(99)); err != nil {
		t.Errorf("requireNoOPSessionOnDisk(NoOP session) = %v, want nil: a NoOP session needs no lookup", err)
	}
}

// ---------------------------------------------------------------------------
// Every timeout-taking async API rejects a timeout that is zero, negative or
// shorter than one RTT with ErrTimeoutTooSmall, mirroring dragonboat's
// zero-tick rejection in its propose, read, snapshot and config-change
// requests. A negative timeout used to wrap through uint64 into an enormous
// tick count and pass, and the membership requests never checked at all.
// ---------------------------------------------------------------------------

func TestNodeHost_CheckTimeout(t *testing.T) {
	nh := &NodeHost{config: dbConfig.NodeHostConfig{RTTMillisecond: 100}}
	tests := []struct {
		name    string
		timeout time.Duration
		wantErr bool
	}{
		{"zero", 0, true},
		{"minus one nanosecond", -time.Nanosecond, true},
		{"minus one hour", -time.Hour, true},
		{"min int64", math.MinInt64, true},
		{"below one RTT", 99 * time.Millisecond, true},
		{"one RTT less a nanosecond", 100*time.Millisecond - time.Nanosecond, true},
		{"exactly one RTT", 100 * time.Millisecond, false},
		{"several RTTs", time.Second, false},
		{"max int64", math.MaxInt64, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := nh.checkTimeout(tt.timeout)
			if tt.wantErr && !errors.Is(err, ErrTimeoutTooSmall) {
				t.Fatalf("checkTimeout(%v) = %v, want ErrTimeoutTooSmall", tt.timeout, err)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("checkTimeout(%v) = %v, want nil", tt.timeout, err)
			}
		})
	}
}

func TestNodeHost_TimeoutTakingAPIsRejectInvalidTimeout(t *testing.T) {
	cfg := testNodeHostConfig(t.TempDir())
	cfg.RTTMillisecond = 100
	nh := newTestNodeHostWithConfig(t, cfg)
	const (
		startedShard = 1
		missingShard = 99
	)
	startTestShard(t, nh, startedShard, 1)
	target := Target("localhost:63002")

	// The rejection cases target the started shard, so the rejection cannot
	// be a shard lookup failure. The valid case targets a shard that does not
	// exist, so an accepted timeout reaches the host and fails there without
	// changing the running shard's membership.
	apis := []struct {
		name string
		call func(shardID uint64, timeout time.Duration) (*RequestState, error)
	}{
		{"Propose", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.Propose(nh.GetNoOPSession(s), []byte("x"), d)
		}},
		{"ProposeSession", func(s uint64, d time.Duration) (*RequestState, error) {
			session := dbClient.NewSession(s, nil)
			session.PrepareForRegister()
			return nh.ProposeSession(session, d)
		}},
		{"ReadIndex", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.ReadIndex(s, d)
		}},
		{"RequestSnapshot", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestSnapshot(s, SnapshotOption{}, d)
		}},
		{"RequestAddReplica", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestAddReplica(s, 2, target, 0, d)
		}},
		{"RequestAddReplicaWithIdentity", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestAddReplicaWithIdentity(s, 2, target, "id", 0, d)
		}},
		{"RequestAddNonVoting", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestAddNonVoting(s, 2, target, 0, d)
		}},
		{"RequestAddNonVotingWithIdentity", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestAddNonVotingWithIdentity(s, 2, target, "id", 0, d)
		}},
		{"RequestAddWitness", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestAddWitness(s, 2, target, 0, d)
		}},
		{"RequestAddWitnessWithIdentity", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestAddWitnessWithIdentity(s, 2, target, "id", 0, d)
		}},
		{"RequestDeleteReplica", func(s uint64, d time.Duration) (*RequestState, error) {
			return nh.RequestDeleteReplica(s, 2, 0, d)
		}},
	}
	invalid := []struct {
		name    string
		timeout time.Duration
	}{
		{"zero", 0},
		{"negative", -time.Hour},
		{"min int64", math.MinInt64},
		{"below one RTT", 99 * time.Millisecond},
	}
	for _, api := range apis {
		for _, tc := range invalid {
			t.Run(api.name+"/"+tc.name, func(t *testing.T) {
				rs, err := api.call(startedShard, tc.timeout)
				if rs != nil {
					rs.Release()
				}
				if !errors.Is(err, ErrTimeoutTooSmall) {
					t.Fatalf("%s(%v) = %v, want ErrTimeoutTooSmall", api.name, tc.timeout, err)
				}
			})
		}
		t.Run(api.name+"/valid", func(t *testing.T) {
			rs, err := api.call(missingShard, time.Second)
			if rs != nil {
				rs.Release()
			}
			if errors.Is(err, ErrTimeoutTooSmall) {
				t.Fatalf("%s(1s) = %v, want the timeout accepted", api.name, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// writeRemovalMarker makes the marker durable end to end: the marker file,
// the marker directory's entry for it, AND NodeHostDir's entry for the marker
// directory. Without the last fsync a power loss can drop the freshly created
// marker directory, and with it the record that a replica ID was retired, so
// the ID could be started again on a non-persistent LogDB. A crash cannot be
// simulated with os.Stat, so the directory fsyncs are recorded and each one
// checks that what it makes durable already exists.
// ---------------------------------------------------------------------------

func TestWriteRemovalMarker_SyncsParentOfMarkerDir(t *testing.T) {
	for _, preexisting := range []bool{false, true} {
		name := "fresh marker dir"
		if preexisting {
			// A previous attempt may have created the directory and crashed
			// before its parent was synced, so the parent is synced anyway.
			name = "existing marker dir"
		}
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			dir := filepath.Join(parent, removedMarkerDirName)
			path := filepath.Join(dir, "1-1")
			if preexisting {
				if err := os.Mkdir(dir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			var synced []string
			record := func(d string) error {
				synced = append(synced, d)
				switch d {
				case parent:
					if _, err := os.Stat(dir); err != nil {
						t.Errorf("parent synced before the marker dir exists: %v", err)
					}
				case dir:
					if _, err := os.Stat(path); err != nil {
						t.Errorf("marker dir synced before the marker exists: %v", err)
					}
				}
				return nil
			}
			if err := writeRemovalMarker(record, dir, path); err != nil {
				t.Fatalf("writeRemovalMarker: %v", err)
			}
			want := []string{parent, dir}
			if len(synced) != len(want) || synced[0] != want[0] || synced[1] != want[1] {
				t.Fatalf("synced directories = %v, want %v", synced, want)
			}
		})
	}
}

func TestWriteRemovalMarker_ParentSyncFailureIsReported(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, removedMarkerDirName)
	errSync := errors.New("injected sync failure")
	syncDir := func(d string) error {
		if d == parent {
			return errSync
		}
		return nil
	}
	err := writeRemovalMarker(syncDir, dir, filepath.Join(dir, "1-1"))
	var rme *RemovalMarkerError
	if !errors.As(err, &rme) || rme.Op != "sync" || rme.Path != parent || !errors.Is(err, errSync) {
		t.Fatalf("writeRemovalMarker = %v, want RemovalMarkerError{sync %s}", err, parent)
	}
}

// NodeHostDir is created durably by quicraft.NewHost, so the marker directory
// is always exactly one level below an existing, synced directory. A missing
// NodeHostDir is reported rather than recreated: recreating it would leave an
// unsynced chain of directories above the marker.
func TestWriteRemovalMarker_MissingNodeHostDirIsReported(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "gone")
	dir := filepath.Join(parent, removedMarkerDirName)
	err := writeRemovalMarker(func(string) error { return nil }, dir, filepath.Join(dir, "1-1"))
	var rme *RemovalMarkerError
	if !errors.As(err, &rme) || rme.Op != "mkdir" || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("writeRemovalMarker = %v, want RemovalMarkerError{mkdir} wrapping fs.ErrNotExist", err)
	}
	if _, statErr := os.Stat(parent); !errors.Is(statErr, fs.ErrNotExist) {
		t.Fatalf("NodeHostDir was recreated: stat = %v", statErr)
	}
}

// blockingStateMachine blocks in Update on a "block" command until release
// is closed, so a proposal stays in flight while the test acts.
type blockingStateMachine struct {
	testStateMachine
	entered chan struct{}
	release chan struct{}
}

func (sm *blockingStateMachine) Update(entry dbSM.Entry) (dbSM.Result, error) {
	if string(entry.Cmd) == "block" {
		select {
		case sm.entered <- struct{}{}:
		default:
		}
		<-sm.release
	}
	return sm.testStateMachine.Update(entry)
}

// A proposal in flight when StopShard stops its shard ends with quicraft's
// ErrAborted. Dragonboat reports a request ended by shard closure as
// RequestTerminated, which is what RequestTerminated's comment promises.
func TestStopShard_InFlightProposalReportsTerminated(t *testing.T) {
	nh := newTestNodeHost(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce bool
	unblock := func() {
		if !releaseOnce {
			releaseOnce = true
			close(release)
		}
	}
	t.Cleanup(unblock)
	startTestShardWith(t, nh, 1, 1, func(uint64, uint64) dbSM.IStateMachine {
		return &blockingStateMachine{entered: entered, release: release}
	})

	// The first proposal holds the apply worker inside Update; the second
	// is then in flight behind it when the shard stops.
	first, err := nh.Propose(nh.GetNoOPSession(1), []byte("block"), 10*time.Second)
	if err != nil {
		t.Fatalf("Propose(block): %v", err)
	}
	defer first.Release()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("state machine never entered Update")
	}
	rs, err := nh.Propose(nh.GetNoOPSession(1), []byte("second"), 10*time.Second)
	if err != nil {
		t.Fatalf("Propose(second): %v", err)
	}
	defer rs.Release()

	stopped := make(chan error, 1)
	go func() { stopped <- nh.StopShard(1) }()

	var result RequestResult
	select {
	case result = <-rs.AppliedC():
	case <-time.After(5 * time.Second):
		unblock()
		select {
		case result = <-rs.AppliedC():
		case <-time.After(5 * time.Second):
			t.Fatal("in-flight proposal never resolved")
		}
	}
	unblock()
	if err := <-stopped; err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	if !result.Terminated() {
		t.Fatalf("in-flight proposal on a stopped shard: got %v, want RequestTerminated", result.code)
	}
}

// A snapshot request keeps RequestAborted for quicraft's ErrAborted: there it
// also means a transient refusal that a retry clears.
func TestStopShard_SnapshotWrapperKeepsAborted(t *testing.T) {
	if got := translateResultCode(quicraft.ErrAborted); got != RequestAborted {
		t.Fatalf("translateResultCode(ErrAborted) = %v, want RequestAborted", got)
	}
	rs := wrapShardRequestState(nil, 1, nil, false)
	if !rs.abortTerminates {
		t.Fatal("wrapShardRequestState: abortTerminates not set")
	}
	if wrapRequestState(nil, 1, nil, false).abortTerminates {
		t.Fatal("wrapRequestState (snapshots): abortTerminates set")
	}
}

// A session registration the state machine refuses (it returned a value
// other than the client ID) is reported as RequestRejected, Dragonboat's
// code for a refused session, not the generic RequestAborted.
func TestTranslateResultCode_RegisterSessionRefused(t *testing.T) {
	refused := &quicraft.SessionError{ClientID: 7, Op: "register", Err: quicraft.ErrInvalidOperation}
	if got := registerSessionResult(refused, nil).code; got != RequestRejected {
		t.Fatalf("refused registration: got %v, want RequestRejected", got)
	}
	if got := registerSessionResult(quicraft.ErrTimeout, nil).code; got != RequestTimeout {
		t.Fatalf("registration timeout: got %v, want RequestTimeout", got)
	}
	other := &quicraft.SessionError{ClientID: 7, Op: "close", Err: quicraft.ErrInvalidOperation}
	if got := registerSessionResult(other, nil).code; got == RequestRejected {
		t.Fatalf("a close error is not a refused registration: got %v", got)
	}
}

// A session registration that reaches its shard only after the shard stopped
// is reported as RequestTerminated, like one the stop finds in flight.
// ProposeSession registers in a goroutine of its own, after it has found the
// shard; the test makes the goroutine's two calls once StopShard returned.
func TestRegisterSessionResult_ShardStoppedBeforeRegistration(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)
	session := dbClient.NewSession(1, nil)
	session.PrepareForRegister()
	if err := nh.StopShard(1); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := nh.host.RegisterSession(ctx, session.Inner())
	if !errors.Is(err, quicraft.ErrShardNotFound) {
		t.Fatalf("RegisterSession on a stopped shard: %v, want ErrShardNotFound", err)
	}
	if r := registerSessionResult(err, nil); !r.Terminated() {
		t.Fatalf("registration on a stopped shard: got %v, want RequestTerminated", r.code)
	}
	// Only a registration reads the error this way.
	if got := translateResultCode(err); got != RequestAborted {
		t.Fatalf("translateResultCode(ErrShardNotFound) = %v, want RequestAborted", got)
	}
}

// ErrShardNotReady is RequestTerminated only when the second lookup says that
// the shard or the host stopped; the lookup changes no other error's code.
func TestRegisterSessionResult_NotReadyFollowsLookup(t *testing.T) {
	for _, tc := range []struct {
		name           string
		err, lookupErr error
		want           RequestResultCode
	}{
		{"not ready, shard runs", quicraft.ErrShardNotReady, nil, RequestDropped},
		{"not ready, shard stopped", quicraft.ErrShardNotReady, quicraft.ErrShardNotFound, RequestTerminated},
		{"not ready, host closed", quicraft.ErrShardNotReady, quicraft.ErrClosed, RequestTerminated},
		{"not ready, lookup failed otherwise", quicraft.ErrShardNotReady, quicraft.ErrTimeout, RequestDropped},
		{"no leader, shard stopped", quicraft.ErrNotLeader, quicraft.ErrShardNotFound, RequestDropped},
		{"timeout, host closed", quicraft.ErrTimeout, quicraft.ErrClosed, RequestTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := registerSessionResult(tc.err, tc.lookupErr).code; got != tc.want {
				t.Fatalf("registerSessionResult(%v, %v) = %v, want %v", tc.err, tc.lookupErr, got, tc.want)
			}
		})
	}
}

// A registration the host answered with ErrShardNotReady is RequestDropped
// while its shard runs, and RequestTerminated once the shard stopped or the
// host closed. The test passes the error in and lets a real host answer the
// second lookup; TestProposeSession_StopInsideRegistration reads the result
// from ResultC.
func TestRegisterSessionResult_NotReadyOnRealHost(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(nh *NodeHost) error
	}{
		{"StopShard", func(nh *NodeHost) error { return nh.StopShard(1) }},
		{"Close", func(nh *NodeHost) error { nh.Close(); return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nh := newTestNodeHost(t)
			startTestShard(t, nh, 1, 1)
			if r := nh.registrationFailure(1, quicraft.ErrShardNotReady); !r.Dropped() {
				t.Fatalf("on a running shard: got %v, want RequestDropped", r.code)
			}
			if err := tc.stop(nh); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if r := nh.registrationFailure(1, quicraft.ErrShardNotReady); !r.Terminated() {
				t.Fatalf("after %s: got %v, want RequestTerminated", tc.name, r.code)
			}
		})
	}
}

// A shard that stops inside a registration, after ProposeSession found it,
// delivers RequestTerminated through the RequestState; a shard that still runs
// delivers RequestDropped. The test takes ProposeSession's register path with
// a register function that stops the shard on the real host and then returns
// the engine's ErrShardNotReady, so the order needs no sleep.
func TestProposeSession_StopInsideRegistration(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(nh *NodeHost) error
		want RequestResultCode
	}{
		{"StopShard", func(nh *NodeHost) error { return nh.StopShard(1) }, RequestTerminated},
		{"shard runs", func(*NodeHost) error { return nil }, RequestDropped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nh := newTestNodeHost(t)
			startTestShard(t, nh, 1, 1)
			session := dbClient.NewSession(1, nil)
			session.PrepareForRegister()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			rs := nh.registerAsync(ctx, cancel, session,
				func(context.Context, *quicraft.Session) (*quicraft.Session, error) {
					if err := tc.stop(nh); err != nil {
						t.Errorf("%s: %v", tc.name, err)
					}
					return nil, quicraft.ErrShardNotReady
				})
			defer rs.Release()

			select {
			case r := <-rs.ResultC():
				if r.code != tc.want {
					t.Fatalf("ResultC delivered %v, want %v", r.code, tc.want)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("ResultC delivered no result")
			}
		})
	}
}

// A shard that stops right after ProposeSession found it does not fail the
// call: the call returns a request, and ResultC delivers RequestTerminated.
// The replaced lookup asks the real host and stops the shard before it returns
// the host's answer, so a second lookup after it would meet the stopped shard
// and return ErrShardNotFound. Every nh.host.ShardInfo call goes through it, so
// the count, read after the result is delivered, covers the whole operation,
// with the registration that runs in its own goroutine.
func TestProposeSession_StopAfterLookup(t *testing.T) {
	nh := newTestNodeHost(t)
	startTestShard(t, nh, 1, 1)
	session := dbClient.NewSession(1, nil)
	session.PrepareForRegister()

	var lookups atomic.Int64
	lookup := nh.host.shardInfo
	nh.host.shardInfo = func(shardID uint64) (*quicraft.ShardInfo, error) {
		lookups.Add(1)
		info, err := lookup(shardID)
		if err != nil {
			return nil, err
		}
		if err := nh.StopShard(shardID); err != nil {
			t.Errorf("StopShard: %v", err)
		}
		return info, nil
	}

	rs, err := nh.ProposeSession(session, 10*time.Second)
	if err != nil {
		t.Fatalf("ProposeSession with a stop after the lookup: %v after %d lookups, want a request", err, lookups.Load())
	}
	defer rs.Release()

	select {
	case r := <-rs.ResultC():
		if !r.Terminated() {
			t.Fatalf("ResultC delivered %v, want RequestTerminated", r.code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("ResultC delivered no result")
	}
	if got := lookups.Load(); got != 1 {
		t.Errorf("ProposeSession looked the shard up %d times, want once", got)
	}
}

// startUnreadyReplica starts replica 1 of a three-member shard on nh with
// WaitReady set. The other two members never start, so no leader appears.
func startUnreadyReplica(nh *NodeHost, shardID uint64) error {
	members := map[uint64]Target{
		1: nh.RaftAddress(),
		2: "localhost:63998",
		3: "localhost:63999",
	}
	cfg := dbConfig.Config{
		ShardID:      shardID,
		ReplicaID:    1,
		ElectionRTT:  5,
		HeartbeatRTT: 1,
		CheckQuorum:  true,
		WaitReady:    true,
	}
	return nh.StartReplica(members, false, testSMFactory(), cfg)
}

// WaitReady gives up after its timeout: the start returns nil, logs a
// warning, and the shard still has no leader.
func TestWaitReady_TimeoutReturnsNilWithoutLeader(t *testing.T) {
	saved := waitReadyTimeout
	waitReadyTimeout = 200 * time.Millisecond
	t.Cleanup(func() { waitReadyTimeout = saved })

	nh := newTestNodeHost(t)
	start := time.Now()
	if err := startUnreadyReplica(nh, 1); err != nil {
		t.Fatalf("StartReplica with WaitReady: %v, want nil after the timeout", err)
	}
	if elapsed := time.Since(start); elapsed < waitReadyTimeout {
		t.Fatalf("StartReplica returned after %v, before the %v wait", elapsed, waitReadyTimeout)
	}
	if _, _, valid, err := nh.GetLeaderID(1); err != nil || valid {
		t.Fatalf("GetLeaderID = valid %v, err %v; want no leader", valid, err)
	}
}

// A shard stopped, or a host closed, while WaitReady polls never becomes
// ready: the wait returns at once instead of running out its full timeout.
func TestWaitReady_ReturnsWhenShardStoppedOrHostClosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(nh *NodeHost) error
	}{
		{"StopShard", func(nh *NodeHost) error { return nh.StopShard(1) }},
		{"Close", func(nh *NodeHost) error { nh.Close(); return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if waitReadyTimeout < 20*time.Second {
				t.Fatalf("waitReadyTimeout = %v; the test needs the long production wait", waitReadyTimeout)
			}
			nh := newTestNodeHost(t)
			done := make(chan error, 1)
			go func() { done <- startUnreadyReplica(nh, 1) }()

			// Stop once the shard is registered and the wait is polling.
			deadline := time.Now().Add(5 * time.Second)
			for {
				if _, err := nh.GetShardMembership(1); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("shard never registered")
				}
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(50 * time.Millisecond)
			if err := tc.stop(nh); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("StartReplica: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("WaitReady kept polling after the shard was stopped")
			}
		})
	}
}

// A nil create function is refused with the invalid-config error before
// anything is stored or registered; it must not panic in StartShard, and a
// later start of the same replica with a real function succeeds.
func TestStartShard_NilCreateFunctionRejected(t *testing.T) {
	members := func(nh *NodeHost) map[uint64]Target { return map[uint64]Target{1: nh.RaftAddress()} }
	cfg := dbConfig.Config{ShardID: 1, ReplicaID: 1, ElectionRTT: 5, HeartbeatRTT: 1}
	for _, tc := range []struct {
		name string
		nil  func(nh *NodeHost) error
		real func(nh *NodeHost) error
	}{
		{
			"StartReplica",
			func(nh *NodeHost) error { return nh.StartReplica(members(nh), false, nil, cfg) },
			func(nh *NodeHost) error { return nh.StartReplica(members(nh), false, testSMFactory(), cfg) },
		},
		{
			"StartConcurrentReplica",
			func(nh *NodeHost) error { return nh.StartConcurrentReplica(members(nh), false, nil, cfg) },
			func(nh *NodeHost) error {
				return nh.StartConcurrentReplica(members(nh), false, testConcurrentSMFactory(), cfg)
			},
		},
		{
			"StartOnDiskReplica",
			func(nh *NodeHost) error { return nh.StartOnDiskReplica(members(nh), false, nil, cfg) },
			func(nh *NodeHost) error { return nh.StartOnDiskReplica(members(nh), false, testOnDiskSMFactory(), cfg) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nh := newTestNodeHost(t)
			err := tc.nil(nh)
			if !errors.Is(err, ErrInvalidShardSettings) {
				t.Fatalf("%s(nil create) = %v, want ErrInvalidShardSettings", tc.name, err)
			}
			if _, ok := nh.shardConfigs.Load(uint64(1)); ok {
				t.Fatalf("%s(nil create) stored the shard config", tc.name)
			}
			if err := tc.real(nh); err != nil {
				t.Fatalf("%s with a real create function after the refusal: %v", tc.name, err)
			}
		})
	}
}
