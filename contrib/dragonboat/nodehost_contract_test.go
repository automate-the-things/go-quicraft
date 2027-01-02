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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	dbClient "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/client"
	"github.com/jeremyhahn/go-quicraft/contrib/dragonboat/config"
	sm "github.com/jeremyhahn/go-quicraft/contrib/dragonboat/statemachine"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// contractTimeout is the limit of one step of a test, not of the test: a
// slow machine may need longer for all the steps together.
const contractTimeout = 20 * time.Second

// recordingSM records every command it applies, in order.
type recordingSM struct {
	mu   sync.Mutex
	cmds [][]byte
}

func (r *recordingSM) Update(e sm.Entry) (sm.Result, error) {
	r.mu.Lock()
	r.cmds = append(r.cmds, bytes.Clone(e.Cmd))
	r.mu.Unlock()
	return sm.Result{Value: uint64(len(e.Cmd))}, nil
}

func (r *recordingSM) Lookup(any) (any, error) { return r.applied(), nil }

func (r *recordingSM) SaveSnapshot(w io.Writer, _ sm.ISnapshotFileCollection, _ <-chan struct{}) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.cmds {
		if _, err := fmt.Fprintf(w, "%d:", len(c)); err != nil {
			return err
		}
		if _, err := w.Write(c); err != nil {
			return err
		}
	}
	return nil
}

func (r *recordingSM) RecoverFromSnapshot(rd io.Reader, _ []sm.SnapshotFile, _ <-chan struct{}) error {
	_, err := io.Copy(io.Discard, rd)
	return err
}

func (r *recordingSM) Close() error { return nil }

func (r *recordingSM) applied() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]byte(nil), r.cmds...)
}

// contractCluster is a three-replica shard on three NodeHosts that talk
// over mutual TLS on loopback.
type contractCluster struct {
	hosts map[uint64]*NodeHost
	sms   map[uint64]*recordingSM
}

const contractShardID = 1

// contractUDPAddr reserves a loopback UDP port and releases it, so a
// NodeHost can bind an address its peers can dial.
func contractUDPAddr(ctx context.Context, t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	pc, err := lc.ListenPacket(ctx, "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve UDP port: %v", err)
	}
	addr := pc.LocalAddr().String()
	if err := pc.Close(); err != nil {
		t.Fatalf("release UDP port: %v", err)
	}
	return addr
}

// contractMTLSHost starts a NodeHost serving mutual TLS from files on addr.
func contractMTLSHost(t *testing.T, files testpki.Files, addr string) *NodeHost {
	t.Helper()
	dir := t.TempDir()
	nh, err := NewNodeHost(config.NodeHostConfig{
		DeploymentID:   1,
		WALDir:         filepath.Join(dir, "wal"),
		NodeHostDir:    filepath.Join(dir, "data"),
		RaftAddress:    addr,
		ListenAddress:  addr,
		RTTMillisecond: 20,
		MutualTLS:      true,
		CAFile:         files.CAFile,
		CertFile:       files.CertFile,
		KeyFile:        files.KeyFile,
	})
	if err != nil {
		t.Fatalf("NewNodeHost: %v", err)
	}
	t.Cleanup(nh.Close)
	return nh
}

// contractSteadyID is the replica contractCluster.leader makes the leader.
const contractSteadyID = 1

// contractStepOverran returns an error when a step that returned at now
// overran ctx. It compares now with the deadline itself: ctx.Err can still be
// nil just after the deadline, until the timer of the context fires.
func contractStepOverran(ctx context.Context, now time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !now.Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// fatalReporter is the part of testing.TB contractStartupStep uses.
type fatalReporter interface {
	Helper()
	Fatalf(format string, args ...any)
}

// contractStartupStep fails the test when the startup deadline of ctx passed
// during step. NewNodeHost and StartReplica take no context, so a step that
// overran is found when it returns.
func contractStartupStep(ctx context.Context, t fatalReporter, step string) {
	t.Helper()
	if err := contractStepOverran(ctx, time.Now()); err != nil {
		t.Fatalf("cluster startup passed its deadline during %s: %v", step, err)
	}
}

// pendingDeadlineContext has a deadline and never reports an error, as a
// context does between its deadline and the moment its timer fires.
type pendingDeadlineContext struct {
	context.Context
	deadline time.Time
}

func (c pendingDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

func (pendingDeadlineContext) Err() error { return nil }

// fatalRecorder counts the fatal failures reported to it. Its Fatalf returns,
// unlike that of a test.
type fatalRecorder struct{ fatals int }

func (*fatalRecorder) Helper() {}

func (r *fatalRecorder) Fatalf(string, ...any) { r.fatals++ }

// TestContractStartupStep_LateStepIsRefused: the startup check refuses a step
// that returns at or after the deadline, also while the context does not
// report it yet, and a step whose context was cancelled before its deadline.
func TestContractStartupStep_LateStepIsRefused(t *testing.T) {
	deadline := time.Now().Add(time.Hour)
	pendingCtx := pendingDeadlineContext{context.Background(), deadline}
	cancelled, cancel := context.WithDeadline(context.Background(), deadline)
	cancel()
	for _, tc := range []struct {
		name    string
		ctx     context.Context
		now     time.Time
		refused bool
	}{
		{"before the deadline", pendingCtx, deadline.Add(-time.Nanosecond), false},
		{"at the deadline", pendingCtx, deadline, true},
		{"after the deadline", pendingCtx, deadline.Add(time.Nanosecond), true},
		{"cancelled before the deadline", cancelled, deadline.Add(-time.Minute), true},
		{"no deadline", context.Background(), deadline, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := contractStepOverran(tc.ctx, tc.now); (err != nil) != tc.refused {
				t.Fatalf("contractStepOverran = %v, want an error: %t", err, tc.refused)
			}
		})
	}

	for _, tc := range []struct {
		name     string
		deadline time.Time
		fatals   int
	}{
		{"the helper, before the deadline", time.Now().Add(time.Hour), 0},
		{"the helper, after the deadline", time.Now().Add(-time.Hour), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rec fatalRecorder
			contractStartupStep(pendingDeadlineContext{context.Background(), tc.deadline}, &rec, "a step")
			if rec.fatals != tc.fatals {
				t.Fatalf("contractStartupStep reported %d fatal failures, want %d", rec.fatals, tc.fatals)
			}
		})
	}
}

// newContractCluster starts a three-replica shard whose leader keeps its
// office however slow the machine is. A leader cut off from its followers
// steps down after its own election timeout, and replica contractSteadyID
// has one of a minute, three times the limit of a step: once it leads, a test
// may stop the followers and take its time over the next step. With PreVote,
// and an election timeout of at least a second, a follower that is short of
// CPU does not depose it.
func newContractCluster(ctx context.Context, t *testing.T) *contractCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	c := &contractCluster{
		hosts: make(map[uint64]*NodeHost),
		sms:   make(map[uint64]*recordingSM),
	}
	members := make(map[uint64]Target)
	identities := make(map[uint64]string)
	for id := uint64(1); id <= 3; id++ {
		nh := contractMTLSHost(t, ca.LeafFiles(t, t.TempDir()), contractUDPAddr(ctx, t))
		c.hosts[id] = nh
		c.sms[id] = &recordingSM{}
		members[id] = nh.RaftAddress()
		identities[id] = nh.NodeIdentity()
		contractStartupStep(ctx, t, fmt.Sprintf("the creation of NodeHost %d", id))
	}
	for id, nh := range c.hosts {
		rec := c.sms[id]
		electionRTT := uint64(50)
		if id == contractSteadyID {
			electionRTT = 3000
		}
		if err := nh.StartReplica(members, false, func(uint64, uint64) sm.IStateMachine { return rec }, config.Config{
			ShardID:          contractShardID,
			ReplicaID:        id,
			MemberIdentities: identities,
			ElectionRTT:      electionRTT,
			HeartbeatRTT:     1,
			PreVote:          true,
		}); err != nil {
			t.Fatalf("StartReplica %d: %v", id, err)
		}
		// Runs before the hosts close. A leader still holding a proposal it
		// cannot commit would make Close wait for its whole drain timeout.
		t.Cleanup(func() {
			if err := nh.StopShard(contractShardID); err != nil && !errors.Is(err, ErrShardNotFound) {
				t.Errorf("StopShard on replica %d at the end of the test: %v", id, err)
			}
		})
		contractStartupStep(ctx, t, fmt.Sprintf("StartReplica %d", id))
	}
	return c
}

// leader waits until every replica agrees that contractSteadyID leads, and
// returns it. Another replica that is elected first is asked to hand over.
func (c *contractCluster) leader(ctx context.Context, t *testing.T) uint64 {
	t.Helper()
	var transferErr error
	for {
		var agreed uint64
		ok := true
		for _, nh := range c.hosts {
			id, _, valid, err := nh.GetLeaderID(contractShardID)
			if err != nil || !valid || (agreed != 0 && id != agreed) {
				ok = false
				break
			}
			agreed = id
		}
		if ok && agreed == contractSteadyID {
			return agreed
		}
		if ok && agreed != 0 {
			transferErr = c.hosts[agreed].RequestLeaderTransfer(contractShardID, contractSteadyID)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("replica %d is not the agreed leader before the deadline: last transfer error: %v", contractSteadyID, transferErr)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// startContractCluster starts a cluster and waits for its leader, each with
// its own deadline, and returns both.
func startContractCluster(t *testing.T) (*contractCluster, uint64) {
	t.Helper()
	startCtx, cancelStart := context.WithTimeout(context.Background(), contractTimeout)
	defer cancelStart()
	c := newContractCluster(startCtx, t)
	leaderCtx, cancelLeader := context.WithTimeout(context.Background(), contractTimeout)
	defer cancelLeader()
	return c, c.leader(leaderCtx, t)
}

// contractPropose makes one synchronous proposal with its own deadline.
func contractPropose(nh *NodeHost, cmd []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), contractTimeout)
	defer cancel()
	_, err := nh.SyncPropose(ctx, nh.GetNoOPSession(contractShardID), cmd)
	return err
}

// contractSnapshot requests one snapshot synchronously with its own deadline.
func contractSnapshot(nh *NodeHost, opt SnapshotOption) (uint64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), contractTimeout)
	defer cancel()
	return nh.SyncRequestSnapshot(ctx, contractShardID, opt)
}

// awaitApplied waits until replica id has applied n commands and returns
// what it applied. It fails when the replica applies no further command for
// contractTimeout.
func (c *contractCluster) awaitApplied(t *testing.T, id uint64, n int) [][]byte {
	t.Helper()
	last, progress := 0, time.Now()
	for {
		got := c.sms[id].applied()
		if len(got) >= n {
			return got
		}
		if len(got) > last {
			last, progress = len(got), time.Now()
		} else if time.Since(progress) > contractTimeout {
			t.Fatalf("replica %d applied %d of %d commands, and no further one for %v", id, len(got), n, contractTimeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestContract_ProposeCopiesCommand: Dragonboat lets the caller reuse the
// command buffer as soon as Propose or SyncPropose returns. Overwriting it
// at once must not change what any of the three replicas applies.
func TestContract_ProposeCopiesCommand(t *testing.T) {
	c, leaderID := startContractCluster(t)
	nh := c.hosts[leaderID]
	session := nh.GetNoOPSession(contractShardID)

	const n = 64
	want := make([][]byte, 0, 2*n)
	buf := make([]byte, 256)
	states := make([]*RequestState, 0, n)
	for i := 0; i < n; i++ {
		for j := range buf {
			buf[j] = byte(i + 1)
		}
		want = append(want, bytes.Clone(buf))
		// All n are in flight together, so the last one may wait behind
		// the others. The limit of a step applies to the wait for each result.
		rs, err := nh.Propose(session, buf, n*contractTimeout)
		states = append(states, contractRequest(t, fmt.Sprintf("Propose %d", i), rs, err))
		for j := range buf {
			buf[j] = 0xFF
		}
	}
	for i, rs := range states {
		if r := awaitResult(t, fmt.Sprintf("Propose %d", i), rs); !r.Completed() {
			t.Fatalf("Propose %d: result %v", i, r)
		}
	}
	for i := 0; i < n; i++ {
		for j := range buf {
			buf[j] = byte(0x80 + i)
		}
		want = append(want, bytes.Clone(buf))
		if err := contractPropose(nh, buf); err != nil {
			t.Fatalf("SyncPropose %d: %v", i, err)
		}
		for j := range buf {
			buf[j] = 0xFF
		}
	}

	for id := range c.sms {
		got := c.awaitApplied(t, id, len(want))
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("replica %d applied command %d as %x..., want %x...", id, i, got[i][:4], want[i][:4])
			}
		}
	}
}

// queryLog runs QueryRaftLog and returns its resolved result.
func queryLog(t *testing.T, nh *NodeHost, first, last uint64) RequestResult {
	t.Helper()
	rs, err := nh.QueryRaftLog(contractShardID, first, last, 1<<30)
	if err != nil {
		t.Fatalf("QueryRaftLog(%d, %d): %v", first, last, err)
	}
	return awaitResult(t, fmt.Sprintf("QueryRaftLog(%d, %d)", first, last), rs)
}

// TestContract_QueryRaftLogCommittedOnly: Dragonboat's QueryRaftLog returns
// committed entries only. A range past the end of the log returns the
// committed part, and a leader cut off from its quorum does not return the
// entry it appended but could not commit.
func TestContract_QueryRaftLogCommittedOnly(t *testing.T) {
	c, leaderID := startContractCluster(t)
	nh := c.hosts[leaderID]
	if err := contractPropose(nh, []byte("committed")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	reader, err := nh.GetLogReader(contractShardID)
	if err != nil {
		t.Fatalf("GetLogReader: %v", err)
	}
	first, last := reader.GetRange()

	r := queryLog(t, nh, first, last+100)
	if !r.Completed() {
		t.Fatalf("QueryRaftLog past the end: result %v, want Completed", r)
	}
	entries, _ := r.RaftLogs()
	if len(entries) == 0 || entries[len(entries)-1].Index != last {
		t.Fatalf("QueryRaftLog past the end returned %d entries, want up to index %d", len(entries), last)
	}

	for id, h := range c.hosts {
		if id != leaderID {
			if err := h.StopShard(contractShardID); err != nil {
				t.Fatalf("StopShard on replica %d: %v", id, err)
			}
		}
	}
	rs, err := nh.Propose(nh.GetNoOPSession(contractShardID), []byte("pending"), contractTimeout)
	if err != nil {
		t.Fatalf("Propose on the cut-off leader: %v", err)
	}
	defer rs.Release()
	var pending uint64
	appendLimit := time.After(contractTimeout)
	for pending == 0 {
		if _, l := reader.GetRange(); l > last {
			pending = l
			break
		}
		select {
		case <-appendLimit:
			t.Fatal("the cut-off leader did not append the proposal before the deadline")
		case <-time.After(5 * time.Millisecond):
		}
	}

	r = queryLog(t, nh, first, pending+1)
	if !r.Completed() {
		t.Fatalf("QueryRaftLog on the cut-off leader: result %v, want Completed", r)
	}
	entries, _ = r.RaftLogs()
	for _, e := range entries {
		if e.Index > last {
			t.Fatalf("QueryRaftLog returned entry %d, which was never committed (commit index %d)", e.Index, last)
		}
	}
	if r = queryLog(t, nh, pending, pending+1); !r.RequestOutOfRange() {
		t.Fatalf("QueryRaftLog of only the uncommitted entry: result %v, want RequestOutOfRange", r)
	}
}

// newSingleContractHost starts a one-replica shard on a NodeHost with an
// in-memory log and no transport, and waits for its leader.
func newSingleContractHost(_ context.Context, t *testing.T, factory sm.CreateStateMachineFunc) *NodeHost {
	t.Helper()
	nh := newTestNodeHost(t)
	startTestShardWith(t, nh, contractShardID, 1, factory)
	return nh
}

func recordingFactory(uint64, uint64) sm.IStateMachine { return &recordingSM{} }

// TestContract_ExportedEmptyPath: Dragonboat checks the export directory
// whenever Exported is set, so an empty ExportPath is ErrDirNotExist.
func TestContract_ExportedEmptyPath(t *testing.T) {
	nh := newSingleContractHost(context.Background(), t, recordingFactory)
	opt := SnapshotOption{Exported: true}
	if _, err := contractSnapshot(nh, opt); !errors.Is(err, ErrDirNotExist) {
		t.Fatalf("SyncRequestSnapshot(Exported, no path) = %v, want ErrDirNotExist", err)
	}
	if rs, err := nh.RequestSnapshot(contractShardID, opt, contractTimeout); !errors.Is(err, ErrDirNotExist) {
		if rs != nil {
			rs.Release()
		}
		t.Fatalf("RequestSnapshot(Exported, no path) = %v, want ErrDirNotExist", err)
	}
}

// TestContract_RepeatSnapshotRejected: a snapshot request that finds
// nothing new since the last snapshot takes none, which Dragonboat
// reports as ErrRejected (Sync) and RequestRejected (async).
func TestContract_RepeatSnapshotRejected(t *testing.T) {
	nh := newSingleContractHost(context.Background(), t, recordingFactory)
	if err := contractPropose(nh, []byte("x")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	idx, err := contractSnapshot(nh, SnapshotOption{})
	if err != nil || idx == 0 {
		t.Fatalf("first SyncRequestSnapshot = %d, %v, want a snapshot", idx, err)
	}
	if idx, err := contractSnapshot(nh, SnapshotOption{}); !errors.Is(err, ErrRejected) {
		t.Fatalf("repeat SyncRequestSnapshot = %d, %v, want ErrRejected", idx, err)
	}
	rs, err := nh.RequestSnapshot(contractShardID, SnapshotOption{}, contractTimeout)
	if err != nil {
		t.Fatalf("repeat RequestSnapshot: %v", err)
	}
	if r := awaitResult(t, "repeat RequestSnapshot", rs); !r.Rejected() {
		t.Fatalf("repeat RequestSnapshot: result %v, want Rejected", r)
	}
}

// TestContract_RequestSnapshotAsync drives the asynchronous RequestSnapshot
// on its own, without a SyncRequestSnapshot before it: a snapshot reports
// Completed with its index, a repeat with nothing new reports Rejected, an
// Exported request without a path fails at once, and a snapshot after a new
// entry completes at a higher index.
func TestContract_RequestSnapshotAsync(t *testing.T) {
	nh := newSingleContractHost(context.Background(), t, recordingFactory)
	request := func(what string) RequestResult {
		t.Helper()
		rs, err := nh.RequestSnapshot(contractShardID, SnapshotOption{}, contractTimeout)
		if err != nil {
			t.Fatalf("%s: RequestSnapshot: %v", what, err)
		}
		return awaitResult(t, what, rs)
	}
	if err := contractPropose(nh, []byte("x")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	first := request("first snapshot")
	if !first.Completed() || first.SnapshotIndex() == 0 {
		t.Fatalf("first snapshot: result %v at index %d, want Completed at an index above 0", first, first.SnapshotIndex())
	}
	if r := request("repeat snapshot"); !r.Rejected() {
		t.Fatalf("repeat snapshot: result %v, want Rejected", r)
	}
	if rs, err := nh.RequestSnapshot(contractShardID, SnapshotOption{Exported: true}, contractTimeout); !errors.Is(err, ErrDirNotExist) || rs != nil {
		if rs != nil {
			rs.Release()
		}
		t.Fatalf("exported snapshot without a path: %v, %v, want a nil RequestState and ErrDirNotExist", rs, err)
	}
	if err := contractPropose(nh, []byte("y")); err != nil {
		t.Fatalf("second SyncPropose: %v", err)
	}
	second := request("snapshot after a new entry")
	if !second.Completed() || second.SnapshotIndex() <= first.SnapshotIndex() {
		t.Fatalf("snapshot after a new entry: result %v at index %d, want Completed above %d", second, second.SnapshotIndex(), first.SnapshotIndex())
	}
}

// TestContract_RequestSnapshotExportNothingNew checks the documented outcome
// of an export that finds nothing new since the last snapshot: the
// asynchronous form resolves as Aborted and the Sync form returns an
// *AdapterError wrapping *quicraft.SnapshotFailedError.
func TestContract_RequestSnapshotExportNothingNew(t *testing.T) {
	nh := newSingleContractHost(context.Background(), t, recordingFactory)
	export := SnapshotOption{Exported: true, ExportPath: t.TempDir()}
	if err := contractPropose(nh, []byte("x")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	if _, err := contractSnapshot(nh, SnapshotOption{}); err != nil {
		t.Fatalf("SyncRequestSnapshot: %v", err)
	}
	rs, err := nh.RequestSnapshot(contractShardID, export, contractTimeout)
	if err != nil {
		t.Fatalf("export with nothing new: RequestSnapshot: %v", err)
	}
	if r := awaitResult(t, "export with nothing new", rs); !r.Aborted() {
		t.Fatalf("export with nothing new: result %v, want Aborted", r)
	}
	_, err = contractSnapshot(nh, export)
	var adapterErr *AdapterError
	var failed *quicraft.SnapshotFailedError
	if !errors.As(err, &adapterErr) || !errors.As(err, &failed) {
		t.Fatalf("Sync export with nothing new = %v (%T), want an *AdapterError wrapping *quicraft.SnapshotFailedError", err, err)
	}
}

// stopUnderRequests starts a shard whose apply worker is held inside
// Update, runs issue to put requests in flight behind it, then stops the
// shard with StopShard while they are pending. It returns once StopShard
// has returned, the worker released.
func stopUnderRequests(t *testing.T, issue func(nh *NodeHost, sessions []*dbClient.Session), collect func()) {
	t.Helper()
	nh := newTestNodeHost(t)
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	startTestShardWith(t, nh, contractShardID, 1, func(uint64, uint64) sm.IStateMachine {
		return &blockingStateMachine{entered: entered, release: release}
	})
	ctx, cancel := context.WithTimeout(context.Background(), contractTimeout)
	defer cancel()
	sessions := make([]*dbClient.Session, 3)
	for i := range sessions {
		session, err := nh.SyncGetSession(ctx, contractShardID)
		if err != nil {
			t.Fatalf("SyncGetSession: %v", err)
		}
		sessions[i] = session
	}
	first, err := nh.Propose(nh.GetNoOPSession(contractShardID), []byte("block"), contractTimeout)
	if err != nil {
		t.Fatalf("Propose(block): %v", err)
	}
	defer first.Release()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("state machine never entered Update")
	}
	issue(nh, sessions)
	// StopShard marks the shard stopping, waits for the held worker and
	// fails what is still pending. Release the worker once the shard is
	// stopping (the host hides a stopping shard from ShardInfo).
	stopped := make(chan error, 1)
	go func() { stopped <- nh.StopShard(contractShardID) }()
	for {
		if _, err := nh.host.ShardInfo(contractShardID); err != nil {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the shard was not stopping before the deadline")
		case <-time.After(time.Millisecond):
		}
	}
	unblock()
	collect()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("StopShard: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("StopShard did not return before the deadline")
	}
}

// contractRequest returns the request of a submission, and fails the test when
// the submission returned an error. The request is released at the end of the
// test, whatever ends it, also a failure before its result is awaited. Release
// may be called again after awaitResult.
func contractRequest(t testing.TB, what string, rs *RequestState, err error) *RequestState {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	t.Cleanup(rs.Release)
	return rs
}

// awaitResult waits for rs's result, with a deadline and a message.
func awaitResult(t testing.TB, what string, rs *RequestState) RequestResult {
	t.Helper()
	defer rs.Release()
	select {
	case r := <-rs.ResultC():
		return r
	case <-time.After(contractTimeout):
		t.Fatalf("%s: no result before the deadline", what)
	}
	return RequestResult{}
}

// batchTB records what a batch of requests does with its test. Its Fatalf ends
// the goroutine of the batch and leaves the real test running.
type batchTB struct {
	testing.TB
	cleanups []func()
	failure  string
}

func (b *batchTB) Helper() {}

func (b *batchTB) Cleanup(f func()) { b.cleanups = append(b.cleanups, f) }

func (b *batchTB) Fatalf(format string, args ...any) {
	b.failure = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// TestContractRequest_ReleasedWhenABatchEndsEarly: a test that submits several
// requests and fails before it awaited them all still releases every request
// it submitted, by the cleanup that contractRequest registers.
func TestContractRequest_ReleasedWhenABatchEndsEarly(t *testing.T) {
	for _, tc := range []struct {
		name string
		// batch submits requests made by accept and ends with a failure.
		batch    func(tb testing.TB, accept func() *RequestState)
		accepted int
		failure  string
	}{
		{
			name: "a later submission fails",
			batch: func(tb testing.TB, accept func() *RequestState) {
				contractRequest(tb, "request 1", accept(), nil)
				contractRequest(tb, "request 2", accept(), nil)
				contractRequest(tb, "request 3", nil, ErrShardNotFound)
			},
			accepted: 2,
			failure:  fmt.Sprintf("request 3: %v", ErrShardNotFound),
		},
		{
			name: "an earlier result fails",
			batch: func(tb testing.TB, accept func() *RequestState) {
				first := contractRequest(tb, "request 1", accept(), nil)
				contractRequest(tb, "request 2", accept(), nil)
				contractRequest(tb, "request 3", accept(), nil)
				if r := awaitResult(tb, "request 1", first); !r.Completed() {
					tb.Fatalf("request 1: result code %v", r.code)
				}
			},
			accepted: 3,
			failure:  fmt.Sprintf("request 1: result code %v", RequestTerminated),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tb := &batchTB{TB: t}
			var accepted []*RequestState
			ended := make(chan struct{})
			go func() {
				defer close(ended)
				tc.batch(tb, func() *RequestState {
					rs := newResolvedRequestState(RequestResult{code: RequestTerminated})
					accepted = append(accepted, rs)
					return rs
				})
			}()
			<-ended

			unreleased := func() int {
				n := 0
				for _, rs := range accepted {
					rs.mu.Lock()
					if !rs.released {
						n++
					}
					rs.mu.Unlock()
				}
				return n
			}
			if tb.failure != tc.failure {
				t.Fatalf("the batch failed with %q, want %q", tb.failure, tc.failure)
			}
			if len(accepted) != tc.accepted {
				t.Fatalf("the batch submitted %d requests, want %d", len(accepted), tc.accepted)
			}
			if unreleased() == 0 {
				t.Fatal("every request was released when the batch ended: nothing is left for the cleanup")
			}
			for i := len(tb.cleanups) - 1; i >= 0; i-- {
				tb.cleanups[i]()
			}
			if n := unreleased(); n != 0 {
				t.Fatalf("%d of %d requests were not released after the cleanup", n, len(accepted))
			}
		})
	}
}

// TestContract_StopShardEndsRequests: through the public calls, a config
// change, a session close, a session registration, a proposal and
// a snapshot issued before StopShard stops their shard. All are in flight
// at the stop but the registration, which runs in its own goroutine and may
// not have reached the shard yet. Dragonboat reports the first four as
// RequestTerminated, and its Sync calls return ErrShardClosed; a snapshot
// request keeps RequestAborted, which there also means retry.
func TestContract_StopShardEndsRequests(t *testing.T) {
	type pending struct {
		what string
		rs   *RequestState
		want func(RequestResult) bool
	}
	var async []pending
	type syncErr struct {
		what string
		errC chan error
	}
	var syncs []syncErr
	runSync := func(what string, f func(ctx context.Context) error) {
		errC := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), contractTimeout)
			defer cancel()
			errC <- f(ctx)
		}()
		syncs = append(syncs, syncErr{what, errC})
	}
	terminated := func(r RequestResult) bool { return r.Terminated() }
	stopUnderRequests(t, func(nh *NodeHost, sessions []*dbClient.Session) {
		add := func(what string, rs *RequestState, err error, want func(RequestResult) bool) {
			async = append(async, pending{what, contractRequest(t, what, rs, err), want})
		}
		rs, err := nh.RequestAddNonVoting(contractShardID, 2, "localhost:9998", 0, contractTimeout)
		add("RequestAddNonVoting", rs, err, terminated)
		sessions[0].PrepareForUnregister()
		rs, err = nh.ProposeSession(sessions[0], contractTimeout)
		add("ProposeSession(close)", rs, err, terminated)
		register := dbClient.NewSession(contractShardID, nil)
		register.PrepareForRegister()
		rs, err = nh.ProposeSession(register, contractTimeout)
		add("ProposeSession(register)", rs, err, terminated)
		rs, err = nh.Propose(nh.GetNoOPSession(contractShardID), []byte("second"), contractTimeout)
		add("Propose", rs, err, terminated)
		rs, err = nh.RequestSnapshot(contractShardID, SnapshotOption{}, contractTimeout)
		add("RequestSnapshot", rs, err, func(r RequestResult) bool { return r.Aborted() })
		// waitRequest is the wait of a Sync call with a tracked session:
		// each one signals there that its request is in flight.
		inflight := make(chan struct{}, 2)
		orig := waitRequest
		waitRequest = func(ctx context.Context, rs *quicraft.RequestState) (quicraft.RequestResult, error) {
			inflight <- struct{}{}
			return rs.Wait(ctx)
		}
		t.Cleanup(func() { waitRequest = orig })
		runSync("SyncPropose", func(ctx context.Context) error {
			sessions[1].PrepareForPropose()
			_, err := nh.SyncPropose(ctx, sessions[1], []byte("third"))
			return err
		})
		runSync("SyncCloseSession", func(ctx context.Context) error {
			return nh.SyncCloseSession(ctx, sessions[2])
		})
		for range 2 {
			select {
			case <-inflight:
			case <-time.After(contractTimeout):
				t.Fatal("the Sync requests were not in flight before the deadline")
			}
		}
	}, func() {
		for _, p := range async {
			if r := awaitResult(t, p.what, p.rs); !p.want(r) {
				t.Errorf("%s on a stopped shard: result code %v", p.what, r.code)
			}
		}
		for _, sc := range syncs {
			select {
			case err := <-sc.errC:
				if !errors.Is(err, ErrShardClosed) {
					t.Errorf("%s on a stopped shard: %v, want ErrShardClosed", sc.what, err)
				}
			case <-time.After(contractTimeout):
				t.Fatalf("%s: no return before the deadline", sc.what)
			}
		}
	})
}

// TestContract_StopShardEndsRead: a read in flight on a leader cut off
// from its quorum, which cannot confirm it, ends with StopShard as
// RequestTerminated.
func TestContract_StopShardEndsRead(t *testing.T) {
	c, leaderID := startContractCluster(t)
	nh := c.hosts[leaderID]
	// A leader refuses reads until it has committed an entry of its term,
	// which it cannot do once its followers are stopped.
	if err := contractPropose(nh, []byte("committed")); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	for id, h := range c.hosts {
		if id != leaderID {
			if err := h.StopShard(contractShardID); err != nil {
				t.Fatalf("StopShard on replica %d: %v", id, err)
			}
		}
	}
	rs, err := nh.ReadIndex(contractShardID, contractTimeout)
	if err != nil {
		t.Fatalf("ReadIndex on the cut-off leader: %v", err)
	}
	defer rs.Release()
	if err := nh.StopShard(contractShardID); err != nil {
		t.Fatalf("StopShard on the leader: %v", err)
	}
	if r := awaitResult(t, "ReadIndex", rs); !r.Terminated() {
		t.Fatalf("ReadIndex on a stopped shard: result code %v, want RequestTerminated", r.code)
	}
}

// TestContract_SyncGetSessionRefusedIsRejected checks that a registration
// the state machine refused reaches a SyncGetSession caller as
// ErrRejected, as dragonboat reports it, and that a stopped shard under
// the call is ErrShardClosed. The native host refuses a registration only
// when the session table is full, which no dragonboat config reaches, so
// the mapping is checked on the error NewSession returns.
func TestContract_SyncGetSessionRefusedIsRejected(t *testing.T) {
	refused := &quicraft.SessionError{ClientID: 7, Op: "register", Err: quicraft.ErrInvalidOperation}
	if err := syncGetSessionError(refused); !errors.Is(err, ErrRejected) {
		t.Fatalf("refused registration = %v, want ErrRejected", err)
	}
	if err := syncGetSessionError(quicraft.ErrAborted); !errors.Is(err, ErrShardClosed) {
		t.Fatalf("aborted registration = %v, want ErrShardClosed", err)
	}
}

// TestContract_SyncRemoveDataWaitsForStop checks SyncRemoveData against
// dragonboat: a deadline is required, a running replica is refused with
// ErrShardNotStopped, and a replica still stopping is waited for until
// the removal succeeds. StopShard returns only after the state machine's
// Close, so the replica is still stopping while Close is held.
func TestContract_SyncRemoveDataWaitsForStop(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	nh := newSingleContractHost(context.Background(), t, func(uint64, uint64) sm.IStateMachine {
		return &adapterBlockedCloseSM{entered: entered, release: release}
	})
	releaseClose := sync.OnceFunc(func() { close(release) })
	// Runs before the host's own cleanup, which waits for this Close.
	t.Cleanup(releaseClose)

	if err := nh.SyncRemoveData(context.Background(), contractShardID, 1); !errors.Is(err, ErrDeadlineNotSet) {
		t.Fatalf("SyncRemoveData without a deadline = %v, want ErrDeadlineNotSet", err)
	}
	removeData := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), contractTimeout)
		defer cancel()
		return nh.SyncRemoveData(ctx, contractShardID, 1)
	}
	if err := removeData(); !errors.Is(err, ErrShardNotStopped) {
		t.Fatalf("SyncRemoveData on a running replica = %v, want ErrShardNotStopped", err)
	}

	stopped := make(chan error, 1)
	go func() { stopped <- nh.StopShard(contractShardID) }()
	select {
	case <-entered:
	case <-time.After(contractTimeout):
		t.Fatal("StopShard did not call the state machine's Close")
	}
	removed := make(chan error, 1)
	go func() { removed <- removeData() }()
	// Long enough for several retries.
	select {
	case err := <-removed:
		t.Fatalf("SyncRemoveData returned %v while the replica was still stopping", err)
	case <-time.After(20 * removeDataRetryInterval):
	}

	releaseClose()
	for _, call := range []struct {
		name string
		errC <-chan error
	}{{"StopShard", stopped}, {"SyncRemoveData", removed}} {
		select {
		case err := <-call.errC:
			if err != nil {
				t.Errorf("%s after the state machine closed = %v, want nil", call.name, err)
			}
		case <-time.After(contractTimeout):
			t.Errorf("%s did not return after the state machine closed", call.name)
		}
	}
}
