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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/test/applyorder"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// These tests prove on running hosts that a host with a log memory limit
// passes it only by proposals already admitted or, on a follower, by entries
// replicated to it, and accepts writes again once the cause ends (#1464).
// Each sets its limits explicitly; the default
// limits are not what they test.
//
// The bound is checked against the HOST limit (HostConfig.MaxTotalInMemLogSize)
// only. proposeEntry reads the host total live on every proposal, so with one
// proposer the total can pass the limit only by proposals already admitted.
// The shard limit changes state at most once per ChangeTickThreshold ticks,
// so it has no such strict bound and none is asserted.

const (
	// lmValueSize is the size of every value written. All go to one key, so
	// the state machine stays one value large and the log is what grows.
	lmValueSize = 64 << 10
	// lmEntryOverhead is what the log counts for an entry beyond its command.
	lmEntryOverhead = 68
	// lmRaftSlack covers the entries Raft adds itself (leader no-ops,
	// membership), which no proposal accounts for.
	lmRaftSlack = 4 << 10
	// lmGuard ends a test that is stuck. It is never the thing a test
	// measures: every wait here is on state or on a counted event.
	lmGuard = 90 * time.Second
	// lmProposeTimeout bounds one proposal attempt.
	lmProposeTimeout = 5 * time.Second
	// lmKey is the one key every value is written to.
	lmKey = "lm"
)

// lmValue returns the i-th value: lmValueSize bytes, distinct per i.
func lmValue(i int) string {
	prefix := fmt.Sprintf("v%06d:", i)
	return prefix + strings.Repeat("x", lmValueSize-len(prefix))
}

// lmCmd is the command that writes lmValue(i).
func lmCmd(i int) []byte {
	return applyorder.EncodeKVPut(lmKey, lmValue(i))
}

// lmEntryBytes is what the log counts for one entry holding cmd.
func lmEntryBytes(cmd []byte) uint64 {
	return uint64(lmEntryOverhead + len(cmd))
}

// lmBound is the most a leader may hold: the limit, one entry for each
// proposal whose result is not known, and the entries Raft adds itself.
func lmBound(limit uint64, unresolved int, entry uint64) uint64 {
	return limit + uint64(unresolved)*entry + lmRaftSlack
}

// lmLiveHeap is the live heap after two collections.
func lmLiveHeap() uint64 {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc
}

// lmNode is what one host is opened and reopened from: the same directories,
// address and leaf every time, plus the limits under test.
type lmNode struct {
	walDir      string
	nodeHostDir string
	addr        string
	leaf        *config.MTLSConfig
	// hostLimit is HostConfig.MaxTotalInMemLogSize; 0 leaves it unset.
	hostLimit uint64
	// sendQueue is HostConfig.MaxSendQueueSize; 0 leaves it unset.
	sendQueue uint64
	// noSync skips the WAL fdatasync. The hosts are reopened only after a
	// clean Close, so what was written is in the page cache; the restart
	// test keeps the real sync.
	noSync bool
}

func (n *lmNode) hostConfig() config.HostConfig {
	cfg := hostConfigAt(n.walDir, n.nodeHostDir, n.addr, n.leaf)
	cfg.MaxTotalInMemLogSize = n.hostLimit
	cfg.MaxSendQueueSize = n.sendQueue
	cfg.NoSyncWAL = n.noSync
	return cfg
}

// open builds the host. The first open binds a kernel port and records it,
// so every reopen listens where the shard's members expect.
func (n *lmNode) open(t *testing.T) *quicraft.Host {
	t.Helper()
	h, err := quicraft.NewHost(n.hostConfig(), quicraft.WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost(%s) failed: %v", n.nodeHostDir, err)
	}
	if n.addr == kernelAddr {
		n.addr = h.RaftAddress()
	}
	return h
}

// lmSpec sets one host's limits.
type lmSpec struct {
	hostLimit uint64
	sendQueue uint64
	noSync    bool
}

// newLogMemoryCluster opens one host per spec, each with its own
// directories and leaf, and returns them as a testCluster so the suite's
// leader helpers work on it. The cluster closes at cleanup.
func newLogMemoryCluster(t *testing.T, specs []lmSpec) (*testCluster, []*lmNode) {
	t.Helper()
	applyorder.Assert(t)
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, len(specs))
	nodes := make([]*lmNode, len(specs))
	hosts := make([]*quicraft.Host, len(specs))
	addrs := make([]string, len(specs))
	dirs := make([]string, len(specs))
	// Every directory is made before the cleanup below is registered.
	// Cleanups run last in, first out, so the hosts close before their
	// directories go.
	walDirs := make([]string, len(specs))
	for i := range specs {
		walDirs[i], dirs[i] = t.TempDir(), t.TempDir()
	}
	// Until the cluster owns the hosts, a host that fails to open must not
	// leave the ones before it running.
	built := false
	t.Cleanup(func() {
		if built {
			return
		}
		for _, h := range hosts {
			if h != nil {
				h.Close()
			}
		}
	})
	for i, sp := range specs {
		nodes[i] = &lmNode{
			walDir:      walDirs[i],
			nodeHostDir: dirs[i],
			addr:        kernelAddr,
			leaf:        leaves[i],
			hostLimit:   sp.hostLimit,
			sendQueue:   sp.sendQueue,
			noSync:      sp.noSync,
		}
		hosts[i] = nodes[i].open(t)
		addrs[i] = nodes[i].addr
	}
	c := &testCluster{
		hosts:        hosts,
		addrs:        addrs,
		stopped:      make([]atomic.Bool, len(specs)),
		nodeHostDirs: dirs,
		ca:           ca,
		leaves:       leaves,
		ids:          nodeIdentities(hosts),
		t:            t,
	}
	built = true
	t.Cleanup(c.close)
	return c, nodes
}

// lmMembers maps every replica ID to its host's address.
func lmMembers(c *testCluster) map[uint64]string {
	members := make(map[uint64]string, len(c.addrs))
	for i, addr := range c.addrs {
		members[uint64(i+1)] = addr
	}
	return members
}

// lmStartShard starts shardID on node i with create and cfg.
func lmStartShard(t *testing.T, c *testCluster, i int, create sm.CreateFunc, cfg config.Config) {
	t.Helper()
	cfg.MemberIdentities = c.identities()
	c.hostsMu.RLock()
	h := c.hosts[i]
	c.hostsMu.RUnlock()
	if err := h.StartShard(lmMembers(c), false, create, cfg); err != nil {
		t.Fatalf("StartShard node[%d] shard=%d failed: %v", i, cfg.ShardID, err)
	}
}

// lmReopen reopens node i on its directories, address and leaf, with the
// node's current limits, and starts the shard on it.
func lmReopen(t *testing.T, c *testCluster, nodes []*lmNode, i int, create sm.CreateFunc, cfg config.Config) *quicraft.Host {
	t.Helper()
	// The lock is released even when open stops the test, or the
	// cluster's cleanup would wait on it for ever.
	h := func() *quicraft.Host {
		lk := c.nodeLock(i)
		lk.Lock()
		defer lk.Unlock()
		if old := c.takeHost(i); old != nil {
			old.Close()
		}
		h := nodes[i].open(t)
		c.hostsMu.Lock()
		c.hosts[i] = h
		c.stopped[i].Store(false)
		c.hostsMu.Unlock()
		return h
	}()
	lmStartShard(t, c, i, create, cfg)
	return h
}

// lmHost returns node i's current host.
func lmHost(c *testCluster, i int) *quicraft.Host {
	c.hostsMu.RLock()
	defer c.hostsMu.RUnlock()
	return c.hosts[i]
}

// lmInfo reads node i's ShardInfo, failing the test on an error.
func lmInfo(t *testing.T, c *testCluster, i int, shardID uint64) *quicraft.ShardInfo {
	t.Helper()
	info, err := lmHost(c, i).ShardInfo(shardID)
	if err != nil {
		t.Fatalf("ShardInfo node[%d] shard=%d: %v", i, shardID, err)
	}
	return info
}

// lmLogMemory is node i's stored log bytes, or 0 when it cannot be read.
func lmLogMemory(c *testCluster, i int, shardID uint64) uint64 {
	info, err := lmHost(c, i).ShardInfo(shardID)
	if err != nil {
		return 0
	}
	return info.LogMemory
}

// errInjectedSave is what a failing SaveSnapshot returns.
var errInjectedSave = errors.New("logmemory test: snapshot save failed on purpose")

// lmSave is one SaveSnapshot call: its number and whether it failed.
type lmSave struct {
	n      int
	failed bool
}

// snapshotControlSM wraps kvStateMachine so a test can fail or hold its
// SaveSnapshot and count the calls and the saves that returned without
// error. fail, calls and saved are read and changed under mu. Each call is sent on saves, which is buffered; a send that does
// not fit is dropped rather than stall the snapshot worker, and the count
// under mu stays exact.
type snapshotControlSM struct {
	*kvStateMachine

	mu    sync.Mutex
	fail  bool
	calls int
	saved int
	// gate, when not nil, holds a save that does not fail until it is
	// closed or the snapshot is stopped.
	gate  <-chan struct{}
	saves chan lmSave
}

func newSnapshotControlSM(fail bool, gate <-chan struct{}) *snapshotControlSM {
	return &snapshotControlSM{
		kvStateMachine: newKVStateMachine(),
		fail:           fail,
		gate:           gate,
		saves:          make(chan lmSave, 1024),
	}
}

// SaveSnapshot fails while fail is set, waits on the gate when there is one,
// and otherwise saves as kvStateMachine does.
func (s *snapshotControlSM) SaveSnapshot(ctx context.Context, w io.Writer, stopper <-chan struct{}) error {
	s.mu.Lock()
	s.calls++
	call := lmSave{n: s.calls, failed: s.fail}
	s.mu.Unlock()
	select {
	case s.saves <- call:
	default:
	}
	if call.failed {
		return errInjectedSave
	}
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-stopper:
			return errors.New("logmemory test: held snapshot stopped")
		}
	}
	if err := s.kvStateMachine.SaveSnapshot(ctx, w, stopper); err != nil {
		return err
	}
	s.mu.Lock()
	s.saved++
	s.mu.Unlock()
	return nil
}

// setFail sets the flag and returns the number of calls made so far.
func (s *snapshotControlSM) setFail(fail bool) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = fail
	return s.calls
}

// callCount returns the number of calls made so far.
func (s *snapshotControlSM) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// counts returns the number of calls made so far and how many of them
// returned without error, read together.
func (s *snapshotControlSM) counts() (calls, saved int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, s.saved
}

// singleSM is a CreateFunc that always returns machine.
func singleSM(machine *snapshotControlSM) sm.CreateFunc {
	return func(_, _ uint64) interface{} { return machine }
}

// lmRecorderSM wraps kvStateMachine and records the value number of every
// write to lmKey it is handed, in order. numbers is read and changed under mu.
type lmRecorderSM struct {
	*kvStateMachine

	mu      sync.Mutex
	numbers []int
}

// Update records the entries and applies them as kvStateMachine does. It
// records first, so a write counted in LastApplied is already recorded.
func (s *lmRecorderSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	prefix := applyorder.EncodeKVPut(lmKey, "v")
	s.mu.Lock()
	for _, e := range entries {
		rest, ok := bytes.CutPrefix(e.Cmd, prefix)
		if !ok {
			continue
		}
		digits, _, _ := bytes.Cut(rest, []byte(":"))
		n, err := strconv.Atoi(string(digits))
		if err != nil {
			n = -1
		}
		s.numbers = append(s.numbers, n)
	}
	s.mu.Unlock()
	return s.kvStateMachine.Update(ctx, entries, results)
}

// checkWrites returns an error unless every number from 0 to want-1 was
// recorded, in order of first occurrence, and no other. A repeat is allowed:
// a write whose answer was lost is sent again.
func (s *lmRecorderSM) checkWrites(want int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := 0
	for pos, n := range s.numbers {
		switch {
		case n < 0 || n >= want:
			return fmt.Errorf("applied write %d holds value number %d, outside 0 to %d", pos, n, want-1)
		case n > next:
			return fmt.Errorf("value %d is missing: value %d was applied before it", next, n)
		case n == next:
			next++
		}
	}
	if next != want {
		return fmt.Errorf("value %d is missing: %d writes applied, want values 0 to %d", next, len(s.numbers), want-1)
	}
	return nil
}

// lmWriteAvoiding writes cmd through the shard's leader under lmGuard. A
// replica over its limit refuses as leader too, so whenever node avoid holds
// the lead, after an unplanned election or not, the lead moves to node away
// and the write is retried.
func lmWriteAvoiding(t *testing.T, c *testCluster, shardID uint64, avoid, away int, cmd []byte) {
	t.Helper()
	guard := time.NewTimer(lmGuard)
	defer guard.Stop()
	var lastErr error
	for {
		idx := c.findLeader(shardID)
		if idx == avoid {
			transferLeadershipTo(t, c, shardID, away, lmGuard)
			continue
		}
		if idx >= 0 {
			err := lmProposeWithin(lmHost(c, idx), shardID, cmd, lmGuard)
			if err == nil {
				return
			}
			lastErr = err
		}
		lmWaitTick(t, guard.C, fmt.Sprintf("no write accepted with the lead off node[%d] (last error %v)", avoid, lastErr))
	}
}

// lmProposeOnce makes the one proposal on node idx that must be refused,
// retrying only while the replica's role is still changing and the answer
// is "not leader".
func lmProposeOnce(t *testing.T, c *testCluster, idx int, shardID uint64, cmd []byte) error {
	t.Helper()
	guard := time.NewTimer(lmGuard)
	defer guard.Stop()
	for {
		err := lmPropose(lmHost(c, idx), shardID, cmd)
		if !errors.Is(err, quicraft.ErrNotLeader) {
			return err
		}
		lmWaitTick(t, guard.C, fmt.Sprintf("node[%d] still answers %v", idx, err))
	}
}

// lmPropose makes one proposal directly on h with a short deadline. Where
// the proposal must be refused, the deadline only bounds how long a wrongly
// admitted one is waited on. TestLogMemory_LargeProposalsFollowerDown also
// uses it for writes that must succeed in the end: it retries them and
// counts an attempt that ran into the deadline as unresolved.
func lmPropose(h *quicraft.Host, shardID uint64, cmd []byte) error {
	return lmProposeWithin(h, shardID, cmd, lmProposeTimeout)
}

// lmProposeWithin makes one proposal directly on h with deadline d. Where a
// proposal must succeed d is lmGuard, since a slow sync alone can take
// seconds.
func lmProposeWithin(h *quicraft.Host, shardID uint64, cmd []byte, d time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	_, err := h.SyncPropose(ctx, shardID, cmd) //quicraft:direct-propose the host under its own limit is the subject; ErrSystemBusy is decided on it, never forwarded
	return err
}

// lmWaitTick waits one short poll interval, or fails at the guard.
func lmWaitTick(t *testing.T, guard <-chan time.Time, what string) {
	t.Helper()
	tick := time.NewTimer(10 * time.Millisecond)
	defer tick.Stop()
	select {
	case <-guard:
		t.Fatalf("stuck after %v: %s", lmGuard, what)
	case <-tick.C:
	}
}

// TestLogMemory_LargeProposalsFollowerDown writes sixteen times the host
// limit through a leader with one of its two followers down, and checks that the
// leader's stored log passes the limit only by proposals already admitted,
// that writes keep resuming, that the heap stays bounded, and that the
// follower catches up by snapshot when it comes back. The leader is sampled
// before the first write, at or below the limit, so its growth is checked
// from that write on; after a change of leader, samples do not count until
// the first one at or below the limit. The test fails when it checked too few
// samples, or none while the log was past half the limit. It does not require
// a refusal: snapshots may keep the log below the limit here.
// TestLogMemory_HeldSnapshotRefusesThenResumes requires one, and that writes
// resume after it.
func TestLogMemory_LargeProposalsFollowerDown(t *testing.T) {
	const (
		shardID   = 1
		limit     = 4 << 20
		sendQueue = 2 << 20
		total     = 64 << 20
		heapBound = 32 << 20
	)
	spec := lmSpec{hostLimit: limit, sendQueue: sendQueue, noSync: true}
	c, nodes := newLogMemoryCluster(t, []lmSpec{spec, spec, spec})
	trackers := make([]*smTracker, len(nodes))
	for i := range nodes {
		create, tr := kvCreateFunc()
		trackers[i] = tr
		lmStartShard(t, c, i, create, testShardConfig(shardID, uint64(i+1)))
	}
	c.trackers = trackers
	c.waitForClusterLeader(shardID, lmGuard)

	proposeAndWait(t, c, trackers, shardID, "seed", "seed")
	waitForReplication(t, c, trackers, shardID, "seed", "seed", lmGuard)

	leader := c.waitForClusterLeader(shardID, lmGuard)
	follower := (leader + 1) % len(nodes)
	c.stopNode(follower)

	baseline := lmLiveHeap()

	var (
		acked      uint64
		peak       uint64
		peakBound  uint64
		samples    int
		trackIdx   = -1
		trackTerm  uint64
		unresolved int
		settled    bool
		unsettled  int
		// grown counts the checked samples past half the limit.
		grown int
		// infoErrs counts the failed ShardInfo reads of the current leader.
		infoErrs int
		lastErr  error
	)
	waitForConditionDiag(t, lmGuard,
		fmt.Sprintf("a leader is sampled at or below the %d byte limit before the first write", uint64(limit)),
		func() bool {
			idx := c.findLeader(shardID)
			if idx < 0 {
				return false
			}
			info, err := lmHost(c, idx).ShardInfo(shardID)
			if err != nil || !info.IsLeader || info.LogMemory > limit {
				return false
			}
			trackIdx, trackTerm, settled = idx, info.Term, true
			return true
		},
		func() string { return shardStateDump(c, shardID) })
	writes := total / lmValueSize
	for i := 0; i < writes; i++ {
		cmd := lmCmd(i)
		entry := lmEntryBytes(cmd)
		// The guard restarts on every acknowledgement: it is how long writes
		// may stay refused, not how long the test may take.
		guard := time.NewTimer(lmGuard)
		for {
			idx := c.findLeader(shardID)
			if idx < 0 {
				select {
				case <-guard.C:
					t.Fatalf("writes stopped resuming: no leader for %v after %d of %d bytes acknowledged (last error %v)",
						lmGuard, acked, uint64(total), lastErr)
				case <-time.After(10 * time.Millisecond):
				}
				continue
			}
			h := lmHost(c, idx)
			err := lmPropose(h, shardID, cmd)

			// Sample the leader after every proposal. The proposal just
			// sent counts as unresolved until this sample is taken.
			if info, ierr := h.ShardInfo(shardID); ierr != nil {
				infoErrs++
			} else {
				if idx != trackIdx || info.Term != trackTerm {
					trackIdx, trackTerm, unresolved, settled = idx, info.Term, 0, false
				}
				if info.IsLeader && !settled {
					// A new leader can take over a log the old one left
					// above the limit; the bound holds again from its first
					// sample at or below the limit.
					settled = info.LogMemory <= limit
					if !settled {
						unsettled++
					}
				} else if info.IsLeader {
					bound := lmBound(limit, unresolved+1, entry)
					samples++
					if info.LogMemory > limit/2 {
						grown++
					}
					if info.LogMemory > peak {
						peak, peakBound = info.LogMemory, bound
					}
					if info.LogMemory > bound {
						t.Fatalf("leader node[%d] holds %d log bytes after a proposal, over the bound %d "+
							"(limit %d + %d unresolved entries of %d bytes + %d)",
							idx, info.LogMemory, bound, uint64(limit), unresolved+1, entry, lmRaftSlack)
					}
				}
			}

			if err == nil {
				acked += lmValueSize
				break
			}
			lastErr = err
			if !errors.Is(err, quicraft.ErrSystemBusy) {
				// The result is not known: it may still be in the log.
				unresolved++
			}
			select {
			case <-guard.C:
				t.Fatalf("writes stopped resuming: no proposal acknowledged for %v after %d of %d bytes (last error %v)",
					lmGuard, acked, uint64(total), lastErr)
			case <-time.After(10 * time.Millisecond):
			}
		}
		guard.Stop()
	}
	if acked != total {
		t.Fatalf("acknowledged %d bytes, want %d", acked, uint64(total))
	}
	t.Logf("leader peak LogMemory %d bytes against bound %d (limit %d) over %d samples, %d of them past half the limit "+
		"(%d samples above the limit after a change of leader, %d failed ShardInfo reads)",
		peak, peakBound, uint64(limit), samples, grown, unsettled, infoErrs)
	if samples < writes/2 {
		t.Fatalf("only %d samples of the leader were checked over %d writes, want at least %d (%d unsettled, %d failed ShardInfo reads)",
			samples, writes, writes/2, unsettled, infoErrs)
	}
	if grown == 0 {
		t.Fatalf("no checked sample of the leader came after its log had grown past half the %d byte limit (peak %d over %d samples)",
			uint64(limit), peak, samples)
	}

	heap := lmLiveHeap()
	growth := int64(heap) - int64(baseline)
	t.Logf("live heap grew by %d bytes (baseline %d, after %d); bound %d", growth, baseline, heap, heapBound)
	if growth > heapBound {
		t.Errorf("live heap grew by %d bytes writing %d bytes under a %d byte host limit, over the %d bound",
			growth, uint64(total), uint64(limit), heapBound)
	}

	leader = c.waitForClusterLeader(shardID, lmGuard)
	leaderApplied := lmInfo(t, c, leader, shardID).LastApplied
	last := lmValue(writes - 1)

	create, tr := kvCreateFunc()
	c.hostsMu.Lock()
	c.trackers[follower] = tr
	c.hostsMu.Unlock()
	lmReopen(t, c, nodes, follower, create, testShardConfig(shardID, uint64(follower+1)))
	machine := waitForStateMachine(t, c, c.trackers, shardID, follower, lmGuard)
	waitForConditionDiag(t, lmGuard,
		fmt.Sprintf("reopened follower node[%d] recovers from a snapshot and reaches applied %d", follower, leaderApplied),
		func() bool {
			v, ok := machine.Get(lmKey)
			return machine.Recoveries() >= 1 && machine.LastApplied() >= leaderApplied && ok && v == last
		},
		func() string {
			return fmt.Sprintf("recoveries=%d applied=%d\n%s", machine.Recoveries(), machine.LastApplied(),
				shardStateDump(c, shardID))
		})
	waitForConditionDiag(t, lmGuard,
		fmt.Sprintf("reopened follower node[%d] holds less than the %d byte limit", follower, uint64(limit)),
		func() bool { return lmLogMemory(c, follower, shardID) < limit },
		func() string { return fmt.Sprintf("LogMemory=%d", lmLogMemory(c, follower, shardID)) })
}

// lmHeldSaveSM is kvStateMachine as a concurrent state machine whose saves
// wait on a gate. Applies go on while a save is held, so the log keeps
// growing behind it; a regular state machine's applies wait for the save, and
// the replica then appends nothing more.
type lmHeldSaveSM struct {
	*kvStateMachine

	gate <-chan struct{}
	// begun and saved count the saves entered and those that returned
	// without error.
	begun atomic.Int64
	saved atomic.Int64
}

// PrepareSnapshot captures the state as the bytes SaveSnapshot writes.
func (s *lmHeldSaveSM) PrepareSnapshot() (interface{}, error) {
	return s.SnapshotBytes()
}

// SaveSnapshot waits on the gate and writes what PrepareSnapshot captured.
func (s *lmHeldSaveSM) SaveSnapshot(_ context.Context, snapshotCtx interface{}, w io.Writer, stopper <-chan struct{}) error {
	s.begun.Add(1)
	select {
	case <-s.gate:
	case <-stopper:
		return errors.New("logmemory test: held snapshot stopped")
	}
	state, ok := snapshotCtx.([]byte)
	if !ok {
		return fmt.Errorf("logmemory test: snapshot context is %T, want []byte", snapshotCtx)
	}
	if _, err := w.Write(state); err != nil {
		return err
	}
	s.saved.Add(1)
	return nil
}

var _ sm.ConcurrentStateMachine = (*lmHeldSaveSM)(nil)

// TestLogMemory_HeldSnapshotRefusesThenResumes checks on a cluster of three
// with snapshots on that a leader refuses writes at its host limit while the
// snapshot that would free its log is held, and that writes resume once the
// snapshot is released. Every replica's saves wait on one gate, so a change
// of leader does not let a save through. After the release it writes the
// limit's worth of bytes again, which fits only when snapshots free the log.
func TestLogMemory_HeldSnapshotRefusesThenResumes(t *testing.T) {
	const (
		shardID = 1
		limit   = 2 << 20
	)
	spec := lmSpec{hostLimit: limit, noSync: true}
	c, nodes := newLogMemoryCluster(t, []lmSpec{spec, spec, spec})
	gate := make(chan struct{})
	var gateOnce sync.Once
	openGate := func() { gateOnce.Do(func() { close(gate) }) }
	// Cleanups run last-in first-out: the gate opens before the hosts close.
	t.Cleanup(openGate)
	machines := make([]*lmHeldSaveSM, len(nodes))
	for i := range nodes {
		machine := &lmHeldSaveSM{kvStateMachine: newKVStateMachine(), gate: gate}
		machines[i] = machine
		create := func(_, _ uint64) interface{} { return machine }
		lmStartShard(t, c, i, create, testShardConfig(shardID, uint64(i+1)))
	}
	c.waitForClusterLeader(shardID, lmGuard)

	guard := time.NewTimer(lmGuard)
	defer guard.Stop()
	var lastErr error
	next, refused := 0, -1
	for refused < 0 {
		idx := c.findLeader(shardID)
		if idx >= 0 {
			// Read before the proposal, so a refusal counts only when the
			// save had begun, and only when the stored bytes alone pass the
			// limit: with every save held, nothing but the release ends it.
			held := machines[idx].begun.Load() > 0 && lmLogMemory(c, idx, shardID) > limit
			lastErr = lmProposeWithin(lmHost(c, idx), shardID, lmCmd(next), lmGuard)
			if lastErr == nil {
				next++
				if next*lmValueSize > 4*limit {
					t.Fatalf("no ErrSystemBusy after %d writes of %d bytes, four times the %d byte host limit (LogMemory %d)",
						next, lmValueSize, uint64(limit), lmLogMemory(c, idx, shardID))
				}
				continue
			}
			if held && errors.Is(lastErr, quicraft.ErrSystemBusy) {
				refused = idx
				continue
			}
		}
		lmWaitTick(t, guard.C, fmt.Sprintf("no lasting refusal with a save held after %d writes (last error %v)\n%s",
			next, lastErr, shardStateDump(c, shardID)))
	}
	for i, m := range machines {
		if saved := m.saved.Load(); saved != 0 {
			t.Fatalf("node[%d]: %d saves returned while the gate was closed, want 0", i, saved)
		}
	}
	t.Logf("leader node[%d] refused after %d writes, holding %d log bytes against a %d byte limit with its save held",
		refused, next, lmLogMemory(c, refused, shardID), uint64(limit))

	openGate()
	resume := time.NewTimer(lmGuard)
	defer resume.Stop()
	for last := next + limit/lmValueSize; next < last; {
		idx := c.findLeader(shardID)
		if idx >= 0 {
			lastErr = lmProposeWithin(lmHost(c, idx), shardID, lmCmd(next), lmGuard)
			if lastErr == nil {
				next++
				continue
			}
		}
		lmWaitTick(t, resume.C, fmt.Sprintf("write %d is not admitted after the snapshot was released (last error %v)\n%s",
			next, lastErr, shardStateDump(c, shardID)))
	}
}

// TestLogMemory_SnapshotsFailingThenRecovering fills a single replica while
// every snapshot save fails, checks that it refuses proposals and stays within
// one entry of its limit through three failed saves, that it still refuses while the first
// good save is held, and that a proposal is accepted once a save has returned
// without error, within two saves of the failure ending.
func TestLogMemory_SnapshotsFailingThenRecovering(t *testing.T) {
	const (
		shardID = 1
		limit   = 4 << 20
	)
	c, _ := newLogMemoryCluster(t, []lmSpec{{hostLimit: limit, noSync: true}})
	// The gate holds the first save that does not fail, so no save can
	// complete before the refusal during that save has been checked.
	gate := make(chan struct{})
	var gateOnce sync.Once
	openGate := func() { gateOnce.Do(func() { close(gate) }) }
	// Cleanups run last-in first-out: the gate opens before the host closes.
	t.Cleanup(openGate)
	machine := newSnapshotControlSM(true, gate)
	lmStartShard(t, c, 0, singleSM(machine), testShardConfig(shardID, 1))
	c.waitForClusterLeader(shardID, lmGuard)
	h := lmHost(c, 0)

	var written uint64
	fillGuard := time.NewTimer(lmGuard)
	defer fillGuard.Stop()
	i := 0
	for ; ; i++ {
		cmd := lmCmd(i)
		err := lmProposeWithin(h, shardID, cmd, lmGuard)
		if errors.Is(err, quicraft.ErrSystemBusy) {
			// A refusal at the edge can come from an entry counted both as
			// not yet applied and as stored; it passes once applied. The
			// host is full for good once its stored bytes alone pass the
			// limit, since only a snapshot, which fails, frees them.
			if lmLogMemory(c, 0, shardID) > limit {
				break
			}
			lmWaitTick(t, fillGuard.C, fmt.Sprintf("host refuses at %d stored bytes, under its limit", lmLogMemory(c, 0, shardID)))
			i--
			continue
		}
		if err != nil {
			t.Fatalf("proposal %d failed with %v before the host refused any", i, err)
		}
		written += lmValueSize
		if written > 4*limit {
			t.Fatalf("no ErrSystemBusy after %d bytes written, four times the %d byte host limit (LogMemory %d)",
				written, uint64(limit), lmLogMemory(c, 0, shardID))
		}
	}
	t.Logf("first ErrSystemBusy after %d bytes written", written)

	// Saves that failed before the host was full say nothing about it now.
	for drained := false; !drained; {
		select {
		case <-machine.saves:
		default:
			drained = true
		}
	}

	cmd := lmCmd(i)
	entry := lmEntryBytes(cmd)
	bound := lmBound(limit, 1, entry)
	var peak uint64
	for failed := 0; failed < 3; {
		guard := time.NewTimer(lmGuard)
		select {
		case s := <-machine.saves:
			guard.Stop()
			if !s.failed {
				continue
			}
			failed++
		case <-guard.C:
			t.Fatalf("failed save %d of 3 never came within %v while the host is full (%d calls so far)",
				failed+1, lmGuard, machine.callCount())
		}
		err := lmPropose(h, shardID, cmd)
		if !errors.Is(err, quicraft.ErrSystemBusy) {
			t.Fatalf("after failed save %d a proposal returned %v, want ErrSystemBusy", failed, err)
		}
		mem := lmLogMemory(c, 0, shardID)
		peak = max(peak, mem)
		if mem > bound {
			t.Fatalf("after failed save %d the host holds %d log bytes, over the bound %d", failed, mem, bound)
		}
	}
	t.Logf("peak LogMemory %d bytes while saves fail, against bound %d (limit %d)", peak, bound, uint64(limit))

	before := machine.setFail(false)
	guard := time.NewTimer(lmGuard)
	defer guard.Stop()
	for held := false; !held; {
		select {
		case s := <-machine.saves:
			held = !s.failed
		case <-guard.C:
			t.Fatalf("no save began within %v after saves stopped failing (%d calls so far)", lmGuard, machine.callCount())
		}
	}
	if err := lmPropose(h, shardID, cmd); !errors.Is(err, quicraft.ErrSystemBusy) {
		t.Fatalf("while the first good save is held a proposal returned %v, want ErrSystemBusy (LogMemory %d)",
			err, lmLogMemory(c, 0, shardID))
	}
	if _, saved := machine.counts(); saved != 0 {
		t.Fatalf("%d saves returned without error while the gate was closed, want 0", saved)
	}
	openGate()

	for {
		calls, saved := machine.counts()
		calls -= before
		var err error
		if saved > 0 {
			err = lmProposeWithin(h, shardID, cmd, lmGuard)
			if err == nil {
				if calls > 2 {
					t.Fatalf("a proposal was accepted only after %d SaveSnapshot calls once saves stopped failing, want at most 2", calls)
				}
				t.Logf("accepted after %d further SaveSnapshot calls, %d of them returned without error", calls, saved)
				break
			}
			if !errors.Is(err, quicraft.ErrSystemBusy) {
				t.Fatalf("proposal after saves recovered returned %v", err)
			}
		}
		if calls >= 3 {
			t.Fatalf("%d SaveSnapshot calls began after saves stopped failing, %d returned without error, and no proposal is accepted (last error %v, LogMemory %d)",
				calls, saved, err, lmLogMemory(c, 0, shardID))
		}
		lmWaitTick(t, guard.C, fmt.Sprintf("no proposal accepted after saves stopped failing (%d calls, %d returned without error, last error %v, LogMemory %d)",
			calls, saved, err, lmLogMemory(c, 0, shardID)))
	}
	waitForConditionDiag(t, lmGuard, "the host holds less than its limit after a completed save",
		func() bool {
			info, err := h.ShardInfo(shardID)
			return err == nil && info.LogMemory < limit
		},
		func() string { return fmt.Sprintf("LogMemory=%d", lmLogMemory(c, 0, shardID)) })
}

// TestLogMemory_RestartAboveLimitRefusesUntilSnapshot restarts a replica
// whose log holds four times its new host limit, and checks that it starts,
// refuses proposals while the snapshot that would free the log is held, and
// accepts them once that snapshot completes.
func TestLogMemory_RestartAboveLimitRefusesUntilSnapshot(t *testing.T) {
	const (
		shardID = 1
		limit   = 1 << 20
		total   = 4 << 20
	)
	c, nodes := newLogMemoryCluster(t, []lmSpec{{}})
	create, tr := kvCreateFunc()
	c.trackers = []*smTracker{tr}
	lmStartShard(t, c, 0, create, testShardConfig(shardID, 1))
	c.waitForClusterLeader(shardID, lmGuard)
	writes := total / lmValueSize
	for i := 0; i < writes; i++ {
		if err := lmProposeWithin(lmHost(c, 0), shardID, lmCmd(i), lmGuard); err != nil {
			t.Fatalf("proposal %d without a limit failed: %v", i, err)
		}
	}
	last := lmValue(writes - 1)
	before, err := lmHost(c, 0).LogRange(shardID)
	if err != nil {
		t.Fatalf("LogRange before the restart: %v", err)
	}
	c.stopNode(0)

	gate := make(chan struct{})
	var gateOnce sync.Once
	openGate := func() { gateOnce.Do(func() { close(gate) }) }
	// Cleanups run last-in first-out: the gate opens before the host closes.
	t.Cleanup(openGate)

	nodes[0].hostLimit = limit
	machine := newSnapshotControlSM(false, gate)
	h := lmReopen(t, c, nodes, 0, singleSM(machine), testShardConfig(shardID, 1))

	// The replica has every entry back when its log store ends where it did
	// before the restart. The applied value cannot show that here: applies
	// wait while a save runs, so a save that began during the replay holds
	// the rest of the replay with it.
	var (
		lastIndex uint64
		stored    uint64
		readErr   error
	)
	waitForConditionDiag(t, lmGuard,
		fmt.Sprintf("the restarted replica's log reaches index %d and holds more than its %d byte limit", before.LastIndex, uint64(limit)),
		func() bool {
			lr, err := h.LogRange(shardID)
			if err != nil {
				readErr = err
				return false
			}
			info, err := h.ShardInfo(shardID)
			if err != nil {
				readErr = err
				return false
			}
			lastIndex, stored, readErr = lr.LastIndex, info.LogMemory, nil
			return lastIndex >= before.LastIndex && stored > limit
		},
		func() string { return fmt.Sprintf("last index=%d LogMemory=%d error=%v", lastIndex, stored, readErr) })

	enter := time.NewTimer(lmGuard)
	select {
	case <-machine.saves:
		enter.Stop()
	case <-enter.C:
		t.Fatalf("SaveSnapshot was never entered within %v of a restart holding %d log bytes over a %d byte limit",
			lmGuard, lmLogMemory(c, 0, shardID), uint64(limit))
	}

	t.Logf("SaveSnapshot entered; the host holds %d log bytes", lmLogMemory(c, 0, shardID))

	guard := time.NewTimer(lmGuard)
	defer guard.Stop()
	for attempt := 1; ; attempt++ {
		err := lmPropose(h, shardID, lmCmd(writes))
		if errors.Is(err, quicraft.ErrSystemBusy) {
			t.Logf("refused with ErrSystemBusy at attempt %d holding %d log bytes", attempt, lmLogMemory(c, 0, shardID))
			break
		}
		if err == nil || errors.Is(err, quicraft.ErrTimeout) {
			// A timeout is a proposal the host admitted: only its result is
			// unknown, because apply waits behind the held save.
			t.Fatalf("a proposal was admitted (%v) while the restarted host holds %d log bytes over its %d byte limit",
				err, lmLogMemory(c, 0, shardID), uint64(limit))
		}
		lmWaitTick(t, guard.C, fmt.Sprintf("restarted host neither refuses nor accepts (last error %v)", err))
	}

	if info := lmInfo(t, c, 0, shardID); info.LogMemory <= limit {
		t.Fatalf("after the refusal, with the save held, the host holds %d log bytes, want more than its %d byte limit",
			info.LogMemory, uint64(limit))
	}

	openGate()
	waitForCondition(t, lmGuard, "the restarted replica replays the last value written before the restart", func() bool {
		v, ok := machine.Get(lmKey)
		return ok && v == last
	})
	for {
		err := lmProposeWithin(h, shardID, lmCmd(writes), lmGuard)
		if err == nil {
			break
		}
		if !errors.Is(err, quicraft.ErrSystemBusy) {
			t.Fatalf("proposal after the snapshot was released returned %v", err)
		}
		lmWaitTick(t, guard.C, fmt.Sprintf("no proposal accepted after the snapshot was released (%d saves, LogMemory %d)",
			machine.callCount(), lmLogMemory(c, 0, shardID)))
	}
	waitForConditionDiag(t, lmGuard, "the restarted host holds less than its limit",
		func() bool { return lmLogMemory(c, 0, shardID) < limit },
		func() string { return fmt.Sprintf("LogMemory=%d", lmLogMemory(c, 0, shardID)) })
	t.Logf("accepted after %d SaveSnapshot calls; LogMemory %d against limit %d",
		machine.callCount(), lmLogMemory(c, 0, shardID), uint64(limit))
}

// TestLogMemory_FullFollowerStillReplicates fills a follower that cannot free
// its log and checks that it still applies every replicated write, in order
// and without a snapshot, and can lead, while refusing proposals of its own.
func TestLogMemory_FullFollowerStillReplicates(t *testing.T) {
	const (
		shardID = 1
		limit   = 1 << 20
		phase   = 2 << 20
		full    = 2
	)
	specs := []lmSpec{{noSync: true}, {noSync: true}, {noSync: true}}
	specs[full].hostLimit = limit
	c, nodes := newLogMemoryCluster(t, specs)
	trackers := make([]*smTracker, len(nodes))
	recorder := &lmRecorderSM{kvStateMachine: newKVStateMachine()}
	for i := range nodes {
		create, tr := kvCreateFunc()
		cfg := testShardConfig(shardID, uint64(i+1))
		if i == full {
			create = func(_, _ uint64) interface{} { return recorder }
			tr = &smTracker{machines: map[smKey]*kvStateMachine{
				{shardID, uint64(i + 1)}: recorder.kvStateMachine,
			}}
			// Neither snapshot trigger runs for this replica, so nothing
			// frees its log.
			cfg.SnapshotLogBytes = config.NoLimit
		}
		trackers[i] = tr
		lmStartShard(t, c, i, create, cfg)
	}
	c.trackers = trackers
	if c.waitForClusterLeader(shardID, lmGuard) == full {
		transferLeadershipTo(t, c, shardID, (full+1)%len(nodes), lmGuard)
	}

	away := (full + 1) % len(nodes)
	writes := phase / lmValueSize
	for i := 0; i < writes; i++ {
		lmWriteAvoiding(t, c, shardID, full, away, lmCmd(i))
	}
	waitForConditionDiag(t, lmGuard, fmt.Sprintf("follower node[%d] holds more than its %d byte limit", full, uint64(limit)),
		func() bool { return lmLogMemory(c, full, shardID) > limit },
		func() string {
			return fmt.Sprintf("LogMemory=%d\n%s", lmLogMemory(c, full, shardID), shardStateDump(c, shardID))
		})

	if err := lmProposeOnce(t, c, full, shardID, lmCmd(writes)); !errors.Is(err, quicraft.ErrSystemBusy) {
		t.Fatalf("a proposal through the full follower returned %v, want ErrSystemBusy", err)
	}

	for i := writes; i < 2*writes; i++ {
		lmWriteAvoiding(t, c, shardID, full, away, lmCmd(i))
	}
	leader := c.waitForClusterLeader(shardID, lmGuard)
	leaderApplied := lmInfo(t, c, leader, shardID).LastApplied
	last := lmValue(2*writes - 1)
	machine := waitForStateMachine(t, c, trackers, shardID, full, lmGuard)
	waitForConditionDiag(t, lmGuard,
		fmt.Sprintf("full follower node[%d] applies every replicated entry through %d", full, leaderApplied),
		func() bool {
			v, ok := machine.Get(lmKey)
			return machine.LastApplied() >= leaderApplied && ok && v == last
		},
		func() string {
			return fmt.Sprintf("replicated entries never arrived: follower applied through %d of %d (LogMemory %d)\n%s",
				machine.LastApplied(), leaderApplied, lmLogMemory(c, full, shardID), shardStateDump(c, shardID))
		})
	if err := recorder.checkWrites(2 * writes); err != nil {
		t.Fatalf("full follower node[%d] did not apply every write in order: %v", full, err)
	}
	if n := machine.Recoveries(); n != 0 {
		t.Fatalf("full follower node[%d] recovered from a snapshot %d times, want 0: a snapshot skips entries", full, n)
	}
	t.Logf("full follower holds %d log bytes against a %d byte limit and applied through %d",
		lmLogMemory(c, full, shardID), uint64(limit), machine.LastApplied())

	transferLeadershipTo(t, c, shardID, full, lmGuard)
	if err := lmProposeOnce(t, c, full, shardID, lmCmd(2*writes)); !errors.Is(err, quicraft.ErrSystemBusy) {
		t.Fatalf("a proposal through the full replica after it took the lead returned %v, want ErrSystemBusy", err)
	}
}
