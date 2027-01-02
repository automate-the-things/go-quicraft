package quicraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// importTermMinSnapshotTerm is the least term the exported snapshot carries:
// well above any term a freshly bootstrapped three-host shard reaches before
// and just after the import, so the imported snapshot's term is the highest
// term any of the restored replicas has seen.
const importTermMinSnapshotTerm = 8

// importTermAckedPrefix names the keys written after the restore. Every one of
// them is a write the shard answered.
const importTermAckedPrefix = "acked-"

// exportHighTermSnapshot runs the shard alone on one host and restarts it until
// its term is at least importTermMinSnapshotTerm (every restart is a new
// election), writes some state, snapshots it and exports the snapshot. It
// returns the artifact and the term the artifact carries.
func exportHighTermSnapshot(t *testing.T, shardID uint64) ([]byte, uint64) {
	t.Helper()
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost (source): %v", err)
	}
	defer func() { _ = h.Close() }()
	members := map[uint64]string{1: "127.0.0.1:5000"}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Each incarnation commits a write before it stops, so each one has
	// elected itself in a new term.
	start := func(n int) {
		t.Helper()
		if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), testShardConfig(shardID, 1)); err != nil {
			t.Fatalf("StartShard (source): %v", err)
		}
		waitForLeader(t, h, shardID)
		cmd, err := kv.EncodePut([]byte(fmt.Sprintf("restart-%02d", n)), []byte("exported"))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		if _, err := h.SyncPropose(ctx, shardID, cmd); err != nil {
			t.Fatalf("SyncPropose (source restart %d): %v", n, err)
		}
	}
	for n := range importTermMinSnapshotTerm {
		start(n)
		if err := h.StopShard(shardID); err != nil {
			t.Fatalf("StopShard (source): %v", err)
		}
	}
	start(importTermMinSnapshotTerm)
	for i := range 16 {
		cmd, err := kv.EncodePut([]byte(fmt.Sprintf("base-%02d", i)), []byte("exported"))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		if _, err := h.SyncPropose(ctx, shardID, cmd); err != nil {
			t.Fatalf("SyncPropose (source) %d: %v", i, err)
		}
	}
	if _, err := h.SyncRequestSnapshot(ctx, shardID, SnapshotOption{}); err != nil {
		t.Fatalf("SyncRequestSnapshot (source): %v", err)
	}
	var buf bytes.Buffer
	if err := h.ExportSnapshot(ctx, shardID, &buf); err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}
	if hdr.Term < importTermMinSnapshotTerm {
		t.Fatalf("exported snapshot term = %d, want at least %d: the test would prove nothing",
			hdr.Term, importTermMinSnapshotTerm)
	}
	return buf.Bytes(), hdr.Term
}

// importTermShardConfig is the shard config of replica id of the restored
// shard, naming the identities of the replicas on hosts 0..upTo.
func importTermShardConfig(c *removeDataCluster, id uint64, upTo int) config.Config {
	scfg := testShardConfig(removeDataShard, id)
	scfg.MemberIdentities = map[uint64]string{}
	for i := 0; i <= upTo; i++ {
		scfg.MemberIdentities[uint64(i+1)] = c.hosts[i].NodeIdentity()
	}
	return scfg
}

// importTermStop stops the shard on host i of the restored cluster.
func importTermStop(t *testing.T, c *removeDataCluster, i int) {
	t.Helper()
	if err := c.hosts[i].StopShard(removeDataShard); err != nil {
		t.Fatalf("StopShard[%d]: %v", i, err)
	}
}

// importTermRestore is the recovery the runbook describes, on host 0: the
// shard is started there alone so the host records it, stopped, and the
// artifact is imported with a member list naming only replica 1, which then
// starts as the only member.
func importTermRestore(ctx context.Context, t *testing.T, c *removeDataCluster, artifact []byte) {
	t.Helper()
	alone := map[uint64]string{1: c.addrs[0]}
	h := c.hosts[0]
	if err := h.StartShard(alone, false, kv.NewMemoryCreateFunc(), importTermShardConfig(c, 1, 0)); err != nil {
		t.Fatalf("StartShard (bootstrap): %v", err)
	}
	c.leaderCtx(ctx, []int{0})
	importTermStop(t, c, 0)
	if err := h.ImportSnapshot(ctx, removeDataShard, bytes.NewReader(artifact),
		WithImportMembership(alone),
		WithImportMemberIdentities(map[uint64]string{1: h.NodeIdentity()})); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	if err := h.StartShard(alone, false, kv.NewMemoryCreateFunc(), importTermShardConfig(c, 1, 0)); err != nil {
		t.Fatalf("StartShard (restored): %v", err)
	}
	c.leaderCtx(ctx, []int{0})
}

// importTermAdd adds host i, which holds no data for the shard, back as
// replica i+1 through the leader among live, and starts it as a joining
// replica. It catches up from the restored replica.
func importTermAdd(ctx context.Context, t *testing.T, c *removeDataCluster, live []int, i int) {
	t.Helper()
	id := uint64(i + 1)
	c.changeMembership(ctx, live, fmt.Sprintf("SyncRequestAddNodeWithIdentity(%d)", id),
		func(actx context.Context, lead int) error {
			return c.hosts[lead].SyncRequestAddNodeWithIdentity(actx, removeDataShard, id,
				c.addrs[i], c.hosts[i].NodeIdentity(), 0)
		},
		func(m *Membership) bool { _, ok := m.Nodes[id]; return ok }, nil)
	importTermJoin(ctx, t, c, live, i)
}

// importTermJoin starts host i's replica as a joiner and waits until every
// replica in live, and the joiner, lists it.
func importTermJoin(ctx context.Context, t *testing.T, c *removeDataCluster, live []int, i int) {
	t.Helper()
	id := uint64(i + 1)
	if err := c.hosts[i].StartShard(nil, true, kv.NewMemoryCreateFunc(),
		importTermShardConfig(c, id, i)); err != nil {
		t.Fatalf("StartShard(join, %d): %v", id, err)
	}
	// One at a time: the next step waits until every replica, the new one
	// included, has applied the membership that names it.
	var last error
	for {
		done := true
		for _, j := range append(slices.Clone(live), i) {
			m, err := c.membershipOf(ctx, j)
			if err != nil {
				last, done = err, false
				break
			}
			if _, ok := m.Nodes[id]; !ok {
				last, done = fmt.Errorf("host %d does not list replica %d", j, id), false
				break
			}
		}
		if done {
			return
		}
		c.pollTick(ctx, fmt.Sprintf("replica %d added on %v", id, append(slices.Clone(live), i)), last)
	}
}

// importTermWrite writes n keys through the leader among live and returns
// them. A key is returned only once the shard answered its write.
func importTermWrite(ctx context.Context, t *testing.T, c *removeDataCluster, live []int, n int) []string {
	t.Helper()
	keys := make([]string, 0, n)
	for k := range n {
		key := fmt.Sprintf("%s%03d", importTermAckedPrefix, k)
		importTermPut(ctx, t, c, live, key)
		keys = append(keys, key)
	}
	return keys
}

// importTermPut writes key through the leader among live and returns once the
// shard answered the write.
func importTermPut(ctx context.Context, t *testing.T, c *removeDataCluster, live []int, key string) {
	t.Helper()
	cmd, err := kv.EncodePut([]byte(key), []byte("answered"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	for {
		l := c.leaderCtx(ctx, live)
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err = c.hosts[l].SyncPropose(pctx, removeDataShard, cmd)
		cancel()
		if err == nil {
			return
		}
		c.pollTick(ctx, "the write of "+key, err)
	}
}

// importTermSnapshotIndex returns the index of the snapshot host i's store
// records, which must be there.
func importTermSnapshotIndex(t *testing.T, c *removeDataCluster, i int) uint64 {
	t.Helper()
	snap, err := c.hosts[i].logdb.GetSnapshot(removeDataShard, uint64(i+1))
	if err != nil || snap.Index == 0 {
		t.Fatalf("host %d records no snapshot (index %d, err %v)", i, snap.Index, err)
	}
	return snap.Index
}

// importTermSnapshotOnlyVoter brings host i, a voter that holds no data for
// the shard yet, to a stopped replica holding a snapshot and no entry past it,
// and returns the snapshot's index.
//
// A new leader among live appends an empty entry of its own term, and an
// election can come at any time on a loaded machine, so that entry can reach
// host i between the snapshot and the stop. The state is therefore looked at
// after every stop, and an attempt that met such an entry is made again. Each
// attempt writes one entry and then snapshots every live host with no log kept
// below the snapshot: whichever host leads, it no longer has the entry host i
// needs next, so host i is caught up by InstallSnapshot, which drops the log
// host i held.
func importTermSnapshotOnlyVoter(ctx context.Context, t *testing.T, c *removeDataCluster, live []int, i int) uint64 {
	t.Helper()
	id := uint64(i + 1)
	for attempt := 0; ; attempt++ {
		importTermPut(ctx, t, c, live, fmt.Sprintf("setup-%03d", attempt))
		want := uint64(math.MaxUint64)
		for _, j := range live {
			importTermWaitCaughtUp(ctx, t, c, j, live)
			if _, err := c.hosts[j].SyncRequestSnapshot(ctx, removeDataShard,
				SnapshotOption{CompactionOverhead: 0, OverrideCompactionOverhead: true}); err != nil {
				t.Fatalf("SyncRequestSnapshot (host %d): %v", j, err)
			}
			want = min(want, importTermSnapshotIndex(t, c, j))
		}

		// The first start joins; a later one restarts the replica from its store.
		members, join := map[uint64]string(nil), true
		if attempt > 0 {
			members, join = c.members(), false
		}
		if err := c.hosts[i].StartShard(members, join, kv.NewMemoryCreateFunc(),
			importTermShardConfig(c, id, i)); err != nil {
			t.Fatalf("StartShard(%d, attempt %d): %v", id, attempt, err)
		}
		for {
			snap, err := c.hosts[i].logdb.GetSnapshot(removeDataShard, id)
			if err == nil && snap.Index >= want {
				var info *ShardInfo
				if info, err = c.hosts[i].ShardInfo(removeDataShard); err == nil && info.LastApplied >= snap.Index {
					break
				}
			}
			c.pollTick(ctx, fmt.Sprintf("host %d to install a snapshot at index %d or above", i, want),
				fmt.Errorf("snapshot index %d (err %v)", snap.Index, err))
		}
		importTermStop(t, c, i)

		snapIndex := importTermSnapshotIndex(t, c, i)
		first, n, err := c.hosts[i].logdb.EntryRange(removeDataShard, id)
		if err != nil {
			t.Fatalf("EntryRange (host %d): %v", i, err)
		}
		if n == 0 || first+n-1 <= snapIndex {
			return snapIndex
		}
		c.pollTick(ctx, fmt.Sprintf("host %d to stop with no entry past its snapshot", i),
			fmt.Errorf("attempt %d: entries %d..%d past snapshot index %d", attempt, first, first+n-1, snapIndex))
	}
}

// importTermRequireAnswered reads, linearizably through the leader among live,
// every answered key and fails the test unless all of them are there.
func importTermRequireAnswered(ctx context.Context, t *testing.T, c *removeDataCluster, live []int,
	keys []string, snapTerm uint64) {
	t.Helper()
	var last error
	for {
		l := c.leaderCtx(ctx, live)
		rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		v, err := c.hosts[l].SyncRead(rctx, removeDataShard, kv.ListQuery{Prefix: importTermAckedPrefix})
		cancel()
		if err == nil {
			got, ok := v.([]string)
			if !ok {
				t.Fatalf("SyncRead returned %T, want []string", v)
			}
			if !slices.Equal(got, keys) {
				t.Fatalf("leader replica %d holds %d of the %d answered writes (imported snapshot "+
					"term %d): got %v, want %v", l+1, len(got), len(keys), snapTerm, got, keys)
			}
			return
		}
		last = err
		c.pollTick(ctx, fmt.Sprintf("a linearizable read among hosts %v", live), last)
	}
}

// importTermRequireReplicasHold reads every answered key from each host in
// replicas itself, not through the leader, and fails the test unless all of
// them are there. Each host is read once it has applied what the hosts in among
// have committed.
func importTermRequireReplicasHold(ctx context.Context, t *testing.T, c *removeDataCluster,
	replicas, among []int, keys []string, snapTerm uint64) {
	t.Helper()
	for _, i := range replicas {
		importTermWaitCaughtUp(ctx, t, c, i, among)
		v, err := c.hosts[i].StaleRead(ctx, removeDataShard, kv.ListQuery{Prefix: importTermAckedPrefix})
		if err != nil {
			t.Fatalf("StaleRead of replica %d, wanted %d answered writes %v: %v", i+1, len(keys), keys, err)
		}
		got, ok := v.([]string)
		if !ok {
			t.Fatalf("StaleRead of replica %d returned %T, want []string", i+1, v)
		}
		if !slices.Equal(got, keys) {
			t.Fatalf("replica %d itself holds %d of the %d answered writes (imported snapshot "+
				"term %d): got %v, want %v", i+1, len(got), len(keys), snapTerm, got, keys)
		}
	}
}

// importTermRequireAnsweredTerm reads the answered writes from the log store
// of each surviving host and requires every one it finds to carry a term above
// the imported snapshot's: a write committed at or below snapTerm would make a
// replica holding only the snapshot look as current as the writes' holders.
func importTermRequireAnsweredTerm(t *testing.T, c *removeDataCluster, live []int, snapTerm uint64) {
	t.Helper()
	found := 0
	for _, i := range live {
		replicaID := uint64(i + 1)
		first, n, err := c.hosts[i].logdb.EntryRange(removeDataShard, replicaID)
		if err != nil {
			t.Fatalf("EntryRange[%d]: %v", i, err)
		}
		if n == 0 {
			continue
		}
		ents, _, err := c.hosts[i].logdb.IterateEntries(nil, 0, removeDataShard, replicaID,
			first, first+n, math.MaxUint64)
		if err != nil {
			t.Fatalf("IterateEntries[%d]: %v", i, err)
		}
		for _, e := range ents {
			if !bytes.Contains(e.Cmd, []byte(importTermAckedPrefix)) {
				continue
			}
			found++
			if e.Term <= snapTerm {
				t.Fatalf("host %d holds an answered write at index %d in term %d, want a term "+
					"above the imported snapshot's %d", i, e.Index, e.Term, snapTerm)
			}
		}
	}
	if found == 0 {
		t.Fatalf("no answered write is in the log store of hosts %v: the term check proves nothing", live)
	}
}

// importTermRaftState returns host i's Raft state once its replica reports one:
// the first read of a started replica only asks for the state, which the
// replica publishes at its next tick.
func importTermRaftState(ctx context.Context, t *testing.T, c *removeDataCluster, i int) RaftStateDiag {
	t.Helper()
	for {
		rs, err := c.hosts[i].DiagRaftState(removeDataShard)
		if err == nil && rs.Term != 0 {
			return rs
		}
		c.pollTick(ctx, fmt.Sprintf("the Raft state of host %d", i), err)
	}
}

// importTermWaitCaughtUp waits until host i's replica has applied through the
// highest commit index the hosts in others report when it is called.
func importTermWaitCaughtUp(ctx context.Context, t *testing.T, c *removeDataCluster, i int, others []int) {
	t.Helper()
	var commit uint64
	for _, j := range others {
		info, err := c.hosts[j].ShardInfo(removeDataShard)
		if err != nil {
			t.Fatalf("ShardInfo[%d]: %v", j, err)
		}
		// The published commit index can be one tick old, so what the replica
		// has already applied counts too.
		commit = max(commit, importTermRaftState(ctx, t, c, j).Committed, info.LastApplied)
	}
	if commit == 0 {
		t.Fatalf("hosts %v report no commit index: the catch-up check proves nothing", others)
	}
	for {
		info, err := c.hosts[i].ShardInfo(removeDataShard)
		if err == nil {
			if info.LastApplied >= commit {
				return
			}
			err = fmt.Errorf("applied index %d", info.LastApplied)
		}
		c.pollTick(ctx, fmt.Sprintf("host %d to apply through index %d", i, commit), err)
	}
}

// TestImportSnapshot_ImportedReplicasKeepAnsweredWrites restores one exported
// snapshot as the runbook does: on one host, as the only member. It answers
// writes alone, the other two hosts are added back one at a time, and the
// restored replica then stops. Every answered write must survive on the
// replicas that were added: an import stores the term of its snapshot, so the
// entries written after the restore carry a higher term than the snapshot.
// The restored replica then starts again from its own store and catches up,
// and the leader of the other two stops, so the restarted replica is needed
// for the quorum. Every answered write must still be there. The restarted
// replica's own state is read before that stop, and both remaining replicas'
// own states after it, not only the leader's.
func TestImportSnapshot_ImportedReplicasKeepAnsweredWrites(t *testing.T) {
	artifact, snapTerm := exportHighTermSnapshot(t, removeDataShard)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := newRemoveDataClusterWith(t, nil)
	importTermRestore(ctx, t, c, artifact)
	keys := importTermWrite(ctx, t, c, []int{0}, 8)

	importTermAdd(ctx, t, c, []int{0}, 1)
	importTermAdd(ctx, t, c, []int{0, 1}, 2)
	c.leaderCtx(ctx, []int{0, 1, 2})
	importTermStop(t, c, 0)

	importTermRequireAnswered(ctx, t, c, []int{1, 2}, keys, snapTerm)
	importTermRequireAnsweredTerm(t, c, []int{1, 2}, snapTerm)

	if err := c.hosts[0].StartShard(map[uint64]string{1: c.addrs[0]}, false, kv.NewMemoryCreateFunc(),
		importTermShardConfig(c, 1, 0)); err != nil {
		t.Fatalf("StartShard(restart, 1): %v", err)
	}
	importTermRequireReplicasHold(ctx, t, c, []int{0}, []int{1, 2}, keys, snapTerm)
	stopped := 1
	if c.leaderCtx(ctx, []int{0, 1, 2}) == 2 {
		stopped = 2
	}
	importTermStop(t, c, stopped)
	live := []int{0, 3 - stopped}
	importTermRequireAnswered(ctx, t, c, live, keys, snapTerm)
	importTermRequireReplicasHold(ctx, t, c, live, live, keys, snapTerm)
	importTermRequireAnsweredTerm(t, c, live, snapTerm)
}

// TestImportSnapshot_InstallSnapshotFollowerKeepsAnsweredWrites restores one
// exported snapshot on one host, as the only member, and adds a second host
// back, which receives the snapshot by InstallSnapshot and then the writes.
// The third host is added, the restored replica stops, and every answered
// write must survive on the follower that received the snapshot by
// InstallSnapshot. The own state of each of the two remaining replicas is read
// as well, not only the leader's.
func TestImportSnapshot_InstallSnapshotFollowerKeepsAnsweredWrites(t *testing.T) {
	artifact, snapTerm := exportHighTermSnapshot(t, removeDataShard)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := newRemoveDataClusterWith(t, nil)
	importTermRestore(ctx, t, c, artifact)
	importTermAdd(ctx, t, c, []int{0}, 1)
	if snap, err := c.hosts[1].logdb.GetSnapshot(removeDataShard, 2); err != nil || snap.Index == 0 {
		t.Fatalf("host 1 holds no snapshot (index %d, err %v): it was not caught up by "+
			"InstallSnapshot", snap.Index, err)
	}

	// Host 2 joins as a voter holding only a snapshot taken before the
	// acknowledged writes: the running hosts snapshot after the membership
	// change names host 2, and host 2 stops before the writes, so it holds
	// only the snapshot when the election below needs its vote.
	c.changeMembership(ctx, []int{0, 1}, "SyncRequestAddNodeWithIdentity(3)",
		func(actx context.Context, lead int) error {
			return c.hosts[lead].SyncRequestAddNodeWithIdentity(actx, removeDataShard, 3,
				c.addrs[2], c.hosts[2].NodeIdentity(), 0)
		},
		func(m *Membership) bool { _, ok := m.Nodes[3]; return ok }, nil)
	snapIndex := importTermSnapshotOnlyVoter(ctx, t, c, []int{0, 1}, 2)

	keys := importTermWrite(ctx, t, c, []int{0, 1}, 8)
	// Either of the two running voters may lead: the writes are answered on a
	// quorum of both, so the test stops whichever leads and keeps the other.
	leader := c.leaderCtx(ctx, []int{0, 1})
	survivor := 1 - leader
	first, n, err := c.hosts[2].logdb.EntryRange(removeDataShard, 3)
	if err != nil {
		t.Fatalf("EntryRange (host 2): %v", err)
	}
	if n > 0 && first+n-1 > snapIndex {
		t.Fatalf("host 2 holds entries %d..%d past its snapshot index %d: it is not a "+
			"snapshot-only voter", first, first+n-1, snapIndex)
	}

	// Stopping the leader and restarting host 2 leaves two of the three
	// voters: the election needs the snapshot-only voter's vote, and must not
	// hand it the leadership over the survivor, which holds the answered
	// writes.
	importTermStop(t, c, leader)
	if err := c.hosts[2].StartShard(c.members(), false, kv.NewMemoryCreateFunc(),
		importTermShardConfig(c, 3, 2)); err != nil {
		t.Fatalf("StartShard(restart, 3): %v", err)
	}

	importTermRequireAnswered(ctx, t, c, []int{survivor, 2}, keys, snapTerm)
	importTermRequireReplicasHold(ctx, t, c, []int{survivor, 2}, []int{survivor, 2}, keys, snapTerm)
	importTermRequireAnsweredTerm(t, c, []int{survivor, 2}, snapTerm)
}

// TestOnSnapshotCompleted_RecoverCompletesConfirmedReads: a replica caught up
// by InstallSnapshot alone, with no entry past the snapshot, never fires
// OnApplied, so the recovered snapshot is the only event that moves its
// applied index. A read confirmed at the snapshot's index must complete when
// the snapshot is recovered, and a recover must never lower the applied index.
func TestOnSnapshotCompleted_RecoverCompletesConfirmedReads(t *testing.T) {
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc,
		testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, 1)
	ns := testLoadNode(h, 1)
	ns.lastApplied.Store(3)

	rs := newRequestState(NewRequestStatePool(), 100, time.Time{}, true)
	ns.pendingReadsMu.Lock()
	ns.pendingReads[100] = &pendingRead{rs: rs, readIndex: 46, confirmed: true}
	ns.pendingReadsMu.Unlock()

	cb := &hostEngineCallback{h: h}
	cb.OnSnapshotCompleted(1, 46, engine.SnapshotRecover, nil)

	if got := ns.lastApplied.Load(); got != 46 {
		t.Fatalf("lastApplied = %d after recovering snapshot 46, want 46", got)
	}
	select {
	case result := <-rs.ResultC():
		if result.Err != nil || result.Value != 46 {
			t.Fatalf("read result = (%d, %v), want (46, nil)", result.Value, result.Err)
		}
	default:
		t.Fatal("a read confirmed at the recovered snapshot's index is still pending: " +
			"a snapshot-only replica never answers it")
	}
	rs.Release()

	cb.OnSnapshotCompleted(1, 20, engine.SnapshotRecover, nil)
	if got := ns.lastApplied.Load(); got != 46 {
		t.Fatalf("lastApplied = %d after recovering an older snapshot 20, want 46 kept", got)
	}
	cb.OnSnapshotCompleted(1, 60, engine.SnapshotRecover, errors.New("restore failed"))
	if got := ns.lastApplied.Load(); got != 46 {
		t.Fatalf("lastApplied = %d after a failed recover, want 46 kept", got)
	}
}

// TestOnSnapshotCompleted_RecoverDoesNotLowerRacingApply: the snapshot pool
// wakes the step worker before it reports a recover, so OnApplied can advance
// the applied index past the snapshot while the recover callback runs. The
// recover compares and stores under pendingReadsMu: an apply that lands while
// the callback waits for the lock is never overwritten by the older snapshot
// index.
func TestOnSnapshotCompleted_RecoverDoesNotLowerRacingApply(t *testing.T) {
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc,
		testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, 1)
	ns := testLoadNode(h, 1)
	ns.lastApplied.Store(3)

	cb := &hostEngineCallback{h: h}
	// Hold the lock OnApplied stores under, so the recover reaches it with
	// the applied index still below the snapshot, then apply past the
	// snapshot before releasing it. The apply is made only once the
	// recover is seen waiting on the lock, never after a guessed delay.
	// The lock is released on every exit path, before the deferred
	// Host.Close, whose teardown takes the same lock.
	ns.pendingReadsMu.Lock()
	locked := true
	defer func() {
		if locked {
			ns.pendingReadsMu.Unlock()
		}
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		cb.OnSnapshotCompleted(1, 46, engine.SnapshotRecover, nil)
	}()
	waitErr := waitForGoroutineBlockedOnMutex(10*time.Second, "hostEngineCallback).OnSnapshotCompleted",
		"hostEngineCallback).completeAppliedReads")
	if waitErr == nil {
		ns.lastApplied.Store(50)
	}
	locked = false
	ns.pendingReadsMu.Unlock()
	<-done
	if waitErr != nil {
		t.Fatal(waitErr)
	}

	if got := ns.lastApplied.Load(); got != 50 {
		t.Fatalf("lastApplied = %d after recovering snapshot 46 under an apply at 50, "+
			"want 50 kept: the recover moved the applied index backward", got)
	}
}

// runbookDrainedBoundary is the export runbook's step 2.2 (docs/multi-group-host,
// "Quorum loss"): it reads DiagRaftState, DiagShardGates and ShardInfo until
// the known committed index is the index handed to the apply pipeline and the
// applied index, with no apply in flight, and returns that boundary.
func runbookDrainedBoundary(t *testing.T, h *Host, shardID uint64) uint64 {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		rs, err := h.DiagRaftState(shardID)
		if err != nil {
			t.Fatalf("DiagRaftState: %v", err)
		}
		gates, err := h.DiagShardGates(shardID)
		if err != nil {
			t.Fatalf("DiagShardGates: %v", err)
		}
		info, err := h.ShardInfo(shardID)
		if err != nil {
			t.Fatalf("ShardInfo: %v", err)
		}
		if rs.Committed != 0 && rs.Committed == rs.Processed &&
			info.LastApplied == rs.Committed && gates.ApplyInFlight == 0 {
			return rs.Committed
		}
		if time.Now().After(deadline) {
			t.Fatalf("apply pipeline not drained after 10s: committed %d, processed %d, "+
				"applied %d, applies in flight %d", rs.Committed, rs.Processed, info.LastApplied,
				gates.ApplyInFlight)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestExportRunbook_ArtifactHeaderIndexCoversTheDrainedCommittedBoundary
// proves the export check of the quorum-loss runbook: the boundary is the
// replica's committed index once the apply pipeline has drained to it, and the
// artifact's own header records an index covering it, read at bytes 12 to 19
// after the "QRSNAP01" magic as the runbook reads it. It holds also when
// SyncRequestSnapshot saved nothing and returned 0, which is why the runbook
// reads the header rather than the returned index or ShardInfo.
func TestExportRunbook_ArtifactHeaderIndexCoversTheDrainedCommittedBoundary(t *testing.T) {
	const shardID = 1
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, kv.NewMemoryCreateFunc(),
		testShardConfig(shardID, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, shardID)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := range 8 {
		cmd, err := kv.EncodePut([]byte(fmt.Sprintf("runbook-%02d", i)), []byte("committed"))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		if _, err := h.SyncPropose(ctx, shardID, cmd); err != nil {
			t.Fatalf("SyncPropose %d: %v", i, err)
		}
	}
	boundary := runbookDrainedBoundary(t, h, shardID)

	for attempt := range 2 {
		if _, err := h.SyncRequestSnapshot(ctx, shardID, SnapshotOption{}); err != nil {
			t.Fatalf("SyncRequestSnapshot (attempt %d): %v", attempt, err)
		}
		var buf bytes.Buffer
		if err := h.ExportSnapshot(ctx, shardID, &buf); err != nil {
			t.Fatalf("ExportSnapshot (attempt %d): %v", attempt, err)
		}
		if after := runbookDrainedBoundary(t, h, shardID); after != boundary {
			t.Fatalf("committed boundary moved from %d to %d during the export", boundary, after)
		}
		raw := buf.Bytes()
		if len(raw) < 20 || string(raw[:8]) != "QRSNAP01" {
			t.Fatalf("artifact does not begin with the documented magic and index")
		}
		index := binary.LittleEndian.Uint64(raw[12:20])
		hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("readSnapshotArtifactHeader: %v", err)
		}
		if index != hdr.Index {
			t.Fatalf("index at bytes 12-19 = %d, header Index = %d: the documented layout is wrong",
				index, hdr.Index)
		}
		if index < boundary {
			t.Fatalf("artifact header index %d does not cover the drained committed boundary %d",
				index, boundary)
		}
	}
}

// waitForGoroutineBlockedOnMutex returns once a goroutine whose stack holds
// every one of frames is waiting in sync.Mutex.Lock, read from the runtime's
// goroutine dump: the ordering a test needs is that the goroutine has reached
// the lock the test holds, and the dump shows exactly that, where a sleep only
// guesses it. It returns an error if no such goroutine appears within
// timeout, and never fails the test itself: a caller holding the lock
// releases it before reporting the failure.
func waitForGoroutineBlockedOnMutex(timeout time.Duration, frames ...string) error {
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(timeout)
	for {
		n := runtime.Stack(buf, true)
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			if !strings.Contains(g, "sync.(*Mutex).Lock") {
				continue
			}
			found := true
			for _, f := range frames {
				if !strings.Contains(g, f) {
					found = false
					break
				}
			}
			if found {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("no goroutine in %v is waiting on a mutex after %v", frames, timeout)
		}
		runtime.Gosched()
	}
}

// TestWaitForGoroutineBlockedOnMutex_TimeoutReturnsWithoutFailing: the wait
// reports a goroutine that never blocks as an error and leaves the test
// running, so a caller holding the lock releases it before it fails. A wait
// that failed the test itself would exit the test goroutine with the lock
// held, and the deferred Host.Close would then hang on it.
func TestWaitForGoroutineBlockedOnMutex_TimeoutReturnsWithoutFailing(t *testing.T) {
	var mu sync.Mutex
	mu.Lock()
	err := waitForGoroutineBlockedOnMutex(20*time.Millisecond, "no-such-frame-in-any-goroutine")
	mu.Unlock()
	if err == nil {
		t.Fatal("wait for a frame no goroutine has returned nil, want a timeout error")
	}
	if t.Failed() {
		t.Fatal("the wait failed the test itself: a caller holding a lock cannot release it first")
	}
	if !mu.TryLock() {
		t.Fatal("the lock held across the wait is still held after its release")
	}
	mu.Unlock()
}

// errImportTermCrash is what importCrashLogDB returns for a write the process
// did not live to make.
var errImportTermCrash = errors.New("test: the process stopped before this write")

// importCrashLogDB stops taking an import's writes at a chosen point, the way
// a process killed there would: once armed, it lets crashAt-1 of the import's
// SaveState and SaveSnapshot calls through and refuses that one and every
// one after it, so none of them leaves anything behind.
type importCrashLogDB struct {
	logdb.LogDB
	mu      sync.Mutex
	armed   bool
	crashAt int
	writes  int
	crashed bool
}

// arm makes the crashAt-th import write (1-based) the first one that does not
// happen.
func (d *importCrashLogDB) arm(crashAt int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.armed, d.crashAt, d.writes, d.crashed = true, crashAt, 0, false
}

func (d *importCrashLogDB) take() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.armed {
		return true
	}
	if d.crashed {
		return false
	}
	d.writes++
	if d.writes == d.crashAt {
		d.crashed = true
		return false
	}
	return true
}

func (d *importCrashLogDB) SaveState(updates []logdb.Update) error {
	if !d.take() {
		return errImportTermCrash
	}
	return d.LogDB.SaveState(updates)
}

func (d *importCrashLogDB) SaveSnapshot(shardID, replicaID uint64, ss logdb.Snapshot) error {
	if !d.take() {
		return errImportTermCrash
	}
	return d.LogDB.SaveSnapshot(shardID, replicaID, ss)
}

// openImportTermWALHost opens a host on the WAL log store in cfg.WALDir, the
// store a production host runs on. The returned close function is safe to
// call more than once and runs at the end of the test if the test does not
// call it.
func openImportTermWALHost(t *testing.T, cfg config.HostConfig) (*Host, *importCrashLogDB, func()) {
	t.Helper()
	wal, err := waldb.Open(cfg.WALDir)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	db := &importCrashLogDB{LogDB: wal}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		_ = wal.Close()
		t.Fatalf("NewHost: %v", err)
	}
	var once sync.Once
	closeHost := func() {
		once.Do(func() {
			if err := h.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
	}
	t.Cleanup(closeHost)
	return h, db, closeHost
}

// importTermStartAlone starts the single-replica shard on h and waits for it
// to elect itself.
func importTermStartAlone(t *testing.T, h *Host, shardID uint64) {
	t.Helper()
	members := map[uint64]string{1: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), testShardConfig(shardID, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, shardID)
}

// importTermStopAlone stops the shard importTermStartAlone started.
func importTermStopAlone(t *testing.T, h *Host, shardID uint64) {
	t.Helper()
	if err := h.StopShard(shardID); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
}

// reheaderArtifact returns artifact with its header changed by edit and its
// trailer recomputed, so the artifact is intact and only the edited fields
// are out of the ordinary.
func reheaderArtifact(t *testing.T, artifact []byte, edit func(*snapshotArtifactHeader)) []byte {
	t.Helper()
	hdr, raw, err := readSnapshotArtifactHeader(bytes.NewReader(artifact))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}
	payload := artifact[len(raw) : len(artifact)-snapshotArtifactTrailerSize]
	edit(&hdr)
	newHeader, err := marshalSnapshotArtifactHeader(hdr)
	if err != nil {
		t.Fatalf("marshalSnapshotArtifactHeader: %v", err)
	}
	var buf bytes.Buffer
	buf.Write(newHeader)
	pw := newArtifactPayloadWriter(&buf, newHeader)
	if _, err := pw.Write(payload); err != nil {
		t.Fatalf("write artifact payload: %v", err)
	}
	buf.Write(pw.trailer())
	return buf.Bytes()
}

// importTermReadState returns the replica's stored hard state.
func importTermReadState(t *testing.T, db logdb.LogDB, shardID uint64) logdb.State {
	t.Helper()
	state, _, err := db.ReadState(shardID, 1)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	return state
}

// TestImportSnapshot_RefusedImportLeavesTheStoredState pins that an import the
// log store would refuse is refused before anything is written. The import
// stores the snapshot's term in the hard state before it records the
// snapshot; when the snapshot's position was only checked by that second
// write, an artifact with term MaxUint64 was refused but left a stored term
// the replica cannot start with. The refused import must leave the replica
// exactly as it was, so StartShard succeeds, and a valid import afterwards
// must still succeed.
func TestImportSnapshot_RefusedImportLeavesTheStoredState(t *testing.T) {
	const shardID uint64 = 41
	artifact, artifactTerm := exportHighTermSnapshot(t, shardID)
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(artifact))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}

	h, db, _ := openImportTermWALHost(t, testHostConfig(t))
	importTermStartAlone(t, h, shardID)
	importTermStopAlone(t, h, shardID)

	for _, tc := range []struct {
		name string
		edit func(*snapshotArtifactHeader)
		want error
	}{
		{"term at the ceiling", func(hd *snapshotArtifactHeader) { hd.Term = math.MaxUint64 }, proto.ErrTermOutOfRange},
		{"term at the bound", func(hd *snapshotArtifactHeader) { hd.Term = proto.MaxTerm }, proto.ErrTermOutOfRange},
		// The replica could adopt this term but never campaign from it: its
		// successor is the bound raft.step refuses.
		{"term without a successor", func(hd *snapshotArtifactHeader) { hd.Term = proto.MaxTerm - 1 }, proto.ErrTermOutOfRange},
		// The first term without the headroom a replica needs to campaign.
		// Written as the value, 1 << 20, so the test pins the number and not
		// only the constant.
		{"term at the import limit", func(hd *snapshotArtifactHeader) { hd.Term = proto.MaxTerm - (1 << 20) }, proto.ErrTermOutOfRange},
		{"index at the bound", func(hd *snapshotArtifactHeader) { hd.Index = proto.MaxLogIndex }, proto.ErrLogIndexOutOfRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := importTermReadState(t, db, shardID)
			bad := reheaderArtifact(t, artifact, tc.edit)
			err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(bad))
			if !errors.Is(err, tc.want) {
				t.Fatalf("ImportSnapshot = %v, want %v", err, tc.want)
			}
			if after := importTermReadState(t, db, shardID); after != before {
				t.Fatalf("the refused import changed the stored hard state from %+v to %+v", before, after)
			}
			if _, err := db.GetSnapshot(shardID, 1); !errors.Is(err, logdb.ErrNoSnapshot) {
				t.Fatalf("GetSnapshot after the refused import = %v, want ErrNoSnapshot", err)
			}
			// The replica starts with the state it had before the import.
			importTermStartAlone(t, h, shardID)
			importTermStopAlone(t, h, shardID)
		})
	}

	// A valid import of the same snapshot still succeeds afterwards.
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("ImportSnapshot (valid retry): %v", err)
	}
	ss, err := db.GetSnapshot(shardID, 1)
	if err != nil {
		t.Fatalf("GetSnapshot after the valid import: %v", err)
	}
	if ss.Index != hdr.Index || ss.Term != artifactTerm {
		t.Fatalf("recorded snapshot at %d/%d, want %d/%d", ss.Index, ss.Term, hdr.Index, artifactTerm)
	}
	importTermStartAlone(t, h, shardID)
}

// TestImportSnapshot_AcceptsATermJustBelowTheImportLimit checks the other side
// of the import term limit: a snapshot whose term is one below
// proto.MaxTerm-importTermHeadroom is imported, and the replica stores that
// term.
func TestImportSnapshot_AcceptsATermJustBelowTheImportLimit(t *testing.T) {
	const shardID uint64 = 45
	const term = proto.MaxTerm - (1 << 20) - 1
	artifact, _ := exportHighTermSnapshot(t, shardID)
	good := reheaderArtifact(t, artifact, func(hd *snapshotArtifactHeader) { hd.Term = term })
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(good))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}

	h, db, _ := openImportTermWALHost(t, testHostConfig(t))
	importTermStartAlone(t, h, shardID)
	importTermStopAlone(t, h, shardID)

	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(good)); err != nil {
		t.Fatalf("ImportSnapshot (term %d, one below the limit): %v", term, err)
	}
	ss, err := db.GetSnapshot(shardID, 1)
	if err != nil {
		t.Fatalf("GetSnapshot after the import: %v", err)
	}
	if ss.Index != hdr.Index || ss.Term != term {
		t.Fatalf("recorded snapshot at %d/%d, want %d/%d", ss.Index, ss.Term, hdr.Index, term)
	}
	if st := importTermReadState(t, db, shardID); st.Term != term {
		t.Fatalf("stored term after the import is %d, want the snapshot's %d", st.Term, term)
	}
}

// TestImportSnapshot_CrashBetweenTheTwoWritesOnTheWALStore walks a crash
// across the import's two log store writes, the hard state that takes the
// snapshot's term and the snapshot record, on the WAL store a production
// host runs on, and restarts the host from what reached the disk. Whatever
// the crash point, the snapshot is never recorded under a lower stored term
// (raft would restore a snapshot newer than every term it remembers), the
// retried import succeeds and the replica starts.
func TestImportSnapshot_CrashBetweenTheTwoWritesOnTheWALStore(t *testing.T) {
	const shardID uint64 = 42
	artifact, artifactTerm := exportHighTermSnapshot(t, shardID)
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(artifact))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}

	for _, crashAt := range []int{1, 2} {
		t.Run(fmt.Sprintf("crash at write %d", crashAt), func(t *testing.T) {
			cfg := testHostConfig(t)
			h, db, closeHost := openImportTermWALHost(t, cfg)
			importTermStartAlone(t, h, shardID)
			importTermStopAlone(t, h, shardID)
			if st := importTermReadState(t, db, shardID); st.Term >= artifactTerm {
				t.Fatalf("stored term %d is not below the artifact's %d: the test would prove nothing",
					st.Term, artifactTerm)
			}

			db.arm(crashAt)
			if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); !errors.Is(err, errImportTermCrash) {
				t.Fatalf("ImportSnapshot with a crash at write %d = %v, want the crash", crashAt, err)
			}
			closeHost()

			// Restart from what reached the disk.
			h, db, _ = openImportTermWALHost(t, cfg)
			state := importTermReadState(t, db, shardID)
			if ss, err := db.GetSnapshot(shardID, 1); err == nil {
				if state.Term < ss.Term {
					t.Fatalf("after a crash at write %d the snapshot is recorded at term %d "+
						"but the stored term is %d", crashAt, ss.Term, state.Term)
				}
			} else if !errors.Is(err, logdb.ErrNoSnapshot) {
				t.Fatalf("GetSnapshot after the restart: %v", err)
			}

			if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); err != nil {
				t.Fatalf("ImportSnapshot (retry after the restart): %v", err)
			}
			ss, err := db.GetSnapshot(shardID, 1)
			if err != nil {
				t.Fatalf("GetSnapshot after the retry: %v", err)
			}
			if ss.Index != hdr.Index || ss.Term != artifactTerm {
				t.Fatalf("recorded snapshot at %d/%d, want %d/%d", ss.Index, ss.Term, hdr.Index, artifactTerm)
			}
			if st := importTermReadState(t, db, shardID); st.Term < ss.Term {
				t.Fatalf("after the retry the stored term %d is below the snapshot's %d", st.Term, ss.Term)
			}
			importTermStartAlone(t, h, shardID)
		})
	}
}

// TestImportSnapshot_RecordedRetryRefusesATermWithoutASuccessor seeds what an
// earlier import of a snapshot at proto.MaxTerm-1 would have left: the snapshot
// recorded with its floor advance pending. The retry of that artifact is
// refused before it writes, as a first import of it is: the term it would store
// is one the replica could never campaign from.
func TestImportSnapshot_RecordedRetryRefusesATermWithoutASuccessor(t *testing.T) {
	const shardID uint64 = 43
	artifact, _ := exportHighTermSnapshot(t, shardID)
	bad := reheaderArtifact(t, artifact, func(hd *snapshotArtifactHeader) { hd.Term = proto.MaxTerm - 1 })
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(bad))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}

	h, db, _ := openImportTermWALHost(t, testHostConfig(t))
	importTermStartAlone(t, h, shardID)
	importTermStopAlone(t, h, shardID)

	dir := seedRecordedImport(t, h, db, shardID, bad, hdr, proto.MaxTerm-1)
	readLog := func() (uint64, uint64, []logdb.Entry) { return importTermReadLog(t, db, shardID) }
	seededMarker := bad[len(bad)-snapshotArtifactTrailerSize:]

	before := importTermReadState(t, db, shardID)
	firstBefore, countBefore, entriesBefore := readLog()
	if countBefore == 0 {
		t.Fatal("the replica's log is empty before the retry: the log check would prove nothing")
	}
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(bad)); !errors.Is(err, proto.ErrTermOutOfRange) {
		t.Fatalf("ImportSnapshot (recorded retry) = %v, want %v", err, proto.ErrTermOutOfRange)
	}
	if after := importTermReadState(t, db, shardID); after != before {
		t.Fatalf("the refused retry changed the stored hard state from %+v to %+v", before, after)
	}
	if pending, err := readImportFloorPending(h.snapshotFsys(), dir); err != nil || !bytes.Equal(pending, seededMarker) {
		t.Fatalf("floor marker after the refused retry = %x, %v; want the seeded %x", pending, err, seededMarker)
	}
	firstAfter, countAfter, entriesAfter := readLog()
	if firstAfter != firstBefore || countAfter != countBefore {
		t.Fatalf("the refused retry changed the log range from (first %d, count %d) to (first %d, count %d)",
			firstBefore, countBefore, firstAfter, countAfter)
	}
	if !reflect.DeepEqual(entriesAfter, entriesBefore) {
		t.Fatalf("the refused retry changed the log entries from %+v to %+v", entriesBefore, entriesAfter)
	}
}

// TestImportSnapshot_RecordedRetryStoresTheSnapshotTerm seeds what an import
// made before the hard state took the snapshot's term leaves behind: the
// snapshot recorded, its floor advance pending, and a stored term below the
// snapshot's with a vote cast in it. The retry completes the import, and after
// the WAL is reopened the stored term is the snapshot's and the vote is gone.
func TestImportSnapshot_RecordedRetryStoresTheSnapshotTerm(t *testing.T) {
	const shardID uint64 = 44
	artifact, artifactTerm := exportHighTermSnapshot(t, shardID)
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(artifact))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}

	cfg := testHostConfig(t)
	h, db, closeHost := openImportTermWALHost(t, cfg)
	// The replica elects itself: it votes for itself in lowTerm and stores
	// that vote, as every replica does, before any import.
	importTermStartAlone(t, h, shardID)
	importTermStopAlone(t, h, shardID)
	lowTerm := importTermReadState(t, db, shardID).Term
	if lowTerm >= artifactTerm {
		t.Fatalf("stored term %d is not below the artifact's %d: the test would prove nothing",
			lowTerm, artifactTerm)
	}
	if st := importTermReadState(t, db, shardID); st.Term != lowTerm || st.Vote != 1 {
		t.Fatalf("hard state before the import reads back as %+v, want term %d vote 1", st, lowTerm)
	}

	// What an earlier build left after a crash between its two writes: it
	// recorded the snapshot, with the floor marker pending, before it stored
	// the snapshot's term, so the hard state is still the replica's own.
	seedRecordedImport(t, h, db, shardID, artifact, hdr, artifactTerm)
	ss, err := db.GetSnapshot(shardID, 1)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if st := importTermReadState(t, db, shardID); st.Term != lowTerm || st.Vote != 1 {
		t.Fatalf("seeded hard state reads back as %+v, want term %d vote 1", st, lowTerm)
	}

	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("ImportSnapshot (recorded retry): %v", err)
	}
	closeHost()

	h, db, _ = openImportTermWALHost(t, cfg)
	st := importTermReadState(t, db, shardID)
	if st.Term != ss.Term {
		t.Fatalf("after the retry and a reopen the stored term is %d, want the snapshot's %d", st.Term, ss.Term)
	}
	if st.Vote != 0 {
		t.Fatalf("after the retry and a reopen the stored vote is %d, want none: it was cast in term %d", st.Vote, lowTerm)
	}
	if pending, err := readImportFloorPending(h.snapshotFsys(), ss.Filepath); err != nil || pending != nil {
		t.Fatalf("floor marker after the retry = %x, %v; want none", pending, err)
	}
}

// seedRecordedImport writes what an import that recorded its snapshot and then
// stopped before the floor advance leaves behind: the snapshot directory with
// the floor marker holding artifact's trailer, and the snapshot recorded at
// hdr.Index under term. The stored hard state is left as it was. It returns
// the snapshot directory.
func seedRecordedImport(t *testing.T, h *Host, db logdb.LogDB, shardID uint64, artifact []byte,
	hdr snapshotArtifactHeader, term uint64) string {
	t.Helper()
	membership, err := h.importRecoveredMembership(shardID, 1, hdr.Membership, importOptions{})
	if err != nil {
		t.Fatalf("importRecoveredMembership: %v", err)
	}
	_, dir, err := h.importSnapshotDir(shardID, 1, hdr.Index, importOptions{})
	if err != nil {
		t.Fatalf("importSnapshotDir: %v", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := writeImportFloorPending(h.snapshotFsys(), dir,
		artifact[len(artifact)-snapshotArtifactTrailerSize:]); err != nil {
		t.Fatalf("writeImportFloorPending: %v", err)
	}
	if err := db.SaveSnapshot(shardID, 1, logdb.Snapshot{
		Index:       hdr.Index,
		Term:        term,
		Membership:  protoMembershipToLogDB(membership),
		Filepath:    dir,
		OnDiskIndex: hdr.OnDiskIndex,
		Compression: hdr.Compression,
	}); err != nil {
		t.Fatalf("SaveSnapshot (seed): %v", err)
	}
	return dir
}

// importTermReadLog returns the replica's log range and its entries.
func importTermReadLog(t *testing.T, db logdb.LogDB, shardID uint64) (uint64, uint64, []logdb.Entry) {
	t.Helper()
	first, count, err := db.EntryRange(shardID, 1)
	if err != nil {
		t.Fatalf("EntryRange: %v", err)
	}
	if count == 0 {
		return first, count, nil
	}
	entries, _, err := db.IterateEntries(nil, 0, shardID, 1, first, first+count, math.MaxUint64)
	if err != nil {
		t.Fatalf("IterateEntries: %v", err)
	}
	return first, count, entries
}

// TestImportSnapshot_RecordedRetryCrashBeforeTheTermWrite crashes the retry of
// a recorded import at its first write, the hard state that takes the
// snapshot's term. The floor marker is what makes a later retry complete the
// import, so it must outlive every step before it: the crashed retry leaves the
// marker, the log floor and the lower stored term as they were, and the retry
// after a restart stores the snapshot's term, drops the vote and clears the
// marker. A retry that cleared the marker or moved the floor before the term
// was durable would leave a recorded snapshot newer than every stored term and
// no retry left to fix it.
func TestImportSnapshot_RecordedRetryCrashBeforeTheTermWrite(t *testing.T) {
	const shardID uint64 = 46
	artifact, artifactTerm := exportHighTermSnapshot(t, shardID)
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(artifact))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}

	cfg := testHostConfig(t)
	h, db, closeHost := openImportTermWALHost(t, cfg)
	importTermStartAlone(t, h, shardID)
	importTermStopAlone(t, h, shardID)
	lowTerm := importTermReadState(t, db, shardID).Term
	if lowTerm >= artifactTerm {
		t.Fatalf("stored term %d is not below the artifact's %d: the test would prove nothing",
			lowTerm, artifactTerm)
	}

	dir := seedRecordedImport(t, h, db, shardID, artifact, hdr, artifactTerm)
	seededMarker := artifact[len(artifact)-snapshotArtifactTrailerSize:]
	firstBefore, countBefore, _ := importTermReadLog(t, db, shardID)
	if countBefore == 0 || firstBefore > hdr.Index {
		t.Fatalf("log before the retry is (first %d, count %d) with the snapshot at %d: "+
			"the floor check would prove nothing", firstBefore, countBefore, hdr.Index)
	}

	// The term write is the retry's first log store write.
	db.arm(1)
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); !errors.Is(err, errImportTermCrash) {
		t.Fatalf("ImportSnapshot (recorded retry, crash at the term write) = %v, want the crash", err)
	}
	if pending, err := readImportFloorPending(h.snapshotFsys(), dir); err != nil || !bytes.Equal(pending, seededMarker) {
		t.Fatalf("floor marker after the crashed retry = %x, %v; want the seeded %x", pending, err, seededMarker)
	}
	if first, count, _ := importTermReadLog(t, db, shardID); first != firstBefore || count != countBefore {
		t.Fatalf("the crashed retry moved the log range from (first %d, count %d) to (first %d, count %d)",
			firstBefore, countBefore, first, count)
	}
	if st := importTermReadState(t, db, shardID); st.Term != lowTerm || st.Vote != 1 {
		t.Fatalf("hard state after the crashed retry is %+v, want term %d vote 1", st, lowTerm)
	}
	closeHost()

	// Restart from what reached the disk and retry.
	h, db, _ = openImportTermWALHost(t, cfg)
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("ImportSnapshot (retry after the restart): %v", err)
	}
	st := importTermReadState(t, db, shardID)
	if st.Term != artifactTerm {
		t.Fatalf("after the retry the stored term is %d, want the snapshot's %d", st.Term, artifactTerm)
	}
	if st.Vote != 0 {
		t.Fatalf("after the retry the stored vote is %d, want none: it was cast in term %d", st.Vote, lowTerm)
	}
	if pending, err := readImportFloorPending(h.snapshotFsys(), dir); err != nil || pending != nil {
		t.Fatalf("floor marker after the retry = %x, %v; want none", pending, err)
	}
}
