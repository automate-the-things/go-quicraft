package quicraft

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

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

// importTermStart starts the shard on host i of the restored cluster.
func importTermStart(t *testing.T, c *removeDataCluster, i int) {
	t.Helper()
	if err := c.hosts[i].StartShard(c.members(), false, kv.NewMemoryCreateFunc(),
		c.shardConfig(uint64(i+1))); err != nil {
		t.Fatalf("StartShard[%d]: %v", i, err)
	}
}

// importTermStop stops the shard on host i of the restored cluster.
func importTermStop(t *testing.T, c *removeDataCluster, i int) {
	t.Helper()
	if err := c.hosts[i].StopShard(removeDataShard); err != nil {
		t.Fatalf("StopShard[%d]: %v", i, err)
	}
}

// importTermBootstrap is the offline preparation of a restore onto fresh
// hosts: the shard is started on all three hosts so each records it, then
// stopped so the snapshot can be imported.
func importTermBootstrap(ctx context.Context, t *testing.T, c *removeDataCluster) {
	t.Helper()
	for i := range c.hosts {
		importTermStart(t, c, i)
	}
	c.leaderCtx(ctx, []int{0, 1, 2})
	for i := range c.hosts {
		importTermStop(t, c, i)
	}
}

// importTermImport imports the artifact on host i, restoring it into the
// three-host membership of c.
func importTermImport(ctx context.Context, t *testing.T, c *removeDataCluster, i int, artifact []byte) {
	t.Helper()
	identities := map[uint64]string{}
	for j, h := range c.hosts {
		identities[uint64(j+1)] = h.NodeIdentity()
	}
	if err := c.hosts[i].ImportSnapshot(ctx, removeDataShard, bytes.NewReader(artifact),
		WithImportMembership(c.members()), WithImportMemberIdentities(identities)); err != nil {
		t.Fatalf("ImportSnapshot[%d]: %v", i, err)
	}
}

// importTermWrite writes n keys through the leader among live and returns
// them. A key is returned only once the shard answered its write.
func importTermWrite(ctx context.Context, t *testing.T, c *removeDataCluster, live []int, n int) []string {
	t.Helper()
	keys := make([]string, 0, n)
	for k := range n {
		key := fmt.Sprintf("%s%03d", importTermAckedPrefix, k)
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
				break
			}
			c.pollTick(ctx, "the write of "+key, err)
		}
		keys = append(keys, key)
	}
	return keys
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

// TestImportSnapshot_ImportedReplicasKeepAnsweredWrites restores one exported
// snapshot onto three fresh hosts. Two of them start and answer writes; the
// leader then stops, and the third, which holds only the imported snapshot,
// starts. Every answered write must survive: an import stores the term of its
// snapshot, so the entries written after the restore carry a higher term than
// the snapshot and the snapshot-only replica cannot be preferred over them.
func TestImportSnapshot_ImportedReplicasKeepAnsweredWrites(t *testing.T) {
	artifact, snapTerm := exportHighTermSnapshot(t, removeDataShard)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := newRemoveDataClusterWith(t, nil)
	importTermBootstrap(ctx, t, c)
	for i := range c.hosts {
		importTermImport(ctx, t, c, i, artifact)
	}

	importTermStart(t, c, 0)
	importTermStart(t, c, 1)
	keys := importTermWrite(ctx, t, c, []int{0, 1}, 8)

	leader := c.leaderCtx(ctx, []int{0, 1})
	survivor := 1 - leader
	importTermStop(t, c, leader)
	importTermStart(t, c, 2)

	importTermRequireAnswered(ctx, t, c, []int{survivor, 2}, keys, snapTerm)
}

// TestImportSnapshot_InstallSnapshotFollowerKeepsAnsweredWrites restores one
// exported snapshot onto two of three fresh hosts. The leader is an imported
// replica; the follower started without an import and received the snapshot by
// InstallSnapshot, then the writes. The leader then stops, and the other
// imported replica, which holds only the snapshot, starts. Every answered write
// must survive on the follower that received the snapshot by InstallSnapshot.
func TestImportSnapshot_InstallSnapshotFollowerKeepsAnsweredWrites(t *testing.T) {
	artifact, snapTerm := exportHighTermSnapshot(t, removeDataShard)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := newRemoveDataClusterWith(t, nil)
	importTermBootstrap(ctx, t, c)
	importTermImport(ctx, t, c, 0, artifact)
	importTermImport(ctx, t, c, 2, artifact)

	importTermStart(t, c, 0)
	importTermStart(t, c, 1)
	keys := importTermWrite(ctx, t, c, []int{0, 1}, 8)
	if leader := c.leaderCtx(ctx, []int{0, 1}); leader != 0 {
		t.Fatalf("leader is host %d, want the imported host 0: host 1 holds none of "+
			"the snapshot's log and cannot win an election against it", leader)
	}
	if snap, err := c.hosts[1].logdb.GetSnapshot(removeDataShard, 2); err != nil || snap.Index == 0 {
		t.Fatalf("host 1 holds no snapshot (index %d, err %v): it was not caught up by "+
			"InstallSnapshot", snap.Index, err)
	}

	importTermStop(t, c, 0)
	importTermStart(t, c, 2)

	importTermRequireAnswered(ctx, t, c, []int{1, 2}, keys, snapTerm)
}
