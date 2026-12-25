// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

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

// clusterRestoreStart starts host i's replica as the shard was first started:
// the initial members, their identities and the same config.
func clusterRestoreStart(t *testing.T, c *removeDataCluster, i int) {
	t.Helper()
	if err := c.hosts[i].StartShard(c.members(), false, kv.NewMemoryCreateFunc(),
		c.shardConfig(uint64(i+1))); err != nil {
		t.Fatalf("StartShard[%d]: %v", i, err)
	}
}

// clusterRestoreWrite writes n keys of the numbered set through the leader
// among live and returns them, sorted. Every one of them was answered.
func clusterRestoreWrite(ctx context.Context, t *testing.T, c *removeDataCluster, live []int, set, n int) []string {
	t.Helper()
	keys := make([]string, 0, n)
	for k := range n {
		key := fmt.Sprintf("%s%d-%03d", importTermAckedPrefix, set, k)
		cmd, err := kv.EncodePut([]byte(key), []byte("answered"))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		c.commitCtx(ctx, live, cmd)
		keys = append(keys, key)
	}
	return keys
}

// clusterRestoreRaiseTerm stops and restarts the leader until the shard's
// leader is in a term of at least importTermMinSnapshotTerm, above the term a
// freshly started replica stores.
func clusterRestoreRaiseTerm(ctx context.Context, t *testing.T, c *removeDataCluster) {
	t.Helper()
	all := []int{0, 1, 2}
	for {
		lead := c.leaderCtx(ctx, all)
		if importTermRaftState(ctx, t, c, lead).Term >= importTermMinSnapshotTerm {
			return
		}
		importTermStop(t, c, lead)
		c.leaderCtx(ctx, slices.DeleteFunc(slices.Clone(all), func(i int) bool { return i == lead }))
		clusterRestoreStart(t, c, lead)
	}
}

// clusterRestoreExport snapshots the shard on its leader and returns the
// exported artifact and its header. The artifact covers everything the leader
// had committed and names all three replicas.
func clusterRestoreExport(ctx context.Context, t *testing.T, c *removeDataCluster) ([]byte, snapshotArtifactHeader) {
	t.Helper()
	h := c.hosts[c.leaderCtx(ctx, []int{0, 1, 2})]
	boundary := runbookDrainedBoundary(t, h, removeDataShard)
	if _, err := h.SyncRequestSnapshot(ctx, removeDataShard, SnapshotOption{}); err != nil {
		t.Fatalf("SyncRequestSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := h.ExportSnapshot(ctx, removeDataShard, &buf); err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}
	if hdr.Index < boundary {
		t.Fatalf("artifact index %d does not cover the committed index %d", hdr.Index, boundary)
	}
	if hdr.Term < importTermMinSnapshotTerm {
		t.Fatalf("artifact term = %d, want at least %d: the term check would prove nothing",
			hdr.Term, importTermMinSnapshotTerm)
	}
	for id, addr := range c.members() {
		if got := hdr.Membership.Addresses[id]; got != addr {
			t.Fatalf("the artifact names replica %d at %q, want %q", id, got, addr)
		}
	}
	return buf.Bytes(), hdr
}

// clusterRestoreWiped closes every host of c and returns three hosts with
// empty stores on the same addresses and with the same node identities.
func clusterRestoreWiped(t *testing.T, c *removeDataCluster) *removeDataCluster {
	t.Helper()
	identities := make([]string, len(c.hosts))
	for i, h := range c.hosts {
		identities[i] = h.NodeIdentity()
	}
	for i, h := range c.hosts {
		if err := h.Close(); err != nil {
			t.Fatalf("Close[%d]: %v", i, err)
		}
	}
	wiped := &removeDataCluster{t: t, ca: c.ca, addrs: c.addrs}
	for i, cfg := range c.cfgs {
		cfg.WALDir = t.TempDir()
		cfg.NodeHostDir = t.TempDir()
		h, err := NewHost(cfg, WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d] (wiped): %v", i, err)
		}
		t.Cleanup(func() { _ = h.Close() })
		if got := h.NodeIdentity(); got != identities[i] {
			t.Fatalf("wiped host %d has identity %q, want %q", i, got, identities[i])
		}
		wiped.hosts = append(wiped.hosts, h)
		wiped.cfgs = append(wiped.cfgs, cfg)
	}
	return wiped
}

// clusterRestoreStoredTerm returns the term host i's log store holds for its
// replica.
func clusterRestoreStoredTerm(t *testing.T, c *removeDataCluster, i int) uint64 {
	t.Helper()
	state, _, err := c.hosts[i].logdb.ReadState(removeDataShard, uint64(i+1))
	if err != nil {
		t.Fatalf("ReadState[%d]: %v", i, err)
	}
	return state.Term
}

// TestImportSnapshot_WholeClusterRestore restores a whole wiped cluster as
// docs/compatibility/user.md describes: on each host in turn the shard is
// started as it was first started, stopped at once, and given the same
// artifact, and no replica starts before every host holds the import. Each
// import stores at least the snapshot's term. The restored shard holds every
// write the artifact covers. It then answers more writes, one replica stops,
// misses further writes and starts again, and the leader of the other two
// stops, so the restarted replica is needed for the quorum. Every answered
// write must still be there. The own state of each restored replica, of the
// restarted replica before that stop and of both remaining replicas after it is
// read as well, not only the leader's.
func TestImportSnapshot_WholeClusterRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
	defer cancel()
	all := []int{0, 1, 2}

	source := newRemoveDataClusterWith(t, nil)
	for _, i := range all {
		clusterRestoreStart(t, source, i)
	}
	clusterRestoreRaiseTerm(ctx, t, source)
	keys := clusterRestoreWrite(ctx, t, source, all, 1, 8)
	artifact, hdr := clusterRestoreExport(ctx, t, source)

	c := clusterRestoreWiped(t, source)
	for _, i := range all {
		clusterRestoreStart(t, c, i)
		importTermStop(t, c, i)
		if err := c.hosts[i].ImportSnapshot(ctx, removeDataShard, bytes.NewReader(artifact),
			WithImportDataDir("")); err != nil {
			t.Fatalf("ImportSnapshot[%d]: %v", i, err)
		}
		if term := clusterRestoreStoredTerm(t, c, i); term < hdr.Term {
			t.Fatalf("host %d stores term %d after the import, want at least the snapshot's %d",
				i, term, hdr.Term)
		}
	}
	for _, i := range all {
		clusterRestoreStart(t, c, i)
	}
	importTermRequireAnswered(ctx, t, c, all, keys, hdr.Term)
	importTermRequireReplicasHold(ctx, t, c, all, all, keys, hdr.Term)

	keys = append(keys, clusterRestoreWrite(ctx, t, c, all, 2, 8)...)

	const restarted = 2
	importTermStop(t, c, restarted)
	keys = append(keys, clusterRestoreWrite(ctx, t, c, []int{0, 1}, 3, 8)...)
	clusterRestoreStart(t, c, restarted)
	importTermRequireReplicasHold(ctx, t, c, []int{restarted}, []int{0, 1}, keys, hdr.Term)

	stopped := 0
	if c.leaderCtx(ctx, all) == 1 {
		stopped = 1
	}
	importTermStop(t, c, stopped)
	live := []int{1 - stopped, restarted}
	importTermRequireAnswered(ctx, t, c, live, keys, hdr.Term)
	importTermRequireReplicasHold(ctx, t, c, live, live, keys, hdr.Term)
	importTermRequireAnsweredTerm(t, c, live, hdr.Term)
}
