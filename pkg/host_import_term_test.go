package quicraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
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
	// floor makes the import's log floor advance (RemoveEntriesTo) the
	// first write that does not happen, whatever its count.
	floor bool
}

// arm makes the crashAt-th import write (1-based) the first one that does not
// happen.
func (d *importCrashLogDB) arm(crashAt int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.armed, d.crashAt, d.writes, d.crashed, d.floor = true, crashAt, 0, false, false
}

// armFloor makes the import's log floor advance the first write that does
// not happen: the process stops after the import's earlier writes and before
// the floor moves, so the floor-pending marker stays behind.
func (d *importCrashLogDB) armFloor() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.armed, d.crashAt, d.writes, d.crashed, d.floor = true, 0, 0, false, true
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

func (d *importCrashLogDB) RemoveEntriesTo(shardID, replicaID, index uint64) error {
	d.mu.Lock()
	if d.armed && (d.floor || d.crashed) {
		d.crashed = true
		d.mu.Unlock()
		return errImportTermCrash
	}
	d.mu.Unlock()
	return d.LogDB.RemoveEntriesTo(shardID, replicaID, index)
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

	membership, err := h.importRecoveredMembership(shardID, 1, hdr.Membership, nil)
	if err != nil {
		t.Fatalf("importRecoveredMembership: %v", err)
	}
	_, dir, err := h.importSnapshotDir(shardID, 1, hdr.Index, nil)
	if err != nil {
		t.Fatalf("importSnapshotDir: %v", err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := writeImportFloorPending(h.snapshotFsys(), dir, bad[len(bad)-snapshotArtifactTrailerSize:]); err != nil {
		t.Fatalf("writeImportFloorPending: %v", err)
	}
	if err := db.SaveSnapshot(shardID, 1, logdb.Snapshot{
		Index:       hdr.Index,
		Term:        proto.MaxTerm - 1,
		Membership:  protoMembershipToLogDB(membership),
		Filepath:    dir,
		OnDiskIndex: hdr.OnDiskIndex,
		Compression: hdr.Compression,
	}); err != nil {
		t.Fatalf("SaveSnapshot (seed): %v", err)
	}

	before := importTermReadState(t, db, shardID)
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(bad)); !errors.Is(err, proto.ErrTermOutOfRange) {
		t.Fatalf("ImportSnapshot (recorded retry) = %v, want %v", err, proto.ErrTermOutOfRange)
	}
	if after := importTermReadState(t, db, shardID); after != before {
		t.Fatalf("the refused retry changed the stored hard state from %+v to %+v", before, after)
	}
}

// TestImportSnapshot_RecordedRetryStoresTheSnapshotTerm seeds what an import
// made before the hard state took the snapshot's term leaves behind: the
// snapshot recorded, its floor advance pending, and a stored term below the
// snapshot's with a vote cast in it. The retry completes the import, and after
// the WAL is reopened the stored term is the snapshot's and the vote is gone.
// The floor is left pending by an interrupted import, and the retry itself is
// interrupted before the floor advance: the WAL as that crash left it, read
// without a clean close, already holds the raised term and no vote.
func TestImportSnapshot_RecordedRetryStoresTheSnapshotTerm(t *testing.T) {
	const shardID uint64 = 44
	artifact, artifactTerm := exportHighTermSnapshot(t, shardID)

	cfg := testHostConfig(t)
	h, db, closeHost := openImportTermWALHost(t, cfg)
	importTermStartAlone(t, h, shardID)
	importTermStopAlone(t, h, shardID)
	lowTerm := importTermReadState(t, db, shardID).Term
	if lowTerm >= artifactTerm {
		t.Fatalf("stored term %d is not below the artifact's %d: the test would prove nothing",
			lowTerm, artifactTerm)
	}

	// A genuinely pending floor: the import records its snapshot and the
	// process stops before the floor advance, so the marker is the one the
	// import itself wrote and the floor has not moved.
	db.armFloor()
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); !errors.Is(err, errImportTermCrash) {
		t.Fatalf("ImportSnapshot with a crash at the floor advance = %v, want the crash", err)
	}
	db.arm(0)
	ss, err := db.GetSnapshot(shardID, 1)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if pending, err := readImportFloorPending(h.snapshotFsys(), ss.Filepath); err != nil || pending == nil {
		t.Fatalf("floor marker after the interrupted import = %x, %v; want it pending", pending, err)
	}
	// Put back the hard state an earlier build left: it recorded the snapshot
	// without raising the term, and a vote was cast in the old term.
	seeded := importTermReadState(t, db, shardID)
	seeded.Term, seeded.Vote = lowTerm, 1
	if err := db.SaveState([]logdb.Update{{ShardID: shardID, ReplicaID: 1, State: seeded}}); err != nil {
		t.Fatalf("SaveState (seed): %v", err)
	}
	if st := importTermReadState(t, db, shardID); st.Term != lowTerm || st.Vote != 1 {
		t.Fatalf("seeded hard state reads back as %+v, want term %d vote 1", st, lowTerm)
	}

	// The recorded retry is interrupted too, at its floor advance. What is on
	// disk at that moment, with no flush or sync from a clean close, must
	// already hold the raised term and no vote: were the term written after
	// the floor or the marker removal, a crash here would leave the old term,
	// and the next retry would be refused as out of date.
	db.armFloor()
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); !errors.Is(err, errImportTermCrash) {
		t.Fatalf("ImportSnapshot (recorded retry) with a crash at the floor advance = %v, want the crash", err)
	}
	crashed := filepath.Join(t.TempDir(), "wal")
	if err := os.CopyFS(crashed, os.DirFS(cfg.WALDir)); err != nil {
		t.Fatalf("copy the WAL as the crash left it: %v", err)
	}
	if pending, err := readImportFloorPending(h.snapshotFsys(), ss.Filepath); err != nil || pending == nil {
		t.Fatalf("floor marker after the interrupted retry = %x, %v; want it still pending", pending, err)
	}
	wal, err := waldb.Open(crashed)
	if err != nil {
		t.Fatalf("waldb.Open (as the crash left it): %v", err)
	}
	st := importTermReadState(t, wal, shardID)
	if err := wal.Close(); err != nil {
		t.Fatalf("Close (as the crash left it): %v", err)
	}
	if st.Term != ss.Term {
		t.Fatalf("after a crash before the floor advance the stored term is %d, want the snapshot's %d",
			st.Term, ss.Term)
	}
	if st.Vote != 0 {
		t.Fatalf("after a crash before the floor advance the stored vote is %d, want none: "+
			"it was cast in term %d", st.Vote, lowTerm)
	}
	closeHost()

	// The next retry completes the floor and clears the marker.
	h, db, closeHost = openImportTermWALHost(t, cfg)
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("ImportSnapshot (retry after the crash): %v", err)
	}
	if pending, err := readImportFloorPending(h.snapshotFsys(), ss.Filepath); err != nil || pending != nil {
		t.Fatalf("floor marker after the completed retry = %x, %v; want none", pending, err)
	}
	if st := importTermReadState(t, db, shardID); st.Term != ss.Term || st.Vote != 0 {
		t.Fatalf("after the completed retry the hard state is %+v, want term %d and no vote", st, ss.Term)
	}
	closeHost()
}
