package quicraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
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

// importTermImport imports the artifact on host i, restoring it with host i's
// replica as the only member.
func importTermImport(ctx context.Context, t *testing.T, c *removeDataCluster, i int, artifact []byte) {
	t.Helper()
	id := uint64(i + 1)
	if err := c.hosts[i].ImportSnapshot(ctx, removeDataShard, bytes.NewReader(artifact),
		WithImportMembership(map[uint64]string{id: c.addrs[i]}),
		WithImportMemberIdentities(map[uint64]string{id: c.hosts[i].NodeIdentity()})); err != nil {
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

// TestImportSnapshot_RefusesAMemberListNamingOthers pins that an import whose
// new member list names more than the importing replica is refused before it
// writes anything (#1556). Each named replica would hold its own log next to
// the same snapshot, and one holding only the snapshot could be elected over
// writes the shard answered.
func TestImportSnapshot_RefusesAMemberListNamingOthers(t *testing.T) {
	artifact, _ := exportHighTermSnapshot(t, removeDataShard)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := newRemoveDataClusterWith(t, nil)
	importTermBootstrap(ctx, t, c)
	before, _, err := c.hosts[0].logdb.ReadState(removeDataShard, 1)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	identities := map[uint64]string{}
	for j, h := range c.hosts {
		identities[uint64(j+1)] = h.NodeIdentity()
	}
	err = c.hosts[0].ImportSnapshot(ctx, removeDataShard, bytes.NewReader(artifact),
		WithImportMembership(c.members()), WithImportMemberIdentities(identities))
	var refused *ImportRestartFromOneReplicaError
	if !errors.As(err, &refused) || !slices.Equal(refused.Others, []uint64{2, 3}) {
		t.Fatalf("ImportSnapshot naming three members = %v, want *ImportRestartFromOneReplicaError "+
			"naming replicas 2 and 3", err)
	}
	after, _, err := c.hosts[0].logdb.ReadState(removeDataShard, 1)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	if after != before {
		t.Fatalf("a refused import changed the stored state from %+v to %+v", before, after)
	}
	if _, err := c.hosts[0].logdb.GetSnapshot(removeDataShard, 1); !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Fatalf("a refused import recorded a snapshot (err %v)", err)
	}
}


// TestImportSnapshot_RefusesALogPastTheSnapshot pins that an import with a new
// member list is refused, before it writes anything, on a replica whose log
// reaches past the artifact (#1556): here the replica the artifact was
// exported from, which wrote more after the export. Without a new member list
// the same import is refused as out of date, as before.
func TestImportSnapshot_RefusesALogPastTheSnapshot(t *testing.T) {
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	defer func() { _ = h.Close() }()
	const shardID = uint64(1)
	members := map[uint64]string{1: "127.0.0.1:5000"}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), testShardConfig(shardID, 1)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, shardID)
	put := func(key string) {
		t.Helper()
		cmd, err := kv.EncodePut([]byte(key), []byte("v"))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		if _, err := h.SyncPropose(ctx, shardID, cmd); err != nil {
			t.Fatalf("SyncPropose(%s): %v", key, err)
		}
	}
	put("before")
	if _, err := h.SyncRequestSnapshot(ctx, shardID, SnapshotOption{}); err != nil {
		t.Fatalf("SyncRequestSnapshot: %v", err)
	}
	var buf bytes.Buffer
	if err := h.ExportSnapshot(ctx, shardID, &buf); err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	put("after-1")
	put("after-2")
	if err := h.StopShard(shardID); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	hdr, _, err := readSnapshotArtifactHeader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("readSnapshotArtifactHeader: %v", err)
	}
	before := importTermReadState(t, h.logdb, shardID)

	err = h.ImportSnapshot(ctx, shardID, bytes.NewReader(buf.Bytes()), WithImportMembership(members))
	var refused *ImportRestartFromOneReplicaError
	if !errors.As(err, &refused) {
		t.Fatalf("ImportSnapshot with a new member list = %v, want *ImportRestartFromOneReplicaError", err)
	}
	if refused.SnapshotIndex != hdr.Index || refused.LastIndex <= hdr.Index || len(refused.Others) != 0 {
		t.Fatalf("refusal = %+v, want snapshot index %d and a last index past it", refused, hdr.Index)
	}
	if after := importTermReadState(t, h.logdb, shardID); after != before {
		t.Fatalf("a refused import changed the stored state from %+v to %+v", before, after)
	}

	err = h.ImportSnapshot(ctx, shardID, bytes.NewReader(buf.Bytes()))
	var outOfDate *ImportSnapshotOutOfDateError
	if !errors.As(err, &outOfDate) {
		t.Fatalf("ImportSnapshot without a new member list = %v, want *ImportSnapshotOutOfDateError", err)
	}
}

// TestImportSnapshot_OneReplicaRestoreKeepsAnsweredWrites walks the restore
// the import permits (#1556): one exported snapshot is imported on one fresh
// host as the only member, which answers writes alone; two more hosts then
// join one at a time under new IDs and receive the snapshot by
// InstallSnapshot. The imported replica then stops, and every answered write
// must be served by the two that joined.
func TestImportSnapshot_OneReplicaRestoreKeepsAnsweredWrites(t *testing.T) {
	artifact, snapTerm := exportHighTermSnapshot(t, removeDataShard)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c := newRemoveDataClusterWith(t, nil)
	alone := map[uint64]string{1: c.addrs[0]}
	startAlone := func() {
		t.Helper()
		scfg := testShardConfig(removeDataShard, 1)
		scfg.MemberIdentities = map[uint64]string{1: c.hosts[0].NodeIdentity()}
		if err := c.hosts[0].StartShard(alone, false, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("StartShard[0]: %v", err)
		}
	}
	// The offline preparation: host 0 records the shard, then stops it.
	startAlone()
	c.leaderCtx(ctx, []int{0})
	importTermStop(t, c, 0)
	importTermImport(ctx, t, c, 0, artifact)

	startAlone()
	live := []int{0}
	keys := importTermWrite(ctx, t, c, live, 8)

	// The other replicas join one at a time and catch up by InstallSnapshot.
	for _, f := range []int{1, 2} {
		id := uint64(f + 1)
		c.changeMembership(ctx, live, fmt.Sprintf("SyncRequestAddNodeWithIdentity(%d)", id),
			func(actx context.Context, lead int) error {
				return c.hosts[lead].SyncRequestAddNodeWithIdentity(actx, removeDataShard, id,
					c.addrs[f], c.hosts[f].NodeIdentity(), 0)
			},
			func(m *Membership) bool { _, ok := m.Nodes[id]; return ok },
			nil)
		live = append(live, f)
		scfg := testShardConfig(removeDataShard, id)
		scfg.MemberIdentities = map[uint64]string{}
		for _, i := range live {
			scfg.MemberIdentities[uint64(i+1)] = c.hosts[i].NodeIdentity()
		}
		if err := c.hosts[f].StartShard(nil, true, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("StartShard(join)[%d]: %v", f, err)
		}
		for {
			snap, err := c.hosts[f].logdb.GetSnapshot(removeDataShard, id)
			if err == nil && snap.Index > 0 {
				break
			}
			c.pollTick(ctx, fmt.Sprintf("host %d receiving the snapshot", f), err)
		}
	}
	// Both joined replicas apply the configuration that names them both.
	for _, f := range live[1:] {
		c.waitMatchCtx(ctx, f, live, false)
	}

	// The imported replica stops; the two that joined hold every answer.
	importTermStop(t, c, 0)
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
