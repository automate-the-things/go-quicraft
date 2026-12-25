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
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// repairCompactedShard is the shard the TestRepairCompacted_* tests run.
const repairCompactedShard uint64 = 77

// repairCompactedSM is the in-memory key-value store, counting every state
// machine the host creates and every entry it applies.
type repairCompactedSM struct {
	*kv.MemoryStore
	calls *atomic.Int64
}

// Update counts the entries and applies them.
func (s *repairCompactedSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	s.calls.Add(int64(len(entries)))
	return s.MemoryStore.Update(ctx, entries, results)
}

// repairCompactedCreate returns a CreateFunc whose state machines count into
// calls: one for the creation and one for each applied entry.
func repairCompactedCreate(calls *atomic.Int64) sm.CreateFunc {
	return sm.NewCreateFunc(func(_, _ uint64) sm.StateMachine {
		calls.Add(1)
		return &repairCompactedSM{MemoryStore: kv.NewMemoryStore(), calls: calls}
	})
}

// repairCompactedStart starts the shard alone on h.
func repairCompactedStart(h *Host, calls *atomic.Int64) error {
	members := map[uint64]string{1: "127.0.0.1:5000"}
	return h.StartShard(members, false, repairCompactedCreate(calls), testShardConfig(repairCompactedShard, 1))
}

// repairCompactedRun opens a host on cfg's WAL, starts the shard and waits
// for it to lead.
func repairCompactedRun(t *testing.T, cfgDirHost func() (*Host, *importCrashLogDB, func())) (*Host, *importCrashLogDB, func()) {
	t.Helper()
	h, db, closeHost := cfgDirHost()
	var calls atomic.Int64
	if err := repairCompactedStart(h, &calls); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, repairCompactedShard)
	return h, db, closeHost
}

// repairCompactedKey names the k-th written key.
func repairCompactedKey(k int) string {
	return fmt.Sprintf("key-%03d", k)
}

// repairCompactedWrite writes the keys [from, to).
func repairCompactedWrite(t *testing.T, h *Host, from, to int) {
	t.Helper()
	for k := from; k < to; k++ {
		cmd, err := kv.EncodePut([]byte(repairCompactedKey(k)), []byte("v"))
		if err != nil {
			t.Fatalf("EncodePut: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_, err = h.SyncPropose(ctx, repairCompactedShard, cmd)
		cancel()
		if err != nil {
			t.Fatalf("SyncPropose of %s: %v", repairCompactedKey(k), err)
		}
	}
}

// repairCompactedSnapshot takes a snapshot that compacts the whole log it
// covers, and checks that the floor reached the snapshot index.
func repairCompactedSnapshot(t *testing.T, h *Host, db logdb.LogDB) uint64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	idx, err := h.SyncRequestSnapshot(ctx, repairCompactedShard, SnapshotOption{
		OverrideCompactionOverhead: true,
		CompactionOverhead:         0,
	})
	if err != nil {
		t.Fatalf("SyncRequestSnapshot: %v", err)
	}
	if _, _, err := db.IterateEntries(nil, 0, repairCompactedShard, 1, idx, idx+1, math.MaxUint64); !errors.Is(err, logdb.ErrCompacted) {
		t.Fatalf("read at the snapshot index %d after the snapshot = %v, want ErrCompacted: "+
			"the log was not compacted and the test would prove nothing", idx, err)
	}
	return idx
}

// repairCompactedKeys reads every key the shard's state machine holds.
func repairCompactedKeys(t *testing.T, h *Host) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		got, err := h.SyncRead(ctx, repairCompactedShard, kv.ListQuery{Prefix: "key-"})
		if err == nil {
			keys, ok := got.([]string)
			if !ok {
				t.Fatalf("SyncRead returned %T, want []string", got)
			}
			return keys
		}
		if ctx.Err() != nil {
			t.Fatalf("SyncRead: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// requireRepairCompactedKeys fails unless the shard holds exactly the keys
// [0, n).
func requireRepairCompactedKeys(t *testing.T, h *Host, n int) {
	t.Helper()
	want := make([]string, 0, n)
	for k := range n {
		want = append(want, repairCompactedKey(k))
	}
	if got := repairCompactedKeys(t, h); !slices.Equal(got, want) {
		t.Fatalf("state machine holds %d keys %v, want %d keys %v", len(got), got, n, want)
	}
}

// repairCompactedMark returns the newest WAL segment under dir and the end
// of the data written to it. Segments are preallocated, so the end is the
// byte after the last non-zero one, not the file size.
func repairCompactedMark(t *testing.T, dir string) (string, int64) {
	t.Helper()
	var path string
	var newest time.Time
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(p, ".log") {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if path == "" || info.ModTime().After(newest) {
			path, newest = p, info.ModTime()
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	if path == "" {
		t.Fatalf("no WAL segment under %s", dir)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	end := len(data)
	for end > 0 && data[end-1] == 0 {
		end--
	}
	if end == 0 {
		t.Fatalf("segment %s holds no data", path)
	}
	return path, int64(end)
}

// repairCompactedDamage corrupts the segment at path from off, so every
// record written there after the mark is lost, and runs the operator's
// repair the open asks for.
func repairCompactedDamage(t *testing.T, dir, path string, off int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	buf := make([]byte, 16)
	if _, err := f.ReadAt(buf, off); err != nil {
		_ = f.Close()
		t.Fatalf("read %s at %d: %v", path, off, err)
	}
	for i := range buf {
		buf[i] ^= 0xFF
	}
	if _, err := f.WriteAt(buf, off); err != nil {
		_ = f.Close()
		t.Fatalf("write %s at %d: %v", path, off, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}

	wal, err := waldb.Open(dir)
	if err == nil {
		_ = wal.Close()
		t.Fatal("the WAL opened over the damage: the test would prove nothing")
	}
	var corrupt *waldb.SegmentCorruptionError
	if !errors.As(err, &corrupt) {
		t.Fatalf("open of the damaged WAL = %v, want a *waldb.SegmentCorruptionError", err)
	}
	if _, err := waldb.Repair(dir, waldb.RepairTarget{
		ShardIndex: corrupt.ShardIndex,
		SegmentID:  corrupt.SegmentID,
		TruncateAt: corrupt.CleanEnd,
	}); err != nil {
		t.Fatalf("Repair: %v", err)
	}
}

// requireRepairCompactedRefused starts the shard and fails unless the start
// is refused as a log gap with no state machine created.
func requireRepairCompactedRefused(t *testing.T, h *Host) {
	t.Helper()
	var calls atomic.Int64
	err := repairCompactedStart(h, &calls)
	var initErr *HostInitError
	if !errors.As(err, &initErr) || !errors.Is(err, logdb.ErrLogGapDetected) {
		t.Fatalf("StartShard = %v, want a *HostInitError wrapping logdb.ErrLogGapDetected", err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("the refused start created or applied to a state machine %d times, want 0", n)
	}
}

// TestRepairCompacted_DamageBelowTheSnapshotRecordRefusesTheStart cuts the
// WAL below the snapshot record while the durable floor file keeps the floor
// the snapshot set: the log is compacted and nothing covers it. The start
// fails, applies nothing, and fails the same way again.
func TestRepairCompacted_DamageBelowTheSnapshotRecordRefusesTheStart(t *testing.T) {
	cfg := testHostConfig(t)
	open := func() (*Host, *importCrashLogDB, func()) { return openImportTermWALHost(t, cfg) }

	h, _, closeHost := repairCompactedRun(t, open)
	repairCompactedWrite(t, h, 0, 20)
	closeHost()

	// The cut keeps the hard state the writes of this run made durable, so
	// the replica is a restart and not a first start: without the check it
	// would start on an empty state machine.
	h, db, closeHost := repairCompactedRun(t, open)
	repairCompactedWrite(t, h, 20, 30)
	seg, mark := repairCompactedMark(t, cfg.WALDir)
	repairCompactedSnapshot(t, h, db)
	closeHost()

	repairCompactedDamage(t, cfg.WALDir, seg, mark)

	h, db, _ = open()
	if ss, err := db.GetSnapshot(repairCompactedShard, 1); !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Fatalf("GetSnapshot after the repair = %+v, %v, want ErrNoSnapshot: the "+
			"snapshot record survived and the test would prove nothing", ss, err)
	}
	requireRepairCompactedRefused(t, h)
	requireRepairCompactedRefused(t, h)
}

// repairCompactedExport exports the shard's latest snapshot.
func repairCompactedExport(t *testing.T, h *Host) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var buf bytes.Buffer
	if err := h.ExportSnapshot(ctx, repairCompactedShard, &buf); err != nil {
		t.Fatalf("ExportSnapshot: %v", err)
	}
	return buf.Bytes()
}

// repairCompactedRemoveSnapshotsAbove removes every snapshot directory under
// root whose index is above keep, and fails unless it removed one.
func repairCompactedRemoveSnapshotsAbove(t *testing.T, root string, keep uint64) {
	t.Helper()
	var doomed []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			return nil
		}
		if idx, ok := repairCompactedSnapshotIndex(d.Name()); !ok || idx <= keep {
			return nil
		}
		doomed = append(doomed, p)
		return filepath.SkipDir
	})
	if err != nil {
		t.Fatalf("walk %s: %v", root, err)
	}
	if len(doomed) == 0 {
		t.Fatalf("no snapshot directory above index %d under %s", keep, root)
	}
	for _, p := range doomed {
		if err := os.RemoveAll(p); err != nil {
			t.Fatalf("remove %s: %v", p, err)
		}
	}
}

// repairCompactedSnapshotIndex parses the index from a snapshot directory
// name, reporting false for any other name.
func repairCompactedSnapshotIndex(name string) (uint64, bool) {
	var idx uint64
	_, err := fmt.Sscanf(name, "snapshot-%d", &idx)
	return idx, err == nil
}

// repairCompactedOlderRecord writes, saves snapshot S1, writes, takes the
// mark, saves snapshot S2, and cuts the WAL from the mark: the S2 record is
// lost, the S1 record survives and the durable floor stays at S2. With mid,
// a snapshot between the mark and S2 is saved and exported too, and returned
// as aMid: its index is above the S1 record and below the floor. It returns
// S1 and the export of S2, and checks the state the cut left: the S1 record and an
// empty entry range.
func repairCompactedOlderRecord(t *testing.T, cfg config.HostConfig, mid bool) (s1 uint64, aMid, a2 []byte) {
	t.Helper()
	open := func() (*Host, *importCrashLogDB, func()) { return openImportTermWALHost(t, cfg) }

	h, _, closeHost := repairCompactedRun(t, open)
	repairCompactedWrite(t, h, 0, 20)
	closeHost()

	h, db, closeHost := repairCompactedRun(t, open)
	s1 = repairCompactedSnapshot(t, h, db)
	repairCompactedWrite(t, h, 20, 25)
	seg, mark := repairCompactedMark(t, cfg.WALDir)
	if mid {
		sMid := repairCompactedSnapshot(t, h, db)
		aMid = repairCompactedExport(t, h)
		if sMid <= s1 {
			t.Fatalf("the middle snapshot at %d is not above S1 at %d: the test would prove nothing", sMid, s1)
		}
	}
	repairCompactedWrite(t, h, 25, 30)
	s2 := repairCompactedSnapshot(t, h, db)
	a2 = repairCompactedExport(t, h)
	closeHost()
	if s2 <= s1 {
		t.Fatalf("snapshot S2 at %d is not above S1 at %d: the test would prove nothing", s2, s1)
	}

	repairCompactedDamage(t, cfg.WALDir, seg, mark)

	wal, err := waldb.Open(cfg.WALDir)
	if err != nil {
		t.Fatalf("waldb.Open after the repair: %v", err)
	}
	defer func() { _ = wal.Close() }()
	ss, err := wal.GetSnapshot(repairCompactedShard, 1)
	if err != nil || ss.Index != s1 {
		t.Fatalf("GetSnapshot after the repair = %+v, %v, want the S1 record at %d", ss, err, s1)
	}
	if first, n, err := wal.EntryRange(repairCompactedShard, 1); err != nil || n != 0 {
		t.Fatalf("EntryRange after the repair = (%d, %d, %v), want an empty range", first, n, err)
	}
	return s1, aMid, a2
}

// TestRepairCompacted_DamageAboveAnOlderSnapshotRecordRefusesTheStart cuts
// the WAL between two snapshots: the older record survives, below the floor
// the newer one set, so the entries between the two are gone and nothing
// covers them. The start fails, applies nothing, and fails the same way
// again.
func TestRepairCompacted_DamageAboveAnOlderSnapshotRecordRefusesTheStart(t *testing.T) {
	cfg := testHostConfig(t)
	repairCompactedOlderRecord(t, cfg, false)

	h, _, _ := openImportTermWALHost(t, cfg)
	requireRepairCompactedRefused(t, h)
	requireRepairCompactedRefused(t, h)
}

// TestRepairCompacted_RecordBelowTheFloorRefusesTheStart stores a snapshot
// record with a nonzero index below the durable compaction floor and no
// entry: the start is refused before any state machine is created.
func TestRepairCompacted_RecordBelowTheFloorRefusesTheStart(t *testing.T) {
	cfg := testHostConfig(t)
	wal, err := waldb.Open(cfg.WALDir)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	if err := wal.SaveSnapshot(repairCompactedShard, 1, logdb.Snapshot{Index: 10, Term: 1}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := wal.RemoveEntriesTo(repairCompactedShard, 1, 25); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if first, n, err := wal.EntryRange(repairCompactedShard, 1); err != nil || n != 0 {
		t.Fatalf("EntryRange = (%d, %d, %v), want an empty range", first, n, err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	h, _, _ := openImportTermWALHost(t, cfg)
	requireRepairCompactedRefused(t, h)
}

// TestRepairCompacted_ImportAtOrAboveTheFloorStarts restores a refused
// replica from an exported snapshot. An import below the index the log is
// compacted to is accepted, but leaves the floor above the record, so the
// next start is refused again; an import at or above that index starts the
// shard with every key the snapshot holds.
func TestRepairCompacted_ImportAtOrAboveTheFloorStarts(t *testing.T) {
	cfg := testHostConfig(t)
	s1, aMid, a2 := repairCompactedOlderRecord(t, cfg, true)

	h, _, _ := openImportTermWALHost(t, cfg)
	requireRepairCompactedRefused(t, h)
	// The snapshot directories the lost records named are still on disk,
	// and an import refuses to overwrite a directory it did not create.
	repairCompactedRemoveSnapshotsAbove(t, cfg.NodeHostDir, s1)

	if err := h.ImportSnapshot(context.Background(), repairCompactedShard, bytes.NewReader(aMid)); err != nil {
		t.Fatalf("ImportSnapshot of the snapshot below the floor: %v", err)
	}
	requireRepairCompactedRefused(t, h)

	if err := h.ImportSnapshot(context.Background(), repairCompactedShard, bytes.NewReader(a2)); err != nil {
		t.Fatalf("ImportSnapshot of the snapshot at the floor: %v", err)
	}
	var calls atomic.Int64
	if err := repairCompactedStart(h, &calls); err != nil {
		t.Fatalf("StartShard after the import at the floor: %v", err)
	}
	waitForLeader(t, h, repairCompactedShard)
	requireRepairCompactedKeys(t, h, 30)
}

// TestRepairCompacted_DamageAboveTheSnapshotRecordStarts cuts the WAL above
// the snapshot record: the record covers the floor, and the shard starts with
// every entry written below the cut.
func TestRepairCompacted_DamageAboveTheSnapshotRecordStarts(t *testing.T) {
	cfg := testHostConfig(t)
	open := func() (*Host, *importCrashLogDB, func()) { return openImportTermWALHost(t, cfg) }

	h, db, closeHost := repairCompactedRun(t, open)
	repairCompactedWrite(t, h, 0, 20)
	idx := repairCompactedSnapshot(t, h, db)
	repairCompactedWrite(t, h, 20, 30)
	seg, mark := repairCompactedMark(t, cfg.WALDir)
	repairCompactedWrite(t, h, 30, 40)
	closeHost()

	repairCompactedDamage(t, cfg.WALDir, seg, mark)

	h, db, _ = open()
	ss, err := db.GetSnapshot(repairCompactedShard, 1)
	if err != nil || ss.Index != idx {
		t.Fatalf("GetSnapshot after the repair = %+v, %v, want the record at %d", ss, err, idx)
	}
	first, _, err := db.EntryRange(repairCompactedShard, 1)
	if err != nil || first != idx+1 {
		t.Fatalf("EntryRange after the repair = first %d, %v, want the log to start at %d", first, err, idx+1)
	}
	var calls atomic.Int64
	if err := repairCompactedStart(h, &calls); err != nil {
		t.Fatalf("StartShard after the repair: %v", err)
	}
	waitForLeader(t, h, repairCompactedShard)
	requireRepairCompactedKeys(t, h, 30)
}

// TestRepairCompacted_UndamagedCompactedShardStarts restarts a shard whose
// log is compacted to its snapshot.
func TestRepairCompacted_UndamagedCompactedShardStarts(t *testing.T) {
	cfg := testHostConfig(t)
	open := func() (*Host, *importCrashLogDB, func()) { return openImportTermWALHost(t, cfg) }

	h, db, closeHost := repairCompactedRun(t, open)
	repairCompactedWrite(t, h, 0, 20)
	repairCompactedSnapshot(t, h, db)
	repairCompactedWrite(t, h, 20, 30)
	closeHost()

	h, _, _ = repairCompactedRun(t, open)
	requireRepairCompactedKeys(t, h, 30)
}

// TestRepairCompacted_ReencryptedFloorOnlyShardRefusesTheStart copies a WAL
// whose replica is known only by its compaction floor: no entry, state or
// snapshot record survives, so the floor is all that tells the log was
// compacted. The copy keeps the floor, and the start on it is refused.
func TestRepairCompacted_ReencryptedFloorOnlyShardRefusesTheStart(t *testing.T) {
	cfg := testHostConfig(t)
	srcDir := filepath.Join(t.TempDir(), "src")

	src, err := waldb.Open(srcDir)
	if err != nil {
		t.Fatalf("waldb.Open of the source: %v", err)
	}
	if err := src.RemoveEntriesTo(repairCompactedShard, 1, 25); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("close of the source: %v", err)
	}
	if err := os.RemoveAll(cfg.WALDir); err != nil {
		t.Fatalf("clear the WAL directory: %v", err)
	}
	if _, err := waldb.Reencrypt(srcDir, nil, cfg.WALDir, nil, nil); err != nil {
		t.Fatalf("Reencrypt: %v", err)
	}

	h, _, _ := openImportTermWALHost(t, cfg)
	requireRepairCompactedRefused(t, h)
	requireRepairCompactedRefused(t, h)
}
