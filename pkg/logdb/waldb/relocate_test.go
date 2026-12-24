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

package waldb

import (
	"encoding/binary"
	"errors"
	"os"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

const (
	relocShard   = uint64(1)
	relocReplica = uint64(1)
)

var relocKey = nodeKey{ShardID: relocShard, ReplicaID: relocReplica}

func openRelocateDB(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func reopenRelocateDB(t *testing.T, db *DB, dir string) *DB {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return openRelocateDB(t, dir)
}

// seedRelocate writes the golden bootstrap and snapshot records.
func seedRelocate(t *testing.T, db *DB) {
	t.Helper()
	if err := db.SaveBootstrap(relocShard, relocReplica, goldenWALBootstrap()); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if err := db.SaveSnapshot(relocShard, relocReplica, goldenWALSnapshot()); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
}

// relocated reports the recorded DataDir and snapshot Filepath.
func relocated(t *testing.T, db *DB) (string, string) {
	t.Helper()
	bs, ok, err := db.GetBootstrap(relocShard, relocReplica)
	if err != nil || !ok {
		t.Fatalf("GetBootstrap = ok %v, err %v", ok, err)
	}
	ss, err := db.GetSnapshot(relocShard, relocReplica)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	return bs.DataDir, ss.Filepath
}

func wantRelocated(t *testing.T, db *DB, dir, path string) {
	t.Helper()
	if gotDir, gotPath := relocated(t, db); gotDir != dir || gotPath != path {
		t.Fatalf("recorded (DataDir, Filepath) = (%q, %q), want (%q, %q)", gotDir, gotPath, dir, path)
	}
}

// TestGolden_RelocateRecord pins the relocation record (payload type 0x10)
// and checks that replay changes the two fields of the records before it.
func TestGolden_RelocateRecord(t *testing.T) {
	write := func(db *DB) error {
		seedRelocate(t, db)
		return db.RelocateNode(relocShard, relocReplica, "/srv/moved/1", "/srv/moved/1/snapshot-0000000000000028")
	}
	golden.Check(t, "record-relocate.bin", goldenWALRecord(t, payloadTypeRelocate, write))

	s := newReplayShard()
	for _, name := range []string{"record-bootstrap.bin", "record-snapshot.bin", "record-relocate.bin"} {
		if skipped, reason, err := s.replayRecord(golden.Load(t, name), 1); err != nil || skipped != 0 {
			t.Fatalf("replayRecord %s = skipped %d (%s), %v", name, skipped, reason, err)
		}
	}
	if got := s.bootstraps[goldenKey].DataDir; got != "/srv/moved/1" {
		t.Fatalf("replayed DataDir = %q, want /srv/moved/1", got)
	}
	if got := s.snapshots[goldenKey].Filepath; got != "/srv/moved/1/snapshot-0000000000000028" {
		t.Fatalf("replayed Filepath = %q", got)
	}
	if got := s.bootstraps[goldenKey].Addresses[1]; got != "a:1" {
		t.Fatalf("replayed addresses changed: %v", s.bootstraps[goldenKey].Addresses)
	}
	if got := s.snapshots[goldenKey].Index; got != goldenWALSnapshot().Index {
		t.Fatalf("replayed snapshot index = %d", got)
	}
	if keys := s.unresolvedRelocations(); len(keys) != 0 {
		t.Fatalf("unresolved relocations after a full replay: %v", keys)
	}
}

// TestRelocateNode_TornWriteKeepsOldDirectory tears the block holding the
// relocation record: the next open names the old directory and path, never
// one of each.
func TestRelocateNode_TornWriteKeepsOldDirectory(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	seedRelocate(t, db)
	oldDir, oldPath := relocated(t, db)

	shard := db.getShard(relocShard)
	shard.mu.Lock()
	seg := shard.activeSegmentID
	off := shard.activeSegment.fileOffset + int64(shard.activeSegment.blockOffset)
	shardDir := shard.dir
	shard.mu.Unlock()

	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap"); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, "/new", "/new/snap")
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	tearBlockFrom(t, segmentPathIn(shardDir, seg), off, 1024)
	db = openRelocateDB(t, dir)
	defer func() { _ = db.Close() }()
	wantRelocated(t, db, oldDir, oldPath)
}

func segmentPathIn(shardDir string, segID uint64) string {
	return shardDir + string(os.PathSeparator) + segmentFilename(segID)
}

// TestRelocateNode_LaterRecordsWin: a bootstrap or snapshot record written
// after the relocation replaces the field it carries, as at any write.
func TestRelocateNode_LaterRecordsWin(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() { _ = db.Close() }()
	seedRelocate(t, db)
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap-40"); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	later := goldenWALSnapshot()
	later.Index, later.Filepath = 50, "/new/snap-50"
	if err := db.SaveSnapshot(relocShard, relocReplica, later); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, "/new", "/new/snap-50")

	bs := goldenWALBootstrap()
	bs.DataDir = "/later"
	if err := db.SaveBootstrap(relocShard, relocReplica, bs); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, "/later", "/new/snap-50")
}

// TestRelocateNode_SurvivesCompaction: the relocation record is alone in its
// segment, so only its pin keeps garbage collection from taking it. The pin
// is released once a later bootstrap and snapshot record replace it.
func TestRelocateNode_SurvivesCompaction(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() { _ = db.Close() }()
	seedRelocate(t, db)
	rotateShard(t, db, relocShard)
	relocSeg := db.getShard(relocShard).activeSegmentID
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap-40"); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	rotateShard(t, db, relocShard)
	if err := db.Compact(relocShard, relocReplica); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err := os.Stat(segmentPath(db, relocShard, relocSeg)); err != nil {
		t.Fatalf("relocation segment after Compact: %v", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, "/new", "/new/snap-40")

	// A later snapshot alone does not release it: the bootstrap's DataDir
	// still comes from the relocation record.
	later := goldenWALSnapshot()
	later.Index, later.Filepath = 50, "/new/snap-50"
	if err := db.SaveSnapshot(relocShard, relocReplica, later); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if !relocatePinned(db) {
		t.Fatal("relocation pin released by a later snapshot alone")
	}
	bs := goldenWALBootstrap()
	bs.DataDir = "/new"
	if err := db.SaveBootstrap(relocShard, relocReplica, bs); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if relocatePinned(db) {
		t.Fatal("relocation pin kept after a later bootstrap and snapshot")
	}
	rotateShard(t, db, relocShard)
	if err := db.Compact(relocShard, relocReplica); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err := os.Stat(segmentPath(db, relocShard, relocSeg)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released relocation segment after Compact: stat err %v, want not exist", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, "/new", "/new/snap-50")
}

func relocatePinned(db *DB) bool {
	shard := db.getShard(relocShard)
	shard.dataMu.RLock()
	defer shard.dataMu.RUnlock()
	return shard.metaSegments[relocKey].relocate
}

// TestRelocateNode_LaterBootstrapAloneSurvivesCompaction: the bootstrap and
// snapshot records sit in their own segments before the relocation record.
// A later bootstrap (a restart) releases the old bootstrap segment, which
// compaction deletes while the relocation and snapshot segments stay pinned.
// Replay then meets the relocation record without the bootstrap it changed:
// the later bootstrap replaces it, so Open must succeed with the relocated
// snapshot path.
func TestRelocateNode_LaterBootstrapAloneSurvivesCompaction(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	bootSeg := db.getShard(relocShard).activeSegmentID
	if err := db.SaveBootstrap(relocShard, relocReplica, goldenWALBootstrap()); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	rotateShard(t, db, relocShard)
	if err := db.SaveSnapshot(relocShard, relocReplica, goldenWALSnapshot()); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	rotateShard(t, db, relocShard)
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap-40"); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	rotateShard(t, db, relocShard)
	bs := goldenWALBootstrap()
	bs.DataDir = "/new"
	if err := db.SaveBootstrap(relocShard, relocReplica, bs); err != nil {
		t.Fatalf("SaveBootstrap (restart): %v", err)
	}
	rotateShard(t, db, relocShard)
	if err := db.Compact(relocShard, relocReplica); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err := os.Stat(segmentPath(db, relocShard, bootSeg)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("original bootstrap segment after Compact: stat err %v, want not exist", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open after the original bootstrap was compacted: %v", err)
	}
	wantRelocated(t, db, "/new", "/new/snap-40")
}

// TestRelocateNode_LaterSnapshotAloneSurvivesCompaction: the mirror case. A
// later snapshot releases the snapshot the relocation changed, compaction
// deletes it while the bootstrap and relocation segments stay pinned, and
// Open must succeed with the relocated DataDir and the later snapshot.
func TestRelocateNode_LaterSnapshotAloneSurvivesCompaction(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	if err := db.SaveBootstrap(relocShard, relocReplica, goldenWALBootstrap()); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	rotateShard(t, db, relocShard)
	snapSeg := db.getShard(relocShard).activeSegmentID
	if err := db.SaveSnapshot(relocShard, relocReplica, goldenWALSnapshot()); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	rotateShard(t, db, relocShard)
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap-40"); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	rotateShard(t, db, relocShard)
	later := goldenWALSnapshot()
	later.Index, later.Filepath = 50, "/new/snap-50"
	if err := db.SaveSnapshot(relocShard, relocReplica, later); err != nil {
		t.Fatalf("SaveSnapshot (later): %v", err)
	}
	rotateShard(t, db, relocShard)
	if err := db.Compact(relocShard, relocReplica); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err := os.Stat(segmentPath(db, relocShard, snapSeg)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("original snapshot segment after Compact: stat err %v, want not exist", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	db, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open after the original snapshot was compacted: %v", err)
	}
	wantRelocated(t, db, "/new", "/new/snap-50")
}

// TestRelocateNode_LegacyNodeWithoutBootstrap: a node that joined before
// joins were recorded has a snapshot record and no bootstrap record. Its
// snapshot path relocates alone: no bootstrap record is created, the record
// does not await one, and a reopen accepts the log with the new path.
func TestRelocateNode_LegacyNodeWithoutBootstrap(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()
	if err := db.SaveSnapshot(relocShard, relocReplica, goldenWALSnapshot()); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap-40"); err != nil {
		t.Fatalf("RelocateNode without bootstrap: %v", err)
	}
	check := func(when string) {
		t.Helper()
		if _, ok, err := db.GetBootstrap(relocShard, relocReplica); err != nil || ok {
			t.Fatalf("%s: GetBootstrap = ok %v, err %v; want no bootstrap record", when, ok, err)
		}
		ss, err := db.GetSnapshot(relocShard, relocReplica)
		if err != nil || ss.Filepath != "/new/snap-40" {
			t.Fatalf("%s: GetSnapshot = %q, %v; want /new/snap-40", when, ss.Filepath, err)
		}
	}
	check("after RelocateNode")
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var err error
	db, err = Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open after a legacy relocation: %v", err)
	}
	check("after reopen")

	// Only the snapshot path was changed, so a later snapshot alone
	// releases the pin.
	later := goldenWALSnapshot()
	later.Index, later.Filepath = 50, "/new/snap-50"
	if err := db.SaveSnapshot(relocShard, relocReplica, later); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if relocatePinned(db) {
		t.Fatal("legacy relocation pin kept after a later snapshot")
	}
}

// TestRelocateNode_EmptyDirectoryChangesThePath: DataDir "" stays "" and is
// written as such; only the snapshot path changes.
func TestRelocateNode_EmptyDirectoryChangesThePath(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() { _ = db.Close() }()
	bs := goldenWALBootstrap()
	bs.DataDir = ""
	if err := db.SaveBootstrap(relocShard, relocReplica, bs); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if err := db.SaveSnapshot(relocShard, relocReplica, goldenWALSnapshot()); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := db.RelocateNode(relocShard, relocReplica, "", "/moved-host/snap-40"); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, "", "/moved-host/snap-40")
}

// TestRelocateNode_RefusalsWriteNothing: a refused relocation leaves no
// record, so a reopen still names the old values.
func TestRelocateNode_RefusalsWriteNothing(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() { _ = db.Close() }()
	if err := db.RelocateNode(relocShard, relocReplica, "/new", ""); !errors.Is(err, logdb.ErrNoBootstrap) {
		t.Fatalf("RelocateNode without bootstrap = %v, want ErrNoBootstrap", err)
	}
	seedRelocate(t, db)
	oldDir, oldPath := relocated(t, db)
	var re *RelocateError
	if err := db.RelocateNode(relocShard, relocReplica, "/new", ""); !errors.Is(err, logdb.ErrRelocateSnapshotPath) || !errors.As(err, &re) || re.ShardID != relocShard {
		t.Fatalf("RelocateNode without a path = %v, want a RelocateError for ErrRelocateSnapshotPath", err)
	}
	long := string(make([]byte, maxRelocatePathLen+1))
	if err := db.RelocateNode(relocShard, relocReplica, long, "/new/snap"); !errors.Is(err, ErrMembershipTooLarge) {
		t.Fatalf("RelocateNode with an oversized directory = %v, want ErrMembershipTooLarge", err)
	}
	if err := db.RelocateNode(relocShard, relocReplica, "/new", long); !errors.Is(err, ErrMembershipTooLarge) {
		t.Fatalf("RelocateNode with an oversized path = %v, want ErrMembershipTooLarge", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, oldDir, oldPath)
	if got := countRecords(t, dir, payloadTypeRelocate); got != 0 {
		t.Fatalf("%d relocation records after refusals, want 0", got)
	}
}

// countRecords counts the records of one payload type in WAL shard 1.
func countRecords(t *testing.T, walDir string, payloadType byte) int {
	t.Helper()
	shardDir := walDir + string(os.PathSeparator) + shardDirName(1)
	entries, err := os.ReadDir(shardDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	n := 0
	for _, e := range entries {
		f, err := defaultFS().Open(shardDir + string(os.PathSeparator) + e.Name())
		if err != nil {
			continue
		}
		seg := &segment{f: f, dir: shardDir, blockSize: 1024, blockBuf: make([]byte, 1024)}
		recs, _, _ := seg.ReadAll()
		_ = f.Close()
		for _, rec := range recs {
			if len(rec) > 0 && rec[0] == payloadType {
				n++
			}
		}
	}
	return n
}

// TestRelocateNode_UnresolvedRecordRefusesOpen: a relocation record whose
// bootstrap record is gone, with no later bootstrap to replace it, leaves
// the directory unknown, and Open refuses the log.
func TestRelocateNode_UnresolvedRecordRefusesOpen(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	bs := goldenWALBootstrap()
	if err := db.SaveBootstrap(relocShard, relocReplica, bs); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	bootSeg := db.getShard(relocShard).activeSegmentID
	rotateShard(t, db, relocShard)
	if err := db.RelocateNode(relocShard, relocReplica, "/new", ""); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	rotateShard(t, db, relocShard)
	bootPath := segmentPath(db, relocShard, bootSeg)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.Remove(bootPath); err != nil {
		t.Fatalf("remove bootstrap segment: %v", err)
	}
	_, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024))
	var re *RelocateError
	if !errors.Is(err, ErrRelocateRecordUnresolved) || !errors.As(err, &re) || re.ReplicaID != relocReplica {
		t.Fatalf("Open with an unresolved relocation = %v, want ErrRelocateRecordUnresolved naming the replica", err)
	}
}

// TestRelocateNode_RemovedReplicaOpens: RemoveNodeData retires the replica,
// so a relocation record left without its bootstrap does not stop the open.
func TestRelocateNode_RemovedReplicaOpens(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	seedRelocate(t, db)
	rotateShard(t, db, relocShard)
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap"); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	if err := db.RemoveNodeData(relocShard, relocReplica); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap"); !errors.Is(err, logdb.ErrReplicaRetired) {
		t.Fatalf("RelocateNode of a removed replica = %v, want ErrReplicaRetired", err)
	}
	db = reopenRelocateDB(t, db, dir)
	defer func() { _ = db.Close() }()
	if _, ok, err := db.GetBootstrap(relocShard, relocReplica); err != nil || ok {
		t.Fatalf("GetBootstrap of a removed replica = ok %v, err %v", ok, err)
	}
}

// TestReplayRelocate_ResolvedByLaterRecords: replay marks a relocation it
// cannot apply, and a later bootstrap and snapshot record clear the mark.
func TestReplayRelocate_ResolvedByLaterRecords(t *testing.T) {
	s := newReplayShard()
	rec := relocatePayload(relocShard, relocReplica, 40, true, "/new", "/new/snap")
	if err := s.replayRelocate(rec, 2); err != nil {
		t.Fatalf("replayRelocate: %v", err)
	}
	if keys := s.unresolvedRelocations(); len(keys) != 1 || keys[0] != relocKey {
		t.Fatalf("unresolved = %v, want [%v]", keys, relocKey)
	}
	if _, ok := s.bootstraps[relocKey]; ok {
		t.Fatal("an unresolved relocation created a bootstrap record")
	}
	s.bootstraps[relocKey] = goldenWALBootstrap()
	s.setBootstrapSegment(relocKey, 3)
	if keys := s.unresolvedRelocations(); len(keys) != 1 {
		t.Fatalf("unresolved after a later bootstrap alone = %v, want still marked", keys)
	}
	s.setSnapshotSegment(relocKey, 3)
	if keys := s.unresolvedRelocations(); len(keys) != 0 {
		t.Fatalf("unresolved after later bootstrap and snapshot = %v, want none", keys)
	}

	// A snapshot at another index is not the one the record was written
	// for: only the DataDir applies, and the record stays marked until a
	// later snapshot record replaces the one it changed.
	s = newReplayShard()
	s.bootstraps[relocKey] = goldenWALBootstrap()
	snap := goldenWALSnapshot()
	snap.Index = 30
	s.snapshots[relocKey] = snap
	if err := s.replayRelocate(rec, 2); err != nil {
		t.Fatalf("replayRelocate: %v", err)
	}
	if s.snapshots[relocKey].Filepath != snap.Filepath {
		t.Fatal("a relocation for snapshot 40 changed the records of snapshot 30")
	}
	if got := s.bootstraps[relocKey].DataDir; got != "/new" {
		t.Fatalf("DataDir = %q, want the relocated /new", got)
	}
	if keys := s.unresolvedRelocations(); len(keys) != 1 {
		t.Fatalf("unresolved = %v, want the mismatched record marked", keys)
	}
	s.setBootstrapSegment(relocKey, 3)
	if keys := s.unresolvedRelocations(); len(keys) != 1 {
		t.Fatalf("unresolved after a later bootstrap alone = %v, want the snapshot half still marked", keys)
	}
	s.setSnapshotSegment(relocKey, 3)
	if keys := s.unresolvedRelocations(); len(keys) != 0 {
		t.Fatalf("unresolved after a later snapshot = %v, want none", keys)
	}

	// A record naming a snapshot, written for a node without a bootstrap
	// record (a legacy node): the snapshot half applies and nothing is
	// marked; no bootstrap record is created.
	s = newReplayShard()
	snap.Index = 40
	s.snapshots[relocKey] = snap
	if err := s.replayRelocate(relocatePayload(relocShard, relocReplica, 40, false, "/new", "/new/snap"), 2); err != nil {
		t.Fatalf("replayRelocate: %v", err)
	}
	if got := s.snapshots[relocKey].Filepath; got != "/new/snap" {
		t.Fatalf("Filepath = %q, want the relocated /new/snap", got)
	}
	if _, ok := s.bootstraps[relocKey]; ok {
		t.Fatal("replay created a bootstrap record")
	}
	if keys := s.unresolvedRelocations(); len(keys) != 0 {
		t.Fatalf("unresolved for a record naming a snapshot without a bootstrap = %v, want none", keys)
	}

	// A record naming no snapshot is written only for a node with a
	// bootstrap record: without one it is marked until a later bootstrap.
	s = newReplayShard()
	if err := s.replayRelocate(relocatePayload(relocShard, relocReplica, 0, true, "/new", ""), 2); err != nil {
		t.Fatalf("replayRelocate: %v", err)
	}
	if keys := s.unresolvedRelocations(); len(keys) != 1 {
		t.Fatalf("unresolved without a bootstrap = %v, want marked", keys)
	}
	s.bootstraps[relocKey] = goldenWALBootstrap()
	s.setBootstrapSegment(relocKey, 3)
	if keys := s.unresolvedRelocations(); len(keys) != 0 {
		t.Fatalf("unresolved after a later bootstrap = %v, want none", keys)
	}
}

func relocatePayload(shardID, replicaID, snapIndex uint64, hadBoot bool, dataDir, path string) []byte {
	b := make([]byte, 0, relocateRecordBaseSize+len(dataDir)+len(path))
	b = binary.LittleEndian.AppendUint64(b, shardID)
	b = binary.LittleEndian.AppendUint64(b, replicaID)
	b = binary.LittleEndian.AppendUint64(b, snapIndex)
	var flags byte
	if hadBoot {
		flags = relocateFlagBootstrap
	}
	b = append(b, flags)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(dataDir)))
	b = append(b, dataDir...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(path)))
	return append(b, path...)
}

// TestReplayRelocate_MissingBootstrapOutlivesLaterSnapshot: a record written
// for a node with a bootstrap record whose bootstrap segment is lost stays
// unresolved through a later snapshot record, with or without a snapshot of
// its own, and only a later bootstrap record resolves it.
func TestReplayRelocate_MissingBootstrapOutlivesLaterSnapshot(t *testing.T) {
	for name, snapIndex := range map[string]uint64{"no snapshot": 0, "snapshot": 40} {
		s := newReplayShard()
		path := ""
		if snapIndex != 0 {
			path = "/new/snap"
			snap := goldenWALSnapshot()
			snap.Index = snapIndex
			s.snapshots[relocKey] = snap
		}
		if err := s.replayRelocate(relocatePayload(relocShard, relocReplica, snapIndex, true, "/new", path), 2); err != nil {
			t.Fatalf("%s: replayRelocate: %v", name, err)
		}
		if keys := s.unresolvedRelocations(); len(keys) != 1 {
			t.Fatalf("%s: unresolved with the bootstrap lost = %v, want marked", name, keys)
		}
		s.setSnapshotSegment(relocKey, 3)
		if keys := s.unresolvedRelocations(); len(keys) != 1 {
			t.Fatalf("%s: unresolved after a later snapshot alone = %v, want still marked", name, keys)
		}
		if m := s.metaSegments[relocKey]; !m.relocate || m.relocateSeg != 2 {
			t.Fatalf("%s: relocation pin after a later snapshot = %+v, want segment 2 still pinned", name, m)
		}
		s.bootstraps[relocKey] = goldenWALBootstrap()
		s.setBootstrapSegment(relocKey, 4)
		if keys := s.unresolvedRelocations(); len(keys) != 0 {
			t.Fatalf("%s: unresolved after a later bootstrap = %v, want none", name, keys)
		}
		if m := s.metaSegments[relocKey]; m.relocate {
			t.Fatalf("%s: relocation pin after both later records = %+v, want released", name, m)
		}
	}
}

// TestReplayRelocate_MalformedIsFatal: every malformed shape is refused.
func TestReplayRelocate_MalformedIsFatal(t *testing.T) {
	good := relocatePayload(relocShard, relocReplica, 40, true, "/new", "/new/snap")
	oversized := relocatePayload(relocShard, relocReplica, 40, true, "/new", "/new/snap")
	binary.LittleEndian.PutUint32(oversized[25:], maxRelocatePathLen+1)
	unknownFlag := relocatePayload(relocShard, relocReplica, 40, true, "/new", "/new/snap")
	unknownFlag[24] |= 0x80
	cases := map[string][]byte{
		"short":                 good[:relocateRecordBaseSize-1],
		"cut path":              good[:len(good)-1],
		"trailing byte":         append(append([]byte{}, good...), 0),
		"path without snapshot": relocatePayload(relocShard, relocReplica, 0, true, "/new", "/new/snap"),
		"neither record":        relocatePayload(relocShard, relocReplica, 0, false, "/new", ""),
		"unknown flag":          unknownFlag,
		"oversized length":      oversized,
	}
	for name, rec := range cases {
		s := newReplayShard()
		s.bootstraps[relocKey] = goldenWALBootstrap()
		if err := s.replayRelocate(rec, 1); !errors.Is(err, ErrTruncatedRelocateRecord) {
			t.Fatalf("%s: replayRelocate = %v, want ErrTruncatedRelocateRecord", name, err)
		}
	}
	s := newReplayShard()
	if _, _, err := s.replayRecord(append([]byte{payloadTypeRelocate}, good[:5]...), 1); !errors.Is(err, ErrTruncatedRelocateRecord) {
		t.Fatalf("replayRecord of a short relocation = %v, want ErrTruncatedRelocateRecord", err)
	}
}
