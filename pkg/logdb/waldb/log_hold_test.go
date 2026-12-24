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
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/golden"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

func openLogHoldDB(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir, WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return db
}

func closeLogHoldDB(t *testing.T, db *DB) {
	t.Helper()
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func wantLogHold(t *testing.T, db *DB, shardID, replicaID uint64, want logdb.LogHold, wantHeld bool) {
	t.Helper()
	got, held, err := db.GetLogHold(shardID, replicaID)
	if err != nil {
		t.Fatalf("GetLogHold: %v", err)
	}
	if held != wantHeld || got != want {
		t.Fatalf("GetLogHold = %+v held=%v, want %+v held=%v", got, held, want, wantHeld)
	}
}

// saveRotatingEntries writes count entries of 4 KiB from first on, enough to
// rotate the 64 KiB segments several times.
func saveRotatingEntries(t *testing.T, db *DB, shardID, replicaID, first, count uint64) {
	t.Helper()
	cmd := make([]byte, 4096)
	for i := uint64(0); i < count; i++ {
		e := []logdb.Entry{{Index: first + i, Term: 1, Cmd: cmd}}
		if err := db.SaveEntries(shardID, replicaID, e); err != nil {
			t.Fatalf("SaveEntries %d: %v", first+i, err)
		}
	}
}

func segmentOnDisk(shard *walShard, id uint64) bool {
	_, err := os.Stat(filepath.Join(shard.dir, segmentFilename(id)))
	return err == nil
}

func TestLogHoldRoundTrip(t *testing.T) {
	dir := t.TempDir()
	db := openLogHoldDB(t, dir)
	wantLogHold(t, db, 1, 1, logdb.LogHold{}, false)

	first := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseEmptyDirectory}
	if err := db.SaveLogHold(1, 1, first); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	wantLogHold(t, db, 1, 1, first, true)
	second := logdb.LogHold{Index: 42, Term: 7, Cause: logdb.LogHoldCauseCommitAboveLog}
	if err := db.SaveLogHold(1, 1, second); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	wantLogHold(t, db, 1, 1, second, true)
	closeLogHoldDB(t, db)

	db = openLogHoldDB(t, dir)
	wantLogHold(t, db, 1, 1, second, true)
	if err := db.ClearLogHold(1, 1); err != nil {
		t.Fatalf("ClearLogHold: %v", err)
	}
	wantLogHold(t, db, 1, 1, logdb.LogHold{}, false)
	closeLogHoldDB(t, db)

	db = openLogHoldDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantLogHold(t, db, 1, 1, logdb.LogHold{}, false)
}

func TestSaveLogHoldRefusesInvalidHold(t *testing.T) {
	db := openTestDB(t)
	for _, h := range []logdb.LogHold{
		{},
		{Index: 0, Term: 3, Cause: logdb.LogHoldCauseRepair},
		{Index: 5, Term: 3, Cause: 0},
		{Index: 5, Term: 3, Cause: logdb.LogHoldCauseNewReplica + 1},
	} {
		if err := db.SaveLogHold(1, 1, h); !errors.Is(err, logdb.ErrInvalidLogHold) {
			t.Fatalf("SaveLogHold(%+v) = %v, want ErrInvalidLogHold", h, err)
		}
	}
	wantLogHold(t, db, 1, 1, logdb.LogHold{}, false)
}

func TestClearLogHoldWritesNothingWithoutHold(t *testing.T) {
	db := openTestDB(t)
	if err := db.ClearLogHold(1, 1); err != nil {
		t.Fatalf("ClearLogHold: %v", err)
	}
	shard := db.getShard(1)
	shard.dataMu.RLock()
	_, pinned := shard.metaSegments[nodeKey{ShardID: 1, ReplicaID: 1}]
	shard.dataMu.RUnlock()
	if pinned {
		t.Fatal("ClearLogHold on a replica that never had a hold wrote a record")
	}
	infos, err := db.ListNodeInfo()
	if err != nil || len(infos) != 0 {
		t.Fatalf("ListNodeInfo = %v, %v; want none", infos, err)
	}
}

func logHoldRecord(shardID, replicaID, index, term, cause uint64) []byte {
	rec := make([]byte, 1+logHoldRecordSize)
	rec[0] = payloadTypeLogHold
	binary.LittleEndian.PutUint64(rec[1:], shardID)
	binary.LittleEndian.PutUint64(rec[9:], replicaID)
	binary.LittleEndian.PutUint64(rec[17:], index)
	binary.LittleEndian.PutUint64(rec[25:], term)
	binary.LittleEndian.PutUint64(rec[33:], cause)
	return rec
}

func TestReplayLogHoldRefusesMalformedRecord(t *testing.T) {
	cases := map[string][]byte{
		"short":         logHoldRecord(1, 1, 5, 1, 1)[:1+logHoldRecordSize-1],
		"long":          append(logHoldRecord(1, 1, 5, 1, 1), 0),
		"zero index":    logHoldRecord(1, 1, 0, 1, 1),
		"zero cause":    logHoldRecord(1, 1, 5, 1, 0),
		"term only":     logHoldRecord(1, 1, 0, 3, 0),
		"unknown cause": logHoldRecord(1, 1, 5, 1, 6),
		"huge cause":    logHoldRecord(1, 1, 5, 1, math.MaxUint64),
	}
	for name, rec := range cases {
		t.Run(name, func(t *testing.T) {
			s := newReplayShard()
			if _, _, err := s.replayRecord(rec, 1); !errors.Is(err, logdb.ErrInvalidLogHold) {
				t.Fatalf("replayRecord = %v, want ErrInvalidLogHold", err)
			}
		})
	}
}

func TestReplayLogHoldLastRecordCounts(t *testing.T) {
	s := newReplayShard()
	key := nodeKey{ShardID: 1, ReplicaID: 2}
	for _, rec := range [][]byte{
		logHoldRecord(1, 2, 9, 2, logdb.LogHoldCauseLostAcknowledged),
		logHoldRecord(1, 2, 0, 0, 0),
	} {
		if _, _, err := s.replayRecord(rec, 3); err != nil {
			t.Fatalf("replayRecord: %v", err)
		}
	}
	if _, held := s.holds[key]; held {
		t.Fatal("an ended record did not end the hold")
	}
	if m := s.metaSegments[key]; !m.hasHold || m.hold != 3 {
		t.Fatalf("ended record not pinned: %+v", m)
	}
	if _, _, err := s.replayRecord(logHoldRecord(1, 2, 11, 4, logdb.LogHoldCauseRepair), 4); err != nil {
		t.Fatalf("replayRecord: %v", err)
	}
	if got := s.holds[key]; got != (logdb.LogHold{Index: 11, Term: 4, Cause: logdb.LogHoldCauseRepair}) {
		t.Fatalf("hold = %+v", got)
	}
}

func TestLogHoldSurvivesRemoveEntriesTo(t *testing.T) {
	dir := t.TempDir()
	db := openLogHoldDB(t, dir)
	hold := logdb.LogHold{Index: 30, Term: 2, Cause: logdb.LogHoldCauseLostAcknowledged}
	if err := db.SaveLogHold(1, 1, hold); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	shard := db.getShard(1)
	key := nodeKey{ShardID: 1, ReplicaID: 1}
	firstSeg := shard.metaSegments[key].hold
	saveRotatingEntries(t, db, 1, 1, 1, 60)
	if shard.activeSegmentID == firstSeg {
		t.Fatal("entries did not rotate the segment")
	}
	if err := db.RemoveEntriesTo(1, 1, 60); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if seg := shard.metaSegments[key].hold; seg == firstSeg {
		t.Fatalf("hold record not rewritten past its segment %d", firstSeg)
	}
	if err := db.Compact(1, 1); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if segmentOnDisk(shard, firstSeg) {
		t.Fatalf("segment %d, freed by the rewrite, was kept", firstSeg)
	}
	wantLogHold(t, db, 1, 1, hold, true)
	closeLogHoldDB(t, db)

	db = openLogHoldDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantLogHold(t, db, 1, 1, hold, true)
}

func TestLogHoldEndedRecordKeepsOlderHoldFromReturning(t *testing.T) {
	dir := t.TempDir()
	db := openLogHoldDB(t, dir)
	// A second replica's entries keep the old hold's segment alive while the
	// first replica's log is compacted.
	saveRotatingEntries(t, db, 1, 2, 1, 2)
	hold := logdb.LogHold{Index: 30, Term: 2, Cause: logdb.LogHoldCauseRepair}
	if err := db.SaveLogHold(1, 1, hold); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	saveRotatingEntries(t, db, 1, 1, 1, 30)
	if err := db.ClearLogHold(1, 1); err != nil {
		t.Fatalf("ClearLogHold: %v", err)
	}
	saveRotatingEntries(t, db, 1, 1, 31, 30)
	if err := db.RemoveEntriesTo(1, 1, 60); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if err := db.Compact(1, 1); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	shard := db.getShard(1)
	if m := shard.metaSegments[nodeKey{ShardID: 1, ReplicaID: 1}]; !m.hasHold || !segmentOnDisk(shard, m.hold) {
		t.Fatalf("the ended record's segment is not kept: %+v", m)
	}
	closeLogHoldDB(t, db)

	db = openLogHoldDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantLogHold(t, db, 1, 1, logdb.LogHold{}, false)
}

func TestLogHoldDroppedByRemoveNodeData(t *testing.T) {
	dir := t.TempDir()
	db := openLogHoldDB(t, dir)
	if err := db.SaveLogHold(1, 1, logdb.LogHold{Index: 3, Cause: logdb.LogHoldCauseNewReplica}); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	infos, err := db.ListNodeInfo()
	if err != nil || len(infos) != 1 || infos[0].ShardID != 1 || infos[0].ReplicaID != 1 {
		t.Fatalf("ListNodeInfo with only a hold = %v, %v", infos, err)
	}
	if err := db.RemoveNodeData(1, 1); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	wantLogHold(t, db, 1, 1, logdb.LogHold{}, false)
	if err := db.SaveLogHold(1, 1, logdb.LogHold{Index: 3, Cause: logdb.LogHoldCauseNewReplica}); !errors.Is(err, logdb.ErrReplicaRetired) {
		t.Fatalf("SaveLogHold on a retired replica = %v, want ErrReplicaRetired", err)
	}
	closeLogHoldDB(t, db)

	db = openLogHoldDB(t, dir)
	defer closeLogHoldDB(t, db)
	wantLogHold(t, db, 1, 1, logdb.LogHold{}, false)
}

func TestReencryptKeepsLogHold(t *testing.T) {
	srcDir, dstDir := t.TempDir(), t.TempDir()
	src := openLogHoldDB(t, srcDir)
	hold := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseEmptyDirectory}
	if err := src.SaveLogHold(4, 2, hold); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	closeLogHoldDB(t, src)

	n, err := Reencrypt(srcDir, nil, dstDir, nil, nil,
		WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Reencrypt: %v", err)
	}
	if n != 1 {
		t.Fatalf("Reencrypt copied %d nodes, want 1", n)
	}
	dst := openLogHoldDB(t, dstDir)
	defer closeLogHoldDB(t, dst)
	wantLogHold(t, dst, 4, 2, hold, true)
}

func TestGoldenRecordLogHold(t *testing.T) {
	in := logdb.LogHold{Index: 0x0102030405060708, Term: 9, Cause: logdb.LogHoldCauseLostAcknowledged}
	write := func(db *DB) error {
		return db.SaveLogHold(goldenKey.ShardID, goldenKey.ReplicaID, in)
	}
	golden.Check(t, "record-log-hold.bin", goldenWALRecord(t, payloadTypeLogHold, write))

	got, ok := replayGolden(t, "record-log-hold.bin").holds[goldenKey]
	if !ok || got != in {
		t.Fatalf("replayed hold = %+v (present %v), want %+v", got, ok, in)
	}
}

// TestLogHold_DoesNotPinTheEpochFloor: a hold record written under an old seal
// epoch is rewritten when the log is cut, so it keeps the epoch floor down
// only until the rewrite lands and its old segment is reclaimed.
func TestLogHold_DoesNotPinTheEpochFloor(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024), WithBarrier(newTestBarrier(t)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer closeLogHoldDB(t, db)
	hold := logdb.LogHold{Index: 30, Term: 2, Cause: logdb.LogHoldCauseLostAcknowledged}
	if err := db.SaveLogHold(1, 1, hold); err != nil {
		t.Fatalf("SaveLogHold: %v", err)
	}
	shard := db.getShard(1)
	firstEpoch, _ := shardEpochState(shard)
	if firstEpoch == 0 {
		t.Fatal("the hold record carries no epoch; the test needs an encrypted record")
	}
	rotateBarrierTo(t, db, firstEpoch+1)
	saveRotatingEntries(t, db, 1, 1, 1, 60)
	if err := db.RemoveEntriesTo(1, 1, 60); err != nil {
		t.Fatalf("RemoveEntriesTo: %v", err)
	}
	if err := db.Compact(1, 1); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if floor, _ := shardEpochState(shard); floor <= firstEpoch {
		t.Fatalf("epoch floor = %d after the hold was rewritten and its segment reclaimed, want above %d",
			floor, firstEpoch)
	}
	wantLogHold(t, db, 1, 1, hold, true)
}

// TestLogHold_TornWriteKeepsPrevious: a hold write cut by a power loss before
// it is durable leaves the previous hold, never a half record or none.
func TestLogHold_TornWriteKeepsPrevious(t *testing.T) {
	const root = "/mnt/torn-hold"
	dir := filepath.Join(root, "wal")
	cfs := newCrashFS(root)
	open := func() *DB {
		t.Helper()
		db, err := Open(dir, WithFS(cfs), WithBlockSize(1024), WithMaxFileSize(64*1024))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		return db
	}
	db := open()
	first := logdb.LogHold{Index: 12, Term: 3, Cause: logdb.LogHoldCauseCommitAboveLog}
	if err := db.SaveLogHold(1, 1, first); err != nil {
		t.Fatalf("SaveLogHold(first): %v", err)
	}
	// The second record is written but the power goes before its fsync, and
	// none of its unsynced pages reach the medium.
	cfs.setWriteback(512, func(string, int) bool { return false })
	cfs.setHook(func(op crashOp, path string) {
		if op == crashOpSync && filepath.Ext(path) == ".log" {
			cfs.setHook(nil)
			cfs.Crash()
		}
	})
	second := logdb.LogHold{Index: math.MaxUint64, Cause: logdb.LogHoldCauseRepair}
	if err := db.SaveLogHold(1, 1, second); err == nil {
		t.Fatal("SaveLogHold acknowledged a write that never reached the medium")
	}
	cfs.setWriteback(0, nil)

	db = open()
	defer closeLogHoldDB(t, db)
	wantLogHold(t, db, 1, 1, first, true)
}

// TestReplay_RegressingHistoryOpens: replay does not check hard-state
// successors, so a log whose saved states go back (an old build, a cut, a
// repair) always opens. The guard then compares with what was recovered.
func TestReplay_RegressingHistoryOpens(t *testing.T) {
	dir := t.TempDir()
	db := openLogHoldDB(t, dir)
	high := logdb.State{Term: 9, Vote: 2, Commit: 4}
	if err := db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, State: high}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	low := logdb.State{Term: 5, Vote: 1, Commit: 2}
	writeRawStateRecord(t, db, 1, 1, low)
	closeLogHoldDB(t, db)

	db = openLogHoldDB(t, dir)
	defer closeLogHoldDB(t, db)
	got, _, err := db.ReadState(1, 1)
	if err != nil {
		t.Fatalf("ReadState: %v", err)
	}
	// Replay merges: the highest term and its vote, the last record's commit.
	if want := (logdb.State{Term: 9, Vote: 2, Commit: low.Commit}); got != want {
		t.Fatalf("recovered state = %+v, want the merged %+v", got, want)
	}
	next := logdb.State{Term: 10, Vote: 0, Commit: 2}
	if err := db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, State: next}}); err != nil {
		t.Fatalf("SaveState above the recovered state: %v", err)
	}
}
