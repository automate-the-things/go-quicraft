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
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"testing"
)

// TestRepair_MissingSegmentRefused verifies that a repair naming a segment
// that is not on disk is refused with the cause, and changes nothing: the
// segments above the gap must not be deleted.
func TestRepair_MissingSegmentRefused(t *testing.T) {
	const (
		shardID    = uint64(1)
		shardIndex = int(shardID % DefaultShardCount)
		missing    = uint64(1)
	)
	ctx := context.Background()
	dir := t.TempDir()
	opts := []Option{WithBlockSize(1024), WithMaxFileSize(64 * 1024)}

	db, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := range uint64(3) {
		if i > 0 {
			rotateShard(t, db, shardID)
		}
		if err := db.SaveEntries(shardID, 1, makeEntries(i+1, 1, 1)); err != nil {
			t.Fatalf("SaveEntries in segment %d: %v", i, err)
		}
	}
	missingPath := segmentPath(db, shardID, missing)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := os.Remove(missingPath); err != nil {
		t.Fatalf("remove the middle segment: %v", err)
	}
	// Repair reports fs.ErrNotExist for a wrong directory too, so the segment
	// above must be in the one the target names.
	if _, err := os.Stat(walSegmentPath(dir, shardIndex, missing+1)); err != nil {
		t.Fatalf("fixture: no segment above the missing one: %v", err)
	}

	before := snapshotWALDir(ctx, t, defaultFS(), dir)
	res, err := Repair(dir, RepairTarget{
		ShardIndex: shardIndex,
		SegmentID:  missing,
	}, opts...)
	var recErr *RecoveryError
	if !errors.As(err, &recErr) {
		t.Fatalf("Repair of a missing segment = %v, want a *RecoveryError", err)
	}
	if recErr.SegmentID != missing {
		t.Errorf("RecoveryError names segment %d, want %d", recErr.SegmentID, missing)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Repair error = %v, want fs.ErrNotExist in chain", err)
	}
	if res.RecordsKept != 0 || res.BytesDiscarded != 0 || len(res.SegmentsDeleted) != 0 {
		t.Errorf("refused Repair reported work: %+v", res)
	}
	assertSameWALDir(ctx, t, before, snapshotWALDir(ctx, t, defaultFS(), dir))
}

// TestRepair_ReportsExactCounts verifies the numbers an operator records after
// a repair: the records below the cut, and the bytes the file lost.
func TestRepair_ReportsExactCounts(t *testing.T) {
	const (
		blockSize = 1024
		total     = 20
		recSize   = 200
		damaged   = 2 // ordinal of the damaged record, so also the count below it
	)
	dir := t.TempDir()
	shardDir := walShardDirByIndex(dir, 0)
	if err := os.MkdirAll(shardDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	path := writeSegmentRecords(t, shardDir, 0, blockSize, total, recSize)

	// Record i is filled with byte i+1, so its place in the file is found
	// without asking the scan under test.
	image, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	payload := bytes.Index(image, bytes.Repeat([]byte{damaged + 1}, recSize))
	if payload < 0 {
		t.Fatalf("fixture: record %d is not in one piece in the segment", damaged)
	}
	// The clean end is where the damaged record starts. This assumes the record
	// is one whole chunk, its payload right behind its only header.
	cleanEnd := int64(payload - recordHeaderSize)
	flipByteAt(t, path, int64(payload+recSize/2))

	res, err := Repair(dir, RepairTarget{TruncateAt: cleanEnd},
		WithBlockSize(blockSize), WithMaxFileSize(1024*1024))
	if err != nil {
		t.Fatalf("Repair at %d: %v", cleanEnd, err)
	}
	if res.RecordsKept != damaged {
		t.Errorf("RecordsKept = %d, want %d", res.RecordsKept, damaged)
	}
	if want := int64(len(image)) - cleanEnd; res.BytesDiscarded != want {
		t.Errorf("BytesDiscarded = %d, want %d (size %d, clean end %d)",
			res.BytesDiscarded, want, len(image), cleanEnd)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if fi.Size() != cleanEnd {
		t.Errorf("segment size after Repair = %d, want %d", fi.Size(), cleanEnd)
	}
}
