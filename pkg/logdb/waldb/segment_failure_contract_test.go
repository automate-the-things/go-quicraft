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
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// preallocFailFS hands out files whose PreAllocate fails while fail is set.
type preallocFailFS struct {
	FS
	fail bool
}

func (f *preallocFailFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil || !f.fail {
		return file, err
	}
	return &preallocFailFile{File: file}, nil
}

type preallocFailFile struct {
	File
}

func (f *preallocFailFile) PreAllocate(int64) error {
	return errors.New("injected preallocation failure")
}

// closeCountingFile counts the Close calls that reach the file.
type closeCountingFile struct {
	File
	closes int
}

func (f *closeCountingFile) Close() error {
	f.closes++
	return f.File.Close()
}

// TestRepair_MissingSegmentRefused pins that a repair naming a segment whose
// file is gone is refused and leaves the segments around it alone.
func TestRepair_MissingSegmentRefused(t *testing.T) {
	const (
		blockSize = 1024
		shardID   = uint64(1)
	)
	dir := t.TempDir()
	db, err := Open(dir, WithBlockSize(blockSize), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := range uint64(3) {
		if i > 0 {
			rotateShard(t, db, shardID)
		}
		if err := db.SaveEntries(shardID, 1, makeEntries(1+i, 1, 1)); err != nil {
			t.Fatalf("SaveEntries %d: %v", i, err)
		}
	}
	shardIdx := int(db.getShard(shardID).shardIdx)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Stat(walSegmentPath(dir, shardIdx, 2)); err != nil {
		t.Fatalf("fixture: no segment above the one removed: %v", err)
	}
	if err := os.Remove(walSegmentPath(dir, shardIdx, 1)); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	before := snapshotWALDir(t.Context(), t, defaultFS(), dir)
	res, err := Repair(dir, RepairTarget{ShardIndex: shardIdx, SegmentID: 1},
		WithBlockSize(blockSize), WithMaxFileSize(64*1024))
	var recovery *RecoveryError
	if !errors.As(err, &recovery) || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Repair = %v, want a *RecoveryError matching fs.ErrNotExist", err)
	}
	if recovery.SegmentID != 1 {
		t.Fatalf("RecoveryError names segment %d, want 1", recovery.SegmentID)
	}
	if res.RecordsKept != 0 || res.BytesDiscarded != 0 || len(res.SegmentsDeleted) != 0 {
		t.Fatalf("refused Repair reports work done: %+v", res)
	}
	assertSameWALDir(t.Context(), t, before, snapshotWALDir(t.Context(), t, defaultFS(), dir))
}

// TestDiscardPending_IOFailures pins what each I/O failure of a rollback does:
// the segment reports it and keeps its position, and the DB refuses the next
// write.
func TestDiscardPending_IOFailures(t *testing.T) {
	injected := errors.New("injected discard failure")
	for _, tc := range []struct {
		name string
		want error
		wrap func(File) File
	}{
		{"truncate", errInjectedTruncate, func(f File) File { return &truncateFailFile{File: f} }},
		{"sync", injected, func(f File) File { return &failingSyncFile{File: f, syncErr: injected} }},
		{"read", injected, func(f File) File { return &shortReadErrFile{File: f, err: injected} }},
	} {
		t.Run(tc.name+"/segment", func(t *testing.T) {
			seg, _, err := createSegment(defaultFS(), t.TempDir(), 3, 1024, 64*1024)
			if err != nil {
				t.Fatalf("createSegment: %v", err)
			}
			defer func() { _ = seg.f.Close() }()
			if _, err := seg.Write(make([]byte, 100)); err != nil {
				t.Fatalf("Write: %v", err)
			}
			if err := seg.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			cleanFile, cleanBlock, cleanCount := seg.fileOffset, seg.blockOffset, seg.RecordCount()
			// Longer than a block, so both offsets move past the checkpoint.
			if _, err := seg.Write(make([]byte, 1500)); err != nil {
				t.Fatalf("Write (batch): %v", err)
			}
			fileOffset, blockOffset, count := seg.fileOffset, seg.blockOffset, seg.RecordCount()
			if fileOffset == cleanFile || blockOffset == cleanBlock || count == cleanCount {
				t.Fatal("fixture: the batch did not move every position the discard rewinds")
			}

			seg.f = tc.wrap(seg.f)
			err = seg.DiscardPending(cleanFile, cleanBlock, cleanCount)
			var discard *SegmentDiscardError
			if !errors.As(err, &discard) || !errors.Is(err, tc.want) {
				t.Fatalf("DiscardPending = %v, want a *SegmentDiscardError wrapping %v", err, tc.want)
			}
			if discard.SegmentID != 3 {
				t.Fatalf("SegmentDiscardError names segment %d, want 3", discard.SegmentID)
			}
			if seg.fileOffset != fileOffset || seg.blockOffset != blockOffset || seg.RecordCount() != count {
				t.Fatalf("position after the failed discard = (%d, %d, %d), want (%d, %d, %d)",
					seg.fileOffset, seg.blockOffset, seg.RecordCount(), fileOffset, blockOffset, count)
			}
		})

		t.Run(tc.name+"/db", func(t *testing.T) {
			db, err := Open(t.TempDir(), WithBlockSize(1024), WithMaxFileSize(64*1024))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer db.Close()
			const shardID = uint64(1)
			if err := db.SaveEntries(shardID, 1, makeEntries(1, 1, 1)); err != nil {
				t.Fatalf("SaveEntries: %v", err)
			}

			// The batch's second block write fails, and so does its rollback.
			writeErr := errors.New("injected write failure")
			shard := db.getShard(shardID)
			shard.mu.Lock()
			shard.activeSegment.f = &failingWriteAtFile{
				File: tc.wrap(shard.activeSegment.f), writeErr: writeErr, failAfter: 1,
			}
			shard.mu.Unlock()
			err = db.SaveState([]logdb.Update{{
				ShardID: shardID, ReplicaID: 1,
				Entries: []logdb.Entry{{Index: 2, Term: 1, Cmd: make([]byte, 4000)}},
			}})
			if !errors.Is(err, writeErr) || !errors.Is(err, tc.want) || !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("SaveState = %v, want the write failure, the discard failure and ErrDBPoisoned", err)
			}
			if err := db.SaveEntries(shardID, 1, makeEntries(2, 1, 1)); !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("SaveEntries after the failed rollback = %v, want ErrDBPoisoned", err)
			}
		})
	}
}

// TestCreateSegment_PreallocFailureIsReported pins that a failed
// preallocation is reported beside a usable segment, and that the DB answers
// it with one disk usage check.
func TestCreateSegment_PreallocFailureIsReported(t *testing.T) {
	t.Run("segment", func(t *testing.T) {
		dir := t.TempDir()
		seg, preallocFailed, err := createSegment(&preallocFailFS{FS: defaultFS(), fail: true}, dir, 1, 1024, 64*1024)
		if err != nil {
			t.Fatalf("createSegment: %v", err)
		}
		if !preallocFailed {
			t.Error("preallocFailed = false after PreAllocate failed")
		}
		if _, err := seg.Write([]byte("payload")); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := seg.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := seg.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		got := reopenReadOnly(t, dir, 1, 1024)
		if len(got) != 1 || string(got[0]) != "payload" {
			t.Fatalf("records read back = %q, want the one written", got)
		}
	})

	t.Run("db", func(t *testing.T) {
		usage := &scriptedUsage{used: 50}
		ffs := &preallocFailFS{FS: defaultFS()}
		db, err := Open(t.TempDir(), WithFS(ffs), WithBlockSize(1024), WithMaxFileSize(64*1024),
			WithDiskMonitorOpts(100, WithDiskUsageFunc(usage.query)))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer db.Close()

		const shardID = uint64(1)
		for _, step := range []struct {
			fail bool
			want int
		}{{false, 0}, {true, 1}} {
			ffs.fail = step.fail
			before := usage.queries
			rotateShard(t, db, shardID)
			if got := usage.queries - before; got != step.want {
				t.Fatalf("rotation with preallocation failing = %v made %d disk checks, want %d",
					step.fail, got, step.want)
			}
		}
		if err := db.SaveEntries(shardID, 1, makeEntries(1, 1, 1)); err != nil {
			t.Fatalf("SaveEntries into the segment without a reservation: %v", err)
		}
	})
}

// TestSegmentClose_FlushFailure pins Close when the pending block cannot be
// written: the write error comes back as it is, not as a failed closing sync,
// and the file is closed once.
func TestSegmentClose_FlushFailure(t *testing.T) {
	seg, _, err := createSegment(defaultFS(), t.TempDir(), 1, 1024, 64*1024)
	if err != nil {
		t.Fatalf("createSegment: %v", err)
	}
	if _, err := seg.Write([]byte("unflushed")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	writeErr := errors.New("injected write failure")
	counted := &closeCountingFile{File: seg.f}
	seg.f = &failingWriteAtFile{File: counted, writeErr: writeErr}

	if err := seg.Close(); !errors.Is(err, writeErr) || errors.Is(err, errSegmentCloseSync) {
		t.Fatalf("Close = %v, want the write error and not errSegmentCloseSync", err)
	}
	if counted.closes != 1 {
		t.Fatalf("the file was closed %d times, want 1", counted.closes)
	}
	if err := seg.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("second Close = %v, want ErrClosed", err)
	}
	if counted.closes != 1 {
		t.Fatalf("the file was closed %d times after a second Close, want 1", counted.closes)
	}
}

// TestReadAll_GenStartEqualsCorruptOffset pins both sides of the acknowledged
// end. The sync mark sits exactly at it and was never synced itself, so damage
// that starts at the mark lost nothing acknowledged; damage to the record just
// below the mark did.
func TestReadAll_GenStartEqualsCorruptOffset(t *testing.T) {
	const (
		blockSize = 1024
		shardID   = uint64(1)
	)
	opts := []Option{WithBlockSize(blockSize), WithMaxFileSize(64 * 1024)}
	// build leaves one acknowledged entry, its sync mark, and one entry whose
	// own sync never completed.
	build := func(t *testing.T) (dir, path string, chunks []chunkInfo) {
		t.Helper()
		dir = t.TempDir()
		db, err := Open(dir, opts...)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		for i := range uint64(2) {
			if err := db.SaveEntries(shardID, 1, makeEntries(1+i, 1, 1)); err != nil {
				t.Fatalf("SaveEntries %d: %v", i, err)
			}
		}
		path = segmentPath(db, shardID, 0)
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		dropSyncMark(t, path, blockSize)
		chunks = walkChunks(t, path, blockSize)
		types := make([]byte, 0, len(chunks))
		for _, c := range chunks {
			types = append(types, c.typ)
		}
		if !slices.Equal(types, []byte{RecordFull, RecordSyncMark, RecordFull}) {
			t.Fatalf("fixture: chunk types = %v, want record, sync mark, record", types)
		}
		return dir, path, chunks
	}
	scan := func(t *testing.T, path string) (*segment, int, int64) {
		t.Helper()
		seg := openSegmentForTest(t, filepath.Dir(path), 0, blockSize)
		defer func() { _ = seg.f.Close() }()
		records, cleanEnd, err := seg.ReadAll()
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if !seg.stoppedAtCorruption {
			t.Fatal("ReadAll did not see the damage")
		}
		return seg, len(records), cleanEnd
	}

	t.Run("mark damaged", func(t *testing.T) {
		dir, path, chunks := build(t)
		mark := chunks[1].off
		flipByteAt(t, path, mark)
		seg, records, cleanEnd := scan(t, path)
		if seg.acknowledgedDataLost {
			t.Error("acknowledgedDataLost = true for damage that starts at the acknowledged end")
		}
		if records != 1 || cleanEnd != mark {
			t.Fatalf("ReadAll kept %d records up to %d, want 1 up to the mark at %d", records, cleanEnd, mark)
		}
		db, err := Open(dir, opts...)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer db.Close()
		if first, last, err := db.EntryRange(shardID, 1); err != nil || first != 1 || last != 1 {
			t.Fatalf("EntryRange = %d, %d, %v; want the acknowledged entry 1 alone", first, last, err)
		}
	})

	t.Run("record below the mark damaged", func(t *testing.T) {
		dir, path, chunks := build(t)
		flipByteAt(t, path, chunks[1].off-1)
		seg, _, cleanEnd := scan(t, path)
		if !seg.acknowledgedDataLost || cleanEnd != chunks[0].off {
			t.Fatalf("acknowledgedDataLost = %v with clean end %d, want true at %d",
				seg.acknowledgedDataLost, cleanEnd, chunks[0].off)
		}
		db, err := Open(dir, opts...)
		if err == nil {
			_ = db.Close()
		}
		if !errors.Is(err, ErrAcknowledgedDataLost) {
			t.Fatalf("Open = %v, want ErrAcknowledgedDataLost", err)
		}
	})
}
