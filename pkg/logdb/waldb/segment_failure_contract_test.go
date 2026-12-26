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
	"path/filepath"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// closeCountingFile counts the Close calls that reach the file.
type closeCountingFile struct {
	File
	closes int
}

func (f *closeCountingFile) Close() error {
	f.closes++
	return f.File.Close()
}

// TestSaveState_FailedRollbackPoisonsDB pins what a batch does whose write
// fails and whose rollback fails too: SaveState reports both causes, and the
// DB refuses the next write.
func TestSaveState_FailedRollbackPoisonsDB(t *testing.T) {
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
		t.Run(tc.name, func(t *testing.T) {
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
