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
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

var (
	errInjectedDiscardSync = errors.New("injected discard sync failure")
	errInjectedDiscardRead = errors.New("injected discard read failure")
)

// readAtFailFile wraps a File and fails ReadAt, which DiscardPending uses to
// reload the open block.
type readAtFailFile struct {
	File
}

func (f *readAtFailFile) ReadAt([]byte, int64) (int, error) { return 0, errInjectedDiscardRead }

// discardFaults lists each file operation of DiscardPending with a wrapper
// that fails it.
var discardFaults = []struct {
	name  string
	cause error
	wrap  func(File) File
}{
	{"truncate", errInjectedTruncate, func(f File) File { return &truncateFailFile{File: f} }},
	{"sync", errInjectedDiscardSync, func(f File) File {
		return &failingSyncFile{File: f, syncErr: errInjectedDiscardSync}
	}},
	{"read", errInjectedDiscardRead, func(f File) File { return &readAtFailFile{File: f} }},
}

// TestDiscardPending_IOFailures verifies that DiscardPending reports each
// failing file operation and leaves the write position where it was: a
// position rewound over bytes that are still on disk would hide the failure.
func TestDiscardPending_IOFailures(t *testing.T) {
	const (
		blockSize = 512
		segID     = uint64(7)
	)
	for _, tc := range discardFaults {
		t.Run(tc.name, func(t *testing.T) {
			seg, _, err := createSegment(defaultFS(), t.TempDir(), segID, blockSize, 64*1024)
			if err != nil {
				t.Fatalf("createSegment: %v", err)
			}
			inner := seg.f
			defer func() {
				seg.f = inner
				if err := seg.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			}()

			if _, err := seg.Write([]byte("anchor")); err != nil {
				t.Fatalf("Write anchor: %v", err)
			}
			if err := seg.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			cleanFile, cleanBlock, cleanCount := seg.fileOffset, seg.blockOffset, seg.RecordCount()
			if cleanBlock == 0 {
				t.Fatal("fixture: the checkpoint must lie inside a block")
			}
			if _, err := seg.Write(bytes.Repeat([]byte{0xAB}, 2*blockSize)); err != nil {
				t.Fatalf("Write batch: %v", err)
			}
			wantFile, wantBlock, wantSeq := seg.fileOffset, seg.blockOffset, seg.recordSeq.Load()
			if wantFile == cleanFile || wantBlock == cleanBlock || wantSeq == cleanCount {
				t.Fatal("fixture: the batch must move every part of the write position")
			}

			seg.f = tc.wrap(inner)
			err = seg.DiscardPending(cleanFile, cleanBlock, cleanCount)

			var discardErr *SegmentDiscardError
			if !errors.As(err, &discardErr) {
				t.Fatalf("DiscardPending = %v, want a *SegmentDiscardError", err)
			}
			if discardErr.SegmentID != segID {
				t.Errorf("SegmentDiscardError names segment %d, want %d", discardErr.SegmentID, segID)
			}
			if !errors.Is(err, tc.cause) {
				t.Errorf("DiscardPending error = %v, want %v in chain", err, tc.cause)
			}
			if seg.fileOffset != wantFile {
				t.Errorf("fileOffset = %d, want %d unchanged", seg.fileOffset, wantFile)
			}
			if seg.blockOffset != wantBlock {
				t.Errorf("blockOffset = %d, want %d unchanged", seg.blockOffset, wantBlock)
			}
			if got := seg.recordSeq.Load(); got != wantSeq {
				t.Errorf("recordSeq = %d, want %d unchanged", got, wantSeq)
			}
		})
	}
}

// TestRollback_ActiveSegmentDiscardFailurePoisonsDB verifies the rollback of a
// batch that did not rotate: when the active segment cannot be cut back, the
// DB is poisoned and refuses later writes.
// TestRollback_FileSyncFailurePoisonsDB covers the path after a rotation.
func TestRollback_ActiveSegmentDiscardFailurePoisonsDB(t *testing.T) {
	const shardID = uint64(1)
	for _, tc := range discardFaults {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(t.TempDir(), WithBlockSize(1024), WithMaxFileSize(64*1024))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer db.Close()
			if err := db.SaveEntries(shardID, 1, makeEntries(1, 3, 1)); err != nil {
				t.Fatalf("SaveEntries: %v", err)
			}

			shard := db.getShard(shardID)
			shard.mu.Lock()
			seg := shard.activeSegment
			cp := shardCheckpoint{
				fileOffset:  seg.fileOffset,
				blockOffset: seg.blockOffset,
				recordCount: seg.RecordCount(),
				seg:         seg,
				segID:       shard.activeSegmentID,
				valid:       true,
			}
			_, writeErr := seg.Write([]byte("batch record"))
			inner := seg.f
			seg.f = tc.wrap(inner)
			rbErr := rollbackShard(shard, &cp)
			seg.f = inner
			rotated := shard.activeSegment != seg
			shard.mu.Unlock()

			if writeErr != nil {
				t.Fatalf("Write batch record: %v", writeErr)
			}
			if rotated {
				t.Fatal("fixture: the active segment changed during the rollback")
			}
			if !errors.Is(rbErr, ErrDBPoisoned) {
				t.Errorf("rollbackShard = %v, want ErrDBPoisoned in chain", rbErr)
			}
			if !errors.Is(rbErr, tc.cause) {
				t.Errorf("rollbackShard = %v, want %v in chain", rbErr, tc.cause)
			}
			var discardErr *SegmentDiscardError
			if !errors.As(rbErr, &discardErr) {
				t.Errorf("rollbackShard = %v, want a *SegmentDiscardError in chain", rbErr)
			}

			// The file works again, so only the poisoned state refuses these.
			if err := db.SaveEntries(shardID, 1, makeEntries(4, 1, 1)); !errors.Is(err, ErrDBPoisoned) {
				t.Errorf("SaveEntries after the failed rollback = %v, want ErrDBPoisoned", err)
			}
			if err := db.SaveNodeState(shardID+1, 1, logdb.State{Term: 1}); !errors.Is(err, ErrDBPoisoned) {
				t.Errorf("SaveNodeState on another shard = %v, want ErrDBPoisoned", err)
			}
		})
	}
}
