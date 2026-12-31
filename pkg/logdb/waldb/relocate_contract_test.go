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
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// TestRelocateNode_WriteFailureRollsBack pins that a relocation record that
// fails on a later block is taken back whole: the old binding stays in force,
// the segment is where it was, and the next record is readable.
func TestRelocateNode_WriteFailureRollsBack(t *testing.T) {
	dir := t.TempDir()
	db := openRelocateDB(t, dir)
	defer func() { _ = db.Close() }()
	seedRelocate(t, db)
	oldDir, oldPath := relocated(t, db)

	shard := db.getShard(relocShard)
	position := func() (uint64, int64) {
		shard.mu.Lock()
		defer shard.mu.Unlock()
		return shard.activeSegmentID, shard.activeSegment.fileOffset + int64(shard.activeSegment.blockOffset)
	}
	seg, off := position()
	// The directory name covers more than two blocks of 1024 bytes, so the
	// second write is a later block of the same record.
	failing := &failingWriteAtFile{failAfter: 1, writeErr: errors.New("simulated EIO on write")}
	shard.mu.Lock()
	failing.File = shard.activeSegment.f
	shard.activeSegment.f = failing
	shard.mu.Unlock()

	err := db.RelocateNode(relocShard, relocReplica, "/"+strings.Repeat("d", 3000), "/new/snap")
	shard.mu.Lock()
	shard.activeSegment.f = failing.File
	shard.mu.Unlock()
	if failing.calls < 2 {
		t.Fatalf("the record took %d writes, want the failure on a later block", failing.calls)
	}
	if !errors.Is(err, failing.writeErr) {
		t.Fatalf("RelocateNode = %v, want the write error", err)
	}
	if errors.Is(err, ErrDBPoisoned) || db.poisoned.Load() {
		t.Fatalf("RelocateNode = %v, poisoned = %v: a clean rollback must not poison the store", err, db.poisoned.Load())
	}
	if gotSeg, gotOff := position(); gotSeg != seg || gotOff != off {
		t.Fatalf("the segment is at (%d, %d) after the failed write, want (%d, %d)", gotSeg, gotOff, seg, off)
	}
	wantRelocated(t, db, oldDir, oldPath)

	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, oldDir, oldPath)
	if err := db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap"); err != nil {
		t.Fatalf("RelocateNode after the failed one: %v", err)
	}
	db = reopenRelocateDB(t, db, dir)
	wantRelocated(t, db, "/new", "/new/snap")
}

// TestRelocateNode_PoisonedAndClosed pins that a relocation is refused on a
// poisoned store, also one poisoned while the call waited for the shard's
// lock, and on a closed one.
func TestRelocateNode_PoisonedAndClosed(t *testing.T) {
	relocate := func(db *DB) error {
		return db.RelocateNode(relocShard, relocReplica, "/new", "/new/snap")
	}

	t.Run("poisoned", func(t *testing.T) {
		db := openRelocateDB(t, t.TempDir())
		defer func() { _ = db.Close() }()
		seedRelocate(t, db)
		oldDir, oldPath := relocated(t, db)
		db.poison(errors.New("injected fsync failure"))
		if err := relocate(db); err != ErrDBPoisoned { //nolint:errorlint // the gate's refusal is the bare sentinel
			t.Fatalf("RelocateNode on a poisoned store = %v, want exactly ErrDBPoisoned", err)
		}
		wantRelocated(t, db, oldDir, oldPath)
	})

	t.Run("poisoned while waiting", func(t *testing.T) {
		db := openRelocateDB(t, t.TempDir())
		defer func() { _ = db.Close() }()
		seedRelocate(t, db)
		oldDir, oldPath := relocated(t, db)
		runPoisonLockCase(t, db, &db.getShard(relocShard).mu, poisonLockCase{
			name: "RelocateNode", stage: gateEntry, passes: 1, write: relocate,
		})
		wantRelocated(t, db, oldDir, oldPath)
	})

	t.Run("closed", func(t *testing.T) {
		db := openRelocateDB(t, t.TempDir())
		seedRelocate(t, db)
		if err := db.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := relocate(db); !errors.Is(err, logdb.ErrClosed) {
			t.Fatalf("RelocateNode on a closed store = %v, want ErrClosed", err)
		}
	})
}

// TestReencrypt_PlaintextIgnoresHook pins that a copy without a barrier on
// either side leaves the snapshot files alone: the hook is not called and the
// snapshot record is copied as it is.
func TestReencrypt_PlaintextIgnoresHook(t *testing.T) {
	const shardID, replicaID = uint64(1), uint64(1)
	srcDir, dstDir := t.TempDir(), t.TempDir()
	want := goldenWALSnapshot()

	src := openWALAt(t, srcDir, nil)
	if err := src.SaveSnapshot(shardID, replicaID, want); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	stored, err := src.GetSnapshot(shardID, replicaID)
	if err != nil {
		t.Fatalf("GetSnapshot from the source: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	called := 0
	n, err := Reencrypt(srcDir, nil, dstDir, nil, func(_, _ uint64, _ logdb.Snapshot) (uint64, error) {
		called++
		return 42, nil
	})
	if err != nil || n != 1 {
		t.Fatalf("Reencrypt = %d, %v; want 1 node", n, err)
	}
	if called != 0 {
		t.Fatalf("the snapshot hook was called %d times without a barrier, want 0", called)
	}
	dst := openWALAt(t, dstDir, nil)
	defer func() { _ = dst.Close() }()
	got, err := dst.GetSnapshot(shardID, replicaID)
	if err != nil {
		t.Fatalf("GetSnapshot from the copy: %v", err)
	}
	if !reflect.DeepEqual(got, stored) {
		t.Fatalf("copied snapshot = %+v, want %+v", got, stored)
	}
}
