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
	"io"
	"io/fs"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// failingSyncFile wraps a File and fails Sync after failAfter successful
// calls, simulating an fsync failure (e.g. EIO) mid-life.
type failingSyncFile struct {
	File
	syncErr   error
	failAfter int
	calls     int
}

func (f *failingSyncFile) Sync() error {
	f.calls++
	if f.calls > f.failAfter {
		return f.syncErr
	}
	return f.File.Sync()
}

// TestFsyncFailurePoisonsDB verifies the fail-stop contract: when the
// sync phase of a batched write fails, the DB is poisoned — the failing
// write returns ErrDBPoisoned (with the underlying cause preserved) and
// every subsequent write is refused with ErrDBPoisoned. Retrying after a
// failed fdatasync has undefined durability semantics (fsyncgate), so a
// retryable error here would be a correctness bug.
func TestFsyncFailurePoisonsDB(t *testing.T) {
	dir := t.TempDir()
	// NoSync must be OFF so the sync phase actually runs.
	db, err := Open(dir, WithBlockSize(4096), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	// First write succeeds and creates the active segment for the shard.
	if err := db.SaveEntries(1, 1, makeEntries(1, 1, 1)); err != nil {
		t.Fatalf("initial SaveEntries: %v", err)
	}

	// Inject an fsync failure into the shard's active segment.
	simulated := errors.New("simulated EIO on fdatasync")
	shard := db.getShard(1)
	shard.mu.Lock()
	shard.activeSegment.f = &failingSyncFile{
		File:    shard.activeSegment.f,
		syncErr: simulated,
	}
	shard.mu.Unlock()

	// The write whose sync phase fails must poison the DB and surface
	// both the fail-stop sentinel and the underlying cause.
	err = db.SaveEntries(1, 1, makeEntries(2, 1, 1))
	if err == nil {
		t.Fatal("expected error from SaveEntries with failing fsync")
	}
	if !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("err = %v, want ErrDBPoisoned in chain", err)
	}
	if !errors.Is(err, simulated) {
		t.Fatalf("err = %v, want underlying cause in chain", err)
	}
	if !db.poisoned.Load() {
		t.Fatal("DB must be marked poisoned after fsync failure")
	}

	// ALL subsequent writes must be refused — including ones that touch
	// other (healthy) shards, because durability of the whole DB can no
	// longer be reasoned about.
	if err := db.SaveEntries(2, 1, makeEntries(1, 1, 1)); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveEntries on other shard = %v, want ErrDBPoisoned", err)
	}
	if err := db.SaveNodeState(1, 1, logdb.State{Term: 1}); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveNodeState = %v, want ErrDBPoisoned", err)
	}
	if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 1, Term: 1}); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveSnapshot = %v, want ErrDBPoisoned", err)
	}
	if err := db.SaveBootstrap(1, 1, logdb.Bootstrap{}); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveBootstrap = %v, want ErrDBPoisoned", err)
	}
	if err := db.RemoveNodeData(1, 1); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("RemoveNodeData = %v, want ErrDBPoisoned", err)
	}

	// Reads of the pre-poison committed state remain served.
	entries, err := db.GetEntries(1, 1, 1, 2, 0)
	if err != nil {
		t.Fatalf("GetEntries after poison: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("GetEntries returned %d entries, want 1", len(entries))
	}
}

// TestNonBatchFsyncFailurePoisonsDB verifies the same fail-stop applies
// to the non-batched write path (writeRecord's inline sync), exercised
// here via SaveSnapshot.
func TestNonBatchFsyncFailurePoisonsDB(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(dir, WithBlockSize(4096), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()

	if err := db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 1, Term: 1}); err != nil {
		t.Fatalf("initial SaveSnapshot: %v", err)
	}

	simulated := errors.New("simulated EIO on fdatasync")
	shard := db.getShard(1)
	shard.mu.Lock()
	shard.activeSegment.f = &failingSyncFile{
		File:    shard.activeSegment.f,
		syncErr: simulated,
	}
	shard.mu.Unlock()

	err = db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 2, Term: 1})
	if !errors.Is(err, simulated) {
		t.Fatalf("SaveSnapshot = %v, want simulated sync error", err)
	}
	if !db.poisoned.Load() {
		t.Fatal("DB must be poisoned after non-batch fsync failure")
	}
	if err := db.SaveSnapshot(2, 1, logdb.Snapshot{Index: 1, Term: 1}); !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("subsequent SaveSnapshot = %v, want ErrDBPoisoned", err)
	}
}

// failingCreateFS fails the next file creation once armed, so a write that
// must rotate to a new segment fails before its record reaches any file.
type failingCreateFS struct {
	FS
	armed     atomic.Bool
	createErr error
}

func (f *failingCreateFS) OpenFile(name string, flag int, perm fs.FileMode) (File, error) {
	if flag&os.O_CREATE != 0 && f.armed.CompareAndSwap(true, false) {
		return nil, f.createErr
	}
	return f.FS.OpenFile(name, flag, perm)
}

func (f *failingCreateFS) LockDir(dir, name string) (io.Closer, error) {
	return f.FS.(DirLocker).LockDir(dir, name)
}

// TestStandaloneSyncFailureReportsPoisoned pins that every standalone write
// whose own fdatasync fails reports ErrDBPoisoned together with its cause.
// The store is poisoned and nothing was rolled back, so the record may be on
// disk; a caller that saw only the bare filesystem error would take the write
// for a clean failure and remove what the record names.
func TestStandaloneSyncFailureReportsPoisoned(t *testing.T) {
	writes := []struct {
		name  string
		write func(db *DB) error
	}{
		{"SaveSnapshot", func(db *DB) error {
			return db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 5, Term: 1})
		}},
		{"SaveBootstrap", func(db *DB) error {
			return db.SaveBootstrap(1, 1, logdb.Bootstrap{Addresses: map[uint64]string{1: "a"}})
		}},
		{"RemoveEntriesTo", func(db *DB) error { return db.RemoveEntriesTo(1, 1, 2) }},
		{"SaveLogHold", func(db *DB) error {
			return db.SaveLogHold(1, 1, logdb.LogHold{Index: 3, Cause: logdb.LogHoldCauseNewReplica})
		}},
	}
	for _, w := range writes {
		t.Run(w.name, func(t *testing.T) {
			db, err := Open(t.TempDir(), WithBlockSize(4096), WithMaxFileSize(64*1024))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer db.Close()
			if err := db.SaveEntries(1, 1, makeEntries(1, 3, 1)); err != nil {
				t.Fatalf("initial SaveEntries: %v", err)
			}
			simulated := errors.New("simulated EIO on fdatasync")
			shard := db.getShard(1)
			shard.mu.Lock()
			shard.activeSegment.f = &failingSyncFile{File: shard.activeSegment.f, syncErr: simulated}
			shard.mu.Unlock()

			err = w.write(db)
			if !errors.Is(err, ErrDBPoisoned) {
				t.Fatalf("%s = %v, want ErrDBPoisoned in the chain", w.name, err)
			}
			if !errors.Is(err, simulated) {
				t.Fatalf("%s = %v, want the fdatasync cause in the chain", w.name, err)
			}
			var batchErr *BatchWriteError
			if errors.As(err, &batchErr) {
				t.Fatalf("%s = %v: nothing was rolled back, so no BatchWriteError", w.name, err)
			}
		})
	}
}

// TestStandaloneCleanRollbackIsNotPoisoned pins the other side: a standalone
// write that fails before its record reaches a file is rolled back and
// reports the bare error, not ErrDBPoisoned, and the store stays writable.
// TestPoisonedGateRefusalIsTheBareSentinel pins the distinction DB.gate
// documents: the write whose fdatasync fails reports ErrDBPoisoned joined with
// its cause, never the bare sentinel, and every later write the gate refuses,
// before writing anything, reports exactly the bare sentinel. A caller tells a
// refused write from one whose record may be on disk by this alone.
func TestPoisonedGateRefusalIsTheBareSentinel(t *testing.T) {
	db, err := Open(t.TempDir(), WithBlockSize(4096), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	if err := db.SaveEntries(1, 1, makeEntries(1, 3, 1)); err != nil {
		t.Fatalf("initial SaveEntries: %v", err)
	}
	simulated := errors.New("simulated EIO on fdatasync")
	shard := db.getShard(1)
	shard.mu.Lock()
	shard.activeSegment.f = &failingSyncFile{File: shard.activeSegment.f, syncErr: simulated}
	shard.mu.Unlock()

	err = db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 5, Term: 1})
	if !errors.Is(err, ErrDBPoisoned) || !errors.Is(err, simulated) {
		t.Fatalf("SaveSnapshot with a failing fdatasync = %v, want ErrDBPoisoned and its cause", err)
	}
	if err == ErrDBPoisoned { //nolint:errorlint // the bare sentinel is what must not be returned
		t.Fatal("a failed fdatasync reported the bare ErrDBPoisoned, the gate's refusal")
	}

	refused := []struct {
		name  string
		write func() error
	}{
		{"SaveSnapshot", func() error { return db.SaveSnapshot(1, 1, logdb.Snapshot{Index: 6, Term: 1}) }},
		{"SaveSnapshot other shard", func() error { return db.SaveSnapshot(2, 1, logdb.Snapshot{Index: 1, Term: 1}) }},
		{"SaveState", func() error {
			return db.SaveState([]logdb.Update{{ShardID: 1, ReplicaID: 1, State: logdb.State{Term: 2}}})
		}},
		{"SaveNodeState", func() error { return db.SaveNodeState(1, 1, logdb.State{Term: 2}) }},
		{"SaveEntries", func() error { return db.SaveEntries(1, 1, makeEntries(4, 1, 1)) }},
		{"SaveBootstrap", func() error { return db.SaveBootstrap(1, 1, logdb.Bootstrap{}) }},
	}
	for _, r := range refused {
		if err := r.write(); err != ErrDBPoisoned { //nolint:errorlint // identity is the guarantee under test
			t.Fatalf("%s on a poisoned store = %v, want exactly the bare ErrDBPoisoned", r.name, err)
		}
	}
}

func TestStandaloneCleanRollbackIsNotPoisoned(t *testing.T) {
	fsys := &failingCreateFS{FS: DefaultFS(), createErr: errors.New("simulated EIO on create")}
	db, err := Open(t.TempDir(), WithBlockSize(4096), WithMaxFileSize(64*1024), WithFS(fsys))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	if err := db.SaveEntries(1, 1, []logdb.Entry{{Index: 1, Term: 1, Cmd: make([]byte, 40*1024)}}); err != nil {
		t.Fatalf("initial SaveEntries: %v", err)
	}
	// The snapshot record does not fit the rest of the segment, so the write
	// rotates, and the new segment cannot be created.
	big := logdb.Snapshot{Index: 2, Term: 1, Filepath: strings.Repeat("d", 30*1024)}
	fsys.armed.Store(true)
	err = db.SaveSnapshot(1, 1, big)
	if !errors.Is(err, fsys.createErr) {
		t.Fatalf("SaveSnapshot = %v, want the create error", err)
	}
	if errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("SaveSnapshot = %v: a cleanly rolled-back write must not report ErrDBPoisoned", err)
	}
	if db.poisoned.Load() {
		t.Fatal("a cleanly rolled-back write poisoned the DB")
	}
	if err := db.SaveSnapshot(1, 1, big); err != nil {
		t.Fatalf("SaveSnapshot after the clean rollback: %v", err)
	}
}
