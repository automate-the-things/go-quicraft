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
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

const (
	recordSyncShard   uint64 = 1553
	recordSyncReplica uint64 = 1
	recordSyncIndex   uint64 = 900
)

var (
	errRecordSyncEIO = errors.New("simulated EIO on the fdatasync of the snapshot record")
	recordSyncData   = []byte("IMPORTED-STATE-AFTER-A-FAILED-RECORD-SYNC")
)

// recordSyncFS is the WAL's filesystem. Once armed, the next fdatasync of a
// file written while armed fails. With drop set, the bytes written while
// armed are lost with it: they are zeroed on disk and every later write to
// that file is discarded, as a medium that never received them would be.
type recordSyncFS struct {
	waldb.FS
	armed atomic.Bool
	drop  bool
}

func (f *recordSyncFS) wrap(file waldb.File, err error) (waldb.File, error) {
	if err != nil {
		return nil, err
	}
	return &recordSyncFile{File: file, fs: f}, nil
}

func (f *recordSyncFS) OpenFile(name string, flag int, perm fs.FileMode) (waldb.File, error) {
	return f.wrap(f.FS.OpenFile(name, flag, perm))
}

func (f *recordSyncFS) Open(name string) (waldb.File, error) {
	return f.wrap(f.FS.Open(name))
}

func (f *recordSyncFS) LockDir(dir, name string) (io.Closer, error) {
	return f.FS.(waldb.DirLocker).LockDir(dir, name)
}

type writtenRange struct {
	off int64
	n   int
}

type recordSyncFile struct {
	waldb.File
	fs      *recordSyncFS
	mu      sync.Mutex
	written []writtenRange
	lost    bool
}

func (f *recordSyncFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost {
		return len(p), nil
	}
	if f.fs.armed.Load() {
		off, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			return 0, err
		}
		f.written = append(f.written, writtenRange{off: off, n: len(p)})
	}
	return f.File.Write(p)
}

func (f *recordSyncFile) WriteAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost {
		return len(p), nil
	}
	if f.fs.armed.Load() {
		f.written = append(f.written, writtenRange{off: off, n: len(p)})
	}
	return f.File.WriteAt(p, off)
}

func (f *recordSyncFile) Sync() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lost {
		return errRecordSyncEIO
	}
	if len(f.written) == 0 || !f.fs.armed.CompareAndSwap(true, false) {
		return f.File.Sync()
	}
	if f.fs.drop {
		for _, w := range f.written {
			if _, err := f.File.WriteAt(make([]byte, w.n), w.off); err != nil {
				return err
			}
		}
		if err := f.File.Sync(); err != nil {
			return err
		}
		f.lost = true
	}
	return errRecordSyncEIO
}

// recordSyncLogDB arms the filesystem for the snapshot record alone.
type recordSyncLogDB struct {
	logdb.LogDB
	fs *recordSyncFS
}

func (d *recordSyncLogDB) SaveSnapshot(shardID, replicaID uint64, ss logdb.Snapshot) error {
	d.fs.armed.Store(true)
	defer d.fs.armed.Store(false)
	return d.LogDB.SaveSnapshot(shardID, replicaID, ss)
}

// recordSyncFixture is a host whose import failed in the fdatasync of its
// snapshot record, closed afterwards.
type recordSyncFixture struct {
	cfg      config.HostConfig
	artifact []byte
	snapDir  string
	tree     map[string]int64
}

// newRecordSyncFixture runs the failing import on the real WAL store, checks
// what it leaves in the same process, and closes the host.
func newRecordSyncFixture(t *testing.T, drop bool) *recordSyncFixture {
	t.Helper()
	cfg := testHostConfig(t)
	fsys := &recordSyncFS{FS: waldb.DefaultFS(), drop: drop}
	wal, err := waldb.Open(cfg.WALDir, waldb.WithFS(fsys))
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	h, err := NewHost(cfg, WithLogDB(&recordSyncLogDB{LogDB: wal, fs: fsys}),
		WithoutTransport(), WithoutEncryption())
	if err != nil {
		_ = wal.Close()
		t.Fatalf("NewHost: %v", err)
	}
	if err := wal.SaveBootstrap(recordSyncShard, recordSyncReplica, logdb.Bootstrap{
		Addresses: map[uint64]string{recordSyncReplica: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if err := wal.SaveState([]logdb.Update{{
		ShardID: recordSyncShard, ReplicaID: recordSyncReplica,
		Entries: []logdb.Entry{{Index: 1, Term: 1}},
	}}); err != nil {
		t.Fatalf("seed entry: %v", err)
	}

	f := &recordSyncFixture{
		cfg: cfg,
		artifact: buildSnapshotArtifact(t, recordSyncIndex, 5, 0, proto.Membership{},
			snapshotEnvelope(recordSyncData)),
		snapDir: engine.SnapshotSaveDir(shardSnapshotBaseDir(cfg.NodeHostDir, "", recordSyncShard),
			recordSyncShard, recordSyncReplica, recordSyncIndex),
	}
	importErr := h.ImportSnapshot(context.Background(), recordSyncShard, bytes.NewReader(f.artifact))
	if !errors.Is(importErr, waldb.ErrDBPoisoned) || !errors.Is(importErr, errRecordSyncEIO) {
		t.Fatalf("ImportSnapshot = %v, want ErrDBPoisoned and the fdatasync error", importErr)
	}
	f.tree = snapshotTree(t, f.snapDir)
	if _, ok := f.tree[snapshotDataFile]; !ok {
		t.Fatalf("the failed import removed %s although its record may be on disk: %v",
			f.snapDir, f.tree)
	}

	// The store's memory says there is no such snapshot while the disk may
	// hold the record: a retry in this process must neither replace nor
	// remove the directory.
	retryErr := h.ImportSnapshot(context.Background(), recordSyncShard, bytes.NewReader(f.artifact))
	var dirErr *ImportSnapshotDirExistsError
	if !errors.As(retryErr, &dirErr) {
		t.Fatalf("retry in the same process = %v, want *ImportSnapshotDirExistsError", retryErr)
	}
	if got := snapshotTree(t, f.snapDir); !equalTree(got, f.tree) {
		t.Fatalf("the refused retry changed the directory: %v, was %v", got, f.tree)
	}
	_ = h.Close()
	return f
}

// openRecordSyncHost opens a new host over the fixture's directories on a
// healthy WAL store.
func (f *recordSyncFixture) openHost(t *testing.T) *Host {
	t.Helper()
	wal, err := waldb.Open(f.cfg.WALDir)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	h, err := NewHost(f.cfg, WithLogDB(wal), WithoutTransport(), WithoutEncryption())
	if err != nil {
		_ = wal.Close()
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

// snapshotDataFile is the artifact file an import publishes.
const snapshotDataFile = "snapshot.dat"

// snapshotTree maps each file in dir to its size.
func snapshotTree(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir %s: %v", dir, err)
	}
	tree := make(map[string]int64, len(entries))
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatalf("stat %s: %v", e.Name(), err)
		}
		tree[e.Name()] = info.Size()
	}
	return tree
}

func equalTree(a, b map[string]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// TestImportSnapshot_RecordSyncFailureKeepsTheDirectoryForItsRecord pins
// that an import whose snapshot record failed its fdatasync keeps the
// directory the record names. The record survived here, so it replays at the
// next open: the repeat of the import with the same artifact completes it, and
// the shard restores the imported state.
func TestImportSnapshot_RecordSyncFailureKeepsTheDirectoryForItsRecord(t *testing.T) {
	f := newRecordSyncFixture(t, false)
	h := f.openHost(t)

	rec, err := h.logdb.GetSnapshot(recordSyncShard, recordSyncReplica)
	if err != nil || rec.Index != recordSyncIndex || rec.Filepath != f.snapDir {
		t.Fatalf("replayed snapshot record = %+v, %v; want index %d at %s",
			rec, err, recordSyncIndex, f.snapDir)
	}
	if err := h.ImportSnapshot(context.Background(), recordSyncShard,
		bytes.NewReader(f.artifact)); err != nil {
		t.Fatalf("the repeat of the import after a restart = %v, want it to complete", err)
	}
	if _, err := os.Stat(filepath.Join(f.snapDir, importFloorPendingFile)); !os.IsNotExist(err) {
		t.Fatalf("pending floor marker after the completed repeat: stat = %v", err)
	}
	sm := &recordingMemSM{want: recordSyncData}
	create := func(_, _ uint64) interface{} { return sm }
	if err := h.StartShard(map[uint64]string{recordSyncReplica: "127.0.0.1:5000"}, false,
		create, testShardConfig(recordSyncShard, recordSyncReplica)); err != nil {
		t.Fatalf("StartShard after the completed repeat: %v", err)
	}
	t.Cleanup(func() { _ = h.StopShard(recordSyncShard) })
	if !sm.recoverCalled.Load() {
		t.Fatal("StartShard did not restore the imported snapshot")
	}
}

// TestImportSnapshot_RecordSyncFailureStartWithoutRepeatOpensTheSnapshot pins
// that the kept directory is what the replayed record names: a StartShard
// before the repeat opens the snapshot and restores the imported state.
func TestImportSnapshot_RecordSyncFailureStartWithoutRepeatOpensTheSnapshot(t *testing.T) {
	f := newRecordSyncFixture(t, false)
	h := f.openHost(t)
	sm := &recordingMemSM{want: recordSyncData}
	create := func(_, _ uint64) interface{} { return sm }
	if err := h.StartShard(map[uint64]string{recordSyncReplica: "127.0.0.1:5000"}, false,
		create, testShardConfig(recordSyncShard, recordSyncReplica)); err != nil {
		t.Fatalf("StartShard without the repeat = %v, want it to open the recorded snapshot", err)
	}
	t.Cleanup(func() { _ = h.StopShard(recordSyncShard) })
	if !sm.recoverCalled.Load() {
		t.Fatal("StartShard did not restore the imported snapshot")
	}
}

// TestImportSnapshot_RecordSyncFailureLostRecordLeavesAnUnrecordedDirectory
// pins the other outcome: the record did not survive. The shard starts
// without it, nothing at start-up removes the directory, and the repeat is
// refused with *ImportSnapshotDirExistsError until the operator removes it.
func TestImportSnapshot_RecordSyncFailureLostRecordLeavesAnUnrecordedDirectory(t *testing.T) {
	f := newRecordSyncFixture(t, true)
	h := f.openHost(t)
	if rec, err := h.logdb.GetSnapshot(recordSyncShard, recordSyncReplica); !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Fatalf("GetSnapshot after the lost record = %+v, %v; want ErrNoSnapshot", rec, err)
	}
	if err := h.StartShard(map[uint64]string{recordSyncReplica: "127.0.0.1:5000"}, false,
		testCreateFunc, testShardConfig(recordSyncShard, recordSyncReplica)); err != nil {
		t.Fatalf("StartShard with an unrecorded snapshot directory: %v", err)
	}
	waitForLeader(t, h, recordSyncShard)
	if err := h.StopShard(recordSyncShard); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	h.gcShardSnapshots(filepath.Dir(f.snapDir), recordSyncShard, recordSyncReplica)
	if got := snapshotTree(t, f.snapDir); !equalTree(got, f.tree) {
		t.Fatalf("start-up or snapshot GC changed the kept directory: %v, was %v", got, f.tree)
	}

	retryErr := h.ImportSnapshot(context.Background(), recordSyncShard, bytes.NewReader(f.artifact))
	var dirErr *ImportSnapshotDirExistsError
	if !errors.As(retryErr, &dirErr) {
		t.Fatalf("repeat after the lost record = %v, want *ImportSnapshotDirExistsError", retryErr)
	}
	if err := os.RemoveAll(f.snapDir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	if err := h.ImportSnapshot(context.Background(), recordSyncShard,
		bytes.NewReader(f.artifact)); err != nil {
		t.Fatalf("repeat after the directory was removed = %v", err)
	}
}

// saveSnapshotErrDB fails SaveSnapshot, or the term write before it, with a
// fixed error.
type saveSnapshotErrDB struct {
	logdb.LogDB
	snapErr  error
	stateErr error
}

func (d *saveSnapshotErrDB) SaveSnapshot(shardID, replicaID uint64, ss logdb.Snapshot) error {
	if d.snapErr != nil {
		return d.snapErr
	}
	return d.LogDB.SaveSnapshot(shardID, replicaID, ss)
}

func (d *saveSnapshotErrDB) SaveState(updates []logdb.Update) error {
	if d.stateErr != nil {
		return d.stateErr
	}
	return d.LogDB.SaveState(updates)
}

// TestImportSnapshot_CleanRecordFailuresStillRemoveTheDirectory pins that
// only a record that may be on disk keeps the directory: a failure the log
// store reports as clean, and a failed term write, which runs before the
// record exists, still take the publication back down.
func TestImportSnapshot_CleanRecordFailuresStillRemoveTheDirectory(t *testing.T) {
	cases := []struct {
		name string
		db   func(real logdb.LogDB) *saveSnapshotErrDB
	}{
		{"disk full", func(r logdb.LogDB) *saveSnapshotErrDB {
			return &saveSnapshotErrDB{LogDB: r, snapErr: waldb.ErrDiskFull}
		}},
		{"out of date", func(r logdb.LogDB) *saveSnapshotErrDB {
			return &saveSnapshotErrDB{LogDB: r, snapErr: logdb.ErrSnapshotOutOfDate}
		}},
		{"sealed", func(r logdb.LogDB) *saveSnapshotErrDB {
			return &saveSnapshotErrDB{LogDB: r, snapErr: ErrBarrierSealed}
		}},
		{"transient", func(r logdb.LogDB) *saveSnapshotErrDB {
			return &saveSnapshotErrDB{LogDB: r, snapErr: errImportTransient}
		}},
		{"term write", func(r logdb.LogDB) *saveSnapshotErrDB {
			return &saveSnapshotErrDB{LogDB: r, stateErr: errImportTransient}
		}},
		{"term write poisoned", func(r logdb.LogDB) *saveSnapshotErrDB {
			return &saveSnapshotErrDB{LogDB: r, stateErr: errors.Join(waldb.ErrDBPoisoned, errRecordSyncEIO)}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := testHostConfig(t)
			real := memdb.New()
			if err := real.SaveBootstrap(recordSyncShard, recordSyncReplica, logdb.Bootstrap{
				Addresses: map[uint64]string{recordSyncReplica: "127.0.0.1:5000"},
			}); err != nil {
				t.Fatalf("SaveBootstrap: %v", err)
			}
			db := c.db(real)
			h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption())
			if err != nil {
				t.Fatalf("NewHost: %v", err)
			}
			defer h.Close()
			artifact := buildSnapshotArtifact(t, recordSyncIndex, 5, 0, proto.Membership{},
				snapshotEnvelope(recordSyncData))
			want := db.snapErr
			if want == nil {
				want = db.stateErr
			}
			if err := h.ImportSnapshot(context.Background(), recordSyncShard,
				bytes.NewReader(artifact)); !errors.Is(err, want) {
				t.Fatalf("ImportSnapshot = %v, want %v", err, want)
			}
			base := shardSnapshotBaseDir(cfg.NodeHostDir, "", recordSyncShard)
			snapDir := engine.SnapshotSaveDir(base, recordSyncShard, recordSyncReplica, recordSyncIndex)
			if _, err := os.Stat(snapDir); !os.IsNotExist(err) {
				t.Fatalf("a clean record failure left %s: stat = %v", snapDir, err)
			}
			assertNoImportStagingDirs(t, filepath.Dir(snapDir))
		})
	}
}

// TestImportSnapshot_StoreAlreadyPoisonedRemovesTheDirectory pins that an
// import on a real store that already refuses writes, with a stored term at or
// above the artifact's so no term write runs, is refused by the store's write
// gate before any byte of the record is written. The import removes the
// directory it published, and after a restart the same import completes.
func TestImportSnapshot_StoreAlreadyPoisonedRemovesTheDirectory(t *testing.T) {
	cfg := testHostConfig(t)
	fsys := &recordSyncFS{FS: waldb.DefaultFS()}
	wal, err := waldb.Open(cfg.WALDir, waldb.WithFS(fsys))
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	h, err := NewHost(cfg, WithLogDB(wal), WithoutTransport(), WithoutEncryption())
	if err != nil {
		_ = wal.Close()
		t.Fatalf("NewHost: %v", err)
	}
	if err := wal.SaveBootstrap(recordSyncShard, recordSyncReplica, logdb.Bootstrap{
		Addresses: map[uint64]string{recordSyncReplica: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if err := wal.SaveState([]logdb.Update{{
		ShardID: recordSyncShard, ReplicaID: recordSyncReplica,
		State:   logdb.State{Term: 7, Commit: 1},
		Entries: []logdb.Entry{{Index: 1, Term: 7}},
	}}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	// Poison the store with a write of its own whose fdatasync fails.
	fsys.armed.Store(true)
	if err := wal.SaveState([]logdb.Update{{
		ShardID: recordSyncShard, ReplicaID: recordSyncReplica,
		Entries: []logdb.Entry{{Index: 2, Term: 7}},
	}}); !errors.Is(err, waldb.ErrDBPoisoned) {
		t.Fatalf("poisoning write = %v, want ErrDBPoisoned", err)
	}
	fsys.armed.Store(false)

	artifact := buildSnapshotArtifact(t, recordSyncIndex, 5, 0, proto.Membership{},
		snapshotEnvelope(recordSyncData))
	snapDir := engine.SnapshotSaveDir(shardSnapshotBaseDir(cfg.NodeHostDir, "", recordSyncShard),
		recordSyncShard, recordSyncReplica, recordSyncIndex)
	if err := h.ImportSnapshot(context.Background(), recordSyncShard,
		bytes.NewReader(artifact)); !errors.Is(err, waldb.ErrDBPoisoned) {
		t.Fatalf("ImportSnapshot on a poisoned store = %v, want ErrDBPoisoned", err)
	}
	if _, err := os.Stat(snapDir); !os.IsNotExist(err) {
		t.Fatalf("an import the store refused before writing left %s: stat = %v", snapDir, err)
	}
	assertNoImportStagingDirs(t, filepath.Dir(snapDir))
	_ = h.Close()

	f := &recordSyncFixture{cfg: cfg, artifact: artifact, snapDir: snapDir}
	h2 := f.openHost(t)
	if err := h2.ImportSnapshot(context.Background(), recordSyncShard,
		bytes.NewReader(artifact)); err != nil {
		t.Fatalf("the same import after a restart = %v, want it to complete", err)
	}
	if rec, err := h2.logdb.GetSnapshot(recordSyncShard, recordSyncReplica); err != nil ||
		rec.Index != recordSyncIndex || rec.Filepath != snapDir {
		t.Fatalf("snapshot record after the repeat = %+v, %v", rec, err)
	}
}

// bareAfterRecordLogDB records the snapshot in the store it embeds and then
// returns the bare ErrDBPoisoned, as an application's store that ignores the
// error shape SaveSnapshot asks for may do.
type bareAfterRecordLogDB struct {
	logdb.LogDB
}

func (d *bareAfterRecordLogDB) SaveSnapshot(shardID, replicaID uint64, ss logdb.Snapshot) error {
	if err := d.LogDB.SaveSnapshot(shardID, replicaID, ss); err != nil {
		return err
	}
	return waldb.ErrDBPoisoned
}

// TestImportSnapshot_BarePoisonFromAnotherStoreKeepsTheDirectory pins that the
// bare ErrDBPoisoned means "nothing was written" only from the built-in store.
// This store recorded the snapshot first, so the directory its record names
// stays, and after a restart the same import completes.
func TestImportSnapshot_BarePoisonFromAnotherStoreKeepsTheDirectory(t *testing.T) {
	cfg := testHostConfig(t)
	wal, err := waldb.Open(cfg.WALDir)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	h, err := NewHost(cfg, WithLogDB(&bareAfterRecordLogDB{LogDB: wal}),
		WithoutTransport(), WithoutEncryption())
	if err != nil {
		_ = wal.Close()
		t.Fatalf("NewHost: %v", err)
	}
	defer h.Close()
	if err := wal.SaveBootstrap(recordSyncShard, recordSyncReplica, logdb.Bootstrap{
		Addresses: map[uint64]string{recordSyncReplica: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	f := &recordSyncFixture{
		cfg: cfg,
		artifact: buildSnapshotArtifact(t, recordSyncIndex, 5, 0, proto.Membership{},
			snapshotEnvelope(recordSyncData)),
		snapDir: engine.SnapshotSaveDir(shardSnapshotBaseDir(cfg.NodeHostDir, "", recordSyncShard),
			recordSyncShard, recordSyncReplica, recordSyncIndex),
	}
	if err := h.ImportSnapshot(context.Background(), recordSyncShard,
		bytes.NewReader(f.artifact)); !errors.Is(err, waldb.ErrDBPoisoned) {
		t.Fatalf("ImportSnapshot = %v, want ErrDBPoisoned", err)
	}
	rec, err := wal.GetSnapshot(recordSyncShard, recordSyncReplica)
	if err != nil || rec.Index != recordSyncIndex || rec.Filepath != f.snapDir {
		t.Fatalf("snapshot record = %+v, %v; want index %d at %s",
			rec, err, recordSyncIndex, f.snapDir)
	}
	if tree := snapshotTree(t, f.snapDir); tree[snapshotDataFile] == 0 {
		t.Fatalf("the import removed the file its record names in %s: %v", f.snapDir, tree)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	h2 := f.openHost(t)
	if err := h2.ImportSnapshot(context.Background(), recordSyncShard,
		bytes.NewReader(f.artifact)); err != nil {
		t.Fatalf("the repeat of the import after a restart = %v, want it to complete", err)
	}
}

// keptRecordLogDB records every snapshot in the shared mockLogDB but reports
// the next SaveSnapshot as failed with failErr, as a store whose record
// survived the failure does. Close leaves the mock open for the next host.
type keptRecordLogDB struct {
	*mockLogDB
	failErr  error
	failNext atomic.Bool
}

func (d *keptRecordLogDB) SaveSnapshot(shardID, replicaID uint64, ss logdb.Snapshot) error {
	if err := d.mockLogDB.SaveSnapshot(shardID, replicaID, ss); err != nil {
		return err
	}
	if d.failNext.CompareAndSwap(true, false) {
		return d.failErr
	}
	return nil
}

func (d *keptRecordLogDB) Close() error { return nil }

// pinCountBarrier counts the in-flight epoch pins held on a barrier.
type pinCountBarrier struct {
	*seal.Barrier
	pins atomic.Int64
}

func (b *pinCountBarrier) RegisterInFlightEpoch(epoch uint64) {
	b.pins.Add(1)
	b.Barrier.RegisterInFlightEpoch(epoch)
}

func (b *pinCountBarrier) EncryptWithEpochPinnedContext(dst, plaintext, contextAAD []byte) ([]byte, uint64, error) {
	out, epoch, err := b.Barrier.EncryptWithEpochPinnedContext(dst, plaintext, contextAAD)
	if err == nil {
		b.pins.Add(1)
	}
	return out, epoch, err
}

func (b *pinCountBarrier) DeregisterInFlightEpoch(epoch uint64) {
	b.Barrier.DeregisterInFlightEpoch(epoch)
	b.pins.Add(-1)
}

// TestImportSnapshot_KeptDirectoryEpochsSurviveARotationUntilClose pins that
// an import which kept its directory because the record may be durable keeps
// the epochs of that snapshot pinned until the host closes. A key rotation and
// purge of the shard's own barrier before the restart then leaves their DEKs,
// and the restarted host opens the snapshot the record names. A second import
// of the shard before the close takes no pin it does not release. This store is
// not the built-in one, so the bare ErrDBPoisoned holds the pins as well.
func TestImportSnapshot_KeptDirectoryEpochsSurviveARotationUntilClose(t *testing.T) {
	t.Run("joined with its cause", func(t *testing.T) {
		testKeptDirectoryEpochs(t, errors.Join(waldb.ErrDBPoisoned, errRecordSyncEIO))
	})
	t.Run("bare", func(t *testing.T) {
		testKeptDirectoryEpochs(t, waldb.ErrDBPoisoned)
	})
}

// testKeptDirectoryEpochs runs the pin test with a store that records the
// snapshot and then fails the call with failErr.
func testKeptDirectoryEpochs(t *testing.T, failErr error) {
	t.Helper()
	ctx := context.Background()
	store := &liveSealedStore{}
	shardB := &pinCountBarrier{Barrier: newLiveRotationBarrier(ctx, t, store, nil)}
	db := newMockLogDB()
	if err := db.SaveBootstrap(recordSyncShard, recordSyncReplica, logdb.Bootstrap{
		Addresses: map[uint64]string{recordSyncReplica: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	db.mu.Lock()
	db.nodeInfos = []logdb.NodeInfo{{ShardID: recordSyncShard, ReplicaID: recordSyncReplica}}
	db.mu.Unlock()
	cfg := testHostConfig(t)
	open := func(b Barrier, kdb *keptRecordLogDB) *Host {
		t.Helper()
		h, err := NewHost(cfg, WithLogDB(kdb), WithBarrier(createTestBarrier(t)),
			WithShardBarriers(func(shardID uint64) Barrier {
				if shardID == recordSyncShard {
					return b
				}
				return nil
			}), WithoutTransport())
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		return h
	}

	kdb := &keptRecordLogDB{mockLogDB: db, failErr: failErr}
	h1 := open(shardB, kdb)
	artifact := buildSnapshotArtifact(t, recordSyncIndex, 5, 0, proto.Membership{},
		snapshotEnvelope(recordSyncData))
	kdb.failNext.Store(true)
	if err := h1.ImportSnapshot(ctx, recordSyncShard, bytes.NewReader(artifact)); !errors.Is(err, waldb.ErrDBPoisoned) {
		t.Fatalf("ImportSnapshot = %v, want the failed record sync", err)
	}
	rec, err := db.GetSnapshot(recordSyncShard, recordSyncReplica)
	if err != nil || rec.Epoch == 0 {
		t.Fatalf("recorded snapshot = %+v, %v; want one encrypted under the shard barrier", rec, err)
	}
	held := shardB.pins.Load()
	if held == 0 {
		t.Fatal("the import that kept its directory holds no epoch pin")
	}

	// A second import of the same shard before the close must leave the pin
	// count where it was. This store serves the record it kept, so the repeat
	// completes the recorded import instead of being refused by the directory.
	if err := h1.ImportSnapshot(ctx, recordSyncShard, bytes.NewReader(artifact)); err != nil {
		t.Fatalf("second import = %v, want it to complete the recorded import", err)
	}
	if got := shardB.pins.Load(); got != held {
		t.Fatalf("pins after the second import = %d, want %d", got, held)
	}

	newEpoch, err := shardB.Rotate(ctx)
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if _, err := shardB.PurgeEpochsBefore(ctx, newEpoch); err != nil {
		t.Fatalf("PurgeEpochsBefore: %v", err)
	}
	if err := h1.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := shardB.pins.Load(); got != 0 {
		t.Fatalf("pins after Close = %d, want 0", got)
	}

	shardB2 := newLiveRotationBarrier(ctx, t, store, store.load())
	h2 := open(shardB2, &keptRecordLogDB{mockLogDB: db})
	defer h2.Close()
	sm := &recordingMemSM{want: recordSyncData}
	create := func(_, _ uint64) interface{} { return sm }
	if err := h2.StartShard(map[uint64]string{recordSyncReplica: "127.0.0.1:5000"}, false,
		create, testShardConfig(recordSyncShard, recordSyncReplica)); err != nil {
		t.Fatalf("StartShard after a rotation and purge = %v, want the kept snapshot to open", err)
	}
	defer func() { _ = h2.StopShard(recordSyncShard) }()
	if !sm.recoverCalled.Load() {
		t.Fatal("StartShard did not restore the imported snapshot")
	}
}
