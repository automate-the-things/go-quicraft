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

//go:build quicraft_errfs

// Host.RelocateReplica killed at every log write and flush it issues: the
// machine loses power at the failed operation (errfs Crash), so neither the
// log's rollback nor the close writes anything after it; the replica is then
// started again on fresh hosts. Whatever the step, the replica starts from the one directory
// the records name, with every value, and a start on the other is refused.
// The destination copy's syncs run on the host's snapshot filesystem, which
// only the package's own tests can replace; TestRelocate_KilledAtEveryDestinationSync
// in pkg kills each of them in turn.

package errfs_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/errfs"
)

const (
	relocShard   uint64 = 1
	relocReplica uint64 = 1
	relocValues         = 8
)

// relocPlace is where a replica's data lives: the host's NodeHostDir and
// the shard's Config.DataDir ("" for the tree under NodeHostDir).
type relocPlace struct {
	node, dataDir string
}

// relocCase is one way to move a replica: from old to new, sharing wal.
type relocCase struct {
	wal      string
	old, new relocPlace
}

// newRelocCase seeds a replica at old, copies its directory to new and
// returns the case. With setDataDir the shard's DataDir moves; without it
// the host's NodeHostDir moves and DataDir stays "".
func newRelocCase(t *testing.T, setDataDir bool) relocCase {
	t.Helper()
	root := t.TempDir()
	c := relocCase{wal: filepath.Join(root, "wal")}
	if setDataDir {
		node := filepath.Join(root, "node")
		c.old = relocPlace{node: node, dataDir: filepath.Join(root, "a")}
		c.new = relocPlace{node: node, dataDir: filepath.Join(root, "b")}
	} else {
		c.old = relocPlace{node: filepath.Join(root, "node")}
		c.new = relocPlace{node: filepath.Join(root, "node.moved")}
	}
	seedRelocReplica(t, c.wal, c.old)
	src, dst := c.old.dataDir, c.new.dataDir
	if !setDataDir {
		src, dst = c.old.node, c.new.node
	}
	if err := copyDir(src, dst); err != nil {
		t.Fatalf("copy %s to %s: %v", src, dst, err)
	}
	return c
}

// newRelocHost opens a plaintext host without transport; db replaces the
// default WAL when it is not nil.
func newRelocHost(t *testing.T, wal, node string, db logdb.LogDB) *quicraft.Host {
	t.Helper()
	cfg := config.HostConfig{
		WALDir:          wal,
		NodeHostDir:     node,
		RaftAddress:     "127.0.0.1:63100",
		ListenAddress:   "127.0.0.1:63100",
		RTTMillisecond:  1,
		DeploymentID:    1,
		ShutdownTimeout: 500 * time.Millisecond,
	}
	opts := []quicraft.HostOption{quicraft.WithoutTransport(), quicraft.WithoutEncryption()}
	if db != nil {
		opts = append(opts, quicraft.WithLogDB(db))
	}
	h, err := quicraft.NewHost(cfg, opts...)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	return h
}

func relocKey(i int) []byte   { return []byte(fmt.Sprintf("k%02d", i)) }
func relocValue(i int) []byte { return []byte(fmt.Sprintf("v%02d", i)) }

// startReloc starts the replica on h with dataDir and waits until it reads.
func startReloc(ctx context.Context, h *quicraft.Host, dataDir string) error {
	members := map[uint64]string{relocReplica: "127.0.0.1:63100"}
	cfg := config.Config{ShardID: relocShard, ReplicaID: relocReplica, DataDir: dataDir}
	if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), cfg); err != nil {
		return err
	}
	for {
		_, _, ready, err := h.ShardReadReady(relocShard)
		if err != nil && !errors.Is(err, quicraft.ErrShardNotReady) {
			return err
		}
		if ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// seedRelocReplica writes five values, snapshots, writes three more and
// closes the host.
func seedRelocReplica(t *testing.T, wal string, p relocPlace) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h := newRelocHost(t, wal, p.node, nil)
	defer closeRelocHost(t, h)
	if err := startReloc(ctx, h, p.dataDir); err != nil {
		t.Fatalf("seed StartShard: %v", err)
	}
	for i := range relocValues {
		cmd, err := kv.EncodePut(relocKey(i), relocValue(i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.SyncPropose(ctx, relocShard, cmd); err != nil {
			t.Fatalf("SyncPropose %d: %v", i, err)
		}
		if i == 4 {
			if _, err := h.SyncRequestSnapshot(ctx, relocShard, quicraft.SnapshotOption{
				CompactionOverhead: 0, OverrideCompactionOverhead: true}); err != nil {
				t.Fatalf("SyncRequestSnapshot: %v", err)
			}
		}
	}
}

func closeRelocHost(t *testing.T, h *quicraft.Host) {
	t.Helper()
	if err := h.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

// assertStartsAt starts the replica at p on a fresh host and reads every
// value.
func assertStartsAt(t *testing.T, wal string, p relocPlace) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h := newRelocHost(t, wal, p.node, nil)
	defer closeRelocHost(t, h)
	if err := startReloc(ctx, h, p.dataDir); err != nil {
		t.Fatalf("StartShard at the recorded place %+v: %v", p, err)
	}
	for i := range relocValues {
		var got interface{}
		var err error
		for attempt := 0; attempt < 200; attempt++ {
			if got, err = h.SyncRead(ctx, relocShard, relocKey(i)); err == nil {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err != nil {
			t.Fatalf("SyncRead %s: %v", relocKey(i), err)
		}
		if b, ok := got.([]byte); !ok || !bytes.Equal(b, relocValue(i)) {
			t.Fatalf("value of %s = %v, want %s", relocKey(i), got, relocValue(i))
		}
	}
}

// assertRefusedAt fails unless a start at p is refused with an error that
// names RelocateReplica.
func assertRefusedAt(t *testing.T, wal string, p relocPlace) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h := newRelocHost(t, wal, p.node, nil)
	defer closeRelocHost(t, h)
	err := startReloc(ctx, h, p.dataDir)
	if err == nil || !strings.Contains(err.Error(), "RelocateReplica") {
		t.Fatalf("StartShard at the unrecorded place %+v = %v, want a refusal naming RelocateReplica", p, err)
	}
}

// crashAtFaultFS is the log's file system in the sweep. The first injected
// fault crashes the machine at that operation, before the error reaches the
// log: errfs Crash drops every write no sync made durable and fails every
// later operation, so the log's own rollback of the failed step, and any
// later write, truncate or sync, cannot change what survives (plan 1706, I6).
type crashAtFaultFS struct {
	efs      *errfs.ErrorFS
	once     sync.Once
	fault    *errfs.InjectedError // the fault the machine crashed at
	crashErr error
	crashed  atomic.Bool
	reached  atomic.Int64 // operations that succeeded after the crash
}

// check crashes the machine on the first injected fault and passes err on.
// A fault after the crash wraps errfs.ErrCrashed, not errInjectedIO.
func (c *crashAtFaultFS) check(err error) error {
	var inj *errfs.InjectedError
	switch {
	case errors.Is(err, errInjectedIO) && errors.As(err, &inj):
		c.once.Do(func() {
			c.fault, c.crashErr = inj, c.efs.Crash()
			c.crashed.Store(true)
		})
	case err == nil && c.crashed.Load():
		c.reached.Add(1)
	}
	return err
}

func (c *crashAtFaultFS) file(f waldb.File, err error) (waldb.File, error) {
	if err != nil {
		return nil, c.check(err)
	}
	base := &crashAtFaultFile{File: f, c: c}
	_, pre := f.(waldb.FilePreAllocator)
	_, meta := f.(waldb.FileMetadataSyncer)
	switch {
	case pre && meta:
		return crashAtFaultPreMetaFile{base}, nil
	case pre:
		return crashAtFaultPreFile{base}, nil
	case meta:
		return crashAtFaultMetaFile{base}, nil
	}
	return base, nil
}

func (c *crashAtFaultFS) OpenFile(name string, flag int, perm fs.FileMode) (waldb.File, error) {
	return c.file(c.efs.OpenFile(name, flag, perm))
}

func (c *crashAtFaultFS) Open(name string) (waldb.File, error) { return c.file(c.efs.Open(name)) }

func (c *crashAtFaultFS) MkdirAll(path string, perm fs.FileMode) error {
	return c.check(c.efs.MkdirAll(path, perm))
}

func (c *crashAtFaultFS) ReadDir(name string) ([]fs.DirEntry, error) {
	e, err := c.efs.ReadDir(name)
	return e, c.check(err)
}

func (c *crashAtFaultFS) Stat(name string) (fs.FileInfo, error) {
	fi, err := c.efs.Stat(name)
	return fi, c.check(err)
}

func (c *crashAtFaultFS) Remove(name string) error { return c.check(c.efs.Remove(name)) }

func (c *crashAtFaultFS) Rename(oldpath, newpath string) error {
	return c.check(c.efs.Rename(oldpath, newpath))
}

// crashAtFaultFile passes every operation of an errfs file through check.
// The wrappers below keep the file's optional capabilities, so the log
// issues the same operations it issues on the errfs file itself.
type crashAtFaultFile struct {
	waldb.File
	c *crashAtFaultFS
}

func (f *crashAtFaultFile) Write(p []byte) (int, error) {
	n, err := f.File.Write(p)
	return n, f.c.check(err)
}

func (f *crashAtFaultFile) WriteAt(p []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(p, off)
	return n, f.c.check(err)
}

func (f *crashAtFaultFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	return n, f.c.check(err)
}

func (f *crashAtFaultFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	return n, f.c.check(err)
}

func (f *crashAtFaultFile) Stat() (fs.FileInfo, error) {
	fi, err := f.File.Stat()
	return fi, f.c.check(err)
}

func (f *crashAtFaultFile) Truncate(size int64) error { return f.c.check(f.File.Truncate(size)) }

func (f *crashAtFaultFile) Seek(offset int64, whence int) (int64, error) {
	n, err := f.File.Seek(offset, whence)
	return n, f.c.check(err)
}

func (f *crashAtFaultFile) Sync() error { return f.c.check(f.File.Sync()) }

func (f *crashAtFaultFile) Close() error { return f.c.check(f.File.Close()) }

func (f *crashAtFaultFile) preAllocate(size int64) error {
	return f.c.check(f.File.(waldb.FilePreAllocator).PreAllocate(size))
}

func (f *crashAtFaultFile) syncMetadata() error {
	return f.c.check(f.File.(waldb.FileMetadataSyncer).SyncMetadata())
}

type crashAtFaultPreFile struct{ *crashAtFaultFile }

func (f crashAtFaultPreFile) PreAllocate(size int64) error { return f.preAllocate(size) }

type crashAtFaultMetaFile struct{ *crashAtFaultFile }

func (f crashAtFaultMetaFile) SyncMetadata() error { return f.syncMetadata() }

type crashAtFaultPreMetaFile struct{ *crashAtFaultFile }

func (f crashAtFaultPreMetaFile) PreAllocate(size int64) error { return f.preAllocate(size) }

func (f crashAtFaultPreMetaFile) SyncMetadata() error { return f.syncMetadata() }

// relocateKilledAt runs RelocateReplica on a fresh case with the power lost
// at the first log write, flush or rename at or after op at: that operation
// fails and the machine crashes at it, so nothing the log does after it
// reaches the files. It returns the op count that failed, or 0 when none did.
func relocateKilledAt(t *testing.T, setDataDir bool, at int64) (relocCase, int64) {
	t.Helper()
	c := newRelocCase(t, setDataDir)
	efs := errfs.New(waldb.DefaultFS(), 0, errInjectedIO).
		OnlyOps(errfs.OpWrite, errfs.OpWriteAt, errfs.OpSync, errfs.OpSyncMetadata, errfs.OpRename).
		LoseUnsyncedData().
		Times(0).
		TrackCrash()
	cfs := &crashAtFaultFS{efs: efs}
	db, err := waldb.Open(c.wal, waldb.WithFS(cfs))
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	h := newRelocHost(t, c.wal, c.new.node, db)
	efs.Reset(at, errInjectedIO)
	res, callErr := h.RelocateReplica(relocShard, relocReplica, c.new.dataDir)
	fired := efs.Fires() > 0
	if !fired {
		// The call returned: the machine loses power at that instant.
		// Crash drops every log write no sync made durable and fails every
		// later operation, so what survives is what the call made durable
		// before it returned, not what the close below would flush (plan
		// 1706, R9, I6).
		efs.Reset(0, errInjectedIO)
		if err := efs.Crash(); err != nil {
			t.Fatalf("power loss at the return: %v", err)
		}
	}
	// The machine is down: every later log operation, the close's
	// included, fails.
	_ = h.Close()

	if !fired {
		if callErr != nil || !res.Changed {
			t.Fatalf("RelocateReplica without a fault = %+v, %v; want changed", res, callErr)
		}
		return c, 0
	}
	if cfs.crashErr != nil {
		t.Fatalf("power loss at op %d: %v", at, cfs.crashErr)
	}
	if n := cfs.reached.Load(); n != 0 {
		t.Fatalf("%d log operations reached the files after the power loss at op %d", n, at)
	}
	var inj *errfs.InjectedError
	if cfs.fault == nil || !errors.As(callErr, &inj) {
		t.Fatalf("RelocateReplica with a failed log op at %d = %+v, %v; want the injected error", at, res, callErr)
	}
	t.Logf("killed at op %d (%s): %v", cfs.fault.OpCount, cfs.fault.Operation, callErr)
	return c, cfs.fault.OpCount
}

// recordsNameNew reports whether the log's records name c's new place, and
// fails unless they name exactly one of the two places.
func recordsNameNew(t *testing.T, c relocCase) bool {
	t.Helper()
	db, err := waldb.Open(c.wal)
	if err != nil {
		t.Fatalf("waldb.Open after the kill: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("close log: %v", err)
		}
	}()
	bs, ok, err := db.GetBootstrap(relocShard, relocReplica)
	if err != nil || !ok {
		t.Fatalf("GetBootstrap after the kill: ok=%v err=%v", ok, err)
	}
	ss, err := db.GetSnapshot(relocShard, relocReplica)
	if err != nil {
		t.Fatalf("GetSnapshot after the kill: %v", err)
	}
	within := func(path, dir string) bool { return strings.HasPrefix(path, dir+string(filepath.Separator)) }
	oldRoot, newRoot := c.old.dataDir, c.new.dataDir
	if oldRoot == "" {
		oldRoot, newRoot = c.old.node, c.new.node
	}
	switch {
	case bs.DataDir == c.old.dataDir && within(ss.Filepath, oldRoot):
		return false
	case bs.DataDir == c.new.dataDir && within(ss.Filepath, newRoot):
		return true
	}
	t.Fatalf("records after the kill name DataDir %q and snapshot %q: neither place", bs.DataDir, ss.Filepath)
	return false
}

// TestRelocate_KilledAtEveryStep: for a moved DataDir and a moved
// NodeHostDir, the call is killed at each log write, flush and rename it
// issues, and once after it returns. Each time the replica starts from the
// place the records name, with every value, and a start on the other place
// is refused.
func TestRelocate_KilledAtEveryStep(t *testing.T) {
	for _, tc := range []struct {
		name       string
		setDataDir bool
	}{{"DataDir", true}, {"EmptyDataDir", false}} {
		t.Run(tc.name, func(t *testing.T) {
			killed, keptNew := 0, 0
			for at := int64(1); ; {
				c, failedOp := relocateKilledAt(t, tc.setDataDir, at)
				if failedOp == 0 {
					// The call finished: the new place is recorded.
					assertRefusedAt(t, c.wal, c.old)
					assertStartsAt(t, c.wal, c.new)
					break
				}
				killed++
				recorded, other := c.old, c.new
				if recordsNameNew(t, c) {
					recorded, other = c.new, c.old
					keptNew++
				}
				assertRefusedAt(t, c.wal, other)
				assertStartsAt(t, c.wal, recorded)
				if failedOp < at || killed > maxSweepOps {
					t.Fatalf("sweep did not advance: at %d failed op %d after %d kills", at, failedOp, killed)
				}
				at = failedOp + 1
			}
			if killed == 0 {
				t.Fatal("no log write or flush of RelocateReplica was ever killed")
			}
			t.Logf("killed at %d steps; %d left the new place recorded", killed, keptNew)
		})
	}
}

// TestRelocate_SuccessSurvivesPowerLossAtReturn pins plan 1706, R9 and I6:
// a RelocateReplica that returned success keeps the new place through a
// power loss at the instant it returns, before the host is closed or
// anything else is synced. A record written but not synced before the
// return is lost by the crash, and the replica would start at the old place.
func TestRelocate_SuccessSurvivesPowerLossAtReturn(t *testing.T) {
	for _, tc := range []struct {
		name       string
		setDataDir bool
	}{{"DataDir", true}, {"EmptyDataDir", false}} {
		t.Run(tc.name, func(t *testing.T) {
			c, failedOp := relocateKilledAt(t, tc.setDataDir, 0)
			if failedOp != 0 {
				t.Fatalf("a call without a fault failed at op %d", failedOp)
			}
			if !recordsNameNew(t, c) {
				t.Fatal("the records name the old place after a power loss at a successful return")
			}
			assertRefusedAt(t, c.wal, c.old)
			assertStartsAt(t, c.wal, c.new)
		})
	}
}

// TestRelocate_LostRecordThenCalledAgain: the relocation record is written
// and then lost with the end of the log, while the original stays. A start at
// the new place is refused, as the records name the old one; a second call
// compares the copy with the snapshot the recovered log names again, and then
// the replica starts at the new place.
func TestRelocate_LostRecordThenCalledAgain(t *testing.T) {
	for _, tc := range []struct {
		name       string
		setDataDir bool
	}{{"DataDir", true}, {"EmptyDataDir", false}} {
		t.Run(tc.name, func(t *testing.T) {
			c := newRelocCase(t, tc.setDataDir)
			before := filepath.Join(t.TempDir(), "wal.before")
			if err := copyDir(c.wal, before); err != nil {
				t.Fatal(err)
			}
			h := newRelocHost(t, c.wal, c.new.node, nil)
			if res, err := h.RelocateReplica(relocShard, relocReplica, c.new.dataDir); err != nil || !res.Changed {
				closeRelocHost(t, h)
				t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
			}
			closeRelocHost(t, h)

			// The end of the log, and with it the record, is lost.
			if err := os.RemoveAll(c.wal); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(before, c.wal); err != nil {
				t.Fatal(err)
			}
			// The original stays: the second call compares the copy
			// with the snapshot the recovered log still names.

			assertRefusedAt(t, c.wal, c.new)
			h = newRelocHost(t, c.wal, c.new.node, nil)
			if res, err := h.RelocateReplica(relocShard, relocReplica, c.new.dataDir); err != nil || !res.Changed {
				closeRelocHost(t, h)
				t.Fatalf("RelocateReplica again = %+v, %v; want changed", res, err)
			}
			closeRelocHost(t, h)
			assertStartsAt(t, c.wal, c.new)
		})
	}
}
