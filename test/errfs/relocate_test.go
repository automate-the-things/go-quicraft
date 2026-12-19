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

// Host.RelocateReplica killed at every log write and flush it issues. A
// failed flush under LoseUnsyncedData leaves the medium as a crash at that
// point would; the host is then closed and the replica started again on
// fresh hosts. Whatever the step, the replica starts from the one directory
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
	"os"
	"path/filepath"
	"strings"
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

// relocateKilledAt runs RelocateReplica on a fresh case with the first log
// write, flush or rename at or after op at failing and losing what was not
// flushed. It returns the op count that failed, or 0 when none did.
func relocateKilledAt(t *testing.T, setDataDir bool, at int64) (relocCase, int64) {
	t.Helper()
	c := newRelocCase(t, setDataDir)
	efs := errfs.New(waldb.DefaultFS(), 0, errInjectedIO).
		OnlyOps(errfs.OpWrite, errfs.OpWriteAt, errfs.OpSync, errfs.OpSyncMetadata, errfs.OpRename).
		LoseUnsyncedData().
		Times(0).
		TrackCrash()
	db, err := waldb.Open(c.wal, waldb.WithFS(efs))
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
	// The process dies here: every later log write fails, so the close
	// cannot make durable what the failed step did not.
	_ = h.Close()

	if !fired {
		if callErr != nil || !res.Changed {
			t.Fatalf("RelocateReplica without a fault = %+v, %v; want changed", res, callErr)
		}
		return c, 0
	}
	var inj *errfs.InjectedError
	if !errors.As(callErr, &inj) {
		t.Fatalf("RelocateReplica with a failed log op at %d = %+v, %v; want the injected error", at, res, callErr)
	}
	t.Logf("killed at op %d (%s): %v", inj.OpCount, inj.Operation, callErr)
	return c, inj.OpCount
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
