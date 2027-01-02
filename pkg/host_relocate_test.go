// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

const relocateShard, relocateReplica uint64 = 1, 1

// relocateDirs are the directories one relocation test uses, and the
// barrier of an encrypted host (nil for a plaintext one).
type relocateDirs struct {
	wal, node string
	barrier   *seal.Barrier
}

// newRelocateDirs returns fresh WAL and NodeHostDir paths under one root.
func newRelocateDirs(t *testing.T) (string, relocateDirs) {
	t.Helper()
	root := t.TempDir()
	return root, relocateDirs{wal: filepath.Join(root, "wal"), node: filepath.Join(root, "node")}
}

// newRelocateHost opens a host without transport on d: plaintext, or on
// d.barrier when it is set.
func newRelocateHost(t *testing.T, d relocateDirs, opts ...HostOption) *Host {
	t.Helper()
	cfg := testHostConfig(t)
	cfg.WALDir, cfg.NodeHostDir = d.wal, d.node
	enc := WithoutEncryption()
	if d.barrier != nil {
		enc = WithBarrier(d.barrier)
	}
	h, err := NewHost(cfg, append([]HostOption{WithoutTransport(), enc}, opts...)...)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	return h
}

// relocateSM is the state machine of the relocation tests: it records every
// value in order and snapshots them.
func relocateCreate() func(_, _ uint64) interface{} {
	var recoveries atomic.Int64
	return func(_, _ uint64) interface{} { return &rekeyRunbookSM{recoveries: &recoveries} }
}

// relocateShardConfig is the replica's shard config with dataDir.
func relocateShardConfig(dataDir string) config.Config {
	c := testShardConfig(relocateShard, relocateReplica)
	c.DataDir = dataDir
	return c
}

// seedRelocateReplica starts the replica on d with dataDir, proposes, takes
// a snapshot (when snapshot is set), proposes more, and closes the host. It
// returns every value written.
func seedRelocateReplica(t *testing.T, d relocateDirs, dataDir string, snapshot bool) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	members := map[uint64]string{relocateReplica: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, relocateCreate(), relocateShardConfig(dataDir)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, relocateShard)
	var want []string
	propose := func(n int) {
		for range n {
			v := fmt.Sprintf("relocate-%02d", len(want))
			if _, err := h.SyncPropose(ctx, relocateShard, []byte(v)); err != nil {
				t.Fatalf("SyncPropose %q: %v", v, err)
			}
			want = append(want, v)
		}
	}
	propose(5)
	if snapshot {
		if _, err := h.SyncRequestSnapshot(ctx, relocateShard,
			SnapshotOption{CompactionOverhead: 0, OverrideCompactionOverhead: true}); err != nil {
			t.Fatalf("SyncRequestSnapshot: %v", err)
		}
	}
	propose(3)
	return want
}

// startRelocated starts the replica on h with dataDir and, when that
// succeeds, reads its values.
func startRelocated(t *testing.T, h *Host, dataDir string) ([]string, error) {
	t.Helper()
	members := map[uint64]string{relocateReplica: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, relocateCreate(), relocateShardConfig(dataDir)); err != nil {
		return nil, err
	}
	waitForLeader(t, h, relocateShard)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return syncReadRetry(ctx, t, h, relocateShard), nil
}

// assertValues fails unless got equals want.
func assertValues(t *testing.T, got, want []string) {
	t.Helper()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("values = %v, want %v", got, want)
	}
}

// copyTree copies every directory and regular file under src to dst.
func copyTree(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o750)
		}
		if !d.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o600)
	})
	if err != nil {
		t.Fatalf("copy %s to %s: %v", src, dst, err)
	}
}

// countingSnapshotFS records every path the host opens, creates, renames or
// removes through its snapshot filesystem.
type countingSnapshotFS struct {
	osSnapshotFS
	mu    sync.Mutex
	paths []string
}

func (c *countingSnapshotFS) note(p string) {
	c.mu.Lock()
	c.paths = append(c.paths, p)
	c.mu.Unlock()
}

func (c *countingSnapshotFS) OpenFile(name string, flag int, perm fs.FileMode) (snapshotFile, error) {
	c.note(name)
	return c.osSnapshotFS.OpenFile(name, flag, perm)
}

func (c *countingSnapshotFS) Open(name string) (snapshotFile, error) {
	c.note(name)
	return c.osSnapshotFS.Open(name)
}

func (c *countingSnapshotFS) CreateTemp(dir, pattern string) (snapshotFile, error) {
	c.note(dir)
	return c.osSnapshotFS.CreateTemp(dir, pattern)
}

func (c *countingSnapshotFS) MkdirAll(path string, perm fs.FileMode) error {
	c.note(path)
	return c.osSnapshotFS.MkdirAll(path, perm)
}

func (c *countingSnapshotFS) MkdirTemp(dir, pattern string) (string, error) {
	c.note(dir)
	return c.osSnapshotFS.MkdirTemp(dir, pattern)
}

func (c *countingSnapshotFS) Rename(oldpath, newpath string) error {
	c.note(oldpath)
	c.note(newpath)
	return c.osSnapshotFS.Rename(oldpath, newpath)
}

func (c *countingSnapshotFS) Remove(name string) error {
	c.note(name)
	return c.osSnapshotFS.Remove(name)
}

func (c *countingSnapshotFS) RemoveAll(path string) error {
	c.note(path)
	return c.osSnapshotFS.RemoveAll(path)
}

// under returns the recorded paths that lie in dir.
func (c *countingSnapshotFS) under(dir string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, p := range c.paths {
		if p == dir || strings.HasPrefix(p, dir+string(filepath.Separator)) {
			out = append(out, p)
		}
	}
	return out
}

// assertSnapshotOutside fails unless err is *SnapshotOutsideDataDirError.
func assertSnapshotOutside(t *testing.T, err error) {
	t.Helper()
	var so *SnapshotOutsideDataDirError
	if !errors.As(err, &so) {
		t.Fatalf("StartShard = %v, want *SnapshotOutsideDataDirError", err)
	}
	if !errors.Is(err, ErrInvalidOperation) || !strings.Contains(err.Error(), "RelocateReplica") {
		t.Fatalf("refusal %v does not match ErrInvalidOperation or name RelocateReplica", err)
	}
}

// TestStartShard_MovedHostWithoutRelocateIsRefused: a host without DataDir
// snapshots and stops; its NodeHostDir is copied and the old one kept. A
// start on the copy is refused and opens nothing under the old directory,
// again once the old directory is deleted. After RelocateReplica it starts
// from the copy with every value.
func TestStartShard_MovedHostWithoutRelocateIsRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	want := seedRelocateReplica(t, d, "", true)
	moved := relocateDirs{wal: d.wal, node: filepath.Join(root, "node.moved")}
	copyTree(t, d.node, moved.node)

	cfs := &countingSnapshotFS{}
	h := newRelocateHost(t, moved, withSnapshotFS(cfs))
	defer mustCloseHost(t, h)
	_, err := startRelocated(t, h, "")
	assertSnapshotOutside(t, err)
	if got := cfs.under(d.node); len(got) != 0 {
		t.Fatalf("a refused start touched the old directory: %v", got)
	}
	if err := os.RemoveAll(d.node); err != nil {
		t.Fatal(err)
	}
	_, err = startRelocated(t, h, "")
	assertSnapshotOutside(t, err)

	// RelocateReplica holds the copy to the recorded snapshot, which the
	// caller keeps until the replica has started: put the original back.
	copyTree(t, moved.node, d.node)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, "")
	if err != nil {
		t.Fatalf("RelocateReplica: %v", err)
	}
	if !res.Changed || !strings.HasPrefix(res.PreviousSnapshotPath, d.node) ||
		!strings.HasPrefix(res.SnapshotPath, moved.node) {
		t.Fatalf("RelocateReplica = %+v, want a change from %s to %s", res, d.node, moved.node)
	}
	got, err := startRelocated(t, h, "")
	if err != nil {
		t.Fatalf("StartShard after RelocateReplica: %v", err)
	}
	assertValues(t, got, want)
}

// TestRelocate_WALDirInsideOldDirectory: when the log lies inside the old
// directory, or the WALDir is the old snapshot root, the relocated replica's own
// snapshot directory can be removed after the move. The replica and a second
// shard, whose log lies in the same partition, keep every value, with what was
// written after the move; the log stays where it is.
func TestRelocate_WALDirInsideOldDirectory(t *testing.T) {
	// The log puts shards 1 and 17 in its partition shard-1, which has the name
	// of shard 1's snapshot directory.
	const secondShard = relocateShard + waldb.DefaultShardCount
	const oldReplica = "node/snapshots/shard-1/shard-1/replica-1"
	for _, tc := range []struct {
		name             string
		wal              string      // below the test's directory, as all paths here
		newNode          string      // the NodeHostDir after the move; "node" before
		oldData, newData string      // "" for no DataDir
		from, to         string      // the directory copied before the move
		links            [][2]string // symbolic links made before the first start: name, target
		kept             bool        // the guide keeps the old replica directory too
	}{
		{
			name: "NodeHostDir", wal: "node/wal", newNode: "node.moved",
			from: "node", to: "node.moved",
		},
		{
			name: "NodeHostDirStaysInUse", wal: "node/wal", newNode: "node",
			newData: "data", from: "node/snapshots", to: "data",
		},
		{
			name: "DataDir", wal: "data/wal", newNode: "node",
			oldData: "data", newData: "data.moved", from: "data", to: "data.moved",
		},
		{
			name: "WALDirIsSnapshotRootOfNodeHostDir", wal: "node/snapshots", newNode: "node.moved",
			from: "node", to: "node.moved",
		},
		{
			name: "WALDirIsDataDir", wal: "data", newNode: "node",
			oldData: "data", newData: "data.moved", from: "data", to: "data.moved",
		},
		{
			name: "WALDirIsShardDirectory", wal: "data/shard-1", newNode: "node",
			oldData: "data", newData: "data.moved", from: "data", to: "data.moved",
		},
		{
			name: "PartitionLinksElsewhere", wal: "node/wal", newNode: "node",
			newData: "data", from: "node/snapshots", to: "data",
			links: [][2]string{{"node/wal/shard-1", "log"}},
		},
		{
			name: "PartitionLinksIntoReplicaDirectory", wal: "node/wal", newNode: "node",
			newData: "data", from: "node/snapshots", to: "data",
			links: [][2]string{{"node/wal/shard-1", oldReplica}},
			kept:  true,
		},
		{
			name: "WALDirLinksIntoReplicaDirectory", wal: "wal", newNode: "node",
			newData: "data", from: "node/snapshots", to: "data",
			links: [][2]string{{"wal", oldReplica + "/wal"}},
			kept:  true,
		},
		{
			name: "WALDirPassesThroughReplicaDirectory", wal: "wal", newNode: "node",
			newData: "data", from: "node/snapshots", to: "data",
			links: [][2]string{{oldReplica + "/link", "log"}, {"wal", oldReplica + "/link"}},
			kept:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			path := func(rel string) string {
				if rel == "" {
					return ""
				}
				return filepath.Join(root, filepath.FromSlash(rel))
			}
			before := relocateDirs{wal: path(tc.wal), node: path("node")}
			after := relocateDirs{wal: before.wal, node: path(tc.newNode)}
			oldData, newData := path(tc.oldData), path(tc.newData)
			for _, link := range tc.links {
				for _, dir := range []string{filepath.Dir(path(link[0])), path(link[1])} {
					if err := os.MkdirAll(dir, 0o750); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.Symlink(path(link[1]), path(link[0])); err != nil {
					t.Fatal(err)
				}
			}

			startSecond := func(h *Host) []string {
				t.Helper()
				cfg := testShardConfig(secondShard, relocateReplica)
				cfg.DataDir = path("second")
				members := map[uint64]string{relocateReplica: "127.0.0.1:5000"}
				if err := h.StartShard(members, false, relocateCreate(), cfg); err != nil {
					t.Fatalf("StartShard of the second shard: %v", err)
				}
				waitForLeader(t, h, secondShard)
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				return syncReadRetry(ctx, t, h, secondShard)
			}
			propose := func(h *Host, shardID uint64, value string) {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				if _, err := h.SyncPropose(ctx, shardID, []byte(value)); err != nil {
					t.Fatalf("SyncPropose on shard %d: %v", shardID, err)
				}
			}

			want := seedRelocateReplica(t, before, oldData, true)
			func() {
				h := newRelocateHost(t, before)
				defer mustCloseHost(t, h)
				startSecond(h)
				propose(h, secondShard, "second-before")
			}()
			copyTree(t, path(tc.from), path(tc.to))

			func() {
				h := newRelocateHost(t, after)
				defer mustCloseHost(t, h)
				if res, err := h.RelocateReplica(relocateShard, relocateReplica, newData); err != nil || !res.Changed {
					t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
				}
				got, err := startRelocated(t, h, newData)
				if err != nil {
					t.Fatalf("StartShard after RelocateReplica: %v", err)
				}
				assertValues(t, got, want)
				assertValues(t, startSecond(h), []string{"second-before"})
				propose(h, relocateShard, "after-move")
				propose(h, secondShard, "second-after")
			}()
			want = append(want, "after-move")

			removed := engine.ReplicaSnapshotDir(
				shardSnapshotBaseDir(before.node, oldData, relocateShard), relocateShard, relocateReplica)
			if _, err := os.Stat(removed); err != nil {
				t.Fatalf("the old replica directory before its removal: %v", err)
			}
			live := append(logPaths(t, after.wal), after.node, path("second"),
				engine.ReplicaSnapshotDir(
					shardSnapshotBaseDir(after.node, newData, relocateShard), relocateShard, relocateReplica),
				engine.ReplicaSnapshotDir(
					shardSnapshotBaseDir(after.node, path("second"), secondShard), secondShard, relocateReplica))
			kept := anyPathPasses(t, live, removed)
			if kept != tc.kept {
				t.Fatalf("a live path passes through %s: %v, want %v", removed, kept, tc.kept)
			}
			if !kept {
				if err := os.RemoveAll(removed); err != nil {
					t.Fatal(err)
				}
			}

			h := newRelocateHost(t, after)
			defer mustCloseHost(t, h)
			got, err := startRelocated(t, h, newData)
			if err != nil {
				t.Fatalf("StartShard after the cleanup: %v", err)
			}
			assertValues(t, got, want)
			assertValues(t, startSecond(h), []string{"second-before", "second-after"})
		})
	}
}

// logPaths returns the WALDir, every entry in it and every file in these
// entries: the paths the guide of RelocateReplica has an operator check.
func logPaths(t *testing.T, walDir string) []string {
	t.Helper()
	paths := []string{walDir}
	entries, err := os.ReadDir(walDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		partition := filepath.Join(walDir, entry.Name())
		paths = append(paths, partition)
		info, err := os.Stat(partition)
		if err != nil {
			t.Fatal(err)
		}
		if !info.IsDir() {
			continue
		}
		files, err := os.ReadDir(partition)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			// A directory here is no log data: the WALDir is a snapshot root.
			if !file.IsDir() {
				paths = append(paths, filepath.Join(partition, file.Name()))
			}
		}
	}
	return paths
}

// anyPathPasses reports whether one of the paths is dir, lies inside it or
// passes through it, with every symbolic link followed.
func anyPathPasses(t *testing.T, paths []string, dir string) bool {
	t.Helper()
	_, _, target, err := lookupDirectories(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		passed, _, end, err := lookupDirectories(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range append(passed, end) {
			if d == target || pathWithin(d, target) {
				return true
			}
		}
	}
	return false
}

// TestRelocate_EmptyDataDirSecondCallIsUnchanged: after one relocation the
// same call changes nothing, so it can be made before every start.
func TestRelocate_EmptyDataDirSecondCallIsUnchanged(t *testing.T) {
	root, d := newRelocateDirs(t)
	seedRelocateReplica(t, d, "", true)
	moved := relocateDirs{wal: d.wal, node: filepath.Join(root, "node.moved")}
	copyTree(t, d.node, moved.node)
	h := newRelocateHost(t, moved)
	defer mustCloseHost(t, h)
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, ""); err != nil || !res.Changed {
		t.Fatalf("first RelocateReplica = %+v, %v; want changed", res, err)
	}
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, ""); err != nil || res.Changed {
		t.Fatalf("second RelocateReplica = %+v, %v; want unchanged", res, err)
	}
}

// TestRelocate_DataDirMovesReplica: a replica under DataDir A is copied to
// B. A start on B is refused until RelocateReplica; then it starts on B
// with every value, a start on A is refused, and RemoveData removes B's
// tree and leaves A alone.
func TestRelocate_DataDirMovesReplica(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want := seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)

	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	if _, err := startRelocated(t, h, dirB); !errors.As(err, new(*dataDirChangedError)) ||
		!strings.Contains(err.Error(), "RelocateReplica") {
		t.Fatalf("start on B before the call = %v, want *dataDirChangedError naming RelocateReplica", err)
	}
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed || res.PreviousDataDir != dirA {
		t.Fatalf("RelocateReplica = %+v, %v; want changed from %s", res, err, dirA)
	}
	got, err := startRelocated(t, h, dirB)
	if err != nil {
		t.Fatalf("StartShard on B: %v", err)
	}
	assertValues(t, got, want)
	m, err := h.ShardMembership(relocateShard)
	if err != nil {
		t.Fatalf("GetShardMembership: %v", err)
	}
	if len(m.Nodes) != 1 || m.Nodes[relocateReplica] == "" {
		t.Fatalf("membership after relocation = %+v, want replica %d alone", m.Nodes, relocateReplica)
	}
	if err := h.StopReplica(relocateShard, relocateReplica); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}
	waitStopped(t, h)
	if _, err := startRelocated(t, h, dirA); !errors.As(err, new(*dataDirChangedError)) {
		t.Fatalf("start on A after the call = %v, want *dataDirChangedError", err)
	}
	if err := h.SyncRemoveData(context.Background(), relocateShard, relocateReplica); err != nil {
		t.Fatalf("SyncRemoveData: %v", err)
	}
	snapB := engine.ReplicaSnapshotDir(shardSnapshotBaseDir("", dirB, relocateShard), relocateShard, relocateReplica)
	snapA := engine.ReplicaSnapshotDir(shardSnapshotBaseDir("", dirA, relocateShard), relocateShard, relocateReplica)
	if _, err := os.Stat(snapB); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("RemoveData left the relocated tree %s (stat %v)", snapB, err)
	}
	if _, err := os.Stat(snapA); err != nil {
		t.Fatalf("RemoveData touched the old tree %s: %v", snapA, err)
	}
}

// syncRecordFS records, in order, every directory or file synced through it.
// With failAt set, the failAt-th sync after arming fails instead.
type syncRecordFS struct {
	osSnapshotFS
	mu     sync.Mutex
	synced []string
	failAt int
	fired  bool
}

var errInjectedRelocateSync = errors.New("injected destination sync failure")

// arm clears the record and fails the failAt-th sync from here on.
func (f *syncRecordFS) arm(failAt int) {
	f.mu.Lock()
	f.synced, f.failAt, f.fired = nil, failAt, false
	f.mu.Unlock()
}

func (f *syncRecordFS) Open(name string) (snapshotFile, error) {
	file, err := f.osSnapshotFS.Open(name)
	if err != nil {
		return nil, err
	}
	return syncRecordFile{SnapshotFile: file, name: name, fs: f}, nil
}

type syncRecordFile struct {
	engine.SnapshotFile
	name string
	fs   *syncRecordFS
}

func (f syncRecordFile) Sync() error {
	f.fs.mu.Lock()
	f.fs.synced = append(f.fs.synced, f.name)
	fail := len(f.fs.synced) == f.fs.failAt
	if fail {
		f.fs.fired = true
	}
	f.fs.mu.Unlock()
	if fail {
		return errInjectedRelocateSync
	}
	return f.SnapshotFile.Sync()
}

// TestRelocate_SyncsNewDestinationAncestors proves the relocation makes a
// newly created multi-level destination durable: the DataDir and every
// directory above it are synced, deepest first, up to the directory it shares
// with the host's own directory, whose entry is already durable.
func TestRelocate_SyncsNewDestinationAncestors(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	x := filepath.Join(root, "x")
	y := filepath.Join(x, "y")
	dirB := filepath.Join(y, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)

	rfs := &syncRecordFS{}
	h := newRelocateHost(t, d, withSnapshotFS(rfs))
	defer mustCloseHost(t, h)
	rfs.mu.Lock()
	rfs.synced = nil
	rfs.mu.Unlock()
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed {
		t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
	}
	rfs.mu.Lock()
	synced := slices.Clone(rfs.synced)
	rfs.mu.Unlock()
	last := -1
	for _, dir := range []string{dirB, y, x, root} {
		i := slices.Index(synced, dir)
		if i < 0 {
			t.Fatalf("RelocateReplica did not sync %s; synced %v", dir, synced)
		}
		if i < last {
			t.Fatalf("%s synced before a directory below it; synced %v", dir, synced)
		}
		last = i
	}
	if slices.Contains(synced, filepath.Dir(root)) {
		t.Fatalf("RelocateReplica synced %s, above the directory the destination shares with NodeHostDir", filepath.Dir(root))
	}
}

// TestRelocate_RepairRecreatedDataDirSyncsAncestors drives the repair of
// split records (plan 1706, R8, I5): the bootstrap names B while the
// snapshot is still in A, and B, with the directories above it, is created
// only for the repair. The anchor of the ancestor syncs is the tree that
// holds the recorded snapshot, A, so every directory from B up to the one B
// shares with A is synced before the record; an anchor of B (the recorded
// DataDir) syncs none of them, and a power cut could lose B's entry while
// the record names it.
func TestRelocate_RepairRecreatedDataDirSyncsAncestors(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	x := filepath.Join(root, "x")
	y := filepath.Join(x, "y")
	dirB := filepath.Join(y, "b")
	seedRelocateReplica(t, d, dirA, true)

	rfs := &syncRecordFS{}
	h := newRelocateHost(t, d, withSnapshotFS(rfs))
	defer mustCloseHost(t, h)
	ss, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if err := h.logdb.RelocateNode(relocateShard, relocateReplica, dirB, ss.Filepath); err != nil {
		t.Fatalf("split the records: %v", err)
	}
	copyTree(t, dirA, dirB)

	rfs.mu.Lock()
	rfs.synced = nil
	rfs.mu.Unlock()
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed {
		t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
	}
	rfs.mu.Lock()
	synced := slices.Clone(rfs.synced)
	rfs.mu.Unlock()
	last := -1
	for _, dir := range []string{dirB, y, x, root} {
		i := slices.Index(synced, dir)
		if i < 0 {
			t.Fatalf("the repair did not sync %s; synced %v", dir, synced)
		}
		if i < last {
			t.Fatalf("%s synced before a directory below it; synced %v", dir, synced)
		}
		last = i
	}
	if slices.Contains(synced, filepath.Dir(root)) {
		t.Fatalf("the repair synced %s, above the directory B shares with A", filepath.Dir(root))
	}
}

// TestRelocate_WithoutSnapshotSyncsNewRootAncestors: a replica without a
// snapshot moves its DataDir alone. The record then names a DataDir created
// two levels below an existing directory, so the new root and every directory
// above it, up to the one it shares with the original, are synced, deepest
// first, before the record.
func TestRelocate_WithoutSnapshotSyncsNewRootAncestors(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	x := filepath.Join(root, "x")
	y := filepath.Join(x, "y")
	dirB := filepath.Join(y, "b")
	seedRelocateReplica(t, d, dirA, false)
	if err := os.MkdirAll(dirB, 0o750); err != nil {
		t.Fatal(err)
	}

	rfs := &syncRecordFS{}
	h := newRelocateHost(t, d, withSnapshotFS(rfs))
	defer mustCloseHost(t, h)
	rfs.arm(0)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed || res.SnapshotPath != "" {
		t.Fatalf("RelocateReplica = %+v, %v; want changed without a snapshot", res, err)
	}
	rfs.mu.Lock()
	synced := slices.Clone(rfs.synced)
	rfs.mu.Unlock()
	last := -1
	for _, dir := range []string{dirB, y, x, root} {
		i := slices.Index(synced, dir)
		if i < 0 {
			t.Fatalf("RelocateReplica did not sync %s; synced %v", dir, synced)
		}
		if i < last {
			t.Fatalf("%s synced before a directory below it; synced %v", dir, synced)
		}
		last = i
	}
	if slices.Contains(synced, filepath.Dir(root)) {
		t.Fatalf("RelocateReplica synced %s, above the directory the new root shares with the original", filepath.Dir(root))
	}
	if bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica); err != nil || !ok || bs.DataDir != dirB {
		t.Fatalf("bootstrap after the call = %+v, %v, %v; want DataDir %s", bs, ok, err, dirB)
	}
}

// TestRelocate_WithoutSnapshotAncestorSyncFailureRefused: without a snapshot,
// a failed sync of the directory holding the new root's top level refuses the
// call before the record.
func TestRelocate_WithoutSnapshotAncestorSyncFailureRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "x", "y", "b")
	seedRelocateReplica(t, d, dirA, false)
	if err := os.MkdirAll(dirB, 0o750); err != nil {
		t.Fatal(err)
	}

	h := newRelocateHost(t, d, withSnapshotFS(parentSyncFailFS{dir: root}))
	defer mustCloseHost(t, h)
	_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, errInjectedRelocateParentSync) || re.Path != root {
		t.Fatalf("RelocateReplica = %v, want *RelocateReplicaError on %s wrapping the sync failure", err, root)
	}
	bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s unchanged", bs, ok, err, dirA)
	}
}

// TestRelocate_AncestorSyncFailureRefused: with a destination created two
// levels below an existing directory, a failed sync of that directory, which
// holds the new top level's entry, refuses the call before the record.
func TestRelocate_AncestorSyncFailureRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "x", "y", "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)

	h := newRelocateHost(t, d, withSnapshotFS(parentSyncFailFS{dir: root}))
	defer mustCloseHost(t, h)
	_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, errInjectedRelocateParentSync) || re.Path != root {
		t.Fatalf("RelocateReplica = %v, want *RelocateReplicaError on %s wrapping the sync failure", err, root)
	}
	bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s unchanged", bs, ok, err, dirA)
	}
}

// TestRelocate_EmptyDataDirSyncsNewNodeHostDirAncestors: a host whose
// NodeHostDir was copied under new directories before it opened relocates a
// replica without DataDir, so the new root is NodeHostDir itself. The call
// syncs every directory above it, deepest first, up to the one it shares with
// the original; a failed sync there refuses the call and leaves the records.
func TestRelocate_EmptyDataDirSyncsNewNodeHostDirAncestors(t *testing.T) {
	root, d := newRelocateDirs(t)
	seedRelocateReplica(t, d, "", true)
	m := filepath.Join(root, "m")
	n := filepath.Join(m, "n")
	moved := relocateDirs{wal: d.wal, node: filepath.Join(n, "node")}
	copyTree(t, d.node, moved.node)

	rfs := &syncRecordFS{}
	h := newRelocateHost(t, moved, withSnapshotFS(rfs))
	rfs.mu.Lock()
	rfs.synced = nil
	rfs.mu.Unlock()
	res, err := h.RelocateReplica(relocateShard, relocateReplica, "")
	mustCloseHost(t, h)
	if err != nil || !res.Changed {
		t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
	}
	rfs.mu.Lock()
	synced := slices.Clone(rfs.synced)
	rfs.mu.Unlock()
	last := -1
	for _, dir := range []string{moved.node, n, m, root} {
		i := slices.Index(synced, dir)
		if i < 0 {
			t.Fatalf("RelocateReplica did not sync %s; synced %v", dir, synced)
		}
		if i < last {
			t.Fatalf("%s synced before a directory below it; synced %v", dir, synced)
		}
		last = i
	}
	if slices.Contains(synced, filepath.Dir(root)) {
		t.Fatalf("RelocateReplica synced %s, above the directory the new NodeHostDir shares with the old one", filepath.Dir(root))
	}

	root2, d2 := newRelocateDirs(t)
	seedRelocateReplica(t, d2, "", true)
	m2 := filepath.Join(root2, "m")
	moved2 := relocateDirs{wal: d2.wal, node: filepath.Join(m2, "n", "node")}
	copyTree(t, d2.node, moved2.node)
	h2 := newRelocateHost(t, moved2, withSnapshotFS(parentSyncFailFS{dir: m2}))
	defer mustCloseHost(t, h2)
	_, err = h2.RelocateReplica(relocateShard, relocateReplica, "")
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, errInjectedRelocateParentSync) || re.Path != m2 {
		t.Fatalf("RelocateReplica = %v, want *RelocateReplicaError on %s wrapping the sync failure", err, m2)
	}
	ss, err := h2.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil || !strings.HasPrefix(ss.Filepath, d2.node+string(filepath.Separator)) {
		t.Fatalf("snapshot record after the refusal = %q, %v; want it under %s", ss.Filepath, err, d2.node)
	}
}

// TestRelocate_KilledAtEveryDestinationSync fails each sync of the
// destination in turn: every one refuses the call with the record unchanged,
// so none comes after the record. The call that completes has synced both
// snapshot files and every directory from the snapshot up to the one the
// destination shares with NodeHostDir.
func TestRelocate_KilledAtEveryDestinationSync(t *testing.T) {
	for at := 1; ; at++ {
		root, d := newRelocateDirs(t)
		dirA := filepath.Join(root, "a")
		dirB := filepath.Join(root, "x", "b")
		seedRelocateReplica(t, d, dirA, true)
		copyTree(t, dirA, dirB)
		rfs := &syncRecordFS{}
		h := newRelocateHost(t, d, withSnapshotFS(rfs))
		rfs.arm(at)
		res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
		rfs.mu.Lock()
		fired, synced := rfs.fired, slices.Clone(rfs.synced)
		rfs.mu.Unlock()
		bs, ok, gerr := h.logdb.GetBootstrap(relocateShard, relocateReplica)
		mustCloseHost(t, h)
		if fired {
			if !errors.Is(err, errInjectedRelocateSync) {
				t.Fatalf("sync %d failed: RelocateReplica = %+v, %v; want the injected error", at, res, err)
			}
			if gerr != nil || !ok || bs.DataDir != dirA {
				t.Fatalf("sync %d failed: bootstrap = %+v, %v, %v; want DataDir %s unchanged", at, bs, ok, gerr, dirA)
			}
			continue
		}
		if err != nil || !res.Changed {
			t.Fatalf("RelocateReplica without a fault = %+v, %v; want changed", res, err)
		}
		if at == 1 {
			t.Fatal("RelocateReplica synced nothing in the destination")
		}
		want := []string{
			filepath.Join(res.SnapshotPath, "snapshot.dat"),
			filepath.Join(res.SnapshotPath, "snapshot.meta"),
		}
		for dir := res.SnapshotPath; dir != root; dir = filepath.Dir(dir) {
			want = append(want, dir)
		}
		want = append(want, root)
		for _, name := range want {
			if !slices.Contains(synced, name) {
				t.Fatalf("RelocateReplica did not sync %s; synced %v", name, synced)
			}
		}
		t.Logf("killed at each of %d destination syncs", at-1)
		return
	}
}

// TestRelocate_SyncsDirectoriesOfLinks: a new path that passes symbolic links
// is durable only when every directory that holds a link, every directory
// between the new root and the first link and every directory above a link's
// target is. Each of them is synced before the record: with each sync failed in
// turn the call is refused and no record changes.
func TestRelocate_SyncsDirectoriesOfLinks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		old, new string // DataDirs below the test's directory; new "" is DataDir ""
		// links are made in order after the copy; a target that does not
		// exist yet takes what lies at the link's place.
		links [][2]string // name, target
		want  []string    // directories below the test's directory
	}{
		{
			name: "ChainToDestinationWithLinkedShardDir", old: "a", new: "x/b",
			links: [][2]string{
				{"x/b", "far/deep/dest"},
				{"mid/hop", "far/deep/dest"},
				{"x/b", "mid/hop"},
				{"far/deep/dest/shard-1", "shards/of/one"},
			},
			want: []string{"far/deep/dest", "far/deep", "far", "mid", "x", "shards/of", "shards", "."},
		},
		{
			// The old path passes the link too, but nothing shows that the
			// link's entry was ever flushed.
			name: "LinkAboveBothDirectories", old: "l/a", new: "l/b",
			links: [][2]string{{"l", "disk/of/l"}},
			want:  []string{"disk/of/l", "disk/of", "disk", "."},
		},
		{
			// The directories between the new root and the link hold the
			// entries on the way to it.
			name: "LinkedReplicaDir", old: "a", new: "x/b",
			links: [][2]string{{"x/b/shard-1/shard-1/replica-1", "far/replica"}},
			want:  []string{"x/b/shard-1/shard-1", "x/b/shard-1", "x/b", "x", "far", "."},
		},
		{
			name: "LinkedReplicaDirUnderNodeHostDir", old: "a", new: "",
			links: [][2]string{{"node/snapshots/shard-1/shard-1/replica-1", "far/replica"}},
			want:  []string{"node/snapshots/shard-1/shard-1", "node/snapshots/shard-1", "node/snapshots", "node", "far", "."},
		},
	} {
		for _, snapshot := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/snapshot=%t", tc.name, snapshot), func(t *testing.T) {
				root, d := newRelocateDirs(t)
				old, dataDir := filepath.Join(root, tc.old), ""
				newTree := filepath.Join(d.node, "snapshots")
				if tc.new != "" {
					dataDir = filepath.Join(root, tc.new)
					newTree = dataDir
				}
				seedRelocateReplica(t, d, old, snapshot)
				if err := os.MkdirAll(engine.ReplicaSnapshotDir(
					shardSnapshotBaseDir(d.node, old, relocateShard), relocateShard, relocateReplica), 0o750); err != nil {
					t.Fatal(err)
				}
				copyTree(t, old, newTree)
				for _, l := range tc.links {
					name, target := filepath.Join(root, l[0]), filepath.Join(root, l[1])
					for _, dir := range []string{filepath.Dir(name), filepath.Dir(target)} {
						if err := os.MkdirAll(dir, 0o750); err != nil {
							t.Fatal(err)
						}
					}
					if _, err := os.Lstat(target); errors.Is(err, fs.ErrNotExist) {
						if err := os.Rename(name, target); err != nil {
							t.Fatal(err)
						}
					} else if err := os.RemoveAll(name); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(target, name); err != nil {
						t.Fatal(err)
					}
				}

				rfs := &syncRecordFS{}
				h := newRelocateHost(t, d, withSnapshotFS(rfs))
				defer mustCloseHost(t, h)
				_, recorded := relocateRecords(t, h)
				var synced []string
				for at := 1; ; at++ {
					rfs.arm(at)
					res, err := h.RelocateReplica(relocateShard, relocateReplica, dataDir)
					rfs.mu.Lock()
					fired := rfs.fired
					synced = slices.Clone(rfs.synced)
					rfs.mu.Unlock()
					if !fired {
						if err != nil || !res.Changed {
							t.Fatalf("RelocateReplica without a fault = %+v, %v; want changed", res, err)
						}
						break
					}
					var re *RelocateReplicaError
					if !errors.As(err, &re) || !errors.Is(err, errInjectedRelocateSync) {
						t.Fatalf("sync %d (%s) failed: RelocateReplica = %+v, %v; want the injected error", at, synced[at-1], res, err)
					}
					if gotDir, gotSnapshot := relocateRecords(t, h); gotDir != old || gotSnapshot != recorded {
						t.Fatalf("records after sync %d failed = %q, %q; want %q, %q", at, gotDir, gotSnapshot, old, recorded)
					}
				}
				realRoot, err := filepath.EvalSymlinks(root)
				if err != nil {
					t.Fatal(err)
				}
				for _, dir := range tc.want {
					if want := filepath.Join(realRoot, filepath.FromSlash(dir)); !slices.Contains(synced, want) {
						t.Errorf("RelocateReplica did not sync %s; synced %v", want, synced)
					}
				}
			})
		}
	}
}

// TestRelocate_NestedNodeHostDirsRefused: with an empty DataDir the trees
// compared are NodeHostDir/snapshots, which do not nest when one NodeHostDir
// lies in the other. Removing the old NodeHostDir once the replica caught up
// would remove the new one, so the call is refused and no record changes.
func TestRelocate_NestedNodeHostDirsRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	seedRelocateReplica(t, d, "", true)
	staged := filepath.Join(root, "staged")
	copyTree(t, d.node, staged)
	inner := relocateDirs{wal: d.wal, node: filepath.Join(d.node, "inner")}
	if err := os.Rename(staged, inner.node); err != nil {
		t.Fatal(err)
	}
	h := newRelocateHost(t, inner)
	defer mustCloseHost(t, h)
	before, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.RelocateReplica(relocateShard, relocateReplica, "")
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("RelocateReplica into a NodeHostDir inside the old one = %v, want *RelocateReplicaError matching ErrInvalidOperation", err)
	}
	after, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil || after.Filepath != before.Filepath {
		t.Fatalf("snapshot record after the refusal = %q, %v; want %q", after.Filepath, err, before.Filepath)
	}
}

// TestRelocate_RelativeNodeHostDirNestedRefused: a host opened with a
// relative NodeHostDir refuses a DataDir inside it named by an absolute
// path, as it refuses one named relative to the same directory; a sibling
// directory is still accepted.
func TestRelocate_RelativeNodeHostDirNestedRefused(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	d := relocateDirs{wal: filepath.Join(root, "wal"), node: "node"}
	seedRelocateReplica(t, d, "", true)
	inside := filepath.Join(root, "node", "copy")
	sibling := filepath.Join(root, "copy")
	copyTree(t, filepath.Join(d.node, "snapshots"), inside)
	copyTree(t, filepath.Join(d.node, "snapshots"), sibling)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	before, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.RelocateReplica(relocateShard, relocateReplica, inside)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("RelocateReplica into %s inside the relative NodeHostDir = %v, want *RelocateReplicaError matching ErrInvalidOperation", inside, err)
	}
	after, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil || after.Filepath != before.Filepath {
		t.Fatalf("snapshot record after the refusal = %q, %v; want %q", after.Filepath, err, before.Filepath)
	}
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, sibling); err != nil || !res.Changed {
		t.Fatalf("RelocateReplica into the sibling %s = %+v, %v; want changed", sibling, res, err)
	}
}

// TestRelocate_RelativeNodeHostDirSameDirectory: a host opened with a relative
// NodeHostDir accepts the absolute name of the snapshots/ directory the
// replica already lies in, with and without a bootstrap record stating that
// name: one directory does not lie inside itself. A directory inside it is
// still refused.
func TestRelocate_RelativeNodeHostDirSameDirectory(t *testing.T) {
	for _, tc := range []struct {
		name   string
		legacy bool
	}{
		{"WithoutBootstrap", true},
		{"BootstrapNamesAbsolutePath", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			t.Chdir(root)
			d := relocateDirs{wal: filepath.Join(root, "wal"), node: "node"}
			seedRelocateReplica(t, d, "", true)
			same := filepath.Join(root, "node", "snapshots")
			inner := filepath.Join(same, "inner")
			if err := os.Mkdir(inner, 0o750); err != nil {
				t.Fatal(err)
			}

			wal, err := waldb.Open(d.wal)
			if err != nil {
				t.Fatalf("waldb.Open: %v", err)
			}
			w := &legacyBootstrapLogDB{LogDB: wal}
			h := newRelocateHost(t, d, WithLogDB(w))
			defer mustCloseHost(t, h)
			before, err := w.GetSnapshot(relocateShard, relocateReplica)
			if err != nil {
				t.Fatal(err)
			}
			if tc.legacy {
				w.hide()
			} else if err := w.RelocateNode(relocateShard, relocateReplica, same, before.Filepath); err != nil {
				t.Fatalf("RelocateNode: %v", err)
			}

			var re *RelocateReplicaError
			if res, err := h.RelocateReplica(relocateShard, relocateReplica, inner); !errors.As(err, &re) || !errors.Is(err, ErrInvalidOperation) {
				t.Fatalf("RelocateReplica into %s inside the old tree = %+v, %v; want *RelocateReplicaError matching ErrInvalidOperation", inner, res, err)
			}
			if _, err := h.RelocateReplica(relocateShard, relocateReplica, same); err != nil {
				t.Fatalf("RelocateReplica to %s, the replica's own directory: %v", same, err)
			}
			after, err := w.GetSnapshot(relocateShard, relocateReplica)
			if err != nil {
				t.Fatal(err)
			}
			if one, err := h.sameDirectory(before.Filepath, after.Filepath); err != nil || !one {
				t.Fatalf("snapshot record moved from %q to %q (same directory %v, %v)", before.Filepath, after.Filepath, one, err)
			}
			if err := h.refuseDataDirChange(relocateShard, relocateReplica, same); err != nil {
				t.Fatalf("start check on %s after the call: %v", same, err)
			}
		})
	}
}

// TestRelocate_NodeHostDirAndItsSnapshotsDirRefused changes the recorded
// DataDir between the NodeHostDir ("") and the snapshots directory in it. The
// snapshot tree is the same directory either way, so removing the old
// directory after the call would remove the live data: both are refused.
func TestRelocate_NodeHostDirAndItsSnapshotsDirRefused(t *testing.T) {
	for _, tc := range []struct {
		name         string
		snapshot     bool
		relativeNode bool // the snapshot is recorded under the relative NodeHostDir
		toSnapshots  bool // from "" to the snapshots directory, else the reverse
	}{
		{name: "SnapshotsDirToNodeHostDir", snapshot: true},
		{name: "SnapshotsDirToNodeHostDirWithoutSnapshot"},
		{name: "SnapshotsDirToRelativeNodeHostDir", snapshot: true, relativeNode: true},
		{name: "NodeHostDirToSnapshotsDir", snapshot: true, toSnapshots: true},
		{name: "NodeHostDirToSnapshotsDirWithoutSnapshot", toSnapshots: true},
		{name: "RelativeNodeHostDirToSnapshotsDir", snapshot: true, relativeNode: true, toSnapshots: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			t.Chdir(root)
			d := relocateDirs{wal: filepath.Join(root, "wal"), node: filepath.Join(root, "node")}
			if tc.relativeNode {
				d.node = "node"
			}
			seedRelocateReplica(t, d, "", tc.snapshot)
			snapshots := filepath.Join(root, "node", "snapshots")
			if err := os.MkdirAll(snapshots, 0o750); err != nil {
				t.Fatal(err)
			}
			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			recordedSnapshot := func() string {
				ss, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
				if err != nil && (tc.snapshot || !errors.Is(err, logdb.ErrNoSnapshot)) {
					t.Fatalf("GetSnapshot: %v", err)
				}
				return ss.Filepath
			}
			before := recordedSnapshot()
			from, to := snapshots, ""
			if tc.toSnapshots {
				from, to = "", snapshots
			} else if err := h.logdb.RelocateNode(relocateShard, relocateReplica, snapshots, before); err != nil {
				t.Fatalf("RelocateNode: %v", err)
			}

			res, err := h.RelocateReplica(relocateShard, relocateReplica, to)
			var re *RelocateReplicaError
			if !errors.As(err, &re) || !errors.Is(err, ErrInvalidOperation) {
				t.Fatalf("RelocateReplica from %q to %q = %+v, %v; want *RelocateReplicaError matching ErrInvalidOperation", from, to, res, err)
			}
			if after := recordedSnapshot(); after != before {
				t.Fatalf("snapshot record after the refusal = %q, want %q", after, before)
			}
			bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
			if err != nil || !ok || bs.DataDir != from {
				t.Fatalf("bootstrap DataDir after the refusal = %q, %v, %v; want %q", bs.DataDir, ok, err, from)
			}
		})
	}
}

// relocateRecords returns the DataDir and the snapshot path the log records
// for the relocation tests' replica ("" for a record that does not exist).
func relocateRecords(t *testing.T, h *Host) (dataDir, snapshot string) {
	t.Helper()
	bs, _, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetBootstrap: %v", err)
	}
	ss, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil && !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Fatalf("GetSnapshot: %v", err)
	}
	return bs.DataDir, ss.Filepath
}

// assertRelocateRefused relocates the replica to dataDir and wants a refusal
// matching ErrInvalidOperation that leaves both records as they were.
func assertRelocateRefused(t *testing.T, h *Host, dataDir string) {
	t.Helper()
	wantDataDir, wantSnapshot := relocateRecords(t, h)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dataDir)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrInvalidOperation) {
		t.Errorf("RelocateReplica from %q (snapshot %q) to %q = %+v, %v; want *RelocateReplicaError matching ErrInvalidOperation",
			wantDataDir, wantSnapshot, dataDir, res, err)
	}
	if gotDataDir, gotSnapshot := relocateRecords(t, h); gotDataDir != wantDataDir || gotSnapshot != wantSnapshot {
		t.Errorf("records after the refusal = %q, %q; want %q, %q", gotDataDir, gotSnapshot, wantDataDir, wantSnapshot)
	}
}

// TestRelocate_WithoutSnapshotNestedWithNodeHostDirRefused: a replica with
// the recorded DataDir "" and no snapshot ran in the host's NodeHostDir, so a
// DataDir inside that directory, or one holding it, is refused: removing the
// NodeHostDir later would remove the snapshots the replica takes there.
// foldNameFS is a snapshot filesystem on which the names of one directory
// entry, real and alias, reach one directory, as two spellings do on a
// case-insensitive filesystem.
type foldNameFS struct {
	osSnapshotFS
	parent, real, alias string
}

func (f foldNameFS) fold(name string) string {
	alias := filepath.Join(f.parent, f.alias)
	if name == alias || pathWithin(name, alias) {
		return filepath.Join(f.parent, f.real) + name[len(alias):]
	}
	return name
}

func (f foldNameFS) Stat(name string) (fs.FileInfo, error) {
	return f.osSnapshotFS.Stat(f.fold(name))
}

func (f foldNameFS) Open(name string) (snapshotFile, error) {
	return f.osSnapshotFS.Open(f.fold(name))
}

// TestRelocate_SnapshotsDirBySecondNameRefused: a replica with the recorded
// DataDir "" is not relocated to the snapshots directory of its NodeHostDir,
// whatever name reaches that directory: nothing was copied, and removing the
// NodeHostDir would remove the live data.
func TestRelocate_SnapshotsDirBySecondNameRefused(t *testing.T) {
	symlink := func(t *testing.T, target, name string) {
		t.Helper()
		if err := os.Symlink(target, name); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name string
		// arrange returns the second name of node/snapshots and the
		// filesystem of the host.
		arrange func(t *testing.T, root, node string) (string, snapshotFS)
	}{
		{"LinkToNodeHostDir", func(t *testing.T, root, node string) (string, snapshotFS) {
			link := filepath.Join(root, "link")
			symlink(t, node, link)
			return filepath.Join(link, "snapshots"), osSnapshotFS{}
		}},
		{"LinkToSnapshotsDir", func(t *testing.T, root, node string) (string, snapshotFS) {
			link := filepath.Join(root, "link")
			symlink(t, filepath.Join(node, "snapshots"), link)
			return link, osSnapshotFS{}
		}},
		{"SnapshotsDirIsALink", func(t *testing.T, root, node string) (string, snapshotFS) {
			snapshots, disk := filepath.Join(node, "snapshots"), filepath.Join(root, "disk")
			if err := os.Rename(snapshots, disk); err != nil {
				t.Fatal(err)
			}
			symlink(t, disk, snapshots)
			return disk, osSnapshotFS{}
		}},
		{"OtherCase", func(_ *testing.T, root, _ string) (string, snapshotFS) {
			return filepath.Join(root, "Node", "snapshots"), foldNameFS{parent: root, real: "node", alias: "Node"}
		}},
	} {
		for _, snapshot := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/snapshot=%t", tc.name, snapshot), func(t *testing.T) {
				root, d := newRelocateDirs(t)
				seedRelocateReplica(t, d, "", snapshot)
				if err := os.MkdirAll(filepath.Join(d.node, "snapshots"), 0o750); err != nil {
					t.Fatal(err)
				}
				second, fsys := tc.arrange(t, root, d.node)
				h := newRelocateHost(t, d, withSnapshotFS(fsys))
				defer mustCloseHost(t, h)
				assertRelocateRefused(t, h, second)
			})
		}
	}
}

// statFailPathFS fails Stat of one name with an error other than "does not
// exist".
type statFailPathFS struct {
	osSnapshotFS
	name string
}

func (f statFailPathFS) Stat(name string) (fs.FileInfo, error) {
	if name == f.name {
		return nil, errStatInjected
	}
	return f.osSnapshotFS.Stat(name)
}

// TestRelocate_DirectoryLookupFailureRefused: a directory whose identity
// cannot be read may be the old one, so the call refuses.
func TestRelocate_DirectoryLookupFailureRefused(t *testing.T) {
	for _, name := range []string{"a", "x"} { // the old root; a parent of the new one
		t.Run(name, func(t *testing.T) {
			root, d := newRelocateDirs(t)
			dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "x", "b")
			seedRelocateReplica(t, d, dirA, false)
			if err := os.MkdirAll(dirB, 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(dirA, 0o750); err != nil {
				t.Fatal(err)
			}
			h := newRelocateHost(t, d, withSnapshotFS(statFailPathFS{name: filepath.Join(root, name)}))
			defer mustCloseHost(t, h)
			_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
			var re *RelocateReplicaError
			if !errors.As(err, &re) || !errors.Is(err, errStatInjected) {
				t.Errorf("RelocateReplica = %v, want *RelocateReplicaError wrapping the lookup failure", err)
			}
			if dataDir, _ := relocateRecords(t, h); dataDir != dirA {
				t.Errorf("recorded DataDir after the refusal = %q, want %q", dataDir, dirA)
			}
		})
	}
}

func TestRelocate_WithoutSnapshotNestedWithNodeHostDirRefused(t *testing.T) {
	for _, tc := range []struct{ name, dataDir string }{
		{"Inside", filepath.Join("above", "node", "tenant")},
		{"Above", "above"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			d := relocateDirs{wal: filepath.Join(root, "wal"), node: filepath.Join(root, "above", "node")}
			seedRelocateReplica(t, d, "", false)
			dataDir := filepath.Join(root, tc.dataDir)
			if err := os.MkdirAll(dataDir, 0o750); err != nil {
				t.Fatal(err)
			}
			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			assertRelocateRefused(t, h, dataDir)
		})
	}
}

// TestRelocate_EmptyDataDirWithoutSnapshotSyncsToFilesystemRoot: nothing
// shows that the entries above a NodeHostDir are durable, so a move away from
// it without a snapshot flushes every directory above the new one.
func TestRelocate_EmptyDataDirWithoutSnapshotSyncsToFilesystemRoot(t *testing.T) {
	root, d := newRelocateDirs(t)
	seedRelocateReplica(t, d, "", false)
	dirB := filepath.Join(root, "x", "b")
	if err := os.MkdirAll(dirB, 0o750); err != nil {
		t.Fatal(err)
	}
	rfs := &syncRecordFS{}
	h := newRelocateHost(t, d, withSnapshotFS(rfs))
	defer mustCloseHost(t, h)
	rfs.arm(0)
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB); err != nil || !res.Changed {
		t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
	}
	rfs.mu.Lock()
	synced := slices.Clone(rfs.synced)
	rfs.mu.Unlock()
	for dir := dirB; ; dir = filepath.Dir(dir) {
		if !slices.Contains(synced, dir) {
			t.Errorf("RelocateReplica did not sync %s; synced %v", dir, synced)
		}
		if dir == filepath.Dir(dir) {
			break
		}
	}
}

// TestRelocate_LegacyNestedNodeHostDirsRefused (plan 1706, R6): a replica
// recorded without a bootstrap and with DataDir "" has its snapshot under the
// original NodeHostDir's snapshots/ tree. The old root is that NodeHostDir,
// derived from the recorded snapshot's tree, not the tree itself: a new
// NodeHostDir inside the original would go when the original is removed, so
// the call is refused. A sibling NodeHostDir is still accepted.
// openRelocateHost opens a host on d; without a bootstrap record (boot false)
// its log hides the replica's, as for a replica that joined before joins were
// recorded.
func openRelocateHost(t *testing.T, d relocateDirs, boot bool) *Host {
	t.Helper()
	wal, err := waldb.Open(d.wal)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	w := &legacyBootstrapLogDB{LogDB: wal}
	if !boot {
		w.hide()
	}
	return newRelocateHost(t, d, WithLogDB(w))
}

// TestRelocate_OldRootAgainstNewDirectory holds every kind of replica record
// against a new directory above, equal to, inside and apart from the old root
// (above/old, the recorded DataDir or the NodeHostDir): a move is accepted
// only when removing the old root leaves the new tree, or when the new name is
// one of the old directory itself.
func TestRelocate_OldRootAgainstNewDirectory(t *testing.T) {
	const refused, changed, unchanged = "refused", "changed", "unchanged"
	targets := []struct {
		name string
		path string // below the test's directory; "" is DataDir ""
		// The outcome for a recorded DataDir and for "", each with a
		// bootstrap record and without one.
		dir, dirNoBoot, empty, emptyNoBoot string
	}{
		{"Above", "above", refused, refused, refused, refused},
		{"Root", "above/old", unchanged, unchanged, refused, refused},
		{"RootBySecondName", "link", changed, changed, refused, refused},
		{"Snapshots", "above/old/snapshots", refused, refused, refused, unchanged},
		{"SnapshotsBySecondName", "link/snapshots", refused, refused, refused, changed},
		{"Inside", "above/old/inner", refused, refused, refused, refused},
		{"InsideBySecondName", "link/inner", refused, refused, refused, refused},
		{"LinkInsideBySecondName", "link/out", refused, refused, refused, refused},
		{"ApartShardLinkedIntoOld", "shardlink", refused, refused, refused, refused},
		{"Apart", "apart", changed, changed, changed, changed},
		{"EmptyDataDir", "", changed, changed, unchanged, unchanged},
	}
	for _, recorded := range []string{"dir", "empty"} {
		for _, snapshot := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/snapshot=%t", recorded, snapshot), func(t *testing.T) {
				root := t.TempDir()
				old := filepath.Join(root, "above", "old")
				d := relocateDirs{wal: filepath.Join(root, "wal"), node: old}
				dataDir, oldTree := "", filepath.Join(old, "snapshots")
				if recorded == "dir" {
					d.node, dataDir, oldTree = filepath.Join(root, "node"), old, old
				}
				seedRelocateReplica(t, d, dataDir, snapshot)
				if err := os.MkdirAll(oldTree, 0o750); err != nil {
					t.Fatal(err)
				}
				copyTree(t, oldTree, filepath.Join(root, "apart"))
				if recorded == "dir" {
					copyTree(t, oldTree, filepath.Join(d.node, "snapshots"))
				}
				for _, dir := range []string{filepath.Join(old, "snapshots"), filepath.Join(old, "inner"), filepath.Join(root, "shardlink")} {
					if err := os.MkdirAll(dir, 0o750); err != nil {
						t.Fatal(err)
					}
				}
				for name, target := range map[string]string{
					"link":              old,
					"above/old/out":     filepath.Join(root, "apart"),
					"shardlink/shard-1": filepath.Join(oldTree, "shard-1"),
				} {
					if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
						t.Fatal(err)
					}
				}
				for _, boot := range []bool{true, false} {
					if !boot && !snapshot {
						continue // the log holds no record of the replica
					}
					h := openRelocateHost(t, d, boot)
					_, recordedSnapshot := relocateRecords(t, h)
					for _, tc := range targets {
						want := tc.dir
						switch {
						case recorded == "empty" && boot:
							want = tc.empty
						case recorded == "empty":
							want = tc.emptyNoBoot
						case !boot:
							want = tc.dirNoBoot
						}
						target := ""
						if tc.path != "" {
							target = filepath.Join(root, filepath.FromSlash(tc.path))
						}
						t.Run(fmt.Sprintf("%s/boot=%t", tc.name, boot), func(t *testing.T) {
							if want == refused {
								assertRelocateRefused(t, h, target)
							} else if res, err := h.RelocateReplica(relocateShard, relocateReplica, target); err != nil || res.Changed != (want == changed) {
								t.Errorf("RelocateReplica to %q = %+v, %v; want %s", target, res, err, want)
							}
						})
						if err := h.logdb.RelocateNode(relocateShard, relocateReplica, dataDir, recordedSnapshot); err != nil {
							t.Fatalf("restore the records: %v", err)
						}
					}
					mustCloseHost(t, h)
				}
			})
		}
	}
}

// TestRelocate_OldTreeGoneWithoutSnapshot: without a snapshot nothing is read
// from the old directory, so a move is accepted when it is gone, by a name
// below a link too, and refused when the new directory would have held it.
func TestRelocate_OldTreeGoneWithoutSnapshot(t *testing.T) {
	root, d := newRelocateDirs(t)
	disk, apart := filepath.Join(root, "disk"), filepath.Join(root, "apart")
	for _, dir := range []string{disk, apart} {
		if err := os.Mkdir(dir, 0o750); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(disk, filepath.Join(root, "link")); err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(root, "link", "old")
	seedRelocateReplica(t, d, old, false)
	if err := os.RemoveAll(old); err != nil {
		t.Fatal(err)
	}
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	assertRelocateRefused(t, h, disk)
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, apart); err != nil || !res.Changed {
		t.Fatalf("RelocateReplica away from a directory that is gone = %+v, %v; want changed", res, err)
	}
}

// TestRelocate_NewTreeReachesIntoOldRootRefused: the roots lie apart, and the
// new tree still leads into a directory that is removed with an old one.
func TestRelocate_NewTreeReachesIntoOldRootRefused(t *testing.T) {
	link := func(t *testing.T, target, name string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(name), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, name); err != nil {
			t.Fatal(err)
		}
	}
	// A host reopened on another NodeHostDir whose snapshots directory is a
	// link into the old one.
	for _, inOld := range []string{"snapshots", "copy"} {
		for _, boot := range []bool{true, false} {
			t.Run(fmt.Sprintf("NodeHostDirLinksTo_%s/boot=%t", inOld, boot), func(t *testing.T) {
				root, d := newRelocateDirs(t)
				seedRelocateReplica(t, d, "", true)
				if inOld == "copy" {
					copyTree(t, filepath.Join(d.node, "snapshots"), filepath.Join(d.node, "copy"))
				}
				moved := relocateDirs{wal: d.wal, node: filepath.Join(root, "moved")}
				link(t, filepath.Join(d.node, inOld), filepath.Join(moved.node, "snapshots"))
				h := openRelocateHost(t, moved, boot)
				defer mustCloseHost(t, h)
				assertRelocateRefused(t, h, "")
			})
		}
	}
	t.Run("SnapshotFilesAreLinks", func(t *testing.T) {
		root, d := newRelocateDirs(t)
		dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
		seedRelocateReplica(t, d, dirA, true)
		h := newRelocateHost(t, d)
		defer mustCloseHost(t, h)
		_, recorded := relocateRecords(t, h)
		rel, err := filepath.Rel(dirA, recorded)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"snapshot.dat", "snapshot.meta"} {
			link(t, filepath.Join(recorded, name), filepath.Join(dirB, rel, name))
		}
		assertRelocateRefused(t, h, dirB)
	})
	// Split records: the snapshot lies in a, the bootstrap record names b (or
	// the NodeHostDir, by ""). Both are old directories.
	for _, dataDir := range []string{"b", ""} {
		t.Run(fmt.Sprintf("InsideRecordedDataDir/%q", dataDir), func(t *testing.T) {
			root, d := newRelocateDirs(t)
			dirA, recorded, named := filepath.Join(root, "a"), "", d.node
			if dataDir != "" {
				recorded = filepath.Join(root, dataDir)
				named = recorded
			}
			seedRelocateReplica(t, d, dirA, true)
			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			_, snapshot := relocateRecords(t, h)
			if err := h.logdb.RelocateNode(relocateShard, relocateReplica, recorded, snapshot); err != nil {
				t.Fatalf("split the records: %v", err)
			}
			inner, apart := filepath.Join(named, "inner"), filepath.Join(root, "apart")
			copyTree(t, dirA, inner)
			copyTree(t, dirA, apart)
			assertRelocateRefused(t, h, inner)
			if res, err := h.RelocateReplica(relocateShard, relocateReplica, apart); err != nil || !res.Changed {
				t.Fatalf("RelocateReplica to a directory apart from both = %+v, %v; want changed", res, err)
			}
		})
	}
}

// TestRelocate_ReplicaDirIsOldRootRefused: the new tree lies apart from the old
// root, but its replica directory is a link to the old root itself, which holds
// the recorded snapshot there too. Removing the old directory would remove the
// replica's directory, so the call is refused and no record changes.
func TestRelocate_ReplicaDirIsOldRootRefused(t *testing.T) {
	for _, snapshot := range []bool{true, false} {
		t.Run(fmt.Sprintf("snapshot=%t", snapshot), func(t *testing.T) {
			root, d := newRelocateDirs(t)
			dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
			seedRelocateReplica(t, d, dirA, snapshot)
			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			if _, recorded := relocateRecords(t, h); snapshot {
				copyTree(t, recorded, filepath.Join(dirA, filepath.Base(recorded)))
			} else if err := os.MkdirAll(dirA, 0o750); err != nil {
				t.Fatal(err)
			}
			replicaDir := engine.ReplicaSnapshotDir(
				shardSnapshotBaseDir(d.node, dirB, relocateShard), relocateShard, relocateReplica)
			if err := os.MkdirAll(filepath.Dir(replicaDir), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(dirA, replicaDir); err != nil {
				t.Fatal(err)
			}
			assertRelocateRefused(t, h, dirB)
		})
	}
}

// TestRelocate_LinkAtEachLevel puts one link at each level of the new tree (the
// DataDir, snapshots/ under the NodeHostDir, the shard directory, the replica
// directory) and leads it to the old root, into it, through it and past it. The
// new tree holds the recorded snapshot in every case. A move is refused when
// the removal of the old root would take the new path away: also when the path
// ends outside the old root but a name on the way to it is looked up inside.
func TestRelocate_LinkAtEachLevel(t *testing.T) {
	levels := []struct {
		name string
		link string // the link, below the test's directory
		rest string // what the link stands for, below a copy of the tree
	}{
		{"DataDir", "new", ""},
		{"Snapshots", "node/snapshots", ""},
		{"ShardDir", "new/shard-1", "shard-1"},
		{"ReplicaDir", "new/shard-1/shard-1/replica-1", "shard-1/shard-1/replica-1"},
	}
	leads := []struct {
		name   string
		target string // of the link, with rest appended
		whole  bool   // target is taken without rest
		// accepted is whether the move is made; atDataDir overrides it for a
		// link at the DataDir.
		accepted, atDataDir bool
	}{
		// A second name of the old root as the DataDir moves nothing, so there
		// is no old directory to remove.
		{name: "ToOldRoot", target: "old", whole: true, atDataDir: true},
		{name: "ToOldRootByLinkInside", target: "old/self", whole: true, atDataDir: true},
		{name: "IntoOldRoot", target: "old/inner"},
		{name: "ThroughLinkInOldRoot", target: "old/out"},
		{name: "ThroughChainOfLinks", target: "chain"},
		{name: "ThroughParentOfOldRoot", target: "old/../apart"},
		{name: "RelativeThroughOldRoot", target: "old/relative"},
		{name: "PastOldRoot", target: "apart", accepted: true, atDataDir: true},
		{name: "PastOldRootByChain", target: "outside", accepted: true, atDataDir: true},
	}
	for _, snapshot := range []bool{true, false} {
		t.Run(fmt.Sprintf("snapshot=%t", snapshot), func(t *testing.T) {
			root, d := newRelocateDirs(t)
			old, apart := filepath.Join(root, "old"), filepath.Join(root, "apart")
			seedRelocateReplica(t, d, old, snapshot)
			if err := os.MkdirAll(engine.ReplicaSnapshotDir(
				shardSnapshotBaseDir(d.node, old, relocateShard), relocateShard, relocateReplica), 0o750); err != nil {
				t.Fatal(err)
			}
			copyTree(t, old, apart)
			copyTree(t, apart, filepath.Join(old, "inner"))
			for _, level := range levels {
				// The old root holds the tree below each level too.
				copyTree(t, filepath.Join(apart, filepath.FromSlash(level.rest)), old)
			}
			for name, target := range map[string]string{
				"old/out":      apart,
				"old/relative": "../apart",
				"old/self":     old,
				"chain":        filepath.Join(root, "hop"),
				"hop":          "old/out",
				"outside":      "apart",
			} {
				if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
					t.Fatal(err)
				}
			}
			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			_, recorded := relocateRecords(t, h)
			for _, level := range levels {
				for _, lead := range leads {
					t.Run(level.name+"/"+lead.name, func(t *testing.T) {
						link := filepath.Join(root, filepath.FromSlash(level.link))
						for _, dir := range []string{filepath.Join(root, "new"), link} {
							if err := os.RemoveAll(dir); err != nil {
								t.Fatal(err)
							}
						}
						if err := os.MkdirAll(filepath.Dir(link), 0o750); err != nil {
							t.Fatal(err)
						}
						// Not filepath.Join: it would take the ".." out of the target.
						target := root + "/" + lead.target
						if level.rest != "" && !lead.whole {
							target += "/" + level.rest
						}
						if err := os.Symlink(target, link); err != nil {
							t.Fatal(err)
						}
						dataDir, accepted := filepath.Join(root, "new"), lead.accepted
						switch level.name {
						case "DataDir":
							accepted = lead.atDataDir
						case "Snapshots":
							dataDir = ""
						}
						if !accepted {
							assertRelocateRefused(t, h, dataDir)
						} else if res, err := h.RelocateReplica(relocateShard, relocateReplica, dataDir); err != nil || !res.Changed {
							t.Errorf("RelocateReplica = %+v, %v; want changed", res, err)
						}
					})
					if err := h.logdb.RelocateNode(relocateShard, relocateReplica, old, recorded); err != nil {
						t.Fatalf("restore the records: %v", err)
					}
				}
			}
		})
	}
}

// TestRelocate_OldPathThroughNewDirectory: an old path that only passes a link
// standing in the new directory, or a second name of the new directory, does not
// refuse the move, since nothing of the new path depends on the old directory.
// Directories that nest, by name or on
// disk, and a new path through the old directory are refused. The old directory
// is the one of the snapshot record, the one of the bootstrap record alone
// ("split": the snapshot lies in a third directory), or both.
func TestRelocate_OldPathThroughNewDirectory(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dirs     []string    // made first, below the test's directory
		links    [][2]string // name, target
		old, new string
		accepted bool
	}{
		{
			name: "ThroughLinkInNew", dirs: []string{"new", "disk/old"},
			links: [][2]string{{"new/out", "disk"}, {"l", "new/out"}},
			old:   "l/old", new: "new", accepted: true,
		},
		{
			name: "OldIsLinkThroughNew", dirs: []string{"new", "disk/old"},
			links: [][2]string{{"new/out", "disk/old"}, {"l", "new/out"}},
			old:   "l", new: "new", accepted: true,
		},
		{
			name: "OldLeadsIntoNew", dirs: []string{"new/real/old"},
			links: [][2]string{{"l", "new/real"}},
			old:   "l/old", new: "new",
		},
		{
			name: "OldIsLinkIntoNew", dirs: []string{"new/real/old"},
			links: [][2]string{{"l", "new/real/old"}},
			old:   "l", new: "new",
		},
		{
			name: "OldInsideNewByText", dirs: []string{"new", "disk/old"},
			links: [][2]string{{"new/out", "disk"}},
			old:   "new/out/old", new: "new",
		},
		{
			name: "OldBelowSecondNameOfNew", dirs: []string{"new", "disk/old"},
			links: [][2]string{{"new/out", "disk"}, {"second", "new"}},
			old:   "second/out/old", new: "new", accepted: true,
		},
		{
			name: "OldInsideSecondNameOfNew", dirs: []string{"new/real/old"},
			links: [][2]string{{"second", "new"}},
			old:   "second/real/old", new: "new",
		},
		{
			name: "OldLeadsIntoNewUnderSecondName", dirs: []string{"disk/real/old"},
			links: [][2]string{{"second", "disk"}, {"l", "disk/real"}},
			old:   "l/old", new: "second",
		},
		{
			name: "NewLeadsIntoOld", dirs: []string{"disk/old/inner"},
			links: [][2]string{{"l", "disk"}, {"n", "disk/old/inner"}},
			old:   "l/old", new: "n",
		},
		{
			name: "NewPassesOld", dirs: []string{"disk/old", "apart"},
			links: [][2]string{{"l", "disk"}, {"disk/old/out", "apart"}, {"n", "disk/old/out"}},
			old:   "l/old", new: "n",
		},
	} {
		for _, records := range []string{"snapshot", "no snapshot", "split"} {
			t.Run(tc.name+"/"+records, func(t *testing.T) {
				root, d := newRelocateDirs(t)
				for _, dir := range tc.dirs {
					if err := os.MkdirAll(filepath.Join(root, dir), 0o750); err != nil {
						t.Fatal(err)
					}
				}
				for _, l := range tc.links {
					if err := os.Symlink(filepath.Join(root, l[1]), filepath.Join(root, l[0])); err != nil {
						t.Fatal(err)
					}
				}
				old, dataDir, stage := filepath.Join(root, tc.old), filepath.Join(root, tc.new), filepath.Join(root, "stage")
				seeded := old
				if records == "split" {
					seeded = filepath.Join(root, "third")
				}
				seedRelocateReplica(t, d, seeded, records != "no snapshot")
				if records != "no snapshot" {
					// copyTree does not follow a link it starts at.
					src, err := filepath.EvalSymlinks(seeded)
					if err != nil {
						t.Fatal(err)
					}
					copyTree(t, src, stage)
					copyTree(t, stage, dataDir)
				}
				h := newRelocateHost(t, d)
				defer mustCloseHost(t, h)
				if records == "split" {
					_, snapshot := relocateRecords(t, h)
					if err := h.logdb.RelocateNode(relocateShard, relocateReplica, old, snapshot); err != nil {
						t.Fatalf("split the records: %v", err)
					}
				}
				if !tc.accepted {
					assertRelocateRefused(t, h, dataDir)
					return
				}
				if res, err := h.RelocateReplica(relocateShard, relocateReplica, dataDir); err != nil || !res.Changed {
					t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
				}
				if got, _ := relocateRecords(t, h); got != dataDir {
					t.Errorf("recorded DataDir = %q, want %q", got, dataDir)
				}
			})
		}
	}
}

// TestLookupDirectories_LinkLimit: a path with as many links as the limit is
// followed to its end; one more, or a link to itself, is refused.
func TestLookupDirectories_LinkLimit(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	end := filepath.Join(root, "end")
	if err := os.MkdirAll(filepath.Join(end, "in"), 0o750); err != nil {
		t.Fatal(err)
	}
	target := "end"
	for i := range maxRelocateLinks + 1 {
		name := fmt.Sprintf("link-%d", i+1)
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
		target = name
	}
	if err := os.Symlink("loop", filepath.Join(root, "loop")); err != nil {
		t.Fatal(err)
	}
	atLimit := filepath.Join(root, fmt.Sprintf("link-%d", maxRelocateLinks), "in")
	dirs, linked, leadsTo, err := lookupDirectories(atLimit)
	if err != nil || len(dirs) == 0 || dirs[len(dirs)-1] != end || len(linked) == 0 || linked[0] != root ||
		leadsTo != filepath.Join(end, "in") {
		t.Errorf("lookupDirectories with %d links = %v, %v, %q, %v; want the last directory %s, the first link in %s and the end in the last directory",
			maxRelocateLinks, dirs, linked, leadsTo, err, end, root)
	}
	for _, name := range []string{fmt.Sprintf("link-%d", maxRelocateLinks+1), "loop"} {
		if dirs, _, _, err := lookupDirectories(filepath.Join(root, name, "in")); !errors.Is(err, ErrInvalidOperation) {
			t.Errorf("lookupDirectories through %s = %v, %v; want ErrInvalidOperation", name, dirs, err)
		}
	}
}

// TestLookupDirectories_StopsAtFile: a path that goes on after a name that is
// not a directory ends there with an error, as a lookup by the system does, and
// the links behind that name are not followed. A path that ends at such a name
// is followed to it, and links before it count.
func TestLookupDirectories_StopsAtFile(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "dir"), 0o750); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{"loop": "loop", "to-file": "file"} {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, target string
		want         error // nil: the path leads to file
	}{
		{"Parent", "file/../loop", syscall.ENOTDIR},
		{"Dot", "file/.", syscall.ENOTDIR},
		{"Separator", "file/", syscall.ENOTDIR},
		{"Name", "file/loop", syscall.ENOTDIR},
		{"ThroughLink", "to-file/../loop", syscall.ENOTDIR},
		{"SeparatorAfterLink", "to-file/", syscall.ENOTDIR},
		{"File", "file", nil},
		{"LinkToFile", "to-file", nil},
		{"AfterDirectory", "dir/../to-file", nil},
		{"CycleAfterDirectory", "dir/../loop", ErrInvalidOperation},
		{"CycleBeforeFile", "loop/../file/..", ErrInvalidOperation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			link := filepath.Join(root, "link-"+tc.name)
			if err := os.Symlink(filepath.FromSlash(tc.target), link); err != nil {
				t.Fatal(err)
			}
			_, _, end, err := lookupDirectories(link)
			if !errors.Is(err, tc.want) {
				t.Fatalf("lookupDirectories through %s = %q, %v; want error %v", tc.target, end, err, tc.want)
			}
			if tc.want == nil && end != file {
				t.Errorf("lookupDirectories through %s leads to %q, want %q", tc.target, end, file)
			}
		})
	}
}

// linkChain makes links in dir that lead to target one after the other and
// returns the last one.
func linkChain(t *testing.T, dir, target string, links int) string {
	t.Helper()
	for i := range links {
		name := filepath.Join(dir, fmt.Sprintf("link-%d", i+1))
		if err := os.Symlink(target, name); err != nil {
			t.Fatal(err)
		}
		target = name
	}
	return target
}

// TestRelocate_TooManyLinksRefused: a new path with more links than the system
// follows, or with a link to itself, is refused with ErrInvalidOperation and
// not with the lookup error of the system, wherever on the path the links
// stand.
func TestRelocate_TooManyLinksRefused(t *testing.T) {
	levels := []struct{ name, link, rest string }{
		{"DataDir", "new", ""},
		{"Snapshots", "node/snapshots", ""},
		{"ShardDir", "new/shard-1", "shard-1"},
		{"ReplicaDir", "new/shard-1/shard-1/replica-1", "shard-1/shard-1/replica-1"},
	}
	for _, records := range []string{"snapshot", "no snapshot", "none"} {
		for _, level := range levels {
			for _, cycle := range []bool{false, true} {
				if records == "none" && level.name == "Snapshots" {
					continue // DataDir "" is where such a replica starts
				}
				t.Run(fmt.Sprintf("%s/%s/cycle=%t", records, level.name, cycle), func(t *testing.T) {
					root, d := newRelocateDirs(t)
					old, apart, links := filepath.Join(root, "old"), filepath.Join(root, "apart"), filepath.Join(root, "links")
					if records != "none" {
						seedRelocateReplica(t, d, old, records == "snapshot")
					}
					for _, dir := range []string{links, engine.ReplicaSnapshotDir(
						shardSnapshotBaseDir(d.node, old, relocateShard), relocateShard, relocateReplica)} {
						if err := os.MkdirAll(dir, 0o750); err != nil {
							t.Fatal(err)
						}
					}
					copyTree(t, old, apart)
					link := filepath.Join(root, filepath.FromSlash(level.link))
					if err := os.MkdirAll(filepath.Dir(link), 0o750); err != nil {
						t.Fatal(err)
					}
					target := link
					if !cycle {
						target = linkChain(t, links, filepath.Join(apart, filepath.FromSlash(level.rest)), maxRelocateLinks)
					}
					if err := os.Symlink(target, link); err != nil {
						t.Fatal(err)
					}
					h := newRelocateHost(t, d)
					defer mustCloseHost(t, h)
					dataDir := filepath.Join(root, "new")
					if level.name == "Snapshots" {
						dataDir = ""
					}
					assertRelocateRefused(t, h, dataDir)
				})
			}
		}
	}
}

// TestRelocate_UnchangedChecksLinks: a call with the DataDir that is already
// recorded refuses a path of the replica with too many links or a link cycle, as
// a move does, and leaves the records. Any other state of the path, a missing
// directory or links behind a regular file too, is no error of a call that
// changes nothing; only NodeHostDir must lead somewhere, for the removal record.
func TestRelocate_UnchangedChecksLinks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dir      string // the recorded DataDir below the test's directory, "" for none
		snapshot bool
		legacy   bool // no bootstrap record
		unknown  bool // the snapshot path is in no known layout
	}{
		{name: "Snapshot", dir: "data", snapshot: true},
		{name: "SnapshotEmptyDataDir", snapshot: true},
		{name: "NoSnapshot", dir: "data"},
		{name: "Legacy", dir: "data", snapshot: true, legacy: true},
		{name: "UnknownLayout", dir: "data", snapshot: true, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Without links above the test's directory the limit is exact.
			root, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			d := relocateDirs{wal: filepath.Join(root, "wal"), node: filepath.Join(root, "node")}
			dataDir, tree := "", filepath.Join(d.node, "snapshots")
			if tc.dir != "" {
				dataDir = filepath.Join(root, tc.dir)
				tree = dataDir
			}
			seedRelocateReplica(t, d, dataDir, tc.snapshot)
			shardDir := shardSnapshotBaseDir(d.node, dataDir, relocateShard)
			if tc.unknown {
				recordUnknownLayout(t, d, dataDir, filepath.Join(shardDir, "elsewhere"))
			}
			replicaDir := engine.ReplicaSnapshotDir(shardDir, relocateShard, relocateReplica)
			if err := os.MkdirAll(replicaDir, 0o750); err != nil {
				t.Fatal(err)
			}
			h := openRelocateHost(t, d, !tc.legacy)
			defer mustCloseHost(t, h)
			paths := map[string]string{"Tree": tree, "ReplicaDir": replicaDir}
			if dataDir == "" {
				// The record of a pending removal is looked up through it too.
				paths["NodeHostDir"] = d.node
			}
			if _, snapshot := relocateRecords(t, h); snapshot != "" {
				paths["SnapshotDir"] = snapshot
				paths["SnapshotData"] = filepath.Join(snapshot, "snapshot.dat")
				paths["SnapshotMeta"] = filepath.Join(snapshot, "snapshot.meta")
			}
			for name, path := range paths {
				for _, state := range []struct {
					name    string
					links   int // on the way to what stood at path, 0 for none
					cycle   bool
					file    bool // the way to the links goes on after a regular file
					refused bool
				}{
					{name: "Missing"},
					{name: "AtLimit", links: maxRelocateLinks},
					{name: "TooMany", links: maxRelocateLinks + 1, refused: true},
					{name: "Cycle", cycle: true, refused: true},
					{name: "TooManyAfterFile", links: maxRelocateLinks + 1, file: true},
				} {
					t.Run(name+"/"+state.name, func(t *testing.T) {
						links, err := os.MkdirTemp(root, "links-")
						if err != nil {
							t.Fatal(err)
						}
						aside := filepath.Join(links, "aside")
						if err := os.Rename(path, aside); err != nil {
							t.Fatal(err)
						}
						defer func() {
							if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
								t.Error(err)
							}
							if err := os.Rename(aside, path); err != nil {
								t.Error(err)
							}
						}()
						target := path
						if state.links > 0 {
							target = linkChain(t, links, aside, state.links-1)
						}
						if state.file {
							if err := os.WriteFile(filepath.Join(links, "file"), nil, 0o600); err != nil {
								t.Fatal(err)
							}
							// Not joined: that would clean the ".." away.
							target = strings.Join([]string{links, "file", "..", filepath.Base(target)}, string(filepath.Separator))
						}
						if state.links > 0 || state.cycle {
							if err := os.Symlink(target, path); err != nil {
								t.Fatal(err)
							}
						}
						if state.refused {
							assertRelocateRefused(t, h, dataDir)
							return
						}
						if state.file && path == d.node {
							// The removal record cannot be looked up, which is
							// no refusal of the links.
							if res, err := h.RelocateReplica(relocateShard, relocateReplica, dataDir); err == nil || errors.Is(err, ErrInvalidOperation) {
								t.Errorf("RelocateReplica = %+v, %v; want the lookup error", res, err)
							}
							return
						}
						if res, err := h.RelocateReplica(relocateShard, relocateReplica, dataDir); err != nil || res.Changed {
							t.Errorf("RelocateReplica = %+v, %v; want unchanged", res, err)
						}
					})
				}
			}
			if res, err := h.RelocateReplica(relocateShard, relocateReplica, dataDir); err != nil || res.Changed {
				t.Errorf("RelocateReplica without links = %+v, %v; want unchanged", res, err)
			}
		})
	}
}

func TestRelocate_LegacyNestedNodeHostDirsRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		nested bool
	}{
		{"Nested", true},
		{"Sibling", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, d := newRelocateDirs(t)
			seedRelocateReplica(t, d, "", true)
			staged := filepath.Join(root, "staged")
			copyTree(t, d.node, staged)
			moved := relocateDirs{wal: d.wal, node: filepath.Join(root, "sibling")}
			if tc.nested {
				moved.node = filepath.Join(d.node, "inner")
			}
			if err := os.Rename(staged, moved.node); err != nil {
				t.Fatal(err)
			}
			wal, err := waldb.Open(d.wal)
			if err != nil {
				t.Fatalf("waldb.Open: %v", err)
			}
			w := &legacyBootstrapLogDB{LogDB: wal}
			w.hide()
			h := newRelocateHost(t, moved, WithLogDB(w))
			defer mustCloseHost(t, h)
			before, err := w.GetSnapshot(relocateShard, relocateReplica)
			if err != nil {
				t.Fatal(err)
			}
			res, err := h.RelocateReplica(relocateShard, relocateReplica, "")
			after, gerr := w.GetSnapshot(relocateShard, relocateReplica)
			if gerr != nil {
				t.Fatal(gerr)
			}
			if !tc.nested {
				if err != nil || !res.Changed || !pathWithin(after.Filepath, moved.node) {
					t.Fatalf("RelocateReplica into a sibling NodeHostDir = %+v, %v (record %q); want changed into %s", res, err, after.Filepath, moved.node)
				}
				return
			}
			var re *RelocateReplicaError
			if !errors.As(err, &re) || !errors.Is(err, ErrInvalidOperation) {
				t.Fatalf("RelocateReplica of a legacy replica into a NodeHostDir inside the old one = %+v, %v; want *RelocateReplicaError matching ErrInvalidOperation", res, err)
			}
			if after.Filepath != before.Filepath {
				t.Fatalf("snapshot record after the refusal = %q, want %q", after.Filepath, before.Filepath)
			}
		})
	}
}

// parentSyncFailFS fails to open one directory, so syncing it fails.
type parentSyncFailFS struct {
	osSnapshotFS
	dir string
}

func (f parentSyncFailFS) Open(name string) (snapshotFile, error) {
	if name == f.dir {
		return nil, errInjectedRelocateParentSync
	}
	return f.osSnapshotFS.Open(name)
}

var errInjectedRelocateParentSync = errors.New("injected parent sync failure")

// TestRelocate_ParentSyncFailureRefused proves a failed sync of the new
// DataDir's parent refuses the call before the record is written.
func TestRelocate_ParentSyncFailureRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)

	h := newRelocateHost(t, d, withSnapshotFS(parentSyncFailFS{dir: root}))
	defer mustCloseHost(t, h)
	_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, errInjectedRelocateParentSync) || re.Path != root {
		t.Fatalf("RelocateReplica = %v, want *RelocateReplicaError on %s wrapping the sync failure", err, root)
	}
	bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s unchanged", bs, ok, err, dirA)
	}
}

// waitStopped waits until the shard has left h.
func waitStopped(t *testing.T, h *Host) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		_, loaded := h.nodes.Load(relocateShard)
		_, closing := h.closingShards.Load(relocateShard)
		if !loaded && !closing {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("shard %d did not stop", relocateShard)
}

// TestRelocate_StaleDirectoryRefused: a new directory without the recorded
// snapshot is refused with ErrRelocateStale and changes no record.
func TestRelocate_StaleDirectoryRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want := seedRelocateReplica(t, d, dirA, true)
	if err := os.MkdirAll(dirB, 0o750); err != nil {
		t.Fatal(err)
	}
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	if _, err := h.RelocateReplica(relocateShard, relocateReplica, dirB); !errors.Is(err, ErrRelocateStale) {
		t.Fatalf("RelocateReplica to an empty directory = %v, want ErrRelocateStale", err)
	}
	got, err := startRelocated(t, h, dirA)
	if err != nil {
		t.Fatalf("StartShard on A after the refusal: %v", err)
	}
	assertValues(t, got, want)
}

// TestRelocate_DamagedSnapshotRefused: a copy whose snapshot fails the
// start's integrity check is refused and changes no record.
func TestRelocate_DamagedSnapshotRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	var dataFile string
	_ = filepath.WalkDir(dirB, func(p string, e fs.DirEntry, _ error) error {
		if e != nil && e.Name() == "snapshot.dat" {
			dataFile = p
		}
		return nil
	})
	data, err := os.ReadFile(dataFile)
	if err != nil || len(data) == 0 {
		t.Fatalf("read %s: %v (len %d)", dataFile, err, len(data))
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(dataFile, data, 0o600); err != nil {
		t.Fatal(err)
	}
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	_, err = h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || errors.Is(err, ErrRelocateStale) {
		t.Fatalf("RelocateReplica to a damaged copy = %v, want an integrity *RelocateReplicaError", err)
	}
	bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s", bs, ok, err, dirA)
	}
}

// TestRelocate_OtherSnapshotSameIndexAndSizeRefused: a destination whose
// snapshot is internally consistent and has the recorded index and size but
// another term (a reused directory from an earlier deployment) does not hold
// the recorded snapshot: the call is refused as stale and changes no record.
func TestRelocate_OtherSnapshotSameIndexAndSizeRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	var metaFile string
	_ = filepath.WalkDir(dirB, func(p string, e fs.DirEntry, _ error) error {
		if e != nil && e.Name() == "snapshot.meta" {
			metaFile = p
		}
		return nil
	})
	data, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatalf("read %s: %v", metaFile, err)
	}
	meta, err := engine.ParseSnapshotMeta(data)
	if err != nil {
		t.Fatalf("parse %s: %v", metaFile, err)
	}
	meta.Term += 7
	if err := os.WriteFile(metaFile, engine.MarshalSnapshotMeta(meta), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := engine.VerifySnapshotArtifact(filepath.Dir(metaFile), filepath.Join(filepath.Dir(metaFile), "snapshot.dat")); err != nil {
		t.Fatalf("the substituted snapshot must stay internally consistent: %v", err)
	}
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	_, err = h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrRelocateStale) {
		t.Fatalf("RelocateReplica to another snapshot of the same index = %v, want a stale *RelocateReplicaError", err)
	}
	bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s", bs, ok, err, dirA)
	}
}

// findNamed returns the path of the file called name under dir.
func findNamed(t *testing.T, dir, name string) string {
	t.Helper()
	var found string
	_ = filepath.WalkDir(dir, func(p string, e fs.DirEntry, _ error) error {
		if e != nil && e.Name() == name {
			found = p
		}
		return nil
	})
	if found == "" {
		t.Fatalf("no %s under %s", name, dir)
	}
	return found
}

// TestRelocate_OtherContentSameIdentityRefused: a destination snapshot with
// the recorded shard, replica, index, term and size, whose own snapshot.meta
// hash matches its data, but whose content differs from the recorded
// snapshot (an earlier deployment's) is refused as stale and changes no
// record.
func TestRelocate_OtherContentSameIdentityRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want := seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	dataFile := findNamed(t, dirB, "snapshot.dat")
	metaFile := filepath.Join(filepath.Dir(dataFile), "snapshot.meta")
	data, err := os.ReadFile(dataFile)
	if err != nil || len(data) == 0 {
		t.Fatalf("read %s: %v (len %d)", dataFile, err, len(data))
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(dataFile, data, 0o600); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := engine.ParseSnapshotMeta(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", metaFile, err)
	}
	meta.DataHash, meta.DataLen, err = engine.HashSnapshotReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(metaFile, engine.MarshalSnapshotMeta(meta), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := engine.VerifySnapshotArtifact(filepath.Dir(dataFile), dataFile); err != nil {
		t.Fatalf("the substituted snapshot must stay internally consistent: %v", err)
	}
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	_, err = h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrRelocateStale) {
		t.Fatalf("RelocateReplica to another snapshot of the same identity = %v, want a stale *RelocateReplicaError", err)
	}
	got, err := startRelocated(t, h, dirA)
	if err != nil {
		t.Fatalf("StartShard on A after the refusal: %v", err)
	}
	assertValues(t, got, want)
}

// TestRelocate_RecordedSnapshotGoneRefused: the recorded snapshot is the
// authority a copy is checked against, so a call made after the original
// directory was deleted is refused and changes no record.
func TestRelocate_RecordedSnapshotGoneRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	if err := os.RemoveAll(dirA); err != nil {
		t.Fatal(err)
	}
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrInvalidOperation) || !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("RelocateReplica without the original = %v, want *RelocateReplicaError matching ErrInvalidOperation and fs.ErrNotExist", err)
	}
	if bs, ok, gerr := h.logdb.GetBootstrap(relocateShard, relocateReplica); gerr != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s", bs, ok, gerr, dirA)
	}
}

// TestRelocate_OtherEpochRefused: a copy whose snapshot.dat matches the
// original but whose snapshot.meta names another encryption epoch is refused
// as stale and changes no record. The purge floor trusts that epoch, so
// accepting it could retire the key the snapshot needs.
func TestRelocate_OtherEpochRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	barrier, strategy := newRekeyRunbookBarrier(ctx, t, "relocate-other-epoch")
	root, d := newRelocateDirs(t)
	d.barrier = barrier
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want := seedRelocateReplica(t, d, dirA, true)
	unsealRekeyRunbookBarrier(ctx, t, barrier, strategy)
	copyTree(t, dirA, dirB)
	dataFile := findNamed(t, dirB, "snapshot.dat")
	metaFile := filepath.Join(filepath.Dir(dataFile), "snapshot.meta")
	raw, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := engine.ParseSnapshotMeta(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", metaFile, err)
	}
	if !meta.EpochRecorded || meta.Epoch == 0 {
		t.Fatalf("seeded snapshot.meta = %+v, want an encrypted snapshot with a recorded epoch", meta)
	}
	meta.Epoch++
	if err := os.WriteFile(metaFile, engine.MarshalSnapshotMeta(meta), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := engine.VerifySnapshotArtifact(filepath.Dir(dataFile), dataFile); err != nil {
		t.Fatalf("the altered snapshot must stay internally consistent: %v", err)
	}
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	_, err = h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrRelocateStale) {
		t.Fatalf("RelocateReplica of a copy naming another epoch = %v, want a stale *RelocateReplicaError", err)
	}
	if bs, ok, gerr := h.logdb.GetBootstrap(relocateShard, relocateReplica); gerr != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s", bs, ok, gerr, dirA)
	}
	got, err := startRelocated(t, h, dirA)
	if err != nil {
		t.Fatalf("StartShard on A after the refusal: %v", err)
	}
	assertValues(t, got, want)
}

// TestRelocate_EpochNotTheRecordedOneRefused: the original's snapshot.meta
// and its copy name the same epoch, but not the one the log records for the
// snapshot. The digest comparison cannot see it, as both files agree; the
// purge-floor scan would trust that epoch once the replica is loaded, so the
// call holds it to the record and refuses before the switch.
func TestRelocate_EpochNotTheRecordedOneRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	barrier, strategy := newRekeyRunbookBarrier(ctx, t, "relocate-epoch-not-recorded")
	root, d := newRelocateDirs(t)
	d.barrier = barrier
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	unsealRekeyRunbookBarrier(ctx, t, barrier, strategy)
	dataFile := findNamed(t, dirA, "snapshot.dat")
	metaFile := filepath.Join(filepath.Dir(dataFile), "snapshot.meta")
	raw, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := engine.ParseSnapshotMeta(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", metaFile, err)
	}
	if !meta.EpochRecorded || meta.Epoch == 0 {
		t.Fatalf("seeded snapshot.meta = %+v, want an encrypted snapshot with a recorded epoch", meta)
	}
	meta.Epoch++
	if err := os.WriteFile(metaFile, engine.MarshalSnapshotMeta(meta), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := engine.VerifySnapshotArtifact(filepath.Dir(dataFile), dataFile); err != nil {
		t.Fatalf("the altered snapshot must stay internally consistent: %v", err)
	}
	copyTree(t, dirA, dirB)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	_, err = h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || !errors.Is(err, ErrRelocateStale) || re.Op != "match snapshot to its record" {
		t.Fatalf("RelocateReplica of a snapshot.meta naming an epoch the log does not record = %v, want a stale *RelocateReplicaError matching the record", err)
	}
	if bs, ok, gerr := h.logdb.GetBootstrap(relocateShard, relocateReplica); gerr != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s", bs, ok, gerr, dirA)
	}
}

// seedRebuiltSnapshot seeds an encrypted replica under dataDir whose recorded
// snapshot was rebuilt under a newer epoch: a snapshot is taken, the barrier
// key rotated, the artifact lost, and a snapshot at the same index requested
// again. The engine rebuilds the artifact in place under the current epoch and
// keeps the record, with its older epoch. It returns the values written, the
// path of the rebuilt snapshot.meta, and the epochs of the record and the meta.
func seedRebuiltSnapshot(ctx context.Context, t *testing.T, d relocateDirs, dataDir string) ([]string, string, uint64, uint64) {
	t.Helper()
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	members := map[uint64]string{relocateReplica: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, relocateCreate(), relocateShardConfig(dataDir)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, relocateShard)
	var want []string
	for i := range 5 {
		v := fmt.Sprintf("rebuilt-%02d", i)
		if _, err := h.SyncPropose(ctx, relocateShard, []byte(v)); err != nil {
			t.Fatalf("SyncPropose %q: %v", v, err)
		}
		want = append(want, v)
	}
	opt := SnapshotOption{CompactionOverhead: 0, OverrideCompactionOverhead: true}
	if _, err := h.SyncRequestSnapshot(ctx, relocateShard, opt); err != nil {
		t.Fatalf("SyncRequestSnapshot: %v", err)
	}
	ss, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if _, err := d.barrier.Rotate(ctx); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if err := os.Remove(filepath.Join(ss.Filepath, "snapshot.dat")); err != nil {
		t.Fatalf("remove the recorded artifact: %v", err)
	}
	if _, err := h.SyncRequestSnapshot(ctx, relocateShard, opt); err != nil {
		t.Fatalf("SyncRequestSnapshot (rebuild): %v", err)
	}
	if _, err := os.Stat(filepath.Join(ss.Filepath, "snapshot.dat")); err != nil {
		t.Fatalf("the rebuild did not restore the recorded artifact: %v", err)
	}
	after, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot after the rebuild: %v", err)
	}
	metaFile := filepath.Join(ss.Filepath, "snapshot.meta")
	raw, err := os.ReadFile(metaFile)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := engine.ParseSnapshotMeta(raw)
	if err != nil {
		t.Fatalf("parse %s: %v", metaFile, err)
	}
	if after.Index != ss.Index || after.Epoch != ss.Epoch || !meta.EpochRecorded || meta.Epoch <= after.Epoch {
		t.Fatalf("rebuild left record %+v and meta epoch %d (recorded %t); want the record kept at index %d epoch %d and a newer meta epoch",
			after, meta.Epoch, meta.EpochRecorded, ss.Index, ss.Epoch)
	}
	return want, metaFile, after.Epoch, meta.Epoch
}

// TestRelocate_RebuiltSnapshotRelocates: the engine rebuilds a lost recorded
// artifact under the current epoch and keeps the record's older epoch. An
// identical copy of that valid snapshot relocates, and the replica starts
// from it with every value.
func TestRelocate_RebuiltSnapshotRelocates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	barrier, strategy := newRekeyRunbookBarrier(ctx, t, "relocate-rebuilt")
	root, d := newRelocateDirs(t)
	d.barrier = barrier
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want, _, _, _ := seedRebuiltSnapshot(ctx, t, d, dirA)
	unsealRekeyRunbookBarrier(ctx, t, barrier, strategy)
	copyTree(t, dirA, dirB)

	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed {
		t.Fatalf("RelocateReplica of a rebuilt snapshot = %+v, %v; want changed", res, err)
	}
	got, err := startRelocated(t, h, dirB)
	if err != nil {
		t.Fatalf("StartShard on B: %v", err)
	}
	assertValues(t, got, want)
}

// TestRelocate_RebuiltSnapshotCorruptEpochRefused: a rebuilt snapshot whose
// snapshot.meta names an epoch above the one its frames are sealed under, in
// the original and the copy alike so the digest comparison cannot catch it,
// is refused as stale: once loaded, the purge-floor scan would trust that
// epoch and could retire the key the frames need. A copy whose meta alone
// names another epoch is refused too.
func TestRelocate_RebuiltSnapshotCorruptEpochRefused(t *testing.T) {
	for _, both := range []bool{true, false} {
		t.Run(fmt.Sprintf("original_too=%t", both), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			barrier, strategy := newRekeyRunbookBarrier(ctx, t, "relocate-rebuilt-corrupt")
			root, d := newRelocateDirs(t)
			d.barrier = barrier
			dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
			seedRebuiltSnapshot(ctx, t, d, dirA)
			unsealRekeyRunbookBarrier(ctx, t, barrier, strategy)
			copyTree(t, dirA, dirB)
			corrupt := func(metaFile string) {
				raw, err := os.ReadFile(metaFile)
				if err != nil {
					t.Fatal(err)
				}
				meta, err := engine.ParseSnapshotMeta(raw)
				if err != nil {
					t.Fatalf("parse %s: %v", metaFile, err)
				}
				meta.Epoch++
				if err := os.WriteFile(metaFile, engine.MarshalSnapshotMeta(meta), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			copyMeta := filepath.Join(filepath.Dir(findNamed(t, dirB, "snapshot.dat")), "snapshot.meta")
			corrupt(copyMeta)
			if both {
				corrupt(filepath.Join(filepath.Dir(findNamed(t, dirA, "snapshot.dat")), "snapshot.meta"))
			}

			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
			var re *RelocateReplicaError
			if !errors.As(err, &re) || !errors.Is(err, ErrRelocateStale) {
				t.Fatalf("RelocateReplica of a rebuilt snapshot with a corrupt epoch = %v, want a stale *RelocateReplicaError", err)
			}
			if both && re.Op != "match snapshot to its record" {
				t.Fatalf("refusal step = %q, want the epoch check (the digest cannot see a value both copies share)", re.Op)
			}
			if bs, ok, gerr := h.logdb.GetBootstrap(relocateShard, relocateReplica); gerr != nil || !ok || bs.DataDir != dirA {
				t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s", bs, ok, gerr, dirA)
			}
		})
	}
}

// TestRelocate_WaitsForEpochPurge: a purge scan captures each loaded
// replica's snapshot directory before it reads it. RelocateReplica waits for a
// purge in progress, so the scan ends while the old directory still exists
// and cannot read it as empty and destroy a key the snapshot needs.
func TestRelocate_WaitsForEpochPurge(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)

	release := holdPurgeLock(t, h)
	done := make(chan error, 1)
	go func() {
		_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
		done <- err
	}()
	select {
	case err := <-done:
		release()
		t.Fatalf("RelocateReplica returned %v while an epoch purge was in progress; want it to wait", err)
	case <-time.After(200 * time.Millisecond):
	}
	if bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica); err != nil || !ok || bs.DataDir != dirA {
		release()
		t.Fatalf("bootstrap during the purge = %+v, %v, %v; want DataDir %s", bs, ok, err, dirA)
	}
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RelocateReplica after the purge: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RelocateReplica did not return after the purge ended")
	}
}

// TestRelocate_ExcludesShardOperationsDuringCall pins I1: from the moment
// RelocateReplica takes the shard's import lock until it returns, a start, a
// removal, a second relocation and an import of the shard are all excluded.
// The test parks the call on the epoch-purge lock, which it takes after the
// import lock, and contends each operation against it. The import is
// contended at the lock ImportSnapshot takes once its artifact is parsed.
func TestRelocate_ExcludesShardOperationsDuringCall(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)

	release := holdPurgeLock(t, h)
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	done := make(chan error, 1)
	go func() {
		_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
		done <- err
	}()
	waitRelocateHoldsImportLock(t, h)

	if _, err := startRelocated(t, h, dirA); !errors.Is(err, ErrImportInProgress) {
		t.Errorf("StartShard during the relocation = %v, want ErrImportInProgress", err)
	}
	if err := h.RemoveData(relocateShard, relocateReplica); !errors.Is(err, ErrImportInProgress) {
		t.Errorf("RemoveData during the relocation = %v, want ErrImportInProgress", err)
	}
	if _, err := h.RelocateReplica(relocateShard, relocateReplica, dirB); !errors.Is(err, ErrImportInProgress) {
		t.Errorf("second RelocateReplica during the relocation = %v, want ErrImportInProgress", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	unlock, err := h.lockStoppedShardForImport(ctx, relocateShard, relocateReplica)
	cancel()
	if err == nil {
		unlock()
		t.Error("an import took the shard's lock during the relocation")
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("import lock during the relocation = %v, want it to wait until its deadline", err)
	}
	select {
	case err := <-done:
		t.Fatalf("RelocateReplica returned %v while the purge lock was held", err)
	default:
	}

	released = true
	release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RelocateReplica after the contention: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RelocateReplica did not return after the purge lock was released")
	}
	if bs, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica); err != nil || !ok || bs.DataDir != dirB {
		t.Fatalf("bootstrap after the relocation = %+v, %v, %v; want DataDir %s", bs, ok, err, dirB)
	}
	if n := h.importLocks.count(); n != 0 {
		t.Fatalf("import locks held after the relocation = %d, want 0", n)
	}
}

// TestRelocate_RetentionPurgeWaitsForHold covers the scheduled key-rotation
// purge: purgeRetainedEpochs computes the global safe floor and drops keys, so
// it must not run while RelocateReplica holds the purge lock. Without it a
// retention purge scans the old directory while a replica moves and can
// retire the key the relocated snapshot needs. It does not wait either (plan
// 1706, R3): it returns at once, purges nothing, and is deferred to the next
// rotation, which purges once the lock is free.
func TestRelocate_RetentionPurgeWaitsForHold(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	seedRelocateReplica(t, d, dirA, true)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	h.cfg.MaxRetainedEpochs = 1

	release := holdPurgeLock(t, h)
	defer release()
	done := make(chan int, 1)
	go func() {
		done <- h.purgeRetainedEpochs(context.Background(), 5)
	}()
	select {
	case n := <-done:
		if n != 0 {
			t.Fatalf("purgeRetainedEpochs while RelocateReplica held the purge lock = %d, want 0 (nothing purged)", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("purgeRetainedEpochs waited for the purge lock RelocateReplica holds; want it deferred")
	}
}

// holdPurgeLock takes the engine's epoch-purge lock for a test and returns
// its release.
func holdPurgeLock(t *testing.T, h *Host) func() {
	t.Helper()
	release, err := h.engine.HoldSnapshotPurge(context.Background())
	if err != nil {
		t.Fatalf("HoldSnapshotPurge: %v", err)
	}
	return release
}

// waitRelocateHoldsImportLock waits until relocateShard's import lock is held.
// A lock record alone does not show that: tryAcquire counts its caller before
// it takes the lock.
func waitRelocateHoldsImportLock(t *testing.T, h *Host) {
	t.Helper()
	if !waitUntil(10*time.Second, func() bool {
		h.importLocks.mu.Lock()
		defer h.importLocks.mu.Unlock()
		rec := h.importLocks.locks[relocateShard]
		return rec != nil && len(rec.ch) == 1
	}) {
		t.Fatal("RelocateReplica did not take the shard's import lock")
	}
}

// TestRetentionPurge_HeldLockEndsWithContext pins plan 1706, R3: the
// rotation's retention purge never waits for the purge lock, so when a
// snapshot worker holds the lock while its barrier provider blocks until
// shutdown, the rotation goroutine still exits before the engine stops. A
// purge whose context has ended (Close closed keyRotStopC) is abandoned:
// nothing is purged.
func TestRetentionPurge_HeldLockEndsWithContext(t *testing.T) {
	root, d := newRelocateDirs(t)
	seedRelocateReplica(t, d, filepath.Join(root, "a"), true)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	h.cfg.MaxRetainedEpochs = 1

	release := holdPurgeLock(t, h)
	defer release()
	done := make(chan int, 1)
	go func() {
		done <- h.purgeRetainedEpochs(cancelledContext(), 5)
	}()
	select {
	case n := <-done:
		if n != 0 {
			t.Fatalf("purgeRetainedEpochs after its context ended = %d, want 0 (nothing purged)", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("purgeRetainedEpochs waited for the purge lock after its context ended")
	}
}

// TestRelocate_HeldPurgeLockEndsAtClose pins plan 1706, R3: RelocateReplica
// waits for the purge lock under a context Close cancels when it starts, so
// a purge holding the lock until the engine stops cannot keep the call, and
// the removeDataWG it holds, from letting Close finish. The call answers
// ErrClosed and Close returns.
func TestRelocate_HeldPurgeLockEndsAtClose(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	h := newRelocateHost(t, d)

	release := holdPurgeLock(t, h)
	defer release()
	done := make(chan error, 1)
	go func() {
		_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
		done <- err
	}()
	waitRelocateHoldsImportLock(t, h)
	closed := make(chan error, 1)
	go func() {
		closed <- h.Close()
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("RelocateReplica during Close = %v, want ErrClosed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RelocateReplica still waiting for the purge lock after Close started")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not return while the purge lock was held")
	}
	// The call that answered ErrClosed changed nothing: the records still
	// name A.
	h2 := newRelocateHost(t, d)
	defer mustCloseHost(t, h2)
	ss, err := h2.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot after reopen: %v", err)
	}
	if !pathWithin(ss.Filepath, dirA) {
		t.Fatalf("recorded snapshot after the refused call = %s, want it under %s", ss.Filepath, dirA)
	}
}

// TestRelocate_RefusalAndUnchangedDoNotWaitForPurgeLock (plan 1706, R3): a
// call that is refused or answers "Unchanged" writes nothing, so it returns
// while another purge holds the engine's purge lock instead of waiting for it.
func TestRelocate_RefusalAndUnchangedDoNotWaitForPurgeLock(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	seedRelocateReplica(t, d, dirA, true)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)

	release := holdPurgeLock(t, h)
	defer release()
	for _, tc := range []struct {
		name    string
		dataDir string
		refused bool
	}{
		{"Refused", "relative/dir", true},
		{"Unchanged", dirA, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type answer struct {
				res RelocateResult
				err error
			}
			done := make(chan answer, 1)
			go func() {
				res, err := h.RelocateReplica(relocateShard, relocateReplica, tc.dataDir)
				done <- answer{res, err}
			}()
			select {
			case a := <-done:
				if tc.refused {
					if !errors.Is(a.err, ErrInvalidOperation) {
						t.Fatalf("RelocateReplica(%q) = %+v, %v; want ErrInvalidOperation", tc.dataDir, a.res, a.err)
					}
					return
				}
				if a.err != nil || a.res.Changed {
					t.Fatalf("RelocateReplica(%q) = %+v, %v; want unchanged", tc.dataDir, a.res, a.err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("RelocateReplica(%q) waited for the purge lock another purge holds", tc.dataDir)
			}
		})
	}
}

// TestRelocate_RunningShardRefused: a loaded replica is refused.
func TestRelocate_RunningShardRefused(t *testing.T) {
	_, d := newRelocateDirs(t)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	if _, err := startRelocated(t, h, ""); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	var ns *ShardNotStoppedError
	if _, err := h.RelocateReplica(relocateShard, relocateReplica, t.TempDir()); !errors.As(err, &ns) {
		t.Fatalf("RelocateReplica of a running replica = %v, want *ShardNotStoppedError", err)
	}
}

// TestRelocate_RetiredReplicaRefused: a replica RemoveData retired is
// refused.
func TestRelocate_RetiredReplicaRefused(t *testing.T) {
	_, d := newRelocateDirs(t)
	seedRelocateReplica(t, d, "", true)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	if err := h.SyncRemoveData(context.Background(), relocateShard, relocateReplica); err != nil {
		t.Fatalf("SyncRemoveData: %v", err)
	}
	if _, err := h.RelocateReplica(relocateShard, relocateReplica, t.TempDir()); !errors.Is(err, ErrReplicaRetired) {
		t.Fatalf("RelocateReplica of a retired replica = %v, want ErrReplicaRetired", err)
	}
}

// TestRelocate_NoBootstrapRecordIsUnchanged: a replica that never started
// on this host is left to StartShard.
func TestRelocate_NoBootstrapRecordIsUnchanged(t *testing.T) {
	_, d := newRelocateDirs(t)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, t.TempDir())
	if err != nil || res.Changed {
		t.Fatalf("RelocateReplica without a record = %+v, %v; want unchanged", res, err)
	}
}

// TestRelocate_OtherLogRefused: the relocation writes only to the log the
// replica's records live in. A host opened on another, empty WALDir has no
// record of the replica, so a copy holding the replica's snapshot is refused
// with ErrInvalidOperation and nothing is written to that log; the host on
// the replica's own WAL relocates the same copy.
func TestRelocate_OtherLogRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)

	other := relocateDirs{wal: filepath.Join(root, "other-wal"), node: filepath.Join(root, "other-node")}
	oh := newRelocateHost(t, other)
	res, err := oh.RelocateReplica(relocateShard, relocateReplica, dirB)
	var rerr *RelocateReplicaError
	if !errors.Is(err, ErrInvalidOperation) || !errors.As(err, &rerr) || res.Changed {
		mustCloseHost(t, oh)
		t.Fatalf("RelocateReplica on another log = %+v, %v; want *RelocateReplicaError matching ErrInvalidOperation", res, err)
	}
	if _, ok, gerr := oh.logdb.GetBootstrap(relocateShard, relocateReplica); gerr != nil || ok {
		mustCloseHost(t, oh)
		t.Fatalf("other log bootstrap after the refusal = %v, %v; want none", ok, gerr)
	}
	if _, gerr := oh.logdb.GetSnapshot(relocateShard, relocateReplica); !errors.Is(gerr, logdb.ErrNoSnapshot) {
		mustCloseHost(t, oh)
		t.Fatalf("other log snapshot after the refusal: %v; want ErrNoSnapshot", gerr)
	}
	mustCloseHost(t, oh)

	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB); err != nil || !res.Changed {
		t.Fatalf("RelocateReplica on the replica's own log = %+v, %v; want changed", res, err)
	}
}

// TestRelocate_LegacyJoinWithoutBootstrapMoves: a replica that joined before
// joins were recorded has a snapshot record and no bootstrap record. Its
// copied tree must be relocatable: StartShard refuses the copy and names
// RelocateReplica, so a call that reported "unchanged" without looking at the
// snapshot record would leave the operator with no way forward.
func TestRelocate_LegacyJoinWithoutBootstrapMoves(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)

	wal, err := waldb.Open(d.wal)
	if err != nil {
		t.Fatalf("waldb.Open: %v", err)
	}
	w := &legacyBootstrapLogDB{LogDB: wal}
	w.hide()
	h := newRelocateHost(t, d, WithLogDB(w))
	defer mustCloseHost(t, h)

	snapA := engine.ReplicaSnapshotDir(shardSnapshotBaseDir("", dirA, relocateShard), relocateShard, relocateReplica)
	snapB := engine.ReplicaSnapshotDir(shardSnapshotBaseDir("", dirB, relocateShard), relocateShard, relocateReplica)
	if err := h.refuseDataDirChange(relocateShard, relocateReplica, dirB); !errors.As(err, new(*dataDirChangedError)) {
		t.Fatalf("start check on B before the call = %v, want *dataDirChangedError", err)
	}
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed || res.PreviousDataDir != dirA {
		t.Fatalf("RelocateReplica = %+v, %v; want changed from %s", res, err, dirA)
	}
	if !pathWithin(res.SnapshotPath, snapB) || !pathWithin(res.PreviousSnapshotPath, snapA) {
		t.Fatalf("RelocateReplica snapshot %s -> %s, want %s -> %s", res.PreviousSnapshotPath, res.SnapshotPath, snapA, snapB)
	}
	ss, err := w.GetSnapshot(relocateShard, relocateReplica)
	if err != nil || ss.Filepath != res.SnapshotPath {
		t.Fatalf("recorded snapshot = %q, %v; want %q", ss.Filepath, err, res.SnapshotPath)
	}
	if err := h.refuseDataDirChange(relocateShard, relocateReplica, dirB); err != nil {
		t.Fatalf("start check on B after the call: %v", err)
	}
	if err := h.refuseDataDirChange(relocateShard, relocateReplica, dirA); !errors.As(err, new(*dataDirChangedError)) {
		t.Fatalf("start check on A after the call = %v, want *dataDirChangedError", err)
	}
}

// TestRelocate_EmptyDataDirWithoutSnapshotIsUnchanged: with no snapshot and
// the same DataDir there is nothing to change.
func TestRelocate_EmptyDataDirWithoutSnapshotIsUnchanged(t *testing.T) {
	_, d := newRelocateDirs(t)
	seedRelocateReplica(t, d, "", false)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, "")
	if err != nil || res.Changed {
		t.Fatalf("RelocateReplica = %+v, %v; want unchanged", res, err)
	}
}

// TestRelocate_BadPathsRefused: a relative DataDir, a missing one, and
// trees that nest are refused before anything is written.
func TestRelocate_BadPathsRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	seedRelocateReplica(t, d, dirA, true)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	nested := filepath.Join(dirA, "inner")
	if err := os.MkdirAll(nested, 0o750); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{"relative/dir", filepath.Join(root, "missing"), nested} {
		if _, err := h.RelocateReplica(relocateShard, relocateReplica, dir); !errors.As(err, new(*RelocateReplicaError)) {
			t.Errorf("RelocateReplica(%q) = %v, want *RelocateReplicaError", dir, err)
		}
	}
	bs, _, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusals = %+v, %v; want DataDir %s", bs, err, dirA)
	}
}

// TestStartShard_SameDirectoryBySymlinkStarts: NodeHostDir reached through
// a symlink to the recorded directory starts.
func TestStartShard_SameDirectoryBySymlinkStarts(t *testing.T) {
	root, d := newRelocateDirs(t)
	want := seedRelocateReplica(t, d, "", true)
	link := relocateDirs{wal: d.wal, node: filepath.Join(root, "node.link")}
	if err := os.Symlink(d.node, link.node); err != nil {
		t.Skipf("symlink: %v", err)
	}
	h := newRelocateHost(t, link)
	defer mustCloseHost(t, h)
	got, err := startRelocated(t, h, "")
	if err != nil {
		t.Fatalf("StartShard through a symlink: %v", err)
	}
	assertValues(t, got, want)
}

// TestStartShard_DefaultDirectoryStarts: the unmoved host restarts.
func TestStartShard_DefaultDirectoryStarts(t *testing.T) {
	_, d := newRelocateDirs(t)
	want := seedRelocateReplica(t, d, "", true)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	got, err := startRelocated(t, h, "")
	if err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	assertValues(t, got, want)
}

// TestStartShard_OldReleaseSplitTreesRefusedAndRepaired: a bootstrap record
// naming DataDir B with the snapshot still under A (what an older release
// left after a restart under another DataDir) is refused; copying the
// snapshot into B and calling RelocateReplica repairs it.
func TestStartShard_OldReleaseSplitTreesRefusedAndRepaired(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want := seedRelocateReplica(t, d, dirA, true)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	ss, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if err := h.logdb.RelocateNode(relocateShard, relocateReplica, dirB, ss.Filepath); err != nil {
		t.Fatalf("split the records: %v", err)
	}
	if err := os.MkdirAll(dirB, 0o750); err != nil {
		t.Fatal(err)
	}
	_, err = startRelocated(t, h, dirB)
	assertSnapshotOutside(t, err)
	copyTree(t, dirA, dirB)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed {
		t.Fatalf("RelocateReplica = %+v, %v; want changed", res, err)
	}
	got, err := startRelocated(t, h, dirB)
	if err != nil {
		t.Fatalf("StartShard after the repair: %v", err)
	}
	assertValues(t, got, want)
}

// TestRelocate_EncryptedSnapshot: on an encrypted host a replica copied from
// DataDir A to B relocates and starts on B with every value; the check reads
// only the sealed artifact's frame, never its plaintext.
func TestRelocate_EncryptedSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	barrier, strategy := newRekeyRunbookBarrier(ctx, t, "relocate-encrypted")
	root, d := newRelocateDirs(t)
	d.barrier = barrier
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	want := seedRelocateReplica(t, d, dirA, true)
	unsealRekeyRunbookBarrier(ctx, t, barrier, strategy)
	copyTree(t, dirA, dirB)

	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	if err != nil || !res.Changed || !strings.HasPrefix(res.SnapshotPath, dirB) {
		t.Fatalf("RelocateReplica = %+v, %v; want a change into %s", res, err, dirB)
	}
	got, err := startRelocated(t, h, dirB)
	if err != nil {
		t.Fatalf("StartShard on B: %v", err)
	}
	assertValues(t, got, want)
}

// TestStartShard_ImportedSnapshotStarts: a snapshot imported into a stopped
// replica lands in the tree its record names, so the replica starts with the
// imported state and RelocateReplica has nothing to change.
func TestStartShard_ImportedSnapshotStarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	seedRelocateReplica(t, d, dirA, true)

	// A second host with the same shard writes more values and exports them.
	src := relocateDirs{wal: filepath.Join(root, "src-wal"), node: filepath.Join(root, "src-node")}
	sh := newRelocateHost(t, src)
	members := map[uint64]string{relocateReplica: "127.0.0.1:5000"}
	if err := sh.StartShard(members, false, relocateCreate(), relocateShardConfig("")); err != nil {
		mustCloseHost(t, sh)
		t.Fatalf("StartShard source: %v", err)
	}
	waitForLeader(t, sh, relocateShard)
	var want []string
	for i := range 12 {
		v := fmt.Sprintf("imported-%02d", i)
		if _, err := sh.SyncPropose(ctx, relocateShard, []byte(v)); err != nil {
			mustCloseHost(t, sh)
			t.Fatalf("SyncPropose %q: %v", v, err)
		}
		want = append(want, v)
	}
	if _, err := sh.SyncRequestSnapshot(ctx, relocateShard,
		SnapshotOption{CompactionOverhead: 0, OverrideCompactionOverhead: true}); err != nil {
		mustCloseHost(t, sh)
		t.Fatalf("SyncRequestSnapshot source: %v", err)
	}
	var artifact bytes.Buffer
	if err := sh.ExportSnapshot(ctx, relocateShard, &artifact); err != nil {
		mustCloseHost(t, sh)
		t.Fatalf("ExportSnapshot: %v", err)
	}
	mustCloseHost(t, sh)

	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	if err := h.ImportSnapshot(ctx, relocateShard, &artifact); err != nil {
		t.Fatalf("ImportSnapshot: %v", err)
	}
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, dirA); err != nil || res.Changed {
		t.Fatalf("RelocateReplica after the import = %+v, %v; want unchanged", res, err)
	}
	got, err := startRelocated(t, h, dirA)
	if err != nil {
		t.Fatalf("StartShard after the import: %v", err)
	}
	assertValues(t, got, want)
}

// TestStartShard_UnknownLayoutOutsideRefused: a snapshot record whose path is
// in no layout this release writes (the replica directory is not
// shard-N/replica-M under a snapshots tree) and lies outside the shard's
// snapshot tree is refused at start. RelocateReplica leaves it alone for the
// same DataDir and refuses another.
func TestStartShard_UnknownLayoutOutsideRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	recordUnknownLayout(t, d, dirA, filepath.Join(root, "elsewhere"))
	if err := os.MkdirAll(dirB, 0o750); err != nil {
		t.Fatal(err)
	}

	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	// RelocateReplica answers "Unchanged" only where StartShard accepts:
	// the start refuses this record, so the relocation refuses too.
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, dirA); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("RelocateReplica with the recorded DataDir = %+v, %v; want ErrInvalidOperation", res, err)
	}
	if _, err := h.RelocateReplica(relocateShard, relocateReplica, dirB); err == nil {
		t.Fatal("RelocateReplica of an unknown layout to another DataDir succeeded")
	}
	_, err := startRelocated(t, h, dirA)
	assertSnapshotOutside(t, err)
}

// TestStartShard_UnknownLayoutInsideStarts: a snapshot record in no layout
// this release writes, but inside the shard's snapshot tree under the
// configured DataDir, is contained, and the replica starts from it.
func TestStartShard_UnknownLayoutInsideStarts(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA := filepath.Join(root, "a")
	want := seedRelocateReplica(t, d, dirA, true)
	recordUnknownLayout(t, d, dirA,
		filepath.Join(shardSnapshotBaseDir(d.node, dirA, relocateShard), "elsewhere"))

	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)
	got, err := startRelocated(t, h, dirA)
	if err != nil {
		t.Fatalf("StartShard with a contained unknown layout: %v", err)
	}
	assertValues(t, got, want)
}

// TestStartShard_UnknownLayoutInsideRelativeNodeHostDirStarts: a snapshot
// record in no known layout, written under a relative NodeHostDir inside the
// shard's snapshot tree, is contained whether the host is opened with the
// relative or the absolute name of that NodeHostDir.
func TestStartShard_UnknownLayoutInsideRelativeNodeHostDirStarts(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded bool // the record is written under the absolute NodeHostDir
		absolute bool // the host is reopened with the absolute NodeHostDir
	}{
		{name: "Relative"},
		{name: "Absolute", absolute: true},
		{name: "RecordedAbsoluteReopenedRelative", recorded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			t.Chdir(root)
			d := relocateDirs{wal: filepath.Join(root, "wal"), node: "node"}
			if tc.recorded {
				d.node = filepath.Join(root, "node")
			}
			want := seedRelocateReplica(t, d, "", true)
			recordUnknownLayout(t, d, "",
				filepath.Join(shardSnapshotBaseDir(d.node, "", relocateShard), "elsewhere"))
			d.node = "node"
			if tc.absolute {
				d.node = filepath.Join(root, "node")
			}
			h := newRelocateHost(t, d)
			defer mustCloseHost(t, h)
			got, err := startRelocated(t, h, "")
			if err != nil {
				t.Fatalf("StartShard with NodeHostDir %q and a contained unknown layout: %v", d.node, err)
			}
			assertValues(t, got, want)
		})
	}
}

// TestStartShard_LegacyUnknownLayoutOutsideRefused: a replica that joined
// before joins were recorded has a snapshot record and no bootstrap record.
// When that record names a path in no layout this release writes, outside the
// shard's snapshot tree under the requested DataDir, the start is refused as
// it is for a replica with a bootstrap record; inside that tree it starts.
func TestStartShard_LegacyUnknownLayoutOutsideRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		inside bool
	}{{"Outside", false}, {"Inside", true}} {
		t.Run(tc.name, func(t *testing.T) {
			root, d := newRelocateDirs(t)
			dirA := filepath.Join(root, "a")
			seedRelocateReplica(t, d, dirA, true)
			holder := filepath.Join(root, "elsewhere")
			if tc.inside {
				holder = filepath.Join(shardSnapshotBaseDir(d.node, dirA, relocateShard), "elsewhere")
			}
			recordUnknownLayout(t, d, dirA, holder)

			wal, err := waldb.Open(d.wal)
			if err != nil {
				t.Fatalf("waldb.Open: %v", err)
			}
			w := &legacyBootstrapLogDB{LogDB: wal}
			w.hide()
			h := newRelocateHost(t, d, WithLogDB(w))
			defer mustCloseHost(t, h)
			err = h.refuseDataDirChange(relocateShard, relocateReplica, dirA)
			if tc.inside {
				if err != nil {
					t.Fatalf("start check of a contained unknown layout: %v", err)
				}
				return
			}
			assertSnapshotOutside(t, err)
		})
	}
}

// TestRelocate_UnknownLayoutAnswersAsStartShard pins I8 for both record
// forms: RelocateReplica answers "Unchanged" for a recorded snapshot in no
// replica layout only inside the shard's snapshot tree under the requested
// DataDir, where StartShard accepts it, and refuses it everywhere else, so a
// caller is never told to start a replica the start refuses.
func TestRelocate_UnknownLayoutAnswersAsStartShard(t *testing.T) {
	for _, tc := range []struct {
		name   string
		legacy bool
		inside bool
	}{
		{"Bootstrap/Outside", false, false},
		{"Bootstrap/Inside", false, true},
		{"Legacy/Outside", true, false},
		{"Legacy/Inside", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, d := newRelocateDirs(t)
			dirA := filepath.Join(root, "a")
			seedRelocateReplica(t, d, dirA, true)
			holder := filepath.Join(root, "elsewhere")
			if tc.inside {
				holder = filepath.Join(shardSnapshotBaseDir(d.node, dirA, relocateShard), "elsewhere")
			}
			recordUnknownLayout(t, d, dirA, holder)

			var opts []HostOption
			if tc.legacy {
				wal, err := waldb.Open(d.wal)
				if err != nil {
					t.Fatalf("waldb.Open: %v", err)
				}
				w := &legacyBootstrapLogDB{LogDB: wal}
				w.hide()
				opts = append(opts, WithLogDB(w))
			}
			h := newRelocateHost(t, d, opts...)
			defer mustCloseHost(t, h)
			res, err := h.RelocateReplica(relocateShard, relocateReplica, dirA)
			startErr := h.refuseDataDirChange(relocateShard, relocateReplica, dirA)
			if tc.inside {
				if err != nil || res.Changed {
					t.Fatalf("RelocateReplica of a contained unknown layout = %+v, %v; want unchanged", res, err)
				}
				if startErr != nil {
					t.Fatalf("start check of a contained unknown layout: %v", startErr)
				}
				return
			}
			var rerr *RelocateReplicaError
			if !errors.As(err, &rerr) || !errors.Is(err, ErrInvalidOperation) {
				t.Fatalf("RelocateReplica of an unknown layout outside the tree = %+v, %v; want *RelocateReplicaError with ErrInvalidOperation", res, err)
			}
			assertSnapshotOutside(t, startErr)
		})
	}
}

// recordUnknownLayout copies the seeded replica's snapshot directory to holder,
// records the copy's path, which is in no layout this release writes, and
// removes the original replica snapshot directory.
func recordUnknownLayout(t *testing.T, d relocateDirs, dataDir, holder string) {
	t.Helper()
	db, err := waldb.Open(d.wal)
	if err != nil {
		t.Fatalf("open log: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	ss, err := db.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	replicaDir, inLayout := replicaSnapshotDirFromRecord(ss.Filepath, relocateShard, relocateReplica)
	if !inLayout {
		t.Fatalf("seeded snapshot %s is not in the layout", ss.Filepath)
	}
	rel, err := filepath.Rel(replicaDir, ss.Filepath)
	if err != nil {
		t.Fatal(err)
	}
	copyTree(t, replicaDir, holder)
	unknown := filepath.Join(holder, rel)
	if _, ok := replicaSnapshotDirFromRecord(unknown, relocateShard, relocateReplica); ok {
		t.Fatalf("%s is in a known layout", unknown)
	}
	if err := db.RelocateNode(relocateShard, relocateReplica, dataDir, unknown); err != nil {
		t.Fatalf("RelocateNode: %v", err)
	}
	if err := os.RemoveAll(replicaDir); err != nil {
		t.Fatal(err)
	}
}

// TestRelocate_StoppingShardRefused: a replica that is still closing is
// refused with *ShardNotStoppedError and changes no record; once it has
// left, the same call goes through.
func TestRelocate_StoppingShardRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)

	h.closingShards.Store(relocateShard, &nodeState{replicaID: relocateReplica})
	_, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	h.closingShards.Delete(relocateShard)
	var ns *ShardNotStoppedError
	if !errors.As(err, &ns) {
		t.Fatalf("RelocateReplica while closing = %v, want *ShardNotStoppedError", err)
	}
	if bs, ok, gerr := h.logdb.GetBootstrap(relocateShard, relocateReplica); gerr != nil || !ok || bs.DataDir != dirA {
		t.Fatalf("bootstrap after the refusal = %+v, %v, %v; want DataDir %s", bs, ok, gerr, dirA)
	}
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB); err != nil || !res.Changed {
		t.Fatalf("RelocateReplica after the replica left = %+v, %v; want changed", res, err)
	}
}

// TestStartShard_NoSnapshotStarts: a replica that never took a snapshot has
// no recorded path to compare, so a host whose NodeHostDir moved starts it
// without RelocateReplica and replays every value from the log.
func TestStartShard_NoSnapshotStarts(t *testing.T) {
	root, d := newRelocateDirs(t)
	want := seedRelocateReplica(t, d, "", false)
	moved := relocateDirs{wal: d.wal, node: filepath.Join(root, "node.moved")}
	if err := os.Rename(d.node, moved.node); err != nil {
		t.Fatal(err)
	}
	h := newRelocateHost(t, moved)
	defer mustCloseHost(t, h)
	got, err := startRelocated(t, h, "")
	if err != nil {
		t.Fatalf("StartShard on the moved host: %v", err)
	}
	assertValues(t, got, want)
}
