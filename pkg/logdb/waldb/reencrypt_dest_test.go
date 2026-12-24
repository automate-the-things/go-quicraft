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
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/fsutil"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// writePlainWAL writes one node's bootstrap, hard state and n entries into a
// plaintext WAL at dir.
func writePlainWAL(t *testing.T, dir string, shardID, replicaID uint64, n int) {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open %s: %v", dir, err)
	}
	if err := db.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{
		Addresses: map[uint64]string{replicaID: "127.0.0.1:1"}, Type: 7,
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	entries := make([]logdb.Entry, 0, n)
	for i := 0; i < n; i++ {
		entries = append(entries, logdb.Entry{
			Index: uint64(i + 1), Term: 1,
			Cmd: []byte(fmt.Sprintf("dest-%d-%d", shardID, i)),
		})
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID: shardID, ReplicaID: replicaID,
		State:   logdb.State{Term: 1, Vote: replicaID, Commit: uint64(n)},
		Entries: entries,
	}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// treeImage maps every path under dir (relative, directories marked with a
// trailing slash) to its content, so two images compare byte for byte.
func treeImage(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	img := make(map[string][]byte)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(dir, path)
		if rerr != nil {
			return rerr
		}
		if d.IsDir() {
			img[rel+"/"] = nil
			return nil
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		img[rel] = b
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return img
}

func requireSameTree(t *testing.T, dir string, before map[string][]byte) {
	t.Helper()
	after := treeImage(t, dir)
	if len(after) != len(before) {
		t.Fatalf("the refused run changed %s: %d entries before, %d after", dir, len(before), len(after))
	}
	for p, b := range before {
		a, ok := after[p]
		if !ok {
			t.Fatalf("the refused run removed %s from %s", p, dir)
		}
		if !bytes.Equal(a, b) {
			t.Fatalf("the refused run changed %s in %s", p, dir)
		}
	}
}

func requireDestNotEmpty(t *testing.T, err error) {
	t.Helper()
	var re *ReencryptError
	if !errors.As(err, &re) || re.Op != "dest-not-empty" {
		t.Fatalf("Reencrypt = %v, want a *ReencryptError with Op dest-not-empty", err)
	}
	if !errors.Is(err, fs.ErrExist) {
		t.Fatalf("Reencrypt = %v, want it to wrap fs.ErrExist", err)
	}
}

// TestReencrypt_RefusesASecondRunIntoTheSameDestination verifies a re-run
// into the directory a first run filled is refused before it writes, so the
// destination does not end up holding two copies of the source.
func TestReencrypt_RefusesASecondRunIntoTheSameDestination(t *testing.T) {
	srcDir := filepath.Join(t.TempDir(), "wal")
	dstDir := filepath.Join(t.TempDir(), "wal.new")
	writePlainWAL(t, srcDir, 3, 1, 6)

	if n, err := Reencrypt(srcDir, nil, dstDir, nil, nil); err != nil || n != 1 {
		t.Fatalf("first Reencrypt = (%d, %v), want (1, nil)", n, err)
	}
	before := treeImage(t, dstDir)

	n, err := Reencrypt(srcDir, nil, dstDir, nil, nil)
	requireDestNotEmpty(t, err)
	if n != 0 {
		t.Fatalf("the refused run reported %d nodes migrated, want 0", n)
	}
	requireSameTree(t, dstDir, before)
}

// TestReencrypt_RefusesADestinationHoldingAnotherStore verifies a destination
// that already holds another store's node is refused and left as it was:
// neither node is mixed into the other's log.
func TestReencrypt_RefusesADestinationHoldingAnotherStore(t *testing.T) {
	srcDir := filepath.Join(t.TempDir(), "wal")
	dstDir := filepath.Join(t.TempDir(), "other")
	writePlainWAL(t, srcDir, 3, 1, 6)
	writePlainWAL(t, dstDir, 77, 2, 4)
	before := treeImage(t, dstDir)

	_, err := Reencrypt(srcDir, nil, dstDir, nil, nil)
	requireDestNotEmpty(t, err)
	requireSameTree(t, dstDir, before)

	db, err := Open(dstDir)
	if err != nil {
		t.Fatalf("Open other store: %v", err)
	}
	defer func() { _ = db.Close() }()
	nodes, err := db.ListNodeInfo()
	if err != nil {
		t.Fatalf("ListNodeInfo: %v", err)
	}
	if len(nodes) != 1 || nodes[0].ShardID != 77 {
		t.Fatalf("other store holds %v, want only its own node 77", nodes)
	}
}

// TestReencrypt_RefusesAHeldDestinationAsBefore verifies a destination
// another opener holds is still refused for the lock, not reported as merely
// non-empty.
func TestReencrypt_RefusesAHeldDestinationAsBefore(t *testing.T) {
	srcDir := filepath.Join(t.TempDir(), "wal")
	dstDir := filepath.Join(t.TempDir(), "held")
	writePlainWAL(t, srcDir, 3, 1, 6)
	held, err := Open(dstDir)
	if err != nil {
		t.Fatalf("Open held destination: %v", err)
	}
	defer func() { _ = held.Close() }()

	_, err = Reencrypt(srcDir, nil, dstDir, nil, nil)
	if !errors.Is(err, fsutil.ErrDirLocked) {
		t.Fatalf("Reencrypt into a held destination = %v, want fsutil.ErrDirLocked", err)
	}
	var re *ReencryptError
	if !errors.As(err, &re) || re.Op != "open-dest" {
		t.Fatalf("Reencrypt into a held destination = %v, want Op open-dest", err)
	}
}

// TestReencrypt_AcceptsAnAbsentOrEmptyDestination verifies the check refuses
// only a destination with content: a directory that does not exist yet and
// one that exists but is empty are both migrated into.
func TestReencrypt_AcceptsAnAbsentOrEmptyDestination(t *testing.T) {
	for _, tc := range []struct {
		name   string
		create bool
		lock   bool
	}{
		{name: "absent", create: false},
		{name: "empty", create: true},
		// A lock file left by an earlier open does not make it non-empty.
		{name: "only the lock file", create: true, lock: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcDir := filepath.Join(t.TempDir(), "wal")
			dstDir := filepath.Join(t.TempDir(), "wal.new")
			writePlainWAL(t, srcDir, 3, 1, 6)
			if tc.create {
				if err := os.MkdirAll(dstDir, 0o700); err != nil {
					t.Fatalf("MkdirAll: %v", err)
				}
			}
			if tc.lock {
				if err := os.WriteFile(filepath.Join(dstDir, walLockFilename), nil, 0o600); err != nil {
					t.Fatalf("WriteFile lock: %v", err)
				}
			}
			n, err := Reencrypt(srcDir, nil, dstDir, nil, nil)
			if err != nil || n != 1 {
				t.Fatalf("Reencrypt into an %s destination = (%d, %v), want (1, nil)", tc.name, n, err)
			}
			db, err := Open(dstDir)
			if err != nil {
				t.Fatalf("Open destination: %v", err)
			}
			defer func() { _ = db.Close() }()
			first, length, _ := db.EntryRange(3, 1)
			if first != 1 || length != 6 {
				t.Fatalf("destination entry range = (%d, %d), want (1, 6)", first, length)
			}
		})
	}
}

// fillOnLockFS runs fill once, on the first LockDir of dir, before it takes
// the lock: a writer that fills the directory between the early check and the
// open.
type fillOnLockFS struct {
	FS
	dir    string
	filled bool
	fill   func()
}

func (f *fillOnLockFS) LockDir(dir, name string) (io.Closer, error) {
	if dir == f.dir && !f.filled {
		f.filled = true
		f.fill()
	}
	return f.FS.(DirLocker).LockDir(dir, name)
}

// TestReencrypt_RefusesADestinationFilledAfterTheCheck verifies a destination
// that another run fills after the early check passed is refused by the open,
// under the lock, and left holding only what that run wrote.
func TestReencrypt_RefusesADestinationFilledAfterTheCheck(t *testing.T) {
	srcDir := filepath.Join(t.TempDir(), "wal")
	otherDir := filepath.Join(t.TempDir(), "other")
	dstDir := filepath.Join(t.TempDir(), "wal.new")
	writePlainWAL(t, srcDir, 3, 1, 6)
	writePlainWAL(t, otherDir, 77, 2, 4)

	var before map[string][]byte
	wrapped := &fillOnLockFS{FS: defaultFS(), dir: dstDir, fill: func() {
		if n, err := Reencrypt(otherDir, nil, dstDir, nil, nil); err != nil || n != 1 {
			t.Fatalf("the other run = (%d, %v), want (1, nil)", n, err)
		}
		before = treeImage(t, dstDir)
	}}

	n, err := Reencrypt(srcDir, nil, dstDir, nil, nil, WithFS(wrapped))
	if !wrapped.filled {
		t.Fatal("the destination was never locked: the test would prove nothing")
	}
	requireDestNotEmpty(t, err)
	if n != 0 {
		t.Fatalf("the refused run reported %d nodes migrated, want 0", n)
	}
	requireSameTree(t, dstDir, before)

	db, err := Open(dstDir)
	if err != nil {
		t.Fatalf("Open destination: %v", err)
	}
	defer func() { _ = db.Close() }()
	nodes, err := db.ListNodeInfo()
	if err != nil {
		t.Fatalf("ListNodeInfo: %v", err)
	}
	if len(nodes) != 1 || nodes[0].ShardID != 77 || nodes[0].ReplicaID != 2 {
		t.Fatalf("destination holds %v, want only the other run's node 77/2", nodes)
	}
}

// reencryptSourceImage describes what the nodes of a re-encryption source
// hold through the LogDB surface: entries, hard state, snapshot record and
// retirement, so a run that fails can be checked to have left it as it was.
func reencryptSourceImage(t *testing.T, dir string, nodes []logdb.NodeInfo, retired logdb.NodeInfo) string {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open source %s: %v", dir, err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Fatalf("close source: %v", err)
		}
	}()
	var b bytes.Buffer
	for _, ni := range nodes {
		first, n, err := db.EntryRange(ni.ShardID, ni.ReplicaID)
		if err != nil {
			t.Fatalf("EntryRange(%d, %d): %v", ni.ShardID, ni.ReplicaID, err)
		}
		entries, _, err := db.IterateEntries(nil, 0, ni.ShardID, ni.ReplicaID, first, first+n, 0)
		if err != nil {
			t.Fatalf("IterateEntries(%d, %d): %v", ni.ShardID, ni.ReplicaID, err)
		}
		state, _, err := db.ReadState(ni.ShardID, ni.ReplicaID)
		if err != nil {
			t.Fatalf("ReadState(%d, %d): %v", ni.ShardID, ni.ReplicaID, err)
		}
		snap, err := db.GetSnapshot(ni.ShardID, ni.ReplicaID)
		if err != nil {
			t.Fatalf("GetSnapshot(%d, %d): %v", ni.ShardID, ni.ReplicaID, err)
		}
		fmt.Fprintf(&b, "node %d/%d entries %+v state %+v snapshot %+v\n", ni.ShardID, ni.ReplicaID, entries, state, snap)
	}
	removed, err := db.NodeRemoved(retired.ShardID, retired.ReplicaID)
	if err != nil {
		t.Fatalf("NodeRemoved: %v", err)
	}
	fmt.Fprintf(&b, "retired %d/%d %v\n", retired.ShardID, retired.ReplicaID, removed)
	return b.String()
}

// TestReencrypt_FailurePartWayKeepsTheSource fails the snapshot callback on
// its second call, after the first node was copied: the run is reported at
// that step, the source keeps everything it held, the partly written
// destination is refused to a second run, and an empty one is filled.
func TestReencrypt_FailurePartWayKeepsTheSource(t *testing.T) {
	srcDir := filepath.Join(t.TempDir(), "wal")
	dstDir := filepath.Join(t.TempDir(), "wal.new")
	nodes := []logdb.NodeInfo{{ShardID: 3, ReplicaID: 1}, {ShardID: 4, ReplicaID: 1}}
	retired := logdb.NodeInfo{ShardID: 5, ReplicaID: 1}

	src, err := Open(srcDir)
	if err != nil {
		t.Fatalf("Open source: %v", err)
	}
	for _, ni := range append(nodes, retired) {
		writeSampleState(t, src, ni.ShardID, ni.ReplicaID, 5)
	}
	if err := src.RemoveNodeData(retired.ShardID, retired.ReplicaID); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("close source: %v", err)
	}
	before := reencryptSourceImage(t, srcDir, nodes, retired)

	keyedBarrier := newTestBarrier(t)
	errInjected := errors.New("injected snapshot re-encryption failure")
	calls := 0
	failSecond := func(_, _ uint64, snap logdb.Snapshot) (uint64, uint64, error) {
		calls++
		if calls == 2 {
			return 0, 0, errInjected
		}
		return 1, snap.FileSize, nil
	}
	_, err = ReencryptSized(srcDir, nil, dstDir, keyedBarrier, failSecond)
	var re *ReencryptError
	if !errors.As(err, &re) || re.Op != "snapshot-reencrypt" || !errors.Is(err, errInjected) {
		t.Fatalf("ReencryptSized with a failing second callback = %v, want a *ReencryptError "+
			"with Op snapshot-reencrypt wrapping the injected error", err)
	}
	if calls != 2 {
		t.Fatalf("the snapshot callback ran %d times, want 2: the run did not fail part way", calls)
	}
	if after := reencryptSourceImage(t, srcDir, nodes, retired); after != before {
		t.Fatalf("the failed run changed the source:\nbefore:\n%s\nafter:\n%s", before, after)
	}

	_, err = ReencryptSized(srcDir, nil, dstDir, keyedBarrier, failSecond)
	requireDestNotEmpty(t, err)

	emptyDir := filepath.Join(t.TempDir(), "wal.retry")
	n, err := ReencryptSized(srcDir, nil, emptyDir, keyedBarrier,
		func(_, _ uint64, snap logdb.Snapshot) (uint64, uint64, error) { return 1, snap.FileSize, nil })
	if err != nil || n != len(nodes) {
		t.Fatalf("ReencryptSized into an empty directory = (%d, %v), want (%d, nil)", n, err, len(nodes))
	}
}
