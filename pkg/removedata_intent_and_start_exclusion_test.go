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
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

var (
	errInjectedIntentFileSync = errors.New("injected removal intent file sync failure")
	errInjectedIntentDropSync = errors.New("injected sync failure after the removal intent was dropped")
)

// stoppedRemovalReplica is a host whose shard 1 replica 1 was started and
// stopped, and whose snapshot directory holds one file.
type stoppedRemovalReplica struct {
	host      *Host
	hostCfg   config.HostConfig
	db        *removeDataLogDB
	snapDir   string
	snapFile  string
	intentDir string
}

// newStoppedRemovalReplica starts and stops the replica and fills its
// snapshot directory. deleted, when not nil, counts OnNodeDeleted.
func newStoppedRemovalReplica(t *testing.T, deleted *atomic.Int32, opts ...HostOption) *stoppedRemovalReplica {
	t.Helper()
	cfg := testHostConfig(t)
	if deleted != nil {
		cfg.EventListener = &config.EventListener{
			OnNodeDeleted: func(config.EventShardInfo) { deleted.Add(1) },
		}
	}
	db := &removeDataLogDB{LogDB: memdb.New()}
	opts = append([]HostOption{WithLogDB(db), WithoutTransport(), WithoutEncryption()}, opts...)
	h, err := NewHost(cfg, opts...)
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })

	r := &stoppedRemovalReplica{
		host:      h,
		hostCfg:   cfg,
		db:        db,
		snapDir:   engine.ReplicaSnapshotDir(shardSnapshotBaseDir(cfg.NodeHostDir, "", 1), 1, 1),
		intentDir: filepath.Join(cfg.NodeHostDir, removeDataIntentDir),
	}
	if err := r.start(testCreateFunc); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	if err := h.StopReplica(1, 1); err != nil {
		t.Fatalf("StopReplica: %v", err)
	}
	if err := os.MkdirAll(r.snapDir, 0o700); err != nil {
		t.Fatalf("create the snapshot directory: %v", err)
	}
	r.snapFile = filepath.Join(r.snapDir, "kept")
	if err := os.WriteFile(r.snapFile, []byte("snapshot"), 0o600); err != nil {
		t.Fatalf("write the snapshot file: %v", err)
	}
	return r
}

// start starts shard 1 replica 1 as the shard's only founding member.
func (r *stoppedRemovalReplica) start(create func(shardID, replicaID uint64) interface{}) error {
	return r.host.StartShard(map[uint64]string{1: r.hostCfg.RaftAddress}, false, create, testShardConfig(1, 1))
}

// requireRetired fails the test unless NodeRemoved reports want.
func (r *stoppedRemovalReplica) requireRetired(t *testing.T, want bool) {
	t.Helper()
	got, err := r.db.NodeRemoved(1, 1)
	if err != nil {
		t.Fatalf("NodeRemoved: %v", err)
	}
	if got != want {
		t.Fatalf("NodeRemoved = %v, want %v", got, want)
	}
}

// requireRemovalPathGone fails the test unless nothing exists at path.
func requireRemovalPathGone(t *testing.T, what, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s is still there (stat err %v): %s", what, err, path)
	}
}

// failIntentFileSyncFS makes the first file CreateTemp creates in intentDir
// fail its Sync.
type failIntentFileSyncFS struct {
	osSnapshotFS
	mu        sync.Mutex
	intentDir string
	fired     bool
}

func (f *failIntentFileSyncFS) arm(intentDir string) {
	f.mu.Lock()
	f.intentDir = intentDir
	f.mu.Unlock()
}

func (f *failIntentFileSyncFS) CreateTemp(dir, pattern string) (snapshotFile, error) {
	file, err := f.osSnapshotFS.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fired || f.intentDir == "" || filepath.Clean(dir) != f.intentDir {
		return file, nil
	}
	f.fired = true
	return failSyncIntentFile{snapshotFile: file}, nil
}

// failSyncIntentFile is an open file whose Sync fails.
type failSyncIntentFile struct {
	snapshotFile
}

func (failSyncIntentFile) Sync() error { return errInjectedIntentFileSync }

// failIntentDropSyncFS fails the first Open of intentDir after the published
// intent file was removed, which is the directory sync that makes dropping
// the intent durable. The syncs made while the intent is written pass.
type failIntentDropSyncFS struct {
	osSnapshotFS
	mu        sync.Mutex
	intent    string
	intentDir string
	failNext  bool
	fired     bool
}

func (f *failIntentDropSyncFS) watch(intent string) {
	f.mu.Lock()
	f.intent, f.intentDir = intent, filepath.Dir(intent)
	f.mu.Unlock()
}

func (f *failIntentDropSyncFS) used() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fired
}

func (f *failIntentDropSyncFS) Remove(name string) error {
	if err := f.osSnapshotFS.Remove(name); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.fired && f.intent != "" && filepath.Clean(name) == f.intent {
		f.failNext = true
	}
	return nil
}

func (f *failIntentDropSyncFS) Open(name string) (snapshotFile, error) {
	f.mu.Lock()
	fail := f.failNext && filepath.Clean(name) == f.intentDir
	if fail {
		f.failNext, f.fired = false, true
	}
	f.mu.Unlock()
	if fail {
		return nil, errInjectedIntentDropSync
	}
	return f.osSnapshotFS.Open(name)
}

// TestRemoveData_IntentFileSyncFailureDoesNotRetire: an intent whose content
// may not be on disk must not be relied on, so a failed sync of the intent
// file stops RemoveData before anything is retired or deleted, and leaves no
// file behind in the intent directory.
func TestRemoveData_IntentFileSyncFailureDoesNotRetire(t *testing.T) {
	fsys := &failIntentFileSyncFS{}
	r := newStoppedRemovalReplica(t, nil, withSnapshotFS(fsys))
	fsys.arm(r.intentDir)

	if err := r.host.RemoveData(1, 1); !errors.Is(err, errInjectedIntentFileSync) {
		t.Fatalf("RemoveData with a failing intent file sync: err = %v, want %v", err, errInjectedIntentFileSync)
	}
	r.requireRetired(t, false)
	if _, err := os.Stat(r.snapFile); err != nil {
		t.Fatalf("the failed RemoveData removed the snapshot file: %v", err)
	}
	requireRemovalPathGone(t, "a published removal intent", removeDataIntentFile(r.hostCfg.NodeHostDir, 1, 1))
	entries, err := os.ReadDir(r.intentDir)
	if err != nil {
		t.Fatalf("read the intent directory: %v", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".intent-") {
			t.Fatalf("the failed RemoveData left the temporary intent %s", e.Name())
		}
	}

	if err := r.host.RemoveData(1, 1); err != nil {
		t.Fatalf("second RemoveData: %v", err)
	}
	r.requireRetired(t, true)
	requireRemovalPathGone(t, "the snapshot directory", r.snapDir)
}

// TestRemoveData_IntentDropSyncFailureIsReported: RemoveData reports success,
// and fires OnNodeDeleted, only once dropping the intent is durable. The
// repeated call finishes the removal and fires the event once.
func TestRemoveData_IntentDropSyncFailureIsReported(t *testing.T) {
	fsys := &failIntentDropSyncFS{}
	var deleted atomic.Int32
	r := newStoppedRemovalReplica(t, &deleted, withSnapshotFS(fsys))
	intent := removeDataIntentFile(r.hostCfg.NodeHostDir, 1, 1)
	fsys.watch(intent)

	err := r.host.RemoveData(1, 1)
	if !fsys.used() {
		t.Fatalf("RemoveData (err %v) never synced the intent directory after removing the intent", err)
	}
	if !errors.Is(err, errInjectedIntentDropSync) {
		t.Fatalf("RemoveData with a failing sync after the intent was dropped: err = %v, want %v",
			err, errInjectedIntentDropSync)
	}
	if n := deleted.Load(); n != 0 {
		t.Fatalf("OnNodeDeleted fired %d times for the failed RemoveData, want 0", n)
	}

	if err := r.host.RemoveData(1, 1); err != nil {
		t.Fatalf("second RemoveData: %v", err)
	}
	requireRemovalPathGone(t, "the snapshot directory", r.snapDir)
	requireRemovalPathGone(t, "the removal intent", intent)
	r.requireRetired(t, true)
	if n := deleted.Load(); n != 1 {
		t.Fatalf("OnNodeDeleted fired %d times after the second RemoveData, want 1", n)
	}
}

// TestRemoveData_RefusesStartAndSecondRemovalWhileRunning: a start let in
// between RemoveData's checks and the retirement would run a replica whose
// data is being deleted, so both a start and a second removal are refused
// with ErrImportInProgress, before they change anything, until the running
// RemoveData returns.
func TestRemoveData_RefusesStartAndSecondRemovalWhileRunning(t *testing.T) {
	r := newStoppedRemovalReplica(t, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseRemoval := func() { releaseOnce.Do(func() { close(release) }) }
	// Registered after the host's cleanup, so it runs first and a failed
	// check does not leave Close waiting on the held removal.
	t.Cleanup(releaseRemoval)
	// Only the first retirement is held: a second removal that is wrongly
	// let in must return and be reported, not block here.
	var retirements atomic.Int32
	r.db.mu.Lock()
	r.db.onRetire = func() {
		if retirements.Add(1) == 1 {
			close(entered)
			<-release
		}
	}
	r.db.mu.Unlock()

	removeErr := make(chan error, 1)
	go func() { removeErr <- r.host.RemoveData(1, 1) }()
	select {
	case <-entered:
	case err := <-removeErr:
		t.Fatalf("RemoveData returned (err %v) without retiring the replica", err)
	case <-time.After(10 * time.Second):
		t.Fatal("RemoveData never reached the retirement of the replica")
	}

	var created atomic.Int32
	create := func(shardID, replicaID uint64) interface{} {
		created.Add(1)
		return testCreateFunc(shardID, replicaID)
	}
	if err := r.start(create); !errors.Is(err, ErrImportInProgress) {
		t.Fatalf("StartShard while RemoveData of the replica was running: err = %v, want %v", err, ErrImportInProgress)
	}
	if n := created.Load(); n != 0 {
		t.Fatalf("the refused StartShard called its create function %d times, want 0", n)
	}
	if _, loaded := r.host.nodes.Load(uint64(1)); loaded {
		t.Fatal("the refused StartShard left the shard in the host's node map")
	}
	if err := r.host.RemoveData(1, 1); !errors.Is(err, ErrImportInProgress) {
		t.Fatalf("a second RemoveData while the first was running: err = %v, want %v", err, ErrImportInProgress)
	}
	if n := retirements.Load(); n != 1 {
		t.Fatalf("the replica was retired %d times while the first RemoveData was running, want 1", n)
	}

	releaseRemoval()
	select {
	case err := <-removeErr:
		if err != nil {
			t.Fatalf("held RemoveData: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the held RemoveData did not return after its release")
	}
	if err := r.start(create); !errors.Is(err, ErrReplicaRetired) {
		t.Fatalf("StartShard after RemoveData: err = %v, want %v", err, ErrReplicaRetired)
	}
}

// TestRelocate_PendingRemoveDataRefused: a replica whose RemoveData has not
// finished is not relocated. The refusal writes no record and leaves the
// removal pending; once the removal intent is gone, the same call with the
// same copy moves the replica.
func TestRelocate_PendingRemoveDataRefused(t *testing.T) {
	root, d := newRelocateDirs(t)
	dirA, dirB := filepath.Join(root, "a"), filepath.Join(root, "b")
	seedRelocateReplica(t, d, dirA, true)
	copyTree(t, dirA, dirB)
	h := newRelocateHost(t, d)
	defer mustCloseHost(t, h)

	bootBefore, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || !ok || bootBefore.DataDir != dirA {
		t.Fatalf("bootstrap record before the call = %+v, %v, %v; want DataDir %s", bootBefore, ok, err, dirA)
	}
	snapBefore, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil {
		t.Fatalf("GetSnapshot before the call: %v", err)
	}
	snapDir := engine.ReplicaSnapshotDir(shardSnapshotBaseDir("", dirA, relocateShard), relocateShard, relocateReplica)
	if err := h.writeRemoveDataIntent(relocateShard, relocateReplica, snapDir); err != nil {
		t.Fatalf("writeRemoveDataIntent: %v", err)
	}

	res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB)
	var re *RelocateReplicaError
	if !errors.As(err, &re) || re.Op != "pending RemoveData" || !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("RelocateReplica with a pending RemoveData = %+v, %v; want *RelocateReplicaError with Op %q matching ErrInvalidOperation",
			res, err, "pending RemoveData")
	}
	if res.Changed {
		t.Fatalf("the refused RelocateReplica = %+v, want Changed false", res)
	}
	bootAfter, ok, err := h.logdb.GetBootstrap(relocateShard, relocateReplica)
	if err != nil || !ok || !reflect.DeepEqual(bootAfter, bootBefore) {
		t.Fatalf("bootstrap record after the refusal = %+v, %v, %v; want %+v", bootAfter, ok, err, bootBefore)
	}
	snapAfter, err := h.logdb.GetSnapshot(relocateShard, relocateReplica)
	if err != nil || !reflect.DeepEqual(snapAfter, snapBefore) {
		t.Fatalf("snapshot record after the refusal = %+v, %v; want %+v", snapAfter, err, snapBefore)
	}
	if p, pending, err := h.readRemoveDataIntent(relocateShard, relocateReplica); err != nil || !pending || p != snapDir {
		t.Fatalf("removal intent after the refusal = %q, %v, %v; want %q pending", p, pending, err, snapDir)
	}

	if err := h.clearRemoveDataIntent(relocateShard, relocateReplica); err != nil {
		t.Fatalf("clearRemoveDataIntent: %v", err)
	}
	if res, err := h.RelocateReplica(relocateShard, relocateReplica, dirB); err != nil || !res.Changed {
		t.Fatalf("RelocateReplica after the intent was cleared = %+v, %v; want changed", res, err)
	}
}
