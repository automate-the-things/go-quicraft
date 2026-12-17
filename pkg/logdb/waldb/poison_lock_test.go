package waldb

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
)

// poisonLockCase is one writer that passes a write gate and then waits for a
// lock the test holds.
type poisonLockCase struct {
	name  string
	write func(db *DB) error
	// stage and passes say when the writer is known to be past the check
	// that precedes the held lock: the test waits until the writer has
	// passed the gate stage that many times. A writer reaching the held
	// lock does nothing before it but that wait.
	stage  gateStage
	passes int
}

// awaitGate installs a gateHook on db that closes the returned channel once a
// writer has passed stage n times.
func awaitGate(db *DB, stage gateStage, n int) <-chan struct{} {
	reached := make(chan struct{})
	var mu sync.Mutex
	seen := 0
	db.gateHook = func(s gateStage) {
		if s != stage {
			return
		}
		mu.Lock()
		defer mu.Unlock()
		seen++
		if seen == n {
			close(reached)
		}
	}
	return reached
}

// runPoisonLockCase holds lock, starts the writer, waits on the gate hook
// until the writer is past its last check before lock, poisons the DB, as
// the holder of the lock would on an fsync failure, and releases lock. The
// writer must then refuse with ErrDBPoisoned instead of validating,
// appending or publishing on a fail-stopped DB.
func runPoisonLockCase(t *testing.T, db *DB, lock sync.Locker, c poisonLockCase) {
	t.Helper()
	reached := awaitGate(db, c.stage, c.passes)
	lock.Lock()
	done := make(chan error, 1)
	go func() { done <- c.write(db) }()
	select {
	case <-reached:
	case err := <-done:
		lock.Unlock()
		t.Fatalf("%s returned %v before reaching the held lock", c.name, err)
	case <-time.After(10 * time.Second):
		lock.Unlock()
		t.Fatalf("%s did not pass its gate", c.name)
	}
	db.poison(errors.New("injected fsync failure"))
	lock.Unlock()
	select {
	case err := <-done:
		if !errors.Is(err, ErrDBPoisoned) {
			t.Fatalf("%s after poisoning: got %v, want ErrDBPoisoned", c.name, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", c.name)
	}
}

// TestWriterRechecksPoisonAfterShardLock covers every writer that passes
// writeGate and then waits for a shard's lock.
func TestWriterRechecksPoisonAfterShardLock(t *testing.T) {
	const shardID, replicaID = 3, 1
	cases := []poisonLockCase{
		{name: "SaveState", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.SaveState([]logdb.Update{{
				ShardID: shardID, ReplicaID: replicaID,
				State:   logdb.State{Term: 2, Vote: 1},
				Entries: []logdb.Entry{{Index: 1, Term: 2, Cmd: []byte("x")}},
			}})
		}},
		// SaveNodeState and SaveEntries pass writeGate once themselves and
		// once more in SaveState, which then takes the shard lock.
		{name: "SaveNodeState", stage: gateEntry, passes: 2, write: func(db *DB) error {
			return db.SaveNodeState(shardID, replicaID, logdb.State{Term: 2, Vote: 1})
		}},
		{name: "SaveEntries", stage: gateEntry, passes: 2, write: func(db *DB) error {
			return db.SaveEntries(shardID, replicaID, []logdb.Entry{{Index: 1, Term: 2}})
		}},
		{name: "RemoveEntriesTo", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.RemoveEntriesTo(shardID, replicaID, 1)
		}},
		{name: "Compact", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.Compact(shardID, replicaID)
		}},
		{name: "SaveSnapshot", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.SaveSnapshot(shardID, replicaID, logdb.Snapshot{Index: 5, Term: 2})
		}},
		{name: "RemoveNodeData", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.RemoveNodeData(shardID, replicaID)
		}},
		{name: "saveBootstrap", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.saveBootstrap(shardID, replicaID, logdb.Bootstrap{Join: true})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := openTestDB(t)
			runPoisonLockCase(t, db, &db.getShard(shardID).mu, c)
			if _, err := db.GetState(shardID, replicaID); err == nil {
				t.Fatalf("%s stored a hard state on a poisoned DB", c.name)
			}
			if _, err := db.GetSnapshot(shardID, replicaID); err == nil {
				t.Fatalf("%s stored a snapshot on a poisoned DB", c.name)
			}
		})
	}
}

// TestWriterRechecksPoisonAfterRegistryLock covers every writer that passes
// its last write gate and then waits for the retired-replica registry's
// lock: a second removal queued behind one that poisons the DB must not
// publish a registry on a fail-stopped DB.
func TestWriterRechecksPoisonAfterRegistryLock(t *testing.T) {
	const shardID, replicaID = 3, 1
	cases := []poisonLockCase{
		// RemoveNodeData passes writeGateLocked under the shard lock, then
		// takes the registry lock.
		{name: "RemoveNodeData", stage: gateLocked, passes: 1, write: func(db *DB) error {
			return db.RemoveNodeData(shardID, replicaID)
		}},
		// retireNodes passes writeGate, then takes the registry lock.
		{name: "retireNodes", stage: gateEntry, passes: 1, write: func(db *DB) error {
			return db.retireNodes([]logdb.NodeInfo{{ShardID: shardID, ReplicaID: replicaID}})
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := openTestDB(t)
			runPoisonLockCase(t, db, &db.retired.writeMu, c)
			removed, err := db.NodeRemoved(shardID, replicaID)
			if err != nil {
				t.Fatalf("NodeRemoved: %v", err)
			}
			if removed {
				t.Fatalf("%s retired the replica on a poisoned DB", c.name)
			}
		})
	}
}

// heldDirSyncFS holds the Sync of the handle opened for dir, once armed, until
// release is closed, and then fails it with err: a directory fsync that fails
// after a retirement renamed its registry into place.
type heldDirSyncFS struct {
	FS
	mu      sync.Mutex
	dir     string
	entered chan struct{}
	release chan struct{}
	err     error
}

func (f *heldDirSyncFS) Open(name string) (File, error) {
	file, err := f.FS.Open(name)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	held := f.dir != "" && name == f.dir
	if held {
		f.dir = ""
	}
	f.mu.Unlock()
	if held {
		return &heldSyncFile{File: file, fs: f}, nil
	}
	return file, nil
}

type heldSyncFile struct {
	File
	fs *heldDirSyncFS
}

func (f *heldSyncFile) Sync() error {
	close(f.fs.entered)
	<-f.fs.release
	return f.fs.err
}

// TestRetirementQueuedBehindDirSyncFailure covers a second retirement, of a
// replica on another shard, that waits for the registry lock while the first
// retirement's directory fsync fails after its rename. The first must poison
// the DB before it releases the lock: otherwise the second passes its gate
// and rewrites the registry from the in-memory set, which lacks the first
// retirement, and a reopen no longer finds the first replica retired.
// queuedWait bounds how long the held poison step waits for a queued
// retirement that, with the fix, cannot run until the step returns.
const queuedWait = 500 * time.Millisecond

func TestRetirementQueuedBehindDirSyncFailure(t *testing.T) {
	dir := t.TempDir()
	hfs := &heldDirSyncFS{FS: defaultFS(), entered: make(chan struct{}), release: make(chan struct{}), err: errors.New("injected directory fsync failure")}
	db, err := Open(dir, WithFS(hfs), WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer db.Close()
	first := logdb.NodeInfo{ShardID: 3, ReplicaID: 1}
	second := logdb.NodeInfo{ShardID: 4, ReplicaID: 1}

	// The second writer is queued on the registry lock once it has passed
	// writeGate: the first writer passed it before taking the lock.
	queued := awaitGate(db, gateEntry, 2)
	// The poison step is held until the second retirement has returned, or
	// has waited queuedWait without returning. Fixed, poison runs under the
	// registry lock, so the second cannot run until the step returns and is
	// then refused. Were poison called after the lock is released, the
	// second would take the lock, see no poison, and publish while the step
	// is held: it returns, and the check below fails.
	secondFinished := make(chan struct{})
	var holdOnce sync.Once
	db.poisonHook = func(error) {
		holdOnce.Do(func() {
			select {
			case <-secondFinished:
			case <-time.After(queuedWait):
			}
		})
	}
	hfs.mu.Lock()
	hfs.dir = dir
	hfs.mu.Unlock()

	firstDone := make(chan error, 1)
	go func() { firstDone <- db.retireNodes([]logdb.NodeInfo{first}) }()
	select {
	case <-hfs.entered:
	case err := <-firstDone:
		t.Fatalf("first retirement returned %v before its directory fsync", err)
	case <-time.After(10 * time.Second):
		t.Fatal("first retirement did not reach its directory fsync")
	}
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- db.retireNodes([]logdb.NodeInfo{second})
		close(secondFinished)
	}()
	select {
	case <-queued:
	case err := <-secondDone:
		t.Fatalf("second retirement returned %v while the first held the registry lock", err)
	case <-time.After(10 * time.Second):
		t.Fatal("second retirement did not pass its write gate")
	}
	close(hfs.release)

	for name, done := range map[string]chan error{"first": firstDone, "second": secondDone} {
		select {
		case err := <-done:
			if !errors.Is(err, ErrDBPoisoned) && name == "second" {
				t.Fatalf("second retirement behind a failed directory fsync: got %v, want ErrDBPoisoned", err)
			}
			if err == nil {
				t.Fatalf("%s retirement succeeded", name)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("%s retirement did not return", name)
		}
	}
	if err := db.Close(); err != nil && !errors.Is(err, ErrDBPoisoned) {
		t.Fatalf("Close: %v", err)
	}

	db, err = Open(dir, WithBlockSize(1024), WithMaxFileSize(64*1024))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db.Close()
	removed, err := db.NodeRemoved(first.ShardID, first.ReplicaID)
	if err != nil {
		t.Fatalf("NodeRemoved: %v", err)
	}
	if !removed {
		t.Fatal("the first retirement, renamed into place, is gone after a reopen")
	}
}

// TestRetireGatedFailsPublishedUnderLock checks that a directory fsync that
// fails after the rename is reported to failPublished while the registry's
// write lock is still held, so the caller's poison flag is set before any
// queued retirement can take the lock and pass its gate.
func TestRetireGatedFailsPublishedUnderLock(t *testing.T) {
	dir := t.TempDir()
	ffs := &dirSyncFailFS{FS: defaultFS(), failDir: dir, syncErr: errors.New("injected directory fsync failure")}
	r := &retiredRegistry{set: make(map[nodeKey]struct{})}
	called := false
	published, err := r.retireGated(nil, func(cause error) {
		called = true
		if r.writeMu.TryLock() {
			r.writeMu.Unlock()
			t.Error("failPublished ran after the registry's write lock was released")
		}
		if cause == nil {
			t.Error("failPublished got a nil cause")
		}
	}, ffs, dir, []nodeKey{{ShardID: 3, ReplicaID: 1}}, false, nil)
	if err == nil || !published {
		t.Fatalf("retireGated = (%v, %v); want published with the fsync error", published, err)
	}
	if !called {
		t.Fatal("failPublished was not called for a failed fsync after the rename")
	}
}
