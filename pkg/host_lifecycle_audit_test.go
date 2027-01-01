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
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/rsm"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// TestAudit_MapLocalReadError_StateMachineClosed checks the StopShard
// interaction of the local read paths: a read that passed the stopped check
// and then found the state machine closed by StopShard reports the host's
// ErrClosed, as the stopped check itself does, not the internal rsm error
// callers cannot match.
func TestAudit_MapLocalReadError_StateMachineClosed(t *testing.T) {
	err := mapLocalReadError(rsm.ErrClosed)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("mapLocalReadError(rsm.ErrClosed) = %v, want errors.Is ErrClosed", err)
	}
}

// TestAudit_MapLocalReadError_ContextAndPassthrough checks the request
// deadline interaction: a raw context error from a read abandoned behind an
// Update carries both the quicraft sentinel and the context error, an error
// already carrying a sentinel is returned unchanged, and nil stays nil.
func TestAudit_MapLocalReadError_ContextAndPassthrough(t *testing.T) {
	if err := mapLocalReadError(nil); err != nil {
		t.Fatalf("mapLocalReadError(nil) = %v, want nil", err)
	}
	for _, tc := range []struct {
		in       error
		sentinel error
	}{
		{context.Canceled, ErrCanceled},
		{context.DeadlineExceeded, ErrTimeout},
	} {
		got := mapLocalReadError(tc.in)
		if !errors.Is(got, tc.sentinel) || !errors.Is(got, tc.in) {
			t.Fatalf("mapLocalReadError(%v) = %v, want errors.Is %v and %v", tc.in, got, tc.sentinel, tc.in)
		}
	}
	already := mapContextError(context.DeadlineExceeded)
	if got := mapLocalReadError(already); got != already {
		t.Fatalf("mapLocalReadError(mapped) = %v, want it unchanged", got)
	}
	other := errors.New("user lookup failed")
	if got := mapLocalReadError(other); got != other {
		t.Fatalf("mapLocalReadError(user error) = %v, want it unchanged", got)
	}
}

// TestAudit_WithDeadlineCause checks the request-deadline mapping of the
// Sync* waits: an ErrTimeout returned once the caller's deadline has passed
// also matches context.DeadlineExceeded (a *MaybeAppliedError keeps its
// type); a timeout without a deadline, or under a context that was
// cancelled rather than timed out, is unchanged.
func TestAudit_WithDeadlineCause(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	got := withDeadlineCause(expired, ErrTimeout)
	if !errors.Is(got, ErrTimeout) || !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("withDeadlineCause(expired, ErrTimeout) = %v, want both ErrTimeout and DeadlineExceeded", got)
	}
	mae := &MaybeAppliedError{Err: ErrTimeout}
	got = withDeadlineCause(expired, mae)
	var gotMAE *MaybeAppliedError
	if !errors.As(got, &gotMAE) || !errors.Is(got, context.DeadlineExceeded) || !errors.Is(got, ErrTimeout) {
		t.Fatalf("withDeadlineCause(expired, MaybeApplied) = %T %v, want *MaybeAppliedError with both causes", got, got)
	}
	if got := withDeadlineCause(context.Background(), ErrTimeout); got != ErrTimeout {
		t.Fatalf("withDeadlineCause(no deadline) = %v, want ErrTimeout unchanged", got)
	}
	cancelled, cancelNow := context.WithDeadline(context.Background(), time.Now().Add(time.Hour))
	cancelNow()
	if got := withDeadlineCause(cancelled, ErrTimeout); got != ErrTimeout {
		t.Fatalf("withDeadlineCause(cancelled) = %v, want ErrTimeout unchanged", got)
	}
	if got := withDeadlineCause(expired, ErrCanceled); got != ErrCanceled {
		t.Fatalf("withDeadlineCause(expired, ErrCanceled) = %v, want it unchanged", got)
	}
}

// TestAudit_LocalReadParkedBehindUpdateAcrossStopShard checks the StopShard
// interaction end to end: a QueryLocalNode parked behind a held Update when
// StopShard runs returns once the Update is released, with its result or the
// host's ErrClosed, never an internal error and never a hang.
func TestAudit_LocalReadParkedBehindUpdateAcrossStopShard(t *testing.T) {
	h, block, release := startBlockedShard(t)
	block()

	// No deadline on the read: two bounded waits run before release(), so
	// a read context of the same length could expire on a slow machine and
	// fail correct code with ErrTimeout. The waits below bound the test, and
	// cancel ends the read if one of them fails.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	readErr := make(chan error, 1)
	go func() {
		_, err := h.QueryLocalNode(ctx, 1, []byte("k"))
		readErr <- err
	}()
	// The read has passed its stopped check and is parked behind the
	// Update, waiting for the state machine's read guard.
	if err := waitForGoroutineIn(contextCancelBound,
		"(*StateMachine).rlockContext", "QueryLocalNode"); err != nil {
		release()
		t.Fatalf("the read never parked behind the held Update: %v", err)
	}

	// Loaded before StopShard starts: once it has run, the shard is gone
	// from the host's map.
	ns, err := h.loadNode(1)
	if err != nil {
		release()
		t.Fatalf("loadNode: %v", err)
	}
	stopErr := make(chan error, 1)
	go func() { stopErr <- h.StopShard(1) }()
	deadline := time.Now().Add(contextCancelBound)
	for !ns.stopped.Load() {
		if time.Now().After(deadline) {
			release()
			t.Fatalf("StopShard did not mark the shard stopped within %v", contextCancelBound)
		}
		time.Sleep(time.Millisecond)
	}
	release()

	select {
	case err := <-stopErr:
		if err != nil {
			t.Fatalf("StopShard = %v", err)
		}
	case <-time.After(contextCancelBound):
		t.Fatal("StopShard did not return after the Update was released")
	}
	select {
	case err := <-readErr:
		if err != nil && !errors.Is(err, ErrClosed) {
			t.Fatalf("QueryLocalNode across StopShard = %v, want a result or ErrClosed", err)
		}
	case <-time.After(contextCancelBound):
		t.Fatal("QueryLocalNode parked behind the Update never returned after StopShard")
	}
}

// waitForGoroutineIn waits until some goroutine's stack holds every one of
// frames.
func waitForGoroutineIn(timeout time.Duration, frames ...string) error {
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(timeout)
	for {
		n := runtime.Stack(buf, true)
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			found := true
			for _, f := range frames {
				if !strings.Contains(g, f) {
					found = false
					break
				}
			}
			if found {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return errors.New("no goroutine in " + strings.Join(frames, ", ") +
				" after " + timeout.String())
		}
		time.Sleep(time.Millisecond)
	}
}

// parkOnMutex waits for mu below depth more frames of its own, which makes its
// entry in the goroutine dump long.
func parkOnMutex(mu *sync.Mutex, depth int) {
	if depth > 0 {
		parkOnMutex(mu, depth-1)
		return
	}
	mu.Lock()
	defer mu.Unlock()
}

// TestWaitForGoroutine_FindsTheLastOfALongDump: a host starts workers by the
// number of CPUs, so the goroutine dump of a few hosts on a large machine is
// longer than 1 MiB. Both waits find a goroutine that stands beyond that.
func TestWaitForGoroutine_FindsTheLastOfALongDump(t *testing.T) {
	const goroutines, depth, long = 400, 40, 1 << 20
	var mu sync.Mutex
	var parked sync.WaitGroup
	mu.Lock()
	defer parked.Wait()
	defer mu.Unlock()
	for range goroutines {
		parked.Go(func() { parkOnMutex(&mu, depth) })
	}

	// The last goroutine of the dump, once every one of them is parked.
	var header string
	var at int
	buf := make([]byte, 32*long)
	if !waitUntil(contextCancelBound, func() bool {
		dump := string(buf[:runtime.Stack(buf, true)])
		waiting := 0
		for start, next := 0, 0; start < len(dump); start = next {
			next = len(dump)
			if i := strings.Index(dump[start:], "\n\n"); i >= 0 {
				next = start + i + 2
			}
			g := dump[start:next]
			if strings.Contains(g, "parkOnMutex(") && strings.Contains(g, "sync.(*Mutex).Lock") {
				waiting++
				at = start
				header = g[:strings.Index(g, "[")+1]
			}
		}
		return waiting == goroutines
	}) {
		t.Fatalf("not every one of %d goroutines waits for the mutex", goroutines)
	}
	if at <= long {
		t.Fatalf("the goroutine stands at byte %d of the dump, want it beyond %d", at, long)
	}

	// It is parked already, so one look has to be enough.
	if err := waitForGoroutineIn(0, header, "parkOnMutex("); err != nil {
		t.Errorf("waitForGoroutineIn: %v", err)
	}
	if err := waitForGoroutineBlockedOnMutex(0, header, "parkOnMutex("); err != nil {
		t.Errorf("waitForGoroutineBlockedOnMutex: %v", err)
	}
}

// startStoppedJoiner starts a joined replica (no members, join=true) with the
// given DataDir, stops it, and returns the host after checking that its
// bootstrap record is the join form: Join set, no Addresses, DataDir recorded.
func startStoppedJoiner(t *testing.T, shardID, replicaID uint64, dataDir string) *Host {
	t.Helper()
	h, err := NewHost(testHostConfig(t), WithLogDB(newMockLogDB()), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	scfg := testShardConfig(shardID, replicaID)
	scfg.DataDir = dataDir
	if err := h.StartShard(nil, true, testCreateFunc, scfg); err != nil {
		t.Fatalf("StartShard(join) failed: %v", err)
	}
	if err := h.StopShard(shardID); err != nil {
		t.Fatalf("StopShard failed: %v", err)
	}
	bs, ok, err := h.logdb.GetBootstrap(shardID, replicaID)
	if err != nil || !ok {
		t.Fatalf("GetBootstrap = ok %v, err %v; want the join's record", ok, err)
	}
	if !bs.Join || len(bs.Addresses) != 0 || bs.DataDir != dataDir {
		t.Fatalf("bootstrap = Join %v, Addresses %v, DataDir %q; want Join, none, %q",
			bs.Join, bs.Addresses, bs.DataDir, dataDir)
	}
	return h
}

// joinedDataDirs are the two layouts a joiner can record: the NodeHostDir
// tree (empty DataDir) and a custom DataDir.
func joinedDataDirs(t *testing.T) map[string]string {
	return map[string]string{"NodeHostDir": "", "custom DataDir": t.TempDir()}
}

// TestAudit_ResolveImportDataDir_JoinedRecordWithoutAddresses pins that the
// import path takes a joined replica's recorded DataDir as authoritative:
// the record has no Addresses, and none are needed to locate the tree.
func TestAudit_ResolveImportDataDir_JoinedRecordWithoutAddresses(t *testing.T) {
	const shardID, replicaID uint64 = 4431, 3
	for name, dataDir := range joinedDataDirs(t) {
		t.Run(name, func(t *testing.T) {
			h := startStoppedJoiner(t, shardID, replicaID, dataDir)
			got, err := h.resolveImportDataDir(shardID, replicaID, importOptions{})
			if err != nil || got != dataDir {
				t.Fatalf("resolveImportDataDir() = %q, %v; want the recorded %q", got, err, dataDir)
			}
			got, err = h.resolveImportDataDir(shardID, replicaID,
				importOptions{dataDir: dataDir, dataDirSet: true})
			if err != nil || got != dataDir {
				t.Fatalf("resolveImportDataDir(agreeing) = %q, %v; want %q", got, err, dataDir)
			}
			other := t.TempDir()
			_, err = h.resolveImportDataDir(shardID, replicaID,
				importOptions{dataDir: other, dataDirSet: true})
			var mm *ImportDataDirMismatchError
			if !errors.As(err, &mm) || mm.Recorded != dataDir || mm.Declared != other {
				t.Fatalf("resolveImportDataDir(disagreeing) = %v; want mismatch %q vs %q", err, dataDir, other)
			}
		})
	}
}

// TestAudit_RefuseDataDirChange_JoinedRecordWithoutAddresses pins that a
// joined replica's record, which has no Addresses, still guards its DataDir:
// a restart with the same DataDir is admitted and a changed one refused.
func TestAudit_RefuseDataDirChange_JoinedRecordWithoutAddresses(t *testing.T) {
	const shardID, replicaID uint64 = 4432, 3
	for name, dataDir := range joinedDataDirs(t) {
		t.Run(name, func(t *testing.T) {
			h := startStoppedJoiner(t, shardID, replicaID, dataDir)
			if err := h.refuseDataDirChange(shardID, replicaID, dataDir); err != nil {
				t.Fatalf("refuseDataDirChange(same) = %v, want nil", err)
			}
			other := t.TempDir()
			err := h.refuseDataDirChange(shardID, replicaID, other)
			var dc *dataDirChangedError
			if !errors.As(err, &dc) || dc.Recorded != dataDir || dc.Requested != other {
				t.Fatalf("refuseDataDirChange(changed) = %v; want dataDirChangedError %q -> %q", err, dataDir, other)
			}
			scfg := testShardConfig(shardID, replicaID)
			scfg.DataDir = dataDir
			if err := h.StartShard(nil, true, testCreateFunc, scfg); err != nil {
				t.Fatalf("restart with the recorded DataDir = %v, want nil", err)
			}
		})
	}
}

// newPendingRemovalHost returns a host whose replica (shardID, replicaID) has
// LogDB data but no readable bootstrap record (a legacy join), a snapshot
// imported under dataDirA, and a removal intent naming that tree left
// pending by a RemoveData whose intent directory sync failed.
func newPendingRemovalHost(t *testing.T, shardID, replicaID, index uint64, dataDirA string) (*Host, string) {
	t.Helper()
	cfg := testHostConfig(t)
	real := memdb.New()
	db := &removeDataLogDB{LogDB: real}
	fsys := &intentSyncFS{}
	h, err := NewHost(cfg, WithLogDB(db), WithoutTransport(), WithoutEncryption(), withSnapshotFS(fsys))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { _ = h.Close() })
	if err := real.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{
		Addresses: map[uint64]string{replicaID: "127.0.0.1:5000"},
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	db.set(0, true)
	artifact := buildSnapshotArtifact(t, index, 5, 0, proto.Membership{},
		snapshotEnvelope([]byte("TREE-A")))
	if err := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(artifact),
		WithImportDataDir(dataDirA)); err != nil {
		t.Fatalf("ImportSnapshot into A: %v", err)
	}
	dirA := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(cfg.NodeHostDir, dataDirA, shardID), shardID, replicaID)
	fsys.watch(cfg.NodeHostDir)
	if err := h.RemoveData(shardID, replicaID); !errors.Is(err, errInjectedIntentDirSync) {
		t.Fatalf("RemoveData with a failing intent directory sync: err = %v, want %v",
			err, errInjectedIntentDirSync)
	}
	if p, pending, err := h.readRemoveDataIntent(shardID, replicaID); err != nil || !pending || p != dirA {
		t.Fatalf("removal intent = %q, %v (err %v), want %q pending", p, pending, err, dirA)
	}
	if removed, err := h.logdb.NodeRemoved(shardID, replicaID); err != nil || removed {
		t.Fatalf("NodeRemoved after the failed intent sync = %v (err %v), want false", removed, err)
	}
	return h, dirA
}

// TestAudit_ImportSnapshot_RefusedWhileRemovalIntentPending: a pending
// removal intent names the tree RemoveData's retry deletes, so an import of a
// newer snapshot into another tree must be refused: accepting it recorded the
// snapshot under B, the retry retired the replica, dropped B's record and
// deleted only A, and B's snapshot data stayed orphaned.
func TestAudit_ImportSnapshot_RefusedWhileRemovalIntentPending(t *testing.T) {
	const shardID, replicaID uint64 = 7, 3
	dataDirA, dataDirB := t.TempDir(), t.TempDir()
	h, dirA := newPendingRemovalHost(t, shardID, replicaID, 900, dataDirA)
	dirB := engine.ReplicaSnapshotDir(
		shardSnapshotBaseDir(h.cfg.NodeHostDir, dataDirB, shardID), shardID, replicaID)

	newer := buildSnapshotArtifact(t, 1000, 6, 0, proto.Membership{},
		snapshotEnvelope([]byte("TREE-B")))
	importErr := h.ImportSnapshot(context.Background(), shardID, bytes.NewReader(newer),
		WithImportDataDir(dataDirB))
	if !errors.Is(importErr, ErrInvalidOperation) {
		t.Errorf("ImportSnapshot while a removal intent is pending: err = %v, want ErrInvalidOperation", importErr)
	}
	var rpe *removalPendingError
	if !errors.As(importErr, &rpe) || rpe.ShardID != shardID || rpe.ReplicaID != replicaID || rpe.Dir != dirA {
		t.Errorf("ImportSnapshot refusal = %T %v, want *removalPendingError naming %s", importErr, importErr, dirA)
	}
	if ss, err := h.logdb.GetSnapshot(shardID, replicaID); err != nil || ss.Index != 900 {
		t.Errorf("recorded snapshot after the import = %+v (err %v), want index 900 under A", ss, err)
	}

	if err := h.RemoveData(shardID, replicaID); err != nil {
		t.Fatalf("RemoveData retry: %v", err)
	}
	for _, dir := range []string{dirA, dirB} {
		if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("snapshot directory left orphaned after the removal (stat err %v): %s", err, dir)
		}
	}
	if removed, err := h.logdb.NodeRemoved(shardID, replicaID); err != nil || !removed {
		t.Errorf("NodeRemoved after the retry = %v (err %v), want true", removed, err)
	}
	if _, pending, err := h.readRemoveDataIntent(shardID, replicaID); err != nil || pending {
		t.Errorf("removal intent after the retry pending = %v (err %v), want cleared", pending, err)
	}
}

// TestAudit_RefuseDataDirChange_PendingRemovalIntent: StartShard is the other
// path to a new snapshot record (the started node saves and receives
// snapshots). With no bootstrap record, a start whose DataDir places the
// replica's snapshots outside the tree a pending removal intent names is
// refused, so RemoveData's retry cannot delete one tree and orphan another.
// The intent's own tree is accepted.
func TestAudit_RefuseDataDirChange_PendingRemovalIntent(t *testing.T) {
	const shardID, replicaID uint64 = 7, 3
	dataDirA := t.TempDir()
	h, _ := newPendingRemovalHost(t, shardID, replicaID, 900, dataDirA)
	if err := h.refuseDataDirChange(shardID, replicaID, dataDirA); err != nil {
		t.Fatalf("refuseDataDirChange(the intent's DataDir) = %v, want nil", err)
	}
	// Drop the snapshot record so only the intent locates the tree.
	if err := h.logdb.RemoveNodeData(shardID, replicaID); err != nil {
		t.Fatalf("RemoveNodeData: %v", err)
	}
	if _, err := h.logdb.GetSnapshot(shardID, replicaID); !errors.Is(err, logdb.ErrNoSnapshot) {
		t.Fatalf("GetSnapshot after RemoveNodeData: err = %v, want ErrNoSnapshot", err)
	}
	other := t.TempDir()
	err := h.refuseDataDirChange(shardID, replicaID, other)
	var dce *dataDirChangedError
	if !errors.As(err, &dce) || dce.Recorded != dataDirA || dce.Requested != other {
		t.Fatalf("refuseDataDirChange(another DataDir) = %T %v, want *dataDirChangedError %q -> %q",
			err, err, dataDirA, other)
	}
}
