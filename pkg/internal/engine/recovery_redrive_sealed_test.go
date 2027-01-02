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

package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

const (
	// sealedWaitLine identifies the one log line a sealed wait writes.
	sealedWaitLine = "snapshot recovery waits for the seal barrier"
	// rejectedLine identifies the line an ordinary rejection writes.
	rejectedLine = "snapshot recovery rejected before the state machine restore"
)

// sealedRedriveFixture is a node whose raft log adopted an encrypted snapshot
// at redriveSnapshotIndex and holds one committed entry above it. No worker
// runs: attempt performs one recovery on the test's goroutine, through the
// step worker's own re-drive.
type sealedRedriveFixture struct {
	pool    *snapshotPool
	sw      *stepWorker
	node    *Node
	ss      *snapshotTestSnapshotter
	cb      *testCallback
	ws      *WorkSignal
	commitC chan *commitItem
	logs    *logCapture
	ldb     *snapshotTestLogDB
}

// newSealedRedriveFixture encrypts the snapshot under sealer and gives the
// pool barrier, which may be a wrapper of sealer or nil. A damaged artifact
// passes the check of its recorded hash and fails to decrypt.
func newSealedRedriveFixture(t *testing.T, sealer *testBarrier, barrier SnapshotBarrier, damaged bool) *sealedRedriveFixture {
	t.Helper()
	logs := &logCapture{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	ldb := newSnapshotTestLogDB()
	seedEncryptedSnapshot(t, ldb, sealer, damaged)

	f := &sealedRedriveFixture{
		ss:      newSnapshotTestSnapshotter(0),
		cb:      newTestCallback(),
		ws:      NewWorkSignal(1),
		commitC: make(chan *commitItem, 16),
		logs:    logs,
		ldb:     ldb,
	}
	stopC := make(chan struct{})
	t.Cleanup(func() { close(stopC) })
	f.pool = newSnapshotPool(1, ldb, barrier, f.cb, f.ws, stopC, nil)
	f.sw = newStepWorker(0, time.Millisecond, newTestSender(), f.ws, f.commitC, f.cb, stopC, nil)
	f.sw.snapshots = f.pool

	node, peer := newRecoveryTestNode(t, 1, 1, f.ss)
	f.node = node
	f.sw.loadNode(node)
	installAndCommitNext(t, node)
	item := f.step(t)
	if n := len(item.update.CommittedEntries); n != 0 {
		t.Fatalf("fixture: %d entries extracted before the snapshot was restored", n)
	}
	if err := peer.Commit(item.update); err != nil {
		t.Fatalf("fixture: commit the snapshot update: %v", err)
	}
	node.commitPending.Store(false)
	if !node.snapshotAdoptionPending() {
		t.Fatal("fixture: the node is not holding entries for the adopted snapshot")
	}

	// The recovery the snapshot receive queues.
	if !node.TryStartSnapshot() {
		t.Fatal("fixture: snapshot slot busy")
	}
	if err := f.pool.requestRecovery(1, 1, node); err != nil {
		t.Fatalf("requestRecovery: %v", err)
	}
	return f
}

// seedEncryptedSnapshot records a snapshot at redriveSnapshotIndex whose
// artifact is encrypted under barrier.
func seedEncryptedSnapshot(t *testing.T, ldb *snapshotTestLogDB, barrier *testBarrier, damaged bool) {
	t.Helper()
	var state [8]byte
	binary.LittleEndian.PutUint64(state[:], redriveSnapshotIndex)
	var artifact bytes.Buffer
	epoch, pinned, err := SealSnapshotFrames(barrier, 1, 1, redriveSnapshotIndex, bytes.NewReader(state[:]), &artifact)
	if err != nil {
		t.Fatalf("SealSnapshotFrames: %v", err)
	}
	for _, e := range pinned {
		barrier.DeregisterInFlightEpoch(e)
	}
	data := artifact.Bytes()
	if damaged {
		data[len(data)-1] ^= 0xFF
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, snapshotDataFile), data, 0o600); err != nil {
		t.Fatalf("write snapshot artifact: %v", err)
	}
	if err := writeTestSnapshotMetadata(dir, redriveSnapshotIndex, adoptSnapTerm, 1, 1, epoch,
		config.NoCompression); err != nil {
		t.Fatalf("write snapshot metadata: %v", err)
	}
	if err := ldb.SaveSnapshot(1, 1, logdb.Snapshot{
		Index:    redriveSnapshotIndex,
		Term:     adoptSnapTerm,
		Filepath: dir,
		Epoch:    epoch,
	}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
}

// step runs one step worker cycle and returns the update it handed on.
func (f *sealedRedriveFixture) step(t *testing.T) *commitItem {
	t.Helper()
	f.ws.Notify(1)
	f.sw.processReady()
	select {
	case item := <-f.commitC:
		return item
	default:
		t.Fatal("the step worker handed on no update")
		return nil
	}
}

// attempt runs the next recovery attempt: the queued one, or the owed re-drive
// with its backoff treated as elapsed. The snapshot slot and the recovering
// gate must be free afterwards.
func (f *sealedRedriveFixture) attempt(t *testing.T) {
	t.Helper()
	if len(f.pool.requestC) == 0 {
		if !f.node.redrive.pending() {
			t.Fatal("no recovery is queued and no re-drive is owed")
		}
		f.node.redrive.mu.Lock()
		f.node.redrive.dueAt = time.Time{}
		f.node.redrive.mu.Unlock()
		f.sw.redriveRecovery(f.node)
	}
	select {
	case req := <-f.pool.requestC:
		f.pool.handleRequest(req)
	default:
		t.Fatal("the owed re-drive queued no recovery")
	}
	if f.node.snapshotting.Load() || f.node.IsRecovering() {
		t.Fatalf("after an attempt: snapshot slot held = %v, recovering = %v; want both released",
			f.node.snapshotting.Load(), f.node.IsRecovering())
	}
	if _, busy := f.pool.inFlight.Load(uint64(1)); busy {
		t.Fatal("after an attempt the shard is still marked in flight")
	}
}

// attempts runs n attempts.
func (f *sealedRedriveFixture) attempts(t *testing.T, n int) {
	t.Helper()
	for range n {
		f.attempt(t)
	}
}

// recorded returns the recorded snapshot and, with change, first alters it.
func (f *sealedRedriveFixture) recorded(change func(rec *logdb.Snapshot)) logdb.Snapshot {
	f.ldb.mu.Lock()
	defer f.ldb.mu.Unlock()
	rec := f.ldb.snapshots[1]
	if change != nil {
		change(&rec)
		f.ldb.snapshots[1] = rec
	}
	return rec
}

// requireCause fails the test unless the last reported rejection carries want.
func (f *sealedRedriveFixture) requireCause(t *testing.T, want error) {
	t.Helper()
	f.cb.mu.Lock()
	defer f.cb.mu.Unlock()
	if n := len(f.cb.rejectedCauses); n == 0 || !errors.Is(f.cb.rejectedCauses[n-1], want) {
		t.Fatalf("reported causes = %v, want the last one to carry %v", f.cb.rejectedCauses, want)
	}
}

func (f *sealedRedriveFixture) setSealed(b *testBarrier, sealed bool) {
	b.mu.Lock()
	b.sealed = sealed
	b.mu.Unlock()
}

// requireWaiting fails the test unless the shard runs, still owes the
// recovery, holds its entries, and has reported exactly rejections rejections
// and waits sealed waits.
func (f *sealedRedriveFixture) requireWaiting(t *testing.T, rejections, waits int) {
	t.Helper()
	if f.node.IsFailed() || f.cb.shardFailedCount.Load() != 0 {
		t.Fatalf("failed = %v, OnShardFailed = %d; want the shard running",
			f.node.IsFailed(), f.cb.shardFailedCount.Load())
	}
	if !f.node.redrive.pending() {
		t.Fatal("no re-drive is owed while the recovery waits")
	}
	if !f.node.snapshotAdoptionPending() || f.node.LastApplied() != 0 {
		t.Fatalf("adoption pending = %v, lastApplied = %d; want the entries held and nothing applied",
			f.node.snapshotAdoptionPending(), f.node.LastApplied())
	}
	f.requireReports(t, rejections, waits)
	if got := f.cb.snapshotCallCount.Load(); got != 0 {
		t.Fatalf("OnSnapshotCompleted fired %d times for a recovery that has not run, want 0", got)
	}
}

func (f *sealedRedriveFixture) requireReports(t *testing.T, rejections, waits int) {
	t.Helper()
	if got := f.cb.snapshotRejected.Load(); got != int64(rejections) {
		t.Fatalf("OnSnapshotRejected fired %d times, want %d", got, rejections)
	}
	logs := f.logs.String()
	if got := strings.Count(logs, sealedWaitLine); got != waits {
		t.Fatalf("%d sealed wait lines logged, want %d:\n%s", got, waits, logs)
	}
	if got := strings.Count(logs, rejectedLine); got != rejections {
		t.Fatalf("%d rejection lines logged, want %d:\n%s", got, rejections, logs)
	}
}

// requireRecovered fails the test unless the snapshot was restored, no attempt
// is owed, and the held entry is handed on for apply.
func (f *sealedRedriveFixture) requireRecovered(t *testing.T) {
	t.Helper()
	if got := f.node.LastApplied(); got != redriveSnapshotIndex {
		t.Fatalf("lastApplied after the recovery = %d, want %d", got, redriveSnapshotIndex)
	}
	if got := f.ss.state.Load(); got != redriveSnapshotIndex {
		t.Fatalf("restored state = %d, want %d", got, redriveSnapshotIndex)
	}
	if f.node.IsFailed() || f.node.redrive.pending() {
		t.Fatalf("after the recovery: failed = %v, re-drive owed = %v; want neither",
			f.node.IsFailed(), f.node.redrive.pending())
	}
	item := f.step(t)
	if n := len(item.update.CommittedEntries); n != 1 {
		t.Fatalf("%d held entries handed on for apply after the recovery, want 1", n)
	}
	if got := item.update.CommittedEntries[0].Index; got != redriveSnapshotIndex+1 {
		t.Fatalf("held entry handed on at index %d, want %d", got, redriveSnapshotIndex+1)
	}
}

// requireExhausted fails the test unless the shard failed once, naming
// maxRecoveryAttempts attempts and carrying cause when it is not nil.
func (f *sealedRedriveFixture) requireExhausted(t *testing.T, cause error) {
	t.Helper()
	if !f.node.IsFailed() || f.cb.shardFailedCount.Load() != 1 {
		t.Fatalf("failed = %v, OnShardFailed = %d; want the shard failed once",
			f.node.IsFailed(), f.cb.shardFailedCount.Load())
	}
	f.cb.mu.Lock()
	failErr := f.cb.shardFailedCalls[0].err
	f.cb.mu.Unlock()
	var exhausted *SnapshotRecoveryExhaustedError
	if !errors.As(failErr, &exhausted) {
		t.Fatalf("OnShardFailed error = %T (%v), want *SnapshotRecoveryExhaustedError", failErr, failErr)
	}
	if exhausted.Attempts != maxRecoveryAttempts || exhausted.SnapshotIndex != redriveSnapshotIndex {
		t.Fatalf("exhausted error = %+v, want %d attempts at index %d",
			exhausted, maxRecoveryAttempts, redriveSnapshotIndex)
	}
	if cause != nil && !errors.Is(failErr, cause) {
		t.Fatalf("OnShardFailed error %v does not carry %v", failErr, cause)
	}
	if f.node.redrive.pending() {
		t.Fatal("a re-drive is owed on a failed shard")
	}
}

// TestRecoveryRedrive_SealedBarrierWaitsForUnseal: a recovery refused only
// because the barrier is sealed uses up no attempt however long the seal
// lasts, is logged once and reported to nobody, and runs after the unseal.
func TestRecoveryRedrive_SealedBarrierWaitsForUnseal(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, false)

	f.setSealed(barrier, true)
	for range 3 * maxRecoveryAttempts {
		f.attempt(t)
		f.requireWaiting(t, 0, 1)
	}

	f.setSealed(barrier, false)
	f.attempt(t)
	f.requireRecovered(t)
	f.requireReports(t, 0, 1)
}

// TestRecoveryRedrive_StopDuringSealedWait: a node that stops while its
// recovery waits for the unseal is not re-driven.
func TestRecoveryRedrive_StopDuringSealedWait(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, false)
	f.setSealed(barrier, true)
	f.attempts(t, 2)
	f.requireWaiting(t, 0, 1)

	f.node.Stop()
	f.node.redrive.mu.Lock()
	f.node.redrive.dueAt = time.Time{}
	f.node.redrive.mu.Unlock()
	f.setSealed(barrier, false)
	f.sw.redriveRecovery(f.node)
	if len(f.pool.requestC) != 0 || f.node.snapshotting.Load() {
		t.Fatal("a stopped node's waiting recovery was queued")
	}
}

// damagedSnapshotData returns the content of the artifact in dir with its last
// byte changed.
func damagedSnapshotData(t *testing.T, dir string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, snapshotDataFile))
	if err != nil {
		t.Fatalf("read the artifact: %v", err)
	}
	data[len(data)-1] ^= 0xFF
	return data
}

// writeAt writes data to path and gives the file the modification time at.
func writeAt(t *testing.T, path string, data []byte, at time.Time) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatalf("set the time of %s: %v", path, err)
	}
}

// modTime returns the modification time of path.
func modTime(t *testing.T, path string) time.Time {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.ModTime()
}

// TestRecoveryRedrive_ArtifactLostDuringSealedWait: an artifact that is lost
// or changed while its recovery waits for the unseal is rejected, reported and
// counted while the barrier is still sealed, and the last attempt fails the
// shard with that cause.
func TestRecoveryRedrive_ArtifactLostDuringSealedWait(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func(t *testing.T, f *sealedRedriveFixture, dir string)
		cause  error
	}{
		{"data removed", func(t *testing.T, _ *sealedRedriveFixture, dir string) {
			if err := os.Remove(filepath.Join(dir, snapshotDataFile)); err != nil {
				t.Fatal(err)
			}
		}, ErrSnapshotArtifactMissing},
		{"data truncated", func(t *testing.T, _ *sealedRedriveFixture, dir string) {
			path := filepath.Join(dir, snapshotDataFile)
			at := modTime(t, path)
			data := damagedSnapshotData(t, dir)
			writeAt(t, path, data[:len(data)-1], at)
		}, ErrSnapshotCorrupt},
		{"data changed in place", func(t *testing.T, _ *sealedRedriveFixture, dir string) {
			path := filepath.Join(dir, snapshotDataFile)
			writeAt(t, path, damagedSnapshotData(t, dir), modTime(t, path).Add(time.Hour))
		}, ErrSnapshotCorrupt},
		{"data replaced by a file of the same size and time", func(t *testing.T, _ *sealedRedriveFixture, dir string) {
			path := filepath.Join(dir, snapshotDataFile)
			writeAt(t, path+".new", damagedSnapshotData(t, dir), modTime(t, path))
			if err := os.Rename(path+".new", path); err != nil {
				t.Fatal(err)
			}
		}, ErrSnapshotCorrupt},
		{"metadata removed", func(t *testing.T, _ *sealedRedriveFixture, dir string) {
			if err := os.Remove(filepath.Join(dir, snapshotMetadataFile)); err != nil {
				t.Fatal(err)
			}
		}, ErrSnapshotCorrupt},
		{"another artifact recorded", func(t *testing.T, f *sealedRedriveFixture, _ string) {
			f.recorded(func(rec *logdb.Snapshot) { rec.Filepath = t.TempDir() })
		}, ErrSnapshotArtifactMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			barrier := newTestBarrier(3)
			f := newSealedRedriveFixture(t, barrier, barrier, false)
			f.setSealed(barrier, true)
			f.attempts(t, 2*maxRecoveryAttempts)
			f.requireWaiting(t, 0, 1)

			tc.damage(t, f, f.recorded(nil).Filepath)
			for i := 1; i < maxRecoveryAttempts; i++ {
				f.attempt(t)
				f.requireWaiting(t, i, 1)
				f.requireCause(t, tc.cause)
			}
			f.attempt(t)
			f.requireExhausted(t, tc.cause)
		})
	}
}

// TestRecoveryRedrive_RecordChangedDuringSealedWait: a snapshot record that
// changes while the recovery waits has its artifact checked against the new
// record, although the files are the same.
func TestRecoveryRedrive_RecordChangedDuringSealedWait(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, false)
	f.setSealed(barrier, true)
	f.attempts(t, 2)
	f.requireWaiting(t, 0, 1)

	f.recorded(func(rec *logdb.Snapshot) { rec.FileSize = 1 })
	f.attempt(t)
	f.requireWaiting(t, 1, 1)
	var mismatch *SnapshotSizeMismatchError
	if !errors.As(f.cb.rejectedCauses[0], &mismatch) {
		t.Fatalf("reported cause = %v, want *SnapshotSizeMismatchError", f.cb.rejectedCauses[0])
	}
}

// TestRecoveryRedrive_ArtifactRestoredDuringSealedWait: a rejection ends the
// wait and keeps its count; once the artifact is back the recovery waits
// again, logged as a new wait, and runs after the unseal.
func TestRecoveryRedrive_ArtifactRestoredDuringSealedWait(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, false)
	f.setSealed(barrier, true)
	f.attempts(t, 2)
	path := filepath.Join(f.recorded(nil).Filepath, snapshotDataFile)
	if err := os.Rename(path, path+".away"); err != nil {
		t.Fatal(err)
	}
	f.attempts(t, 2)
	f.requireWaiting(t, 2, 1)

	if err := os.Rename(path+".away", path); err != nil {
		t.Fatal(err)
	}
	f.attempts(t, 2*maxRecoveryAttempts)
	f.requireWaiting(t, 2, 2)
	if n := redriveContractRejected(f.node); n != 2 {
		t.Fatalf("%d rejected attempts counted, want 2", n)
	}

	f.setSealed(barrier, false)
	f.attempt(t)
	f.requireRecovered(t)
}

// TestRecoveryRedrive_SealedWaitVerifiesAtInterval: while the recovery waits,
// the artifact is not read on every poll, but it is read again when the last
// verification is sealedWaitVerifyInterval ago. That is what finds a change
// that keeps the file, its size and its time.
func TestRecoveryRedrive_SealedWaitVerifiesAtInterval(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, false)
	f.setSealed(barrier, true)
	f.attempt(t)
	f.requireWaiting(t, 0, 1)
	// age makes the last verification d older and returns when it was.
	age := func(d time.Duration) time.Time {
		f.node.redrive.mu.Lock()
		defer f.node.redrive.mu.Unlock()
		wait := f.node.redrive.sealedWait
		wait.verifiedAt = wait.verifiedAt.Add(-d)
		return wait.verifiedAt
	}

	// An unchanged artifact read again goes on waiting, in the same wait, and
	// the interval starts anew.
	before := age(sealedWaitVerifyInterval)
	f.attempt(t)
	f.requireWaiting(t, 0, 1)
	verifiedAt := age(0)
	if verifiedAt.Sub(before) < sealedWaitVerifyInterval {
		t.Fatalf("the artifact was not read again after the interval: verified at %v, before %v", verifiedAt, before)
	}

	path := filepath.Join(f.recorded(nil).Filepath, snapshotDataFile)
	writeAt(t, path, damagedSnapshotData(t, filepath.Dir(path)), modTime(t, path))
	f.attempts(t, 2*maxRecoveryAttempts)
	f.requireWaiting(t, 0, 1)
	if at := age(0); !at.Equal(verifiedAt) {
		t.Fatalf("the artifact was read again within the interval: verified at %v, before %v", at, verifiedAt)
	}

	age(sealedWaitVerifyInterval)
	f.attempt(t)
	f.requireWaiting(t, 1, 1)
	f.requireCause(t, ErrSnapshotCorrupt)
}

// TestRecoveryRedrive_SealedWaitEndsWithAnyOutcome: a recovery that ends in a
// rejection, or is declined as stale, keeps nothing of the wait before it.
func TestRecoveryRedrive_SealedWaitEndsWithAnyOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"rejected", &recoveryRejectedError{err: errors.New("test: rejected")}},
		{"stale", &SnapshotRecoveryStaleError{ShardID: 1, ReplicaID: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			barrier := newTestBarrier(3)
			f := newSealedRedriveFixture(t, barrier, barrier, false)
			f.setSealed(barrier, true)
			f.attempt(t)
			if f.node.redrive.waitingForUnseal() == nil {
				t.Fatal("fixture: the recovery is not waiting for the unseal")
			}
			f.pool.settleRecovery(snapshotRequest{shardID: 1, replicaID: 1, node: f.node}, tc.err, false)
			if f.node.redrive.waitingForUnseal() != nil {
				t.Fatal("the record of the wait outlived the wait")
			}
		})
	}
}

// sealOnDecryptBarrier is sealed by the decryption of a frame while arm is
// set, and refuses that frame as seal.Barrier does, with ErrBarrierSealed,
// joined with fault when one is set. With reopen it is unsealed again before
// the refusal is returned.
type sealOnDecryptBarrier struct {
	*testBarrier
	arm    bool
	reopen bool
	fault  error
}

func (b *sealOnDecryptBarrier) DecryptWithContext(dst, ciphertext, contextAAD []byte) ([]byte, error) {
	if !b.arm {
		return b.testBarrier.DecryptWithContext(dst, ciphertext, contextAAD)
	}
	b.set(!b.reopen)
	if b.fault != nil {
		return nil, errors.Join(seal.ErrBarrierSealed, b.fault)
	}
	return nil, seal.ErrBarrierSealed
}

func (b *sealOnDecryptBarrier) set(sealed bool) {
	b.mu.Lock()
	b.sealed = sealed
	b.mu.Unlock()
}

// TestRecoveryRedrive_SealedDuringDecryptWaits: a decryption refused by a
// barrier sealed in the middle of it makes the recovery wait like a barrier
// sealed before it, and costs no attempt whether the barrier is still sealed
// or unsealed again when the refusal is examined.
func TestRecoveryRedrive_SealedDuringDecryptWaits(t *testing.T) {
	t.Run("still sealed", func(t *testing.T) {
		inner := newTestBarrier(3)
		barrier := &sealOnDecryptBarrier{testBarrier: inner}
		f := newSealedRedriveFixture(t, inner, barrier, false)
		barrier.arm = true
		// Every attempt starts unsealed, so each one gets past the check of
		// the barrier, and each is a wait of its own.
		for i := 1; i <= 2*maxRecoveryAttempts; i++ {
			barrier.set(false)
			f.attempt(t)
			f.requireWaiting(t, 0, i)
		}
		// The barrier now stays sealed: the same wait goes on.
		f.attempts(t, maxRecoveryAttempts)
		f.requireWaiting(t, 0, 2*maxRecoveryAttempts)

		barrier.arm = false
		barrier.set(false)
		f.attempt(t)
		f.requireRecovered(t)
	})
	t.Run("unsealed again", func(t *testing.T) {
		inner := newTestBarrier(3)
		barrier := &sealOnDecryptBarrier{testBarrier: inner, reopen: true}
		f := newSealedRedriveFixture(t, inner, barrier, false)
		barrier.arm = true
		for i := 1; i <= 2*maxRecoveryAttempts; i++ {
			f.attempt(t)
			if barrier.IsSealed() {
				t.Fatal("fixture: the barrier is still sealed after the refusal")
			}
			f.requireWaiting(t, 0, i)
		}

		barrier.arm = false
		f.attempt(t)
		f.requireRecovered(t)
	})
}

// sealingFullScratchFS is a full disk: the first write to a scratch file it
// creates fails with ENOSPC, after onWrite has run.
type sealingFullScratchFS struct {
	osScratchFS
	onWrite func()
}

func (fsys sealingFullScratchFS) CreateTemp(dir, pattern string) (SnapshotFile, error) {
	f, err := fsys.osScratchFS.CreateTemp(dir, pattern)
	if err != nil {
		return nil, err
	}
	return &sealingFullScratchFile{SnapshotFile: f, onWrite: fsys.onWrite}, nil
}

type sealingFullScratchFile struct {
	SnapshotFile
	onWrite func()
}

func (f *sealingFullScratchFile) Write([]byte) (int, error) {
	f.onWrite()
	return 0, syscall.ENOSPC
}

// TestRecoveryRedrive_OtherFaultWhileSealedCounts: a fault that is not the
// barrier's sealed refusal, or that comes joined with one, is reported and
// counted although the barrier is sealed by the time it is examined, and the
// last one fails the shard with that fault.
func TestRecoveryRedrive_OtherFaultWhileSealedCounts(t *testing.T) {
	run := func(t *testing.T, f *sealedRedriveFixture, barrier *sealOnDecryptBarrier, fault error) {
		t.Helper()
		for i := 1; i <= maxRecoveryAttempts; i++ {
			barrier.set(false)
			f.attempt(t)
			if !barrier.IsSealed() {
				t.Fatal("fixture: the barrier is not sealed after the fault")
			}
			if i < maxRecoveryAttempts {
				f.requireWaiting(t, i, 0)
			}
		}
		f.requireExhausted(t, fault)
	}
	t.Run("full disk", func(t *testing.T) {
		inner := newTestBarrier(3)
		barrier := &sealOnDecryptBarrier{testBarrier: inner}
		f := newSealedRedriveFixture(t, inner, barrier, false)
		f.pool.scratchFS = sealingFullScratchFS{onWrite: func() { barrier.set(true) }}
		run(t, f, barrier, syscall.ENOSPC)
	})
	t.Run("joined with the refusal", func(t *testing.T) {
		inner := newTestBarrier(3)
		fault := errors.New("test: key store fault")
		barrier := &sealOnDecryptBarrier{testBarrier: inner, arm: true, fault: fault}
		f := newSealedRedriveFixture(t, inner, barrier, false)
		run(t, f, barrier, fault)
	})
}

// TestRecoveryRedrive_SealedKeepsEarlierRejections: a sealed wait neither
// raises nor clears the count of ordinary rejections around it, and each new
// seal is logged once.
func TestRecoveryRedrive_SealedKeepsEarlierRejections(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, true)
	f.attempts(t, 2)
	f.requireWaiting(t, 2, 0)

	f.setSealed(barrier, true)
	f.attempts(t, 2*maxRecoveryAttempts)
	f.requireWaiting(t, 2, 1)

	f.setSealed(barrier, false)
	f.attempt(t)
	f.requireWaiting(t, 3, 1)

	f.setSealed(barrier, true)
	f.attempts(t, 2*maxRecoveryAttempts)
	f.requireWaiting(t, 3, 2)

	f.setSealed(barrier, false)
	f.attempt(t)
	f.requireWaiting(t, 4, 2)
	f.attempt(t)
	f.requireExhausted(t, nil)
}

// TestRecoveryRedrive_MissingBarrierStillExhausts: an encrypted snapshot on a
// host with no barrier at all has no unseal to wait for, so every attempt
// counts and the last one fails the shard.
func TestRecoveryRedrive_MissingBarrierStillExhausts(t *testing.T) {
	f := newSealedRedriveFixture(t, newTestBarrier(3), nil, false)
	f.attempts(t, maxRecoveryAttempts-1)
	f.requireWaiting(t, maxRecoveryAttempts-1, 0)
	f.attempt(t)
	f.requireExhausted(t, ErrSnapshotEncryptedBarrierUnavailable)
}

// TestRecoveryRedrive_DamagedArtifactStillExhausts: an artifact that does not
// decrypt under an unsealed barrier counts on every attempt, and the last one
// fails the shard.
func TestRecoveryRedrive_DamagedArtifactStillExhausts(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, true)
	f.attempts(t, maxRecoveryAttempts-1)
	f.requireWaiting(t, maxRecoveryAttempts-1, 0)
	f.attempt(t)
	f.requireExhausted(t, nil)
}

// TestRecoveryRedrive_FirstRetryAfterUnsealVerifies: the first attempt after
// the unseal checks the artifact although the last verification is recent and
// the file attributes are unchanged. Damaged metadata is an ordinary
// corruption, found before the state machine is touched.
func TestRecoveryRedrive_FirstRetryAfterUnsealVerifies(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, false)
	f.setSealed(barrier, true)
	f.attempts(t, 2)
	f.requireWaiting(t, 0, 1)

	path := filepath.Join(f.recorded(nil).Filepath, snapshotMetadataFile)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	meta, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	meta[len(meta)-1] ^= 0xFF
	writeAt(t, path, meta, before.ModTime())
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !sameFileState(before, after) {
		t.Fatal("fixture: the damage changed the attributes of the metadata file")
	}
	// Still sealed and within the interval: the damage is not seen yet.
	f.attempt(t)
	f.requireWaiting(t, 0, 1)

	f.setSealed(barrier, false)
	f.attempt(t)
	f.requireWaiting(t, 1, 1)
	f.requireCause(t, ErrSnapshotCorrupt)
	if got := f.ss.state.Load(); got != 0 {
		t.Fatalf("the state machine was restored to %d from a damaged artifact", got)
	}
}

// heldWriteFixture is a sealedRedriveFixture whose recovery waits for the
// unseal while a log write of the same shard is held at the same barrier. The
// step worker reaches the recovery through processReady only.
type heldWriteFixture struct {
	*sealedRedriveFixture
	hold   *sealHoldFixture
	sender *testSender
	entry  uint64 // index of the entry the held write carries
}

func newHeldWriteFixture(t *testing.T, f *sealedRedriveFixture) *heldWriteFixture {
	t.Helper()
	h, item := newPendingWriteFixture(t, f)
	h.write(t, item)
	h.requireHeld(t)
	return h
}

// newPendingWriteFixture returns the fixture with the log write extracted by
// the step worker and not yet given to the commit worker.
func newPendingWriteFixture(t *testing.T, f *sealedRedriveFixture) (*heldWriteFixture, *commitItem) {
	t.Helper()
	h := &heldWriteFixture{
		sealedRedriveFixture: f,
		hold:                 newSealHoldFixture(t, 1),
		sender:               newTestSender(),
		entry:                redriveSnapshotIndex + 2,
	}
	h.hold.cw.sender = h.sender
	h.hold.cw.workSignal = f.ws
	// Not due yet, so the cycle that extracts the write queues no recovery.
	h.setDue(time.Now().Add(time.Hour))
	if !f.node.Deliver(proto.Message{
		Type:     proto.Replicate,
		From:     2,
		To:       1,
		ShardID:  1,
		Term:     adoptSnapTerm,
		LogIndex: h.entry - 1,
		LogTerm:  adoptSnapTerm,
		Commit:   h.entry - 1,
		Entries:  []proto.Entry{{Index: h.entry, Term: adoptSnapTerm, Cmd: []byte("held")}},
	}) {
		t.Fatal("fixture: inbox rejected the Replicate")
	}
	return h, f.step(t)
}

func (h *heldWriteFixture) setDue(at time.Time) {
	h.node.redrive.mu.Lock()
	h.node.redrive.dueAt = at
	h.node.redrive.mu.Unlock()
}

// write gives item to the commit worker, which writes it to the log.
func (h *heldWriteFixture) write(t *testing.T, item *commitItem) {
	t.Helper()
	h.admit(t, item)
	h.hold.cw.processBatch()
}

// admit gives item to the commit worker, whose next processBatch writes it.
func (h *heldWriteFixture) admit(t *testing.T, item *commitItem) {
	t.Helper()
	if n := len(item.update.EntriesToSave); n != 1 || item.update.EntriesToSave[0].Index != h.entry {
		t.Fatalf("the update saves %d entries, want the one at index %d", n, h.entry)
	}
	h.hold.cw.admit(item)
	h.hold.cw.batchUnpersisted = true
}

// requireHeld fails the test unless the write is still held and nothing of the
// shard was saved, sent, or handed on for commit or apply.
func (h *heldWriteFixture) requireHeld(t *testing.T) {
	t.Helper()
	if !h.node.sealHeld.Load() || !h.node.commitPending.Load() {
		t.Fatalf("sealHeld = %v, commitPending = %v; want the write held",
			h.node.sealHeld.Load(), h.node.commitPending.Load())
	}
	if saved, sent := h.hold.ldb.savedShards()[1], h.sender.sentCount(); saved != 0 || sent != 0 {
		t.Fatalf("%d updates saved and %d messages sent while the write is held, want none", saved, sent)
	}
	if c, a := len(h.commitC), len(h.hold.cw.applyC); c != 0 || a != 0 {
		t.Fatalf("%d updates handed on for commit and %d for apply while the write is held, want none", c, a)
	}
}

// cycle runs one step worker cycle with the re-drive due, and the recovery it
// must queue.
func (h *heldWriteFixture) cycle(t *testing.T) {
	t.Helper()
	h.setDue(time.Time{})
	h.sw.processReady()
	if len(h.pool.requestC) != 1 {
		t.Fatal("the step worker queued no recovery while the log write is held")
	}
	h.attempt(t)
}

// release unseals the log and releases the held write as the commit worker's
// run loop does.
func (h *heldWriteFixture) release(t *testing.T) {
	t.Helper()
	h.hold.ldb.sealed.Store(false)
	close(h.hold.unsealC)
	h.hold.awaitWake(t)
	if h.node.sealHeld.Load() || h.node.commitPending.Load() {
		t.Fatal("the unseal did not release the held write")
	}
}

// completeWrite writes the released update, which must carry no committed
// entry, and requires it saved and answered. Nothing is applied, so the test
// ends the update as the apply worker would.
func (h *heldWriteFixture) completeWrite(t *testing.T) {
	t.Helper()
	item := h.step(t)
	if n := len(item.update.CommittedEntries); n != 0 {
		t.Fatalf("%d entries handed on for apply before the snapshot was restored", n)
	}
	h.write(t, item)
	if h.hold.ldb.savedShards()[1] != 1 || h.sender.sentCount() == 0 {
		t.Fatalf("after the unseal %d updates saved and %d messages sent, want the held write completed",
			h.hold.ldb.savedShards()[1], h.sender.sentCount())
	}
	select {
	case apply := <-h.hold.cw.applyC:
		if n := len(apply.update.CommittedEntries); n != 0 {
			t.Fatalf("%d entries reached the apply worker before the snapshot was restored", n)
		}
		h.node.commitPending.Store(false)
	default:
	}
	if h.node.commitPending.Load() {
		t.Fatal("the completed write still holds the pipeline")
	}
}

// TestRecoveryRedrive_ArtifactCheckedDuringHeldWrite: a log write held at the
// sealed barrier does not suspend the checks of the snapshot a recovery waits
// to restore. A lost or damaged one is reported while the barrier is sealed,
// the write stays held, and after the unseal both complete.
func TestRecoveryRedrive_ArtifactCheckedDuringHeldWrite(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func(t *testing.T, h *heldWriteFixture, path string)
		cause  error
	}{
		{"removed", func(t *testing.T, _ *heldWriteFixture, path string) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}, ErrSnapshotArtifactMissing},
		{"damaged with its attributes kept", func(t *testing.T, h *heldWriteFixture, path string) {
			writeAt(t, path, damagedSnapshotData(t, filepath.Dir(path)), modTime(t, path))
			h.cycle(t)
			h.requireWaiting(t, 0, 1)
			h.node.redrive.mu.Lock()
			wait := h.node.redrive.sealedWait
			wait.verifiedAt = wait.verifiedAt.Add(-sealedWaitVerifyInterval)
			h.node.redrive.mu.Unlock()
		}, ErrSnapshotCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			barrier := newTestBarrier(3)
			f := newSealedRedriveFixture(t, barrier, barrier, false)
			f.setSealed(barrier, true)
			f.attempt(t)
			h := newHeldWriteFixture(t, f)
			for range 2 * maxRecoveryAttempts {
				h.cycle(t)
				h.requireWaiting(t, 0, 1)
			}
			h.requireHeld(t)

			path := filepath.Join(f.recorded(nil).Filepath, snapshotDataFile)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			tc.damage(t, h, path)
			h.cycle(t)
			h.requireWaiting(t, 1, 1)
			h.requireCause(t, tc.cause)
			h.requireHeld(t)

			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			h.setDue(time.Now().Add(time.Hour))
			f.setSealed(barrier, false)
			h.release(t)
			h.completeWrite(t)
			f.attempt(t)
			f.requireRecovered(t)
		})
	}
}

// hookDecryptBarrier runs onDecrypt once, before the first frame it decrypts.
type hookDecryptBarrier struct {
	*testBarrier
	onDecrypt func()
}

func (b *hookDecryptBarrier) DecryptWithContext(dst, ciphertext, contextAAD []byte) ([]byte, error) {
	if hook := b.onDecrypt; hook != nil {
		b.onDecrypt = nil
		hook()
	}
	return b.testBarrier.DecryptWithContext(dst, ciphertext, contextAAD)
}

// TestRecoveryRedrive_HeldWriteReleasedDuringRecovery: a recovery queued while
// the log write is held goes on when the barrier is unsealed. The held write
// completes in the middle of it, and hands on no committed entry until the
// state machine is restored.
func TestRecoveryRedrive_HeldWriteReleasedDuringRecovery(t *testing.T) {
	inner := newTestBarrier(3)
	barrier := &hookDecryptBarrier{testBarrier: inner}
	f := newSealedRedriveFixture(t, inner, barrier, false)
	f.setSealed(inner, true)
	f.attempt(t)
	h := newHeldWriteFixture(t, f)

	f.setSealed(inner, false)
	ran := false
	barrier.onDecrypt = func() {
		ran = true
		h.requireHeld(t)
		if !f.node.IsRecovering() {
			t.Error("the recovery decrypts without its gate")
		}
		h.release(t)
		h.completeWrite(t)
	}
	h.cycle(t)
	if !ran {
		t.Fatal("the recovery decrypted nothing")
	}
	f.requireRecovered(t)
}

// blockingSaveLogDB keeps every SaveState from returning until release is
// closed. entered is closed by the first save, so a repeated one does not wait
// for a reader of it.
type blockingSaveLogDB struct {
	logdb.LogDB
	enteredOnce sync.Once
	entered     chan struct{}
	release     chan struct{}
}

func (db *blockingSaveLogDB) SaveState(updates []logdb.Update) error {
	db.enteredOnce.Do(func() { close(db.entered) })
	<-db.release
	return db.LogDB.SaveState(updates)
}

// TestRecoveryRedrive_WaitsForWriteInProgress: a recovery that is due is not
// queued while a log write of the shard is in progress, and is queued by the
// next cycle once the barrier has refused that write and it is held.
func TestRecoveryRedrive_WaitsForWriteInProgress(t *testing.T) {
	barrier := newTestBarrier(3)
	f := newSealedRedriveFixture(t, barrier, barrier, false)
	f.setSealed(barrier, true)
	f.attempt(t)
	h, item := newPendingWriteFixture(t, f)
	db := &blockingSaveLogDB{
		LogDB:   h.hold.ldb,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	h.hold.cw.logdb = db
	h.admit(t, item)

	done := make(chan struct{})
	go func() {
		defer close(done)
		h.hold.cw.processBatch()
	}()
	finishSave := sync.OnceFunc(func() {
		close(db.release)
		<-done
	})
	t.Cleanup(finishSave)
	select {
	case <-db.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the commit worker never started the save")
	}

	h.setDue(time.Time{})
	h.sw.processReady()
	if !h.node.commitPending.Load() || h.node.sealHeld.Load() {
		t.Fatalf("commitPending = %v, sealHeld = %v; want the write in progress and not held",
			h.node.commitPending.Load(), h.node.sealHeld.Load())
	}
	if n := len(h.pool.requestC); n != 0 || h.node.snapshotting.Load() {
		t.Fatalf("%d recoveries queued, snapshot slot held = %v while the log write is in progress, want none",
			n, h.node.snapshotting.Load())
	}
	if !h.node.redrive.due(time.Now()) {
		t.Fatal("the recovery is no longer due after the cycle beside the write")
	}

	finishSave()
	h.requireHeld(t)
	h.sw.processReady()
	if n := len(h.pool.requestC); n != 1 {
		t.Fatalf("%d recoveries queued once the log write is held, want 1", n)
	}
	h.attempt(t)
	h.requireWaiting(t, 0, 1)
	h.requireHeld(t)
}
