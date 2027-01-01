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
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// A runtime snapshot recovery rejected before the state machine restore began
// leaves the replica holding every committed entry above the snapshot its Raft
// log adopted (Node.snapshotAdoptionPending): it stays in the protocol, can
// vote and even lead, but applies nothing. Nothing outside the engine re-queues
// that recovery — the leader saw the snapshot acknowledged — so the engine
// re-drives it, and bounds the re-drive: after maxRecoveryAttempts consecutive
// rejections over one continuous episode of holding entries the shard is
// failed through the ordinary latch, so a replica cannot hold entries, and as
// leader commit without applying, for longer than the backoff schedule plus the
// attempts themselves. The count spans the episode whatever snapshot each
// attempt was made against: a newer snapshot adopted mid-episode does not grant
// fresh attempts, or a persistent fault plus a stream of newer snapshots would
// hold entries indefinitely.
//
// A recovery refused only because the shard's barrier is sealed is not a
// rejection in that sense: the seal is an operator's state, not a fault, and
// the snapshot can be read as soon as the barrier is unsealed. It waits, as a
// paused shard's recovery does: re-driven at the backoff of the current count
// without raising or clearing that count (settleSealedRecovery). An artifact
// lost or changed meanwhile is a rejection like any other (sealedArtifact).
const (
	// maxRecoveryAttempts counts every attempt in one holding episode, the
	// recovery the snapshot receive queued included. The last rejection fails
	// the shard instead of re-driving.
	maxRecoveryAttempts = 5
	// recoveryRedriveBaseBackoff is the wait before the first re-drive; each
	// later one doubles it, up to recoveryRedriveMaxBackoff.
	recoveryRedriveBaseBackoff = 100 * time.Millisecond
	recoveryRedriveMaxBackoff  = 5 * time.Second
	// sealedWaitVerifyInterval is how long a recovery waiting for the unseal
	// goes by the artifact's file attributes before it reads the whole
	// artifact again: a change that keeps the size, the time and the file is
	// seen in no other way. A seal can last for days and an artifact can be
	// many gigabytes, so the interval is far above recoveryRedriveMaxBackoff,
	// which keeps the reading a small part of the wait.
	sealedWaitVerifyInterval = 10 * time.Minute
)

// recoveryRedriveBackoff returns the wait before re-driving a recovery whose
// rejected attempts so far number rejected (1 or more).
func recoveryRedriveBackoff(rejected int) time.Duration {
	backoff := recoveryRedriveBaseBackoff
	for i := 1; i < rejected && backoff < recoveryRedriveMaxBackoff; i++ {
		backoff *= 2
	}
	return min(backoff, recoveryRedriveMaxBackoff)
}

// recoveryRedrive is a node's re-drive state for rejected snapshot recoveries: the pool records rejections, the step worker claims and re-queues. The zero value is ready to use.
type recoveryRedrive struct {
	mu sync.Mutex
	// rejected counts the attempts rejected in the current holding episode,
	// whatever snapshot index each was made against.
	rejected int
	// armed is set while a re-drive is owed, and dueAt is when it may run.
	// armed is written under mu but read without it by pending, which the
	// step worker calls for every node on every cycle.
	armed atomic.Bool
	dueAt time.Time
	// sealedWait is set while the recovery waits for the barrier to be
	// unsealed: from the first sealed refusal, which is the one logged, until
	// an attempt gets past the check of the barrier or ends in any other way.
	// It describes the artifact as it was last verified.
	sealedWait *sealedArtifact
}

// reject records a rejected attempt and reports how many have been rejected in
// the current holding episode. While that is below maxRecoveryAttempts it arms
// a re-drive after the backoff; at the limit it reports exhausted and arms
// nothing, and the caller fails the shard. A rejection ends a sealed wait, so
// the next attempt makes every check again.
func (r *recoveryRedrive) reject(now time.Time) (rejected int, exhausted bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rejected++
	r.sealedWait = nil
	if r.rejected >= maxRecoveryAttempts {
		r.armed.Store(false)
		return r.rejected, true
	}
	r.dueAt = now.Add(recoveryRedriveBackoff(r.rejected))
	r.armed.Store(true)
	return r.rejected, false
}

// due reports whether a re-drive is owed and its backoff has elapsed.
func (r *recoveryRedrive) due(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.armed.Load() && !now.Before(r.dueAt)
}

// pending reports whether a re-drive is owed, elapsed or not. It takes no
// lock, so the step worker's per-cycle check costs one atomic load.
func (r *recoveryRedrive) pending() bool {
	return r.armed.Load()
}

// deferred re-arms a claimed re-drive the snapshot pool could not admit (its
// request queue was full), after the backoff the current count calls for. The
// refused admission was not an attempt — nothing ran — so it consumes none,
// and retrying it on a later step cycle instead of every one keeps a pool that
// stays busy from being polled at the step worker's rate.
func (r *recoveryRedrive) deferred(now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dueAt = now.Add(recoveryRedriveBackoff(max(r.rejected, 1)))
	r.armed.Store(true)
}

// deferSealed re-arms the re-drive of a recovery a sealed barrier refused, as
// deferred does, and reports whether this refusal began the wait. artifact is
// what the recovery verified.
func (r *recoveryRedrive) deferSealed(now time.Time, artifact *sealedArtifact) (began bool) {
	r.deferred(now)
	r.mu.Lock()
	defer r.mu.Unlock()
	began = r.sealedWait == nil
	r.sealedWait = artifact
	return began
}

// waitingForUnseal returns the artifact as last verified when the last attempt
// was refused because the barrier was sealed, and nil otherwise.
func (r *recoveryRedrive) waitingForUnseal() *sealedArtifact {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sealedWait
}

// endSealedWait ends a sealed wait, so that a later seal begins a new one.
func (r *recoveryRedrive) endSealedWait() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sealedWait = nil
}

// claim disarms the owed re-drive for the attempt about to be queued. It MUST
// run before the request is published to the pool: from the publish on, a
// worker may run and reject the attempt at once, and reject re-arms the next
// re-drive — a disarm after the publish could land on that newer state and
// leave the node holding entries with nothing owed. The count is kept: the
// queued attempt's own outcome decides what happens next, and an admission
// the pool refuses re-arms through deferred.
func (r *recoveryRedrive) claim() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.armed.Store(false)
}

// reset forgets every rejected attempt and any sealed wait.
func (r *recoveryRedrive) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rejected, r.dueAt, r.sealedWait = 0, time.Time{}, nil
	r.armed.Store(false)
}

// adoptedSnapshotIndex returns the index of the snapshot a node's Raft log has
// adopted ahead of its state machine, and whether it is holding entries for
// one at all. It reads the published log markers, so it is safe from the
// snapshot pool's goroutine: while entries are held the processed marker sits
// at the adopted snapshot's index, because extraction is what advances it.
func adoptedSnapshotIndex(node *Node) (uint64, bool) {
	if node.Peer() == nil {
		return 0, false
	}
	_, processed := node.LogMarkers()
	return processed, processed > node.LastApplied()
}

// sealedArtifact describes a recorded snapshot and its files as they were just
// before a recovery verified them. A recovery waiting for the unseal compares
// it with the present on every poll, instead of reading the whole artifact.
type sealedArtifact struct {
	dir string
	// index, term, epoch and fileSize are those of the snapshot record.
	index, term, epoch, fileSize uint64
	// data and meta are the attributes of snapshot.dat and snapshot.meta, nil
	// for a file that could not be examined.
	data, meta os.FileInfo
	// verifiedAt is when the last verification of the whole artifact ended.
	verifiedAt time.Time
}

// describeSealedArtifact examines the artifact of rec in dir. It MUST run
// before the artifact is verified: a change made during the verification is
// then a difference at the next poll.
func describeSealedArtifact(dir string, rec logdb.Snapshot) *sealedArtifact {
	attributes := func(name string) os.FileInfo {
		info, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			return nil // the verification reports it
		}
		return info
	}
	return &sealedArtifact{
		dir:      dir,
		index:    rec.Index,
		term:     rec.Term,
		epoch:    rec.Epoch,
		fileSize: rec.FileSize,
		data:     attributes(snapshotDataFile),
		meta:     attributes(snapshotMetadataFile),
	}
}

// matches reports that a and b describe the same record and the same files,
// unchanged as far as their attributes tell.
func (a *sealedArtifact) matches(b *sealedArtifact) bool {
	return a.dir == b.dir && a.index == b.index && a.term == b.term &&
		a.epoch == b.epoch && a.fileSize == b.fileSize &&
		sameFileState(a.data, b.data) && sameFileState(a.meta, b.meta)
}

// sameFileState reports that a and b are the same file with the same size and
// modification time. A file that could not be examined is never the same.
func sameFileState(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) &&
		a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

// sealedRecoveryError marks the cause of a recovery that was refused only
// because the shard's barrier is sealed, and carries the artifact the recovery
// verified. It adds nothing to the text and unwraps to the cause, so callers
// see the error they would see without it.
type sealedRecoveryError struct {
	err      error
	artifact *sealedArtifact
}

func (e *sealedRecoveryError) Error() string { return e.err.Error() }

func (e *sealedRecoveryError) Unwrap() error { return e.err }

// sealedBarrierRefusal is the recovery error for cause, marked as the work of
// a sealed barrier that refused the verified artifact.
func sealedBarrierRefusal(req snapshotRequest, artifact *sealedArtifact, cause error) error {
	return &SnapshotError{
		ShardID:   req.shardID,
		ReplicaID: req.replicaID,
		Save:      false,
		Err:       &sealedRecoveryError{err: cause, artifact: artifact},
	}
}

// isSealedRefusal reports that err is the barrier's sealed refusal and nothing
// else: every cause in its Unwrap tree is seal.ErrBarrierSealed. An error that
// joins the refusal with another fault is that fault.
func isSealedRefusal(err error) bool {
	causes := unwrapAll(err)
	if len(causes) == 0 {
		return errors.Is(err, seal.ErrBarrierSealed)
	}
	for _, cause := range causes {
		if !isSealedRefusal(cause) {
			return false
		}
	}
	return true
}

// sealedWaitContinues returns the verified artifact when the node's recovery is
// waiting for the unseal, still finds the barrier sealed, and need not read the
// artifact in dir again: its record and files are the ones verified, no longer
// than sealedWaitVerifyInterval ago. Otherwise it returns nil and the attempt
// makes every check.
func (p *snapshotPool) sealedWaitContinues(req snapshotRequest, dir string, rec logdb.Snapshot) *sealedArtifact {
	verified := req.node.redrive.waitingForUnseal()
	if verified == nil || rec.Epoch == 0 {
		return nil
	}
	barrier, err := p.barrierForShard(req.shardID)
	if err != nil || barrier == nil || !barrier.IsSealed() {
		return nil
	}
	if time.Since(verified.verifiedAt) >= sealedWaitVerifyInterval ||
		!verified.matches(describeSealedArtifact(dir, rec)) {
		return nil
	}
	return verified
}

// recoveryBarrier returns the barrier for recovering the verified artifact,
// whose epoch is 0 when it is plaintext.
//
// An encrypted artifact with no usable barrier fails CLOSED, matching
// Host.StartShard on the identical predicate. Falling through would hand the
// raw ciphertext to RecoverFromSnapshot. Reachable whenever the barrier is
// sealed or torn down between the snapshot receive and the (asynchronous,
// retried) recovery. A sealed barrier makes the recovery wait for the unseal;
// a missing one is an ordinary rejection.
func (p *snapshotPool) recoveryBarrier(req snapshotRequest, artifact *sealedArtifact) (SnapshotBarrier, error) {
	barrier, err := p.barrierForShard(req.shardID)
	if err == nil && artifact.epoch > 0 {
		if barrier == nil {
			err = ErrSnapshotEncryptedBarrierUnavailable
		} else if barrier.IsSealed() {
			return nil, sealedBarrierRefusal(req, artifact, ErrSnapshotEncryptedBarrierUnavailable)
		}
	}
	if err != nil {
		return nil, &SnapshotError{
			ShardID:   req.shardID,
			ReplicaID: req.replicaID,
			Save:      false,
			Err:       err,
		}
	}
	req.node.redrive.endSealedWait()
	return barrier, nil
}

// settleSealedRecovery re-arms a recovery refused by a sealed barrier and
// reports whether it did. It does not when cause is any other rejection, or
// when the node holds no entries for an adopted snapshot, so that nothing is
// owed; the caller then settles an ordinary rejection. The caller holds the
// write lease.
func (p *snapshotPool) settleSealedRecovery(req snapshotRequest, cause error) (waiting bool) {
	var sealed *sealedRecoveryError
	if !errors.As(cause, &sealed) {
		return false
	}
	index, holding := adoptedSnapshotIndex(req.node)
	if !holding {
		return false
	}
	if req.node.redrive.deferSealed(time.Now(), sealed.artifact) {
		slog.Warn("snapshot recovery waits for the seal barrier to be unsealed; "+
			"the replica applies nothing until then",
			"shard_id", req.shardID,
			"replica_id", req.replicaID,
			"snapshot_index", index,
			"error", cause,
		)
	}
	return true
}

// settleRejectedRecovery records a rejected recovery and reports exhaustion, having failed the shard with *SnapshotRecoveryExhaustedError; the caller holds the write lease.
func (p *snapshotPool) settleRejectedRecovery(req snapshotRequest, cause error) (exhausted bool) {
	index, holding := adoptedSnapshotIndex(req.node)
	if !holding {
		req.node.redrive.reset()
		return false
	}
	rejected, exhausted := req.node.redrive.reject(time.Now())
	if !exhausted {
		return false
	}
	err := &SnapshotRecoveryExhaustedError{
		ShardID:       req.shardID,
		ReplicaID:     req.replicaID,
		SnapshotIndex: index,
		Attempts:      rejected,
		Err:           cause,
	}
	failShard(req.node, p.callback, err, nil)
	return true
}

// redriveRecovery re-queues a rejected recovery after its backoff, on the step worker; a busy slot or full pool queue is retried later without consuming an attempt.
func (w *stepWorker) redriveRecovery(node *Node) {
	if w.snapshots == nil || !node.redrive.pending() {
		return
	}
	w.redriveOwed(node, node.snapshotAdoptionPending())
}

// redriveHeldRecovery is redriveRecovery for a shard frozen by a log write held
// at the sealed barrier (Node.sealHeld). Without it a snapshot lost or damaged
// during the hold would go unreported until the unseal. processReady visits
// every node on every tick, so the backoff alone decides when an attempt runs.
//
// The whole attempt may run beside the held write:
//
//   - It steps no raft state. It takes the snapshot slot, the node's write
//     lease and, for short steps, the snapshot directory lock. The held write
//     needs none of them, and the attempt holds raftMu only for the read
//     below, which holdSealed may overlap while it rewinds raft.
//   - The apply worker has nothing of this shard. The held update was the one
//     update in the pipeline and never reached it, and none follows before the
//     release.
//   - An unseal in the middle of the attempt releases the write, which is then
//     saved and answered while the snapshot is restored, as any log write is
//     during a recovery. Its update carries no committed entry: the step and
//     commit workers extract none while the node is recovering or its adopted
//     snapshot is not restored. The apply worker so gets no entry until the
//     restore is complete, and it checks the recovering gate itself.
//
// A commit or an apply that is in flight, and not held, still keeps a re-drive
// out. If the write is released just before this runs, nothing is in flight:
// only this goroutine extracts the next update.
func (w *stepWorker) redriveHeldRecovery(node *Node) {
	if w.snapshots == nil || !node.redrive.pending() {
		return
	}
	node.raftMu.Lock()
	holding := node.snapshotAdoptionPending()
	node.raftMu.Unlock()
	w.redriveOwed(node, holding)
}

// redriveOwed queues the owed recovery once its backoff has elapsed. holding
// is the node's snapshotAdoptionPending; without it nothing is owed any more.
func (w *stepWorker) redriveOwed(node *Node, holding bool) {
	if !holding {
		node.redrive.reset()
		return
	}
	if node.IsStopped() || node.IsRecovering() || !node.redrive.due(time.Now()) {
		return
	}
	if !node.TryStartSnapshot() {
		return
	}
	// Claimed before the publish; see claim.
	node.redrive.claim()
	if err := w.snapshots.submit(snapshotRequest{
		shardID:   node.shardID,
		replicaID: node.replicaID,
		node:      node,
	}); err != nil {
		node.ClearSnapshotting()
		node.redrive.deferred(time.Now())
	}
}
