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
	"sync"
	"sync/atomic"
	"time"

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
// without raising or clearing that count (settleSealedRecovery).
const (
	// maxRecoveryAttempts counts every attempt in one holding episode, the
	// recovery the snapshot receive queued included. The last rejection fails
	// the shard instead of re-driving.
	maxRecoveryAttempts = 5
	// recoveryRedriveBaseBackoff is the wait before the first re-drive; each
	// later one doubles it, up to recoveryRedriveMaxBackoff.
	recoveryRedriveBaseBackoff = 100 * time.Millisecond
	recoveryRedriveMaxBackoff  = 5 * time.Second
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
	// an attempt gets past the check of the barrier.
	sealedWait bool
}

// reject records a rejected attempt and reports how many have been rejected in
// the current holding episode. While that is below maxRecoveryAttempts it arms
// a re-drive after the backoff; at the limit it reports exhausted and arms
// nothing, and the caller fails the shard.
func (r *recoveryRedrive) reject(now time.Time) (rejected int, exhausted bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rejected++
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
// deferred does, and reports whether this refusal began the wait.
func (r *recoveryRedrive) deferSealed(now time.Time) (began bool) {
	r.deferred(now)
	r.mu.Lock()
	defer r.mu.Unlock()
	began = !r.sealedWait
	r.sealedWait = true
	return began
}

// waitingForUnseal reports whether the last attempt that reached the barrier
// was refused because it was sealed.
func (r *recoveryRedrive) waitingForUnseal() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sealedWait
}

// barrierPassed ends a sealed wait: an attempt got past the check of the
// barrier, so a later seal begins a new wait.
func (r *recoveryRedrive) barrierPassed() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sealedWait = false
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
	r.rejected, r.dueAt, r.sealedWait = 0, time.Time{}, false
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

// sealedRecoveryError marks the cause of a recovery that was refused only
// because the shard's barrier is sealed. It adds nothing to the text and
// unwraps to the cause, so callers see the error they would see without it.
type sealedRecoveryError struct {
	err error
}

func (e *sealedRecoveryError) Error() string { return e.err.Error() }

func (e *sealedRecoveryError) Unwrap() error { return e.err }

// sealedBarrierRefusal is the recovery error for cause, marked as the work of
// a sealed barrier.
func sealedBarrierRefusal(req snapshotRequest, cause error) error {
	return &SnapshotError{
		ShardID:   req.shardID,
		ReplicaID: req.replicaID,
		Save:      false,
		Err:       &sealedRecoveryError{err: cause},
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

// sealedWaitContinues reports whether the node's recovery is waiting for the
// unseal, needs the barrier for a snapshot written at epoch, and still finds
// the barrier sealed.
func (p *snapshotPool) sealedWaitContinues(req snapshotRequest, epoch uint64) bool {
	if epoch == 0 || !req.node.redrive.waitingForUnseal() {
		return false
	}
	barrier, err := p.barrierForShard(req.shardID)
	return err == nil && barrier != nil && barrier.IsSealed()
}

// recoveryBarrier returns the barrier for recovering a snapshot written at
// epoch, 0 for a plaintext one.
//
// An encrypted artifact with no usable barrier fails CLOSED, matching
// Host.StartShard on the identical predicate. Falling through would hand the
// raw ciphertext to RecoverFromSnapshot. Reachable whenever the barrier is
// sealed or torn down between the snapshot receive and the (asynchronous,
// retried) recovery. A sealed barrier makes the recovery wait for the unseal;
// a missing one is an ordinary rejection.
func (p *snapshotPool) recoveryBarrier(req snapshotRequest, epoch uint64) (SnapshotBarrier, error) {
	barrier, err := p.barrierForShard(req.shardID)
	if err == nil && epoch > 0 {
		if barrier == nil {
			err = ErrSnapshotEncryptedBarrierUnavailable
		} else if barrier.IsSealed() {
			return nil, sealedBarrierRefusal(req, ErrSnapshotEncryptedBarrierUnavailable)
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
	req.node.redrive.barrierPassed()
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
	if req.node.redrive.deferSealed(time.Now()) {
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
	if !node.snapshotAdoptionPending() {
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
