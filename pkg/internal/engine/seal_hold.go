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
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// SealHold lets the commit worker park a shard whose log write was refused
// because the at-rest barrier is sealed, instead of failing it. A
// sealed barrier is an operator state, not a disk fault: the WAL refused the
// record before writing it and rolled the batch back to its checkpoint, so
// nothing reached disk and the write can be retried, unchanged, once the
// barrier unseals.
//
// The engine does not know which errors mean "sealed", nor where a shard's
// barrier lives; the host does, and supplies both. A zero SealHold (the
// default) keeps the old behaviour: every SaveState failure fails the shard.
type SealHold struct {
	// IsSealed reports that err is EXACTLY the barrier's sealed refusal of a
	// write that left the log as it was before the batch. It must report
	// false for anything that also carries a disk fault — a failed fsync, a
	// poisoned log, a rollback that did not complete — since those are
	// permanent and still fail the shard.
	//
	// A classifier that accepts a batch's sealed refusal MUST accept every
	// single-update sealed refusal the same LogDB produces for that batch's
	// members: holdSealedBatch re-writes each member alone through saveOne,
	// which gives an error IsSealed rejects the full retry budget and then
	// fails the shard. A mismatch would spend backoffs on the commit worker
	// and latch a shard that unsealing would have released.
	IsSealed func(err error) bool

	// UnsealedC returns a channel closed when shardID's barrier is next
	// unsealed (already closed if it is unsealed now). Nil, or a nil return,
	// falls back to retrying every sealHoldPollInterval.
	UnsealedC func(shardID uint64) <-chan struct{}
}

// sealHoldPollInterval is how often a parked shard retries when its barrier
// offers no unseal notification. Each retry is one refused write.
const sealHoldPollInterval = time.Second

// heldShard is one parked shard on a commit worker. woken is set by its
// waiter goroutine; the worker's run loop then releases it.
type heldShard struct {
	node  *Node
	woken atomic.Bool
}

// SetSealHold installs the sealed-write hold on every commit worker. Like
// SetShardBarriers it must be called before Start.
func (e *Engine) SetSealHold(h SealHold) {
	for _, w := range e.commitWorkers {
		w.sealHold = h
	}
}

// isSealedSaveErr reports that a SaveState failure is the barrier's sealed
// refusal and takes the hold path rather than failShard. A failure that
// holds a shard refusal (isShardRefusal) is never read as sealed, not even
// with a sealed refusal joined to it: the refused shard fails with its own
// refusal (refusalFor), and the other shards are written again on their own.
func (w *commitWorker) isSealedSaveErr(err error) bool {
	return w.sealHold.IsSealed != nil && !isShardRefusal(err) && w.sealHold.IsSealed(err)
}

// shardRefusal is a SaveState error that refuses one shard's update for a
// reason no retry changes: the store's hard-state regression error
// (pkg/logdb/internal/hardstate) implements it. The batch is settled as a
// sealed one is (holdSealedBatch): each update is written alone, the refused
// shard fails and the rest are saved.
//
// A LogDB, and any wrapper of one, MUST name every shard a batch error
// refuses through RefusedShard on an error in that error's Unwrap tree, or
// on the error its own As fills a shardRefusal target with. A refusal it exposes otherwise, such as through an
// As that fills only a target of a concrete type, names no shard to the
// engine: that shard is written again on its own.
type shardRefusal interface {
	RefusedShard() uint64
}

// isShardRefusal reports that err refuses one shard's update.
func isShardRefusal(err error) bool {
	var r shardRefusal
	return errors.As(err, &r)
}

// refusalFor returns the shard refusal in err's tree that names shardID.
//
// A LogDB names a refused shard on two paths only (the shardRefusal
// contract): an error in the Unwrap tree that implements
// RefusedShard, or the error an error's own As method fills a shardRefusal
// target with. A refusal reached any other way, such as an As method that
// fills only a target of a concrete type, is not seen, and an As method that
// fills no shardRefusal target (one that exposes local diagnostics) is no
// refusal path: its error is kept whole.
//
// The tree is taken apart: a joined error (errors.Join, or a multiplexing
// LogDB's) can refuse several shards, and each gets its own refusal, never
// the joined error with the others' causes. A refusal that wraps others is
// looked through as well: the shard it names gets the refusal inside that
// names it, if one does, and every shard a refusal inside names is found.
// A wrapper whose named shard no refusal inside names is that shard's cause
// as it is, unless it also carries another shard's refusal: the shard then
// gets an ownRefusal, which keeps whole every error in the wrapper's tree
// that holds no other shard's refusal, and none of the other shards'
// refusals. It returns nil when no refusal names shardID; a refusal that
// names no shard (zero, as a custom LogDB may) names none.
func refusalFor(err error, shardID uint64) error {
	if err == nil || shardID == 0 {
		return nil
	}
	return (&refusalWalk{}).find(err, shardID, 0)
}

// maxAsDepth bounds how many As methods one path of a refusal walk follows:
// an As may give a fresh error on every call, which no revisit guard can
// tell from a new one.
const maxAsDepth = 16

// refusalWalk is one walk of the refusal paths of an error (refusalFor).
// The error an As method fills a shardRefusal target with is walked as a
// refusal tree of its own, as an Unwrap child is; no error is walked twice.
type refusalWalk struct {
	seen []error
}

// visit reports that e is to be walked: it is not nil and, if it is a
// pointer, not walked before on this walk.
func (v *refusalWalk) visit(e error) bool {
	if e == nil {
		return false
	}
	if reflect.TypeOf(e).Kind() == reflect.Pointer {
		for _, s := range v.seen {
			if s == e {
				return false
			}
		}
		v.seen = append(v.seen, e)
	}
	return true
}

// find returns the refusal in err's tree that names shardID (refusalFor).
// depth is the number of As methods followed to reach err.
func (v *refusalWalk) find(err error, shardID uint64, depth int) error {
	if !v.visit(err) {
		return nil
	}
	// Look inside first: a wrapper may name one shard and join the refusals
	// of several, and the refusal deepest in the tree that names shardID is
	// that shard's own cause.
	for _, c := range unwrapAll(err) {
		if r := v.find(c, shardID, depth); r != nil {
			return r
		}
	}
	if r, ok := err.(shardRefusal); ok && r.RefusedShard() == shardID {
		// A wrapper that names shardID and carries other shards' refusals
		// is not returned whole: shardID's cause would hold their content.
		return ownCause(err, shardID)
	}
	if depth >= maxAsDepth {
		return nil
	}
	// A refusal err's own As gives is a refusal tree of its own: the shard
	// it names, or a refusal inside it names, is found as one in err's.
	r := exposedRefusal(err)
	if r == nil {
		return nil
	}
	if re, ok := r.(error); ok {
		return v.find(re, shardID, depth+1)
	}
	if r.RefusedShard() == shardID {
		return &ownRefusal{shard: shardID}
	}
	return nil
}

// unwrapAll returns e's Unwrap children.
func unwrapAll(e error) []error {
	switch u := e.(type) {
	case interface{ Unwrap() []error }:
		return u.Unwrap()
	case interface{ Unwrap() error }:
		if c := u.Unwrap(); c != nil {
			return []error{c}
		}
	}
	return nil
}

// exposedRefusal returns the refusal e's own As method fills a shardRefusal
// target with, or nil when e has no As method or it fills none.
func exposedRefusal(e error) shardRefusal {
	a, ok := e.(interface{ As(any) bool })
	if !ok {
		return nil
	}
	var r shardRefusal
	if a.As(&r) {
		return r
	}
	return nil
}

// ownCause returns r, a refusal that names shardID, as shardID's cause: r
// itself, unless r carries another shard's refusal (ownKinds), when shardID
// gets an ownRefusal instead.
func ownCause(r error, shardID uint64) error {
	if kinds, other := ownKinds(r, shardID); other {
		return &ownRefusal{shard: shardID, kinds: kinds}
	}
	return r
}

// ownKinds takes apart the tree under a refusal wrapper that names shardID.
// It reports whether the wrapper holds a refusal of another shard, in its
// tree or in the refusal tree its own As gives, and returns every error of
// its Unwrap tree that holds no such refusal, each kept whole (a wrapped
// *os.PathError stays one, with its own Is and As), descending only into
// the errors that hold another shard's refusal and skipping those refusals
// themselves.
func ownKinds(wrapper error, shardID uint64) (kinds []error, other bool) {
	v := &refusalWalk{}
	v.visit(wrapper)
	other = v.exposesOther(wrapper, shardID, 0)
	var walk func(error)
	walk = func(e error) {
		if e == nil {
			return
		}
		if isOtherRefusal(e, shardID) {
			other = true
			return
		}
		if !holdsOtherRefusal(e, shardID) {
			kinds = append(kinds, e)
			return
		}
		other = true
		for _, c := range unwrapAll(e) {
			walk(c)
		}
	}
	for _, c := range unwrapAll(wrapper) {
		walk(c)
	}
	return kinds, other
}

// isOtherRefusal reports that e itself refuses a shard other than shardID.
func isOtherRefusal(e error, shardID uint64) bool {
	r, ok := e.(shardRefusal)
	return ok && r.RefusedShard() != 0 && r.RefusedShard() != shardID
}

// holdsOtherRefusal reports that e holds a refusal of a shard other than
// shardID on a path a LogDB names refusals through (refusalFor).
func holdsOtherRefusal(e error, shardID uint64) bool {
	return (&refusalWalk{}).holdsOther(e, shardID, 0)
}

// holdsOther reports that e's refusal tree holds a refusal of a shard other
// than shardID. depth is the number of As methods followed to reach e.
func (v *refusalWalk) holdsOther(e error, shardID uint64, depth int) bool {
	if !v.visit(e) {
		return false
	}
	if isOtherRefusal(e, shardID) {
		return true
	}
	for _, c := range unwrapAll(e) {
		if v.holdsOther(c, shardID, depth) {
			return true
		}
	}
	return v.exposesOther(e, shardID, depth)
}

// exposesOther reports that the refusal e's own As gives is, or holds, a
// refusal of a shard other than shardID. Past maxAsDepth any refusal As
// gives counts as one: the error is then not kept in another shard's cause.
func (v *refusalWalk) exposesOther(e error, shardID uint64, depth int) bool {
	r := exposedRefusal(e)
	if r == nil {
		return false
	}
	if depth >= maxAsDepth {
		return true
	}
	if re, ok := r.(error); ok {
		return v.holdsOther(re, shardID, depth+1)
	}
	return r.RefusedShard() != 0 && r.RefusedShard() != shardID
}

// ownRefusal is the refusal refusalFor gives a shard that a wrapper names
// when the wrapper also carries other shards' refusals. It names the shard
// and unwraps to the errors of the wrapper's tree that hold no other shard's
// refusal (ownKinds), each kept whole. It holds no reference to the wrapper:
// the wrapper's own Is and As methods, and the errors on the path from it
// down to another shard's refusal, are not carried, nor is anything of the
// other shards' refusals.
type ownRefusal struct {
	shard uint64
	kinds []error
}

// Error implements the error interface.
func (e *ownRefusal) Error() string {
	var b strings.Builder
	b.WriteString("engine: store refused the update of shard ")
	b.WriteString(strconv.FormatUint(e.shard, 10))
	for i, k := range e.kinds {
		if i == 0 {
			b.WriteString(": ")
		} else {
			b.WriteString("; ")
		}
		b.WriteString(k.Error())
	}
	return b.String()
}

// RefusedShard returns the shard whose update was refused.
func (e *ownRefusal) RefusedShard() uint64 { return e.shard }

// Unwrap returns the errors of the wrapper's tree that hold no other
// shard's refusal.
func (e *ownRefusal) Unwrap() []error { return e.kinds }

// shardCause returns the cause a failed SaveState gives shardID: the
// refusal in err that names it (refusalFor), else err.
func shardCause(err error, shardID uint64) error {
	if r := refusalFor(err, shardID); r != nil {
		return r
	}
	return err
}

// holdSealedBatch settles a batch whose SaveState the sealed barrier refused,
// or a batch of more than one update in which the store refused one shard
// (isShardRefusal),
// and reports whether it kept any update that is now durable and must carry
// on through the normal send/commit path.
//
// One SaveState covers every shard in the batch, and a refused batch is
// rolled back whole, so a refusal says only that SOME shard's barrier is
// sealed. With one barrier per host every shard is, but a multiplexing LogDB
// gives shards their own barriers, and one sealed shard must not stall the
// others on the worker. The batch is therefore re-written one update at a
// time: the updates that persist go on, the ones refused as sealed are
// parked, and any other failure fails that shard alone, as before.
//
// A shard refusal that names its shard (refusalFor) takes that shard out
// first: it fails with that refusal, its own cause, without being submitted
// again, and only the rest is written one update at a time. A joined error
// takes out every shard one of its refusals names. A refusal that names none
// writes every update once on its own, so only the refused one fails.
func (w *commitWorker) holdSealedBatch(batchErr error) bool {
	if len(w.batch) == 1 {
		node, u := w.batchNodes[0], w.batch[0]
		w.batchNodes[0] = nil
		w.holdSealed(node, u, w.takeOrderedMsgs(u.ShardID))
		w.clearBatch()
		w.batch, w.batchNodes = w.batch[:0], w.batchNodes[:0]
		return false
	}
	// Write every update first, then settle the refused ones against the
	// intact batch (takeOrderedMsgs reads it), then compact.
	w.saveErrs = w.saveErrs[:0]
	for i := range w.batch {
		if cause := refusalFor(batchErr, w.batch[i].ShardID); cause != nil {
			w.saveErrs = append(w.saveErrs, cause)
			continue
		}
		// An individual save's error is taken apart as the batch's is: the
		// shard's own cause decides hold or fail (shardCause).
		w.saveErrs = append(w.saveErrs, shardCause(w.saveOne(w.logdbBuf[i:i+1]), w.batch[i].ShardID))
	}
	for i, err := range w.saveErrs {
		if err == nil {
			continue
		}
		node, u := w.batchNodes[i], w.batch[i]
		w.batchNodes[i] = nil
		// Either way the shard's ordered messages leave the batch: they
		// are owed to a write that did not happen.
		ordered := w.takeOrderedMsgs(u.ShardID)
		if w.isSealedSaveErr(err) {
			w.holdSealed(node, u, ordered)
		} else {
			w.failSaveState(node, u, err)
		}
	}
	keep := 0
	var zeroUpdate proto.Update
	for i := range w.batch {
		if w.saveErrs[i] == nil {
			w.batch[keep], w.batchNodes[keep] = w.batch[i], w.batchNodes[i]
			keep++
		}
	}
	for i := keep; i < len(w.batch); i++ {
		w.batch[i], w.batchNodes[i] = zeroUpdate, nil
	}
	clear(w.saveErrs)
	w.batch, w.batchNodes = w.batch[:keep], w.batchNodes[:keep]
	return keep > 0
}

// saveOne persists a single update with the batch path's retry schedule. A
// sealed refusal is not retried here: it is settled by the hold.
func (w *commitWorker) saveOne(u []logdb.Update) error {
	var err error
	for attempt := range saveStateMaxRetries {
		if err = w.logdb.SaveState(u); err == nil || w.isSealedSaveErr(err) || isShardRefusal(err) {
			return err
		}
		if attempt < saveStateMaxRetries-1 {
			if cancelled := w.retryWait(attempt); cancelled {
				return err
			}
		}
	}
	return err
}

// takeOrderedMsgs removes and returns the ordered messages the batch holds
// for shardID. They are owed to state the refused write carried, so they
// must leave the batch before any other update's send. orderedMsgsBuf is
// keyed by shardID; when two incarnations of the shard share the batch their
// messages cannot be told apart, so they are dropped rather than requeued to
// either — a lost message costs a retransmit or an election timeout, never
// safety.
func (w *commitWorker) takeOrderedMsgs(shardID uint64) []proto.Message {
	msgs := w.orderedMsgsBuf[shardID]
	delete(w.orderedMsgsBuf, shardID)
	delete(w.commitTimes, shardID)
	n := 0
	for i := range w.batch {
		if w.batch[i].ShardID == shardID {
			n++
		}
	}
	if n > 1 {
		return nil
	}
	return msgs
}

// holdSealed parks node: its update u was refused by the sealed barrier, so
// it neither reached disk nor may be sent, acked or applied.
//
// Raft's view is put back exactly as GetUpdate found it — the hard state is
// marked unpersisted again, the ordered messages owed to it are requeued,
// and the entries, never marked stable, stay in the unstable log — and the
// shard is frozen (sealHeld) with commitPending still set, so the step
// worker neither ticks it, steps its inbox nor extracts another update.
// When the barrier unseals, releaseHeld clears both and the step worker
// re-derives the same update — same entries, same indexes and terms, since
// nothing moved raft in between — and writes it.
//
// The leader lease is invalidated: a frozen replica sends no heartbeats and
// may be deposed while it waits, so on release it must earn a fresh quorum
// of acks before serving a LeaseRead again.
//
// Proposals already in raft's log are neither failed nor acknowledged: they
// complete when the retried write commits, or their callers' deadlines
// expire.
func (w *commitWorker) holdSealed(node *Node, u proto.Update, ordered []proto.Message) {
	u.ReleaseCommittedEntries()
	if node.isUnloaded() {
		// A torn-down incarnation is dropped, as admit drops one.
		node.commitPending.Store(false)
		return
	}
	// Frozen before raft is rewound, so no tick lands on the rewound state.
	node.sealHeld.Store(true)
	if node.peer != nil {
		node.raftMu.Lock()
		node.peer.InvalidatePersistedState()
		node.peer.RequeueMessages(ordered)
		node.peer.InvalidateLease()
		node.raftMu.Unlock()
	}
	slog.Warn("log write refused: barrier sealed; shard held until unseal",
		"worker", w.workerID, "shard", u.ShardID, "replica", u.ReplicaID)
	h := &heldShard{node: node}
	w.held = append(w.held, h)
	var unsealC <-chan struct{}
	if w.sealHold.UnsealedC != nil {
		unsealC = w.sealHold.UnsealedC(node.shardID)
	}
	w.sealWaiters.Go(func() { w.awaitUnseal(h, unsealC) })
}

// awaitUnseal waits for the held shard's barrier to unseal, for the shard to
// stop, or for the worker to stop, then wakes the run loop. It never touches
// the node: the run loop owns the release.
//
// Engine stop leaks nothing: every waiter returns on stopC, and run joins them
// (sealWaiters) and then releases every held shard before the commit tier
// reports done.
func (w *commitWorker) awaitUnseal(h *heldShard, unsealC <-chan struct{}) {
	var poll <-chan time.Time
	if unsealC == nil {
		t := time.NewTimer(sealHoldPollInterval)
		defer t.Stop()
		poll = t.C
	}
	select {
	case <-unsealC:
	case <-poll:
	case <-h.node.StopC():
	case <-w.stopC:
	}
	h.woken.Store(true)
	// A send dropped because a wake is already pending loses nothing:
	// releaseWoken drains every woken entry in w.held, not one per wake.
	select {
	case w.sealWakeC <- struct{}{}:
	default:
	}
}

// releaseWoken releases every held shard whose waiter has fired.
func (w *commitWorker) releaseWoken() {
	keep := w.held[:0]
	for _, h := range w.held {
		if h.woken.Load() {
			releaseHeld(h.node, w.workSignal)
		} else {
			keep = append(keep, h)
		}
	}
	clear(w.held[len(keep):])
	w.held = keep
}

// releaseUnloaded releases every held incarnation of shardID. Called when the
// shard is unloaded, so UnloadNode's membership wait never returns with the
// shard still held.
func (w *commitWorker) releaseUnloaded(shardID uint64) {
	keep := w.held[:0]
	for _, h := range w.held {
		if h.node.shardID == shardID {
			releaseHeld(h.node, w.workSignal)
		} else {
			keep = append(keep, h)
		}
	}
	clear(w.held[len(keep):])
	w.held = keep
}

// releaseHeld unfreezes a held node and hands it back to the step worker,
// which re-derives the refused update and writes it again. sealHeld is
// cleared first so the step worker never sees commitPending clear on a
// frozen node.
func releaseHeld(node *Node, workSignal *WorkSignal) {
	node.sealHeld.Store(false)
	node.commitPending.Store(false)
	if workSignal != nil {
		workSignal.Notify(node.shardID)
	}
}
