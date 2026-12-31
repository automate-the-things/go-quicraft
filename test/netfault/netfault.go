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

// Package netfault injects network partitions between live replicas.
//
// # Why this exists
//
// A "partition" test that calls stopNode performs a process kill, and a killed
// node is not a partitioned node: it holds no leadership belief, it
// answers nothing, and it returns with cold in-memory state. The single most
// dangerous configuration in Raft — a LIVE leader deposed by a quorum it can no
// longer reach — could not be constructed anywhere in the suite. The cost of
// that blind spot is measurable: with it, weakening the election quorum to n/2
// passed 18 of 19 linearizability tests.
//
// # How it is wired
//
// The transport consults this package from its send path, and only in a build
// tagged quicraft_netfault. In a normal build the check is a false compile-time
// constant, the branch folds away, and this package is not in the binary's
// dependency graph at all — the same discipline test/errfs uses for filesystem
// faults. Calling anything here in a normal build is therefore inert.
//
// Drops are applied on the SENDING side, which expresses any directed cut: the
// edge A->B is controlled entirely at A. Both nodes stay alive, keep ticking,
// and keep whatever term and role they held.
//
// # Model
//
// Drops are silent, as on a real network: the sender's connections stay up and
// no error is surfaced. A snapshot stream is the exception: a cut ends it with
// a stream error at the sender, as an interrupted transfer would. Raft cannot
// distinguish an unanswered message from an undelivered one, and neither can this.
//
// The blocked set is published as a whole through an atomic.Pointer, so a test
// may flip a partition while traffic is in flight. Drop reads it without a
// lock; Decide holds a lock shared, which a mutator takes exclusively while it
// publishes.
//
// # Seeded link faults
//
// Beyond partitions, a directed link can carry loss, delay and duplication
// (SetLinkFaults). Reordering follows from per-message delays on one link: a
// later message drawn a shorter delay overtakes an earlier one. Every decision
// is derived from (seed, from, to, n), where n counts the messages decided on
// that link, so the same seed and the same per-link send sequence give the
// same decisions regardless of goroutine timing. The seed fixes the fault
// schedule, not the timing: when a delayed message lands still depends on the
// scheduler and the network. Injected reports how many faults were applied, so
// a suite can assert its faults happened, and Inversions how many messages
// the receiving transport took out of their send order.
//
// Every message a plan does not drop gets an identity of its own and the
// generation of the plan that decided it; a new generation begins each time
// a link plan is installed or cleared. The transport carries both to the
// receiver (in a quicraft_netfault build only), so a reception is judged
// against the one send it belongs to, never by its content, and a reception
// from an older generation is not judged at all.
package netfault

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// link identifies one directed edge between two replicas.
type link struct {
	from uint64
	to   uint64
}

// state is the immutable blocked set published to the send path.
type state struct {
	// blocked holds directed edges. An edge is present iff messages
	// travelling it are dropped.
	blocked map[link]struct{}
	// isolated holds replicas cut off in BOTH directions from everyone.
	isolated map[uint64]struct{}
	// links holds the seeded loss/delay/duplicate plan of each faulted edge.
	links map[link]*linkPlan
	// seed is the value every link decision is derived from.
	seed int64
}

// LinkFaults is the fault plan of one directed link. The zero value injects
// nothing.
type LinkFaults struct {
	// Loss is the probability, in [0, 1], that a message is dropped.
	Loss float64
	// Duplicate is the probability, in [0, 1], that a delivered message is
	// delivered twice.
	Duplicate float64
	// Delay is the fixed delay added to every delivered message.
	Delay time.Duration
	// Jitter adds a further delay drawn uniformly from [0, Jitter) per
	// message. A non-zero Jitter reorders messages on the link.
	Jitter time.Duration
}

// Action is the decision for one outbound message. The zero value delivers it
// once, at once.
type Action struct {
	// Drop discards the message silently.
	Drop bool
	// Delay holds the message back before it is enqueued.
	Delay time.Duration
	// Duplicates is the number of extra copies to deliver.
	Duplicates int
	// Seq is the message's 1-based position in its link's send order, or 0
	// when the message is dropped or the link carries no plan.
	Seq uint64
	// ID names this one send, unique over the life of the process, or 0
	// when the message is dropped or the link carries no plan. Every copy of
	// the message carries it.
	// The transport registers it with Sent and carries it to the receiver,
	// which reports it to Received, so Inversions counts reordering as
	// received.
	ID uint64
	// Gen is the generation of the plan that decided the message, or 0 when
	// the message is dropped or the link carries no plan.
	Gen uint64
}

// Counters reports the faults applied since the last Heal.
type Counters struct {
	// Dropped counts messages Decide dropped, by partition or by loss.
	Dropped uint64
	// Partitioned counts the messages among Dropped that a blocked link or an
	// isolated replica dropped: the partition's drops, without random loss.
	Partitioned uint64
	// Lost counts the messages among Dropped that a link's random loss
	// dropped, without the partition's drops.
	Lost uint64
	// Delayed counts messages Decide delayed.
	Delayed uint64
	// Duplicated counts extra copies Decide asked for.
	Duplicated uint64
}

// linkPlan is one faulted edge: its plan, the generation it was installed
// under and the number of messages decided on it. The sequence is shared by
// every published state until the plan is cleared or SetSeed restarts it, so a
// mutation elsewhere does not restart it.
type linkPlan struct {
	faults LinkFaults
	gen    uint64
	seq    *atomic.Uint64
	order  *deliveryOrder
}

// deliveryOrder records the order in which a link's receiver took its
// messages under one plan generation. The sender registers each message by
// the identity Decide gave it, with its send position (sent); the receiver
// reports the identity of each message it takes (received). Every copy of a
// message carries its identity, so only the first delivery of each is judged,
// and two messages of equal content are still two messages. A registration or
// a reception under another generation, and a reception of an identity
// nothing registered (a send made before the plan, or under a cleared one),
// are not judged. An inversion is a judged first delivery whose send position
// is below the highest judged before it.
type deliveryOrder struct {
	mu         sync.Mutex
	gen        uint64
	byID       map[uint64]*sentMessage
	high       uint64
	inversions uint64
	// next is the observer that replaced this one, set under mu as its
	// count is carried over; an inversion judged here afterwards, while this
	// generation may still be installed, is added to next instead.
	next *deliveryOrder
}

// sentMessage is one registered send: its send position and whether its first
// delivery was already judged.
type sentMessage struct {
	seq       uint64
	delivered bool
}

// newDeliveryOrder returns the observer of generation gen, carrying over the
// inversions an earlier generation of the link counted. The carry and the
// link from prev to the new observer are made under prev's lock, so an
// inversion prev judges between the carry and the publication of the new plan
// is forwarded to the new observer rather than lost.
func newDeliveryOrder(gen uint64, prev *deliveryOrder) *deliveryOrder {
	o := &deliveryOrder{gen: gen, byID: make(map[uint64]*sentMessage)}
	if prev != nil {
		prev.mu.Lock()
		o.inversions = prev.inversions
		prev.next = o
		prev.mu.Unlock()
	}
	return o
}

// sent registers that the send id, decided under generation gen at send
// position seq, is on its way.
func (o *deliveryOrder) sent(id, gen, seq uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if gen != o.gen {
		return
	}
	if _, ok := o.byID[id]; !ok {
		o.byID[id] = &sentMessage{seq: seq}
	}
}

// received records that the receiver took a copy of the send id, decided
// under generation gen. It judges the first delivery of a send registered
// under this generation; a later copy, another generation and an identity
// nothing registered are ignored.
func (o *deliveryOrder) received(id, gen uint64) {
	o.mu.Lock()
	if gen != o.gen {
		o.mu.Unlock()
		return
	}
	m, ok := o.byID[id]
	if !ok || m.delivered {
		o.mu.Unlock()
		return
	}
	m.delivered = true
	if m.seq >= o.high {
		o.high = m.seq
		o.mu.Unlock()
		return
	}
	o.mu.Unlock()
	o.addInversion()
}

// addInversion counts one inversion on o or, once o was replaced, on the
// observer that replaced it, following the chain to the newest.
func (o *deliveryOrder) addInversion() {
	for o != nil {
		o.mu.Lock()
		next := o.next
		if next == nil {
			o.inversions++
		}
		o.mu.Unlock()
		o = next
	}
}

var (
	// mu serialises mutators; readers never take it.
	mu sync.Mutex
	// cur is nil until the first mutator runs, and again after Heal: nothing
	// is injected then.
	cur atomic.Pointer[state]

	// Injected-fault counters, reset by Heal.
	dropped atomic.Uint64
	// partitioned counts the drops a cut made, without random loss.
	partitioned atomic.Uint64
	// cutDropsMu guards cutDrops, the messages a partition dropped on each
	// directed link over the life of the process. Heal does not reset it.
	cutDropsMu sync.Mutex
	cutDrops   = make(map[link]uint64)
	// lost counts the drops random link loss made, without the cut's.
	lost atomic.Uint64
	// held is the number of copies of planned sends (Action.ID non-zero),
	// delayed or not, that Decide asked for and the transport has not yet
	// released (written to a stream or discarded); holds counts every such
	// copy ever asked for. Decide registers both under decideMu, with the
	// decision. Heal resets neither: a copy held before a Heal is still in
	// flight after it.
	held       atomic.Int64
	holds      atomic.Uint64
	delayed    atomic.Uint64
	duplicated atomic.Uint64

	// decideMu is the one lock over a decision and the registration of the
	// work it leaves outstanding: Decide holds it shared while it reads the
	// plan, counts the fault and registers the planned copies as held, and
	// Heal holds it exclusively while it clears the plan and the counters,
	// and every other mutator while it publishes the new state, so no
	// decision made under the old plan or cut is counted or registered once
	// the mutator returns.
	decideMu sync.RWMutex

	// snapMu orders the snapshot events against cut changes, apart from
	// decideMu: SnapshotStarted, SnapshotChunkWrite, SnapshotFinished,
	// SnapshotReceived and SnapshotDelivered hold it shared, and every cut
	// change (mutate, Heal) holds it exclusively, before decideMu, while it
	// publishes. Decide never takes it, so a cut change that waits on a
	// final snapshot write in flight holds up only snapshot events and the
	// mutators, never the decisions of ordinary messages on any link.
	snapMu sync.RWMutex

	// generation numbers the link plans: it advances each time a plan is
	// installed or cleared. nextID numbers the sends the plans decide.
	generation atomic.Uint64
	nextID     atomic.Uint64

	// streamsMu guards streams, the snapshot streams started to each
	// replica over the life of the process, and delivered, the highest
	// stream identity each replica reported delivered for recovery.
	// streamID numbers the snapshot streams.
	streamsMu sync.Mutex
	streams   = make(map[uint64]uint64)
	delivered = make(map[uint64]uint64)
	streamID  atomic.Uint64

	// snapSeq numbers the snapshot events SnapshotLeaks orders: a stream's
	// finish (SnapshotChunkWrite, SnapshotFinished), a reception
	// (SnapshotReceived), a delivery (SnapshotDelivered) and every partition
	// change (mutate, Heal). Finishes, receptions and deliveries take their
	// number under snapMu read, changes under snapMu write, so the order
	// of the numbers is the order of the events against cut changes.
	// finished holds, per snapshot stream, the number of its finish: the
	// successful write of its final chunk; a stream never finished has none.
	// receptions holds, per replica, every stream it reported received whole,
	// before its handler ran; deliveries every stream it reported handed on
	// for recovery once its handler accepted it. Each entry carries the
	// number of the report, in report order. All three are guarded by
	// streamsMu.
	finished   = make(map[uint64]uint64)
	receptions = make(map[uint64][]delivery)
	deliveries = make(map[uint64][]delivery)
	snapSeq    atomic.Uint64
)

// Drop reports whether a partition cuts the link from->to. When built with
// quicraft_netfault, the transport calls it before it opens a snapshot stream;
// for every other outbound message whose target address resolved it calls
// Decide, which applies Drop. A message whose target does not resolve is
// skipped before Decide: it takes no link sequence number and counts as no
// partition drop.
//
// shardID is accepted for symmetry with the call site and for future per-shard
// cuts; partitions today are node-level, which is what a network partition
// actually is.
func Drop(_, from, to uint64) bool {
	s := cur.Load()
	if s == nil {
		return false
	}
	if _, ok := s.isolated[from]; ok {
		return true
	}
	if _, ok := s.isolated[to]; ok {
		return true
	}
	_, ok := s.blocked[link{from: from, to: to}]
	return ok
}

// mutate applies fn to a copy of the current state and publishes it.
// Copy-on-write keeps readers lock-free and never mutates a published map.
// It returns the snapshot event number of the change (see SnapshotLeaks).
func mutate(fn func(*state)) uint64 {
	mu.Lock()
	defer mu.Unlock()

	next := &state{
		blocked:  make(map[link]struct{}),
		isolated: make(map[uint64]struct{}),
		links:    make(map[link]*linkPlan),
	}
	if c := cur.Load(); c != nil {
		for k := range c.blocked {
			next.blocked[k] = struct{}{}
		}
		for k := range c.isolated {
			next.isolated[k] = struct{}{}
		}
		for k, p := range c.links {
			next.links[k] = p
		}
		next.seed = c.seed
	}
	fn(next)
	// Publish under decideMu, as Heal does: a decision made under the old
	// state, with the partition drop it counts on its edge, completes before
	// the change is visible, so lifting a cut (HealLink, Rejoin) and
	// installing the next one cannot let an earlier cut's drop land after a
	// baseline taken once the mutator returns. snapMu, taken first, orders
	// the change against snapshot events (see snapMu).
	snapMu.Lock()
	decideMu.Lock()
	cur.Store(next)
	mark := snapSeq.Add(1)
	decideMu.Unlock()
	snapMu.Unlock()
	return mark
}

// BlockLink drops every message sent from replica `from` to replica `to`,
// leaving the reverse direction intact. This is the primitive for asymmetric
// partitions — a leader that still hears acknowledgements it can no longer
// answer, or answers nothing it still hears.
func BlockLink(from, to uint64) {
	mutate(func(s *state) { s.blocked[link{from: from, to: to}] = struct{}{} })
}

// HealLink restores a single directed edge.
func HealLink(from, to uint64) {
	mutate(func(s *state) { delete(s.blocked, link{from: from, to: to}) })
}

// Isolate cuts a replica off in both directions from every other replica
// without stopping it. It keeps its term, its role and its leadership belief,
// and keeps ticking — the live-but-deposed leader stopNode cannot produce.
func Isolate(replica uint64) {
	mutate(func(s *state) { s.isolated[replica] = struct{}{} })
}

// Rejoin restores a replica isolated by Isolate. Edges blocked individually
// with BlockLink are unaffected.
func Rejoin(replica uint64) {
	mutate(func(s *state) { delete(s.isolated, replica) })
}

// IsolateMark is Isolate returning the snapshot event number of the cut: a
// snapshot stream finished or received with a lower number did so before
// the cut went in, one with a higher number after (see SnapshotLeaks).
func IsolateMark(replica uint64) uint64 {
	return mutate(func(s *state) { s.isolated[replica] = struct{}{} })
}

// RejoinMark is Rejoin returning the snapshot event number of the rejoin: a
// reception with a lower number happened while the cut stood, one with a
// higher number after it was lifted (see SnapshotLeaks).
func RejoinMark(replica uint64) uint64 {
	return mutate(func(s *state) { delete(s.isolated, replica) })
}

// Partition splits the cluster along a cut, blocking both directions between
// every member of groupA and every member of groupB. Traffic within each group
// is untouched, so each side stays internally connected and can elect among
// itself if it holds quorum.
func Partition(groupA, groupB []uint64) {
	mutate(func(s *state) {
		for _, a := range groupA {
			for _, b := range groupB {
				s.blocked[link{from: a, to: b}] = struct{}{}
				s.blocked[link{from: b, to: a}] = struct{}{}
			}
		}
	})
}

// Heal removes every injected fault, restoring full connectivity. Tests must
// call it on cleanup: the state is process-global, so a partition left standing
// leaks into whatever test runs next.
func Heal() {
	mu.Lock()
	defer mu.Unlock()
	snapMu.Lock()
	defer snapMu.Unlock()
	decideMu.Lock()
	defer decideMu.Unlock()
	cur.Store(nil)
	snapSeq.Add(1)
	generation.Add(1)
	dropped.Store(0)
	partitioned.Store(0)
	lost.Store(0)
	delayed.Store(0)
	duplicated.Store(0)
}

// BlockedCount reports how many faults are currently installed — directed edges
// plus isolated replicas plus links carrying a SetLinkFaults plan.
//
// It exists so a test can assert its own fault setup took effect rather than
// silently exercising a healthy cluster. That is not hypothetical: a partition
// suite that secretly tested nothing is the reason this package exists. Assert
// on this. It counts what was installed, in any build, so it does not show
// that the transport was built with quicraft_netfault; the counts of Injected,
// which only Decide advances, do.
func BlockedCount() int {
	s := cur.Load()
	if s == nil {
		return 0
	}
	return len(s.blocked) + len(s.isolated) + len(s.links)
}

// SetSeed sets the seed every link decision is derived from and restarts the
// per-link message sequences, so the schedule replays from its first message.
// Log the seed: it is the only thing needed to replay a fault schedule.
func SetSeed(seed int64) {
	mutate(func(s *state) {
		s.seed = seed
		for k, p := range s.links {
			gen := generation.Add(1)
			s.links[k] = &linkPlan{faults: p.faults, gen: gen, seq: new(atomic.Uint64), order: newDeliveryOrder(gen, p.order)}
		}
	})
}

// Seed returns the seed set by SetSeed, or 0.
func Seed() int64 {
	if s := cur.Load(); s != nil {
		return s.seed
	}
	return 0
}

// SetLinkFaults installs the loss/delay/duplicate plan of the directed link
// from->to, replacing any earlier plan of that link but keeping its message
// sequence. The zero LinkFaults removes the plan. Installing and removing a
// plan each begin a new generation, so no reception of a message decided
// earlier is judged. It panics on a probability
// outside [0, 1] or a negative duration: a mistyped plan must not quietly
// test a healthy network.
func SetLinkFaults(from, to uint64, f LinkFaults) {
	if f.Loss < 0 || f.Loss > 1 || f.Duplicate < 0 || f.Duplicate > 1 || f.Delay < 0 || f.Jitter < 0 {
		panic(fmt.Sprintf("netfault: invalid LinkFaults %+v", f))
	}
	l := link{from: from, to: to}
	mutate(func(s *state) {
		gen := generation.Add(1)
		if f == (LinkFaults{}) {
			delete(s.links, l)
			return
		}
		seq, prev := new(atomic.Uint64), (*deliveryOrder)(nil)
		if p, ok := s.links[l]; ok {
			seq, prev = p.seq, p.order
		}
		s.links[l] = &linkPlan{faults: f, gen: gen, seq: seq, order: newDeliveryOrder(gen, prev)}
	})
}

// Decide returns the action for one outbound message on from->to. A partition
// (BlockLink, Isolate, Partition) drops it as Drop does; otherwise the link's
// seeded plan decides. The n-th message a link's plan decides always draws the
// same loss, delay and duplicates for the same seed and plan; a message a
// partition drops does not count toward n. Every fault returned is counted
// (Injected),
// and every copy of a planned send, delayed or not, is registered as held
// (Pending) before Decide
// returns: the transport must Release each one once it is written to its
// stream or discarded.
//
// shardID is ignored, as in Drop.
func Decide(shardID, from, to uint64) Action {
	decideMu.RLock()
	defer decideMu.RUnlock()
	s := cur.Load()
	if s == nil {
		return Action{}
	}
	var a Action
	if Drop(shardID, from, to) {
		a.Drop = true
		partitioned.Add(1)
		cutDropsMu.Lock()
		cutDrops[link{from: from, to: to}]++
		cutDropsMu.Unlock()
	} else if p, ok := s.links[link{from: from, to: to}]; ok {
		a = p.decide(s.seed, from, to)
		if a.Drop {
			lost.Add(1)
		}
	}
	switch {
	case a.Drop:
		dropped.Add(1)
	default:
		if a.Delay > 0 {
			delayed.Add(1)
		}
		if a.ID != 0 {
			// Every copy of a planned send is held, delayed or not, until
			// the transport writes or discards it: an undelayed copy can
			// sit in a send queue as long as a delayed one.
			copies := 1 + a.Duplicates
			holds.Add(uint64(copies))
			held.Add(int64(copies))
		}
		if a.Duplicates > 0 {
			duplicated.Add(uint64(a.Duplicates))
		}
	}
	return a
}

// Injected returns the faults Decide applied since the last Heal.
func Injected() Counters {
	return Counters{
		Dropped:     dropped.Load(),
		Partitioned: partitioned.Load(),
		Lost:        lost.Load(),
		Delayed:     delayed.Load(),
		Duplicated:  duplicated.Load(),
	}
}

// CutDropped returns the messages a partition (BlockLink, Isolate, Partition)
// dropped on the directed link from->to over the life of the process. Random
// link loss is not counted, and Heal does not reset it, so a caller can take a
// baseline as a cut goes in and prove the drops on the cut's own edges, apart
// from loss anywhere else.
func CutDropped(from, to uint64) uint64 {
	cutDropsMu.Lock()
	defer cutDropsMu.Unlock()
	return cutDrops[link{from: from, to: to}]
}

// Sent registers that the send Decide named id, under generation gen, at
// send position seq on the link from->to, is on its way to the receiver. A
// zero id (no plan on the link), a link without a plan and a generation other
// than the plan's are ignored.
func Sent(from, to, id, gen, seq uint64) {
	if id == 0 {
		return
	}
	if p := planOf(from, to); p != nil {
		p.order.sent(id, gen, seq)
	}
}

// Received records that the receiver of the link from->to took a copy of the
// send named id under generation gen, the identity the sending transport
// carried with it. Only the first reception of a send registered under the
// plan's current generation counts toward Inversions; a later copy, a zero
// id, another generation and an id nothing registered are ignored.
func Received(from, to, id, gen uint64) {
	if id == 0 {
		return
	}
	if p := planOf(from, to); p != nil {
		p.order.received(id, gen)
	}
}

// planOf returns the installed plan of the link from->to, or nil.
func planOf(from, to uint64) *linkPlan {
	s := cur.Load()
	if s == nil {
		return nil
	}
	return s.links[link{from: from, to: to}]
}

// Inversions returns how many distinct messages the receiver of the link
// from->to first took after a message sent later on that link: the reordering
// the link's jitter caused, as received, not as planned or as queued. It is 0
// for a link without a plan.
func Inversions(from, to uint64) uint64 {
	p := planOf(from, to)
	if p == nil {
		return 0
	}
	p.order.mu.Lock()
	defer p.order.mu.Unlock()
	return p.order.inversions
}

// Release records that the transport is done with one held copy Decide
// registered: the copy was written to its stream, or discarded (the
// transport stopped, its send queue was full or gone, the write failed or
// its batch was dropped).
func Release() {
	held.Add(-1)
}

// Pending returns the number of held copies (every copy of a planned send,
// delayed or not) Decide asked for that the
// transport has not yet released: a copy on its timer, waiting in a send
// queue or being written. Decide registers a copy before it returns, so after
// Heal returns no copy can be added; a caller that has healed the network
// waits for Pending to reach zero, and from then on every copy decided under
// a fault plan has been written to its stream or discarded. A written copy
// may still arrive at the peer shortly afterwards, so no check of the window
// that follows may rest on its absence.
func Pending() int64 {
	return held.Load()
}

// Holds returns the number of held copies ever asked for. It never
// decreases and Heal does not reset it, so a caller can tell whether any copy
// was held between two reads.
func Holds() uint64 {
	return holds.Load()
}

// SnapshotStarted reports whether a snapshot stream from replica from to
// replica to may start and, if it may, records it and returns the stream's
// identity: non-zero, unique and increasing over the life of the process. The
// transport carries the identity to the receiver, which reports it with
// SnapshotDelivered.
//
// A stream whose link is cut does not start: ok is false and no identity is
// taken. The check and the identity are one step under snapMu, which every
// cut change holds exclusively while it publishes, so a stream either started
// before the cut went in (its identity is at or below a mark taken once the
// cut is in place) or sees the cut and is refused.
func SnapshotStarted(from, to uint64) (id uint64, ok bool) {
	snapMu.RLock()
	defer snapMu.RUnlock()
	if Drop(0, from, to) {
		return 0, false
	}
	id = streamID.Add(1)
	streamsMu.Lock()
	streams[to]++
	streamsMu.Unlock()
	return id, true
}

// SnapshotStreams returns the number of snapshot streams started to replica
// to over the life of the process. Heal does not reset it, so a caller can
// take a baseline and count only the streams started after it.
func SnapshotStreams(to uint64) uint64 {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	return streams[to]
}

// SnapshotMark returns the identity of the latest snapshot stream started, or
// 0. A stream started after the mark has an identity above it.
func SnapshotMark() uint64 {
	return streamID.Load()
}

// SnapshotDelivered records that replica to received the whole of the
// snapshot stream named stream, from replica from, and handed the snapshot
// on for recovery. A zero stream (one the sender did not name) is ignored.
func SnapshotDelivered(_, to, stream uint64) {
	if stream == 0 {
		return
	}
	snapMu.RLock()
	defer snapMu.RUnlock()
	seq := snapSeq.Add(1)
	streamsMu.Lock()
	defer streamsMu.Unlock()
	deliveries[to] = append(deliveries[to], delivery{stream: stream, seq: seq})
	if stream > delivered[to] {
		delivered[to] = stream
	}
}

// SnapshotReceived records that replica to received every chunk of the
// snapshot stream named stream, from replica from, before its handler runs.
// SnapshotLeaks judges a stream by this report, not by SnapshotDelivered: a
// handler can wait on the local Raft verdict past a rejoin, and the
// reception it follows happened while the cut stood. A zero stream (one the
// sender did not name) is ignored.
func SnapshotReceived(_, to, stream uint64) {
	if stream == 0 {
		return
	}
	snapMu.RLock()
	defer snapMu.RUnlock()
	seq := snapSeq.Add(1)
	streamsMu.Lock()
	defer streamsMu.Unlock()
	receptions[to] = append(receptions[to], delivery{stream: stream, seq: seq})
}

// SnapshotChunkWrite runs write, the write of a chunk of the snapshot stream
// named stream from replica from to replica to, unless the link is cut. It
// reports whether the chunk cleared the cut, and the error of write. Every
// chunk is checked, the final one included, so a cut installed while a
// stream is in progress stops it at its next chunk.
//
// The final chunk is checked, written and, once write returns without error,
// recorded finished in one step under snapMu read, which a cut change takes
// for write: a cut goes in either before the check, which refuses the chunk,
// or after the finish, which then precedes the cut. No cut falls between a
// successful final write and its finish, so a stream that completed before
// the cut is never judged in progress at it (see SnapshotLeaks). A cut
// installed while the final chunk is written waits for the write, which its
// write deadline bounds; Decide does not take snapMu, so ordinary messages on
// every link are decided while it waits.
func SnapshotChunkWrite(from, to, stream uint64, final bool, write func() error) (bool, error) {
	snapMu.RLock()
	if Drop(0, from, to) {
		snapMu.RUnlock()
		return false, nil
	}
	if !final {
		snapMu.RUnlock()
		return true, write()
	}
	defer snapMu.RUnlock()
	if err := write(); err != nil {
		return true, err
	}
	recordFinished(stream)
	return true, nil
}

// SnapshotFinished records that the final chunk of the snapshot stream named
// stream was written, numbered at the call. The transport records a finish
// through SnapshotChunkWrite, in one step with the write; this form stands
// for a finish in tests of SnapshotLeaks. A zero stream (one the sender did
// not name) is ignored; a stream is recorded once.
func SnapshotFinished(stream uint64) {
	snapMu.RLock()
	defer snapMu.RUnlock()
	recordFinished(stream)
}

// recordFinished numbers and records the finish of stream; its caller holds
// snapMu for read.
func recordFinished(stream uint64) {
	if stream == 0 {
		return
	}
	seq := snapSeq.Add(1)
	streamsMu.Lock()
	defer streamsMu.Unlock()
	if _, ok := finished[stream]; !ok {
		finished[stream] = seq
	}
}

// SnapshotDeliveries returns the number of snapshot streams replica to has
// reported delivered over the life of the process, so a caller can take a
// baseline and count only later deliveries. Heal does not reset it.
func SnapshotDeliveries(to uint64) int {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	return len(deliveries[to])
}

// SnapshotLeaks returns the streams replica to received whole
// (SnapshotReceived) while a cut to it stood: numbered between cut (see
// IsolateMark) and rejoin (see RejoinMark), both bounds excluded, that had
// not finished (SnapshotChunkWrite) before the cut. A stream whose final
// chunk was written before the cut and that is received during it is no
// leak: it completed before the cut. A stream not finished when the cut went
// in that is received during it is one: the cut let it through. A reception
// reported once the rejoin lifted the cut is past the window; one reported
// during the cut counts however late its handler returns. Every bound is
// numbered in the same step as the event it stands for, so no reception
// falls between the cut, or the rejoin, and its mark.
func SnapshotLeaks(to, cut, rejoin uint64) []uint64 {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	var leaks []uint64
	for _, d := range receptions[to] {
		if d.seq <= cut || d.seq >= rejoin {
			continue
		}
		if seq, ok := finished[d.stream]; !ok || seq > cut {
			leaks = append(leaks, d.stream)
		}
	}
	return leaks
}

// SnapshotReceptions returns the streams replica to reported received
// (SnapshotReceived) between cut and rejoin, both bounds excluded, in report
// order, finished or not.
func SnapshotReceptions(to, cut, rejoin uint64) []uint64 {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	var in []uint64
	for _, d := range receptions[to] {
		if d.seq > cut && d.seq < rejoin {
			in = append(in, d.stream)
		}
	}
	return in
}

// delivery is one report of SnapshotReceived or SnapshotDelivered: the
// stream and the snapshot event number of the report.
type delivery struct {
	stream, seq uint64
}

// SnapshotDeliveredAfter reports whether replica to was handed, for recovery,
// a snapshot from a stream started after mark (see SnapshotMark). A snapshot
// from a stream started before the mark, and a stream started after it that
// never completed, do not count.
func SnapshotDeliveredAfter(to, mark uint64) bool {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	return delivered[to] > mark
}

// Draw salts keep the loss, duplicate and jitter draws of one message
// independent.
const (
	saltLoss uint64 = iota + 1
	saltDuplicate
	saltJitter
)

// decide draws the n-th message's action on this link.
func (p *linkPlan) decide(seed int64, from, to uint64) Action {
	n := p.seq.Add(1) - 1
	f := p.faults
	if f.Loss > 0 && unit(draw(seed, from, to, n, saltLoss)) < f.Loss {
		return Action{Drop: true}
	}
	a := Action{Delay: f.Delay, Seq: n + 1, ID: nextID.Add(1), Gen: p.gen}
	if f.Jitter > 0 {
		a.Delay += time.Duration(draw(seed, from, to, n, saltJitter) % uint64(f.Jitter))
	}
	if f.Duplicate > 0 && unit(draw(seed, from, to, n, saltDuplicate)) < f.Duplicate {
		a.Duplicates = 1
	}
	return a
}

// draw hashes (seed, from, to, n, salt) to 64 pseudo-random bits with
// splitmix64 rounds. A pure function of its inputs, so no shared generator
// state couples the links or the goroutines that send on them.
func draw(seed int64, from, to, n, salt uint64) uint64 {
	h := mix(uint64(seed) ^ salt)
	h = mix(h ^ from)
	h = mix(h ^ to)
	return mix(h ^ n)
}

// mix is the splitmix64 finaliser.
func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// unit maps 64 bits to a float64 in [0, 1).
func unit(x uint64) float64 {
	return float64(x>>11) / (1 << 53)
}
