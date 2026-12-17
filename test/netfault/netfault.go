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
// no error is surfaced. Raft cannot distinguish an unanswered message from an
// undelivered one, and neither can this.
//
// The blocked set is published as a whole through an atomic.Pointer, so the
// send path reads it without a lock and a test may flip a partition while
// traffic is in flight.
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
// a suite can assert its faults happened.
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
	// when the link carries no plan. The transport hands it back to Delivered
	// as it releases each copy, so Inversions can count reordering.
	Seq uint64
}

// Counters reports the faults applied since the last Heal.
type Counters struct {
	// Dropped counts messages Decide dropped, by partition or by loss.
	Dropped uint64
	// Partitioned counts the messages among Dropped that a blocked link or an
	// isolated replica dropped: the partition's drops, without random loss.
	Partitioned uint64
	// Delayed counts messages Decide delayed.
	Delayed uint64
	// Duplicated counts extra copies Decide asked for.
	Duplicated uint64
}

// linkPlan is one faulted edge: its plan and the number of messages decided
// on it. The sequence is shared by every published state until the plan is
// cleared, so a mutation elsewhere does not restart it.
type linkPlan struct {
	faults LinkFaults
	seq    *atomic.Uint64
	order  *deliveryOrder
}

// deliveryOrder records the order in which a link's transport released its
// messages: the highest send position released so far and the number of
// releases that came after a later-sent message's.
type deliveryOrder struct {
	mu         sync.Mutex
	high       uint64
	inversions uint64
}

// release records that the message at send position seq was released.
// Copies of one message share seq and are not inversions of each other.
func (o *deliveryOrder) release(seq uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if seq < o.high {
		o.inversions++
		return
	}
	o.high = seq
}

var (
	// mu serialises mutators; readers never take it.
	mu sync.Mutex
	// cur is nil until the first mutator runs, which keeps the send path at a
	// single nil check for suites that never inject.
	cur atomic.Pointer[state]

	// Injected-fault counters, reset by Heal.
	dropped atomic.Uint64
	// partitioned counts the drops a cut made, without random loss.
	partitioned atomic.Uint64
	// held is the number of copies the transport holds back and has not yet
	// released; holds counts every copy ever held. Heal resets neither: a
	// copy held before a Heal is still in flight after it.
	held       atomic.Int64
	holds      atomic.Uint64
	delayed    atomic.Uint64
	duplicated atomic.Uint64
)

// Drop reports whether a message must be dropped. The transport calls this on
// every outbound message when built with quicraft_netfault.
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
func mutate(fn func(*state)) {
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
	cur.Store(next)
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
	cur.Store(nil)
	// Wait out every Decide that read the old plan, so its counts land
	// before they are cleared and DecidedHolds covers its copies.
	decideMu.Lock()
	defer decideMu.Unlock()
	dropped.Store(0)
	partitioned.Store(0)
	delayed.Store(0)
	duplicated.Store(0)
}

// BlockedCount reports how many faults are currently installed — directed edges
// plus isolated replicas plus links carrying a SetLinkFaults plan.
//
// It exists so a test can assert its own fault setup took effect rather than
// silently exercising a healthy cluster. That is not hypothetical: a partition
// suite that secretly tested nothing is the reason this package exists, and a
// suite built with the wrong tag would reproduce it exactly, because every
// function here is inert without quicraft_netfault. Assert on this.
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
			s.links[k] = &linkPlan{faults: p.faults, seq: new(atomic.Uint64), order: new(deliveryOrder)}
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
// sequence. The zero LinkFaults removes the plan. It panics on a probability
// outside [0, 1] or a negative duration: a mistyped plan must not quietly
// test a healthy network.
func SetLinkFaults(from, to uint64, f LinkFaults) {
	if f.Loss < 0 || f.Loss > 1 || f.Duplicate < 0 || f.Duplicate > 1 || f.Delay < 0 || f.Jitter < 0 {
		panic(fmt.Sprintf("netfault: invalid LinkFaults %+v", f))
	}
	l := link{from: from, to: to}
	mutate(func(s *state) {
		if f == (LinkFaults{}) {
			delete(s.links, l)
			return
		}
		seq, order := new(atomic.Uint64), new(deliveryOrder)
		if p, ok := s.links[l]; ok {
			seq, order = p.seq, p.order
		}
		s.links[l] = &linkPlan{faults: f, seq: seq, order: order}
	})
}

// Decide returns the action for one outbound message on from->to. A partition
// (BlockLink, Isolate, Partition) drops it as Drop does; otherwise the link's
// seeded plan decides. The n-th call for a faulted link always yields the
// same action for the same seed. Every fault returned is counted (Injected).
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
	} else if p, ok := s.links[link{from: from, to: to}]; ok {
		a = p.decide(s.seed, from, to)
	}
	switch {
	case a.Drop:
		dropped.Add(1)
	default:
		if a.Delay > 0 {
			delayed.Add(1)
			decidedHolds.Add(uint64(1 + a.Duplicates))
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
		Delayed:     delayed.Load(),
		Duplicated:  duplicated.Load(),
	}
}

// Delivered records that a copy of the message Decide numbered seq on the
// link from->to entered the link's send queue; the transport reports copies
// in the order the queue took them. A zero seq (no plan on the link) and a
// link whose plan was cleared are ignored.
func Delivered(from, to, seq uint64) {
	if seq == 0 {
		return
	}
	s := cur.Load()
	if s == nil {
		return
	}
	if p, ok := s.links[link{from: from, to: to}]; ok {
		p.order.release(seq)
	}
}

// Inversions returns how many copies entered the send queue of the link
// from->to after a message sent later on that link had entered it: the
// reordering the link's jitter caused, as delivered, not as planned. It is 0
// for a link without a plan.
func Inversions(from, to uint64) uint64 {
	s := cur.Load()
	if s == nil {
		return 0
	}
	p, ok := s.links[link{from: from, to: to}]
	if !ok {
		return 0
	}
	p.order.mu.Lock()
	defer p.order.mu.Unlock()
	return p.order.inversions
}

// Hold records that the transport holds a copy back, on a timer, before it
// enqueues it. Every Hold is matched by one Settle when the timer fires.
func Hold() {
	holds.Add(1)
	held.Add(1)
}

// Settle records that the timer of a held copy fired, whether the transport
// then enqueued the copy or discarded it.
func Settle() {
	held.Add(-1)
}

// Pending returns the number of held copies not yet settled. A caller that
// has healed the network waits for it to reach zero: from then on no copy
// decided under a fault plan can still reach a send queue.
func Pending() int64 {
	return held.Load()
}

// Holds returns the number of copies ever held. It never decreases and Heal
// does not reset it, so a caller can tell whether any copy was held between
// two reads.
func Holds() uint64 {
	return holds.Load()
}

// decideMu orders Decide against Heal: Decide holds it shared while it reads
// the plan and counts its decision, and Heal takes it once it has cleared the
// plan, so every decision made under the old plan is counted when Heal returns.
var decideMu sync.RWMutex

// decidedHolds counts the delayed copies Decide asked for over the life of the
// process. Heal does not reset it: it is matched against holds (see Settled).
var decidedHolds atomic.Uint64

// DecidedHolds reports how many delayed copies Decide has asked for since the
// process started: one per delayed message and one per extra copy of it.
func DecidedHolds() uint64 {
	return decidedHolds.Load()
}

// Settled reports whether every delayed copy Decide asked for has been
// registered with Hold and has settled. The transport holds a delayed copy
// after Decide returns, so Pending alone can read zero while a copy decided
// under a fault plan is not yet on a timer; Settled waits for its Hold too.
// After Heal returns no copy can be decided any more, so once Settled holds no
// faulted copy can still reach a send queue. It relies on every delayed
// decision being held, as the transport does; a test that calls Decide by
// hand with a delay must not rely on it afterwards.
func Settled() bool {
	decided := decidedHolds.Load()
	return holds.Load() >= decided && held.Load() == 0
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
	a := Action{Delay: f.Delay, Seq: n + 1}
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
