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
// a suite can assert its faults happened, and Inversions how many messages
// the receiving transport took out of their send order.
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
	// when the link carries no plan. The transport registers it with Sent
	// under the message's content key (Action.Sent), and the receiving
	// transport reports the key to Received, so Inversions counts reordering as received.
	Seq uint64
	// order is the delivery observer of the plan that assigned Seq. Sent
	// registers the message with it, not with whatever plan the link holds
	// by then, so a message decided before a SetSeed or a plan reinstall
	// cannot enter the new run's order.
	order *deliveryOrder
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

// linkPlan is one faulted edge: its plan and the number of messages decided
// on it. The sequence is shared by every published state until the plan is
// cleared, so a mutation elsewhere does not restart it.
type linkPlan struct {
	faults LinkFaults
	seq    *atomic.Uint64
	order  *deliveryOrder
}

// deliveryOrder records the order in which a link's receiver took its
// messages. The sender registers each message under its content key with the
// send position Decide gave it (sent); the receiver reports the key of each
// message it takes (received). The key is the only thing the receiver can
// name a message by, so a reception is attributed to a send position only
// when its key names exactly one registered message: then the reception is
// that message or a duplicate of it, and only its first delivery is judged.
// A key registered for two distinct messages (equal content) cannot tell a
// duplicate of the first from the second, so none of its receptions is
// judged: that can hide an inversion but never invents one. An inversion is a
// judged first delivery whose send position is below the highest judged
// before it.
type deliveryOrder struct {
	mu         sync.Mutex
	byKey      map[uint64]*sentMessage
	high       uint64
	inversions uint64
}

// sentMessage is the one message registered under a content key: its send
// position, whether a second message registered under the same key made the
// key ambiguous, and whether its first delivery was already judged.
type sentMessage struct {
	seq       uint64
	ambiguous bool
	delivered bool
}

// sent registers that the message at send position seq, with content key key,
// is on its way. A second registration under one key marks it ambiguous.
func (o *deliveryOrder) sent(key, seq uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.byKey == nil {
		o.byKey = make(map[uint64]*sentMessage)
	}
	if m, ok := o.byKey[key]; ok {
		m.ambiguous = true
		return
	}
	o.byKey[key] = &sentMessage{seq: seq}
}

// received records that the receiver took a message with content key key. It
// judges the first delivery of the one message registered under key; a later
// delivery (a duplicate), an ambiguous key and an unregistered key are
// ignored.
func (o *deliveryOrder) received(key uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	m, ok := o.byKey[key]
	if !ok || m.ambiguous || m.delivered {
		return
	}
	m.delivered = true
	if m.seq < o.high {
		o.inversions++
		return
	}
	o.high = m.seq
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
	// lost counts the drops random link loss made, without the cut's.
	lost atomic.Uint64
	// held is the number of delayed copies Decide asked for whose timer has
	// not yet been reported settled; holds counts every delayed copy ever
	// asked for. Decide registers both under decideMu, with the decision.
	// Heal resets neither: a copy held before a Heal is still in flight
	// after it.
	held       atomic.Int64
	holds      atomic.Uint64
	delayed    atomic.Uint64
	duplicated atomic.Uint64

	// decideMu is the one lock over a decision and the registration of the
	// work it leaves outstanding: Decide holds it shared while it reads the
	// plan, counts the fault and registers the delayed copies as held, and
	// Heal holds it exclusively while it clears the plan and the counters,
	// so no decision made under the old plan is counted or registered once
	// Heal returns.
	decideMu sync.RWMutex

	// streamsMu guards streams, the snapshot streams started to each
	// replica over the life of the process.
	streamsMu sync.Mutex
	streams   = make(map[uint64]uint64)

	// cutDropsMu guards cutDrops, the messages a partition dropped on each
	// directed link over the life of the process.
	cutDropsMu sync.Mutex
	cutDrops   = make(map[link]uint64)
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
	decideMu.Lock()
	defer decideMu.Unlock()
	cur.Store(nil)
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
// same action for the same seed. Every fault returned is counted (Injected),
// and every delayed copy is registered as held (Pending) before Decide
// returns: the transport must Settle each one when its timer fires.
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

// Sent registers that the message Decide returned a for, whose content the
// sender keyed key, is on its way to the receiver. The message is registered
// with the delivery observer of the plan that numbered it, so after a SetSeed
// or a plan reinstall it counts toward neither the new run nor, as nothing
// the new plan numbered, its inversions. An action without a send position
// (no plan on the link) is ignored.
func (a Action) Sent(key uint64) {
	if a.Seq == 0 || a.order == nil {
		return
	}
	a.order.sent(key, a.Seq)
}

// Received records that the receiver of the link from->to took a message
// whose content keys to key. Only the first reception of the one message
// registered under key counts toward Inversions; a later copy of it, a key
// registered for two distinct messages (which cannot tell a duplicate of the
// first from the second) and a key nothing registered are ignored.
func Received(from, to, key uint64) {
	if p := planOf(from, to); p != nil {
		p.order.received(key)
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

// Settle records that the timer of a delayed copy Decide registered fired,
// whether the transport then enqueued the copy or discarded it.
func Settle() {
	held.Add(-1)
}

// Pending returns the number of delayed copies Decide asked for whose timers
// have not settled. Decide registers a copy before it returns, so after Heal
// returns no copy can be added; a caller that has healed the network waits
// for Pending to reach zero, and from then on no copy decided under a fault
// plan can still reach a send queue.
func Pending() int64 {
	return held.Load()
}

// Holds returns the number of delayed copies ever asked for. It never
// decreases and Heal does not reset it, so a caller can tell whether any copy
// was held between two reads.
func Holds() uint64 {
	return holds.Load()
}

// SnapshotStarted records that a snapshot stream from replica from to
// replica to got past the partition check and started.
func SnapshotStarted(_, to uint64) {
	streamsMu.Lock()
	streams[to]++
	streamsMu.Unlock()
}

// SnapshotStreams returns the number of snapshot streams started to replica
// to over the life of the process. Heal does not reset it, so a caller can
// take a baseline and count only the streams started after it.
func SnapshotStreams(to uint64) uint64 {
	streamsMu.Lock()
	defer streamsMu.Unlock()
	return streams[to]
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
	a := Action{Delay: f.Delay, Seq: n + 1, order: p.order}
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
