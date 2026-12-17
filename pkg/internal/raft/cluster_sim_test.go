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

package raft

import (
	"errors"
	"fmt"
	mathrand "math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// ---------------------------------------------------------------------------
// A deterministic simulated cluster of real Peers (#1466)
// ---------------------------------------------------------------------------
//
// One goroutine drives three to seven Peers, each with its own durable log
// and membership, over an in-memory network. A seed decides every step:
// deliver, drop, duplicate or reorder a message, tick, run one replica's
// update cycle (persist, send, commit, apply), crash, restart, tear the batch
// being persisted, hold committed entries back as a snapshot recovery does,
// change membership, transfer leadership, cut or heal the network. After
// every step simHistory (cluster_sim_invariants_test.go) checks election
// safety, log matching, durable committed entries and state machine safety.
//
// The step adversarial fuzzer drives a bare raft, which has no Peer and so
// applies no membership; this simulation exists to reach the membership paths
// (config-in-log folding, the stale configuration gate) it cannot.
//
// Replay: every run is a pure function of its seed. A failure names the seed,
// the step and the invariant; `go test -run 'TestClusterSim_RandomSchedules/seed=N'`
// replays it, and the seed belongs in simKnownSeeds.
//
// Determinism needs two things the production code leaves to chance: each
// Peer's election jitter PRNG is reseeded from the run's seed, and every batch
// of outgoing messages is sorted by destination before it enters the network
// (the raft layer builds broadcasts by iterating a map).

// simStore is one replica's durable record: the log and hard state that
// survive a crash. Unlike testLogReader, Append replaces a conflicting tail,
// as LogDB does when a follower's log is overwritten.
type simStore struct {
	testLogReader
}

// Append records entries as durable, truncating whatever the store held at
// and above the first one. It is idempotent: the simulation persists a batch
// itself and Peer.Commit registers the same batch again.
func (s *simStore) Append(entries []proto.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	kept := s.entries
	if len(kept) > 0 {
		base := kept[0].Index
		if first < base || first > base+uint64(len(kept)) {
			return fmt.Errorf("sim store: append at %d outside [%d, %d]",
				first, base, base+uint64(len(kept)))
		}
		kept = kept[:first-base]
	}
	// Clip so the append never writes into an array a reader still holds.
	out := slices.Clip(kept)
	for _, e := range entries {
		e.Cmd = slices.Clone(e.Cmd)
		out = append(out, e)
	}
	s.entries = out
	return nil
}

// SetState is a no-op: the hard state is durable only when the simulation
// persists an update, never when the raft layer asks for it.
func (s *simStore) SetState(proto.State) {}

// simReplica is one replica: its durable store and, while it is up, its Peer.
type simReplica struct {
	id          uint64
	store       *simStore
	peer        *Peer // nil while crashed
	hold        bool  // committed entries withheld from the apply path
	lastApplied uint64
	restarts    int64
	view        simReplicaView
	viewStale   bool
}

// simStep is one kind of step and its weight in the schedule.
type simStep struct {
	name   string
	weight int
}

const (
	stepDeliver    = "deliver"
	stepDrop       = "drop"
	stepDuplicate  = "duplicate"
	stepReorder    = "reorder"
	stepTick       = "tick"
	stepPersist    = "persist"
	stepCrash      = "crash"
	stepRestart    = "restart"
	stepTear       = "tear"
	stepHold       = "hold"
	stepPropose    = "propose"
	stepMembership = "membership"
	stepTransfer   = "transfer"
	stepPartition  = "partition"
)

// simSchedule weighs each step kind. A crash is rare next to a tick (about
// one per sixty ticks, several election timeouts), so a shard has time to
// elect and commit between faults.
var simSchedule = []simStep{
	{stepDeliver, 200},
	{stepDrop, 10},
	{stepDuplicate, 6},
	{stepReorder, 10},
	{stepTick, 60},
	{stepPersist, 120},
	{stepCrash, 1},
	{stepRestart, 3},
	{stepTear, 1},
	{stepHold, 3},
	{stepPropose, 20},
	{stepMembership, 6},
	{stepTransfer, 2},
	{stepPartition, 2},
}

// simOptions are the knobs a test sets on one run.
type simOptions struct {
	steps int
	// withoutConfigGate is the test-only hook that removes the stale
	// configuration gate (#1459) from every Peer, so the Finds test can show
	// the invariants see the split brain it exists to prevent. It touches only
	// the simulation's Peers, never a production flag.
	withoutConfigGate bool
}

// simFailure is a run that broke an invariant, or whose Peer failed.
type simFailure struct {
	seed  int64
	step  int
	err   error
	trace []string
}

func (f *simFailure) Error() string {
	return fmt.Sprintf("seed=%d step=%d: %v\nlast steps:\n  %s",
		f.seed, f.step, f.err, strings.Join(f.trace, "\n  "))
}

func (f *simFailure) Unwrap() error { return f.err }

const simTraceLen = 40

type clusterSim struct {
	seed     int64
	opts     simOptions
	rng      *mathrand.Rand
	replicas []*simReplica // replicas[id-1]
	net      []proto.Message
	side     map[uint64]bool // a cut: replicas on one side; nil when healed
	removed  map[uint64]bool // replicas a removal was proposed for
	history  *simHistory
	proposed int
	step     int
	trace    []string
}

// newClusterSim builds a pool of three to seven replicas. The first three to
// five are the bootstrap voters; the rest start outside the membership,
// holding the same bootstrap entry, and join through AddNode.
func newClusterSim(seed int64, opts simOptions) (*clusterSim, error) {
	rng := mathrand.New(mathrand.NewSource(seed))
	pool := 3 + rng.Intn(5)
	voters := min(pool, 3+rng.Intn(3))
	base := make(map[uint64]string, voters)
	for id := uint64(1); id <= uint64(voters); id++ {
		base[id] = simAddress(id)
	}
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: base})
	if err != nil {
		return nil, err
	}
	s := &clusterSim{
		seed:    seed,
		opts:    opts,
		rng:     rng,
		removed: make(map[uint64]bool),
		history: newSimHistory(),
	}
	for id := uint64(1); id <= uint64(pool); id++ {
		st := &simStore{testLogReader: *newTestLogReader(
			[]proto.Entry{bootstrap}, proto.State{Term: 1, Commit: 1})}
		st.membership = proto.Membership{Addresses: maps(base)}
		r := &simReplica{id: id, store: st}
		if err := s.start(r); err != nil {
			return nil, err
		}
		s.replicas = append(s.replicas, r)
	}
	return s, nil
}

func simAddress(id uint64) string { return fmt.Sprintf("a%d", id) }

// start builds a Peer from the replica's durable store, as a restart does.
func (s *clusterSim) start(r *simReplica) error {
	p, err := NewPeer(raftTestCfg(1, r.id), r.store, nil)
	if err != nil {
		return fmt.Errorf("start replica %d: %w", r.id, err)
	}
	p.r.rng = mathrand.New(mathrand.NewSource(s.seed*1_000_003 + int64(r.id)*7919 + r.restarts))
	p.r.resetElectionTimeout()
	if s.opts.withoutConfigGate {
		p.r.resolveStaleConfig = nil
	}
	r.peer = p
	r.hold = false
	r.lastApplied = 0
	r.viewStale = true
	return nil
}

// run executes the schedule and returns the first failure, or nil.
func (s *clusterSim) run() error {
	if err := s.observe(); err != nil {
		return s.fail(err)
	}
	for s.step = 1; s.step <= s.opts.steps; s.step++ {
		if err := s.doStep(s.pickStep()); err != nil {
			return s.fail(err)
		}
		if err := s.observe(); err != nil {
			return s.fail(err)
		}
	}
	return nil
}

func (s *clusterSim) fail(err error) error {
	return &simFailure{seed: s.seed, step: s.step, err: err, trace: slices.Clone(s.trace)}
}

func (s *clusterSim) note(format string, args ...any) {
	line := fmt.Sprintf("%d: ", s.step) + fmt.Sprintf(format, args...)
	if len(s.trace) == simTraceLen {
		s.trace = s.trace[1:]
	}
	s.trace = append(s.trace, line)
}

func (s *clusterSim) pickStep() string {
	total := 0
	for _, st := range simSchedule {
		total += st.weight
	}
	n := s.rng.Intn(total)
	for _, st := range simSchedule {
		if n < st.weight {
			return st.name
		}
		n -= st.weight
	}
	panic("unreachable")
}

func (s *clusterSim) live() []*simReplica {
	var out []*simReplica
	for _, r := range s.replicas {
		if r.peer != nil {
			out = append(out, r)
		}
	}
	return out
}

func (s *clusterSim) pick(rs []*simReplica) *simReplica {
	if len(rs) == 0 {
		return nil
	}
	return rs[s.rng.Intn(len(rs))]
}

// leaders returns the live replicas that believe they lead.
func (s *clusterSim) leaders() []*simReplica {
	var out []*simReplica
	for _, r := range s.live() {
		if r.peer.IsLeader() {
			out = append(out, r)
		}
	}
	return out
}

func (s *clusterSim) doStep(kind string) error {
	switch kind {
	case stepDeliver:
		s.deliver()
	case stepDrop:
		if len(s.net) > 0 {
			i := s.rng.Intn(len(s.net))
			s.note("drop %s", simMsgString(s.net[i]))
			s.net = slices.Delete(s.net, i, i+1)
		}
	case stepDuplicate:
		if len(s.net) > 0 {
			m := s.net[s.rng.Intn(len(s.net))]
			s.note("duplicate %s", simMsgString(m))
			s.net = append(s.net, m)
		}
	case stepReorder:
		if len(s.net) > 1 {
			i := 1 + s.rng.Intn(len(s.net)-1)
			m := s.net[i]
			s.note("reorder %s to the front", simMsgString(m))
			s.net = slices.Delete(s.net, i, i+1)
			s.net = slices.Insert(s.net, 0, m)
		}
	case stepTick:
		s.tick()
	case stepPersist:
		return s.persistOne()
	case stepCrash:
		if r := s.pick(s.live()); r != nil {
			s.note("crash %d", r.id)
			s.crash(r)
		}
	case stepRestart:
		return s.restart()
	case stepTear:
		return s.tear()
	case stepHold:
		if r := s.pick(s.live()); r != nil {
			r.hold = !r.hold
			s.note("hold %d = %v", r.id, r.hold)
		}
	case stepPropose:
		s.propose()
	case stepMembership:
		s.changeMembership()
	case stepTransfer:
		s.transfer()
	case stepPartition:
		s.partition()
	default:
		return fmt.Errorf("unknown step %q", kind)
	}
	return nil
}

// deliver hands the one to six oldest messages in flight to their
// destinations.
func (s *clusterSim) deliver() {
	for n := 1 + s.rng.Intn(6); n > 0 && len(s.net) > 0; n-- {
		s.deliverOne()
	}
}

// deliverOne hands the oldest message in flight to its destination. A message
// to a crashed replica, or across the cut, is lost.
func (s *clusterSim) deliverOne() {
	m := s.net[0]
	s.net = s.net[1:]
	r := s.replica(m.To)
	if r == nil || r.peer == nil || (s.side != nil && s.side[m.From] != s.side[m.To]) {
		s.note("lost %s", simMsgString(m))
		return
	}
	s.note("deliver %s", simMsgString(m))
	// A refused message (an unknown sender, a stale term) is the receiver's
	// answer, not a failure of the run.
	_ = r.peer.Handle(m)
	r.viewStale = true
	s.sendFreeOrder(r)
}

func (s *clusterSim) replica(id uint64) *simReplica {
	if id == 0 || id > uint64(len(s.replicas)) {
		return nil
	}
	return s.replicas[id-1]
}

// tick advances one logical clock tick on every live replica, each skipping
// it with a small chance so clocks drift apart. The engine drains free-order
// messages right after a tick (step.go), and so does this.
func (s *clusterSim) tick() {
	s.note("tick")
	for _, r := range s.live() {
		if s.rng.Intn(8) == 0 {
			continue
		}
		r.peer.Tick()
		r.viewStale = true
		s.sendFreeOrder(r)
	}
}

func (s *clusterSim) sendFreeOrder(r *simReplica) {
	s.send(r.peer.DrainFreeOrderMessages())
}

// send puts a batch on the network, sorted by destination (stably, so each
// destination keeps the order the raft layer produced).
func (s *clusterSim) send(msgs []proto.Message) {
	if len(msgs) == 0 {
		return
	}
	msgs = slices.Clone(msgs)
	slices.SortStableFunc(msgs, func(a, b proto.Message) int {
		switch {
		case a.To < b.To:
			return -1
		case a.To > b.To:
			return 1
		}
		return 0
	})
	s.net = append(s.net, msgs...)
}

// persistOne runs one update cycle on a live replica that has one.
func (s *clusterSim) persistOne() error {
	var ready []*simReplica
	for _, r := range s.live() {
		if r.peer.HasUpdate(r.lastApplied) {
			ready = append(ready, r)
		}
	}
	r := s.pick(ready)
	if r == nil {
		return nil
	}
	return s.cycle(r, false)
}

// cycle is the engine's step-worker cycle for one replica, in the engine's
// order: drain free-order messages, GetUpdate (withholding committed entries
// while the replica holds them, as holdEntries does during a snapshot
// recovery), persist, send the ordered messages, Commit, apply. The engine
// runs persist and apply on other workers; here they run inline, which is one
// of the interleavings the engine allows.
//
// With tear set the cycle crashes mid-persist instead: part of the batch
// reaches the store, nothing is sent and Commit never runs, so nothing the
// replica acknowledged is lost.
func (s *clusterSim) cycle(r *simReplica, tear bool) error {
	p := r.peer
	s.sendFreeOrder(r)
	u, err := p.GetUpdate(!r.hold, r.lastApplied)
	if err != nil {
		return fmt.Errorf("replica %d GetUpdate: %w", r.id, err)
	}
	if !u.Snapshot.IsEmpty() {
		return fmt.Errorf("replica %d: unexpected snapshot at %d", r.id, u.Snapshot.Index)
	}
	r.viewStale = true
	if tear {
		// The batch is written entries first, hard state last, and the tear
		// cuts it anywhere: a prefix of the entries survives, and the hard
		// state only with all of them.
		n := len(u.EntriesToSave)
		keep := s.rng.Intn(n + 2)
		if keep > n {
			keep = n
			if !u.ReadOnly {
				r.store.state = u.State
			}
		}
		if err := r.store.Append(u.EntriesToSave[:keep]); err != nil {
			return err
		}
		s.note("tear %d: %d of %d entries durable, state durable %v",
			r.id, keep, n, r.store.state == u.State)
		s.crash(r)
		return nil
	}
	s.note("persist %d: save %d, apply %d, send %d", r.id,
		len(u.EntriesToSave), len(u.CommittedEntries), len(u.Messages))
	if u.ReadOnly {
		// The engine bypasses persist and Commit for a ReadOnly update.
		s.send(u.Messages)
		return nil
	}
	r.store.state = u.State
	if err := r.store.Append(u.EntriesToSave); err != nil {
		return err
	}
	s.send(u.Messages)
	if err := p.Commit(u); err != nil {
		return fmt.Errorf("replica %d Commit: %w", r.id, err)
	}
	if n := len(u.CommittedEntries); n > 0 {
		if err := s.history.apply(r.id, u.CommittedEntries); err != nil {
			return err
		}
		r.lastApplied = u.CommittedEntries[n-1].Index
	}
	return nil
}

// crash discards everything the replica held only in memory.
func (s *clusterSim) crash(r *simReplica) {
	r.peer = nil
	r.restarts++
	r.viewStale = true
}

func (s *clusterSim) restart() error {
	var down []*simReplica
	for _, r := range s.replicas {
		if r.peer == nil {
			down = append(down, r)
		}
	}
	r := s.pick(down)
	if r == nil {
		return nil
	}
	s.note("restart %d (durable term %d commit %d last %d)", r.id,
		r.store.state.Term, r.store.state.Commit, r.store.entries[len(r.store.entries)-1].Index)
	return s.start(r)
}

// tear crashes a replica in the middle of persisting its next update.
func (s *clusterSim) tear() error {
	var ready []*simReplica
	for _, r := range s.live() {
		if r.peer.HasUpdate(r.lastApplied) {
			ready = append(ready, r)
		}
	}
	r := s.pick(ready)
	if r == nil {
		return nil
	}
	return s.cycle(r, true)
}

func (s *clusterSim) propose() {
	l := s.pick(s.leaders())
	if l == nil {
		return
	}
	s.proposed++
	cmd := fmt.Sprintf("seed%d-cmd%d", s.seed, s.proposed)
	_, err := l.peer.Propose([]proto.Entry{{Type: proto.EntryNormal, Cmd: []byte(cmd)}})
	l.viewStale = true
	s.note("propose %s at %d: %v", cmd, l.id, err)
}

// changeMembership proposes one add or one removal at a leader, keeping three
// to seven voters. A removed replica is never added back.
func (s *clusterSim) changeMembership() {
	l := s.pick(s.leaders())
	if l == nil {
		return
	}
	voters := l.peer.GetMembership().Addresses
	var add, remove []uint64
	for _, r := range s.replicas {
		_, member := voters[r.id]
		switch {
		case member:
			remove = append(remove, r.id)
		case !s.removed[r.id]:
			add = append(add, r.id)
		}
	}
	var cc proto.ConfigChange
	switch {
	case len(add) > 0 && (len(voters) <= 3 || s.rng.Intn(3) > 0):
		id := add[s.rng.Intn(len(add))]
		cc = proto.ConfigChange{Type: proto.AddNode, ReplicaID: id, Address: simAddress(id)}
	case len(voters) > 3:
		id := remove[s.rng.Intn(len(remove))]
		cc = proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: id}
	default:
		return
	}
	err := l.peer.ProposeConfigChange(cc)
	if err == nil && cc.Type == proto.RemoveNode {
		s.removed[cc.ReplicaID] = true
	}
	l.viewStale = true
	s.note("config change %v %d at %d: %v", cc.Type, cc.ReplicaID, l.id, err)
}

func (s *clusterSim) transfer() {
	l := s.pick(s.leaders())
	if l == nil {
		return
	}
	var targets []uint64
	for id := range l.peer.GetMembership().Addresses {
		if id != l.id {
			targets = append(targets, id)
		}
	}
	if len(targets) == 0 {
		return
	}
	slices.Sort(targets)
	target := targets[s.rng.Intn(len(targets))]
	err := l.peer.RequestLeaderTransfer(target)
	l.viewStale = true
	s.note("transfer %d -> %d: %v", l.id, target, err)
}

// partition cuts the network in two, or heals the cut.
func (s *clusterSim) partition() {
	if s.side != nil {
		s.side = nil
		s.note("heal")
		return
	}
	s.side = make(map[uint64]bool)
	var a []uint64
	for _, r := range s.replicas {
		if s.rng.Intn(2) == 0 {
			s.side[r.id] = true
			a = append(a, r.id)
		}
	}
	s.note("cut %v | rest", a)
}

// observe refreshes the views of the replicas the step touched and checks the
// invariants over all of them.
func (s *clusterSim) observe() error {
	views := make([]simReplicaView, 0, len(s.replicas))
	for _, r := range s.replicas {
		if r.peer == nil {
			continue
		}
		if r.viewStale {
			v, err := viewOf(r)
			if err != nil {
				return err
			}
			r.view = v
			r.viewStale = false
		}
		views = append(views, r.view)
	}
	return s.history.observe(views)
}

func viewOf(r *simReplica) (simReplicaView, error) {
	p := r.peer
	l := p.r.log
	v := simReplicaView{
		ID:         r.id,
		Term:       p.r.term,
		Leader:     p.r.state == leader,
		FirstIndex: l.firstIndex(),
		Committed:  l.committed,
	}
	last := l.lastIndex()
	if last < v.FirstIndex {
		return v, nil
	}
	entries, err := l.entries(v.FirstIndex, last+1, 0)
	if err != nil {
		return v, fmt.Errorf("replica %d: read log [%d, %d]: %w", r.id, v.FirstIndex, last, err)
	}
	if uint64(len(entries)) != last-v.FirstIndex+1 {
		return v, fmt.Errorf("replica %d: read %d entries of [%d, %d]",
			r.id, len(entries), v.FirstIndex, last)
	}
	v.Log = make([]simEntry, len(entries))
	for i := range entries {
		v.Log[i] = simEntryOf(entries[i])
	}
	return v, nil
}

func simMsgString(m proto.Message) string {
	return fmt.Sprintf("%v %d->%d term %d idx %d/%d commit %d n=%d reject=%v",
		m.Type, m.From, m.To, m.Term, m.LogIndex, m.LogTerm, m.Commit, len(m.Entries), m.Reject)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const (
	simRandomSeeds = 16
	simSteps       = 4000
)

// simKnownSeeds are seeds kept as regression cases; with the gate in place
// every one must run clean. Each reproduces #1459: it breaks an invariant both
// with the stale configuration gate removed and with the gate as it was before
// #1459 (raised only at construction). The first five break election safety
// (two leaders in one term); the rest lose a committed entry from a later
// leader.
var simKnownSeeds = []int64{1348, 1376, 2817, 3020, 3575, 363, 1021}

// simTwoLeaderSeeds are the known seeds that break election safety with the
// stale configuration gate removed.
var simTwoLeaderSeeds = simKnownSeeds[:5]

func runSim(t *testing.T, seed int64, opts simOptions) error {
	t.Helper()
	s, err := newClusterSim(seed, opts)
	if err != nil {
		t.Fatalf("seed=%d: %v", seed, err)
	}
	err = s.run()
	t.Logf("seed=%d replicas=%d steps=%d committed=%d applied=%d terms=%d",
		seed, len(s.replicas), opts.steps, s.history.maxCommitted,
		len(s.history.applied), len(s.history.leaders))
	return err
}

func TestClusterSim_RandomSchedules(t *testing.T) {
	quietLogs(t)
	for seed := int64(1); seed <= simRandomSeeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			if err := runSim(t, seed, simOptions{steps: simSteps}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestClusterSim_KnownSeeds(t *testing.T) {
	quietLogs(t)
	for _, seed := range simKnownSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			if err := runSim(t, seed, simOptions{steps: simSteps}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestClusterSim_FindsTwoLeadersWithoutTheConfigGate removes the stale
// configuration gate from every Peer and requires the two-leader seeds to break
// election safety: a harness that cannot see the defect the gate prevents
// proves nothing about the gate.
func TestClusterSim_FindsTwoLeadersWithoutTheConfigGate(t *testing.T) {
	quietLogs(t)
	for _, seed := range simTwoLeaderSeeds {
		err := runSim(t, seed, simOptions{steps: simSteps, withoutConfigGate: true})
		var v *simViolation
		if !errors.As(err, &v) || v.Invariant != invElectionSafety {
			t.Fatalf("seed=%d without the config gate: want an %q violation, got %v",
				seed, invElectionSafety, err)
		}
		t.Logf("seed=%d without the config gate: %v", seed, v)
	}
}
