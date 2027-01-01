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
	"flag"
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
// safety, log matching, durable committed entries and state machine safety;
// a replica that becomes leader is recorded the moment it does, and each
// store is checked against the highest commit index it ever persisted.
//
// The step adversarial fuzzer drives a bare raft, which has no Peer and so
// applies no membership; this simulation exists to reach the membership paths
// (config-in-log folding, the stale configuration gate) it cannot.
//
// Replay: every run is a pure function of its seed and its gate mode. A
// failure names the seed, the mode, the step, the invariant and the command
// that replays it (TestClusterSim_Replay with -sim.seed and -sim.mode); a seed
// it finds belongs in simKnownSeeds.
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
	logConfig   simConfig // the fold of the whole log, refreshed with view
	// durableCommit is the highest commit index the store has ever persisted,
	// across crashes and restarts. Every entry through it is committed, and
	// the store must keep holding it whatever recovery makes of it.
	durableCommit uint64
	storeStale    bool // the store changed since observe last checked it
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

// simMode names the stale configuration gate a run's Peers carry. The modes
// other than simGated are test-only hooks on the simulation's Peers, never a
// production flag; they exist so the negative controls can show the
// invariants see what the gate prevents.
type simMode string

const (
	// simGated runs the production gate (resolveStaleStartupConfig).
	simGated simMode = "gated"
	// simPreFix runs the gate as it was before the campaign-config-current
	// fix (#1473): the startup watermark NewPeer arms is resolved, but never
	// raised to what the log later proves committed.
	simPreFix simMode = "prefix"
	// simNoGate removes the gate altogether, the startup half included.
	simNoGate simMode = "nogate"
)

// simModes are the modes a replay accepts.
var simModes = []simMode{simGated, simPreFix, simNoGate}

// simOptions are the knobs a test sets on one run.
type simOptions struct {
	steps int
	mode  simMode // "" is simGated
}

// simFailure is a run that broke an invariant, or whose Peer failed.
type simFailure struct {
	seed  int64
	mode  simMode
	step  int
	err   error
	trace []string
}

func (f *simFailure) Error() string {
	return fmt.Sprintf("seed=%d mode=%s step=%d: %v\nreplay: %s\nlast steps:\n  %s",
		f.seed, f.mode, f.step, f.err, simReplayCommand(f.seed, f.mode),
		strings.Join(f.trace, "\n  "))
}

// simReplayCommand is the command that replays one seed in one mode.
func simReplayCommand(seed int64, mode simMode) string {
	return fmt.Sprintf("go test ./pkg/internal/raft -run 'TestClusterSim_Replay$' -sim.seed=%d -sim.mode=%s",
		seed, mode)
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
	// gate counts what the stale configuration gate saw.
	gate simGateStats
}

// simGateStats counts the campaigns the stale configuration gate was asked
// about. stale counts those where the log proved a config change committed
// above both the fold and the watermark NewPeer armed: the condition the
// campaign-config-current fix (#1473) raises the watermark for, and the one a
// gate from before it would wave through.
type simGateStats struct {
	consulted int
	stale     int
	refused   int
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
		r := &simReplica{id: id, store: st, durableCommit: st.state.Commit}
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
	// armed is the commit index this start recovered: the watermark the
	// startup gate resolved before the campaign-config-current fix.
	armed := p.r.log.committed
	switch s.opts.mode {
	case "", simGated:
		s.opts.mode = simGated
	case simPreFix:
		p.r.resolveStaleConfig = preFixResolver(p, armed)
	case simNoGate:
		p.r.resolveStaleConfig = nil
	default:
		return fmt.Errorf("unknown simulation mode %q", s.opts.mode)
	}
	if resolve := p.r.resolveStaleConfig; resolve != nil {
		p.r.resolveStaleConfig = s.watchGate(p, armed, resolve)
	}
	r.peer = p
	r.hold = false
	r.lastApplied = 0
	r.viewStale = true
	return nil
}

// preFixResolver is resolveStaleStartupConfig as it was before the
// campaign-config-current fix (#1473): it folds up to the commit index this
// start recovered (armed) and never further, and it never consults what the
// log proves committed above the commit index, so no campaign view is built.
// The negative control runs it so its failure isolates that fix, with the
// older startup gate intact.
func preFixResolver(p *Peer, armed uint64) func() bool {
	return func() bool {
		if p.configFoldedThrough >= armed {
			return true
		}
		complete, err := p.advanceConfigFold(armed, nil)
		return err == nil && complete
	}
}

// watchGate wraps a Peer's stale configuration gate to count, in s.gate, the
// campaigns it was asked about, those that met the condition the
// campaign-config-current fix covers, and those it refused.
func (s *clusterSim) watchGate(p *Peer, armed uint64, resolve func() bool) func() bool {
	return func() bool {
		s.gate.consulted++
		provenIndex, _ := p.provenCommittedConfigIndex()
		proven := max(p.r.log.committed, provenIndex)
		// The condition the fix covers: the log proves committed more than
		// the fold holds and more than the recovered commit index the older
		// gate resolved.
		if proven > max(p.configFoldedThrough, armed) {
			s.gate.stale++
		}
		ok := resolve()
		if !ok {
			s.gate.refused++
		}
		return ok
	}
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
	return &simFailure{seed: s.seed, mode: s.opts.mode, step: s.step, err: err, trace: slices.Clone(s.trace)}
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
		return s.deliver()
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
		return s.tick()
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
func (s *clusterSim) deliver() error {
	for n := 1 + s.rng.Intn(6); n > 0 && len(s.net) > 0; n-- {
		if err := s.deliverOne(); err != nil {
			return err
		}
	}
	return nil
}

// deliverOne hands the oldest message in flight to its destination. A message
// to a crashed replica, or across the cut, is lost. A replica the message
// makes leader is recorded at once: a later message of the same step can
// depose it before observe looks.
func (s *clusterSim) deliverOne() error {
	m := s.net[0]
	s.net = s.net[1:]
	r := s.replica(m.To)
	if r == nil || r.peer == nil || (s.side != nil && s.side[m.From] != s.side[m.To]) {
		s.note("lost %s", simMsgString(m))
		return nil
	}
	s.note("deliver %s", simMsgString(m))
	// A refused message (an unknown sender, a stale term) is the receiver's
	// answer, not a failure of the run.
	_ = r.peer.Handle(m)
	r.viewStale = true
	s.sendFreeOrder(r)
	return s.recordLeader(r)
}

// recordLeader records a live replica that leads into the election history,
// which fails on a second leader of the same term.
func (s *clusterSim) recordLeader(r *simReplica) error {
	if r.peer == nil || !r.peer.IsLeader() {
		return nil
	}
	return s.history.recordLeader(r.id, r.peer.r.term)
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
func (s *clusterSim) tick() error {
	s.note("tick")
	for _, r := range s.live() {
		if s.rng.Intn(8) == 0 {
			continue
		}
		r.peer.Tick()
		r.viewStale = true
		s.sendFreeOrder(r)
		if err := s.recordLeader(r); err != nil {
			return err
		}
	}
	return nil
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
		s.stored(r)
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
	s.stored(r)
	s.send(u.Messages)
	if err := p.Commit(u); err != nil {
		return fmt.Errorf("replica %d Commit: %w", r.id, err)
	}
	if n := len(u.CommittedEntries); n > 0 {
		if err := s.history.apply(r.id, r.lastApplied, u.CommittedEntries); err != nil {
			return err
		}
		r.lastApplied = u.CommittedEntries[n-1].Index
	}
	return nil
}

// stored notes that a replica's store changed: its durable commit index may
// have risen, and observe checks the store again.
func (s *clusterSim) stored(r *simReplica) {
	r.durableCommit = max(r.durableCommit, r.store.state.Commit)
	r.storeStale = true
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
		// The store is checked up or down: a committed entry it loses while
		// the replica is down must not hide behind a lower recovered commit
		// index after the restart.
		if r.storeStale {
			if err := s.history.checkDurable(durableViewOf(r)); err != nil {
				return err
			}
			r.storeStale = false
		}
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
		if err := r.logConfig.check(r); err != nil {
			return err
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
	r.logConfig, err = simConfigOf(r.store.membership.Addresses, entries)
	if err != nil {
		return v, fmt.Errorf("replica %d: %w", r.id, err)
	}
	return v, nil
}

// simConfig is the configuration a whole log defines: the voters, the
// observers, the removed IDs and the index of the last change in force.
type simConfig struct {
	voters    map[uint64]string
	observers map[uint64]string
	removed   map[uint64]bool
	last      uint64
}

// simConfigOf folds a log that starts at index 1 over base. It is written
// apart from the code under test and knows the changes the simulation makes.
func simConfigOf(base map[uint64]string, entries []proto.Entry) (simConfig, error) {
	c := simConfig{voters: maps(base), observers: map[uint64]string{}, removed: map[uint64]bool{}}
	for i := range entries {
		e := &entries[i]
		switch e.Type {
		case proto.EntryInitialMembership:
			var m proto.Membership
			if _, err := m.UnmarshalFrom(e.Cmd); err != nil {
				return c, fmt.Errorf("founding entry %d: %w", e.Index, err)
			}
			c = simConfig{
				voters:    maps(m.Addresses),
				observers: maps(m.Observers),
				removed:   map[uint64]bool{},
				last:      m.ConfigChangeID,
			}
		case proto.EntryConfigChange:
			var cc proto.ConfigChange
			if _, err := cc.UnmarshalFrom(e.Cmd); err != nil {
				return c, fmt.Errorf("config entry %d: %w", e.Index, err)
			}
			_, voter := c.voters[cc.ReplicaID]
			_, observer := c.observers[cc.ReplicaID]
			switch {
			case cc.Type == proto.AddNode && !c.removed[cc.ReplicaID]:
				delete(c.observers, cc.ReplicaID)
				c.voters[cc.ReplicaID] = cc.Address
				c.last = e.Index
			case cc.Type == proto.AddNonVoting && !c.removed[cc.ReplicaID]:
				delete(c.voters, cc.ReplicaID)
				c.observers[cc.ReplicaID] = cc.Address
				c.last = e.Index
			case cc.Type == proto.RemoveNode && (observer || voter && len(c.voters) > 1):
				delete(c.voters, cc.ReplicaID)
				delete(c.observers, cc.ReplicaID)
				c.removed[cc.ReplicaID] = true
				c.last = e.Index
			case cc.Type != proto.AddNode && cc.Type != proto.AddNonVoting && cc.Type != proto.RemoveNode:
				return c, fmt.Errorf("config entry %d: unexpected change type %d", e.Index, cc.Type)
			}
		}
	}
	return c, nil
}

// check compares the latest configuration a replica keeps with the fold of
// its whole log.
func (c simConfig) check(r *simReplica) error {
	m, err := r.peer.latest.current()
	if err != nil {
		return fmt.Errorf("replica %d: latest configuration: %w", r.id, err)
	}
	same := len(m.addresses) == len(c.voters) && len(m.observers) == len(c.observers) &&
		len(m.removed) == len(c.removed) &&
		m.configChangeID == c.last
	for id, addr := range c.voters {
		same = same && m.addresses[id] == addr
	}
	for id, addr := range c.observers {
		same = same && m.observers[id] == addr
	}
	for id := range c.removed {
		same = same && m.removed[id]
	}
	if !same {
		return fmt.Errorf("replica %d: latest configuration %v (observers %v, removed %v, change %d), "+
			"but its log folds to %v (observers %v, removed %v, change %d)",
			r.id, m.addresses, m.observers, m.removed, m.configChangeID,
			c.voters, c.observers, c.removed, c.last)
	}
	return nil
}

// durableViewOf is a replica's durable store as a view: the log it holds and
// the highest commit index it ever persisted.
func durableViewOf(r *simReplica) simReplicaView {
	v := simReplicaView{ID: r.id, Committed: r.durableCommit}
	if len(r.store.entries) == 0 {
		return v
	}
	v.FirstIndex = r.store.entries[0].Index
	v.Log = make([]simEntry, len(r.store.entries))
	for i := range r.store.entries {
		v.Log[i] = simEntryOf(r.store.entries[i])
	}
	return v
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
// every one must run clean, commit a membership change and reach the
// condition the campaign-config-current fix (#1473) covers. Each reproduces
// #1459: it breaks an invariant both with the stale configuration gate removed
// and with the gate as it was before the fix (TestClusterSim_KnownSeeds*
// below). The first five break election safety with the gate removed.
//
// They come from a scan of the seeds from 1 upward for those that break the
// same invariant in both modes. A change of the schedule, in the simulation or
// in what a Peer accepts, asks for a new choice.
var simKnownSeeds = []int64{1376, 4405, 5160, 6990, 8121, 1021, 98, 962, 384, 447, 1265}

// simTwoLeaderSeeds are the known seeds that break election safety with the
// stale configuration gate removed.
var simTwoLeaderSeeds = simKnownSeeds[:5]

// simFormerSeeds are earlier known seeds that no longer break an invariant
// without the gate; they still run with the gate in place.
var simFormerSeeds = []int64{1348, 2817, 3020, 3575, 363, 149, 519}

// Flags of TestClusterSim_Replay, the one entry point that replays any seed in
// any mode (simReplayCommand prints it on every failure).
var (
	simSeedFlag  = flag.Int64("sim.seed", 0, "TestClusterSim_Replay: the seed to replay (0 skips the test)")
	simModeFlag  = flag.String("sim.mode", string(simGated), "TestClusterSim_Replay: gated, prefix or nogate")
	simStepsFlag = flag.Int("sim.steps", simSteps, "TestClusterSim_Replay: the number of steps")
)

func runSim(t *testing.T, seed int64, opts simOptions) (*clusterSim, error) {
	t.Helper()
	s, err := newClusterSim(seed, opts)
	if err != nil {
		t.Fatalf("seed=%d: %v", seed, err)
	}
	err = s.run()
	t.Logf("seed=%d mode=%s replicas=%d steps=%d committed=%d config changes=%d applied=%d terms=%d "+
		"gate consulted=%d stale=%d refused=%d",
		seed, s.opts.mode, len(s.replicas), opts.steps, s.history.maxCommitted,
		s.committedConfigChanges(), len(s.history.applied), len(s.history.leaders),
		s.gate.consulted, s.gate.stale, s.gate.refused)
	return s, err
}

// committedConfigChanges counts the config changes committed after the
// bootstrap entry.
func (s *clusterSim) committedConfigChanges() int {
	n := 0
	for idx, e := range s.history.committed {
		if idx > 1 && e.Type&proto.EntryTypeMask == proto.EntryConfigChange {
			n++
		}
	}
	return n
}

// requireSimFailure requires a run to break an invariant, not to fail on a
// Peer error, and returns the invariant.
func requireSimFailure(t *testing.T, seed int64, mode simMode, err error) *simViolation {
	t.Helper()
	var v *simViolation
	if !errors.As(err, &v) {
		t.Fatalf("seed=%d mode=%s: want an invariant violation, got %v", seed, mode, err)
	}
	return v
}

func TestClusterSim_RandomSchedules(t *testing.T) {
	quietLogs(t)
	for seed := int64(1); seed <= simRandomSeeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			s, err := runSim(t, seed, simOptions{steps: simSteps})
			if err != nil {
				t.Fatal(err)
			}
			// A schedule that commits or applies nothing checks no safety
			// property over replicated entries; it must not pass silently.
			if s.history.maxCommitted < 2 || len(s.history.applied) < 2 {
				t.Fatalf("seed=%d: no progress: committed through %d, applied %d entries",
					seed, s.history.maxCommitted, len(s.history.applied))
			}
		})
	}
}

// TestClusterSim_KnownSeeds runs the regression seeds, the former ones too,
// with the gate in place.
// Running clean is not enough: a gate that refused every campaign would leave
// the cluster on its bootstrap configuration and break nothing. Each seed must
// commit entries and a membership change, and its gate must meet the
// condition the campaign-config-current fix covers, a campaign whose log
// proves a config change committed above the watermark NewPeer armed.
func TestClusterSim_KnownSeeds(t *testing.T) {
	quietLogs(t)
	for _, seed := range slices.Concat(simKnownSeeds, simFormerSeeds) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			s, err := runSim(t, seed, simOptions{steps: simSteps})
			if err != nil {
				t.Fatal(err)
			}
			if s.history.maxCommitted < 2 || len(s.history.applied) < 2 {
				t.Fatalf("seed=%d: no progress: committed through %d, applied %d entries",
					seed, s.history.maxCommitted, len(s.history.applied))
			}
			if s.committedConfigChanges() == 0 {
				t.Fatalf("seed=%d: no membership change committed", seed)
			}
			if s.gate.stale == 0 {
				t.Fatalf("seed=%d: no campaign met the stale configuration condition "+
					"(gate consulted %d times): the seed no longer covers #1459", seed, s.gate.consulted)
			}
		})
	}
}

// TestClusterSim_KnownSeedsFailWithoutTheCampaignConfigFix is the negative
// control the consensus-fault-evidence acceptance names: it undoes only the
// campaign-config-current fix (#1473), keeping the startup gate that predates
// it (preFixResolver), and requires every known seed to break an invariant:
// the two-leader seeds election safety, the others a committed entry that a
// later leader lacks.
// Each seed is a subtest, so one replays alone with
// -run 'TestClusterSim_KnownSeedsFailWithoutTheCampaignConfigFix/seed=N$'.
func TestClusterSim_KnownSeedsFailWithoutTheCampaignConfigFix(t *testing.T) {
	quietLogs(t)
	for _, seed := range simKnownSeeds {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			_, err := runSim(t, seed, simOptions{steps: simSteps, mode: simPreFix})
			v := requireSimFailure(t, seed, simPreFix, err)
			want := invCommittedDurable
			if slices.Contains(simTwoLeaderSeeds, seed) {
				want = invElectionSafety
			}
			if v.Invariant != want {
				t.Fatalf("seed=%d without the campaign-config-current fix: want an %q violation, got %v",
					seed, want, v)
			}
			var f *simFailure
			errors.As(err, &f)
			t.Logf("seed=%d step=%d without the campaign-config-current fix: %v", seed, f.step, v)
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
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			_, err := runSim(t, seed, simOptions{steps: simSteps, mode: simNoGate})
			v := requireSimFailure(t, seed, simNoGate, err)
			if v.Invariant != invElectionSafety {
				t.Fatalf("seed=%d without the config gate: want an %q violation, got %v",
					seed, invElectionSafety, v)
			}
			t.Logf("seed=%d without the config gate: %v", seed, v)
		})
	}
}

// TestClusterSim_Replay replays one seed in one mode:
//
//	go test ./pkg/internal/raft -run 'TestClusterSim_Replay$' -sim.seed=N -sim.mode=gated|prefix|nogate
//
// It fails on any failure of the run, whatever the mode, and prints the run's
// trace; without -sim.seed it skips.
func TestClusterSim_Replay(t *testing.T) {
	if *simSeedFlag == 0 {
		t.Skip("no -sim.seed given")
	}
	mode := simMode(*simModeFlag)
	if !slices.Contains(simModes, mode) {
		t.Fatalf("-sim.mode=%s: want one of %v", mode, simModes)
	}
	quietLogs(t)
	if _, err := runSim(t, *simSeedFlag, simOptions{steps: *simStepsFlag, mode: mode}); err != nil {
		t.Fatal(err)
	}
}

func TestClusterSim_FailureNamesItsReplayCommand(t *testing.T) {
	f := &simFailure{seed: 1348, mode: simPreFix, step: 7, err: errors.New("boom")}
	want := "-run 'TestClusterSim_Replay$' -sim.seed=1348 -sim.mode=prefix"
	if !strings.Contains(f.Error(), want) {
		t.Fatalf("failure %q does not name its replay command %q", f.Error(), want)
	}
}

// TestClusterSim_RecordsALeaderTheSameStepDeposes delivers, in one batch, the
// votes that make replica 1 leader of a term another replica already led and
// a later-term heartbeat that deposes it at once. Only a check at each
// delivered message sees the second leader: by the end of the batch replica 1
// is a follower again.
func TestClusterSim_RecordsALeaderTheSameStepDeposes(t *testing.T) {
	quietLogs(t)
	s, err := newClusterSim(1, simOptions{steps: simSteps})
	if err != nil {
		t.Fatal(err)
	}
	r1 := s.replicas[0]
	r1.peer.r.becomeCandidate()
	term := r1.peer.r.term
	r1.peer.r.drainMessages()
	s.history.leaders[term] = 2 // replica 2 led this term earlier in the run
	var others []uint64
	for id := range r1.peer.GetMembership().Addresses {
		if id != 1 {
			others = append(others, id)
		}
	}
	slices.Sort(others)
	for _, id := range others {
		s.net = append(s.net, proto.Message{Type: proto.RequestVoteResp, ShardID: 1,
			From: id, To: 1, Term: term})
	}
	s.net = append(s.net, proto.Message{Type: proto.Heartbeat, ShardID: 1,
		From: others[1], To: 1, Term: term + 1})

	var first error
	for len(s.net) > 0 {
		if err := s.deliverOne(); err != nil && first == nil {
			first = err
		}
	}
	if r1.peer.IsLeader() || r1.peer.r.term != term+1 {
		t.Fatalf("fixture: replica 1 must end the batch a follower at term %d, is leader=%v at term %d",
			term+1, r1.peer.IsLeader(), r1.peer.r.term)
	}
	requireViolation(t, first, invElectionSafety)
}

// TestClusterSim_FindsACommittedEntryDroppedAcrossARestart drops the tail of
// a crashed follower's durable committed prefix, state record included, and
// restarts it. Recovery then starts from the lower commit index, so the
// restarted follower's live view looks consistent; only the durable record
// the simulation keeps across the crash shows the loss.
func TestClusterSim_FindsACommittedEntryDroppedAcrossARestart(t *testing.T) {
	quietLogs(t)
	s, err := newClusterSim(1, simOptions{steps: simSteps})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.observe(); err != nil {
		t.Fatal(err)
	}
	var f *simReplica
	for s.step = 1; f == nil; s.step++ {
		if s.step > simSteps {
			t.Fatal("fixture: no follower persisted a commit index above 2")
		}
		if err := s.doStep(s.pickStep()); err != nil {
			t.Fatal(s.fail(err))
		}
		if err := s.observe(); err != nil {
			t.Fatal(s.fail(err))
		}
		for _, r := range s.live() {
			if !r.peer.IsLeader() && r.durableCommit > 2 &&
				uint64(len(r.store.entries)) >= r.durableCommit {
				f = r
				break
			}
		}
	}
	lost := f.durableCommit
	s.crash(f)
	f.store.entries = slices.Clone(f.store.entries[:lost-1])
	f.store.state.Commit = lost - 1
	f.storeStale = true
	if err := s.start(f); err != nil {
		t.Fatal(err)
	}
	v, err := viewOf(f)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.history.checkCommitted([]simReplicaView{v}); err != nil {
		t.Fatalf("fixture: the restarted follower's live view already shows the loss: %v", err)
	}
	requireViolation(t, s.observe(), invCommittedDurable)
}
