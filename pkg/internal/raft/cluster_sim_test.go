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
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// ---------------------------------------------------------------------------
// Simulated cluster (SPEC row consensus-fault-evidence)
// ---------------------------------------------------------------------------
//
// One goroutine runs three to seven real Peers, each with a log, a disk and a
// membership, over an in-memory network. One seed decides every step, so a
// failing seed replays exactly. The checks are in
// cluster_sim_invariants_test.go.
//
// Each replica is driven in the engine's order: extract an update, send its
// free-order messages, persist it, send its ordered messages, Peer.Commit,
// apply. Messages and ticks reach a replica between the extraction and the
// persist, as they do while the engine's commitPending is set. The simulation
// differs from the engine in these ways:
//
//   - There is no piggyback update: entries that commit while an update is in
//     flight wait for the next one.
//   - An installed snapshot reaches the disk in the step that installs it. The
//     engine writes it just before, so a crash between the two is not covered.
//   - A crash keeps any prefix of the batch in flight, always with its term
//     and vote. The commit index can fall back, never below the snapshot.
//     Entries that were persisted are never lost: that is the row lost-log-replica.
//   - A replica can withhold committed entries without a snapshot install, so
//     that the window of a slow recovery is common and not rare.
//   - Messages from removed replicas are delivered. The host refuses them.

const (
	simTick          = 10 * time.Millisecond
	simMaxVoters     = 7
	simMaxReplicas   = 14
	simMaxInflight   = 400
	simSeedEnv       = "QUICRAFT_CLUSTERSIM_SEED"
	simDurationEnv   = "QUICRAFT_CLUSTERSIM_DURATION"
	simStepsPerSeed  = 6000
	simSeedsPerRun   = 60
	simDetectorSeeds = 3000
)

// simDisk is the log reader of a running replica, and also what survives its
// crash. Unlike testLogReader it replaces a conflicting tail on Append and
// reports an empty range after a snapshot as the production LogReader does.
type simDisk struct {
	testLogReader
}

func (d *simDisk) lastIndex() uint64 {
	return d.markerIndex + uint64(len(d.entries))
}

func (d *simDisk) IndexRange() (uint64, uint64) {
	if d.markerIndex == 0 && len(d.entries) == 0 {
		return 0, 0
	}
	return d.markerIndex + 1, d.lastIndex()
}

func (d *simDisk) Append(entries []proto.Entry) error {
	for len(entries) > 0 && entries[0].Index <= d.markerIndex {
		entries = entries[1:]
	}
	if len(entries) == 0 {
		return nil
	}
	if entries[0].Index > d.lastIndex()+1 {
		return fmt.Errorf("log gap: append at %d over a log that ends at %d",
			entries[0].Index, d.lastIndex())
	}
	// A new array: slices handed out by GetRange must not change.
	kept := d.entries[:entries[0].Index-d.markerIndex-1]
	d.entries = slices.Concat(kept, entries)
	return nil
}

// install records a snapshot, keeping the entries above it only when the log
// holds the snapshot's last entry.
func (d *simDisk) install(ss proto.Snapshot) error {
	if ss.Index <= d.snapshot.Index {
		return nil
	}
	if term, err := d.Term(ss.Index); err != nil || term != ss.Term {
		d.entries = nil
	}
	return d.ApplySnapshot(ss)
}

func (d *simDisk) clone() *simDisk {
	c := *d
	c.entries = slices.Clone(d.entries)
	return &c
}

type simNode struct {
	id      uint64
	joining bool
	disk    *simDisk

	// Everything below is lost in a crash. peer is nil while crashed.
	peer        *Peer
	reader      *simDisk
	pending     *proto.Update
	ordered     []proto.Message
	queue       []proto.Entry
	lastApplied uint64
	stateHash   uint64
	holdUntil   int
	adopt       uint64

	observed simObserved
}

// simOptions selects the guard a detector test switches off.
type simOptions struct {
	steps int
	// staleConfigGate restores the campaign gate as it was before #1459: it
	// knows only the entries committed at start.
	staleConfigGate bool
}

// simCoverage counts what a run did, so that a schedule that exercises
// nothing cannot pass.
type simCoverage struct {
	elections, commits, configChanges, transfers int
	snapshotsTaken, snapshotsInstalled           int
	drops, duplicates, reorders, partitions      int
	crashes, tornBatches, withheld               int
}

func (c *simCoverage) add(o simCoverage) {
	c.elections += o.elections
	c.commits += o.commits
	c.configChanges += o.configChanges
	c.transfers += o.transfers
	c.snapshotsTaken += o.snapshotsTaken
	c.snapshotsInstalled += o.snapshotsInstalled
	c.drops += o.drops
	c.duplicates += o.duplicates
	c.reorders += o.reorders
	c.partitions += o.partitions
	c.crashes += o.crashes
	c.tornBatches += o.tornBatches
	c.withheld += o.withheld
}

type clusterSim struct {
	rng     *mathrand.Rand
	opts    simOptions
	step    int
	now     time.Time
	base    map[uint64]string
	nodes   map[uint64]*simNode
	ids     []uint64 // ascending, so that no choice depends on map order
	net     []proto.Message
	blocked map[[2]uint64]bool
	nextID  uint64
	payload uint64

	inv   *simInvariants
	cov   simCoverage
	trace uint64
}

// simResult is the outcome of one seed. violation is nil on a clean run.
type simResult struct {
	violation error
	coverage  simCoverage
	trace     uint64
	steps     int
}

func newClusterSim(seed int64, opts simOptions) *clusterSim {
	return &clusterSim{
		rng:     mathrand.New(mathrand.NewSource(seed)),
		opts:    opts,
		now:     time.Unix(1_000_000, 0),
		base:    map[uint64]string{},
		nodes:   map[uint64]*simNode{},
		blocked: map[[2]uint64]bool{},
		inv:     newSimInvariants(),
	}
}

// runClusterSim runs one seed to its end or to its first violation. A panic in
// the code under test is a violation like any other.
func runClusterSim(seed int64, opts simOptions) (res simResult) {
	c := newClusterSim(seed, opts)
	defer func() {
		res.coverage, res.trace, res.steps = c.cov, c.trace, c.step
		if r := recover(); r != nil {
			var v *simViolation
			if err, ok := r.(error); ok && errors.As(err, &v) {
				res.violation = fmt.Errorf("step %d: %w", c.step, v)
				return
			}
			res.violation = fmt.Errorf("step %d: panic: %v\n%s", c.step, r, debug.Stack())
		}
	}()

	initial := uint64(3)
	if c.rng.Intn(4) == 0 {
		initial = 5
	}
	for id := uint64(1); id <= initial; id++ {
		c.base[id] = fmt.Sprintf("a%d", id)
	}
	c.nextID = initial + 1
	bootstrap, err := BuildInitialMembershipEntry(proto.Membership{Addresses: c.base})
	if err != nil {
		panic(err)
	}
	for id := uint64(1); id <= initial; id++ {
		n := c.addNode(id, false)
		n.disk.entries = []proto.Entry{bootstrap}
		n.disk.state = proto.State{Term: 1, Commit: 1}
		c.start(n)
	}
	for c.step = 1; c.step <= opts.steps; c.step++ {
		c.advanceSchedule()
	}
	return res
}

func (c *clusterSim) addNode(id uint64, joining bool) *simNode {
	n := &simNode{id: id, joining: joining, disk: &simDisk{}}
	c.nodes[id] = n
	c.ids = append(c.ids, id)
	return n
}

// start builds the replica from its disk, as the host does: the membership is
// that of the snapshot or of the bootstrap entry, and later changes are folded
// only as their entries are applied again.
func (c *clusterSim) start(n *simNode) {
	n.reader = n.disk.clone()
	n.reader.membership = proto.Membership{}
	n.stateHash = 0
	if ss := n.reader.snapshot; ss.Index > 0 {
		n.reader.membership = ss.Membership
		n.stateHash = c.inv.stateAt(ss.Index)
	} else if e := n.reader.entries; len(e) > 0 && e[0].Type == proto.EntryInitialMembership {
		n.reader.membership = proto.Membership{Addresses: maps(c.base)}
	}

	cfg := testConfigWithID(1, n.id)
	p, err := NewPeer(cfg, n.reader, nil)
	if err != nil {
		c.fail("replica %d does not start: %v", n.id, err)
	}
	// The election jitter and the clock are the only inputs that do not come
	// from the schedule.
	p.r.rng = mathrand.New(mathrand.NewSource(c.rng.Int63()))
	p.r.randomizedElectionTimeout = p.r.electionTimeout + p.r.rng.Intn(p.r.electionTimeout)
	p.r.now = func() time.Time { return c.now }
	p.r.voteHoldStart = c.now
	p.SetTickInterval(simTick)
	if n.joining {
		p.MarkJoining()
	}
	if c.opts.staleConfigGate {
		p.r.resolveStaleConfig = func() bool {
			return p.staleConfigThrough == 0 || p.resolveStaleStartupConfig()
		}
	}

	n.peer = p
	n.pending, n.ordered, n.queue = nil, nil, nil
	n.lastApplied = n.reader.snapshot.Index
	n.holdUntil, n.adopt = 0, 0
	n.observed = simObserved{commit: n.lastApplied}
	c.check(n)
}

// pick returns a random replica that satisfies want, or nil.
func (c *clusterSim) pick(want func(*simNode) bool) *simNode {
	var ids []uint64
	for _, id := range c.ids {
		if want(c.nodes[id]) {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	return c.nodes[ids[c.rng.Intn(len(ids))]]
}

func simRunning(n *simNode) bool { return n.peer != nil }
func simCrashed(n *simNode) bool { return n.peer == nil }
func simLeading(n *simNode) bool { return n.peer != nil && n.peer.r.state == leader }

// advanceSchedule runs one step.
func (c *clusterSim) advanceSchedule() {
	for _, id := range c.ids {
		c.finishHold(c.nodes[id])
	}
	switch k := c.rng.Intn(10_000); {
	case k < 4900:
		c.deliverOne()
	case k < 6800:
		if n := c.pick(simRunning); n != nil {
			c.now = c.now.Add(simTick / time.Duration(len(c.ids)))
			n.peer.Tick()
			c.check(n)
		}
	case k < 9300:
		if n := c.pick(simRunning); n != nil {
			c.pipeline(n)
			c.check(n)
		}
	case k < 9550:
		c.propose()
	case k < 9750:
		c.changeMembership()
	case k < 9765:
		c.transfer()
	case k < 9815:
		c.takeSnapshot()
	case k < 9830:
		c.crash()
	case k < 9895:
		if n := c.pick(simCrashed); n != nil {
			c.start(n)
		}
	case k < 9915:
		c.partition()
	case k < 9940:
		clear(c.blocked)
	default:
		if n := c.pick(simRunning); n != nil && c.step >= n.holdUntil {
			n.holdUntil = c.step + 50 + c.rng.Intn(1000)
			c.cov.withheld++
		}
	}
}

// send queues messages. The raft layer walks its peers in map order, so the
// batch is put in receiver order; the order on each link is kept.
func (c *clusterSim) send(msgs []proto.Message) {
	msgs = slices.Clone(msgs)
	slices.SortStableFunc(msgs, func(a, b proto.Message) int {
		return int(a.To) - int(b.To)
	})
	for i := range msgs {
		// The wire copies entries; the sender's slice is reused.
		msgs[i].Entries = slices.Clone(msgs[i].Entries)
		c.net = append(c.net, msgs[i])
	}
	for len(c.net) > simMaxInflight {
		c.lose(0)
	}
}

func (c *clusterSim) take(i int) proto.Message {
	m := c.net[i]
	c.net = slices.Delete(c.net, i, i+1)
	return m
}

// lose drops a message. The sender of a snapshot is told that it failed.
func (c *clusterSim) lose(i int) {
	m := c.take(i)
	c.cov.drops++
	if m.Type == proto.InstallSnapshot {
		c.snapshotStatus(m, true)
	}
}

func (c *clusterSim) snapshotStatus(m proto.Message, rejected bool) {
	n := c.nodes[m.From]
	if n == nil || n.peer == nil {
		return
	}
	// An error means the sender no longer waits for this transfer.
	_ = n.peer.Handle(proto.Message{
		Type: proto.SnapshotStatus, ShardID: 1, From: m.To, To: m.From,
		Hint: m.Hint, Reject: rejected, Origin: proto.OriginLocal,
	})
	c.check(n)
}

func (c *clusterSim) unreachable(m *proto.Message) bool {
	n := c.nodes[m.To]
	return n == nil || n.peer == nil || c.blocked[[2]uint64{m.From, m.To}]
}

func (c *clusterSim) deliverOne() {
	// A message to a dead or cut off replica is lost without using up a step.
	for len(c.net) > 0 && c.unreachable(&c.net[0]) {
		c.lose(0)
	}
	if len(c.net) == 0 {
		return
	}
	i := 0
	if c.rng.Intn(5) == 0 {
		i = c.rng.Intn(len(c.net))
		if i > 0 {
			c.cov.reorders++
		}
	}
	m := c.net[i]
	n := c.nodes[m.To]
	if c.unreachable(&m) || c.rng.Intn(33) == 0 {
		c.lose(i)
		return
	}
	if m.Type == proto.InstallSnapshot {
		// The engine defers an install behind an update or a recovery.
		if n.pending == nil && c.step >= n.holdUntil {
			c.installSnapshot(n, c.take(i))
		}
		return
	}
	if c.rng.Intn(33) == 0 {
		c.cov.duplicates++
	} else {
		c.take(i)
	}
	m.Entries = slices.Clone(m.Entries)
	m.Origin = proto.OriginRemote
	// A refused message is one the replica drops; the checks judge the state.
	_ = n.peer.Handle(m)
	c.check(n)
}

// installSnapshot injects a received snapshot the way the host does, and
// withholds committed entries while the state machine recovers from it.
func (c *clusterSim) installSnapshot(n *simNode, m proto.Message) {
	before := n.peer.r.log.committed
	err := n.peer.Handle(proto.Message{
		Type: proto.InstallSnapshot, ShardID: 1, From: m.From, To: m.To,
		Snapshot: m.Snapshot, Origin: proto.OriginLocal,
	})
	if err == nil && n.peer.r.log.committed > before {
		if err := n.disk.install(m.Snapshot); err != nil {
			c.fail("replica %d: snapshot install: %v", n.id, err)
		}
		n.queue = nil
		n.adopt = m.Snapshot.Index
		n.holdUntil = c.step + 1 + c.rng.Intn(600)
		c.cov.snapshotsInstalled++
	}
	c.check(n)
	c.snapshotStatus(m, err != nil)
}

func (c *clusterSim) finishHold(n *simNode) {
	if n.peer == nil || n.adopt == 0 || c.step < n.holdUntil {
		return
	}
	n.lastApplied, n.stateHash = n.adopt, c.inv.stateAt(n.adopt)
	n.adopt = 0
}

// pipeline moves one replica's update one stage on.
func (c *clusterSim) pipeline(n *simNode) {
	if n.pending != nil {
		u := *n.pending
		if err := n.disk.Append(u.EntriesToSave); err != nil {
			c.fail("replica %d: persist: %v", n.id, err)
		}
		n.disk.state = u.State
		c.send(n.ordered)
		n.pending, n.ordered = nil, nil
		if err := n.peer.Commit(u); err != nil {
			c.fail("replica %d: Commit: %v", n.id, err)
		}
		n.queue = append(n.queue, u.CommittedEntries...)
		return
	}
	if len(n.queue) > 0 && c.rng.Intn(2) == 0 {
		k := 1 + c.rng.Intn(len(n.queue))
		for i := range n.queue[:k] {
			c.apply(n, &n.queue[i])
		}
		n.queue = n.queue[k:]
		return
	}
	if !n.peer.HasUpdate(n.lastApplied) {
		return
	}
	u, err := n.peer.GetUpdate(c.step >= n.holdUntil, n.lastApplied)
	if err != nil {
		c.fail("replica %d: GetUpdate: %v", n.id, err)
	}
	// Never returned to the pool, so the slices stay valid.
	u.EntriesToSave = slices.Clone(u.EntriesToSave)
	u.CommittedEntries = slices.Clone(u.CommittedEntries)
	if u.ReadOnly {
		c.send(u.Messages)
		return
	}
	var free []proto.Message
	for i := range u.Messages {
		if proto.IsFreeOrder(&u.Messages[i]) {
			free = append(free, u.Messages[i])
		} else {
			n.ordered = append(n.ordered, u.Messages[i])
		}
	}
	c.send(free)
	n.pending = &u
}

func (c *clusterSim) apply(n *simNode, e *proto.Entry) {
	n.stateHash = c.inv.applied(n, e)
	n.lastApplied = e.Index
	if e.Type&proto.EntryTypeMask != proto.EntryConfigChange {
		return
	}
	c.cov.configChanges++
	// An operator starts a new replica once the shard has admitted it.
	for id := range n.peer.GetMembership().Addresses {
		if c.nodes[id] == nil {
			c.start(c.addNode(id, true))
		}
	}
}

func (c *clusterSim) propose() {
	n := c.pick(simLeading)
	if n == nil {
		return
	}
	c.payload++
	// A refusal (transfer in progress, for one) only means nothing was proposed.
	_, _ = n.peer.Propose([]proto.Entry{{
		Type: proto.EntryNormal, Cmd: strconv.AppendUint(nil, c.payload, 10),
	}})
	c.check(n)
}

func (c *clusterSim) changeMembership() {
	n := c.pick(simLeading)
	if n == nil {
		return
	}
	var voters []uint64
	for id := range n.peer.GetMembership().Addresses {
		voters = append(voters, id)
	}
	slices.Sort(voters)
	grow := c.rng.Intn(5) < 3
	var cc proto.ConfigChange
	switch {
	case (grow || len(voters) <= 3) && len(voters) < simMaxVoters && c.nextID <= simMaxReplicas:
		cc = proto.ConfigChange{
			Type: proto.AddNode, ReplicaID: c.nextID, Address: fmt.Sprintf("a%d", c.nextID),
		}
	case len(voters) > 3:
		cc = proto.ConfigChange{Type: proto.RemoveNode, ReplicaID: voters[c.rng.Intn(len(voters))]}
	default:
		return
	}
	last := n.peer.r.log.lastIndex()
	// Refused while an earlier change is pending.
	if err := n.peer.ProposeConfigChange(cc); err == nil &&
		cc.Type == proto.AddNode && n.peer.r.log.lastIndex() > last {
		c.nextID++
	}
	c.check(n)
}

func (c *clusterSim) transfer() {
	n := c.pick(simLeading)
	to := c.pick(simRunning)
	if n == nil || to == nil || to == n {
		return
	}
	// Refused when the target is not a voter.
	if err := n.peer.RequestLeaderTransfer(to.id); err == nil {
		c.cov.transfers++
	}
	c.check(n)
}

// takeSnapshot records the state machine at its applied index and compacts the
// log behind it. It waits until the membership is the one at that index.
func (c *clusterSim) takeSnapshot() {
	n := c.pick(func(n *simNode) bool {
		return simRunning(n) && n.pending == nil && n.adopt == 0 && len(n.queue) == 0 &&
			n.lastApplied > n.reader.snapshot.Index &&
			n.lastApplied > n.disk.snapshot.Index &&
			n.lastApplied <= n.reader.lastIndex()
	})
	if n == nil {
		return
	}
	ms := n.peer.GetMembership()
	term, err := n.reader.Term(n.lastApplied)
	if err != nil || ms.ConfigChangeID > n.lastApplied {
		return
	}
	ss := proto.Snapshot{
		ShardID: 1, ReplicaID: n.id, Index: n.lastApplied, Term: term, Membership: ms,
	}
	compact := ss.Index - min(ss.Index, uint64(c.rng.Intn(4)))
	for _, d := range []*simDisk{n.reader, n.disk} {
		if err := d.CreateSnapshot(ss); err != nil {
			c.fail("replica %d: CreateSnapshot: %v", n.id, err)
		}
		if compact > d.markerIndex {
			if err := d.Compact(compact); err != nil {
				c.fail("replica %d: Compact: %v", n.id, err)
			}
		}
	}
	c.cov.snapshotsTaken++
	c.check(n)
}

// crash stops a replica. A batch in flight may leave any prefix of its entries
// behind, and the commit index may fall back: raft needs neither to be durable.
func (c *clusterSim) crash() {
	// A third of the crashes look for a batch in flight to tear, and a third
	// for a replica whose applied state trails its log.
	var n *simNode
	switch c.rng.Intn(3) {
	case 0:
		n = c.pick(func(n *simNode) bool { return n.pending != nil && len(n.pending.EntriesToSave) > 0 })
	case 1:
		n = c.pick(func(n *simNode) bool { return n.peer != nil && c.step < n.holdUntil })
	}
	if n == nil {
		n = c.pick(simRunning)
	}
	if n == nil {
		return
	}
	c.cov.crashes++
	if u := n.pending; u != nil && c.rng.Intn(4) > 0 {
		commit := n.disk.state.Commit
		n.disk.state = u.State
		n.disk.state.Commit = commit
		if err := n.disk.Append(u.EntriesToSave[:c.rng.Intn(len(u.EntriesToSave)+1)]); err != nil {
			c.fail("replica %d: torn batch: %v", n.id, err)
		}
		if len(u.EntriesToSave) > 0 {
			c.cov.tornBatches++
		}
	}
	if low := n.disk.snapshot.Index; n.disk.state.Commit > low && c.rng.Intn(2) == 0 {
		n.disk.state.Commit = low + uint64(c.rng.Int63n(int64(n.disk.state.Commit-low)+1))
	}
	n.peer, n.reader, n.pending = nil, nil, nil
}

// partition cuts the replicas into two groups, or blocks one direction of one
// link.
func (c *clusterSim) partition() {
	c.cov.partitions++
	clear(c.blocked)
	if c.rng.Intn(4) == 0 {
		a, b := c.ids[c.rng.Intn(len(c.ids))], c.ids[c.rng.Intn(len(c.ids))]
		c.blocked[[2]uint64{a, b}] = true
		return
	}
	side := map[uint64]bool{}
	for _, id := range c.ids {
		side[id] = c.rng.Intn(2) == 0
	}
	for _, a := range c.ids {
		for _, b := range c.ids {
			if side[a] != side[b] {
				c.blocked[[2]uint64{a, b}] = true
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func reportSim(t *testing.T, seed int64, res simResult) {
	t.Helper()
	if res.violation != nil {
		t.Fatalf("seed %d: %v\nreplay: %s=%d, then add the seed to TestClusterSim_KnownSeeds",
			seed, res.violation, simSeedEnv, seed)
	}
}

// TestClusterSim_RandomSchedules runs a fixed set of seeds.
// QUICRAFT_CLUSTERSIM_SEED replays one seed, and with
// QUICRAFT_CLUSTERSIM_DURATION it is the first of as many as fit in that time.
func TestClusterSim_RandomSchedules(t *testing.T) {
	quietLogs(t)
	first, seeds := int64(1), simSeedsPerRun
	if v := os.Getenv(simSeedEnv); v != "" {
		seed, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			t.Fatalf("%s: %v", simSeedEnv, err)
		}
		first, seeds = seed, 1
	}
	var deadline time.Time
	if v := os.Getenv(simDurationEnv); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			t.Fatalf("%s=%q is not a positive duration (%v)", simDurationEnv, v, err)
		}
		deadline = time.Now().Add(d)
	}

	var cov simCoverage
	ran := 0
	for ran < seeds || time.Now().Before(deadline) {
		seed := first + int64(ran)
		res := runClusterSim(seed, simOptions{steps: simStepsPerSeed})
		reportSim(t, seed, res)
		cov.add(res.coverage)
		ran++
	}
	t.Logf("seeds %d to %d: %+v", first, first+int64(ran)-1, cov)
	if ran < simSeedsPerRun {
		return // one seed need not reach everything
	}
	for name, n := range map[string]int{
		"elections": cov.elections, "commits": cov.commits,
		"config changes": cov.configChanges, "transfers": cov.transfers,
		"snapshots taken": cov.snapshotsTaken, "snapshots installed": cov.snapshotsInstalled,
		"drops": cov.drops, "duplicates": cov.duplicates, "reorders": cov.reorders,
		"partitions": cov.partitions, "crashes": cov.crashes,
		"torn batches": cov.tornBatches, "withheld applies": cov.withheld,
	} {
		if n < ran/4 {
			t.Errorf("only %d %s over %d seeds: the schedule no longer exercises them", n, name, ran)
		}
	}
}

// simKnownSeeds are seeds that failed before a defect was fixed. A change to
// the schedule makes a seed another run, so an entry names what it found; the
// detector test below is what keeps finding it after such a change.
var simKnownSeeds = []struct {
	seed  int64
	found string
}{
	{seed: 407, found: "a leader elected by a superseded voting set, without a committed entry (#1459)"},
	{seed: 522, found: "a leader elected by a superseded voting set, without a committed entry (#1459)"},
	{seed: 1155, found: "a leader elected by a superseded voting set, without a committed entry (#1459)"},
	{seed: 1301, found: "a leader elected by a superseded voting set, without a committed entry (#1459)"},
}

// TestClusterSim_KnownSeeds replays every seed that ever found a defect.
func TestClusterSim_KnownSeeds(t *testing.T) {
	quietLogs(t)
	for _, k := range simKnownSeeds {
		res := runClusterSim(k.seed, simOptions{steps: simStepsPerSeed})
		if res.violation != nil {
			t.Errorf("seed %d (%s) fails again: %v", k.seed, k.found, res.violation)
		}
	}
}

// TestClusterSim_SameSeedSameRun pins what makes a printed seed worth
// printing.
func TestClusterSim_SameSeedSameRun(t *testing.T) {
	quietLogs(t)
	seen := map[uint64]int64{}
	for seed := int64(1); seed <= 8; seed++ {
		a := runClusterSim(seed, simOptions{steps: simStepsPerSeed})
		b := runClusterSim(seed, simOptions{steps: simStepsPerSeed})
		if a.trace != b.trace || a.coverage != b.coverage {
			t.Fatalf("seed %d gave two different runs:\n%+v\n%+v", seed, a.coverage, b.coverage)
		}
		if other, ok := seen[a.trace]; ok {
			t.Fatalf("seeds %d and %d gave the same run", other, seed)
		}
		seen[a.trace] = seed
	}
}

// TestClusterSim_FindsTwoLeadersWithoutTheConfigGate undoes the fix of #1459
// inside the simulation and requires the random schedules to report it. A
// harness that cannot see a known defect proves nothing.
func TestClusterSim_FindsTwoLeadersWithoutTheConfigGate(t *testing.T) {
	quietLogs(t)
	for seed := int64(1); seed <= simDetectorSeeds; seed++ {
		opts := simOptions{steps: simStepsPerSeed, staleConfigGate: true}
		res := runClusterSim(seed, opts)
		if res.violation == nil {
			continue
		}
		var v *simViolation
		if !errors.As(res.violation, &v) {
			t.Fatalf("seed %d: want a reported violation, got %v", seed, res.violation)
		}
		t.Logf("seed %d: %v", seed, res.violation)
		// The gate is the only difference: with it, the same seed is clean.
		reportSim(t, seed, runClusterSim(seed, simOptions{steps: simStepsPerSeed}))
		return
	}
	t.Fatalf("%d seeds ran without the committed-configuration gate and none "+
		"reported a violation", simDetectorSeeds)
}
