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
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// ---------------------------------------------------------------------------
// In-process multi-replica cluster harness
//
// The harness runs a real Engine per replica (step + commit + apply +
// snapshot workers, WAL-mode with an in-memory LogDB) and routes Raft
// messages between them through a shared router. It exists to exercise
// consensus-level liveness properties that a single-node peer test cannot
// reach: elections require RequestVote/RequestVoteResp exchange across
// replicas, and vote responses are ORDERED messages that only leave a
// replica after the commit worker has persisted the vote.
// ---------------------------------------------------------------------------

// clusterRouter delivers Raft messages between the engines of an
// in-process cluster. Replicas marked down neither send nor receive,
// which simulates a crashed node without tearing its engine down.
type clusterRouter struct {
	shardID uint64
	mu      sync.RWMutex
	sinks   map[uint64]messageSink
	down    map[uint64]bool
	// drop, when set, discards every message it returns true for.
	drop func(proto.Message) bool

	// voteMu guards votes. deliver holds it, inside mu, across the delivery
	// of a real vote message and its record, so whoever sees the effect of a
	// delivered vote also finds it in voteRecords.
	voteMu sync.Mutex
	// votes records, in delivery order, every real vote request and every
	// granted real vote response a replica accepted into its inbox.
	votes []voteRecord
}

// messageSink is a replica's entry point for routed messages: its *Engine. It
// reports whether the replica accepted the message.
type messageSink interface {
	DeliverMessage(shardID uint64, msg proto.Message) bool
}

var _ messageSink = (*Engine)(nil)

// voteRecord is one real vote message a replica accepted: candidate's request
// for voter's vote in term when request is set, voter's grant of it to
// candidate otherwise.
type voteRecord struct {
	term      uint64
	voter     uint64
	candidate uint64
	request   bool
}

// voteRecordOf returns the record of m, and false when m is neither a real
// vote request nor a granted real vote response.
func voteRecordOf(m proto.Message) (voteRecord, bool) {
	switch {
	case m.Type == proto.RequestVote:
		return voteRecord{term: m.Term, voter: m.To, candidate: m.From, request: true}, true
	case m.Type == proto.RequestVoteResp && !m.Reject:
		return voteRecord{term: m.Term, voter: m.From, candidate: m.To}, true
	}
	return voteRecord{}, false
}

// setDrop installs (or, with nil, removes) the router's message filter. It
// waits for the deliveries the previous filter admitted, so when it returns
// they have all reached their replica and the vote record.
func (r *clusterRouter) setDrop(drop func(proto.Message) bool) {
	r.mu.Lock()
	r.drop = drop
	r.mu.Unlock()
}

func newClusterRouter(shardID uint64) *clusterRouter {
	return &clusterRouter{
		shardID: shardID,
		sinks:   make(map[uint64]messageSink),
		down:    make(map[uint64]bool),
	}
}

func (r *clusterRouter) register(replicaID uint64, sink messageSink) {
	r.mu.Lock()
	r.sinks[replicaID] = sink
	r.mu.Unlock()
}

// kill isolates a replica: every message to or from it is dropped.
func (r *clusterRouter) kill(replicaID uint64) {
	r.mu.Lock()
	r.down[replicaID] = true
	r.mu.Unlock()
}

// voteRecords returns a copy of the vote messages delivered so far.
func (r *clusterRouter) voteRecords() []voteRecord {
	r.voteMu.Lock()
	defer r.voteMu.Unlock()
	return append([]voteRecord(nil), r.votes...)
}

func (r *clusterRouter) Send(msgs []proto.Message) {
	for i := range msgs {
		r.deliver(msgs[i])
	}
}

func (r *clusterRouter) SendSnapshot(msg proto.Message) {
	r.deliver(msg)
}

// deliver hands msg to its destination unless the filter or a killed replica
// drops it. The read lock is held until the destination has taken or refused
// the message, and a vote message is recorded only when it was taken.
// DeliverMessage only appends to the replica's inbox, so it never calls back
// into the router.
func (r *clusterRouter) deliver(msg proto.Message) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.down[msg.From] || r.down[msg.To] || (r.drop != nil && r.drop(msg)) {
		return
	}
	sink, ok := r.sinks[msg.To]
	if !ok {
		return
	}
	vote, isVote := voteRecordOf(msg)
	if !isVote {
		sink.DeliverMessage(r.shardID, msg)
		return
	}
	r.voteMu.Lock()
	defer r.voteMu.Unlock()
	if sink.DeliverMessage(r.shardID, msg) {
		r.votes = append(r.votes, vote)
	}
}

var _ MessageSender = (*clusterRouter)(nil)

// clusterReplica is one engine-backed replica of the test cluster.
type clusterReplica struct {
	replicaID uint64
	engine    *Engine
	node      *Node
	ldb       *memdb.MemDB
}

// testCluster is a set of replicas of a single shard wired through one
// router.
type testCluster struct {
	shardID  uint64
	router   *clusterRouter
	replicas map[uint64]*clusterReplica
}

// clusterOption customizes a test cluster before its replicas are built.
type clusterOption func(*clusterOptions)

// clusterOptions holds the customizable parts of newTestCluster.
type clusterOptions struct {
	// applierFor supplies the Applier for a replica. When nil each replica
	// gets a plain testApplier over its own testSM.
	applierFor func(replicaID uint64) Applier
	// callbackFor supplies the engine Callback for a replica. When nil the
	// engines run without one.
	callbackFor func(replicaID uint64) Callback
}

func withCallback(fn func(replicaID uint64) Callback) clusterOption {
	return func(o *clusterOptions) { o.callbackFor = fn }
}

// withApplier makes every replica use the Applier returned by fn. It exists so
// a test can control when apply completes, which is what holds commitPending.
func withApplier(fn func(replicaID uint64) Applier) clusterOption {
	return func(o *clusterOptions) { o.applierFor = fn }
}

// newTestCluster builds and starts an n-replica cluster for shardID. Each
// replica gets its own in-memory LogDB and a real Engine.
func newTestCluster(t *testing.T, shardID uint64, n int, opts ...clusterOption) *testCluster {
	t.Helper()

	var options clusterOptions
	for _, opt := range opts {
		opt(&options)
	}

	members := make(map[uint64]string, n)
	for i := 1; i <= n; i++ {
		members[uint64(i)] = fmt.Sprintf("replica-%d", i)
	}

	c := &testCluster{
		shardID:  shardID,
		router:   newClusterRouter(shardID),
		replicas: make(map[uint64]*clusterReplica, n),
	}

	for i := 1; i <= n; i++ {
		replicaID := uint64(i)
		ldb := memdb.New()
		lr := logdb.NewLogReader(shardID, replicaID, ldb)
		if err := lr.ApplySnapshot(proto.Snapshot{
			Index:      0,
			Term:       0,
			Membership: proto.Membership{Addresses: copyAddresses(members)},
		}); err != nil {
			t.Fatalf("replica %d: ApplySnapshot failed: %v", replicaID, err)
		}

		cfg := config.Config{
			ShardID:      shardID,
			ReplicaID:    replicaID,
			ElectionRTT:  10,
			HeartbeatRTT: 1,
		}
		cfg.SetDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("replica %d: config invalid: %v", replicaID, err)
		}

		peer, err := raft.NewPeer(cfg, lr, nil)
		if err != nil {
			t.Fatalf("replica %d: NewPeer failed: %v", replicaID, err)
		}

		hostCfg := newTestHostConfig()
		hostCfg.NumWorkers = 1
		hostCfg.MaxApplyWorkers = 1
		hostCfg.RTTMillisecond = 10

		applier := Applier(newTestApplier(newTestSM()))
		if options.applierFor != nil {
			applier = options.applierFor(replicaID)
		}

		var callback Callback
		if options.callbackFor != nil {
			callback = options.callbackFor(replicaID)
		}
		e := NewEngine(hostCfg, ldb, c.router, nil, callback, nil)
		node := NewNode(peer, applier, lr, cfg, nil, "", nil)
		e.LoadNode(node)
		c.router.register(replicaID, e)
		e.Start()

		c.replicas[replicaID] = &clusterReplica{
			replicaID: replicaID,
			engine:    e,
			node:      node,
			ldb:       ldb,
		}
	}

	t.Cleanup(func() {
		for _, r := range c.replicas {
			r.engine.Stop()
			if err := r.ldb.Close(); err != nil {
				t.Errorf("replica %d: logdb close failed: %v", r.replicaID, err)
			}
		}
	})

	return c
}

// copyAddresses returns an independent copy of a membership address map so
// each replica's LogReader owns its own maps.
func copyAddresses(members map[uint64]string) map[uint64]string {
	out := make(map[uint64]string, len(members))
	for k, v := range members {
		out[k] = v
	}
	return out
}

// waitForLeader polls until a replica not in skip reports itself leader and
// returns its replica ID, or returns 0 once timeout has passed.
// skip lists replicas that must be ignored
// (e.g. a killed leader that still believes it leads its old term).
func (c *testCluster) waitForLeader(t *testing.T, timeout time.Duration, skip ...uint64) uint64 {
	t.Helper()
	skipped := make(map[uint64]bool, len(skip))
	for _, s := range skip {
		skipped[s] = true
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id, r := range c.replicas {
			if skipped[id] {
				continue
			}
			if r.node.Peer().IsLeader() {
				return id
			}
		}
		time.Sleep(5 * time.Millisecond) // poll interval: a timeout returns 0, not fatal, so not waitFor
	}
	return 0
}

// TestRecovering_ClusterElectsLeaderWhileReplicasRecover is a
// regression test. Two of five replicas are held in snapshot recovery (the
// recovering gate raised exactly as snapshotPool.runRecovery raises it
// around RecoverFromSnapshot) and the leader is then killed, together with
// one healthy follower — two failures in a five-replica shard, which is
// precisely its tolerable failure budget, so a new leader MUST be electable.
//
// Quorum is three and only three replicas remain live: one healthy and the
// two recovering. Every possible winner therefore needs a vote from a
// RECOVERING replica, which it can only get if that replica still steps
// RequestVote and emits its RequestVoteResp (an ORDERED message, so it
// leaves only after the commit worker has persisted the vote). A recovering
// replica that is inert to Raft protocol traffic dissolves quorum with every
// node still "up", and the whole shard stays leaderless for the unbounded
// duration of user RecoverFromSnapshot code.
//
// The election is proven from the votes the router delivered, not from the
// replicas' published views alone: election traffic is frozen from before
// the last settlement check until after the kills, and the new leader must
// hold a quorum of grants for its term, with every vote request and grant of
// that term delivered after them. A recovering replica therefore received the
// request it granted, and stepped it, with its recovering gate already up.
func TestRecovering_ClusterElectsLeaderWhileReplicasRecover(t *testing.T) {
	appliers := make(map[uint64]*termApplier, 5)
	for id := uint64(1); id <= 5; id++ {
		appliers[id] = &termApplier{inner: newTestApplier(newTestSM())}
	}
	c := newTestCluster(t, 1, 5, withApplier(func(id uint64) Applier { return appliers[id] }))
	state := func(id uint64) replicaState {
		st := c.replicaState(id)
		st.appliedTerm = appliers[id].appliedTerm.Load()
		return st
	}

	if c.waitForLeader(t, 15*time.Second) == 0 {
		t.Fatal("no leader elected in the initial cluster")
	}

	// Choose the roles against one leader in one term: two followers are
	// held in snapshot recovery, one stays healthy, and the last is killed
	// alongside the leader.
	//
	// Raise the gate only once the cluster is settled: the leader has
	// applied everything it committed, including an entry of its own term,
	// and each replica about to recover has applied the same index and an
	// entry of that term, with no committed batch in flight. This mirrors
	// the production rule: runRecovery raises the gate only for an install
	// the step worker adopted, which it does only with commitPending clear
	// (installs are deferred while a batch is in flight), and
	// snapshotAdoptionPending withholds extraction until the recovery seeds
	// lastApplied. A recovery therefore never finds a committed batch in
	// flight. Raising the gate on a replica whose step worker had already
	// extracted the leader's first entry parked that batch in the apply gate
	// with commitPending set, which withholds the replica's vote grants, so
	// no quorum could elect a new leader. A replica can still extract a
	// batch between the settlement check and the gate, so commitPending is
	// read again once the gate is up and, if set, the round starts over.
	//
	// Election traffic is frozen before the last checks and stays frozen
	// until after the kills, so no election can complete in between; a vote
	// request or grant above the recorded term delivered before the freeze
	// is already in the router's record when setDrop returns, so the check
	// after it sees an election the leader's own view has not caught up
	// with, and one whose requests a replica may step, and grant, before
	// its gate is up.
	setGate := func(ids []uint64, on bool) {
		for _, id := range ids {
			c.replicas[id].node.SetRecovering(on)
		}
	}
	var roles clusterRoles
	settleDeadline := time.Now().Add(15 * time.Second)
	for {
		if time.Now().After(settleDeadline) {
			t.Fatalf("no leader held its term while replicas %v applied its committed entries before the gate was raised",
				roles.recovering)
		}
		var ok bool
		roles, ok = c.currentRoles()
		if !ok || !rolesSettled(roles, state) {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		c.router.setDrop(isElectionTraffic)
		if !frozenSettled(roles, c.router.voteRecords(), state) {
			c.router.setDrop(nil)
			continue
		}
		setGate(roles.recovering, true)
		if !gateHeld(roles, state) {
			setGate(roles.recovering, false)
			c.router.setDrop(nil)
			continue
		}
		break
	}
	t.Cleanup(func() { setGate(roles.recovering, false) })

	c.router.kill(roles.leader)
	c.router.kill(roles.alsoKilled)
	mark := len(c.router.voteRecords())
	c.router.setDrop(nil)

	newLeader, newTerm := c.waitForElected(20*time.Second, roles.leader, roles.alsoKilled)
	if newLeader == 0 {
		t.Fatalf("no new leader elected after leader %d (term %d) was killed while replicas %v were recovering "+
			"(live: healthy %d, recovering %v)", roles.leader, roles.term, roles.recovering, roles.healthy, roles.recovering)
	}
	if err := electionEvidence(roles, newLeader, newTerm, c.router.voteRecords(), mark); err != nil {
		t.Fatal(err)
	}
}

// termApplier wraps an Applier and records the highest term of any entry it
// applied, so the test can tell when a replica has applied an entry of the
// leader's term (the leader's empty no-op reaches the Applier too).
type termApplier struct {
	inner       Applier
	appliedTerm atomic.Uint64
}

func (a *termApplier) Apply(entries []proto.Entry, results []sm.Result) error {
	if err := a.inner.Apply(entries, results); err != nil {
		return err
	}
	for i := range entries {
		for {
			cur := a.appliedTerm.Load()
			if entries[i].Term <= cur || a.appliedTerm.CompareAndSwap(cur, entries[i].Term) {
				break
			}
		}
	}
	return nil
}

var _ Applier = (*termApplier)(nil)

// isElectionTraffic reports whether m is a message an election needs: real
// and pre-vote requests and responses, and TimeoutNow.
func isElectionTraffic(m proto.Message) bool {
	switch m.Type {
	case proto.RequestVote, proto.RequestVoteResp, proto.RequestPreVote, proto.RequestPreVoteResp, proto.TimeoutNow:
		return true
	}
	return false
}

// waitForElected polls until a live replica not in skip reports itself the
// leader of its own term, and returns it with that term, read together. It
// returns zeros at the timeout.
func (c *testCluster) waitForElected(timeout time.Duration, skip ...uint64) (uint64, uint64) {
	skipped := make(map[uint64]bool, len(skip))
	for _, s := range skip {
		skipped[s] = true
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for id := range c.replicas {
			if skipped[id] {
				continue
			}
			if st := c.replicaState(id); st.leaderID == id {
				return id, st.term
			}
		}
		time.Sleep(5 * time.Millisecond) // poll interval: a timeout returns zeros, not fatal, so not waitFor
	}
	return 0, 0
}

// clusterRoles is the split of a five-replica cluster that
// TestRecovering_ClusterElectsLeaderWhileReplicasRecover kills and gates,
// recorded against one leader in one term.
type clusterRoles struct {
	leader     uint64
	term       uint64
	recovering []uint64
	healthy    uint64
	alsoKilled uint64
}

// replicaState is one replica's published view, read through accessors that
// are safe from the test goroutine. appliedTerm is the highest term of an
// entry its Applier applied, when the test tracks it.
type replicaState struct {
	leaderID      uint64
	term          uint64
	committed     uint64
	applied       uint64
	appliedTerm   uint64
	commitPending bool
}

// chooseRoles splits ids around leader: the first two other replicas (in ID
// order) recover, the next stays healthy and the rest is killed with the
// leader.
func chooseRoles(ids []uint64, leader, term uint64) clusterRoles {
	sorted := append([]uint64(nil), ids...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	roles := clusterRoles{leader: leader, term: term}
	for _, id := range sorted {
		if id == leader {
			continue
		}
		switch {
		case len(roles.recovering) < 2:
			roles.recovering = append(roles.recovering, id)
		case roles.healthy == 0:
			roles.healthy = id
		default:
			roles.alsoKilled = id
		}
	}
	return roles
}

// rolesCurrent reports whether the recorded leader still leads, in the
// recorded term, by its own published view.
func rolesCurrent(roles clusterRoles, state func(id uint64) replicaState) bool {
	st := state(roles.leader)
	return st.leaderID == roles.leader && st.term == roles.term
}

// rolesSettled reports whether the recorded leader still leads in the
// recorded term, has applied everything it committed and an entry of the
// recorded term, and each replica about to recover has applied that index
// and an entry of the recorded term, with no committed batch in flight.
func rolesSettled(roles clusterRoles, state func(id uint64) replicaState) bool {
	if !rolesCurrent(roles, state) {
		return false
	}
	lst := state(roles.leader)
	if lst.committed == 0 || lst.applied < lst.committed || lst.appliedTerm != roles.term {
		return false
	}
	for _, id := range roles.recovering {
		st := state(id)
		if st.commitPending || st.applied < lst.committed || st.appliedTerm != roles.term {
			return false
		}
	}
	return true
}

// voteAboveTerm reports whether votes holds a request or a grant for a term
// above term: an election the recorded leader's own view may not have caught
// up with, or one that can still be granted by a replica that has the request.
func voteAboveTerm(votes []voteRecord, term uint64) bool {
	for _, v := range votes {
		if v.term > term {
			return true
		}
	}
	return false
}

// frozenSettled is the check made once election traffic is frozen: no vote
// request or grant above the recorded term was delivered, and the roles are
// still settled.
func frozenSettled(roles clusterRoles, votes []voteRecord, state func(id uint64) replicaState) bool {
	return !voteAboveTerm(votes, roles.term) && rolesSettled(roles, state)
}

// gateHeld is the check made once the gates are raised: the recorded leader
// still leads its term and neither recovering replica extracted a batch
// between settlement and the gate.
func gateHeld(roles clusterRoles, state func(id uint64) replicaState) bool {
	if !rolesCurrent(roles, state) {
		return false
	}
	for _, id := range roles.recovering {
		if state(id).commitPending {
			return false
		}
	}
	return true
}

// electionEvidence checks that winner was elected in term after the kills:
// term is above the recorded term, no vote request or grant for it was
// delivered before mark, and at least two live replicas other than winner,
// one of them recovering, granted winner their vote in term after mark. A
// request delivered before mark is refused because its voter may have stepped
// it before its recovering gate was raised, with only the response late.
func electionEvidence(roles clusterRoles, winner, term uint64, votes []voteRecord, mark int) error {
	if term <= roles.term {
		return fmt.Errorf("new leader %d leads term %d, not a term after the killed leader's term %d",
			winner, term, roles.term)
	}
	for _, v := range votes[:mark] {
		if v.term != term {
			continue
		}
		if v.request {
			return fmt.Errorf("replica %d received replica %d's vote request for term %d before the kills",
				v.voter, v.candidate, term)
		}
		return fmt.Errorf("replica %d granted replica %d its vote in term %d before the kills",
			v.voter, v.candidate, term)
	}
	isRecovering := func(id uint64) bool {
		return id == roles.recovering[0] || id == roles.recovering[1]
	}
	voters := make(map[uint64]bool)
	fromRecovering := false
	for _, v := range votes[mark:] {
		if v.request || v.term != term || v.candidate != winner || v.voter == winner {
			continue
		}
		if v.voter != roles.healthy && !isRecovering(v.voter) {
			continue
		}
		voters[v.voter] = true
		if isRecovering(v.voter) {
			fromRecovering = true
		}
	}
	if len(voters) < 2 {
		return fmt.Errorf("new leader %d of term %d holds grants from %d live replicas after the kills, want 2",
			winner, term, len(voters))
	}
	if !fromRecovering {
		return fmt.Errorf("new leader %d of term %d holds no grant from recovering replicas %v",
			winner, term, roles.recovering)
	}
	return nil
}

// replicaState reads replica id's published leader, term and apply progress.
func (c *testCluster) replicaState(id uint64) replicaState {
	n := c.replicas[id].node
	leaderID, term := n.Peer().LeaderAndTerm()
	return replicaState{
		leaderID:      leaderID,
		term:          term,
		committed:     n.CommittedIndex(),
		applied:       n.LastApplied(),
		commitPending: n.commitPending.Load(),
	}
}

// currentRoles chooses the roles around a replica that reports itself leader
// now, recording the term it leads. It reports false when none does.
func (c *testCluster) currentRoles() (clusterRoles, bool) {
	ids := make([]uint64, 0, len(c.replicas))
	for id := range c.replicas {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		if st := c.replicaState(id); st.leaderID == id {
			return chooseRoles(ids, id, st.term), true
		}
	}
	return clusterRoles{}, false
}

// sinkFunc is a messageSink that lets a test decide what a replica does with
// a routed message.
type sinkFunc func(proto.Message) bool

func (f sinkFunc) DeliverMessage(_ uint64, msg proto.Message) bool { return f(msg) }

// TestRecovering_ElectionChecks drives the settlement, freeze, gate and
// election-evidence decisions of the recovering-cluster test, one case per
// interleaving that test must refuse, named after it.
func TestRecovering_ElectionChecks(t *testing.T) {
	roles := chooseRoles([]uint64{5, 3, 1, 4, 2}, 1, 7)
	if roles.leader != 1 || roles.term != 7 || len(roles.recovering) != 2 ||
		roles.recovering[0] != 2 || roles.recovering[1] != 3 || roles.healthy != 4 || roles.alsoKilled != 5 {
		t.Fatalf("chooseRoles = %+v", roles)
	}
	// settled is a state in which every replica follows leader 1 in term 7
	// and has applied index 10, an entry of term 7.
	settled := func(id uint64) replicaState {
		return replicaState{leaderID: 1, term: 7, committed: 10, applied: 10, appliedTerm: 7}
	}
	with := func(edit func(id uint64, st *replicaState)) func(uint64) replicaState {
		return func(id uint64) replicaState {
			st := settled(id)
			edit(id, &st)
			return st
		}
	}

	t.Run("settled cluster passes every check", func(t *testing.T) {
		if !rolesSettled(roles, settled) || !frozenSettled(roles, nil, settled) || !gateHeld(roles, settled) {
			t.Fatal("a settled cluster was refused")
		}
		if !frozenSettled(roles, []voteRecord{{term: 7, voter: 2, candidate: 1}}, settled) {
			t.Fatal("a grant for the recorded term was refused")
		}
	})

	t.Run("row 1: leadership moved before the kills", func(t *testing.T) {
		st := with(func(_ uint64, st *replicaState) { st.leaderID = 2 })
		if rolesSettled(roles, st) || frozenSettled(roles, nil, st) || gateHeld(roles, st) {
			t.Fatal("a moved leader was accepted")
		}
	})

	t.Run("row 2: same leader, later term", func(t *testing.T) {
		st := with(func(_ uint64, st *replicaState) { st.term = 8 })
		if rolesSettled(roles, st) || frozenSettled(roles, nil, st) || gateHeld(roles, st) {
			t.Fatal("a later term was accepted")
		}
	})

	t.Run("row 3: old leader still publishes itself while others elected a later term", func(t *testing.T) {
		// Replica 1's view is unchanged; 2, 3 and 4 already elected 4 in term 8.
		grants := []voteRecord{{term: 8, voter: 2, candidate: 4}, {term: 8, voter: 3, candidate: 4}}
		if frozenSettled(roles, grants, settled) {
			t.Fatal("a delivered grant above the recorded term was accepted")
		}
		// Only the request was delivered: replica 2 can still grant it before
		// its gate is raised, and the grant leaves once the freeze is lifted.
		request := []voteRecord{{term: 8, voter: 2, candidate: 4, request: true}}
		if frozenSettled(roles, request, settled) {
			t.Fatal("a delivered vote request above the recorded term was accepted")
		}
		if !frozenSettled(roles, []voteRecord{{term: 7, voter: 2, candidate: 1, request: true}}, settled) {
			t.Fatal("a vote request for the recorded term was refused")
		}
	})

	t.Run("row 4: grant in delivery as the freeze is set", func(t *testing.T) {
		r := newClusterRouter(1)
		entered := make(chan struct{})
		release := make(chan struct{})
		releaseDelivery := sync.OnceFunc(func() { close(release) })
		defer releaseDelivery()
		r.register(4, sinkFunc(func(proto.Message) bool {
			close(entered)
			<-release
			return true
		}))
		go r.deliver(proto.Message{Type: proto.RequestVoteResp, From: 2, To: 4, Term: 8})
		<-entered
		// The grant passed the old filter and is not recorded yet. Nothing
		// else touches the router, so the write lock is refused only because
		// the delivery still holds its read lock inside the sink: a delivery
		// that released it before entering the sink fails here, every run.
		if r.mu.TryLock() {
			r.mu.Unlock()
			t.Fatal("the write lock was free while a delivery was inside the sink")
		}
		// The freeze must now wait for it.
		frozen := make(chan struct{})
		go func() {
			r.setDrop(isElectionTraffic)
			close(frozen)
		}()
		// A read lock is refused while the delivery holds one only once
		// setDrop is waiting for the write lock, so this is the contested
		// interleaving and not a freeze that starts after the delivery.
		waitFor(t, 10*time.Second, time.Millisecond, "setDrop to wait for the delivery or return", func() bool {
			select {
			case <-frozen:
				return true
			default:
			}
			if r.mu.TryRLock() {
				r.mu.RUnlock()
				return false
			}
			return true
		})
		select {
		case <-frozen:
			t.Fatal("setDrop returned while a grant the previous filter admitted was still in delivery")
		default:
		}
		releaseDelivery()
		<-frozen
		if !voteAboveTerm(r.voteRecords(), 7) {
			t.Fatal("a grant admitted before the freeze is not recorded when setDrop returns")
		}
	})

	t.Run("only delivered vote messages are recorded", func(t *testing.T) {
		r := newClusterRouter(1)
		accept := true
		var got []proto.Message
		r.register(4, sinkFunc(func(m proto.Message) bool {
			got = append(got, m)
			return accept
		}))
		r.register(5, sinkFunc(func(proto.Message) bool { return true }))
		grant := proto.Message{Type: proto.RequestVoteResp, From: 3, To: 4, Term: 9}
		request := proto.Message{Type: proto.RequestVote, From: 3, To: 4, Term: 9}
		// refused delivers m and requires that it leaves no record.
		refused := func(why string, m proto.Message) {
			t.Helper()
			before := len(r.voteRecords())
			r.deliver(m)
			if votes := r.voteRecords(); len(votes) != before {
				t.Fatalf("%s: recorded %+v", why, votes[before:])
			}
		}

		accept = false
		refused("grant the replica's inbox refused", grant)
		refused("request the replica's inbox refused", request)
		if len(got) != 2 {
			t.Fatalf("the replica was offered %d messages, want 2", len(got))
		}
		accept = true
		refused("grant to a replica that does not exist", proto.Message{Type: proto.RequestVoteResp, From: 3, To: 6, Term: 9})
		refused("rejection", proto.Message{Type: proto.RequestVoteResp, From: 3, To: 4, Term: 9, Reject: true})
		refused("pre-vote request", proto.Message{Type: proto.RequestPreVote, From: 3, To: 4, Term: 9})
		refused("pre-vote grant", proto.Message{Type: proto.RequestPreVoteResp, From: 3, To: 4, Term: 9})
		r.setDrop(isElectionTraffic)
		refused("grant during the freeze", grant)
		refused("request during the freeze", request)
		r.setDrop(nil)
		r.kill(5)
		refused("grant to a killed replica", proto.Message{Type: proto.RequestVoteResp, From: 3, To: 5, Term: 9})
		refused("grant from a killed replica", proto.Message{Type: proto.RequestVoteResp, From: 5, To: 4, Term: 9})

		r.deliver(request)
		r.deliver(grant)
		votes := r.voteRecords()
		if len(votes) != 2 ||
			votes[0] != (voteRecord{term: 9, voter: 4, candidate: 3, request: true}) ||
			votes[1] != (voteRecord{term: 9, voter: 3, candidate: 4}) {
			t.Fatalf("vote records = %+v, want the delivered request, then the delivered grant", votes)
		}
	})

	t.Run("row 5: replica behind the leader's committed entries", func(t *testing.T) {
		for _, id := range []uint64{roles.leader, roles.recovering[0], roles.recovering[1]} {
			st := with(func(sid uint64, st *replicaState) {
				if sid == id {
					st.applied = 9
				}
			})
			if rolesSettled(roles, st) || frozenSettled(roles, nil, st) {
				t.Fatalf("replica %d has applied index 9 of 10, but the cluster settled", id)
			}
		}
		for _, id := range roles.recovering {
			st := with(func(sid uint64, st *replicaState) { st.commitPending = sid == id })
			if rolesSettled(roles, st) || frozenSettled(roles, nil, st) {
				t.Fatalf("replica %d has a batch in flight, but the cluster settled", id)
			}
		}
	})

	t.Run("row 6: leader's no-op of the recorded term not yet applied", func(t *testing.T) {
		for _, id := range []uint64{roles.leader, roles.recovering[0], roles.recovering[1]} {
			st := with(func(sid uint64, st *replicaState) {
				if sid == id {
					st.appliedTerm = 6
				}
			})
			if rolesSettled(roles, st) || frozenSettled(roles, nil, st) {
				t.Fatalf("replica %d has applied no entry of the recorded term, but the cluster settled", id)
			}
		}
	})

	t.Run("row 7: recovering replica extracted a batch between settlement and the gate", func(t *testing.T) {
		for _, id := range roles.recovering {
			st := with(func(sid uint64, st *replicaState) { st.commitPending = sid == id })
			if gateHeld(roles, st) {
				t.Fatalf("replica %d has a batch in flight, but the gate held", id)
			}
		}
	})

	t.Run("row 8: new leader won with votes delivered before the kills", func(t *testing.T) {
		after := []voteRecord{{term: 8, voter: 4, candidate: 2}, {term: 8, voter: 3, candidate: 2}}
		if err := electionEvidence(roles, 2, 8, after, 0); err != nil {
			t.Fatalf("an election after the kills was refused: %v", err)
		}
		before := append([]voteRecord{{term: 8, voter: 3, candidate: 2}}, after...)
		if electionEvidence(roles, 2, 8, before, 1) == nil {
			t.Fatal("a grant for the new term delivered before the kills was accepted")
		}
		// Replica 3 may have stepped this request before its gate was raised.
		early := append([]voteRecord{{term: 8, voter: 3, candidate: 2, request: true}}, after...)
		if electionEvidence(roles, 2, 8, early, 1) == nil {
			t.Fatal("grants for a vote request delivered before the kills were accepted")
		}
		if err := electionEvidence(roles, 2, 8, early, 0); err != nil {
			t.Fatalf("a vote request delivered after the kills was refused: %v", err)
		}
		requests := []voteRecord{{term: 8, voter: 4, candidate: 2, request: true}, {term: 8, voter: 3, candidate: 2, request: true}}
		if electionEvidence(roles, 2, 8, requests, 0) == nil {
			t.Fatal("vote requests were counted as grants")
		}
		if electionEvidence(roles, 2, 8, after, len(after)) == nil {
			t.Fatal("an election whose grants were all delivered before the kills was accepted")
		}
		if electionEvidence(roles, 2, 7, after, 0) == nil {
			t.Fatal("a new leader in the recorded term was accepted")
		}
		if electionEvidence(roles, 2, 8, after[:1], 0) == nil {
			t.Fatal("a single grant was accepted as a quorum")
		}
		killed := []voteRecord{{term: 8, voter: 5, candidate: 2}, {term: 8, voter: 3, candidate: 2}}
		if electionEvidence(roles, 2, 8, killed, 0) == nil {
			t.Fatal("a grant from a killed replica was counted")
		}
		healthyOnly := []voteRecord{{term: 8, voter: 4, candidate: 2}, {term: 8, voter: 5, candidate: 2}}
		if electionEvidence(roles, 2, 8, healthyOnly, 0) == nil {
			t.Fatal("an election with no recovering voter was accepted")
		}
	})
}
