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
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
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
	engines map[uint64]*Engine
	down    map[uint64]bool
	// drop, when set, discards every message it returns true for.
	drop func(proto.Message) bool
}

// setDrop installs (or, with nil, removes) the router's message filter.
func (r *clusterRouter) setDrop(drop func(proto.Message) bool) {
	r.mu.Lock()
	r.drop = drop
	r.mu.Unlock()
}

func newClusterRouter(shardID uint64) *clusterRouter {
	return &clusterRouter{
		shardID: shardID,
		engines: make(map[uint64]*Engine),
		down:    make(map[uint64]bool),
	}
}

func (r *clusterRouter) register(replicaID uint64, e *Engine) {
	r.mu.Lock()
	r.engines[replicaID] = e
	r.mu.Unlock()
}

// kill isolates a replica: every message to or from it is dropped.
func (r *clusterRouter) kill(replicaID uint64) {
	r.mu.Lock()
	r.down[replicaID] = true
	r.mu.Unlock()
}

func (r *clusterRouter) Send(msgs []proto.Message) {
	for i := range msgs {
		r.deliver(msgs[i])
	}
}

func (r *clusterRouter) SendSnapshot(msg proto.Message) {
	r.deliver(msg)
}

func (r *clusterRouter) deliver(msg proto.Message) {
	r.mu.RLock()
	if r.down[msg.From] || r.down[msg.To] || (r.drop != nil && r.drop(msg)) {
		r.mu.RUnlock()
		return
	}
	e := r.engines[msg.To]
	r.mu.RUnlock()
	if e == nil {
		return
	}
	e.DeliverMessage(r.shardID, msg)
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

// waitForLeader polls until exactly one live replica reports itself leader
// and returns its replica ID. skip lists replicas that must be ignored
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
// recovering gate raised exactly as snapshotPool.handleRequest raises it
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
func TestRecovering_ClusterElectsLeaderWhileReplicasRecover(t *testing.T) {
	c := newTestCluster(t, 1, 5)

	if c.waitForLeader(t, 15*time.Second) == 0 {
		t.Fatal("no leader elected in the initial cluster")
	}

	// Choose the roles against one leader in one term: two followers are
	// held in snapshot recovery, one stays healthy, and the last is killed
	// alongside the leader. If leadership or the term moves before the
	// kills, choose again: killing a former leader proves no election.
	//
	// Raise the gate only once the cluster is settled: the leader has
	// applied everything it committed, and each replica about to recover
	// has applied the same index with no committed batch in flight. This
	// mirrors the production rule: runRecovery raises the gate only for an
	// install the step worker adopted, which it does only with commitPending
	// clear (installs are deferred while a batch is in flight), and
	// snapshotAdoptionPending withholds extraction until the recovery seeds
	// lastApplied. A recovery therefore never finds a committed batch in
	// flight. Raising the gate on a replica whose step worker had already
	// extracted the leader's first entry parked that batch in the apply gate
	// with commitPending set, which withholds the replica's vote grants, so
	// no quorum could elect a new leader.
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
		if !ok || !rolesSettled(roles, c.replicaState) {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		setGate(roles.recovering, true)
		if !rolesCurrent(roles, c.replicaState) {
			setGate(roles.recovering, false)
			continue
		}
		break
	}
	t.Cleanup(func() { setGate(roles.recovering, false) })

	c.router.kill(roles.leader)
	c.router.kill(roles.alsoKilled)

	newLeader := c.waitForLeader(t, 20*time.Second, roles.leader, roles.alsoKilled)
	if newLeader == 0 {
		t.Fatalf("no new leader elected after leader %d (term %d) was killed while replicas %v were recovering "+
			"(live: healthy %d, recovering %v)", roles.leader, roles.term, roles.recovering, roles.healthy, roles.recovering)
	}
	if newLeader == roles.leader || newLeader == roles.alsoKilled {
		t.Fatalf("new leader %d is a killed replica (leader %d, also killed %d)", newLeader, roles.leader, roles.alsoKilled)
	}
	if st := c.replicaState(newLeader); st.term <= roles.term {
		t.Fatalf("new leader %d leads term %d, not a term after the killed leader's term %d",
			newLeader, st.term, roles.term)
	}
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
// are safe from the test goroutine.
type replicaState struct {
	leaderID      uint64
	term          uint64
	committed     uint64
	applied       uint64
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
// recorded term, has applied everything it committed, and each replica about
// to recover has applied that index with no committed batch in flight.
func rolesSettled(roles clusterRoles, state func(id uint64) replicaState) bool {
	if !rolesCurrent(roles, state) {
		return false
	}
	lst := state(roles.leader)
	if lst.committed == 0 || lst.applied < lst.committed {
		return false
	}
	for _, id := range roles.recovering {
		st := state(id)
		if st.commitPending || st.applied < lst.committed {
			return false
		}
	}
	return true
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

// TestRecovering_RolesSettledRequiresRecordedLeaderAndTerm checks that the
// settlement gate of the recovering-cluster test refuses a moved leader and a
// later term, so that test cannot kill a former leader and count the replica
// that already led as a new election.
func TestRecovering_RolesSettledRequiresRecordedLeaderAndTerm(t *testing.T) {
	roles := chooseRoles([]uint64{5, 3, 1, 4, 2}, 1, 7)
	if roles.leader != 1 || roles.term != 7 || len(roles.recovering) != 2 ||
		roles.recovering[0] != 2 || roles.recovering[1] != 3 || roles.healthy != 4 || roles.alsoKilled != 5 {
		t.Fatalf("chooseRoles = %+v", roles)
	}
	settledState := func(leaderID, term uint64) func(uint64) replicaState {
		return func(id uint64) replicaState {
			return replicaState{leaderID: leaderID, term: term, committed: 10, applied: 10}
		}
	}
	cases := []struct {
		name  string
		state func(uint64) replicaState
		want  bool
	}{
		{"same leader same term", settledState(1, 7), true},
		{"leader moved", settledState(2, 7), false},
		{"leader moved to a later term", settledState(2, 8), false},
		{"same leader later term", settledState(1, 8), false},
	}
	for _, tc := range cases {
		if got := rolesCurrent(roles, tc.state); got != tc.want {
			t.Errorf("%s: rolesCurrent = %v, want %v", tc.name, got, tc.want)
		}
		if got := rolesSettled(roles, tc.state); got != tc.want {
			t.Errorf("%s: rolesSettled = %v, want %v", tc.name, got, tc.want)
		}
	}
	behind := func(id uint64) replicaState {
		st := replicaState{leaderID: 1, term: 7, committed: 10, applied: 10}
		if id == roles.recovering[1] {
			st.applied = 9
		}
		return st
	}
	if rolesSettled(roles, behind) {
		t.Error("rolesSettled = true with a recovering replica behind the leader's commit")
	}
}
