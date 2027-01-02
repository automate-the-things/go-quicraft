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

package quicraft

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/rsm"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// A witness replica on real hosts: two full replicas and one witness over QUIC; the witness votes and acks but applies no user entry.

const witnessReplicaShard uint64 = 1

// witnessReplicaWait bounds each wait of the witness quorum test. A wait
// returns as soon as its condition holds, so the bound is only reached when
// the shard is stuck, not when the host is slow.
const witnessReplicaWait = 2 * time.Minute

// witnessCountingSM counts the user entries (non-empty commands) it applies.
type witnessCountingSM struct {
	mockStateMachine
	applied *atomic.Int64
	lookups *atomic.Int64
}

// Lookup counts the local reads that reach the state machine.
func (s *witnessCountingSM) Lookup(ctx context.Context, query interface{}) (interface{}, error) {
	s.lookups.Add(1)
	return s.mockStateMachine.Lookup(ctx, query)
}

func (s *witnessCountingSM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	for i := range entries {
		if len(entries[i].Cmd) > 0 {
			s.applied.Add(1)
		}
	}
	return s.mockStateMachine.Update(ctx, entries, results)
}

type witnessReplicaNode struct {
	host    *Host
	applied atomic.Int64
	lookups atomic.Int64
}

func (n *witnessReplicaNode) create(_, _ uint64) interface{} {
	return &witnessCountingSM{applied: &n.applied, lookups: &n.lookups}
}

func TestWitnessReplica_KeepsQuorumWithoutApplyingAndTheWitnessLimitHolds(t *testing.T) {
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	nodes := make([]*witnessReplicaNode, 3)
	ids := make(map[uint64]string, 3)
	for i := range nodes {
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  5,
			DeploymentID:    1,
			NoSyncWAL:       true,
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		nodes[i] = &witnessReplicaNode{host: h}
		ids[uint64(i+1)] = h.NodeIdentity()
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			if n.host != nil {
				n.host.Close()
			}
		}
	})

	// Replicas 1 and 2 bootstrap the shard as full voters.
	full := map[uint64]string{1: nodes[0].host.RaftAddress(), 2: nodes[1].host.RaftAddress()}
	fullIDs := map[uint64]string{1: ids[1], 2: ids[2]}
	for i := range 2 {
		scfg := testShardConfig(witnessReplicaShard, uint64(i+1))
		scfg.MemberIdentities = fullIDs
		if err := nodes[i].host.StartShard(full, false, nodes[i].create, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}

	// leader is the index of the full replica leading the shard.
	leader := func() int {
		t.Helper()
		found := -1
		if !waitUntil(witnessReplicaWait, func() bool {
			for i, n := range nodes[:2] {
				if n.host == nil {
					continue
				}
				if info, err := n.host.ShardInfo(witnessReplicaShard); err == nil && info.IsLeader {
					found = i
					return true
				}
			}
			return false
		}) {
			t.Fatal("no full replica became leader")
		}
		return found
	}
	propose := func(tag string) {
		t.Helper()
		var lastErr error
		if waitUntil(witnessReplicaWait, func() bool {
			n := nodes[leader()]
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, lastErr = n.host.SyncPropose(ctx, witnessReplicaShard, []byte(tag))
			return lastErr == nil
		}) {
			return
		}
		t.Fatalf("proposal %q never committed: %v", tag, lastErr)
	}
	// addWitness returns the shard's answer to the add. A leader that has not
	// committed an entry of its term, and a replica that lost the leadership
	// after leader() picked it, refuse correctly without judging the add: the
	// read fails with ErrReadIndexNotReady or ErrNotLeader, the add with
	// ErrNotLeader, ErrRejected or ErrStaleConfigChange. Only these are tried
	// again; any other error, the witness policy's among them, is the answer.
	//
	// An add that failed after its hand-off to raft may still commit, so every
	// attempt reads the membership first: a replica that is in it was added.
	// The add is bound to the ConfigChangeID of that read, so a leader refuses
	// the repeat while the first add is pending (ErrRejected) and when it has
	// committed since the read (ErrStaleConfigChange).
	addWitness := func(replicaID uint64, addr, identity string) error {
		t.Helper()
		var lastErr error
		waitUntil(witnessReplicaWait, func() bool {
			h := nodes[leader()].host
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			m, err := h.SyncGetShardMembership(ctx, witnessReplicaShard)
			if err != nil {
				lastErr = err
				return !errors.Is(err, ErrReadIndexNotReady) && !errors.Is(err, ErrNotLeader)
			}
			if _, added := m.Witnesses[replicaID]; added {
				lastErr = nil
				return true
			}
			// A transport host refuses an add that commits no identity, so the
			// identity-carrying form of SyncRequestAddWitness is the one to use.
			lastErr = h.SyncRequestAddWitnessWithIdentity(ctx, witnessReplicaShard,
				replicaID, addr, identity, m.ConfigChangeID, WithBoundConfigChangeIndex())
			return !MaybeApplied(lastErr) && !errors.Is(lastErr, ErrNotLeader) &&
				!errors.Is(lastErr, ErrRejected) && !errors.Is(lastErr, ErrStaleConfigChange)
		})
		return lastErr
	}

	propose("before-witness")

	// Host 3 joins as the witness, anchored on the two full replicas.
	wcfg := testShardConfig(witnessReplicaShard, 3)
	wcfg.IsWitness = true
	wcfg.MemberIdentities = map[uint64]string{1: ids[1], 2: ids[2], 3: ids[3]}
	if err := nodes[2].host.StartShard(nil, true, nodes[2].create, wcfg); err != nil {
		t.Fatalf("StartShard (witness): %v", err)
	}
	if err := addWitness(3, nodes[2].host.RaftAddress(), ids[3]); err != nil {
		t.Fatalf("adding the witness: %v", err)
	}

	for i := range 5 {
		propose(fmt.Sprintf("with-witness-%d", i))
	}

	// Stop the leading full replica: the survivor needs the witness's vote to
	// become leader and its ack to commit.
	stopped := leaderWithCaughtUpPeer(t, nodes)
	survivor := 1 - stopped
	nodes[stopped].host.Close()
	nodes[stopped].host = nil
	for i := range 5 {
		propose(fmt.Sprintf("one-full-down-%d", i))
	}
	if got := leader(); got != survivor {
		t.Fatalf("leader is replica %d, want the surviving full replica %d", got+1, survivor+1)
	}
	if got := nodes[survivor].applied.Load(); got < 11 {
		t.Fatalf("the surviving full replica applied %d user entries, want at least 11", got)
	}

	// SyncPropose waits only for the proposing full replica to apply, and a
	// witness acks replication apart from its apply worker: wait until the
	// witness has reached the leader's applied index before the zero check.
	leaderInfo, err := nodes[survivor].host.ShardInfo(witnessReplicaShard)
	if err != nil {
		t.Fatalf("ShardInfo (leader): %v", err)
	}
	var witnessApplied uint64
	if !waitUntil(witnessReplicaWait, func() bool {
		wi, werr := nodes[2].host.ShardInfo(witnessReplicaShard)
		if werr != nil {
			return false
		}
		witnessApplied = wi.LastApplied
		return witnessApplied >= leaderInfo.LastApplied
	}) {
		t.Fatalf("the witness applied index %d never reached the leader's %d", witnessApplied, leaderInfo.LastApplied)
	}

	info, err := nodes[2].host.ShardInfo(witnessReplicaShard)
	if err != nil {
		t.Fatalf("ShardInfo (witness): %v", err)
	}
	if !info.IsWitness {
		t.Fatalf("replica 3 does not report itself a witness: %+v", info)
	}
	if got := nodes[2].applied.Load(); got != 0 {
		t.Fatalf("the witness's state machine applied %d user entries, want 0", got)
	}

	requireWitnessRefusesLocalReads(t, nodes[2])
	requireWitnessRefusesSessionCalls(t, nodes[2].host, nodes[survivor].host)

	// Add witnesses until the replicated policy refuses one.
	var addErr error
	for id := uint64(4); id < 10 && addErr == nil; id++ {
		addErr = addWitness(id, fmt.Sprintf("127.0.0.1:%d", 7000+id), testIdentity(id))
	}
	if !errors.Is(addErr, ErrTooManyWitnesses) && !errors.Is(addErr, ErrBreaksFullReplicaMajority) {
		t.Fatalf("adding witnesses ended with %v, want ErrTooManyWitnesses or ErrBreaksFullReplicaMajority", addErr)
	}
}

// leaderWithCaughtUpPeer returns the index of the leading full replica once
// the other full replica has applied every entry the leader has applied.
//
// Two of the three voters commit an entry, so the leader and the witness can
// commit one the other full replica does not hold. If the leader stops then,
// the witness has the newer log and refuses its vote to the survivor, and a
// witness never campaigns: the shard has no leader until the stopped replica
// returns.
func leaderWithCaughtUpPeer(t *testing.T, nodes []*witnessReplicaNode) int {
	t.Helper()
	info := func(i int) (*ShardInfo, error) {
		return engineView(nodes[i].host, witnessReplicaShard)
	}
	read := func(ctx context.Context, i int) error {
		_, err := nodes[i].host.SyncRead(ctx, witnessReplicaShard, "k")
		return err
	}
	lead, applied, err := caughtUpLeader(witnessReplicaWait, info, read)
	if lead < 0 {
		t.Fatalf("no full replica became leader (last error: %v)", err)
	}
	if err != nil {
		t.Fatalf("full replica %d applied index %d, the leader, replica %d, applied %d: the replicas never agreed under one leader (last error: %v)",
			2-lead, applied[1-lead], lead+1, applied[lead], err)
	}
	return lead
}

// engineView returns h's report of the shard with the leader and the term of
// the raft peer. The host's own report takes both from a cached view that the
// engine's listener updates some time after the peer has changed, so it can
// still show a term, or a leadership, that is over.
func engineView(h *Host, shardID uint64) (*ShardInfo, error) {
	v, err := h.ShardInfo(shardID)
	if err != nil {
		return nil, err
	}
	node := h.engine.GetNode(shardID)
	if node == nil {
		return nil, fmt.Errorf("shard %d has no engine node", shardID)
	}
	v.LeaderID, v.Term = node.LeaderAndTerm()
	v.IsLeader = v.LeaderID == v.ReplicaID
	return v, nil
}

// caughtUpLeader chooses between the full replicas 0 and 1: it returns the one
// that leads once the other has applied all the leader had applied after a
// linearizable read, with both applied indexes. info reports a replica's view
// of the shard and read runs the read on it. Nothing is accepted once wait is
// over: no attempt starts then, and one that is still running fails. The error
// is then that of the last attempt, and the replica is -1 if none ever led.
//
// The read returns once the leader has applied an entry of its own term, so
// its applied index then covers all it inherited or appended on its election.
// That holds for the term the read ran in. The term is therefore taken before
// the read, and an attempt counts only if the replica still leads in it after
// the last comparison: a replica that lost the leadership and won it again has
// appended an entry that the applied index may not cover.
func caughtUpLeader(wait time.Duration, info func(replica int) (*ShardInfo, error),
	read func(ctx context.Context, replica int) error) (lead int, applied [2]uint64, err error) {
	deadline := time.Now().Add(wait)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()

	attempt := func() error {
		var term uint64
		found := false
		noLeader := errors.New("no full replica leads the shard")
		for i := range applied {
			v, err := info(i)
			if err != nil {
				noLeader = err
				continue
			}
			if v.IsLeader {
				lead, term, found = i, v.Term, true
				break
			}
		}
		if !found {
			return noLeader
		}
		// leads returns the leader's view while it leads in that term.
		leads := func() (*ShardInfo, error) {
			v, err := info(lead)
			if err != nil {
				return nil, err
			}
			if !v.IsLeader || v.Term != term {
				return nil, fmt.Errorf("replica %d no longer leads in term %d", lead+1, term)
			}
			return v, nil
		}

		rctx, rcancel := context.WithTimeout(ctx, 10*time.Second)
		defer rcancel()
		if err := read(rctx, lead); err != nil {
			return err
		}
		v, err := leads()
		if err != nil {
			return err
		}
		applied[lead] = v.LastApplied

		var stop error
		if !waitUntil(time.Until(deadline), func() bool {
			p, err := info(1 - lead)
			if err != nil {
				stop = err
				return true
			}
			applied[1-lead] = p.LastApplied
			_, stop = leads()
			return stop != nil || p.LastApplied >= applied[lead]
		}) {
			return errors.New("the other full replica stayed behind")
		}
		if stop != nil {
			return stop
		}
		// waitUntil calls its condition before it reads the clock.
		if !time.Now().Before(deadline) {
			return errors.New("the other full replica was seen caught up only after the deadline")
		}
		return nil
	}

	lead = -1
	waitUntil(wait, func() bool {
		if !time.Now().Before(deadline) {
			if err == nil {
				err = errors.New("no attempt started before the deadline")
			}
			return true
		}
		err = attempt()
		return err == nil
	})
	return lead, applied, err
}

// TestCaughtUpLeader_TermChangeStartsANewAttempt checks that a replica that
// wins the leadership again during an attempt is not taken as caught up with
// its peer: its applied index is then still the one of the earlier term, while
// its log holds the first entry of the new one.
func TestCaughtUpLeader_TermChangeStartsANewAttempt(t *testing.T) {
	for _, tc := range []struct {
		name       string
		duringRead bool
	}{
		{"before the read's index is taken", true},
		{"before the peer is compared", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Replica 0 leads in term 3 and both have applied index 10. The
			// election in term 4 appends index 11, which the second read
			// finds applied.
			term, applied, reads := uint64(3), uint64(10), 0
			info := func(i int) (*ShardInfo, error) {
				if i == 1 && !tc.duringRead {
					term = 4
				}
				return &ShardInfo{IsLeader: i == 0, Term: term, LastApplied: applied}, nil
			}
			read := func(context.Context, int) error {
				reads++
				if reads > 1 {
					applied = 11
				} else if tc.duringRead {
					term = 4
				}
				return nil
			}
			lead, got, err := caughtUpLeader(time.Minute, info, read)
			if err != nil {
				t.Fatalf("caughtUpLeader: %v", err)
			}
			if reads != 2 {
				t.Fatalf("the leader was accepted after %d reads, want 2: one per attempt", reads)
			}
			if want := [2]uint64{11, 11}; lead != 0 || got != want {
				t.Fatalf("caughtUpLeader = replica %d, applied %v, want replica 0, applied %v", lead, got, want)
			}
		})
	}
}

// TestCaughtUpLeader_NothingIsAcceptedAfterTheDeadline checks both places
// where caughtUpLeader compares its deadline with the clock: no attempt starts
// once the wait is over, and an attempt whose read used up the wait fails,
// although the replicas agree when it is compared.
func TestCaughtUpLeader_NothingIsAcceptedAfterTheDeadline(t *testing.T) {
	infos, reads := 0, 0
	info := func(i int) (*ShardInfo, error) {
		infos++
		return &ShardInfo{IsLeader: i == 0, Term: 3, LastApplied: 10}, nil
	}
	t.Run("the wait is over before the first attempt", func(t *testing.T) {
		infos, reads = 0, 0
		lead, _, err := caughtUpLeader(-time.Second, info, func(context.Context, int) error {
			reads++
			return nil
		})
		if err == nil || lead != -1 {
			t.Errorf("caughtUpLeader = replica %d, error %v; want replica -1 and an error", lead, err)
		}
		if infos != 0 || reads != 0 {
			t.Errorf("an attempt started after the deadline: %d calls of info and %d of read, want none", infos, reads)
		}
	})
	t.Run("the read ends at the deadline", func(t *testing.T) {
		lead, _, err := caughtUpLeader(time.Second, info, func(ctx context.Context, _ int) error {
			<-ctx.Done()
			return nil
		})
		if err == nil {
			t.Fatalf("caughtUpLeader accepted replica %d after the deadline, want an error", lead)
		}
	})
}

// TestEngineView_LeaderAndTermDoNotWaitForTheHostNotice checks that engineView
// reports the leader and the term the raft peer has, while the host's own view
// still shows the term before the election, with another leader or with none.
// It also checks what that is for: an
// attempt of caughtUpLeader that began in the older term is not accepted, and
// the next one, in the engine's term, is.
func TestEngineView_LeaderAndTermDoNotWaitForTheHostNotice(t *testing.T) {
	h := newTestHost(t)
	if err := h.StartShard(map[uint64]string{autoSnapReplicaID: "127.0.0.1:5000"}, false, testCreateFunc,
		testShardConfig(autoSnapShardID, autoSnapReplicaID)); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	// No report of the election may arrive after the store below. Not
	// waitForLeader: it stores the host's view by hand, with term 0, and the
	// report that the leader is read-ready is then refused.
	waitForLeaderReport(t, h, autoSnapShardID)
	leaderID, term := h.engine.GetNode(autoSnapShardID).LeaderAndTerm()
	if leaderID != autoSnapReplicaID {
		t.Fatalf("the engine reports leader %d in term %d, want replica %d", leaderID, term, autoSnapReplicaID)
	}

	for _, oldLeader := range []uint64{autoSnapReplicaID + 1, 0} {
		h.updateNodeLeader(autoSnapShardID, oldLeader, term-1)
		cached, err := h.ShardInfo(autoSnapShardID)
		if err != nil {
			t.Fatalf("ShardInfo: %v", err)
		}
		if cached.LeaderID != oldLeader || cached.Term != term-1 || cached.IsLeader {
			t.Fatalf("the host's view = leader %d, term %d, IsLeader %v; want the older leader %d, term %d, IsLeader false",
				cached.LeaderID, cached.Term, cached.IsLeader, oldLeader, term-1)
		}
		v, err := engineView(h, autoSnapShardID)
		if err != nil {
			t.Fatalf("engineView: %v", err)
		}
		if v.LeaderID != leaderID || v.Term != term || !v.IsLeader {
			t.Fatalf("host's view with leader %d: engineView = leader %d, term %d, IsLeader %v; want leader %d, term %d, IsLeader true",
				oldLeader, v.LeaderID, v.Term, v.IsLeader, leaderID, term)
		}
	}

	reads := 0
	info := func(i int) (*ShardInfo, error) {
		v, err := engineView(h, autoSnapShardID)
		if err != nil {
			return nil, err
		}
		if i == 1 {
			v.IsLeader = false
		} else if reads == 0 {
			v.Term = term - 1
		}
		return v, nil
	}
	read := func(context.Context, int) error {
		reads++
		return nil
	}
	lead, _, err := caughtUpLeader(witnessReplicaWait, info, read)
	if err != nil {
		t.Fatalf("caughtUpLeader: %v", err)
	}
	if lead != 0 || reads != 2 {
		t.Fatalf("caughtUpLeader = replica %d after %d reads, want replica 0 after 2: one per term", lead, reads)
	}
}

// TestEngineView_LostLeadershipDoesNotWaitForTheHostNotice checks the other
// direction: the host's own view still says that the replica leads, while its
// raft peer does not lead any more. engineView must not report the leadership
// that is over.
func TestEngineView_LostLeadershipDoesNotWaitForTheHostNotice(t *testing.T) {
	c := newTransferCluster(t)
	oldLeader, oldTerm := c.agreedLeader(transferWait)
	h := c.hosts[oldLeader-1]
	node := h.engine.GetNode(transferShard)
	ctx, cancel := context.WithTimeout(context.Background(), 2*transferWait)
	defer cancel()

	// A paused replica takes no step, so the leader and the term read after the
	// pause stay as they are. They must name a successor: the engine reports no
	// new term while it knows no leader before and now, so the wait for the
	// report below could not end. Only the engine's node is paused: of a shard
	// paused by the host, ShardInfo reports no leader.
	var leaderID, term uint64
	namesSuccessor := func() bool {
		leaderID, term = node.LeaderAndTerm()
		return leaderID != 0 && leaderID != oldLeader
	}
	if !waitUntil(transferWait, func() bool {
		if !namesSuccessor() {
			if leaderID == oldLeader {
				_ = h.RequestLeaderTransfer(ctx, transferShard, oldLeader%3+1)
			}
			return false
		}
		if err := h.engine.PauseNode(ctx, node); err != nil {
			t.Fatalf("PauseNode: %v", err)
		}
		if namesSuccessor() {
			return true
		}
		h.engine.ResumeNode(node)
		return false
	}) {
		t.Fatalf("replica %d never gave up the leadership to a successor it knows", oldLeader)
	}
	// No report may arrive after the store below: the last one is that of the
	// pair the peer now keeps.
	ns := testLoadNode(h, transferShard)
	if !waitUntil(transferWait, func() bool {
		id, tm, _, _ := ns.leaderTermReady()
		return id == leaderID && tm == term
	}) {
		t.Fatalf("the host never reported leader %d in term %d", leaderID, term)
	}

	h.updateNodeLeader(transferShard, oldLeader, oldTerm)
	cached, err := h.ShardInfo(transferShard)
	if err != nil {
		t.Fatalf("ShardInfo: %v", err)
	}
	if cached.LeaderID != oldLeader || cached.Term != oldTerm || !cached.IsLeader {
		t.Fatalf("the host's view = leader %d, term %d, IsLeader %v; want leader %d, term %d, IsLeader true",
			cached.LeaderID, cached.Term, cached.IsLeader, oldLeader, oldTerm)
	}
	v, err := engineView(h, transferShard)
	if err != nil {
		t.Fatalf("engineView: %v", err)
	}
	if v.LeaderID != leaderID || v.Term != term || v.IsLeader {
		t.Fatalf("engineView = leader %d, term %d, IsLeader %v; want leader %d, term %d, IsLeader false",
			v.LeaderID, v.Term, v.IsLeader, leaderID, term)
	}
}

// requireWitnessRefusesLocalReads checks that every local read on the running
// witness w returns ErrInvalidOperation without a call to its state machine.
func requireWitnessRefusesLocalReads(t *testing.T, w *witnessReplicaNode) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	before := w.lookups.Load()
	if _, err := w.host.StaleRead(ctx, witnessReplicaShard, "k"); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("StaleRead on a witness = %v, want ErrInvalidOperation", err)
	}
	if _, err := w.host.QueryLocalNode(ctx, witnessReplicaShard, "k"); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("QueryLocalNode on a witness = %v, want ErrInvalidOperation", err)
	}
	if _, release, err := w.host.StaleReadBuf(ctx, witnessReplicaShard, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		release()
		t.Fatalf("StaleReadBuf on a witness = %v, want ErrInvalidOperation", err)
	}
	if _, err := w.host.FollowerRead(ctx, witnessReplicaShard, "k"); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("FollowerRead on a witness = %v, want ErrInvalidOperation", err)
	}
	if got := w.lookups.Load() - before; got != 0 {
		t.Fatalf("the witness's state machine served %d lookups, want 0", got)
	}
}

// requireWitnessRefusesSessionCalls checks that every session call on the
// witness host w returns ErrInvalidOperation at once and that the leader's
// session table is unchanged: without the refusal the entry is forwarded and
// applied on the leader while the caller only times out.
func requireWitnessRefusesSessionCalls(t *testing.T, w, leader *Host) {
	t.Helper()
	ns, err := leader.getNode(witnessReplicaShard)
	if err != nil {
		t.Fatalf("getNode (leader): %v", err)
	}
	before := ns.rsm.Sessions().Count()
	// A short deadline: a call that is forwarded instead of refused fails
	// with a timeout, not ErrInvalidOperation.
	call := func(what string, fn func(ctx context.Context) error) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := fn(ctx); !errors.Is(err, ErrInvalidOperation) {
			t.Fatalf("%s on a witness = %v, want ErrInvalidOperation", what, err)
		}
	}
	call("NewSession", func(ctx context.Context) error {
		_, err := w.NewSession(ctx, witnessReplicaShard)
		return err
	})
	call("NewSessionWithOwner", func(ctx context.Context) error {
		_, err := w.NewSessionWithOwner(ctx, witnessReplicaShard, 7)
		return err
	})
	call("RegisterSession", func(ctx context.Context) error {
		_, err := w.RegisterSession(ctx, NewSession(witnessReplicaShard, 0x5E551))
		return err
	})
	call("CloseSession", func(ctx context.Context) error {
		rs, err := w.CloseSession(ctx, witnessReplicaShard, NewSession(witnessReplicaShard, 0x5E552))
		if rs != nil {
			rs.Release()
		}
		return err
	})
	if got := ns.rsm.Sessions().Count(); got != before {
		t.Fatalf("the leader holds %d sessions after the refused calls, want %d", got, before)
	}
}

// addReplica4AsWitness commits replica 4's admission as a witness through
// whichever voter leads.
func addReplica4AsWitness(t *testing.T, c *observerCluster, n *observerNode) {
	t.Helper()
	admitted := func(id uint64) bool {
		m, err := c.host(id).ShardMembership(observerShard)
		if err != nil || m == nil {
			return false
		}
		_, ok := m.Witnesses[observerID]
		return ok
	}
	var lastErr error
	if !waitUntil(20*time.Second, func() bool {
		id := c.leader()
		if id == 0 {
			return false
		}
		if admitted(id) {
			return true
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		lastErr = c.host(id).SyncRequestAddWitnessWithIdentity(ctx, observerShard, observerID,
			n.addr, c.ids[observerID], 0)
		return lastErr == nil || admitted(id)
	}) {
		t.Fatalf("SyncRequestAddWitnessWithIdentity never committed: %v", lastErr)
	}
}

// startRoleMismatchedReplica starts three voters with k = v committed, adds
// replica 4 as a witness and starts it as a full replica, so its configured
// role disagrees with the membership. It returns the cluster, replica 4's node
// and the shard config replica 4 was started with.
func startRoleMismatchedReplica(t *testing.T) (*observerCluster, *observerNode, config.Config) {
	t.Helper()
	c := newObserverCluster(t)
	c.startVoters()
	c.put("k", "v")

	// Replica 4 is added as a witness but started as a full replica.
	n := c.nodes[observerID-1]
	addReplica4AsWitness(t, c, n)
	scfg := testShardConfig(observerShard, observerID)
	scfg.MemberIdentities = c.voterIdentities()
	if err := n.host.StartShard(nil, true, kv.NewMemoryCreateFunc(), scfg); err != nil {
		t.Fatalf("replica 4 StartShard(join=true): %v", err)
	}
	return c, n, scfg
}

// TestWitnessRoleMismatch_HostRefusesLocalReads runs the role latch on real
// hosts. A full replica the membership lists as a witness refuses every local
// read, and still refuses after its host restarts, because the latch comes
// back from the persisted membership. An observer promoted to voter changes
// role without a witness disagreement, so it serves throughout. Serving again
// once the roles agree needs a membership change no public call makes; the
// raft test TestSyncRaftRemotes_ClearsWitnessRoleMismatchWhenRolesAgree
// covers it.
func TestWitnessRoleMismatch_HostRefusesLocalReads(t *testing.T) {
	t.Run("full replica added as a witness", func(t *testing.T) {
		c, n, scfg := startRoleMismatchedReplica(t)
		requireRoleMismatchRefusesReads(t, n.host)
		requireRoleMismatchRefusesLinearizableReads(t, n.host)

		// Stop the voters, so the restarted replica can only read its role
		// from its own log and snapshot, not relearn it from a peer.
		for id := uint64(1); id <= 3; id++ {
			if err := c.host(id).Close(); err != nil {
				t.Fatalf("Close replica %d: %v", id, err)
			}
			c.nodes[id-1].host = nil
		}

		// Restart replica 4's host on the same directories and address.
		if err := n.host.Close(); err != nil {
			t.Fatalf("Close replica 4: %v", err)
		}
		n.host = nil
		h, err := NewHost(observerHostConfig(n), WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost replica 4 after restart: %v", err)
		}
		n.host = h
		if err := h.StartShard(nil, true, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("replica 4 StartShard after restart: %v", err)
		}
		requireRoleMismatchRefusesReads(t, h)
	})

	t.Run("observer promoted to voter", func(t *testing.T) {
		c := newObserverCluster(t)
		c.startVoters()
		c.put("k", "v")
		c.admitObserver(t.Context(), t)
		obs := c.host(observerID)
		if !waitUntil(20*time.Second, func() bool {
			return observerServes(t, obs) == nil
		}) {
			t.Fatalf("the observer never served k: %v", observerServes(t, obs))
		}

		// Read without pause while the promotion commits and applies.
		stop := make(chan struct{})
		refused := make(chan error, 1)
		readerDone := make(chan struct{})
		go func() {
			defer close(readerDone)
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := observerServes(t, obs); errors.Is(err, ErrInvalidOperation) {
					refused <- err
					return
				}
			}
		}()
		promoted := func(id uint64) bool {
			m, err := c.host(id).ShardMembership(observerShard)
			if err != nil || m == nil {
				return false
			}
			_, ok := m.Nodes[observerID]
			return ok
		}
		var lastErr error
		if !waitUntil(20*time.Second, func() bool {
			id := c.leader()
			if id == 0 {
				return false
			}
			if promoted(id) {
				return true
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			lastErr = c.host(id).SyncRequestAddNodeWithIdentity(ctx, observerShard, observerID,
				obs.RaftAddress(), c.ids[observerID], 0)
			return lastErr == nil || promoted(id)
		}) {
			close(stop)
			<-readerDone
			t.Fatalf("promotion never committed: %v", lastErr)
		}
		if !waitUntil(20*time.Second, func() bool { return promoted(observerID) }) {
			close(stop)
			<-readerDone
			t.Fatal("replica 4 never applied its promotion")
		}
		close(stop)
		<-readerDone
		select {
		case err := <-refused:
			t.Fatalf("the promoted observer refused a local read: %v", err)
		default:
		}
		if err := observerServes(t, obs); err != nil {
			t.Fatalf("the promoted voter does not serve k: %v", err)
		}
	})
}

// requireRoleMismatchRefusesReads waits until h's replica of observerShard
// refuses StaleRead, then requires all four local reads to refuse with
// ErrInvalidOperation.
func requireRoleMismatchRefusesReads(t *testing.T, h *Host) {
	t.Helper()
	var lastErr error
	if !waitUntil(20*time.Second, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, lastErr = h.StaleRead(ctx, observerShard, []byte("k"))
		return errors.Is(lastErr, ErrInvalidOperation)
	}) {
		t.Fatalf("StaleRead on a role-mismatched replica = %v, want ErrInvalidOperation", lastErr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.FollowerRead(ctx, observerShard, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("FollowerRead on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	if _, err := h.StaleRead(ctx, observerShard, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("StaleRead on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	if _, err := h.QueryLocalNode(ctx, observerShard, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("QueryLocalNode on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	if _, release, err := h.StaleReadBuf(ctx, observerShard, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		release()
		t.Fatalf("StaleReadBuf on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
}

// requireRoleMismatchRefusesLinearizableReads requires ReadIndex, SyncRead,
// SyncReadBuf and ShardReadReady on h's role-mismatched replica of observerShard to refuse with
// ErrInvalidOperation. ReadIndex may refuse at submission or complete its
// RequestState with the refusal.
func requireRoleMismatchRefusesLinearizableReads(t *testing.T, h *Host) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rs, err := h.ReadIndex(ctx, observerShard)
	if err == nil {
		select {
		case r := <-rs.ResultC():
			err = r.Err
		case <-ctx.Done():
			err = ctx.Err()
		}
		rs.Release()
	}
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("ReadIndex on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	if _, err := h.SyncRead(ctx, observerShard, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("SyncRead on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	if _, release, err := h.SyncReadBuf(ctx, observerShard, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		release()
		t.Fatalf("SyncReadBuf on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	if _, _, _, err := h.ShardReadReady(observerShard); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("ShardReadReady on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
}

// leaderOf returns the host of the voter leading observerShard, waiting for
// one to report itself leader.
func leaderOf(t *testing.T, c *observerCluster) *Host {
	t.Helper()
	var id uint64
	if !waitUntil(20*time.Second, func() bool {
		id = c.leader()
		return id != 0
	}) {
		t.Fatal("no voter reports itself leader")
	}
	return c.host(id)
}

// TestWitnessRoleMismatch_HostRefusesSessionCalls checks that a full replica
// the membership lists as a witness refuses every session call at once, and
// the leader's session count does not change.
func TestWitnessRoleMismatch_HostRefusesSessionCalls(t *testing.T) {
	c, n, _ := startRoleMismatchedReplica(t)
	requireRoleMismatchRefusesReads(t, n.host)
	// The helper checks the effect: the leader holds as many sessions after
	// the refused calls as before. The applied index is no measure, since an
	// internal entry can move it.
	requireWitnessRefusesSessionCalls(t, n.host, leaderOf(t, c))
}

// TestWitnessRoleMismatch_HostRefusesWrites checks that a full replica the
// membership lists as a witness refuses Propose, SyncPropose and
// ProposeWithSession with ErrInvalidOperation, and the key keeps its value.
func TestWitnessRoleMismatch_HostRefusesWrites(t *testing.T) {
	c, n, _ := startRoleMismatchedReplica(t)
	requireRoleMismatchRefusesReads(t, n.host)
	leader := leaderOf(t, c)
	cmd, err := kv.EncodePut([]byte("k"), []byte("w"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	// A short deadline: a write that is forwarded instead of refused fails
	// with a timeout, not ErrInvalidOperation.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	rs, err := n.host.Propose(ctx, observerShard, cmd)
	if rs != nil {
		rs.Release()
	}
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("Propose on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	if _, err := n.host.SyncPropose(ctx, observerShard, cmd); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("SyncPropose on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	session := newSession(observerShard, 0x5E553, 0)
	session.PrepareForPropose()
	rs, err = n.host.ProposeWithSession(ctx, session, cmd)
	if rs != nil {
		rs.Release()
	}
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("ProposeWithSession on a role-mismatched replica = %v, want ErrInvalidOperation", err)
	}
	// The effect, not the applied index (an internal entry can move it): the
	// key keeps the value it had before the refused writes.
	rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer rcancel()
	got, err := leader.SyncRead(rctx, observerShard, []byte("k"))
	if err != nil {
		t.Fatalf("SyncRead (leader): %v", err)
	}
	if b, ok := got.([]byte); !ok || string(b) != "v" {
		t.Fatalf("the leader reads k = %#v after the refused writes, want \"v\"", got)
	}
}

// observerServes returns nil when FollowerRead, StaleRead, QueryLocalNode
// and StaleReadBuf on h all answer k = v, else the first error.
func observerServes(t *testing.T, h *Host) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	check := func(name string, got any, err error) error {
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if b, ok := got.([]byte); !ok || string(b) != "v" {
			return fmt.Errorf("%s = %#v, want \"v\"", name, got)
		}
		return nil
	}
	v, err := h.FollowerRead(ctx, observerShard, []byte("k"))
	if e := check("FollowerRead", v, err); e != nil {
		return e
	}
	v, err = h.StaleRead(ctx, observerShard, []byte("k"))
	if e := check("StaleRead", v, err); e != nil {
		return e
	}
	v, err = h.QueryLocalNode(ctx, observerShard, []byte("k"))
	if e := check("QueryLocalNode", v, err); e != nil {
		return e
	}
	buf, release, err := h.StaleReadBuf(ctx, observerShard, []byte("k"))
	defer release()
	return check("StaleReadBuf", buf, err)
}

// sessionPosition is what a refused session call must leave unchanged.
type sessionPosition struct {
	series, respondedTo uint64
	validForProposal    bool
}

func positionOf(s *Session) sessionPosition {
	return sessionPosition{s.SeriesID(), s.RespondedTo(), s.ValidForProposal(s.ShardID())}
}

// proposingSession is a registered session on shard 1 that has completed two
// proposals and been answered up to the first.
func proposingSession() *Session {
	s := newSession(1, 0x5E551, 0)
	s.PrepareForPropose()
	s.ProposalCompleted()
	s.SetRespondedTo(SeriesIDFirstProposal)
	s.ProposalCompleted()
	return s
}

// TestRegisterSession_WitnessRefusalKeepsSession checks that RegisterSession
// on a witness refuses before it touches the caller's session: the series,
// the responded-to position and ValidForProposal are as they were.
func TestRegisterSession_WitnessRefusalKeepsSession(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	testLoadNode(h, 1).cfg.IsWitness = true

	s := proposingSession()
	before := positionOf(s)
	if !before.validForProposal {
		t.Fatalf("fixture: the session is not valid for a proposal: %+v", before)
	}
	if _, err := h.RegisterSession(context.Background(), s); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("RegisterSession on a witness = %v, want ErrInvalidOperation", err)
	}
	if got := positionOf(s); got != before {
		t.Fatalf("session after a refused RegisterSession = %+v, want %+v", got, before)
	}
}

// TestCloseSession_WitnessRefusalKeepsSession is the CloseSession half of
// TestRegisterSession_WitnessRefusalKeepsSession.
func TestCloseSession_WitnessRefusalKeepsSession(t *testing.T) {
	h := newTestHost(t)
	addTestNodeState(h, 1, 1)
	testLoadNode(h, 1).cfg.IsWitness = true

	s := proposingSession()
	before := positionOf(s)
	if !before.validForProposal {
		t.Fatalf("fixture: the session is not valid for a proposal: %+v", before)
	}
	rs, err := h.CloseSession(context.Background(), 1, s)
	if rs != nil {
		rs.Release()
	}
	if !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("CloseSession on a witness = %v, want ErrInvalidOperation", err)
	}
	if got := positionOf(s); got != before {
		t.Fatalf("session after a refused CloseSession = %+v, want %+v", got, before)
	}
}

// TestStaleRead_RoleMismatchRefusedBeforeEngineLoad checks that a start whose
// recovered membership lists the full replica as a witness refuses local
// reads from the moment its nodeState is published, not only once the engine
// has loaded the node: the start is held in SaveBootstrap, which runs between
// the two.
func TestStaleRead_RoleMismatchRefusedBeforeEngineLoad(t *testing.T) {
	inner := memdb.New()
	// A snapshot record without a file: the membership is recovered from it
	// and the state machine has nothing to restore.
	if err := inner.SaveSnapshot(1, 1, logdb.Snapshot{
		Index: 10,
		Term:  1,
		Membership: logdb.Membership{
			ConfigChangeID: 5,
			Addresses:      map[uint64]string{2: "127.0.0.1:5002", 3: "127.0.0.1:5003"},
			Witnesses:      map[uint64]string{1: "127.0.0.1:5000"},
		},
	}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	db := &bootstrapGateLogDB{
		LogDB:   inner,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	h, err := NewHost(testHostConfig(t), WithLogDB(db), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	var released atomic.Bool
	releaseStart := func() {
		if released.CompareAndSwap(false, true) {
			close(db.release)
		}
	}
	t.Cleanup(func() {
		releaseStart()
		h.Close()
	})

	startErr := make(chan error, 1)
	go func() {
		startErr <- h.StartShard(nil, true, testCreateFunc, testShardConfig(1, 1))
	}()
	select {
	case <-db.entered:
	case err := <-startErr:
		t.Fatalf("StartShard returned %v before SaveBootstrap", err)
	case <-time.After(30 * time.Second):
		t.Fatal("StartShard did not reach SaveBootstrap")
	}
	if h.engine.GetNode(1) != nil {
		t.Fatal("fixture: the engine holds the node before SaveBootstrap returned")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := h.StaleRead(ctx, 1, "k"); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("StaleRead before LoadNode = %v, want ErrInvalidOperation", err)
	}
	if _, err := h.QueryLocalNode(ctx, 1, "k"); !errors.Is(err, ErrInvalidOperation) {
		t.Fatalf("QueryLocalNode before LoadNode = %v, want ErrInvalidOperation", err)
	}
	if _, release, err := h.StaleReadBuf(ctx, 1, []byte("k")); !errors.Is(err, ErrInvalidOperation) {
		release()
		t.Fatalf("StaleReadBuf before LoadNode = %v, want ErrInvalidOperation", err)
	}

	releaseStart()
	select {
	case err := <-startErr:
		if err != nil {
			t.Fatalf("StartShard: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("StartShard did not return after SaveBootstrap was released")
	}
}

// lookupGateSM is a state machine whose Lookup counts its callers and then
// waits until release is closed or the read's context ends.
type lookupGateSM struct {
	mockStateMachine
	entered *atomic.Int64
	release <-chan struct{}
}

func (s *lookupGateSM) Lookup(ctx context.Context, query interface{}) (interface{}, error) {
	s.entered.Add(1)
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.mockStateMachine.Lookup(ctx, query)
}

// TestLocalReads_RoleMismatchDuringLookupRefused checks that a local read
// whose lookup was overtaken by the membership naming the replica a witness
// drops the answer. Replica 4 starts as a full replica before the membership
// lists it, so the reads pass the role check and wait in the lookup; then
// its admission as a witness commits and the replica latches the mismatch;
// then the lookups return, and every read must refuse.
func TestLocalReads_RoleMismatchDuringLookupRefused(t *testing.T) {
	c := newObserverCluster(t)
	c.startVoters()
	c.put("k", "v")
	n := c.nodes[observerID-1]

	var entered atomic.Int64
	release := make(chan struct{})
	var released atomic.Bool
	releaseLookups := func() {
		if released.CompareAndSwap(false, true) {
			close(release)
		}
	}
	t.Cleanup(releaseLookups)
	create := func(_, _ uint64) interface{} {
		return &lookupGateSM{entered: &entered, release: release}
	}
	scfg := testShardConfig(observerShard, observerID)
	scfg.MemberIdentities = c.voterIdentities()
	if err := n.host.StartShard(nil, true, create, scfg); err != nil {
		t.Fatalf("replica 4 StartShard(join=true): %v", err)
	}
	ns, err := n.host.getNode(observerShard)
	if err != nil {
		t.Fatalf("getNode (replica 4): %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	reads := map[string]func() error{
		"StaleRead": func() error {
			_, err := n.host.StaleRead(ctx, observerShard, []byte("k"))
			return err
		},
		"QueryLocalNode": func() error {
			_, err := n.host.QueryLocalNode(ctx, observerShard, []byte("k"))
			return err
		},
		"StaleReadBuf": func() error {
			_, rel, err := n.host.StaleReadBuf(ctx, observerShard, []byte("k"))
			rel()
			return err
		},
	}
	type outcome struct {
		name string
		err  error
	}
	done := make(chan outcome, len(reads))
	for name, read := range reads {
		go func() { done <- outcome{name, read()} }()
	}
	if !waitUntil(20*time.Second, func() bool { return entered.Load() == int64(len(reads)) }) {
		t.Fatalf("%d of %d reads reached the lookup", entered.Load(), len(reads))
	}
	if n.host.roleMismatch(ns) {
		t.Fatal("fixture: replica 4 reports a role mismatch before its admission")
	}

	addReplica4AsWitness(t, c, n)
	if !waitUntil(20*time.Second, func() bool { return n.host.roleMismatch(ns) }) {
		t.Fatal("replica 4 never latched the role mismatch of its admission as a witness")
	}
	releaseLookups()
	for range reads {
		select {
		case o := <-done:
			if !errors.Is(o.err, ErrInvalidOperation) {
				t.Errorf("%s across the role change = %v, want ErrInvalidOperation", o.name, o.err)
			}
		case <-time.After(30 * time.Second):
			t.Fatal("a read did not return after its lookup was released")
		}
	}
}

// roleMoveSM answers every lookup with "v" and counts the lookups. onLookup,
// when set, runs inside the lookup, before it answers.
type roleMoveSM struct {
	mockStateMachine
	lookups  atomic.Int64
	onLookup func()
}

func (s *roleMoveSM) enter() {
	s.lookups.Add(1)
	if s.onLookup != nil {
		s.onLookup()
	}
}

func (s *roleMoveSM) Lookup(_ context.Context, _ interface{}) (interface{}, error) {
	s.enter()
	return []byte("v"), nil
}

// roleMoveBufSM adds the pooled byte lookup of sm.NALookupInto.
type roleMoveBufSM struct {
	roleMoveSM
}

func (s *roleMoveBufSM) BytesLookup(_ []byte) ([]byte, error) {
	s.enter()
	return []byte("v"), nil
}

func (s *roleMoveBufSM) BytesLookupInto(_, dst []byte) ([]byte, error) {
	s.enter()
	return append(dst[:0], 'v'), nil
}

var _ sm.NALookupInto = (*roleMoveBufSM)(nil)

// roleSubstitute is a node state for replica 1 of shard 1 with its own state
// machine and Peer, stored in place of the running one. Its Peer starts in a
// membership that names replica 1 a full replica; toWitness delivers it a
// snapshot whose membership names replica 1 a witness, which latches the role
// mismatch.
type roleSubstitute struct {
	ns   *nodeState
	sm   *roleMoveSM
	peer *raft.Peer
}

func newRoleSubstitute(t *testing.T, orig *nodeState, smv interface{}, base *roleMoveSM) *roleSubstitute {
	t.Helper()
	lr := logdb.NewLogReader(1, 1, memdb.New())
	if err := lr.ApplySnapshot(proto.Snapshot{Index: 1, Term: 1, Membership: proto.Membership{
		Addresses: map[uint64]string{1: "127.0.0.1:5000", 2: "127.0.0.1:5002"},
	}}); err != nil {
		t.Fatalf("ApplySnapshot: %v", err)
	}
	cfg := orig.cfg
	peer, err := raft.NewPeer(cfg, lr, nil)
	if err != nil {
		t.Fatalf("NewPeer: %v", err)
	}
	if peer.RoleMismatch() {
		t.Fatal("fixture: the substitute Peer reports a role mismatch before the witness snapshot")
	}
	create := func(uint64, uint64) interface{} { return smv }
	machine, err := rsm.NewStateMachine(1, 1, create, t.TempDir(),
		configSessionPolicy(cfg), peer.SessionPolicy, cfg.ZeroCopyEntryCmd)
	if err != nil {
		t.Fatalf("NewStateMachine: %v", err)
	}
	ns := &nodeState{
		shardID:      1,
		replicaID:    1,
		cfg:          cfg,
		nodes:        map[uint64]string{1: "127.0.0.1:5000"},
		pendingReads: make(map[uint64]*pendingRead),
		requestPool:  NewRequestStatePool(),
		openStopper:  make(chan struct{}),
		rsm:          machine,
		peer:         peer,
	}
	// FollowerRead finds the substitute caught up with the running shard.
	ns.lastApplied.Store(^uint64(0) >> 1)
	ns.health.Store(uint32(ShardHealthy))
	return &roleSubstitute{ns: ns, sm: base, peer: peer}
}

// toWitness moves the substitute's Peer to a membership that names replica 1
// a witness. It reports false if the Peer did not latch the mismatch.
func (r *roleSubstitute) toWitness() bool {
	_ = r.peer.Handle(proto.Message{
		Type:   proto.InstallSnapshot,
		Origin: proto.OriginLocal,
		From:   2,
		To:     1,
		Term:   2,
		Snapshot: proto.Snapshot{Index: 10, Term: 2, Membership: proto.Membership{
			ConfigChangeID: 9,
			Addresses:      map[uint64]string{2: "127.0.0.1:5002"},
			Witnesses:      map[uint64]string{1: "127.0.0.1:5000"},
		}},
	})
	return r.peer.RoleMismatch()
}

// TestLocalReads_RoleMismatchOfSubstituteRefused checks the role checks of
// the read paths against a node state whose Peer is in a mismatched role
// (case a: the read is refused and the lookup never runs) or is moved into
// one by the lookup itself (case b: the answer is dropped). SyncRead and
// SyncReadBuf register their read index on the substitute, and in case a its
// Peer changes role only once that index is applied, in syncReadLookupHook, so
// that the check before the lookup is the one that refuses them. StaleReadBuf
// and FollowerRead find the Peer in the mismatched role from the start.
func TestLocalReads_RoleMismatchOfSubstituteRefused(t *testing.T) {
	h := newTestHost(t)
	scfg := testShardConfig(1, 1)
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, scfg); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	waitForLeader(t, h, 1)
	orig, err := h.getNode(1)
	if err != nil {
		t.Fatalf("getNode: %v", err)
	}
	restore := func() { h.nodes.Store(uint64(1), orig) }
	// Registered after newTestHost's Close, so it runs before it.
	t.Cleanup(restore)
	t.Cleanup(func() { syncReadLookupHook.Store(nil) })

	type read struct {
		name    string
		pooled  bool
		viaHook bool
		call    func(ctx context.Context) (interface{}, error)
	}
	// bufValue keeps a nil slice an untyped nil: a nil []byte inside an
	// interface is not nil.
	bufValue := func(b []byte) interface{} {
		if b == nil {
			return nil
		}
		return b
	}
	reads := []read{
		{"SyncRead", false, true, func(ctx context.Context) (interface{}, error) {
			return h.SyncRead(ctx, 1, []byte("k"))
		}},
		{"SyncReadBuf", true, true, func(ctx context.Context) (interface{}, error) {
			b, rel, err := h.SyncReadBuf(ctx, 1, []byte("k"))
			rel()
			return bufValue(b), err
		}},
		{"StaleReadBuf", true, false, func(ctx context.Context) (interface{}, error) {
			b, rel, err := h.StaleReadBuf(ctx, 1, []byte("k"))
			rel()
			return bufValue(b), err
		}},
		{"FollowerRead", false, false, func(ctx context.Context) (interface{}, error) {
			return h.FollowerRead(ctx, 1, []byte("k"))
		}},
	}
	for _, rd := range reads {
		for _, moved := range []bool{false, true} {
			name := rd.name + "/mismatched"
			if moved {
				name = rd.name + "/moved-by-lookup"
			}
			t.Run(name, func(t *testing.T) {
				var sub *roleSubstitute
				if rd.pooled {
					bsm := &roleMoveBufSM{}
					sub = newRoleSubstitute(t, orig, bsm, &bsm.roleMoveSM)
				} else {
					rsmv := &roleMoveSM{}
					sub = newRoleSubstitute(t, orig, rsmv, rsmv)
				}
				var latched atomic.Bool
				if moved {
					sub.sm.onLookup = func() { latched.Store(sub.toWitness()) }
				} else if rd.viaHook {
					toWitness := func() { latched.Store(sub.toWitness()) }
					syncReadLookupHook.Store(&toWitness)
					defer syncReadLookupHook.Store(nil)
				} else {
					latched.Store(sub.toWitness())
				}
				h.nodes.Store(uint64(1), sub.ns)
				defer restore()

				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				v, err := rd.call(ctx)
				if !errors.Is(err, ErrInvalidOperation) {
					t.Fatalf("%s = %v, want ErrInvalidOperation", name, err)
				}
				if v != nil {
					t.Fatalf("%s returned %v with the refusal, want nil", name, v)
				}
				lookups := sub.sm.lookups.Load()
				if moved && lookups == 0 {
					t.Fatalf("%s never ran the lookup that moves the role", name)
				}
				if !latched.Load() {
					t.Fatal("fixture: the substitute Peer did not latch the witness membership")
				}
				if !moved && lookups != 0 {
					t.Fatalf("%s ran %d lookups on a replica in a mismatched role, want 0", name, lookups)
				}
			})
		}
	}
}
