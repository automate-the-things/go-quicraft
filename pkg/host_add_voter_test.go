// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package quicraft

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

// addVoterWait bounds every wait of the tests in this file.
const addVoterWait = 60 * time.Second

// ackAs hands the leader of shardID on h the response of replicaID, which says
// that it stored the log through index.
func ackAs(h *Host, shardID, replicaID, index uint64) {
	node := h.engine.GetNode(shardID)
	if node == nil || node.Peer() == nil {
		return
	}
	peer := node.Peer()
	h.engine.DeliverMessage(shardID, proto.Message{
		Type: proto.ReplicateResp, ShardID: shardID, From: replicaID, To: peer.LeaderID(),
		Term: peer.Term(), LogIndex: index,
	})
}

// standInReplica answers the leader of shardID on h, a host without a
// transport, as a running replicaID that stores every committed entry at once,
// so that an add of replicaID as a voter is promoted. The returned stop ends
// it: from then on the replica is one that does not run.
func standInReplica(t *testing.T, h *Host, shardID, replicaID uint64) (stop func()) {
	t.Helper()
	done, ended := make(chan struct{}), make(chan struct{})
	stop = sync.OnceFunc(func() {
		close(done)
		<-ended
	})
	t.Cleanup(stop)
	go func() {
		defer close(ended)
		for {
			select {
			case <-done:
				return
			case <-time.After(200 * time.Microsecond):
			}
			if node := h.engine.GetNode(shardID); node != nil {
				ackAs(h, shardID, replicaID, node.CommittedIndex())
			}
		}
	}()
	return stop
}

// addAbsentVoter makes replicaID a voter of shardID on h, a host without a
// transport, and leaves it not running.
func addAbsentVoter(ctx context.Context, t *testing.T, h *Host, shardID, replicaID uint64, addr string) {
	t.Helper()
	stop := standInReplica(t, h, shardID, replicaID)
	defer stop()
	for {
		err := h.SyncRequestAddNode(ctx, shardID, replicaID, addr, 0)
		if err == nil {
			return
		}
		// The ticks of a loaded machine can outrun the stand-in.
		if !errors.Is(err, ErrCatchUp) {
			t.Fatalf("SyncRequestAddNode(%d): %v", replicaID, err)
		}
	}
}

// addVoterCluster is three hosts, connected over the real transport, whose
// election timeout is long enough to tell a server that does not answer from
// one that a loaded machine holds up.
type addVoterCluster struct{ *removeDataCluster }

func newAddVoterCluster(t *testing.T) *addVoterCluster {
	t.Helper()
	return &addVoterCluster{newRemoveDataClusterWith(t, nil)}
}

func (c *addVoterCluster) config(replicaID uint64) config.Config {
	scfg := c.shardConfig(replicaID)
	scfg.ElectionRTT, scfg.HeartbeatRTT = 100, 10
	return scfg
}

// startFounders starts replicas 1 to n, on hosts 0 to n-1, as the voters of the
// shard and returns once they serve.
func (c *addVoterCluster) startFounders(ctx context.Context, n int) {
	c.t.Helper()
	members := map[uint64]string{}
	var live []int
	for i := range n {
		members[uint64(i+1)] = c.addrs[i]
		live = append(live, i)
	}
	for i := range n {
		scfg := c.config(uint64(i + 1))
		for id := range scfg.MemberIdentities {
			if _, founder := members[id]; !founder {
				delete(scfg.MemberIdentities, id)
			}
		}
		if err := c.hosts[i].StartShard(members, false, kv.NewMemoryCreateFunc(), scfg); err != nil {
			c.t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	c.waitServing(ctx, live)
}

// join starts the replica of host i as a joining one.
func (c *addVoterCluster) join(i int) {
	c.t.Helper()
	if err := c.hosts[i].StartShard(nil, true, kv.NewMemoryCreateFunc(), c.config(uint64(i+1))); err != nil {
		c.t.Fatalf("StartShard(join) on host %d: %v", i, err)
	}
}

// add adds the replica of host i as a voter through host lead.
func (c *addVoterCluster) add(ctx context.Context, lead, i int) error {
	return c.hosts[lead].SyncRequestAddNodeWithIdentity(ctx, removeDataShard, uint64(i+1),
		c.addrs[i], c.hosts[i].NodeIdentity(), 0)
}

// untilCaughtUp makes add, a call that adds a voter, again for as long as the
// leader gives up on the new server, which a loaded machine can hold up. The
// call goes on from the observer, as the documentation says.
func untilCaughtUp(ctx context.Context, add func() error) error {
	for {
		err := add()
		if !errors.Is(err, ErrCatchUp) || ctx.Err() != nil {
			return err
		}
	}
}

// addUntilCaughtUp is add for a test that is not about a catch-up that gives up.
func (c *addVoterCluster) addUntilCaughtUp(ctx context.Context, lead, i int) error {
	return untilCaughtUp(ctx, func() error { return c.add(ctx, lead, i) })
}

// requestAdd is add without the wait. It returns once the replica is an
// observer.
func (c *addVoterCluster) requestAdd(ctx context.Context, lead, i int) *RequestState {
	c.t.Helper()
	rs, err := c.hosts[lead].RequestAddNodeWithIdentity(ctx, removeDataShard, uint64(i+1),
		c.addrs[i], c.hosts[i].NodeIdentity(), 0)
	if err != nil {
		c.t.Fatalf("RequestAddNodeWithIdentity(%d): %v", i+1, err)
	}
	c.t.Cleanup(rs.Release)
	awaitLocalMembership(ctx, c.t, c.hosts[lead], removeDataShard, isObserver(uint64(i+1)))
	return rs
}

func isObserver(id uint64) func(*Membership) bool {
	return func(m *Membership) bool {
		_, observer := m.Observers[id]
		_, voter := m.Nodes[id]
		return observer && !voter
	}
}

func isVoter(id uint64) func(*Membership) bool {
	return func(m *Membership) bool {
		_, observer := m.Observers[id]
		_, voter := m.Nodes[id]
		return voter && !observer
	}
}

// requireRole fails unless the membership h holds satisfies role now.
func requireRole(t *testing.T, h *Host, role func(*Membership) bool, what string) {
	t.Helper()
	m, err := h.ShardMembership(removeDataShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	if !role(m) {
		t.Fatalf("%s: voters %v, observers %v, removed %v", what, m.Nodes, m.Observers, m.Removed)
	}
}

// requireDefinite fails unless err matches want and says that the call added no
// voter.
func requireDefinite(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) || MaybeApplied(err) {
		t.Fatalf("the add = %v (MaybeApplied %v), want %v and MaybeApplied false", err, MaybeApplied(err), want)
	}
}

// resultOf waits for the outcome of rs.
func resultOf(ctx context.Context, t *testing.T, rs *RequestState) error {
	t.Helper()
	select {
	case res := <-rs.ResultC():
		return res.Err
	case <-ctx.Done():
		t.Fatalf("the add did not end: %v", ctx.Err())
		return nil
	}
}

// TestAddNode_NewServerIsNonVotingUntilCaughtUp adds a voter to a shard with
// one voter and holds it behind the log. The shard goes on committing without
// it, because it is an observer, and it is a voter once it has the log.
func TestAddNode_NewServerIsNonVotingUntilCaughtUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	h := startLoneVoter(t)
	const behind = 20
	for range behind {
		if _, err := h.SyncPropose(ctx, 1, []byte("before")); err != nil {
			t.Fatalf("SyncPropose before the add: %v", err)
		}
	}

	rs, err := h.RequestAddNode(ctx, 1, 2, "127.0.0.1:6002", 0)
	if err != nil {
		t.Fatalf("RequestAddNode: %v", err)
	}
	defer rs.Release()
	awaitLocalMembership(ctx, t, h, 1, isObserver(2))
	for index := range uint64(behind) {
		ackAs(h, 1, 2, index+1)
		if _, err := h.SyncPropose(ctx, 1, []byte("during")); err != nil {
			t.Fatalf("SyncPropose while the new server lacks the log: %v", err)
		}
		requireRole(t, h, isObserver(2), "the new server lacks the log")
	}
	select {
	case res := <-rs.ResultC():
		t.Fatalf("the add ended (%v) while the new server lacked the log", res.Err)
	default:
	}

	stop := standInReplica(t, h, 1, 2)
	if err := resultOf(ctx, t, rs); err != nil {
		t.Fatalf("the add of a caught-up server: %v", err)
	}
	requireRole(t, h, isVoter(2), "after the add")
	stop()
	short, cancelShort := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelShort()
	if _, err := h.SyncPropose(short, 1, []byte("after")); err == nil {
		t.Fatal("a proposal committed without the second of two voters")
	}
}

// panicOnceHandler is an application's log handler that panics at the first
// record with message and drops everything else.
type panicOnceHandler struct {
	slog.Handler
	message string
	fired   *atomic.Bool
	hold    func() // called before the panic, unless nil
}

func (h panicOnceHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h panicOnceHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.message && h.fired.CompareAndSwap(false, true) {
		if h.hold != nil {
			h.hold()
		}
		panic("the log handler panics")
	}
	return nil
}

// TestAddNode_StepWorkerUnwindsAfterThePromotion makes the application's log
// handler panic once the promotion is registered and in the log. The request
// ends, and so does Host.Close, which waits for the call.
func TestAddNode_StepWorkerUnwindsAfterThePromotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	var fired atomic.Bool
	installDefaultLogger(t, panicOnceHandler{
		Handler: slog.DiscardHandler,
		message: "new server caught up, promoting it to a voter",
		fired:   &fired,
	})
	h := startLoneVoter(t)
	standInReplica(t, h, 1, 2)
	rs, err := h.RequestAddNode(ctx, 1, 2, "127.0.0.1:6002", 0)
	if err != nil {
		t.Fatalf("RequestAddNode: %v", err)
	}
	defer rs.Release()
	// The entry is in the log, so a refusal must not be a definite one.
	if err := resultOf(ctx, t, rs); err != nil && !MaybeApplied(err) {
		t.Fatalf("the add = %v, want success or an error that may be applied", err)
	}
	if !fired.Load() {
		t.Fatal("the step worker did not unwind")
	}

	closed := make(chan error, 1)
	go func() { closed <- h.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Close still waits for the add")
	}
}

// TestAddNode_StepWorkerUnwindsAsTheHostCloses makes the same panic come when
// Host.Close is about to stop the engine. The step worker is not started again,
// so no later tick reports the end of the catch-up: only the unwinding does.
func TestAddNode_StepWorkerUnwindsAsTheHostCloses(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	var fired atomic.Bool
	reached, release := make(chan struct{}), make(chan struct{})
	installDefaultLogger(t, panicOnceHandler{
		Handler: slog.DiscardHandler,
		message: "new server caught up, promoting it to a voter",
		fired:   &fired,
		hold: func() {
			close(reached)
			<-release
		},
	})
	h := startLoneVoter(t)
	standInReplica(t, h, 1, 2)
	rs, err := h.RequestAddNode(ctx, 1, 2, "127.0.0.1:6002", 0)
	if err != nil {
		close(release)
		t.Fatalf("RequestAddNode: %v", err)
	}
	defer rs.Release()
	select {
	case <-reached:
	case <-ctx.Done():
		close(release)
		t.Fatal("the promotion was not logged")
	}

	closed := make(chan error, 1)
	go func() { closed <- h.Close() }()
	// Close stops the engine right after the sweeper, well within the delay
	// before a step worker is started again.
	select {
	case <-h.sweepDone:
		close(release)
	case <-ctx.Done():
		close(release)
		t.Fatal("Close did not get as far as the engine")
	}
	select {
	case err := <-closed:
		// The held step worker outlasts the drain.
		if err != nil && !errors.Is(err, ErrShutdownTimeout) {
			t.Fatalf("Close: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Close still waits for the add")
	}
	// The entry is in the log, so a refusal must not be a definite one.
	if err := resultOf(ctx, t, rs); err != nil && !MaybeApplied(err) {
		t.Fatalf("the add = %v, want success or an error that may be applied", err)
	}
}

// TestAddNode_SingleVoterKeepsItsLeadWhileItAddsASecond adds a second voter to
// a shard that takes writes. Its one voter leads the same term throughout.
func TestAddNode_SingleVoterKeepsItsLeadWhileItAddsASecond(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	c := newAddVoterCluster(t)
	c.startFounders(ctx, 1)
	before, err := c.hosts[0].ShardInfo(removeDataShard)
	if err != nil {
		t.Fatalf("ShardInfo: %v", err)
	}
	c.join(1)

	added := make(chan error, 1)
	go func() { added <- c.addUntilCaughtUp(ctx, 0, 1) }()
	cmd, err := kv.EncodePut([]byte("key"), []byte("value"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	for running := true; running; {
		select {
		case err := <-added:
			if err != nil {
				t.Fatalf("the add of a second voter: %v", err)
			}
			running = false
		default:
		}
		if _, err := c.hosts[0].SyncPropose(ctx, removeDataShard, cmd); err != nil {
			t.Fatalf("SyncPropose while the second voter is added: %v", err)
		}
	}
	after, err := c.hosts[0].ShardInfo(removeDataShard)
	if err != nil {
		t.Fatalf("ShardInfo: %v", err)
	}
	if !after.IsLeader || after.Term != before.Term {
		t.Fatalf("leads %v in term %d after the add, want the lead of term %d kept", after.IsLeader, after.Term, before.Term)
	}
	requireRole(t, c.hosts[0], isVoter(2), "after the add")
}

// TestAddNode_LeaderRestartsDuringCatchUp stops the leader while it waits for a
// new server. The call ends without a voter, the restarted leader promotes
// nothing on its own, and a second call completes the add.
func TestAddNode_LeaderRestartsDuringCatchUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	c := newAddVoterCluster(t)
	c.startFounders(ctx, 1)
	rs := c.requestAdd(ctx, 0, 1)

	if err := c.hosts[0].StopShard(removeDataShard); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	requireDefinite(t, resultOf(ctx, t, rs), ErrAborted)
	c.startFounders(ctx, 1)
	c.join(1)
	// The new server has the log now, and still nobody asked for a voter.
	c.waitApplied(ctx, 1, 0)
	requireRole(t, c.hosts[0], isObserver(2), "after the restart of the leader")

	if err := c.addUntilCaughtUp(ctx, 0, 1); err != nil {
		t.Fatalf("the second add: %v", err)
	}
	requireRole(t, c.hosts[0], isVoter(2), "after the second add")
}

// waitApplied returns once host i has applied everything host lead has.
func (c *addVoterCluster) waitApplied(ctx context.Context, i, lead int) {
	c.t.Helper()
	want, err := c.hosts[lead].ShardInfo(removeDataShard)
	if err != nil {
		c.t.Fatalf("ShardInfo[%d]: %v", lead, err)
	}
	for {
		got, err := c.hosts[i].ShardInfo(removeDataShard)
		if err == nil && got.LastApplied >= want.LastApplied {
			return
		}
		c.pollTick(ctx, "a replica to apply the leader's log", err)
	}
}

// TestAddNode_ServerNotRunningGivesUpAndIsNoVoter adds a server that does not
// run. The call says so, the server is an observer, and the shard goes on with
// the one voter it had.
func TestAddNode_ServerNotRunningGivesUpAndIsNoVoter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	c := newAddVoterCluster(t)
	c.startFounders(ctx, 1)

	err := c.add(ctx, 0, 1)
	requireDefinite(t, err, ErrCatchUp)
	var gaveUp *CatchUpError
	if !errors.As(err, &gaveUp) || gaveUp.ShardID != removeDataShard || gaveUp.ReplicaID != 2 || !gaveUp.NoProgress {
		t.Fatalf("the add = %+v, want a CatchUpError of replica 2 without progress", err)
	}
	requireRole(t, c.hosts[0], isObserver(2), "after the add gave up")
	c.waitServing(ctx, []int{0})
}

// TestAddNode_SecondCallGoesOnFromTheObserver adds a server that does not run,
// starts it, and adds it again: the second call has only the promotion to
// commit.
func TestAddNode_SecondCallGoesOnFromTheObserver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	c := newAddVoterCluster(t)
	c.startFounders(ctx, 1)
	requireDefinite(t, c.add(ctx, 0, 1), ErrCatchUp)
	c.join(1)
	joined, err := c.hosts[0].ShardMembership(removeDataShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}

	// The index of the join is current, so a second join would be the change
	// it guards and would be refused as a duplicate.
	// A catch-up that gives up changes no configuration, so the index stays good.
	err = untilCaughtUp(ctx, func() error {
		return c.hosts[0].SyncRequestAddNodeWithIdentity(ctx, removeDataShard, 2, c.addrs[1],
			c.hosts[1].NodeIdentity(), joined.ConfigChangeID)
	})
	if err != nil {
		t.Fatalf("the second add: %v", err)
	}
	requireRole(t, c.hosts[0], isVoter(2), "after the second add")
	c.waitServing(ctx, []int{0, 1})
}

// TestAddNode_RemovedDuringCatchUpStaysRemoved removes a server while the
// leader catches it up. The call ends, and the server is no member.
func TestAddNode_RemovedDuringCatchUpStaysRemoved(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	c := newAddVoterCluster(t)
	c.startFounders(ctx, 1)
	rs := c.requestAdd(ctx, 0, 1)

	if err := c.hosts[0].SyncRequestRemoveNode(ctx, removeDataShard, 2, 0); err != nil {
		t.Fatalf("SyncRequestRemoveNode: %v", err)
	}
	if err := resultOf(ctx, t, rs); err == nil || MaybeApplied(err) {
		t.Fatalf("the add of a removed server = %v, want a definite error", err)
	}
	removed := func(m *Membership) bool {
		_, gone := m.Removed[2]
		return gone && !isVoter(2)(m) && !isObserver(2)(m)
	}
	requireRole(t, c.hosts[0], removed, "after the removal")
	if err := c.add(ctx, 0, 1); err == nil {
		t.Fatal("a second add of a removed server succeeded")
	}
	requireRole(t, c.hosts[0], removed, "after the second add")
	c.waitServing(ctx, []int{0})
}

// TestAddNode_StaleConfigChangeIndexAddsNothing gives the call an index that is
// no longer current: the server is not even an observer after it. The current
// index is good for the whole call, although the join moves it on.
func TestAddNode_StaleConfigChangeIndexAddsNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	c := newAddVoterCluster(t)
	c.startFounders(ctx, 1)
	h := c.hosts[0]
	for id, addr := range map[uint64]string{7: "127.0.0.1:6007", 8: "127.0.0.1:6008"} {
		if err := h.SyncRequestAddObserverWithIdentity(ctx, removeDataShard, id, addr, testIdentity(id), 0); err != nil {
			t.Fatalf("SyncRequestAddObserverWithIdentity(%d): %v", id, err)
		}
	}
	before, err := h.ShardMembership(removeDataShard)
	if err != nil {
		t.Fatalf("ShardMembership: %v", err)
	}
	c.join(1)

	addAt := func(index uint64) error {
		return h.SyncRequestAddNodeWithIdentity(ctx, removeDataShard, 2, c.addrs[1], c.hosts[1].NodeIdentity(), index)
	}
	requireDefinite(t, addAt(before.ConfigChangeID-1), ErrStaleConfigChange)
	requireRole(t, h, func(m *Membership) bool {
		return m.ConfigChangeID == before.ConfigChangeID && sameRoles(m, before)
	}, "after the refused add")

	index := before.ConfigChangeID
	if err := untilCaughtUp(ctx, func() error {
		err := addAt(index)
		if errors.Is(err, ErrCatchUp) {
			// The join of the call moved the index on; the next call names the
			// current one.
			now, readErr := h.ShardMembership(removeDataShard)
			if readErr != nil {
				return readErr
			}
			index = now.ConfigChangeID
		}
		return err
	}); err != nil {
		t.Fatalf("the add at the current index: %v", err)
	}
	requireRole(t, h, isVoter(2), "after the add")
}

// leadsReady reports whether replica 1 leads shard 1 on h and has committed an
// entry of its term. The leader refuses every membership change before that, so
// being elected is not enough for a test that asks for one.
func leadsReady(h *Host) bool {
	leader, _, ready, err := h.ShardReadReady(1)
	return err == nil && ready && leader == 1
}

// startLoneVoter starts shard 1 with one voter on a host without a transport.
// Its election timeout is long, so a server that does not answer is waited for.
// A leader steps down that long after a second voter stops answering, so a test
// that needs it for longer keeps the stand-in of that voter running.
func startLoneVoter(t *testing.T) *Host {
	t.Helper()
	h := newTestHost(t)
	scfg := testShardConfig(1, 1)
	scfg.ElectionRTT, scfg.HeartbeatRTT = 1000, 100
	if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, scfg); err != nil {
		t.Fatalf("StartShard: %v", err)
	}
	if !waitUntil(addVoterWait, func() bool { return leadsReady(h) }) {
		t.Fatal("the shard has no leader that takes a membership change")
	}
	return h
}

// TestAddNode_PromotionKeepsTheGuard promotes a replica that already is an
// observer. The promotion is the first change of the call, so the caller's
// index guards it until it is appended: a change that commits during the
// catch-up refuses it.
func TestAddNode_PromotionKeepsTheGuard(t *testing.T) {
	const addr = "127.0.0.1:6002"
	for _, tc := range []struct {
		name string
		// request asks for the promotion at the configuration read before it and
		// returns the index it named.
		request func(ctx context.Context, t *testing.T, h *Host, current uint64) (*RequestState, uint64, error)
	}{
		{"index above 0", func(ctx context.Context, _ *testing.T, h *Host, current uint64) (*RequestState, uint64, error) {
			rs, err := h.RequestAddNode(ctx, 1, 2, addr, current)
			return rs, current, err
		}},
		{"bound index 0", func(ctx context.Context, t *testing.T, h *Host, _ uint64) (*RequestState, uint64, error) {
			// The add of the observer moved the index on, so the call enters
			// after the check that would refuse it at once.
			ns, err := h.getNode(1)
			if err != nil {
				t.Fatalf("getNode: %v", err)
			}
			rs, err := h.startVoterAdd(ctx, ns, h.engine.GetNode(1), proto.ConfigChange{
				Type: proto.AddNode, ReplicaID: 2, Address: addr, MustMatchConfigChangeID: true,
			}, nextRequestKey(), func() {}, false)
			return rs, 0, err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
			defer cancel()
			h := startLoneVoter(t)
			if err := h.SyncRequestAddObserver(ctx, 1, 2, addr, 0); err != nil {
				t.Fatalf("SyncRequestAddObserver(2): %v", err)
			}
			before := awaitLocalMembership(ctx, t, h, 1, isObserver(2))
			rs, index, err := tc.request(ctx, t, h, before.ConfigChangeID)
			if err != nil {
				t.Fatalf("the request of the promotion: %v", err)
			}
			defer rs.Release()

			if err := h.SyncRequestAddObserver(ctx, 1, 3, "127.0.0.1:6003", 0); err != nil {
				t.Fatalf("SyncRequestAddObserver(3): %v", err)
			}
			after := awaitLocalMembership(ctx, t, h, 1, isObserver(3))
			standInReplica(t, h, 1, 2)

			err = resultOf(ctx, t, rs)
			requireDefinite(t, err, ErrStaleConfigChange)
			var stale *StaleConfigChangeError
			if !errors.As(err, &stale) || stale.ShardID != 1 ||
				stale.Expected != after.ConfigChangeID || stale.Got != index {
				t.Fatalf("the promotion = %#v, want shard 1, Expected %d and Got %d", err, after.ConfigChangeID, index)
			}
			requireRole(t, h, func(m *Membership) bool {
				return m.ConfigChangeID == after.ConfigChangeID && sameRoles(m, after)
			}, "after the refused promotion")

			// At the current index the same call goes on from the observer.
			if err := h.SyncRequestAddNode(ctx, 1, 2, addr, after.ConfigChangeID); err != nil {
				t.Fatalf("the promotion at the current index: %v", err)
			}
			requireRole(t, h, isVoter(2), "after the promotion")
		})
	}
}

// TestAddNode_BoundIndexZeroIsGoodForTheWholeCall adds the first voter to a
// shard without a config change: the join of the call moves the index on and
// does not refuse its own promotion.
func TestAddNode_BoundIndexZeroIsGoodForTheWholeCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	h := startLoneVoter(t)
	standInReplica(t, h, 1, 2)
	if err := h.SyncRequestAddNode(ctx, 1, 2, "127.0.0.1:6002", 0, WithBoundConfigChangeIndex()); err != nil {
		t.Fatalf("the first add at the bound index 0: %v", err)
	}
	requireRole(t, h, isVoter(2), "after the add")
}

// TestAddNode_PromotionWithAnotherIdentityIsRefused names another server under
// the replica ID of a running observer. The observer would complete the
// catch-up for it, so the call is refused before.
func TestAddNode_PromotionWithAnotherIdentityIsRefused(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	const addr = "127.0.0.1:6002"
	h := startLoneVoter(t)
	if err := h.SyncRequestAddObserverWithIdentity(ctx, 1, 2, addr, testIdentity(2), 0); err != nil {
		t.Fatalf("SyncRequestAddObserverWithIdentity: %v", err)
	}
	before := awaitLocalMembership(ctx, t, h, 1, isObserver(2))
	standInReplica(t, h, 1, 2)

	rs, err := h.RequestAddNodeWithIdentity(ctx, 1, 2, addr, testIdentity(9), 0)
	if err == nil {
		defer rs.Release()
		t.Fatalf("the promotion was accepted and came to %v", resultOf(ctx, t, rs))
	}
	requireDefinite(t, err, ErrNodeAlreadyExists)
	requireRole(t, h, func(m *Membership) bool {
		return m.ConfigChangeID == before.ConfigChangeID && sameRoles(m, before) &&
			m.Identities[2] == testIdentity(2)
	}, "after the refused promotion")

	if err := h.SyncRequestAddNodeWithIdentity(ctx, 1, 2, addr, testIdentity(2), 0); err != nil {
		t.Fatalf("the promotion with the observer's identity: %v", err)
	}
	requireRole(t, h, isVoter(2), "after the promotion")
}

// TestAddNode_NewVoterVotesAtOnce adds a third voter and stops the leader. The
// two that are left need each other's vote to elect one.
func TestAddNode_NewVoterVotesAtOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), addVoterWait)
	defer cancel()
	c := newAddVoterCluster(t)
	c.startFounders(ctx, 2)
	c.join(2)
	lead := c.leaderCtx(ctx, []int{0, 1})
	if err := c.addUntilCaughtUp(ctx, lead, 2); err != nil {
		t.Fatalf("the add of a third voter: %v", err)
	}
	// A membership change takes effect on a replica when it learns that the
	// change is committed. Before that, replica 3 is an observer to them.
	for _, i := range []int{1 - lead, 2} {
		awaitLocalMembership(ctx, t, c.hosts[i], removeDataShard, isVoter(3))
	}
	if err := c.hosts[lead].StopShard(removeDataShard); err != nil {
		t.Fatalf("StopShard: %v", err)
	}
	c.waitServing(ctx, []int{1 - lead, 2})
}
