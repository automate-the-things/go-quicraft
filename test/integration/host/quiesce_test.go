//go:build integration

package host_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/jeremyhahn/go-quicraft/test/applyorder"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

const quiesceShard uint64 = 917

// quiesceElectionTimeout is one election timeout in wall-clock time; the
// quiesce thresholds in docs/raft-consensus/engineering.md section 10 are
// multiples of it.
const quiesceElectionTimeout = time.Duration(testElectionRTT) * raftTick

// quiesceLivenessInterval is the leader's liveness-probe period under
// quiesce: 10 election timeouts.
const quiesceLivenessInterval = 10 * quiesceElectionTimeout

// quiesceIdle is the idle window each phase waits: 12 election timeouts,
// past the 10 that put the shard into quiesce.
const quiesceIdle = 12 * quiesceElectionTimeout

// quiesceLog records the election events one Host reports for the shard.
type quiesceLog struct {
	mu        sync.Mutex
	campaigns []config.EventShardInfo
	leaders   []config.LeaderInfo
}

func (l *quiesceLog) listener() *config.EventListener {
	return &config.EventListener{
		OnCampaignLaunched: func(i config.EventShardInfo) {
			if i.ShardID != quiesceShard {
				return
			}
			l.mu.Lock()
			l.campaigns = append(l.campaigns, i)
			l.mu.Unlock()
		},
		OnLeaderUpdated: func(i config.LeaderInfo) {
			if i.ShardID != quiesceShard {
				return
			}
			l.mu.Lock()
			l.leaders = append(l.leaders, i)
			l.mu.Unlock()
		},
	}
}

// counts returns how many campaigns and leader updates were recorded.
func (l *quiesceLog) counts() (campaigns, leaders int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.campaigns), len(l.leaders)
}

// since returns the campaigns and leader updates recorded after the given
// counts.
func (l *quiesceLog) since(campaigns, leaders int) ([]config.EventShardInfo, []config.LeaderInfo) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]config.EventShardInfo(nil), l.campaigns[campaigns:]...),
		append([]config.LeaderInfo(nil), l.leaders[leaders:]...)
}

// newQuiesceCluster builds a three-Host cluster like newTestCluster, with
// each Host reporting election events into its own quiesceLog.
func newQuiesceCluster(t *testing.T, logs []*quiesceLog, ms []*quiesceMetrics) *testCluster {
	t.Helper()
	applyorder.Assert(t)

	n := len(logs)
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, n)
	addrs := make([]string, n)
	hosts := make([]*quicraft.Host, n)
	dirs := make([]string, n)
	for i := range n {
		cfg := testHostConfig(t, kernelAddr, leaves[i])
		cfg.EventListener = logs[i].listener()
		dirs[i] = cfg.NodeHostDir
		h, err := quicraft.NewHost(cfg, quicraft.WithoutEncryption(), quicraft.WithMetrics(ms[i]))
		if err != nil {
			for j := 0; j < i; j++ {
				hosts[j].Close()
			}
			t.Fatalf("NewHost[%d] failed: %v", i, err)
		}
		addrs[i] = h.RaftAddress()
		hosts[i] = h
	}
	return &testCluster{
		hosts:        hosts,
		addrs:        addrs,
		stopped:      make([]atomic.Bool, n),
		nodeHostDirs: dirs,
		ca:           ca,
		leaves:       leaves,
		ids:          nodeIdentities(hosts),
		t:            t,
	}
}

// quiesceSnapshot is every log's counts at one instant.
func quiesceSnapshot(logs []*quiesceLog) [][2]int {
	out := make([][2]int, len(logs))
	for i, l := range logs {
		c, ld := l.counts()
		out[i] = [2]int{c, ld}
	}
	return out
}

// quiesceMetrics counts, for quiesceShard on one host, the Quiesce messages
// its transport sent and the Heartbeat and Quiesce messages it received.
// They are the observable signals of quiesce: a leader entering quiesce
// broadcasts Quiesce, and while quiesced it heartbeats only once per
// liveness interval instead of every heartbeat RTT. Heartbeats are counted
// on receipt: the transport's heartbeat fast path (sendHeartbeatBatch) does
// not report its sends to IncMessagesSent, while the receive path reports
// every request of every frame.
type quiesceMetrics struct {
	quicraft.NoOpMetricsCollector
	heartbeatsReceived atomic.Uint64
	quiesceSent        atomic.Uint64
	quiesceReceived    atomic.Uint64

	mu       sync.Mutex
	arrivals []quiesceCadence // one per Quiesce received, in order
}

// quiesceCadence is a heartbeat count and the time it was taken.
type quiesceCadence struct {
	start time.Time
	count uint64
}

// IncMessagesSent counts the shard's Quiesce sends.
func (m *quiesceMetrics) IncMessagesSent(shardID, _ uint64, msgType uint64) {
	if shardID == quiesceShard && msgType == proto.Quiesce {
		m.quiesceSent.Add(1)
	}
}

// IncMessagesReceived counts the shard's Heartbeat and Quiesce receipts and
// records the heartbeat count at each Quiesce.
func (m *quiesceMetrics) IncMessagesReceived(shardID, _ uint64, msgType uint64) {
	if shardID != quiesceShard {
		return
	}
	switch msgType {
	case proto.Heartbeat:
		m.heartbeatsReceived.Add(1)
	case proto.Quiesce:
		// The arrival is recorded first, so a reader that sees the counter
		// finds it.
		m.mu.Lock()
		defer m.mu.Unlock()
		m.arrivals = append(m.arrivals, quiesceCadence{start: time.Now(), count: m.heartbeatsReceived.Load()})
		m.quiesceReceived.Add(1)
	}
}

// quiesceArrival returns the first Quiesce received after a snapshot that
// counted n of them, or false when there is none.
func (m *quiesceMetrics) quiesceArrival(n uint64) (quiesceCadence, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n >= uint64(len(m.arrivals)) {
		return quiesceCadence{}, false
	}
	return m.arrivals[n], true
}

// quiesceCounts is a point-in-time copy of every host's quiesceMetrics.
type quiesceCounts struct {
	heartbeatsReceived, quiesceSent, quiesceReceived []uint64
}

func quiesceMetricsSnapshot(ms []*quiesceMetrics) quiesceCounts {
	out := quiesceCounts{
		heartbeatsReceived: make([]uint64, len(ms)),
		quiesceSent:        make([]uint64, len(ms)),
		quiesceReceived:    make([]uint64, len(ms)),
	}
	for i, m := range ms {
		out.heartbeatsReceived[i] = m.heartbeatsReceived.Load()
		out.quiesceSent[i] = m.quiesceSent.Load()
		out.quiesceReceived[i] = m.quiesceReceived.Load()
	}
	return out
}

// assertActiveCadence checks the heartbeat counter sees an active leader's
// heartbeats: over one election timeout each live follower receives at
// least half of the testElectionRTT heartbeats due (one per tick). It makes
// the suppressed-cadence checks below meaningful: a counter that never saw
// heartbeats would pass them vacuously.
func assertActiveCadence(t *testing.T, c *testCluster, ms []*quiesceMetrics, leaderIdx int) {
	t.Helper()
	before := quiesceMetricsSnapshot(ms)
	time.Sleep(quiesceElectionTimeout)
	after := quiesceMetricsSnapshot(ms)
	want := testElectionRTT / 2
	for _, i := range c.liveNodeIndexes() {
		if i == leaderIdx {
			continue
		}
		if got := after.heartbeatsReceived[i] - before.heartbeatsReceived[i]; got < want {
			t.Fatalf("active: follower host[%d] received %d heartbeats in %v, want at least %d",
				i, got, quiesceElectionTimeout, want)
		}
	}
}

// quiesceCadenceWindow is how long each follower's heartbeats must stay
// suppressed for assertQuiesced once the leader has broadcast Quiesce. An active leader
// heartbeats each follower every heartbeat RTT (one tick), about
// 3*testElectionRTT heartbeats per follower in the window; a quiesced leader
// sends one liveness probe per follower per quiesceLivenessInterval, which is
// longer than the window, so at most one per follower falls inside it.
const quiesceCadenceWindow = 3 * quiesceElectionTimeout

// quiesceEntryRounds is how many heartbeat rounds a leader sends on the tick it
// enters quiesce (tickLeader in pkg/internal/raft): the normal round, due every
// tick at the default HeartbeatRTT, and the entry round after Quiesce.
const quiesceEntryRounds = 2

// quiesceMaxHeartbeats is the most heartbeats a follower may receive in the
// time elapsed since its Quiesce arrived: the entry tick's rounds, which can
// arrive after Quiesce, and the liveness probes, one per
// quiesceLivenessInterval. A span holds at most one probe more than the whole
// intervals in it; the leader entered quiesce an unknown time before the span
// began, so that one is allowed.
func quiesceMaxHeartbeats(elapsed time.Duration) uint64 {
	return quiesceEntryRounds + uint64(elapsed/quiesceLivenessInterval) + 1
}

// assertQuiesced waits until the shard has entered quiesce since snap and
// then checks the heartbeat cadence is suppressed. Entry is observed as the
// leader sending a Quiesce message to every live follower and every live
// follower receiving one; suppression as every live follower receiving at
// most one heartbeat over a full quiesceCadenceWindow, within
// quiesceLivenessInterval of entry. Until then no follower may receive more
// than quiesceMaxHeartbeats from the moment its Quiesce arrives, so a leader
// that goes on with its normal cadence for a while fails even if it falls
// silent in time. With Quiesce off, or its configuration
// not reaching the raft layer, no Quiesce message is ever sent and the first
// wait fails.
func assertQuiesced(t *testing.T, c *testCluster, ms []*quiesceMetrics, snap quiesceCounts, leaderIdx int, phase string) {
	t.Helper()
	live := c.liveNodeIndexes()
	followers := 0
	for _, i := range live {
		if i != leaderIdx {
			followers++
		}
	}
	// entered holds each follower's heartbeat count when its first Quiesce
	// since snap arrived. It never restarts.
	entered := make(map[int]quiesceCadence, followers)
	waitForConditionDiag(t, quiesceIdle+quiesceCadenceWindow,
		phase+": the leader broadcasts Quiesce and every live follower receives it",
		func() bool {
			for _, i := range live {
				if i == leaderIdx {
					continue
				}
				if arrival, ok := ms[i].quiesceArrival(snap.quiesceReceived[i]); ok {
					entered[i] = arrival
				}
			}
			return len(entered) == followers &&
				ms[leaderIdx].quiesceSent.Load()-snap.quiesceSent[leaderIdx] >= uint64(followers)
		},
		func() string {
			return fmt.Sprintf("now %+v, since %+v\n%s",
				quiesceMetricsSnapshot(ms), snap, shardStateDump(c, quiesceShard))
		},
	)
	// On its entry tick the leader sends its normal heartbeat round, Quiesce,
	// and one more heartbeat round. Heartbeats travel on their own stream, so
	// Quiesce can be counted before both, and nothing marks their arrival.
	// Each follower's window therefore starts again whenever a second
	// heartbeat lands in it. One is allowed: a liveness probe may fall in it.
	// The restarts forget what they discard; entered bounds the total.
	windows := make(map[int]quiesceCadence, followers)
	restart := func(i int) {
		// The count is read first, so no heartbeat after start is missed.
		count := ms[i].heartbeatsReceived.Load()
		windows[i] = quiesceCadence{start: time.Now(), count: count}
	}
	for _, i := range live {
		if i != leaderIdx {
			restart(i)
		}
	}
	waitForConditionDiag(t, quiesceLivenessInterval,
		fmt.Sprintf("%s: heartbeat cadence suppressed: every live follower receives at most 1 heartbeat from the quiesced leader over %v",
			phase, quiesceCadenceWindow),
		func() bool {
			quiet := true
			for i, e := range entered {
				got := ms[i].heartbeatsReceived.Load() - e.count
				elapsed := time.Since(e.start)
				if limit := quiesceMaxHeartbeats(elapsed); got > limit {
					t.Fatalf("%s: follower host[%d] received %d heartbeats in the %v after its Quiesce, want at most %d (%d entry rounds and the liveness probes)\n%s",
						phase, i, got, elapsed, limit, quiesceEntryRounds, shardStateDump(c, quiesceShard))
				}
			}
			for i, w := range windows {
				age := time.Since(w.start)
				if ms[i].heartbeatsReceived.Load()-w.count > 1 {
					restart(i)
					quiet = false
				} else if age < quiesceCadenceWindow {
					quiet = false
				}
			}
			return quiet
		},
		func() string {
			var b strings.Builder
			for _, i := range live {
				if w, ok := windows[i]; ok {
					fmt.Fprintf(&b, "follower host[%d]: %d heartbeats in its current window of %v\n",
						i, ms[i].heartbeatsReceived.Load()-w.count, time.Since(w.start))
				}
			}
			return b.String() + shardStateDump(c, quiesceShard)
		},
	)
	t.Logf("%s: quiesce entered; heartbeat cadence suppressed over %v", phase, quiesceCadenceWindow)
}

// idleQuiesced keeps the shard idle for at least quiesceIdle from start and
// asserts it entered quiesce during that time.
func idleQuiesced(t *testing.T, c *testCluster, ms []*quiesceMetrics, leaderIdx int, phase string) {
	t.Helper()
	start := time.Now()
	assertQuiesced(t, c, ms, quiesceMetricsSnapshot(ms), leaderIdx, phase)
	if rest := quiesceIdle - time.Since(start); rest > 0 {
		time.Sleep(rest)
	}
}

// quiesceFollowerElectionTimeout is the election timeout a quiesced
// follower runs on: three liveness intervals (quiesceElectionTimeout in
// pkg/internal/raft). A follower that hears nothing for this long campaigns.
const quiesceFollowerElectionTimeout = 3 * quiesceLivenessInterval

// quiesceProbeSpan is how long assertProbed keeps the quiesced shard idle:
// past the followers' extended election timeout, so only the leader's
// liveness probes keep them from campaigning.
const quiesceProbeSpan = quiesceFollowerElectionTimeout + 2*quiesceElectionTimeout

// assertProbed keeps the already-quiesced shard idle for quiesceProbeSpan
// and asserts the leader keeps it alive with liveness probes: it sends a
// heartbeat to every live follower at least once per liveness interval
// (and no more than about that), and every live follower receives them.
// Leadership stability over the span is left to assertQuietSince on a
// snapshot taken before it. A leader that never sends quiesced liveness
// probes fails here, and its followers campaign before the span ends.
func assertProbed(t *testing.T, c *testCluster, ms []*quiesceMetrics, leaderIdx int, phase string) {
	t.Helper()
	snap := quiesceMetricsSnapshot(ms)
	time.Sleep(quiesceProbeSpan)
	now := quiesceMetricsSnapshot(ms)
	// The span holds at least floor(span/interval) whole liveness
	// intervals, and at most one more probe round than that.
	rounds := uint64(quiesceProbeSpan / quiesceLivenessInterval)
	for _, i := range c.liveNodeIndexes() {
		if i == leaderIdx {
			continue
		}
		if got := now.heartbeatsReceived[i] - snap.heartbeatsReceived[i]; got < rounds || got > rounds+1 {
			t.Fatalf("%s: follower host[%d] received %d heartbeats from the quiesced leader in %v, want %d..%d (one liveness probe per %v)",
				phase, i, got, quiesceProbeSpan, rounds, rounds+1, quiesceLivenessInterval)
		}
	}
	t.Logf("%s: every follower received the quiesced leader's liveness probes over %v", phase, quiesceProbeSpan)
}

// assertQuietSince fails if any live Host launched a campaign or saw a
// leader change since snap, or if a live Host does not report leaderID.
func assertQuietSince(t *testing.T, c *testCluster, logs []*quiesceLog, snap [][2]int, leaderID uint64, phase string) {
	t.Helper()
	for _, i := range c.liveNodeIndexes() {
		campaigns, leaders := logs[i].since(snap[i][0], snap[i][1])
		if len(campaigns) != 0 {
			t.Errorf("%s: host[%d] launched %d campaign(s) while idle: %+v", phase, i, len(campaigns), campaigns)
		}
		for _, l := range leaders {
			if l.LeaderID != leaderID {
				t.Errorf("%s: host[%d] saw leader change to %d (term %d) while idle; leader was %d",
					phase, i, l.LeaderID, l.Term, leaderID)
			}
		}
		info, err := c.hosts[i].ShardInfo(quiesceShard)
		if err != nil {
			t.Errorf("%s: host[%d] ShardInfo: %v", phase, i, err)
			continue
		}
		if info.LeaderID != leaderID {
			t.Errorf("%s: host[%d] reports leader %d, want %d", phase, i, info.LeaderID, leaderID)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

// proposeWithin proposes key=value through host idx and waits until every
// live replica applies it, failing past budget measured from the call.
func proposeWithin(t *testing.T, c *testCluster, idx int, key, value string, budget time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()
	//quicraft:direct-propose the caller names the leader it just observed
	rs, err := c.hosts[idx].Propose(ctx, quiesceShard, applyorder.EncodeKVPut(key, value))
	if err != nil {
		t.Fatalf("Propose(%s) through host[%d]: %v", key, idx, err)
	}
	rs.Release()
	live := c.liveNodeIndexes()
	waitForConditionDiag(t, budget-time.Since(start),
		fmt.Sprintf("%s=%s applied on every live replica", key, value),
		func() bool {
			for _, i := range live {
				m := resolveStateMachine(c, c.trackers, quiesceShard, i)
				if m == nil {
					return false
				}
				if v, ok := m.Get(key); !ok || v != value {
					return false
				}
			}
			return true
		},
		func() string { return shardStateDump(c, quiesceShard) },
	)
	return time.Since(start)
}

// TestQuiesce_IdleShardKeepsLeaderAndWakes drives the documented Quiesce
// behaviour on three Hosts over the real QUIC transport: an idle shard
// keeps its leader without elections, wakes on the next proposal and read,
// and a quiesced follower still elects a new leader when the leader dies.
// TestQuiesceMetrics_BaselineIsTakenWhenQuiesceArrives checks that each
// Quiesce keeps the heartbeat count of its own arrival, whatever arrives
// before it is read.
func TestQuiesceMetrics_BaselineIsTakenWhenQuiesceArrives(t *testing.T) {
	m := &quiesceMetrics{}
	receive := func(shardID, msgType uint64, n int) {
		for range n {
			m.IncMessagesReceived(shardID, 1, msgType)
		}
	}
	receive(quiesceShard, proto.Heartbeat, 3)
	receive(quiesceShard, proto.Quiesce, 1)
	receive(quiesceShard, proto.Heartbeat, 2)
	receive(quiesceShard+1, proto.Quiesce, 1) // another shard's: no arrival
	receive(quiesceShard, proto.Quiesce, 1)
	receive(quiesceShard, proto.Heartbeat, 1)

	for n, want := range []uint64{3, 5} {
		got, ok := m.quiesceArrival(uint64(n))
		if !ok || got.count != want || got.start.IsZero() {
			t.Errorf("quiesceArrival(%d) = %+v, %v, want count %d and its arrival time", n, got, ok, want)
		}
	}
	if got, ok := m.quiesceArrival(2); ok {
		t.Errorf("quiesceArrival(2) = %+v, want none: two Quiesce messages of the shard arrived", got)
	}
	if got := m.heartbeatsReceived.Load(); got != 6 {
		t.Errorf("heartbeatsReceived = %d, want 6", got)
	}
	if got := m.quiesceReceived.Load(); got != 2 {
		t.Errorf("quiesceReceived = %d, want 2", got)
	}
}

func TestQuiesce_IdleShardKeepsLeaderAndWakes(t *testing.T) {
	logs := []*quiesceLog{{}, {}, {}}
	ms := []*quiesceMetrics{{}, {}, {}}
	c := newQuiesceCluster(t, logs, ms)
	defer c.close()

	c.startShardWithConfig(quiesceShard, func(shardID, replicaID uint64) config.Config {
		cfg := testShardConfig(shardID, replicaID)
		cfg.Quiesce = true
		return cfg
	})

	c.waitForClusterLeader(quiesceShard, leaderElectionTimeout)
	for i := range 10 {
		proposeAndWait(t, c, c.trackers, quiesceShard, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	waitForReplication(t, c, c.trackers, quiesceShard, "k9", "v9", defaultTimeout)
	leaderIdx := c.findLeader(quiesceShard)
	if leaderIdx < 0 {
		t.Fatal("no leader after the initial proposals")
	}
	leaderID := uint64(leaderIdx + 1)
	waitForCondition(t, defaultTimeout, "every host reports the same leader", func() bool {
		for _, i := range c.liveNodeIndexes() {
			info, err := c.hosts[i].ShardInfo(quiesceShard)
			if err != nil || info.LeaderID != leaderID {
				return false
			}
		}
		return true
	})

	// While active, every follower receives a heartbeat per tick.
	assertActiveCadence(t, c, ms, leaderIdx)

	// (a) Idle for 12 election timeouts: the shard enters quiesce. It then
	// stays idle past the followers' extended election timeout, kept alive
	// only by the leader's liveness probes: no campaign, same leader
	// throughout.
	snap := quiesceSnapshot(logs)
	idleQuiesced(t, c, ms, leaderIdx, "(a) idle")
	assertProbed(t, c, ms, leaderIdx, "(a) idle")
	assertQuietSince(t, c, logs, snap, leaderID, "(a) idle")
	t.Logf("(a) idle %v: no campaign, leader %d on every host", quiesceIdle+quiesceProbeSpan, leaderID)

	// (b) A proposal after the idle period applies everywhere within 5
	// election timeouts.
	took := proposeWithin(t, c, leaderIdx, "wake", "1", 5*quiesceElectionTimeout)
	t.Logf("(b) proposal after idle applied on all replicas in %v", took)

	// (c) After a further idle period a SyncRead on the leader returns the
	// last write.
	snap = quiesceSnapshot(logs)
	idleQuiesced(t, c, ms, leaderIdx, "(c) idle")
	assertQuietSince(t, c, logs, snap, leaderID, "(c) idle")
	start := time.Now()
	got := readFromLeader(t, c, quiesceShard, "wake", 5*quiesceElectionTimeout)
	if got != "1" {
		t.Fatalf("(c) SyncRead after idle = %v, want 1", got)
	}
	t.Logf("(c) SyncRead after idle returned the last write in %v", time.Since(start))

	// (d) Idle again, then stop the leader: the survivors elect a new leader
	// within 4 liveness intervals and it serves a proposal.
	snap = quiesceSnapshot(logs)
	idleQuiesced(t, c, ms, leaderIdx, "(d) idle")
	assertQuietSince(t, c, logs, snap, leaderID, "(d) idle")
	stopped := time.Now()
	c.stopNode(leaderIdx)
	budget := 4 * quiesceLivenessInterval
	newIdx := -1
	waitForConditionDiag(t, budget, "survivors elect a new leader", func() bool {
		newIdx = c.findLeader(quiesceShard)
		return newIdx >= 0 && newIdx != leaderIdx
	}, func() string { return shardStateDump(c, quiesceShard) })
	t.Logf("(d) host[%d] elected after the leader stopped in %v (budget %v)",
		newIdx, time.Since(stopped), budget)
	took = proposeWithin(t, c, newIdx, "after-failover", "2", 5*quiesceElectionTimeout)
	t.Logf("(d) proposal through the new leader applied on both survivors in %v", took)
}
