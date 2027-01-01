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
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/internal/raft"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
)

// pauseOnlyCalls are the entry points a pause refuses beyond the client work
// a sealed barrier refuses (sealedAdmitCalls).
func pauseOnlyCalls(h *Host) []sealedAdmitCall {
	return []sealedAdmitCall{
		{"SyncReadBuf", func(ctx context.Context) error {
			_, release, err := h.SyncReadBuf(ctx, 1, []byte("k"))
			if release != nil {
				release()
			}
			return err
		}},
		{"RequestLeaderTransfer", func(ctx context.Context) error {
			return h.RequestLeaderTransfer(ctx, 1, 2)
		}},
		{"RequestCompaction", func(context.Context) error {
			return h.RequestCompaction(1, 1)
		}},
		{"ImportSnapshot", func(ctx context.Context) error {
			return h.ImportSnapshot(ctx, 1, bytes.NewReader(nil))
		}},
		{"RequestRemoveNode", func(ctx context.Context) error {
			_, err := h.RequestRemoveNode(ctx, 1, 2, 0)
			return err
		}},
		{"RequestAddObserver", func(ctx context.Context) error {
			_, err := h.RequestAddObserver(ctx, 1, 3, "127.0.0.1:5002", 0)
			return err
		}},
	}
}

func newPauseTestHost(t *testing.T, shards ...uint64) *Host {
	t.Helper()
	h, err := NewHost(testHostConfig(t), WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	for _, id := range shards {
		cfg := testShardConfig(id, 1)
		cfg.LeaseRead = true
		if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, cfg); err != nil {
			t.Fatalf("StartShard(%d): %v", id, err)
		}
		waitForLeader(t, h, id)
	}
	return h
}

func shardPaused(t *testing.T, h *Host, shardID uint64) bool {
	t.Helper()
	info, err := h.ShardInfo(shardID)
	if err != nil {
		t.Fatalf("ShardInfo(%d): %v", shardID, err)
	}
	return info.Paused
}

// A pause is not persisted: a replica paused when its host closed starts
// unpaused on the same directories and commits.
func TestPauseShard_NotPersistedAcrossRestart(t *testing.T) {
	cfg := testHostConfig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start := func() *Host {
		h, err := NewHost(cfg, WithoutTransport(), WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		t.Cleanup(func() { h.Close() })
		if err := h.StartShard(map[uint64]string{1: cfg.RaftAddress}, false, testCreateFunc, testShardConfig(1, 1)); err != nil {
			t.Fatalf("StartShard: %v", err)
		}
		waitForLeader(t, h, 1)
		return h
	}

	h := start()
	if _, err := h.SyncPropose(ctx, 1, []byte("before")); err != nil {
		t.Fatalf("SyncPropose before the pause: %v", err)
	}
	if err := h.PauseShard(ctx, 1); err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	if !shardPaused(t, h, 1) {
		t.Fatal("ShardInfo does not report the shard paused before the restart")
	}
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	h = start()
	if shardPaused(t, h, 1) {
		t.Error("ShardInfo reports the restarted replica paused")
	}
	if _, err := h.SyncPropose(ctx, 1, []byte("after")); err != nil {
		t.Errorf("SyncPropose after the restart: %v", err)
	}
}

// The transfer target of a pausing leader is the reachable voter with the
// highest replicated index, 0 when there is none.
func TestPauseTransferTarget_PicksHighestMatch(t *testing.T) {
	const self = 1
	voter := func(id, match uint64, active bool) raft.RemoteProgress {
		return raft.RemoteProgress{ReplicaID: id, Role: raft.RoleVoter, Match: match, Active: active}
	}
	for _, tc := range []struct {
		name     string
		progress []raft.RemoteProgress
		want     uint64
	}{
		{"highest last", []raft.RemoteProgress{voter(self, 90, true), voter(2, 10, true), voter(3, 20, true)}, 3},
		{"highest first", []raft.RemoteProgress{voter(2, 20, true), voter(3, 10, true), voter(self, 90, true)}, 2},
		{"highest unreachable", []raft.RemoteProgress{voter(2, 10, true), voter(3, 20, false), voter(4, 15, true)}, 4},
		{"highest is no voter", []raft.RemoteProgress{
			{ReplicaID: 2, Role: raft.RoleObserver, Match: 30, Active: true},
			{ReplicaID: 3, Role: raft.RoleWitness, Match: 30, Active: true},
			voter(4, 0, true),
		}, 4},
		{"all unreachable", []raft.RemoteProgress{voter(self, 90, true), voter(2, 10, false), voter(3, 20, false)}, 0},
		{"no progress", nil, 0},
	} {
		if got := pauseTransferTarget(tc.progress, self); got != tc.want {
			t.Errorf("%s: pauseTransferTarget = %d, want %d", tc.name, got, tc.want)
		}
	}
}

// promptedLeader has one replica of a fresh cluster campaign at once and
// returns the leader and term all hosts then agree on. While they do not agree
// and no replica leads, it asks for a campaign again. An election by timeout
// is counted in ticks, and the engine runs one tick per wake however long it
// slept: where a CPU quota stalls the process in every period, the 300 to 600
// ticks of an ElectionRTT of 300 take far longer than transferWait.
func promptedLeader(c *transferCluster) (leaderID, term uint64) {
	c.t.Helper()
	i := rand.IntN(len(c.hosts))
	p := prompter{c: c}
	if !waitUntil(transferWait, func() bool {
		var ok bool
		if leaderID, term, ok = c.agreed(); ok {
			return true
		}
		// A leader the others are only slow to report keeps its term.
		p.poll(i, true)
		return false
	}) {
		c.t.Fatalf("replicas did not agree on a prompted leader in %v: the latest leader known is of term %d",
			transferWait, p.ledTerm)
	}
	return leaderID, term
}

// campaignUntil has the replica on host i campaign at once, again and again
// until led returns true. ledTerm is the latest term the caller knows a leader
// of, 0 for none. No log entry but the first one of each leader is expected,
// so the callers must not propose.
func campaignUntil(c *transferCluster, i int, ledTerm uint64, led func() bool) {
	c.t.Helper()
	p := prompter{c: c, ledTerm: ledTerm}
	if !waitUntil(transferWait, func() bool {
		if led() {
			return true
		}
		p.poll(i, false)
		return false
	}) {
		c.t.Fatalf("replica %d did not bring about the wanted leader in %v: its log ends in term %d, the latest leader known is of term %d",
			i+1, transferWait, c.lastLogTerm(i), p.ledTerm)
	}
}

// prompter asks replicas of a cluster to campaign.
type prompter struct {
	c       *transferCluster
	ledTerm uint64    // the latest term a leader is known of
	next    time.Time // no request is made before this
	turn    int       // how many hosts after the wanted one to ask next while nobody leads
}

// poll asks the replica on host i to campaign, unless keepLeader is set and a
// replica leads. Each request starts a new term, so a campaign gets a second
// to collect its votes before the next one replaces it.
//
// The replica is asked only once its log ends in the term of the latest leader
// known to any host: a heartbeat can name that leader before its first entry
// arrives, and voters that hold the entry take the higher term of a campaign
// without it, refuse their vote and start their own election wait again. The
// entry need not be committed: votes compare the ends of the logs, and a leader
// that stepped down sends no commit update.
//
// While nobody leads, nobody sends a missing entry either, and voters that
// still name the former leader ignore a candidate more than one term ahead of
// them. The replicas are then asked in turn, from host i on, or from the next
// one when i lacks the entry: one at the voters' term makes them all give up
// the former leader, and the first with a log as new as its voters' wins.
func (p *prompter) poll(i int, keepLeader bool) {
	hosts := p.c.hosts
	// Read before the leaders: a leader elected after them has a higher term,
	// which makes the request below stale.
	terms := make([]uint64, len(hosts))
	for j, h := range hosts {
		terms[j] = h.engine.GetNode(transferShard).Peer().Term()
	}
	var leadingTerm uint64 // the latest term a replica leads by its own Raft
	for j, h := range hosts {
		id, tm := h.engine.GetNode(transferShard).LeaderAndTerm()
		if id == 0 {
			continue
		}
		p.ledTerm = max(p.ledTerm, tm)
		if id == uint64(j+1) {
			leadingTerm = max(leadingTerm, tm)
		}
	}
	leads := leadingTerm != 0 && leadingTerm == p.ledTerm
	if (keepLeader && leads) || time.Now().Before(p.next) {
		return
	}
	turn := 0
	if !leads {
		turn = p.turn % len(hosts)
	}
	if turn == 0 && p.c.lastLogTerm(i) < p.ledTerm {
		if leads {
			return // the leader sends the entry
		}
		turn = 1
	}
	p.turn = turn + 1
	p.next = time.Now().Add(time.Second)
	j := (i + turn) % len(hosts)
	engine := hosts[j].engine
	if engine.DeliverLocalTo(engine.GetNode(transferShard), proto.Message{
		Type: proto.TimeoutNow, ShardID: transferShard, Term: terms[j],
	}) {
		engine.NotifyWork(transferShard)
	}
}

// noElectionRTT is an ElectionRTT no replica reaches within transferWait: a
// leader elected in that time was prompted.
const noElectionRTT = 2 * uint64(transferWait/(transferRTTMillis*time.Millisecond))

// firstTermFilter passes a host's inbound messages through edit while they are
// of the first term a leader of the shard sent anything in. edit may change
// the message, and reports whether to deliver it.
type firstTermFilter struct {
	engineDeliverer
	first *atomic.Uint64
	edit  func(msg *proto.Message) bool
}

func (d *firstTermFilter) DeliverMessage(shardID uint64, msg proto.Message) bool {
	if msg.Type == proto.Heartbeat || msg.Type == proto.Replicate {
		d.first.CompareAndSwap(0, msg.Term)
		if msg.Term == d.first.Load() && !d.edit(&msg) {
			return true
		}
	}
	return d.engineDeliverer.DeliverMessage(shardID, msg)
}

// newPromptOnlyCluster is newFilteredCluster with firstTermFilters and no
// election by timeout within transferWait.
func newPromptOnlyCluster(t *testing.T, first *atomic.Uint64,
	edit func(i int, eng engineDeliverer) func(msg *proto.Message) bool) *transferCluster {
	t.Helper()
	c := newFilteredCluster(t, func(i int, eng engineDeliverer) engineDeliverer {
		return &firstTermFilter{engineDeliverer: eng, first: first, edit: edit(i, eng)}
	}, func(cfg *config.Config) { cfg.ElectionRTT = noElectionRTT })
	t.Cleanup(func() { // runs before Close, whose hand-off waits up to one election timeout
		for _, h := range c.hosts {
			h.skipCloseHandoff.Store(true)
		}
	})
	return c
}

// deposeLeader tells the leader of term, on host eng, of a higher term: it steps
// down, and no new leader follows.
func deposeLeader(eng engineDeliverer, leaderID, from, term uint64) {
	if eng.DeliverMessage(transferShard, proto.Message{
		Type: proto.HeartbeatResp, From: from, To: leaderID, ShardID: transferShard, Term: term + 1,
	}) {
		eng.NotifyWork(transferShard)
	}
}

// campaignUntil brings about its leader without an election by timeout after
// the only leader stepped down, whether the replica holds that leader's first
// entry without the commit update or does not hold the entry at all.
func TestPauseShard_CampaignAfterLeaderSteppedDown(t *testing.T) {
	for _, tc := range []struct {
		name string
		// holdsEntry: the replica that is to campaign has the leader's entry.
		holdsEntry bool
	}{
		{"commit update withheld", true},
		{"first entry withheld", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first atomic.Uint64
			c := newPromptOnlyCluster(t, &first, func(i int, _ engineDeliverer) func(*proto.Message) bool {
				return func(msg *proto.Message) bool {
					msg.Commit = 0
					return tc.holdsEntry || msg.Type != proto.Replicate || uint64(i+1) != msg.From%3+1
				}
			})
			leaderID, term := promptedLeader(c)
			x := leaderID%3 + 1 // the replica that is to campaign
			holder := leaderID
			if tc.holdsEntry {
				holder = x
			}
			if !waitUntil(transferWait, func() bool { return c.lastLogTerm(int(holder-1)) == term }) {
				t.Fatalf("the log of replica %d never ended in term %d", holder, term)
			}
			leader, node := c.hosts[leaderID-1].engine, c.hosts[x-1].engine.GetNode(transferShard)
			deposeLeader(leader, leaderID, x, term)
			if !waitUntil(transferWait, func() bool {
				id, _ := leader.GetNode(transferShard).LeaderAndTerm()
				return id == 0
			}) {
				t.Fatalf("leader %d did not step down from term %d", leaderID, term)
			}
			if _, tm, ready := node.Peer().LeaderTermReady(); tm != term || ready {
				t.Fatalf("replica %d is at term %d, commit seen %v: want term %d without its commit", x, tm, ready, term)
			}
			if held := c.lastLogTerm(int(x-1)) == term; held != tc.holdsEntry {
				t.Fatalf("replica %d holds the entry of term %d: %v, want %v", x, term, held, tc.holdsEntry)
			}

			campaignUntil(c, int(x-1), term, func() bool {
				id, _ := node.LeaderAndTerm()
				return id == x
			})
		})
	}
}

// promptedLeader asks for another campaign when the first leader steps down
// before any other replica has heard of it.
func TestPauseShard_PromptedLeaderSteppedDownBeforeAgreement(t *testing.T) {
	var first atomic.Uint64
	engines := make([]engineDeliverer, 3)
	c := newPromptOnlyCluster(t, &first, func(i int, eng engineDeliverer) func(*proto.Message) bool {
		engines[i] = eng
		return func(msg *proto.Message) bool {
			deposeLeader(engines[msg.From-1], msg.From, uint64(i+1), msg.Term)
			return false
		}
	})
	if _, term := promptedLeader(c); term <= first.Load() {
		t.Fatalf("the replicas agreed on a leader of term %d, want one after term %d", term, first.Load())
	}
}

// heartbeatTap counts the heartbeats a host receives from each replica of a
// three-replica shard and discards the answers followers send a leader, so no
// leader ever sees a voter as reachable.
type heartbeatTap struct {
	engineDeliverer
	// beats[id] counts heartbeats sent by replica id, over all hosts.
	beats *[4]atomic.Uint64
	// terms[id] is the newest term of those heartbeats.
	terms *[4]atomic.Uint64
}

func (d *heartbeatTap) DeliverMessage(shardID uint64, msg proto.Message) bool {
	switch msg.Type {
	case proto.Heartbeat:
		newest := &d.terms[msg.From]
		for seen := newest.Load(); msg.Term > seen && !newest.CompareAndSwap(seen, msg.Term); {
			seen = newest.Load()
		}
		d.beats[msg.From].Add(1)
	case proto.HeartbeatResp, proto.ReplicateResp:
		return true
	}
	return d.engineDeliverer.DeliverMessage(shardID, msg)
}

// A paused leader with no reachable voter to hand to keeps the leadership and
// stops heartbeating.
func TestPauseShard_LeaderWithNoVoterSendsNoHeartbeat(t *testing.T) {
	// A leader no voter answers steps down after one election timeout:
	// 300 ticks (3 s) leave time to pause it before that.
	const electionRTT = 300
	var beats, terms [4]atomic.Uint64
	c := newFilteredCluster(t, func(_ int, eng engineDeliverer) engineDeliverer {
		return &heartbeatTap{engineDeliverer: eng, beats: &beats, terms: &terms}
	}, func(cfg *config.Config) {
		cfg.ElectionRTT = electionRTT
	})
	leaderID, term := promptedLeader(c)
	h := c.hosts[leaderID-1]
	engNode := h.engine.GetNode(transferShard)

	// The leader heartbeats before the pause, and has no transfer target.
	first := beats[leaderID].Load()
	if !waitUntil(transferWait, func() bool {
		return beats[leaderID].Load() >= first+4 && len(engNode.ReplicaProgress()) != 0
	}) {
		t.Fatalf("leader %d sent %d heartbeats before the pause and published progress %+v, want at least 4 and a view",
			leaderID, beats[leaderID].Load()-first, engNode.ReplicaProgress())
	}
	if target := pauseTransferTarget(engNode.ReplicaProgress(), leaderID); target != 0 {
		t.Fatalf("replica %d is a transfer target, want no reachable voter", target)
	}

	// Without a transfer target PauseShard waits one election timeout, as long
	// as the leader takes to step down. A short ctx ends that wait early and
	// still leaves the shard pausing; the second call waits for the pause.
	short, cancelShort := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelShort()
	if err := h.PauseShard(short, transferShard); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("PauseShard with a short ctx: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	if err := h.PauseShard(ctx, transferShard); err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	if id, tm := engNode.LeaderAndTerm(); id != leaderID || tm != term {
		t.Fatalf("paused replica reports leader %d at term %d, want itself (%d) at term %d", id, tm, leaderID, term)
	}

	// Heartbeats already on the wire may still arrive, so the silence is
	// measured from the last one received. It lasts two election timeouts of
	// this cluster; c.electionTimeout() is that of the default configuration.
	last, since := beats[leaderID].Load(), time.Now()
	const quiet = 2 * electionRTT * transferRTTMillis * time.Millisecond
	if !waitUntil(transferWait, func() bool {
		if n := beats[leaderID].Load(); n != last {
			last, since = n, time.Now()
		}
		return time.Since(since) >= quiet
	}) {
		t.Fatalf("paused leader %d was never silent for %v: %d heartbeats received so far", leaderID, quiet, last)
	}
	// The same tap sees the heartbeats of the leader the others elect, in a
	// newer term than the paused one's: a late heartbeat of an earlier leader
	// does not count. They elect it by timeout, so the wait is counted in
	// ticks: a randomized timeout is under 2*electionRTT of them, 6 s at the
	// nominal rate. A process stalled in every 100 ms period of its CPU quota
	// runs as few as one tick a period (15 a second were measured), so each
	// tick is allowed 100 ms.
	const electWait = 2 * electionRTT * 100 * time.Millisecond
	if !waitUntil(electWait, func() bool {
		for id := uint64(1); id <= 3; id++ {
			if id != leaderID && terms[id].Load() > term {
				return true
			}
		}
		return false
	}) {
		t.Fatalf("no heartbeat of another leader in a term after %d was received after the pause", term)
	}
}

// Every public entry point refuses a paused shard with ErrShardPaused, which
// is Temporary; the refusals touch nothing, and after ResumeShard the shard
// serves again.
func TestPauseShard_RefusesEveryEntryPoint(t *testing.T) {
	h := newPauseTestHost(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	session, err := h.NewSession(ctx, 1)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if shardPaused(t, h, 1) {
		t.Fatal("ShardInfo reports a fresh shard paused")
	}

	if err := h.PauseShard(ctx, 1); err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	if !shardPaused(t, h, 1) {
		t.Fatal("ShardInfo does not report the shard paused")
	}
	for _, c := range append(sealedAdmitCalls(h, session), pauseOnlyCalls(h)...) {
		err := c.call(ctx)
		if !errors.Is(err, ErrShardPaused) {
			t.Errorf("%s while paused: err = %v, want ErrShardPaused", c.name, err)
			continue
		}
		if !Temporary(err) {
			t.Errorf("%s while paused: Temporary(%v) = false", c.name, err)
		}
	}
	if engNode := h.engine.GetNode(1); engNode == nil || engNode.IsFailed() {
		t.Fatal("shard failed while paused")
	}

	_, term := h.engine.GetNode(1).LeaderAndTerm()
	if err := h.ResumeShard(ctx, 1); err != nil {
		t.Fatalf("ResumeShard: %v", err)
	}
	if shardPaused(t, h, 1) {
		t.Fatal("ShardInfo reports the shard paused after ResumeShard")
	}
	waitForLeaderReportAfter(t, h, 1, term)
	if _, err := h.SyncPropose(ctx, 1, []byte("after-resume")); err != nil {
		t.Fatalf("SyncPropose after resume: %v", err)
	}
	if _, err := h.SyncRead(ctx, 1, "q"); err != nil {
		t.Fatalf("SyncRead after resume: %v", err)
	}
}

// A resumed shard serves once the host has handled the reports of the pause and
// of the new election, however late they arrive, and waitForLeaderReportAfter
// waits for exactly that. Two held listener calls keep the host's view at the
// two states the wait must refuse, one after the other:
//
//   - the leadership from before the pause, still marked read-ready, while the
//     replica's raft leads again. The first leader report of shard 2 is held
//     here, and with it every report of shard 1;
//   - the new leadership before its read-ready mark. The host stores a leader
//     report in the view, calls the listener, and handles the report that sets
//     the mark only after the listener returns.
func TestPauseShard_ResumeWithDelayedLeaderReports(t *testing.T) {
	oldView, newView := newViewHold(), newViewHold()
	onShard1, onShard2 := newView.listener(), oldView.listener()
	hostCfg := testHostConfig(t)
	hostCfg.EventListener = &config.EventListener{OnLeaderUpdated: func(info config.LeaderInfo) {
		if info.ShardID == 1 {
			onShard1.OnLeaderUpdated(info)
			return
		}
		onShard2.OnLeaderUpdated(info)
	}}
	h, err := NewHost(hostCfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	t.Cleanup(func() { h.Close() })
	t.Cleanup(func() { // runs before Close, which must not wait on a held listener
		oldView.free()
		newView.free()
	})
	start := func(shardID uint64) {
		t.Helper()
		if err := h.StartShard(map[uint64]string{1: "127.0.0.1:5000"}, false, testCreateFunc, testShardConfig(shardID, 1)); err != nil {
			t.Fatalf("StartShard(%d): %v", shardID, err)
		}
	}
	awaitHeld := func(v *viewHold, what string) {
		t.Helper()
		select {
		case <-v.held:
		case <-time.After(leaderReportLimit):
			t.Fatalf("%s never reached the listener", what)
		}
	}
	start(1)
	waitForLeaderReport(t, h, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.PauseShard(ctx, 1); err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	engNode := h.engine.GetNode(1)
	_, term := engNode.LeaderAndTerm()

	oldView.want.Store(1)
	newView.want.Store(1)
	start(2)
	awaitHeld(oldView, "the leader report of shard 2")
	if err := h.ResumeShard(ctx, 1); err != nil {
		t.Fatalf("ResumeShard: %v", err)
	}
	if !waitUntil(leaderReportLimit, func() bool {
		id, tm := engNode.LeaderAndTerm()
		return id == 1 && tm > term
	}) {
		t.Fatalf("the resumed replica did not lead again after term %d", term)
	}

	// The wait runs on its own goroutine and sends each distinct view it
	// refuses. The buffer holds more views than two leaderships can make.
	type result struct {
		view leaderView
		ok   bool
	}
	refused, done := make(chan leaderView, 16), make(chan result, 1)
	ns := testLoadNode(h, 1)
	go func() {
		var last leaderView
		view, ok := awaitLeaderReportAfter(ns, term, mustSucceedLimit, func(v leaderView) {
			if v == last {
				return
			}
			last = v
			select {
			case refused <- v:
			default:
			}
		})
		done <- result{view, ok}
	}()
	awaitRefused := func(what string, match func(leaderView) bool) {
		t.Helper()
		limit := time.After(leaderReportLimit)
		for {
			select {
			case v := <-refused:
				if match(v) {
					return
				}
			case r := <-done:
				t.Fatalf("the wait for a leader after term %d ended (ok %v) with view %+v, want it to refuse %s",
					term, r.ok, r.view, what)
			case <-limit:
				t.Fatalf("the wait never refused %s", what)
			}
		}
	}

	awaitRefused("the read-ready view from before the pause", func(v leaderView) bool {
		return v == leaderView{leaderID: 1, term: term, isLeader: true, readReady: true}
	})
	oldView.free()
	awaitHeld(newView, "the leader report of the resumed shard")
	awaitRefused("the new leader's view before it is read-ready", func(v leaderView) bool {
		return v.leaderID == 1 && v.term > term && v.isLeader && !v.readReady
	})
	newView.free()

	select {
	case r := <-done:
		if !r.ok {
			t.Fatalf("the wait ended without a read-ready leader after term %d, last view %+v", term, r.view)
		}
	case <-time.After(leaderReportLimit):
		t.Fatalf("the wait did not end within %v of the last report's release", leaderReportLimit)
	}
	if _, err := h.SyncPropose(ctx, 1, []byte("cmd")); err != nil {
		t.Fatalf("SyncPropose after the delayed reports: %v", err)
	}
	if _, err := h.SyncRead(ctx, 1, "q"); err != nil {
		t.Fatalf("SyncRead after the delayed reports: %v", err)
	}
}

// Both calls are idempotent, and an unknown shard is ErrShardNotFound.
func TestPauseShard_IdempotentAndUnknownShard(t *testing.T) {
	h := newPauseTestHost(t, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := h.PauseShard(ctx, 99); !errors.Is(err, ErrShardNotFound) {
		t.Fatalf("PauseShard(unknown) = %v, want ErrShardNotFound", err)
	}
	if err := h.ResumeShard(ctx, 99); !errors.Is(err, ErrShardNotFound) {
		t.Fatalf("ResumeShard(unknown) = %v, want ErrShardNotFound", err)
	}
	if err := h.ResumeShard(ctx, 1); err != nil {
		t.Fatalf("ResumeShard on a running shard: %v", err)
	}
	for i := range 3 {
		if err := h.PauseShard(ctx, 1); err != nil {
			t.Fatalf("PauseShard #%d: %v", i, err)
		}
	}
	_, term := h.engine.GetNode(1).LeaderAndTerm()
	for i := range 3 {
		if err := h.ResumeShard(ctx, 1); err != nil {
			t.Fatalf("ResumeShard #%d: %v", i, err)
		}
	}
	waitForLeaderReportAfter(t, h, 1, term)
	if _, err := h.SyncPropose(ctx, 1, []byte("cmd")); err != nil {
		t.Fatalf("SyncPropose after pause/resume cycles: %v", err)
	}
}

// A PauseShard whose ctx ends returns ctx's error and leaves the shard
// paused — even for a ctx already done on entry.
func TestPauseShard_CtxExpiryLeavesShardPaused(t *testing.T) {
	h := newPauseTestHost(t, 1)
	done, cancel := context.WithCancel(context.Background())
	cancel()
	if err := h.PauseShard(done, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("PauseShard(done ctx) = %v, want context.Canceled", err)
	}
	if !shardPaused(t, h, 1) {
		t.Fatal("a PauseShard whose ctx ended must leave the shard paused")
	}
	ctx, cancel2 := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel2()
	if _, err := h.SyncPropose(ctx, 1, []byte("cmd")); !errors.Is(err, ErrShardPaused) {
		t.Fatalf("SyncPropose = %v, want ErrShardPaused", err)
	}
	if err := h.PauseShard(ctx, 1); err != nil {
		t.Fatalf("PauseShard retry: %v", err)
	}
	_, term := h.engine.GetNode(1).LeaderAndTerm()
	if err := h.ResumeShard(ctx, 1); err != nil {
		t.Fatalf("ResumeShard: %v", err)
	}
	waitForLeaderReportAfter(t, h, 1, term)
	if _, err := h.SyncPropose(ctx, 1, []byte("cmd")); err != nil {
		t.Fatalf("SyncPropose after resume: %v", err)
	}
}

// A pause affects only its own shard.
func TestPauseShard_OtherShardUnaffected(t *testing.T) {
	h := newPauseTestHost(t, 1, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.PauseShard(ctx, 1); err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	if _, err := h.SyncPropose(ctx, 1, []byte("cmd")); !errors.Is(err, ErrShardPaused) {
		t.Fatalf("SyncPropose on the paused shard = %v, want ErrShardPaused", err)
	}
	for range 5 {
		if _, err := h.SyncPropose(ctx, 2, []byte("cmd")); err != nil {
			t.Fatalf("SyncPropose on the other shard: %v", err)
		}
	}
	if _, err := h.SyncRead(ctx, 2, "q"); err != nil {
		t.Fatalf("SyncRead on the other shard: %v", err)
	}
	if shardPaused(t, h, 2) {
		t.Fatal("the other shard reports paused")
	}
}

// startSlowPause starts PauseShard on a leader that cannot hand leadership
// over (it has no peer), so the pause holds its transition for the whole
// transfer window, and returns once the host flag is set.
func startSlowPause(t *testing.T, h *Host, shardID uint64) (*nodeState, <-chan error) {
	t.Helper()
	ns, err := h.getNode(shardID)
	if err != nil {
		t.Fatalf("getNode(%d): %v", shardID, err)
	}
	ns.cfg.ElectionRTT = 2000 // a 2s transfer window at RTTMillisecond 1
	done := make(chan error, 1)
	go func() { done <- h.PauseShard(context.Background(), shardID) }()
	if !waitUntil(10*time.Second, ns.paused.Load) {
		t.Fatal("PauseShard never set the host flag")
	}
	return ns, done
}

// A ResumeShard that runs while a PauseShard is between its host flag and
// its engine pause (in the leadership transfer) waits for the pause's
// transition, then undoes it: admission and the engine end in agreement.
func TestPauseShard_ResumeDuringTransferIsSerialized(t *testing.T) {
	h := newPauseTestHost(t, 1)
	ns, paused := startSlowPause(t, h, 1)
	engNode := h.engine.GetNode(1)
	// The replica has nobody to hand to, so it is paused in the term it leads now.
	_, term := engNode.LeaderAndTerm()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.ResumeShard(ctx, 1); err != nil {
		t.Fatalf("ResumeShard: %v", err)
	}
	if err := <-paused; err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	if ns.paused.Load() != engNode.IsPaused() {
		t.Fatalf("host flag paused=%v, engine node paused=%v: they must agree",
			ns.paused.Load(), engNode.IsPaused())
	}
	if shardPaused(t, h, 1) {
		t.Fatal("the resume that ran last left the shard paused")
	}
	waitForLeaderReportAfter(t, h, 1, term)
	if _, err := h.SyncPropose(ctx, 1, []byte("cmd")); err != nil {
		t.Fatalf("SyncPropose after the serialized resume: %v", err)
	}
}

// A ResumeShard waiting behind a pause's transition returns its ctx's error
// when ctx ends first, changing nothing; a resume on another shard does not
// wait at all.
func TestPauseShard_ResumeBehindPauseHonoursCtx(t *testing.T) {
	h := newPauseTestHost(t, 1, 2)
	ns, paused := startSlowPause(t, h, 1)
	engNode := h.engine.GetNode(1)

	other, cancelOther := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancelOther()
	if err := h.ResumeShard(other, 2); err != nil {
		t.Fatalf("ResumeShard on another shard waited on shard 1's pause: %v", err)
	}

	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := h.ResumeShard(short, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ResumeShard behind the pause = %v, want context.DeadlineExceeded", err)
	}
	if err := <-paused; err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	if !ns.paused.Load() || !engNode.IsPaused() {
		t.Fatalf("host flag paused=%v, engine node paused=%v: want both paused",
			ns.paused.Load(), engNode.IsPaused())
	}
	ctx, cancel2 := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel2()
	if err := h.ResumeShard(ctx, 1); err != nil {
		t.Fatalf("ResumeShard: %v", err)
	}
	if ns.paused.Load() || engNode.IsPaused() {
		t.Fatal("ResumeShard left a flag set")
	}
}

// TestPauseShard_RaftLeadsAheadOfTheView pauses a replica whose Raft leads
// while its host's view does not yet, held so by a listener still running
// for an earlier event: the pause hands leadership over all the same. The
// earlier event is the first leader report of a second shard on that host.
func TestPauseShard_RaftLeadsAheadOfTheView(t *testing.T) {
	const otherShard = transferShard + 1
	hold := newViewHold()
	onOther := hold.listener()
	c := newTransferClusterWith(t, func(int) *config.EventListener {
		return &config.EventListener{OnLeaderUpdated: func(info config.LeaderInfo) {
			if info.ShardID == otherShard {
				onOther.OnLeaderUpdated(info)
			}
		}}
	}, raftAheadElectionRTT)
	t.Cleanup(hold.free) // runs before Close, which must not wait on the held listener
	leaderID, term := promptedLeader(c)
	x := 1 + int(leaderID)%3 // a follower
	hx := c.hosts[x-1]

	hold.want.Store(uint64(x))
	scfg := testShardConfig(otherShard, uint64(x))
	scfg.MemberIdentities = map[uint64]string{uint64(x): hx.NodeIdentity()}
	if err := hx.StartShard(map[uint64]string{uint64(x): hx.RaftAddress()}, false, testCreateFunc, scfg); err != nil {
		t.Fatalf("StartShard(%d): %v", otherShard, err)
	}
	select {
	case <-hold.held:
	case <-time.After(transferWait):
		t.Fatalf("the leader report of shard %d never reached the listener", otherShard)
	}
	campaignUntil(c, x-1, term, func() bool {
		id, _ := hx.engine.GetNode(transferShard).LeaderAndTerm()
		return id == uint64(x)
	})
	ns, err := hx.getNode(transferShard)
	if err != nil {
		t.Fatalf("getNode: %v", err)
	}
	if ns.isLeader.Load() {
		t.Fatalf("replica %d's view already says it leads", x)
	}

	// PauseShard gives the hand-off one election timeout of real time, 1 s in
	// this cluster, and then pauses a replica that still leads. On a machine
	// that stalled for most of every 100 ms the hand-off took 0.1 s to over 1 s,
	// so this pause gets 10 s. The wait ends with the hand-off, and Raft's own
	// timeouts stay as they are.
	ns.cfg.ElectionRTT = 1000
	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	if err := c.hosts[x-1].PauseShard(ctx, transferShard); err != nil {
		t.Fatalf("PauseShard: %v", err)
	}
	c.awaitHandedOver(x)
}

// TestPauseShard_LeaderHandsToTheVoterStillRunning pauses a caught-up
// follower the leader still counts as active, then the leader: the pause
// hands leadership to the other follower. The one paused first is the
// follower with the higher ID.
func TestPauseShard_LeaderHandsToTheVoterStillRunning(t *testing.T) {
	c := newFilteredCluster(t, func(_ int, eng engineDeliverer) engineDeliverer { return eng },
		func(cfg *config.Config) {
			// One election timeout is all a transfer gets, and one passes
			// between two CheckQuorum rounds, which clear a voter's
			// activity: 3 s here, so the hand-off also completes on a busy
			// machine and few pauses meet a round.
			cfg.ElectionRTT = 300
		})
	leaderID, term := promptedLeader(c)
	awaitSyncReadServed(t, c.hosts[leaderID-1], "leader before the pauses")
	running, paused := leaderID%3+1, (leaderID+1)%3+1
	if running > paused {
		running, paused = paused, running
	}
	leaderNode := c.hosts[leaderID-1].engine.GetNode(transferShard)
	// caughtUp reports whether the leader sees both followers active and
	// holding every entry it has sent.
	caughtUp := func() bool {
		seen := 0
		for _, p := range leaderNode.ReplicaProgress() {
			if p.ReplicaID != leaderID && p.Active && p.Match != 0 && p.Match+1 == p.Next {
				seen++
			}
		}
		return seen == 2
	}
	if !waitUntil(transferWait, caughtUp) {
		t.Fatalf("leader %d never saw both followers caught up and active: %+v", leaderID, leaderNode.ReplicaProgress())
	}

	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	if err := c.hosts[paused-1].PauseShard(ctx, transferShard); err != nil {
		t.Fatalf("PauseShard on follower %d: %v", paused, err)
	}
	// A CheckQuorum round that met the pause has cleared the paused
	// follower's activity: resume it and pause it again.
	for !caughtUp() {
		if err := c.hosts[paused-1].ResumeShard(ctx, transferShard); err != nil {
			t.Fatalf("ResumeShard on follower %d: %v", paused, err)
		}
		if !waitUntil(transferWait, caughtUp) {
			t.Fatalf("leader %d never saw both followers caught up and active again: %+v", leaderID, leaderNode.ReplicaProgress())
		}
		if err := c.hosts[paused-1].PauseShard(ctx, transferShard); err != nil {
			t.Fatalf("PauseShard on follower %d: %v", paused, err)
		}
	}
	if err := c.hosts[leaderID-1].PauseShard(ctx, transferShard); err != nil {
		t.Fatalf("PauseShard on leader %d: %v", leaderID, err)
	}
	// Two of three voters are paused now, so no election can succeed any
	// more: the other follower leads by the hand-off or not at all.
	if id, _ := leaderNode.LeaderAndTerm(); id == leaderID {
		t.Fatalf("replica %d still leads after its pause: it handed leadership to nobody", leaderID)
	}
	if !waitUntil(transferWait, func() bool {
		id, tm := c.leader(int(running - 1))
		return id == running && tm > term
	}) {
		id, tm := c.leader(int(running - 1))
		t.Fatalf("follower %d reports leader %d at term %d after the hand-off, want itself after term %d", running, id, tm, term)
	}
}
