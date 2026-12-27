// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

const leaderEventsShard = 953

// leaderEventRecorder records every leader-change event one Host's
// EventListener receives for leaderEventsShard.
type leaderEventRecorder struct {
	mu       sync.Mutex
	updated  []config.LeaderInfo
	lost     []config.EventShardInfo
	campaign []config.EventShardInfo
}

func (r *leaderEventRecorder) listener() *config.EventListener {
	return &config.EventListener{
		OnLeaderUpdated: func(info config.LeaderInfo) {
			if info.ShardID != leaderEventsShard {
				return
			}
			r.mu.Lock()
			r.updated = append(r.updated, info)
			r.mu.Unlock()
		},
		OnLeaderLost: func(info config.EventShardInfo) {
			if info.ShardID != leaderEventsShard {
				return
			}
			r.mu.Lock()
			r.lost = append(r.lost, info)
			r.mu.Unlock()
		},
		OnCampaignLaunched: func(info config.EventShardInfo) {
			if info.ShardID != leaderEventsShard {
				return
			}
			r.mu.Lock()
			r.campaign = append(r.campaign, info)
			r.mu.Unlock()
		},
	}
}

// lastUpdate returns the most recent OnLeaderUpdated, ok false when none.
func (r *leaderEventRecorder) lastUpdate() (config.LeaderInfo, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.updated) == 0 {
		return config.LeaderInfo{}, false
	}
	return r.updated[len(r.updated)-1], true
}

// counts returns how many OnLeaderLost and OnCampaignLaunched events have
// been recorded so far.
func (r *leaderEventRecorder) counts() (lost, campaign int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.lost), len(r.campaign)
}

// since returns copies of the OnLeaderLost and OnCampaignLaunched events
// recorded after the first lost and campaign events of each kind.
func (r *leaderEventRecorder) since(lost, campaign int) ([]config.EventShardInfo, []config.EventShardInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]config.EventShardInfo(nil), r.lost[lost:]...),
		append([]config.EventShardInfo(nil), r.campaign[campaign:]...)
}

// updates returns how many OnLeaderUpdated events have been recorded so far.
func (r *leaderEventRecorder) updates() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.updated)
}

// reignsEnded returns how often, after the first from OnLeaderUpdated
// events, an update that names replica self as leader was followed by one
// that does not: the changes OnLeaderLost is documented to fire for.
func (r *leaderEventRecorder) reignsEnded(from int, self uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	ended := 0
	for i := max(from, 1); i < len(r.updated); i++ {
		if r.updated[i-1].LeaderID == self && r.updated[i].LeaderID != self {
			ended++
		}
	}
	return ended
}

// leaderEventsCluster is three Hosts over mTLS, Host i running replica i+1
// of leaderEventsShard, each with its own event recorder.
type leaderEventsCluster struct {
	hosts []*Host
	recs  []*leaderEventRecorder
}

func newLeaderEventsCluster(t *testing.T) *leaderEventsCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &leaderEventsCluster{}
	t.Cleanup(func() {
		for _, h := range c.hosts {
			h.Close()
		}
	})
	members := make(map[uint64]string, 3)
	ids := make(map[uint64]string, 3)
	for i := range 3 {
		rec := &leaderEventRecorder{}
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  transferRTTMillis,
			DeploymentID:    1,
			NoSyncWAL:       true,
			EventListener:   rec.listener(),
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		c.recs = append(c.recs, rec)
		members[uint64(i+1)] = h.RaftAddress()
		ids[uint64(i+1)] = h.NodeIdentity()
	}
	for i, h := range c.hosts {
		scfg := testShardConfig(leaderEventsShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	return c
}

func (c *leaderEventsCluster) electionTimeout() time.Duration {
	scfg := testShardConfig(leaderEventsShard, 1)
	return time.Duration(scfg.ElectionRTT) * transferRTTMillis * time.Millisecond
}

// awaitLeaderEvents polls cond until it holds or ctx ends, failing the test with what
// and the last detail cond reported.
func awaitLeaderEvents(ctx context.Context, t *testing.T, what string, cond func() (bool, string)) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	var detail string
	for {
		var ok bool
		if ok, detail = cond(); ok {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v: %s", what, ctx.Err(), detail)
		case <-tick.C:
		}
	}
}

// agreedLeader waits until every Host reports the same ready leader and
// term for the shard, accepted by accept, and returns them.
func (c *leaderEventsCluster) agreedLeader(ctx context.Context, t *testing.T, accept func(id, term uint64) bool) (uint64, uint64) {
	t.Helper()
	var leaderID, term uint64
	awaitLeaderEvents(ctx, t, "replicas never agreed on a leader", func() (bool, string) {
		ok, detail, id, tm := c.agreement(accept)
		leaderID, term = id, tm
		return ok, detail
	})
	return leaderID, term
}

// agreement reports whether every replica names the same ready leader at
// the same term and accept takes it, with a detail of the first mismatch.
func (c *leaderEventsCluster) agreement(accept func(id, term uint64) bool) (bool, string, uint64, uint64) {
	return replicaAgreement(c.replicaLeaders(), accept)
}

// replicaLeaders returns one leader reader per Host, in replica order.
func (c *leaderEventsCluster) replicaLeaders() []replicaLeaderReader {
	readers := make([]replicaLeaderReader, len(c.hosts))
	for i, h := range c.hosts {
		readers[i] = func() (uint64, uint64, bool, error) { return h.LeaderIDAndTerm(leaderEventsShard) }
	}
	return readers
}

// lastUpdates returns one most-recent-OnLeaderUpdated reader per Host, in
// replica order.
func (c *leaderEventsCluster) lastUpdates() []lastUpdateReader {
	readers := make([]lastUpdateReader, len(c.recs))
	for i, rec := range c.recs {
		readers[i] = rec.lastUpdate
	}
	return readers
}

// replicaLeaderReader reads one replica's leader, term and ready state.
type replicaLeaderReader func() (id, term uint64, ready bool, err error)

// lastUpdateReader reads one Host's most recent OnLeaderUpdated; ok is
// false when it has seen none.
type lastUpdateReader func() (info config.LeaderInfo, ok bool)

// replicaAgreement reports whether every replica names the same ready
// leader at the same term and accept takes it, with a detail of the first
// mismatch.
func replicaAgreement(replicas []replicaLeaderReader, accept func(id, term uint64) bool) (bool, string, uint64, uint64) {
	var leaderID, term uint64
	for i, read := range replicas {
		id, tm, ready, err := read()
		if err != nil || !ready || id == 0 {
			return false, fmt.Sprintf("replica %d: leader %d term %d ready %v err %v", i+1, id, tm, ready, err), 0, 0
		}
		if i == 0 {
			leaderID, term = id, tm
			continue
		}
		if id != leaderID || tm != term {
			return false, fmt.Sprintf("replica 1 leader %d term %d, replica %d leader %d term %d", leaderID, term, i+1, id, tm), 0, 0
		}
	}
	if !accept(leaderID, term) {
		return false, fmt.Sprintf("agreed leader %d term %d not accepted", leaderID, term), 0, 0
	}
	return true, "", leaderID, term
}

// pollAgreedLeader polls replicaAgreement every tick until ctx ends for an
// agreed leader accept takes; ok is false when ctx ended first.
func pollAgreedLeader(ctx context.Context, every time.Duration, replicas []replicaLeaderReader, accept func(id, term uint64) bool) (leaderID, term uint64, ok bool) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		if ok, _, leaderID, term = replicaAgreement(replicas, accept); ok {
			return leaderID, term, true
		}
		select {
		case <-ctx.Done():
			return 0, 0, false
		case <-tick.C:
		}
	}
}

// pollLastUpdate polls every tick until each Host's most recent
// OnLeaderUpdated (updates is in replica order) names leaderID at term. It
// reports false when ctx ends first, or at the end of the first poll in
// which a Host's most recent OnLeaderUpdated is above term: leadership moved
// on and the caller must agree on the leader again rather than wait on this
// one. A Host whose most recent OnLeaderUpdated reports another replica ID
// than its own is an error, returned at once: every Host is checked in each
// poll before a superseded term returns, and no wait or retry may absorb it.
func pollLastUpdate(ctx context.Context, every time.Duration, updates []lastUpdateReader, leaderID, term uint64) (bool, error) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		seen, superseded := true, false
		for i, read := range updates {
			info, ok := read()
			if ok && info.ReplicaID != uint64(i+1) {
				return false, fmt.Errorf("Host %d: most recent OnLeaderUpdated reports replica %d, want %d", i+1, info.ReplicaID, i+1)
			}
			if ok && info.Term > term {
				superseded = true
			}
			if !ok || info.LeaderID != leaderID || info.Term != term {
				seen = false
			}
		}
		if superseded {
			return false, nil
		}
		if seen {
			return true, nil
		}
		select {
		case <-ctx.Done():
			return false, nil
		case <-tick.C:
		}
	}
}

// TestPollLastUpdate_WrongReplicaIDAfterSupersededHost checks that a
// wrong ReplicaID on any Host fails the poll at once, even when an
// earlier Host in the same poll already reports a term above the polled
// one.
func TestPollLastUpdate_WrongReplicaIDAfterSupersededHost(t *testing.T) {
	const term = 5
	updates := []lastUpdateReader{
		func() (config.LeaderInfo, bool) {
			return config.LeaderInfo{ReplicaID: 1, LeaderID: 2, Term: term + 1}, true
		},
		func() (config.LeaderInfo, bool) {
			return config.LeaderInfo{ReplicaID: 7, LeaderID: 2, Term: term}, true
		},
		func() (config.LeaderInfo, bool) {
			return config.LeaderInfo{ReplicaID: 3, LeaderID: 2, Term: term}, true
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	seen, err := pollLastUpdate(ctx, time.Hour, updates, 2, term)
	if err == nil {
		t.Fatalf("pollLastUpdate = (%v, nil), want an error naming Host 2", seen)
	}
	if !strings.Contains(err.Error(), "Host 2:") {
		t.Fatalf("pollLastUpdate error = %q, want it to name Host 2", err)
	}
	if seen {
		t.Fatal("pollLastUpdate reported seen alongside an error")
	}
}

// tryAgreedLeader waits until ctx ends for an agreed leader accept takes;
// ok is false when ctx ended first.
func (c *leaderEventsCluster) tryAgreedLeader(ctx context.Context, accept func(id, term uint64) bool) (leaderID, term uint64, ok bool) {
	return pollAgreedLeader(ctx, 5*time.Millisecond, c.replicaLeaders(), accept)
}

// logReplicas logs each replica's leader, term and ready state.
func (c *leaderEventsCluster) logReplicas(t *testing.T, what string) {
	t.Helper()
	for i, h := range c.hosts {
		id, tm, ready, err := h.LeaderIDAndTerm(leaderEventsShard)
		t.Logf("%s: replica %d: leader %d term %d ready %v err %v", what, i+1, id, tm, ready, err)
	}
}

// awaitLastUpdate waits until every Host's most recent OnLeaderUpdated
// names leaderID at a term accepted by termOK, and returns that term.
func (c *leaderEventsCluster) awaitLastUpdate(ctx context.Context, t *testing.T, leaderID uint64, termOK func(uint64) bool) uint64 {
	t.Helper()
	var term uint64
	awaitLeaderEvents(ctx, t, fmt.Sprintf("most recent OnLeaderUpdated never named leader %d on every Host", leaderID), func() (bool, string) {
		for i, rec := range c.recs {
			info, ok := rec.lastUpdate()
			if !ok || info.LeaderID != leaderID || !termOK(info.Term) {
				return false, fmt.Sprintf("Host %d: last update %+v (any %v)", i+1, info, ok)
			}
			if info.ReplicaID != uint64(i+1) {
				return false, fmt.Sprintf("Host %d: last update reports replica %d", i+1, info.ReplicaID)
			}
			term = info.Term
		}
		return true, ""
	})
	return term
}

// tryLastUpdate waits until every Host's most recent OnLeaderUpdated names
// leaderID at term. It reports false when ctx ends first, or as soon as a
// Host's most recent OnLeaderUpdated is above term (see pollLastUpdate).
func (c *leaderEventsCluster) tryLastUpdate(ctx context.Context, leaderID, term uint64) (bool, error) {
	return pollLastUpdate(ctx, 5*time.Millisecond, c.lastUpdates(), leaderID, term)
}

// proposeOnLeader commits cmd through the leader every Host agreed on at
// term, and returns the leader and term it was committed under.
//
// Under load a follower can time out after the transfer was adopted. The
// election it starts deposes the leader, which then correctly refuses the
// proposal, or fails it once raft has it. So a failure that a
// leadership change can explain is judged against the leadership: when the agreed leader
// or term has changed, cmd is proposed again on the leader every Host agrees
// on now, at most attempts times in all. A leader that still leads at the
// same term has no reason to refuse, and that fails the test, as does any
// other error.
//
// A proposal that failed after it was submitted may still commit, so cmd can
// be applied twice. cmd must be a put: the key-value store ends in the same
// state either way.
func (c *leaderEventsCluster) proposeOnLeader(ctx context.Context, t *testing.T, attempts int, leaderID, term uint64, cmd []byte) (uint64, uint64) {
	t.Helper()
	et := c.electionTimeout()
	for attempt := 1; ; attempt++ {
		pctx, cancel := context.WithTimeout(ctx, 10*et)
		_, err := c.hosts[leaderID-1].SyncPropose(pctx, leaderEventsShard, cmd)
		cancel()
		if err == nil {
			return leaderID, term
		}
		if !isTransferProposalError(err) || attempt == attempts {
			t.Fatalf("SyncPropose on leader %d term %d (attempt %d of %d): %v", leaderID, term, attempt, attempts, err)
		}
		newLeader, newTerm := c.leaderAfterRefusal(ctx, t, leaderID, term, err)
		t.Logf("SyncPropose on leader %d term %d: %v; proposing again on leader %d term %d", leaderID, term, err, newLeader, newTerm)
		leaderID, term = newLeader, newTerm
	}
}

// leaderAfterRefusal returns the leader and term that replaced leaderID at
// term, once every Host agrees on them and every recorder has seen them. It
// fails the test when leaderID still leads at term: the refusal was then wrong.
func (c *leaderEventsCluster) leaderAfterRefusal(ctx context.Context, t *testing.T, leaderID, term uint64, refusal error) (uint64, uint64) {
	t.Helper()
	et := c.electionTimeout()
	// Raft can refuse before the Hosts' view of the leader follows, so the
	// view has one election timeout to change before it is judged.
	gctx, cancel := context.WithTimeout(ctx, et)
	newLeader, newTerm, ok := c.tryAgreedLeader(gctx, func(id, tm uint64) bool { return id != leaderID || tm != term })
	cancel()
	for {
		if !ok {
			newLeader, newTerm = c.agreedLeader(ctx, t, func(_, _ uint64) bool { return true })
		}
		if newLeader == leaderID && newTerm == term {
			t.Fatalf("SyncPropose on leader %d term %d, which still leads: %v", leaderID, term, refusal)
		}
		actx, acancel := context.WithTimeout(ctx, 20*et)
		adopted, err := c.tryLastUpdate(actx, newLeader, newTerm)
		acancel()
		if err != nil {
			t.Fatalf("adopting leader %d term %d: %v", newLeader, newTerm, err)
		}
		if adopted {
			return newLeader, newTerm
		}
		// Leadership moved on again: agree afresh.
		ok = false
	}
}

// leaderTransferRetry requests a leader transfer and waits for the replicas
// to agree on its outcome, retrying a superseded or unagreed attempt (a
// request refused with ErrNotLeader is superseded). Every
// wait it makes is bounded by wait (the request by requestWait), never by
// the caller's whole context alone, so one attempt whose replicas keep
// disagreeing costs at most requestWait+2*wait from its request on and the
// retries still run.
type leaderTransferRetry struct {
	attempts    int
	hosts       uint64
	requestWait time.Duration
	wait        time.Duration
	// request asks the leader from to transfer leadership to to.
	request func(ctx context.Context, from, to uint64) error
	// agree polls until the replicas agree on an accepted leader and term,
	// or ctx ends.
	agree func(ctx context.Context, accept func(id, term uint64) bool) (id, term uint64, ok bool)
	// begin runs before each request (event baselines are taken here).
	begin func()
	// adopt runs when a retry starts from a leader the replicas agreed on.
	// It waits, until ctx ends, for every event recorder to see that leader
	// and term, and reports false when ctx ended first or leadership moved
	// on again: the retry then goes back to agreement. An error (a Host
	// reporting another replica ID than its own) fails the transfer at once.
	adopt func(ctx context.Context, leader, term uint64) (bool, error)
	// unagreed reports an agreement wait that timed out.
	unagreed func(what string)
	logf     func(format string, args ...any)
}

// agreeWithin is one agreement wait, bounded by r.wait.
func (r leaderTransferRetry) agreeWithin(ctx context.Context, accept func(id, term uint64) bool) (uint64, uint64, bool) {
	actx, cancel := context.WithTimeout(ctx, r.wait)
	defer cancel()
	return r.agree(actx, accept)
}

// adoptWithin is one adoption wait, bounded by r.wait and by an even share
// of the deadline left across the attempts still to run, so a leader that
// is superseded before every recorder saw it cannot spend later attempts.
func (r leaderTransferRetry) adoptWithin(ctx context.Context, attempt int, leader, term uint64) (bool, error) {
	bound := r.wait
	if dl, ok := ctx.Deadline(); ok {
		if share := time.Until(dl) / time.Duration(max(1, r.attempts-attempt+1)); share < bound {
			bound = share
		}
	}
	actx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	return r.adopt(actx, leader, term)
}

// run transfers leadership away from leaderID (at fromTerm). It returns the
// leader the transfer that landed started from, that leader's term, the
// target and the target's term.
func (r leaderTransferRetry) run(ctx context.Context, leaderID, fromTerm uint64) (from, fromT, target, newTerm uint64, err error) {
	anyLeader := func(_, _ uint64) bool { return true }
	known := true
	var last string
	for attempt := 1; attempt <= r.attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, 0, 0, 0, fmt.Errorf("transfer: %w after %d attempts (last: %s)", err, attempt-1, last)
		}
		if !known {
			if leaderID, fromTerm, known = r.agreeWithin(ctx, anyLeader); !known {
				last = fmt.Sprintf("no agreed leader within %v", r.wait)
				r.unagreed(fmt.Sprintf("attempt %d: %s", attempt, last))
				continue
			}
			adopted, err := r.adoptWithin(ctx, attempt, leaderID, fromTerm)
			if err != nil {
				return 0, 0, 0, 0, fmt.Errorf("attempt %d: adopting leader %d term %d: %w", attempt, leaderID, fromTerm, err)
			}
			if !adopted {
				last = fmt.Sprintf("leader %d term %d not adopted within its bound", leaderID, fromTerm)
				r.unagreed(fmt.Sprintf("attempt %d: %s", attempt, last))
				known = false
				continue
			}
		}
		r.begin()
		target = leaderID%r.hosts + 1
		tctx, tcancel := context.WithTimeout(ctx, r.requestWait)
		err := r.request(tctx, leaderID, target)
		tcancel()
		if errors.Is(err, ErrNotLeader) {
			// Leadership moved between agreement and the request: the
			// attempt is superseded, and the next one re-reads the leader.
			last = fmt.Sprintf("RequestLeaderTransfer from %d to %d at term %d: %v", leaderID, target, fromTerm, err)
			r.logf("transfer to %d: %s; retrying", target, last)
			known = false
			continue
		}
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("RequestLeaderTransfer from %d to %d at term %d: %w", leaderID, target, fromTerm, err)
		}
		// A timed-out attempt is treated as superseded: the leader the
		// replicas agree on next is re-read, within its own bound.
		newLeader, nt, agreed := r.agreeWithin(ctx, func(_, tm uint64) bool { return tm > fromTerm })
		if !agreed {
			r.unagreed(fmt.Sprintf("transfer to %d from leader %d at term %d: no agreement within %v", target, leaderID, fromTerm, r.wait))
			newLeader, nt, agreed = r.agreeWithin(ctx, anyLeader)
		}
		if !agreed {
			last = fmt.Sprintf("transfer to %d from leader %d at term %d: no agreed leader within %v", target, leaderID, fromTerm, 2*r.wait)
			r.unagreed(last)
			known = false
			continue
		}
		if newLeader == target && nt > fromTerm {
			return leaderID, fromTerm, target, nt, nil
		}
		last = fmt.Sprintf("leader %d term %d", newLeader, nt)
		r.logf("transfer to %d: the request to leader %d at term %d did not land (now leader %d term %d); retrying",
			target, leaderID, fromTerm, newLeader, nt)
		leaderID, fromTerm = newLeader, nt
		adopted, err := r.adoptWithin(ctx, attempt+1, leaderID, fromTerm)
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("after attempt %d: adopting leader %d term %d: %w", attempt, leaderID, fromTerm, err)
		}
		if !adopted {
			last = fmt.Sprintf("leader %d term %d not adopted within its bound", leaderID, fromTerm)
			r.unagreed(fmt.Sprintf("after attempt %d: %s", attempt, last))
			known = false
		}
	}
	return 0, 0, 0, 0, fmt.Errorf("transfer: superseded or unagreed %d times (last: %s)", r.attempts, last)
}

// TestLeaderChangeEvents_TransferFiresDocumentedEvents moves leadership on
// a three-Host cluster with RequestLeaderTransfer and checks the events each
// Host's EventListener receives against their documentation.
func TestLeaderChangeEvents_TransferFiresDocumentedEvents(t *testing.T) {
	c := newLeaderEventsCluster(t)
	et := c.electionTimeout()
	// Each transfer attempt may wait 10 election timeouts for the request
	// and 20 for each of the two agreement waits after it (see
	// leaderTransferRetry); -race on a loaded runner stretches all three, so
	// the budget scales with the election timeout and covers these three
	// bounds of every attempt, not a retry's agreement and adoption waits.
	const attempts = 5
	ctx, cancel := context.WithTimeout(context.Background(), max(60*time.Second, attempts*60*et))
	defer cancel()

	// (a) Once the cluster agrees on L at T, every Host's most recent
	// OnLeaderUpdated names L and T.
	leaderID, fromTerm := c.agreedLeader(ctx, t, func(_, _ uint64) bool { return true })
	c.awaitLastUpdate(ctx, t, leaderID, func(tm uint64) bool { return tm == fromTerm })

	baseLost := make([]int, len(c.recs))
	baseCampaign := make([]int, len(c.recs))
	baseUpdated := make([]int, len(c.recs))
	// (b) Transfer to the follower after L. Under -race load a heartbeat
	// can arrive late enough that a replica times out while the transfer
	// is in flight: the election it starts supersedes the transfer and may
	// elect another replica. That is Raft as specified, not a transfer
	// bug, so a superseded transfer is requested again of whichever
	// replica leads now, with the event baselines taken afresh.
	retry := leaderTransferRetry{
		attempts:    attempts,
		hosts:       uint64(len(c.hosts)),
		requestWait: 10 * et,
		wait:        20 * et,
		request: func(ctx context.Context, from, to uint64) error {
			return c.hosts[from-1].RequestLeaderTransfer(ctx, leaderEventsShard, to)
		},
		agree: c.tryAgreedLeader,
		begin: func() {
			for i, rec := range c.recs {
				baseLost[i], baseCampaign[i] = rec.counts()
				baseUpdated[i] = rec.updates()
			}
		},
		adopt:    c.tryLastUpdate,
		unagreed: func(what string) { c.logReplicas(t, what) },
		logf:     t.Logf,
	}
	leaderID, fromTerm, target, newTerm, err := retry.run(ctx, leaderID, fromTerm)
	if err != nil {
		t.Fatal(err)
	}
	c.awaitLastUpdate(ctx, t, target, func(tm uint64) bool { return tm > fromTerm })

	oldRec := c.recs[leaderID-1]
	awaitLeaderEvents(ctx, t, fmt.Sprintf("Host %d never fired OnLeaderLost", leaderID), func() (bool, string) {
		lost, _ := oldRec.counts()
		return lost > baseLost[leaderID-1], fmt.Sprintf("%d OnLeaderLost", lost-baseLost[leaderID-1])
	})
	tgtRec := c.recs[target-1]
	awaitLeaderEvents(ctx, t, fmt.Sprintf("Host %d never fired OnCampaignLaunched above term %d", target, fromTerm), func() (bool, string) {
		_, campaigns := tgtRec.since(baseLost[target-1], baseCampaign[target-1])
		for _, e := range campaigns {
			if e.ReplicaID == target && e.Term > fromTerm {
				return true, ""
			}
		}
		return false, fmt.Sprintf("campaigns since transfer %+v", campaigns)
	})

	// (d) A proposal after the transfer commits. An election under load may
	// depose the target first; see proposeOnLeader.
	cmd, err := kv.EncodePut([]byte("after-transfer"), []byte("v"))
	if err != nil {
		t.Fatalf("EncodePut: %v", err)
	}
	lastLeader, lastTerm := c.proposeOnLeader(ctx, t, attempts, target, newTerm, cmd)

	// The transfer costs L its leadership once, and no other Host. Only when
	// an election superseded the transfer before the commit does a Host owe
	// one OnLeaderLost for each time its own updates say it stopped leading.
	// Those are awaited, so that none reaches the idle check below.
	wantLost := make([]int, len(c.recs))
	wantLost[leaderID-1] = 1
	if lastLeader != target || lastTerm != newTerm {
		for i, rec := range c.recs {
			wantLost[i] = rec.reignsEnded(baseUpdated[i], uint64(i+1))
			awaitLeaderEvents(ctx, t, fmt.Sprintf("Host %d never fired OnLeaderLost for every lost leadership", i+1), func() (bool, string) {
				lost, _ := rec.counts()
				return lost-baseLost[i] >= wantLost[i], fmt.Sprintf("%d OnLeaderLost, want %d", lost-baseLost[i], wantLost[i])
			})
		}
	}

	// (d) The cluster stays idle for two election timeouts: no further
	// OnLeaderLost or OnCampaignLaunched may fire on any Host.
	midLost := make([]int, len(c.recs))
	midCampaign := make([]int, len(c.recs))
	for i, rec := range c.recs {
		midLost[i], midCampaign[i] = rec.counts()
	}
	idle, icancel := context.WithTimeout(ctx, 2*et)
	tick := time.NewTicker(5 * time.Millisecond)
	for quiet := true; quiet; {
		select {
		case <-idle.Done():
			quiet = false
		case <-tick.C:
			for i, rec := range c.recs {
				if lost, camp := rec.counts(); lost != midLost[i] || camp != midCampaign[i] {
					l, cp := rec.since(midLost[i], midCampaign[i])
					t.Errorf("Host %d while idle: OnLeaderLost %+v, OnCampaignLaunched %+v", i+1, l, cp)
					quiet = false
				}
			}
		}
	}
	tick.Stop()
	icancel()

	// (b) L's Host fired OnLeaderLost exactly once for the change, with its
	// own replica ID; (c) no other Host fired OnLeaderLost. wantLost adds
	// the elections that superseded the transfer, if any.
	for i, rec := range c.recs {
		lost, _ := rec.since(baseLost[i], baseCampaign[i])
		if len(lost) != wantLost[i] {
			t.Errorf("Host %d (old leader %d): %d OnLeaderLost events %+v, want exactly %d", i+1, leaderID, len(lost), lost, wantLost[i])
		}
		for _, e := range lost {
			if e.ReplicaID != uint64(i+1) {
				t.Errorf("Host %d: OnLeaderLost reports replica %d, want %d", i+1, e.ReplicaID, i+1)
			}
		}
	}

	// The leader that committed the proposal still leads at its term on
	// every Host: F at the transfer's term unless an election superseded it.
	if id, tm := c.agreedLeader(ctx, t, func(_, _ uint64) bool { return true }); id != lastLeader || tm != lastTerm {
		t.Errorf("after idle: leader %d term %d, want %d term %d", id, tm, lastLeader, lastTerm)
	}
	t.Logf("leader %d term %d -> leader %d term %d (committed under leader %d term %d)", leaderID, fromTerm, target, newTerm, lastLeader, lastTerm)
}

// fakeTransferCluster is a three-replica view the retry loop polls: while
// disagree reports true the replicas never agree, so every agreement wait
// lasts until its deadline.
type fakeTransferCluster struct {
	mu     sync.Mutex
	leader uint64
	term   uint64
	// disagree is read under mu; while it reports true replicas 2 and 3 name
	// another leader than replica 1, so the replicas never agree. Tests drive it by requests and expired, never by wall-clock time.
	disagree func() bool
	requests int
	// begins counts the retry loop's begin calls: one per attempt that
	// sends a request.
	begins int
	// sent records every transfer request in order as
	// "from->to (leader L term T)": its source and its target before any
	// winner override, and the leader and term the replicas agreed on when
	// it arrived.
	sent []string
	// expired counts agreement waits that ended without agreement; waits
	// records every agreement wait's outcome in order.
	expired int
	waits   []string
	// unagreed records every unagreed report of the retry loop.
	unagreed []string
	// winner, when set, names the replica a request elects instead of its
	// target (a superseding election), keyed by request number.
	winner map[int]uint64
	// seenLeader and seenTerm are what every event recorder last saw;
	// requests update them, onAdopt may move them on.
	seenLeader, seenTerm uint64
	// onAdopt, when set, runs at the start of each adoption.
	onAdopt func(leader, term uint64)
	// adoptions records each adoption and whether it completed; adoptTook
	// records how long each adoption wait took.
	adoptions []string
	adoptTook []time.Duration
	// misreport, when nonzero, is the replica ID Host 2's event recorder
	// wrongly reports in every update.
	misreport uint64
	// refuse, when it has an entry for a request number, is the error that
	// request returns instead of transferring. A refused request still
	// applies winner when it has an entry: leadership moved before the
	// request arrived.
	refuse map[int]error
}

// replicaLeaders returns one leader reader per replica: each names leader
// at term, except that while disagree reports true replicas 2 and 3 name
// another leader than replica 1.
func (f *fakeTransferCluster) replicaLeaders() []replicaLeaderReader {
	readers := make([]replicaLeaderReader, 3)
	for i := range readers {
		readers[i] = func() (uint64, uint64, bool, error) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if i > 0 && f.disagree != nil && f.disagree() {
				return f.leader%3 + 1, f.term, true, nil
			}
			return f.leader, f.term, true, nil
		}
	}
	return readers
}

// lastUpdates returns one reader per event recorder: each last saw
// seenLeader at seenTerm, and none has seen an update while seenLeader is 0.
func (f *fakeTransferCluster) lastUpdates() []lastUpdateReader {
	readers := make([]lastUpdateReader, 3)
	for i := range readers {
		readers[i] = func() (config.LeaderInfo, bool) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.seenLeader == 0 {
				return config.LeaderInfo{}, false
			}
			replica := uint64(i + 1)
			if replica == 2 && f.misreport != 0 {
				replica = f.misreport
			}
			return config.LeaderInfo{LeaderID: f.seenLeader, Term: f.seenTerm, ReplicaID: replica}, true
		}
	}
	return readers
}

// agree is the real agreement loop over the fake's replicas, recording each
// wait's outcome.
func (f *fakeTransferCluster) agree(ctx context.Context, accept func(id, term uint64) bool) (uint64, uint64, bool) {
	id, tm, ok := pollAgreedLeader(ctx, time.Millisecond, f.replicaLeaders(), accept)
	f.mu.Lock()
	defer f.mu.Unlock()
	if ok {
		f.waits = append(f.waits, "agreed")
	} else {
		f.expired++
		f.waits = append(f.waits, "expired")
	}
	return id, tm, ok
}

// adopt runs onAdopt, then the real adoption loop over the fake's event
// recorders, recording each adoption, whether it completed, and how long
// it took.
func (f *fakeTransferCluster) adopt(ctx context.Context, leader, term uint64) (bool, error) {
	f.mu.Lock()
	onAdopt := f.onAdopt
	f.mu.Unlock()
	if onAdopt != nil {
		onAdopt(leader, term)
	}
	start := time.Now()
	ok, err := pollLastUpdate(ctx, time.Millisecond, f.lastUpdates(), leader, term)
	took := time.Since(start)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.adoptTook = append(f.adoptTook, took)
	switch {
	case err != nil:
		f.adoptions = append(f.adoptions, fmt.Sprintf("%d@%d wrong replica", leader, term))
	case ok:
		f.adoptions = append(f.adoptions, fmt.Sprintf("%d@%d", leader, term))
	default:
		f.adoptions = append(f.adoptions, fmt.Sprintf("%d@%d unseen", leader, term))
	}
	return ok, err
}

func (f *fakeTransferCluster) retry(t *testing.T, wait time.Duration) leaderTransferRetry {
	return leaderTransferRetry{
		attempts:    3,
		hosts:       3,
		requestWait: wait,
		wait:        wait,
		request: func(_ context.Context, from, to uint64) error {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.requests++
			f.sent = append(f.sent, fmt.Sprintf("%d->%d (leader %d term %d)", from, to, f.leader, f.term))
			refusal, refused := f.refuse[f.requests]
			if w, ok := f.winner[f.requests]; ok {
				to = w
			} else if refused {
				return refusal
			}
			f.leader, f.term = to, f.term+1
			f.seenLeader, f.seenTerm = f.leader, f.term
			if refused {
				return refusal
			}
			return nil
		},
		agree: f.agree,
		begin: func() {
			f.mu.Lock()
			f.begins++
			f.mu.Unlock()
		},
		adopt: f.adopt,
		unagreed: func(what string) {
			f.mu.Lock()
			f.unagreed = append(f.unagreed, what)
			f.mu.Unlock()
			t.Log(what)
		},
		logf: t.Logf,
	}
}

// assertSent fails unless the transfer requests were exactly want, in
// order: each retry after a re-agreement must be sent from the leader
// agreed in that attempt to that leader's successor, never from a stale
// leader or to a stale leader's successor. Callers hold f.mu.
func (f *fakeTransferCluster) assertSent(t *testing.T, want ...string) {
	t.Helper()
	if fmt.Sprint(f.sent) != fmt.Sprint(want) {
		t.Fatalf("transfer requests %q, want %q", f.sent, want)
	}
}

// A disagreement that outlasts the first attempt's agreement bounds (both
// the higher-term wait and the recovery wait) ends that attempt within its
// own bounds, not the caller's context, and the retry lands the transfer.
func TestLeaderTransferRetry_DisagreementOutlastingAttemptIsRetried(t *testing.T) {
	const wait = 20 * time.Millisecond
	f := &fakeTransferCluster{leader: 1, term: 2}
	// The replicas disagree from the first request for exactly two expired
	// agreement waits (that attempt's higher-term wait and its recovery
	// wait), then agree: the count, not the clock, drives the recovery.
	f.disagree = func() bool { return f.requests == 1 && f.expired < 2 }
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	// Two attempts are exactly what the transfer needs: one whose both
	// waits expire and the retry that lands. A shorter retry fails here.
	r := f.retry(t, wait)
	r.attempts = 2
	from, fromTerm, target, newTerm, err := r.run(ctx, 1, 2)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.requests != 2 {
		t.Fatalf("requests = %d, want 2 (the timed-out attempt retried)", f.requests)
	}
	// The retry re-reads leader 2 at term 3 and asks it, not leader 1.
	f.assertSent(t, "1->2 (leader 1 term 2)", "2->3 (leader 2 term 3)")
	// Attempt 1: the higher-term wait and the recovery wait both expire.
	// Attempt 2: the leader is re-read, then the transfer is agreed.
	want := []string{"expired", "expired", "agreed", "agreed"}
	if fmt.Sprint(f.waits) != fmt.Sprint(want) {
		t.Fatalf("agreement waits %v, want %v", f.waits, want)
	}
	if len(f.unagreed) != 2 {
		t.Fatalf("unagreed reports %q, want 2 (both waits of the first attempt)", f.unagreed)
	}
	if from != 2 || fromTerm != 3 || target != 3 || newTerm != 4 {
		t.Fatalf("landed from %d term %d to %d term %d, want from 2 term 3 to 3 term 4", from, fromTerm, target, newTerm)
	}
	if ctx.Err() != nil {
		t.Fatalf("the retry spent the caller's context: %v", ctx.Err())
	}
}

// A second election that supersedes the leader the retry adopts, before
// every event recorder saw that leader, ends the adoption within its own
// bound: the retry goes back to agreement and asks the new leader, instead
// of waiting on the stale leader and term until the caller's context ends.
func TestLeaderTransferRetry_LeadershipChangeDuringAdoptionReagrees(t *testing.T) {
	// The wait is long so that an adoption which waits for its bound
	// instead of returning when leadership moves on is plain to see.
	const wait = 10 * time.Second
	// The first request (1 -> 2) is superseded by replica 3 winning term 3.
	f := &fakeTransferCluster{leader: 1, term: 2, seenLeader: 1, seenTerm: 2, winner: map[int]uint64{1: 3}}
	// While the retry adopts leader 3 at term 3, replica 1 wins term 4
	// before any recorder is read: no read names 3 at 3.
	f.onAdopt = func(leader, term uint64) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if leader == 3 && term == 3 {
			f.leader, f.term = 1, 4
			f.seenLeader, f.seenTerm = 1, 4
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	from, fromTerm, target, newTerm, err := f.retry(t, wait).run(ctx, 1, 2)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("the adoption spent the caller's context: %v", ctx.Err())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if from != 1 || fromTerm != 4 || target != 2 || newTerm != 5 {
		t.Fatalf("landed from %d term %d to %d term %d, want from 1 term 4 to 2 term 5", from, fromTerm, target, newTerm)
	}
	if f.requests != 2 {
		t.Fatalf("requests = %d, want 2 (the superseded attempt retried from the new leader)", f.requests)
	}
	// The retry asks leader 1 agreed at term 4, not the unadopted leader 3.
	f.assertSent(t, "1->2 (leader 1 term 2)", "1->2 (leader 1 term 4)")
	want := []string{"3@3 unseen", "1@4"}
	if fmt.Sprint(f.adoptions) != fmt.Sprint(want) {
		t.Fatalf("adoptions %q, want %q", f.adoptions, want)
	}
	// The recorders' last update moved above term 3 during the adoption of
	// leader 3, so that wait returned at once, not at its bound.
	if took := f.adoptTook[0]; took >= wait/10 {
		t.Fatalf("adoption of the superseded leader took %v, want well under its bound %v", took, wait)
	}
	// The retry re-agreed after the unseen adoption: the superseded
	// request's higher-term wait, the re-agreement on leader 1 at term 4,
	// then the landed request's higher-term wait.
	wantWaits := []string{"agreed", "agreed", "agreed"}
	if !slices.Equal(f.waits, wantWaits) {
		t.Fatalf("agreement waits %q, want %q", f.waits, wantWaits)
	}
}

// A Host whose most recent OnLeaderUpdated reports another replica ID than
// its own fails the transfer at once: the adoption returns the error, and
// run makes no further attempt or transfer request.
func TestLeaderTransferRetry_WrongReplicaIDFailsAtOnce(t *testing.T) {
	// The wait is long so that a wrong replica ID absorbed as "not seen
	// yet" (an adoption that waits out its bound) is plain to see.
	const wait = 2 * time.Second
	// The first request (1 -> 2) is superseded by replica 3 winning term 3,
	// so the retry adopts leader 3 while Host 2 reports replica 7.
	f := &fakeTransferCluster{leader: 1, term: 2, seenLeader: 1, seenTerm: 2, winner: map[int]uint64{1: 3}, misreport: 7}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	start := time.Now()
	_, _, _, _, err := f.retry(t, wait).run(ctx, 1, 2)
	took := time.Since(start)
	if err == nil {
		t.Fatal("run succeeded although Host 2 reports replica 7")
	}
	if msg := err.Error(); !strings.Contains(msg, "Host 2") || !strings.Contains(msg, "replica 7") {
		t.Fatalf("run error %q does not name Host 2 and replica 7", msg)
	}
	if took >= wait/2 {
		t.Fatalf("run took %v, want well under the adoption bound %v", took, wait)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.requests != 1 || f.begins != 1 {
		t.Fatalf("requests = %d, begins = %d, want 1 and 1 (no attempt after the wrong replica ID)", f.requests, f.begins)
	}
	f.assertSent(t, "1->2 (leader 1 term 2)")
	want := []string{"3@3 wrong replica"}
	if fmt.Sprint(f.adoptions) != fmt.Sprint(want) {
		t.Fatalf("adoptions %q, want %q", f.adoptions, want)
	}
}

// Replicas that never agree exhaust the attempts, each bounded, and the
// loop reports the failure before the caller's context ends.
func TestLeaderTransferRetry_PersistentDisagreementFailsWithinAttempts(t *testing.T) {
	const wait = 20 * time.Millisecond
	f := &fakeTransferCluster{leader: 1, term: 2}
	f.disagree = func() bool { return f.requests > 0 }
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	start := time.Now()
	_, _, _, _, err := f.retry(t, wait).run(ctx, 1, 2)
	if err == nil {
		t.Fatal("run succeeded with replicas that never agree")
	}
	if ctx.Err() != nil {
		t.Fatalf("the attempts spent the caller's context: %v", ctx.Err())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.requests != 1 {
		t.Fatalf("requests = %d, want 1: later attempts find no agreed leader to ask", f.requests)
	}
	f.assertSent(t, "1->2 (leader 1 term 2)")
	// Every attempt ran: attempt 1 sends the request (one begin) and its two
	// agreement waits expire; attempts 2 and 3 each re-read the leader, and
	// that wait expires too.
	reReads := 0
	for _, u := range f.unagreed {
		if strings.HasPrefix(u, "attempt ") {
			reReads++
		}
	}
	if got, want := f.begins+reReads, 3; got != want {
		t.Fatalf("attempts run = %d (begins %d, re-reads %d), want %d; unagreed %q", got, f.begins, reReads, want, f.unagreed)
	}
	wantWaits := []string{"expired", "expired", "expired", "expired"}
	if !slices.Equal(f.waits, wantWaits) {
		t.Fatalf("agreement waits = %q, want %q", f.waits, wantWaits)
	}
	if f.expired != len(wantWaits) {
		t.Fatalf("expired = %d, want %d", f.expired, len(wantWaits))
	}
	wantUnagreed := []string{
		fmt.Sprintf("transfer to 2 from leader 1 at term 2: no agreement within %v", wait),
		fmt.Sprintf("transfer to 2 from leader 1 at term 2: no agreed leader within %v", 2*wait),
		fmt.Sprintf("attempt 2: no agreed leader within %v", wait),
		fmt.Sprintf("attempt 3: no agreed leader within %v", wait),
	}
	if !slices.Equal(f.unagreed, wantUnagreed) {
		t.Fatalf("unagreed = %q, want %q", f.unagreed, wantUnagreed)
	}
	wantErr := fmt.Sprintf("transfer: superseded or unagreed 3 times (last: no agreed leader within %v)", wait)
	if err.Error() != wantErr {
		t.Fatalf("err = %q, want %q", err, wantErr)
	}
	if el := time.Since(start); el > 50*wait {
		t.Fatalf("took %v for %d bounded attempts", el, 3)
	}
}

// A request refused with ErrNotLeader because leadership moved after the
// replicas agreed is a superseded attempt: the retry re-reads the leader
// and asks it, and the transfer lands.
func TestLeaderTransferRetry_NotLeaderRefusalIsRetried(t *testing.T) {
	const wait = 2 * time.Second
	// Replica 3 won term 3 before the first request (1 -> 2) arrived, so
	// replica 1 refuses it.
	f := &fakeTransferCluster{
		leader: 1, term: 2, seenLeader: 1, seenTerm: 2,
		winner: map[int]uint64{1: 3},
		refuse: map[int]error{1: fmt.Errorf("shard %d: %w", leaderEventsShard, ErrNotLeader)},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	from, fromTerm, target, newTerm, err := f.retry(t, wait).run(ctx, 1, 2)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if ctx.Err() != nil {
		t.Fatalf("the retry spent the caller's context: %v", ctx.Err())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if from != 3 || fromTerm != 3 || target != 1 || newTerm != 4 {
		t.Fatalf("landed from %d term %d to %d term %d, want from 3 term 3 to 1 term 4", from, fromTerm, target, newTerm)
	}
	f.assertSent(t, "1->2 (leader 1 term 2)", "3->1 (leader 3 term 3)")
	if f.begins != 2 {
		t.Fatalf("begins = %d, want 2 (the refused attempt retried)", f.begins)
	}
	want := []string{"3@3"}
	if fmt.Sprint(f.adoptions) != fmt.Sprint(want) {
		t.Fatalf("adoptions %q, want %q", f.adoptions, want)
	}
}

// A request refused with ErrNotLeader on every attempt exhausts the
// attempts, and the error names the last refusal.
func TestLeaderTransferRetry_NotLeaderOnEveryAttemptFailsWithinAttempts(t *testing.T) {
	const wait = 2 * time.Second
	refusal := fmt.Errorf("shard %d: %w", leaderEventsShard, ErrNotLeader)
	f := &fakeTransferCluster{
		leader: 1, term: 2, seenLeader: 1, seenTerm: 2,
		refuse: map[int]error{1: refusal, 2: refusal, 3: refusal},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	start := time.Now()
	_, _, _, _, err := f.retry(t, wait).run(ctx, 1, 2)
	if err == nil {
		t.Fatal("run succeeded although every request was refused")
	}
	if ctx.Err() != nil {
		t.Fatalf("the attempts spent the caller's context: %v", ctx.Err())
	}
	if el := time.Since(start); el >= wait {
		t.Fatalf("took %v, want well under one wait bound %v", el, wait)
	}
	msg := err.Error()
	if !strings.Contains(msg, "superseded or unagreed 3 times") || !strings.Contains(msg, ErrNotLeader.Error()) {
		t.Fatalf("err = %q, want the exhausted attempts and the last refusal %q", msg, ErrNotLeader)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.requests != 3 || f.begins != 3 {
		t.Fatalf("requests = %d, begins = %d, want 3 and 3 (one per attempt)", f.requests, f.begins)
	}
	f.assertSent(t, "1->2 (leader 1 term 2)", "1->2 (leader 1 term 2)", "1->2 (leader 1 term 2)")
}

// A request error other than ErrNotLeader fails the transfer on the
// first attempt, with no retry.
func TestLeaderTransferRetry_OtherRequestErrorFailsAtOnce(t *testing.T) {
	const wait = 2 * time.Second
	f := &fakeTransferCluster{
		leader: 1, term: 2, seenLeader: 1, seenTerm: 2,
		refuse: map[int]error{1: ErrClosed, 2: ErrClosed, 3: ErrClosed},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	_, _, _, _, err := f.retry(t, wait).run(ctx, 1, 2)
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want %v", err, ErrClosed)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.requests != 1 || f.begins != 1 {
		t.Fatalf("requests = %d, begins = %d, want 1 and 1 (no attempt after the error)", f.requests, f.begins)
	}
	f.assertSent(t, "1->2 (leader 1 term 2)")
}
