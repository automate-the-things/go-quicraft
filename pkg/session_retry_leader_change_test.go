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
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

// retryCountingSM counts every entry the state machine is handed and answers
// each with retryResultBase plus that count, so a result names the apply that
// produced it and a second apply of one command would show in both the count
// and the result. last holds the log index of the latest entry it applied.
type retryCountingSM struct {
	mockStateMachine
	applied *atomic.Uint64
	last    *atomic.Uint64
}

const retryResultBase = 1000

func (s *retryCountingSM) Update(_ context.Context, entries []sm.Entry, results []sm.Result) error {
	for i := range entries {
		results[i] = sm.Result{Value: retryResultBase + s.applied.Add(1)}
		s.last.Store(entries[i].Index)
	}
	return nil
}

const retryShard uint64 = 1

type retryNode struct {
	host *Host
}

// sessionRetryCluster is a three-replica shard on three in-process hosts
// over mTLS on loopback, each replica with its own apply counter.
type sessionRetryCluster struct {
	t       *testing.T
	nodes   []*retryNode
	applied [3]atomic.Uint64
	last    [3]atomic.Uint64
	// refuseAttempts is the number of attempts proposeOnLeader still
	// refuses, as ErrNotLeader, without submitting them to the host. A
	// follower that knows the leader forwards a proposal, and leadership
	// can return to the replica a test proposes on, so refusing by count
	// rather than by role makes the retry path run whoever leads.
	refuseAttempts int
	// retries counts the attempts proposeOnLeader moved to the current
	// leader after one was refused, by the test or by the host.
	retries int
	// injected counts the refusals refuseAttempts made, apart from the
	// genuine ErrNotLeader answers the host gave.
	injected int
}

func newSessionRetryCluster(t *testing.T) *sessionRetryCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &sessionRetryCluster{t: t}
	ids := make(map[uint64]string, 3)
	members := make(map[uint64]string, 3)
	t.Cleanup(func() {
		for _, n := range c.nodes {
			n.host.Close()
		}
	})
	for i := range 3 {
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
		c.nodes = append(c.nodes, &retryNode{host: h})
		ids[uint64(i+1)] = h.NodeIdentity()
		members[uint64(i+1)] = h.RaftAddress()
	}
	for i, n := range c.nodes {
		counter := &c.applied[i]
		last := &c.last[i]
		create := func(_, _ uint64) interface{} {
			return &retryCountingSM{applied: counter, last: last}
		}
		scfg := testShardConfig(retryShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if err := n.host.StartShard(members, false, create, scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	return c
}

// leader waits until exactly one host reports itself leader and returns that
// host's index.
func (c *sessionRetryCluster) leader() int {
	c.t.Helper()
	idx := -1
	if !waitUntil(20*time.Second, func() bool {
		idx = c.leaderNow()
		return idx >= 0
	}) {
		c.t.Fatal("no single leader elected")
	}
	return idx
}

// leaderNow probes every node once and returns the index of the single
// node that reports itself leader, or -1 when there is none or more than
// one. It never blocks, so a caller can bound the wait by its own deadline.
func (c *sessionRetryCluster) leaderNow() int {
	idx := -1
	for i, n := range c.nodes {
		info, err := n.host.ShardInfo(retryShard)
		if err != nil {
			return -1
		}
		if info.IsLeader {
			if idx >= 0 {
				return -1
			}
			idx = i
		}
	}
	return idx
}

// transfer moves leadership from the replica at index from to another one and
// returns the new leader's index.
// transfer moves leadership off the replica at index from and returns the
// new leader's index. It asks from to hand leadership to the next replica;
// an election that takes leadership off from on its own (under load, after
// a missed heartbeat) does the same job, so any leader other than from is
// accepted rather than waiting on a transfer from a replica that no longer
// leads.
func (c *sessionRetryCluster) transfer(from int) int {
	c.t.Helper()
	to := (from + 1) % len(c.nodes)
	moved := func() bool {
		if cur := c.leaderNow(); cur >= 0 && cur != from {
			to = cur
			return true
		}
		return false
	}
	if !waitUntil(20*time.Second, func() bool {
		if moved() {
			return true
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = c.nodes[from].host.RequestLeaderTransfer(ctx, retryShard, uint64(to+1))
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if moved() {
				return true
			}
			time.Sleep(10 * time.Millisecond)
		}
		return false
	}) {
		c.t.Fatalf("leadership never moved off replica %d", from+1)
	}
	return to
}

// awaitApplied takes the log index of the latest entry the state machine on
// replica leader applied (the final proposal, which leader answered), waits
// until every replica's applied index reaches it, and only then checks every
// replica applied exactly want entries. Waiting on the index rather than the
// count keeps a duplicate apply on a follower from passing as the final one.
func (c *sessionRetryCluster) awaitApplied(leader int, want uint64) {
	c.t.Helper()
	final := c.last[leader].Load()
	if final == 0 {
		c.t.Fatalf("replica %d has applied no entry", leader+1)
	}
	if !waitUntil(10*time.Second, func() bool {
		for _, n := range c.nodes {
			info, err := n.host.ShardInfo(retryShard)
			if err != nil || info.LastApplied < final {
				return false
			}
		}
		return true
	}) {
		c.t.Fatalf("not every replica applied through index %d", final)
	}
	for i := range c.applied {
		if got := c.applied[i].Load(); got != want {
			c.t.Fatalf("replica %d applied %d entries, want %d", i+1, got, want)
		}
	}
}

// tryProposeOnce proposes cmd on h with session and waits up to five
// seconds for its result; a refused proposal or a missing result is the
// returned error.
func tryProposeOnce(h *Host, session *Session, cmd []byte) (RequestResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rs, err := h.ProposeWithSession(ctx, session, cmd)
	if err != nil {
		return RequestResult{}, err
	}
	defer rs.Release()
	select {
	case r := <-rs.ResultC():
		return r, nil
	case <-ctx.Done():
		return RequestResult{}, fmt.Errorf("no result: %w", ctx.Err())
	}
}

// proposeOnLeader proposes cmd with session on replica idx, the leader a
// transfer just produced. Under load an election can take leadership from
// it before the proposal arrives, which answers ErrNotLeader: the proposal
// was not accepted there, and a session proposal is idempotent, so it is
// proposed again on the replica that leads now (bounded). It returns the
// result and the replica that answered it.
func (c *sessionRetryCluster) proposeOnLeader(idx int, session *Session, cmd []byte) (RequestResult, int) {
	c.t.Helper()
	const attempts = 5
	for attempt := 1; ; attempt++ {
		var r RequestResult
		var err error
		if c.refuseAttempts > 0 {
			c.refuseAttempts--
			c.injected++
			err = ErrNotLeader
		} else {
			r, err = tryProposeOnce(c.nodes[idx].host, session, cmd)
		}
		if err == nil && !errors.Is(r.Err, ErrNotLeader) {
			return r, idx
		}
		if err != nil && !errors.Is(err, ErrNotLeader) {
			c.t.Fatalf("ProposeWithSession on replica %d: %v", idx+1, err)
		}
		if attempt == attempts {
			c.t.Fatalf("ProposeWithSession on replica %d: not leader after %d attempts: %v %v", idx+1, attempts, err, r.Err)
		}
		c.t.Logf("ProposeWithSession on replica %d: not leader (%v %v); retrying on the current leader", idx+1, err, r.Err)
		c.retries++
		idx = c.leader()
	}
}

// proposeSeries proposes each cmd, in order, as the next series of session,
// starting on replica idx, and completes each series once its result is in.
// Leadership can move at any time, the first election included: a series
// refused with ErrNotLeader is proposed again with the same session and
// series on the replica that leads now (proposeOnLeader), which is
// idempotent, so the applied counts stay exact. It returns the results and
// the replica that answered the last one.
func (c *sessionRetryCluster) proposeSeries(idx int, session *Session, cmds ...string) ([]RequestResult, int) {
	c.t.Helper()
	results := make([]RequestResult, 0, len(cmds))
	for _, cmd := range cmds {
		var r RequestResult
		r, idx = c.proposeOnLeader(idx, session, []byte(cmd))
		if r.Err != nil {
			c.t.Fatalf("series %q on replica %d: %v", cmd, idx+1, r.Err)
		}
		session.ProposalCompleted()
		results = append(results, r)
	}
	return results, idx
}

func newRetrySession(t *testing.T, c *sessionRetryCluster) (*Session, int) {
	t.Helper()
	// Resolve the initial leader before the registration deadline starts:
	// a slow first election must not eat NewSession's budget.
	idx := c.leader()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		session, err := c.nodes[idx].host.NewSession(ctx, retryShard)
		if err == nil {
			return session, idx
		}
		if !errors.Is(err, ErrNotLeader) || ctx.Err() != nil {
			t.Fatalf("NewSession on node %d: %v", idx, err)
		}
		// Leadership moved, or this node's view is not settled yet:
		// re-resolve the leader within the remaining deadline.
		prev := idx
		idx = -1
		for idx < 0 {
			select {
			case <-ctx.Done():
				t.Fatalf("NewSession on node %d: %v (deadline: %v)", prev, err, ctx.Err())
			case <-time.After(50 * time.Millisecond):
			}
			idx = c.leaderNow()
		}
	}
}

// A proposal answered by the old leader and retried with the same session and
// series against the new leader is applied once on every replica, and the
// retry returns the first result.
func TestSessionRetry_LeaderChangeAppliesOnce(t *testing.T) {
	c := newSessionRetryCluster(t)
	session, old := newRetrySession(t, c)
	series := session.SeriesID()

	first, old := c.proposeOnLeader(old, session, []byte("once"))
	if first.Err != nil {
		t.Fatalf("first attempt: %v", first.Err)
	}
	if first.Value != retryResultBase+1 {
		t.Fatalf("first result = %d, want %d", first.Value, retryResultBase+1)
	}
	c.awaitApplied(old, 1)

	next := c.transfer(old)
	if session.SeriesID() != series {
		t.Fatalf("series moved from %d to %d without ProposalCompleted", series, session.SeriesID())
	}
	retry, next := c.proposeOnLeader(next, session, []byte("once"))
	if retry.Err != nil {
		t.Fatalf("retry on the new leader: %v", retry.Err)
	}
	if retry.Value != first.Value {
		t.Fatalf("retry result = %d, want the first result %d", retry.Value, first.Value)
	}
	session.ProposalCompleted()

	// A later series on the new leader applies, which also shows every
	// replica has applied past the retry without applying it again.
	after, next := c.proposeSeries(next, session, "after")
	if r := after[0]; r.Value != retryResultBase+2 {
		t.Fatalf("next series result = %d, want %d", r.Value, retryResultBase+2)
	}
	c.awaitApplied(next, 2)
	// refuseAttempts stayed 0: every retry answered a genuine ErrNotLeader.
	if c.injected != 0 {
		t.Fatalf("the test injected %d refusals with refuseAttempts 0, want none", c.injected)
	}
}

// A retry whose series is strictly below the session's replicated responded-to watermark,
// replayed against the new leader, is refused with *SessionExpiredError (the
// cached response was discarded, PhD Figure 6.1 step 3) and applied nowhere.
func TestSessionRetry_BelowRespondedToIsSessionExpired(t *testing.T) {
	c := newSessionRetryCluster(t)
	session, old := newRetrySession(t, c)

	// Series 2 carries RespondedTo=1, so every replica evicts series 1.
	// Series 3 carries RespondedTo=2, so the replicated watermark is 2 and
	// the series-1 retry below falls strictly below it, not on it.
	_, old = c.proposeSeries(old, session, "one", "two", "three")
	if session.RespondedTo() < SeriesIDFirstProposal+2 {
		t.Fatalf("RespondedTo = %d, want at least %d", session.RespondedTo(), SeriesIDFirstProposal+2)
	}
	c.awaitApplied(old, 3)

	next := c.transfer(old)

	// A stale handle on the same client still at series 1, as a delayed
	// retransmission of the first request is.
	stale := NewSession(retryShard, session.ClientID())
	stale.PrepareForPropose()
	r, next := c.proposeOnLeader(next, stale, []byte("one"))
	var expired *SessionExpiredError
	if !errors.As(r.Err, &expired) {
		t.Fatalf("below-watermark retry: err = %v (value %d), want *SessionExpiredError", r.Err, r.Value)
	}
	if expired.ClientID != session.ClientID() {
		t.Fatalf("SessionExpiredError.ClientID = %d, want %d", expired.ClientID, session.ClientID())
	}

	// The live session is unaffected: its next series applies once, after
	// the refused entry on every replica.
	four, next := c.proposeSeries(next, session, "four")
	if r2 := four[0]; r2.Value != retryResultBase+4 {
		t.Fatalf("series 4 result = %d, want %d", r2.Value, retryResultBase+4)
	}
	c.awaitApplied(next, 4)
	if c.injected != 0 {
		t.Fatalf("the test injected %d refusals with refuseAttempts 0, want none", c.injected)
	}
}

// Leadership that moves between registration and the first proposal does not
// fail the setup: each series is proposed again on the replica that leads now,
// with the same session and series, and applies once on every replica.
func TestSessionRetry_SetupFollowsLeaderMovedBeforeFirstProposal(t *testing.T) {
	c := newSessionRetryCluster(t)
	session, old := newRetrySession(t, c)
	c.transfer(old)

	// The old leader would forward the proposal to the new one, and
	// leadership can even return to it, so the retry might never run:
	// refuse the first attempt of series one by count, so it is refused
	// whoever leads and must be retried.
	c.refuseAttempts = 1
	results, at := c.proposeSeries(old, session, "one")
	if c.refuseAttempts != 0 {
		t.Fatalf("the refused attempt was never made: %d refusals left", c.refuseAttempts)
	}
	if c.injected != 1 {
		t.Fatalf("the test injected %d refusals, want exactly 1", c.injected)
	}
	if c.retries == 0 {
		t.Fatalf("series one on old leader %d was not retried: the retry never ran", old+1)
	}
	more, at := c.proposeSeries(at, session, "two")
	results = append(results, more...)
	for i, r := range results {
		if want := uint64(retryResultBase + i + 1); r.Value != want {
			t.Fatalf("series %d result = %d, want %d", i+1, r.Value, want)
		}
	}
	c.awaitApplied(at, 2)
}
