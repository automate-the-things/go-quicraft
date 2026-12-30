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
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
	"github.com/jeremyhahn/go-quicraft/test/testpki"
)

const (
	transferShard      = 811
	transferRTTMillis  = 10
	transferProposers  = 8
	transferProposeTTL = 2 * time.Second
	// transferWait bounds each wait on cluster state; every wait ends as
	// soon as the state it waits for holds.
	transferWait = 20 * time.Second
	// raftAheadElectionRTT is the ElectionRTT of newRaftAheadOfViewCluster.
	raftAheadElectionRTT = 100
)

// transferCluster is three in-process hosts, each running one replica of a
// KV shard over mTLS QUIC on loopback. hosts[i] runs replica i+1.
type transferCluster struct {
	t     *testing.T
	hosts []*Host
}

func newTransferCluster(t *testing.T) *transferCluster {
	t.Helper()
	return newTransferClusterWith(t, nil, 0)
}

// TestRequestLeaderTransfer_FailedShardReportsShardFailed: a transfer asked of
// a leader whose shard has failed reports ErrShardFailed, whatever the target:
// a valid voter or the leader's own replica, whose transfer is otherwise a
// no-op success. The failed shard's inbox is closed, so without the check the
// refused delivery was reported as the retryable ErrSystemBusy.
func TestRequestLeaderTransfer_FailedShardReportsShardFailed(t *testing.T) {
	c := newTransferCluster(t)
	leaderID, _ := c.agreedLeader(transferWait)
	h := c.hosts[leaderID-1]
	h.engine.FailShard(h.engine.GetNode(transferShard), errors.New("latched for the test"))
	for _, tc := range []struct {
		name   string
		target uint64
	}{
		{"another voter", leaderID%3 + 1},
		{"its own replica", leaderID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), transferWait)
			defer cancel()
			if err := h.RequestLeaderTransfer(ctx, transferShard, tc.target); !errors.Is(err, ErrShardFailed) {
				t.Fatalf("RequestLeaderTransfer to %s (%d) on a failed leader = %v, want ErrShardFailed", tc.name, tc.target, err)
			}
		})
	}
}

// newTransferClusterWith is newTransferCluster with hosts[i] given the event
// listener listener(i); a nil listener func gives none. A non-zero
// electionRTT replaces the shard's ElectionRTT.
func newTransferClusterWith(t *testing.T, listener func(i int) *config.EventListener,
	electionRTT uint64) *transferCluster {
	t.Helper()
	ca := testpki.NewCA(t)
	leaves := ca.Leaves(t, 3)
	c := &transferCluster{t: t}
	t.Cleanup(func() {
		for _, h := range c.hosts {
			h.Close()
		}
	})
	members := make(map[uint64]string, 3)
	ids := make(map[uint64]string, 3)
	for i := range 3 {
		var el *config.EventListener
		if listener != nil {
			el = listener(i)
		}
		h, err := NewHost(config.HostConfig{
			WALDir:          t.TempDir(),
			NodeHostDir:     t.TempDir(),
			RaftAddress:     "127.0.0.1:0",
			ListenAddress:   "127.0.0.1:0",
			RTTMillisecond:  transferRTTMillis,
			DeploymentID:    1,
			NoSyncWAL:       true,
			EventListener:   el,
			TransportConfig: config.TransportConfig{MTLSConfig: leaves[i]},
		}, WithoutEncryption())
		if err != nil {
			t.Fatalf("NewHost[%d]: %v", i, err)
		}
		c.hosts = append(c.hosts, h)
		members[uint64(i+1)] = h.RaftAddress()
		ids[uint64(i+1)] = h.NodeIdentity()
	}
	for i, h := range c.hosts {
		scfg := testShardConfig(transferShard, uint64(i+1))
		scfg.MemberIdentities = ids
		if electionRTT != 0 {
			scfg.ElectionRTT = electionRTT
		}
		if err := h.StartShard(members, false, kv.NewMemoryCreateFunc(), scfg); err != nil {
			t.Fatalf("StartShard[%d]: %v", i, err)
		}
	}
	return c
}

// electionTimeout is the election timeout at the default ElectionRTT in
// wall-clock time; it ignores an ElectionRTT given to newTransferClusterWith.
func (c *transferCluster) electionTimeout() time.Duration {
	scfg := testShardConfig(transferShard, 1)
	return time.Duration(scfg.ElectionRTT) * transferRTTMillis * time.Millisecond
}

// leader is the leader and term host i reports, or 0 while it knows none.
func (c *transferCluster) leader(i int) (uint64, uint64) {
	id, term, ready, err := c.hosts[i].LeaderIDAndTerm(transferShard)
	if err != nil || !ready {
		return 0, 0
	}
	return id, term
}

// lastLogTerm is the term of the last entry in the log of host i's replica,
// committed or not, or 0 for a log without one.
func (c *transferCluster) lastLogTerm(i int) uint64 {
	log := c.hosts[i].engine.GetNode(transferShard).LogReader()
	_, last := log.IndexRange()
	term, err := log.Term(last)
	if err != nil {
		return 0 // the log changed between the two calls
	}
	return term
}

// agreed returns the leader and term every host names; ok is false while they
// do not name the same ones.
func (c *transferCluster) agreed() (leaderID, term uint64, ok bool) {
	leaderID, term = c.leader(0)
	if leaderID == 0 {
		return 0, 0, false
	}
	for i := 1; i < len(c.hosts); i++ {
		if id, tm := c.leader(i); id != leaderID || tm != term {
			return 0, 0, false
		}
	}
	return leaderID, term, true
}

// agreedLeader waits until every host names the same leader at the same
// term, and returns them.
func (c *transferCluster) agreedLeader(timeout time.Duration) (leaderID, term uint64) {
	c.t.Helper()
	if !waitUntil(timeout, func() bool {
		var ok bool
		leaderID, term, ok = c.agreed()
		return ok
	}) {
		c.t.Fatalf("replicas never agreed on a leader")
	}
	return leaderID, term
}

// transferProposalErrors are the errors a proposal may fail with while
// leadership moves. Anything else is a defect.
var transferProposalErrors = []error{ErrTransferInProgress, ErrNotLeader, ErrDropped, ErrTimeout}

// transferWrite is an acknowledged write and the term it was acknowledged
// in; term is zero when the acknowledging replica's term moved during the
// proposal.
type transferWrite struct {
	key  string
	term uint64
}

// awaitProgress waits until every proposer has an acknowledged write in
// term or later: it ties proposal progress to each transfer.
func (c *transferCluster) awaitProgress(progress []atomic.Uint64, term uint64) {
	c.t.Helper()
	if !waitUntil(transferWait, func() bool {
		for g := range progress {
			if progress[g].Load() < term {
				return false
			}
		}
		return true
	}) {
		for g := range progress {
			c.t.Logf("proposer %d: last acknowledged term %d", g, progress[g].Load())
		}
		c.t.Fatalf("not every proposer had a write acknowledged in term %d", term)
	}
}

func isTransferProposalError(err error) bool {
	for _, want := range transferProposalErrors {
		if errors.Is(err, want) {
			return true
		}
	}
	return false
}

// proposeUntil runs one proposer: distinct Puts through whichever replica it
// believes leads, until stop closes. It returns the acknowledged keys and
// every error outside transferProposalErrors.
func (c *transferCluster) proposeUntil(g int, stop <-chan struct{}, progress *atomic.Uint64) (acked []transferWrite, bad []error) {
	target := 0
	for n := 0; ; n++ {
		select {
		case <-stop:
			return acked, bad
		default:
		}
		key := fmt.Sprintf("g%d-%d", g, n)
		cmd, err := kv.EncodePut([]byte(key), []byte(key))
		if err != nil {
			bad = append(bad, err)
			return acked, bad
		}
		_, before := c.leader(target)
		ctx, cancel := context.WithTimeout(context.Background(), transferProposeTTL)
		_, err = c.hosts[target].SyncPropose(ctx, transferShard, cmd)
		cancel()
		if err == nil {
			// The write belongs to a term only when the replica that
			// acknowledged it reported that term before and after.
			var term uint64
			if _, after := c.leader(target); after == before {
				term = after
				for {
					cur := progress.Load()
					if cur >= term || progress.CompareAndSwap(cur, term) {
						break
					}
				}
			}
			acked = append(acked, transferWrite{key: key, term: term})
			continue
		}
		if !isTransferProposalError(err) {
			bad = append(bad, err)
		}
		if id, _ := c.leader(target); id != 0 {
			target = int(id - 1)
		}
		time.Sleep(time.Millisecond)
	}
}

// transferStep is what transferNext does after one poll of cluster state.
type transferStep int

const (
	// transferPoll waits for the next poll.
	transferPoll transferStep = iota
	// transferRequest requests the transfer of the leader the state names.
	transferRequest
	// transferReelect waits for the cluster to agree on the leader of a
	// newer term and hands it to transferState.elected.
	transferReelect
	// transferDone reports the transfer complete.
	transferDone
)

// transferState is the request and retry decision of transferNext, kept free
// of hosts and clocks so a test can drive it step by step.
type transferState struct {
	window   time.Duration
	replicas uint64
	target   uint64
	leaderID uint64
	fromTerm uint64
	// requested is when leaderID last accepted a request at fromTerm; zero
	// when no request has been accepted since the last ErrNotLeader or
	// election.
	requested time.Time
	// accepted reports that leaderID accepted a request at fromTerm. Only
	// then does the target leading a newer term count as the transfer.
	accepted bool
}

// newTransferState targets the follower after leaderID, which leads fromTerm.
func newTransferState(window time.Duration, replicas, leaderID, fromTerm uint64) *transferState {
	return &transferState{
		window:   window,
		replicas: replicas,
		target:   leaderID%replicas + 1,
		leaderID: leaderID,
		fromTerm: fromTerm,
	}
}

// next decides the step after a poll at now, given the leader and term the
// target reports (id, term) and those the replica the request goes to
// reports (lid, lterm). Zero means the replica reported nothing.
func (s *transferState) next(now time.Time, id, term, lid, lterm uint64) transferStep {
	switch {
	case s.accepted && id == s.target && term > s.fromTerm:
		return transferDone
	case (id != 0 && term > s.fromTerm) || (lid != 0 && lterm > s.fromTerm):
		// Under -race load a heartbeat can arrive late enough that a
		// replica times out while the transfer is in flight: the election
		// it starts supersedes the transfer and can re-elect the old
		// leader in a newer term. That is Raft working as specified, not a
		// transfer bug, so the transfer is requested again of whichever
		// replica leads now. An ordinary election of the target, with no
		// request accepted, is not a transfer either.
		return transferReelect
	case lid == s.leaderID && lterm == s.fromTerm &&
		(s.requested.IsZero() || now.Sub(s.requested) >= s.window):
		// The leader still leads the term of the request and either has
		// not accepted one (the first poll, or ErrNotLeader from a stale
		// view) or has had one window to complete it. Raft abandons a
		// transfer the target has not completed within one election
		// timeout (the target catching up under -race load, or a lost
		// TimeoutNow) and keeps leading, so the request is repeated. A
		// request while a transfer is still pending is refused inside raft
		// and changes nothing.
		return transferRequest
	}
	return transferPoll
}

// requestDone records the outcome of a request made at now. ErrNotLeader
// means nothing was requested: the next poll that still sees leaderID lead
// fromTerm requests again, without waiting out the window.
func (s *transferState) requestDone(now time.Time, err error) {
	if err != nil {
		s.requested = time.Time{}
		return
	}
	s.requested = now
	s.accepted = true
}

// elected takes the leader the cluster agreed on after a newer term was seen
// and reports whether that completes the transfer: the target leads a newer
// term after a request was accepted. Otherwise the transfer starts again from
// that leader, toward the same target, or toward the follower after the
// target when an ordinary election made the target leader with no request
// accepted.
func (s *transferState) elected(leaderID, term uint64) bool {
	if s.accepted && leaderID == s.target && term > s.fromTerm {
		return true
	}
	if leaderID == s.target {
		s.target = leaderID%s.replicas + 1
	}
	s.leaderID, s.fromTerm = leaderID, term
	s.requested, s.accepted = time.Time{}, false
	return false
}

// transferNext establishes the agreed leader and term, requests a transfer
// from that leader to the follower after it, and waits until the target
// reports itself leader at a higher term. It returns that term. The wait is
// driven by state (see transferState): a request refused with ErrNotLeader
// is made again on the next poll; while the leader that accepted a request
// still leads its term, the request is repeated each election timeout (the
// window after which raft abandons an incomplete transfer); and an election
// that supersedes it leads to a request of the new leader. An ordinary
// election does not count: a request must have been accepted first.
func (c *transferCluster) transferNext() uint64 {
	c.t.Helper()
	window := c.electionTimeout()
	end := time.Now().Add(transferWait)
	leaderID, fromTerm := c.agreedLeader(transferWait)
	st := newTransferState(window, uint64(len(c.hosts)), leaderID, fromTerm)
	var id, term uint64
	for time.Now().Before(end) {
		id, term = c.leader(int(st.target - 1))
		lid, lterm := c.leader(int(st.leaderID - 1))
		switch st.next(time.Now(), id, term, lid, lterm) {
		case transferDone:
			return term
		case transferRequest:
			// Delivery gets the rest of the overall deadline: a scheduler
			// stall under -race must not turn into ErrTimeout before the
			// request reaches raft. The window only paces repeats (next).
			ctx, cancel := context.WithDeadline(context.Background(), end)
			err := c.hosts[st.leaderID-1].RequestLeaderTransfer(ctx, transferShard, st.target)
			cancel()
			// The leader can lose leadership between the poll that saw it
			// lead and the request: the next poll sees the newer term.
			if err != nil && !errors.Is(err, ErrNotLeader) {
				c.t.Fatalf("transfer to %d: request to leader %d at term %d: %v", st.target, st.leaderID, st.fromTerm, err)
			}
			st.requestDone(time.Now(), err)
		case transferReelect:
			c.t.Logf("transfer to %d: an election superseded the request to leader %d at term %d (now leader %d term %d); retrying",
				st.target, st.leaderID, st.fromTerm, id, term)
			nl, nt := c.agreedLeader(time.Until(end))
			if st.elected(nl, nt) {
				return nt
			}
		}
		time.Sleep(time.Millisecond)
	}
	c.t.Fatalf("transfer to %d: after %v replica %d reports leader %d term %d (requested of leader %d at term %d, accepted %v)",
		st.target, transferWait, st.target, id, term, st.leaderID, st.fromTerm, st.accepted)
	return 0
}

// converged waits until every replica has applied the same index with the
// same state machine hash.
func (c *transferCluster) converged(timeout time.Duration) {
	c.t.Helper()
	var detail string
	if waitUntil(timeout, func() bool {
		var hash0, index0 uint64
		for i, h := range c.hosts {
			hash, index, ok, err := h.StateMachineHash(transferShard)
			if err != nil || !ok {
				detail = fmt.Sprintf("replica %d: ok %v err %v", i+1, ok, err)
				return false
			}
			if i == 0 {
				hash0, index0 = hash, index
				continue
			}
			if index != index0 || hash != hash0 {
				detail = fmt.Sprintf("replica 1 at %d hash %x, replica %d at %d hash %x", index0, hash0, i+1, index, hash)
				return false
			}
		}
		return true
	}) {
		return
	}
	c.t.Fatalf("replicas never converged: %s", detail)
}

// TestLeaderTransfer_MovesLeadershipAndKeepsEveryAcknowledgedWrite moves
// leadership to each follower in turn while eight goroutines propose. Every
// transfer must land on its target at a higher term (a transfer raft
// abandons after an election timeout is requested again), every failed proposal must fail with a documented error, and
// every acknowledged proposal must be in the final state on every replica.
func TestLeaderTransfer_MovesLeadershipAndKeepsEveryAcknowledgedWrite(t *testing.T) {
	c := newTransferCluster(t)
	_, term := c.agreedLeader(transferWait)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	acked := make([][]transferWrite, transferProposers)
	bad := make([][]error, transferProposers)
	progress := make([]atomic.Uint64, transferProposers)
	for g := range transferProposers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			acked[g], bad[g] = c.proposeUntil(g, stop, &progress[g])
		}()
	}
	stopped := false
	stopLoad := func() {
		if !stopped {
			stopped = true
			close(stop)
			wg.Wait()
		}
	}
	defer stopLoad()

	// Each transfer targets the follower after the current leader, so the
	// target is a follower when its transfer is requested and three
	// transfers hand leadership to every replica once. Before the first
	// transfer and after each one, every proposer must have a write
	// acknowledged in the current term.
	const transfers = 3
	terms := []uint64{term}
	c.awaitProgress(progress, term)
	for range transfers {
		term = c.transferNext()
		terms = append(terms, term)
		c.awaitProgress(progress, term)
	}
	stopLoad()

	total := 0
	byTerm := make(map[uint64]int)
	for g := range transferProposers {
		for _, err := range bad[g] {
			t.Errorf("proposer %d: undocumented proposal error %T: %v", g, err, err)
		}
		total += len(acked[g])
		for _, w := range acked[g] {
			byTerm[w.term]++
		}
	}
	// Every leadership period, including every period before the last
	// transfer, has an acknowledged write from each proposer. A period runs
	// from the term its barrier saw to the term the next transfer produced:
	// under load an election can move a period's writes to a later term
	// than the barriered one (term 2 elected, term 3 serving), so the check
	// is per window and not per hard-coded term.
	for i, lo := range terms {
		hi := uint64(math.MaxUint64)
		if i+1 < len(terms) {
			hi = terms[i+1]
		}
		for g := range transferProposers {
			found := false
			for _, w := range acked[g] {
				if w.term >= lo && w.term < hi {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("proposer %d: no acknowledged write in terms [%d, %d)", g, lo, hi)
			}
		}
	}
	t.Logf("%d transfers, %d acknowledged proposals, by term %v", transfers, total, byTerm)

	// Every acknowledged write, from every term before and after the last
	// transfer, is present on every replica.
	c.converged(transferWait)
	for i, h := range c.hosts {
		missing := 0
		for g := range transferProposers {
			for _, w := range acked[g] {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				v, err := h.StaleRead(ctx, transferShard, []byte(w.key))
				cancel()
				if b, ok := v.([]byte); err != nil || !ok || string(b) != w.key {
					if missing < 5 {
						t.Errorf("replica %d: key %q acknowledged in term %d: value %v, error %v", i+1, w.key, w.term, v, err)
					}
					missing++
				}
			}
		}
		if missing > 0 {
			t.Errorf("replica %d: %d of %d acknowledged keys missing", i+1, missing, total)
		}
	}
}

// TestTransferState_NotLeaderIsNotARequest checks the request and retry
// decision of transferNext on ErrNotLeader: the refused request is not
// recorded, it is made again on the next poll rather than after the window,
// and the target then leading a newer term is not taken for the transfer.
func TestTransferState_NotLeaderIsNotARequest(t *testing.T) {
	const window = time.Second
	t0 := time.Unix(1000, 0)
	st := newTransferState(window, 3, 1, 2)
	if st.target != 2 {
		t.Fatalf("target %d, want 2", st.target)
	}
	// Replica 1 leads term 2 in every view.
	if got := st.next(t0, 1, 2, 1, 2); got != transferRequest {
		t.Fatalf("first poll: step %d, want transferRequest", got)
	}
	st.requestDone(t0, ErrNotLeader)
	if !st.requested.IsZero() || st.accepted {
		t.Fatalf("after ErrNotLeader: requested %v accepted %v, want no request recorded", st.requested, st.accepted)
	}
	// The views still lag: replica 1 leading term 2. The request is made
	// again at once, not one window later.
	if got := st.next(t0.Add(time.Millisecond), 1, 2, 1, 2); got != transferRequest {
		t.Fatalf("poll after ErrNotLeader: step %d, want transferRequest", got)
	}
	st.requestDone(t0.Add(time.Millisecond), ErrNotLeader)
	// An ordinary election makes the target leader of term 3 with no
	// request accepted: that is not the transfer.
	got := st.next(t0.Add(2*time.Millisecond), 2, 3, 1, 2)
	if got == transferDone {
		t.Fatal("target leads term 3 with no request accepted: reported done")
	}
	if got != transferReelect {
		t.Fatalf("target leads term 3: step %d, want transferReelect", got)
	}
	if st.elected(2, 3) {
		t.Fatal("agreed leader 2 term 3 with no request accepted: reported done")
	}
	if st.target != 3 || st.leaderID != 2 || st.fromTerm != 3 {
		t.Fatalf("after election: target %d leader %d term %d, want 3, 2, 3", st.target, st.leaderID, st.fromTerm)
	}

	// From leader 2 at term 3: an accepted request is repeated only after
	// the window, and the target leading a newer term completes it.
	t1 := t0.Add(time.Second)
	if got := st.next(t1, 2, 3, 2, 3); got != transferRequest {
		t.Fatalf("poll at term 3: step %d, want transferRequest", got)
	}
	st.requestDone(t1, nil)
	if got := st.next(t1.Add(window/2), 2, 3, 2, 3); got != transferPoll {
		t.Fatalf("inside the window: step %d, want transferPoll", got)
	}
	if got := st.next(t1.Add(window), 2, 3, 2, 3); got != transferRequest {
		t.Fatalf("after the window: step %d, want transferRequest", got)
	}
	st.requestDone(t1.Add(window), nil)
	if got := st.next(t1.Add(window+time.Millisecond), 3, 4, 3, 4); got != transferDone {
		t.Fatalf("target leads term 4 after an accepted request: step %d, want transferDone", got)
	}
}

// TestTransferState_SupersedingElectionVoidsAcceptedRequest checks that a
// request accepted by one leader does not survive an election that makes a
// different replica leader in a newer term: the target leading a later term
// completes the transfer only after the new leader has accepted a request.
func TestTransferState_SupersedingElectionVoidsAcceptedRequest(t *testing.T) {
	const window = time.Second
	t0 := time.Unix(1000, 0)
	st := newTransferState(window, 3, 1, 2)
	// Replica 1 leads term 2 and accepts the request to transfer to 2.
	if got := st.next(t0, 1, 2, 1, 2); got != transferRequest {
		t.Fatalf("first poll: step %d, want transferRequest", got)
	}
	st.requestDone(t0, nil)
	if !st.accepted {
		t.Fatal("request accepted by leader 1 at term 2: not recorded")
	}
	// An election supersedes it: replica 3 leads term 3 in every view.
	if got := st.next(t0.Add(time.Millisecond), 3, 3, 3, 3); got != transferReelect {
		t.Fatalf("replica 3 leads term 3: step %d, want transferReelect", got)
	}
	if st.elected(3, 3) {
		t.Fatal("replica 3 leads term 3: reported done")
	}
	if st.accepted || !st.requested.IsZero() {
		t.Fatalf("after the superseding election: accepted %v requested %v, want no request recorded", st.accepted, st.requested)
	}
	if st.target != 2 || st.leaderID != 3 || st.fromTerm != 3 {
		t.Fatalf("after election: target %d leader %d term %d, want 2, 3, 3", st.target, st.leaderID, st.fromTerm)
	}
	// The target leading term 4 before leader 3 accepted a request is an
	// ordinary election, not the transfer requested of leader 1.
	t1 := t0.Add(2 * time.Millisecond)
	if got := st.next(t1, 2, 4, 3, 3); got == transferDone {
		t.Fatal("target leads term 4 with only the voided request of term 2: reported done")
	}
	if cp := *st; cp.elected(2, 4) {
		t.Fatal("agreed leader 2 term 4 with only the voided request of term 2: reported done")
	}
	// Leader 3 must be asked again, at once, and accept.
	if got := st.next(t1, 3, 3, 3, 3); got != transferRequest {
		t.Fatalf("poll of leader 3 at term 3: step %d, want transferRequest", got)
	}
	st.requestDone(t1, nil)
	if got := st.next(t1.Add(time.Millisecond), 2, 4, 2, 4); got != transferDone {
		t.Fatalf("target leads term 4 after leader 3 accepted: step %d, want transferDone", got)
	}
	if cp := *st; !cp.elected(2, 4) {
		t.Fatal("agreed leader 2 term 4 after leader 3 accepted: not reported done")
	}
}

// viewHold blocks a host's OnLeaderUpdated listener, once armed, on the
// first event naming want as leader, until released. The host updates its
// leadership view before it calls the listener of the same event, and calls
// the listeners of later events only after it returns: while held, the view
// keeps that event's leader whatever Raft does next.
type viewHold struct {
	want    atomic.Uint64
	held    chan struct{}
	release chan struct{}
	once    sync.Once
}

func newViewHold() *viewHold {
	return &viewHold{held: make(chan struct{}), release: make(chan struct{})}
}

func (v *viewHold) listener() *config.EventListener {
	return &config.EventListener{OnLeaderUpdated: func(info config.LeaderInfo) {
		if want := v.want.Load(); want != 0 && info.LeaderID == want && v.want.CompareAndSwap(want, 0) {
			close(v.held)
			<-v.release
		}
	}}
}

func (v *viewHold) free() { v.once.Do(func() { close(v.release) }) }

// newRaftAheadOfViewCluster starts a transferCluster and brings one replica,
// x, to lead the shard by its Raft while its host's view still names another
// leader, held so by a listener blocked on the earlier event. It returns the
// cluster and x's host index.
func newRaftAheadOfViewCluster(t *testing.T) (*transferCluster, int) {
	t.Helper()
	holds := []*viewHold{newViewHold(), newViewHold(), newViewHold()}
	// The hand-off under test is given one election timeout; at 100 RTTs,
	// one second, a stall on a loaded machine does not run it out.
	c := newTransferClusterWith(t, func(i int) *config.EventListener { return holds[i].listener() },
		raftAheadElectionRTT)
	// Registered after the cluster's own cleanup, so it runs first: Close
	// must not wait on a held listener.
	t.Cleanup(func() {
		for _, v := range holds {
			v.free()
		}
	})

	leaderID, _ := promptedLeader(c)
	x := 1 + int(leaderID)%3 // a follower
	y := 1 + x%3             // the third replica
	if uint64(y) == leaderID {
		y = 1 + y%3
	}
	z := 6 - x - y // the replica that is neither x nor y
	hx := c.hosts[x-1]
	// raftLeader is the replica whose own Raft leads at the highest term, or
	// 0 when none does. It is resolved again in every round of the waits
	// below: the first leader can lose its term at any time, and a request
	// sent to a former leader is refused.
	raftLeader := func() (uint64, uint64) {
		var leader, term uint64
		for i, h := range c.hosts {
			n := h.engine.GetNode(transferShard)
			if n == nil {
				continue
			}
			if id, tm := n.LeaderAndTerm(); id == uint64(i+1) && tm > term {
				leader, term = id, tm
			}
		}
		return leader, term
	}
	// Hand leadership to y and hold x's listener on the event naming it.
	// Each wait has its own context, so that a slow first wait does not use
	// up the second one's time.
	holds[x-1].want.Store(uint64(y))
	ctxY, cancelY := context.WithTimeout(context.Background(), transferWait)
	defer cancelY()
	var yTerm uint64
	var yLeadSince time.Time
	if !waitUntil(transferWait, func() bool {
		select {
		case <-holds[x-1].held:
			return true
		default:
		}
		lead, term := raftLeader()
		switch {
		case lead == 0:
		case lead != uint64(y):
			_ = c.hosts[lead-1].RequestLeaderTransfer(ctxY, transferShard, uint64(y))
		case term != yTerm:
			yTerm, yLeadSince = term, time.Now()
		case time.Since(yLeadSince) > c.electionTimeout():
			// y leads, but x's listener has not seen it within
			// c.electionTimeout: the event naming y came before the hold was armed.
			// Move leadership away so that a new event names y.
			_ = c.hosts[y-1].RequestLeaderTransfer(ctxY, transferShard, uint64(z))
		}
		return false
	}) {
		t.Fatalf("replica %d never saw replica %d lead", x, y)
	}
	// Then to x: x's Raft leads, its view still names y.
	raftLeads := func() bool {
		id, _ := hx.engine.GetNode(transferShard).LeaderAndTerm()
		return id == uint64(x)
	}
	ctxX, cancelX := context.WithTimeout(context.Background(), transferWait)
	defer cancelX()
	if !waitUntil(transferWait, func() bool {
		if raftLeads() {
			return true
		}
		if lead, _ := raftLeader(); lead != 0 && lead != uint64(x) {
			_ = c.hosts[lead-1].RequestLeaderTransfer(ctxX, transferShard, uint64(x))
		}
		return false
	}) {
		t.Fatalf("replica %d's Raft never took the lead", x)
	}
	if ns, err := hx.getNode(transferShard); err != nil || ns.isLeader.Load() {
		t.Fatalf("replica %d's view already says it leads (err %v)", x, err)
	}
	return c, x
}

// awaitHandedOver fails the test at once if replica x's Raft still leads, then
// waits until the other replicas agree on another leader.
func (c *transferCluster) awaitHandedOver(x int) {
	c.t.Helper()
	if id, _ := c.hosts[x-1].engine.GetNode(transferShard).LeaderAndTerm(); id == uint64(x) {
		c.t.Fatalf("replica %d's Raft still leads after the hand-off", x)
	}
	if !waitUntil(transferWait, func() bool {
		var agreed uint64
		for i := range c.hosts {
			if i == x-1 {
				continue
			}
			id, _ := c.leader(i)
			if id == 0 || id == uint64(x) || (agreed != 0 && id != agreed) {
				return false
			}
			agreed = id
		}
		return true
	}) {
		c.t.Fatalf("no other voter took over from replica %d", x)
	}
}

// TestTransferBeforeClose_RaftLeadsAheadOfTheView closes the hand-off of a
// replica whose Raft leads while its host's view does not yet: the view lags
// a listener still running, and the hand-off goes by Raft too.
func TestTransferBeforeClose_RaftLeadsAheadOfTheView(t *testing.T) {
	c, x := newRaftAheadOfViewCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), transferWait)
	defer cancel()
	c.hosts[x-1].transferBeforeClose(ctx)
	c.awaitHandedOver(x)
}
