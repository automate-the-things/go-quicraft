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
	"sort"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/engine"
)

// TestConcurrentPropose_LeaderChangeHitsEveryOutcomeClass forces each
// outcome class the concurrent-propose workload loop files a SyncPropose
// under (proposeOutcomes.record) at a known point, instead of waiting for a
// leader change to happen by chance:
//   - refused: replica 1 runs the shard alone, so no leader can be elected
//     and Host.Propose refuses before submission;
//   - acked: proposals at the elected leader;
//   - maybe: the leader's apply is held at a gate and proposals queue
//     behind it (a host whose apply is held replicates no new entries);
//     both followers are stopped, the leader steps down on CheckQuorum,
//     and cancelling the held calls fails them MaybeApplied.
//
// The cluster is then drained and checked with the same bounds as the
// workload test: the gate key, whose apply was reached, is applied exactly
// once on every replica, and every other held proposal at most once, the
// same number of times on every replica.
//
// Leadership can also move on its own on a loaded host. The acked proposals
// find the leader again; once the single gate key has been proposed it cannot
// be proposed again, so a leader lost before its apply is held ends that run,
// checked with the same bounds (the gate key exactly once if its apply was
// reached, at most once if not), and a new cluster starts over.
func TestConcurrentPropose_LeaderChangeHitsEveryOutcomeClass(t *testing.T) {
	const attempts = 5
	for range attempts {
		if concurrentProposeOutcomeRun(t) {
			return
		}
	}
	t.Fatalf("no leader kept its term until its apply was held, in %d clusters", attempts)
}

// concurrentProposeOutcomeRun is one run of
// TestConcurrentPropose_LeaderChangeHitsEveryOutcomeClass on its own cluster.
// It returns false when the leader lost its term before its apply was held.
func concurrentProposeOutcomeRun(t *testing.T) bool {
	c := newConcurrentProposeCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out := newProposeOutcomes()

	c.startShard(t, 0)
	_, err := c.hosts[0].SyncPropose(ctx, concurrentProposeShard, []byte("refused-00"))
	if !out.record("refused-00", err) {
		t.Fatalf("SyncPropose with no leader elected = %v, want a not-leader refusal before submission", err)
	}
	c.startShard(t, 1)
	c.startShard(t, 2)
	// The first leader can still lose its term just after the election. A
	// proposal that fails for that reason is recorded (a may-commit key is
	// checked later like any other), and the next attempt resolves the leader
	// again and uses a fresh key.
	const ackedWant, ackedAttempts = 4, 12
	for attempt := 0; len(out.acked) < ackedWant; attempt++ {
		if attempt == ackedAttempts {
			t.Fatalf("%d of %d proposals were acknowledged in %d attempts", len(out.acked), ackedWant, ackedAttempts)
		}
		key := fmt.Sprintf("acked-%02d", attempt)
		_, err := c.waitLeader(t).SyncPropose(ctx, concurrentProposeShard, []byte(key))
		out.record(key, err)
		if err != nil {
			if !errors.Is(err, ErrNotLeader) {
				t.Fatalf("SyncPropose(%s) at the leader: %v", key, err)
			}
			t.Logf("SyncPropose(%s) raced a leader change: %v", key, err)
		}
	}

	// The gate holds the LEADER's apply, so the leader is read after the last
	// acknowledgement. A host whose apply is held keeps heartbeating but
	// replicates no new entry and never gets a TimeoutNow out, so neither an
	// election nor a transfer moves leadership; losing the quorum does. The
	// held calls wait at the old leader and can only learn that their outcome
	// is unknown.
	leader := c.waitLeader(t)
	info, err := leader.ShardInfo(concurrentProposeShard)
	if err != nil {
		t.Fatalf("ShardInfo: %v", err)
	}
	leaderID := info.ReplicaID

	const held = 8
	heldCtx, cancelHeld := context.WithCancel(ctx)
	defer cancelHeld()
	results := make(chan concurrentProposeResult, held+1)
	// propose submits on the calling goroutine, so every held proposal is
	// pending at the leader before the followers are stopped; only the wait
	// runs in the background. This is SyncPropose split at its submission:
	// a refusal at Propose is recorded at once, as SyncPropose returns it.
	propose := func(key string) {
		rs, err := leader.Propose(heldCtx, concurrentProposeShard, []byte(key))
		if err != nil {
			results <- concurrentProposeResult{key, err}
			return
		}
		go func() {
			defer rs.Release()
			_, err := awaitResult(heldCtx, rs)
			results <- concurrentProposeResult{key, err}
		}()
	}
	c.gate.arm(leaderID)
	propose(concurrentProposeGateKey)
	lost := false
	select {
	case <-c.gate.reached:
		info, err := leader.ShardInfo(concurrentProposeShard)
		if err != nil {
			t.Fatalf("ShardInfo: %v", err)
		}
		if !info.IsLeader {
			lost = true
			c.gate.open()
			r := <-results
			out.record(r.key, r.err)
		}
	case r := <-results:
		// Nothing has opened the gate, so the call can only have failed.
		if !errors.Is(r.err, ErrNotLeader) {
			t.Fatalf("gated proposal at replica %d returned %v before its apply was held", leaderID, r.err)
		}
		lost = true
		out.record(r.key, r.err)
	case <-ctx.Done():
		t.Fatalf("replica %d never reached the gated apply", leaderID)
	}
	if lost {
		t.Logf("replica %d lost its term before its apply was held; starting over with a new cluster", leaderID)
		for key, err := range out.failed {
			t.Errorf("SyncPropose(%s): %v", key, err)
		}
		concurrentProposeVerify(ctx, t, c, out, []string{concurrentProposeGateKey})
		// The select takes either branch when the apply was reached and the
		// call has also failed, so the branch does not say whether the gate
		// key was committed. The verify restarted every host with the gate
		// open, so no apply from before the restart can still reach it.
		select {
		case <-c.gate.reached:
			concurrentProposeGateKeyAppliedOnce(t, c)
		default:
		}
		for i, h := range c.hosts {
			if err := h.Close(); err != nil {
				t.Errorf("Close[%d]: %v", i, err)
			}
		}
		return false
	}
	heldKeys := []string{concurrentProposeGateKey}
	for i := range held {
		key := fmt.Sprintf("held-%02d", i)
		heldKeys = append(heldKeys, key)
		propose(key)
	}
	// Stop both followers: the leader's heartbeats go unanswered and
	// CheckQuorum makes it step down with the held proposals still pending.
	for id := uint64(1); id <= 3; id++ {
		if id == leaderID {
			continue
		}
		c.closeHost(t, c.hosts[id-1])
	}
	if !waitUntil(30*time.Second, func() bool {
		info, err := leader.ShardInfo(concurrentProposeShard)
		return err == nil && !info.IsLeader
	}) {
		t.Fatalf("replica %d never stepped down after losing its quorum", leaderID)
	}
	// The held calls are collected under the live test ctx, not a cancelled
	// one: a cancel would make every held call return a MaybeApplied
	// ErrCanceled whatever the leader-loss path does. OnLeaderUpdated must
	// fail each of them with a MaybeApplied *NotLeaderError on its own.
	// cancelHeld stays only as the deferred cleanup.
	pending := make(map[string]bool, len(heldKeys))
	for _, key := range heldKeys {
		pending[key] = true
	}
	for range heldKeys {
		select {
		case r := <-results:
			delete(pending, r.key)
			if out.record(r.key, r.err) {
				t.Errorf("held proposal %s refused before submission (%v), want MaybeApplied", r.key, r.err)
			} else if !MaybeApplied(r.err) || !errors.Is(r.err, ErrNotLeader) {
				t.Errorf("held proposal %s = %v, want a MaybeApplied ErrNotLeader from the leader-loss path", r.key, r.err)
			}
		case <-ctx.Done():
			stuck := make([]string, 0, len(pending))
			for key := range pending {
				stuck = append(stuck, key)
			}
			sort.Strings(stuck)
			t.Fatalf("held proposals %v never returned after replica %d stepped down: the leader-loss path did not fail them", stuck, leaderID)
		}
	}
	c.gate.open()

	for key, err := range out.failed {
		t.Errorf("SyncPropose(%s): %v", key, err)
	}
	// Only the held proposals count for the maybe class: one of the acked
	// attempts can land there too when it races a leader change.
	heldMaybe := 0
	for _, key := range heldKeys {
		if _, ok := out.maybe[key]; ok {
			heldMaybe++
		}
	}
	if len(out.acked) == 0 || heldMaybe == 0 || len(out.refused) == 0 {
		t.Fatalf("outcome classes hit: acked=%d held maybe=%d refused=%d, want every class at least once",
			len(out.acked), heldMaybe, len(out.refused))
	}

	concurrentProposeVerify(ctx, t, c, out, heldKeys)
	concurrentProposeGateKeyAppliedOnce(t, c)
	return true
}

// concurrentProposeGateKeyAppliedOnce fails the test unless every replica
// applied the gate key exactly once. It holds only for a run whose gate was
// reached: the key was then in the leader's apply, so it was committed. Call
// it after concurrentProposeVerify, once the replicas have converged.
func concurrentProposeGateKeyAppliedOnce(t *testing.T, c *concurrentProposeCluster) {
	t.Helper()
	for id := uint64(1); id <= 3; id++ {
		if n := c.machine(id).snapshot()[concurrentProposeGateKey]; n != 1 {
			t.Errorf("replica %d applied committed gate key %d times, want 1", id, n)
		}
	}
}

// concurrentProposeVerify drains the cluster and checks every recorded
// outcome against what the replicas applied: each class within its bound,
// keys the same number of times on every replica, and equal state hashes.
func concurrentProposeVerify(ctx context.Context, t *testing.T, c *concurrentProposeCluster, out *proposeOutcomes, keys []string) {
	t.Helper()
	barrierKey, barriers, want := concurrentProposeDrain(ctx, t, c, out)
	concurrentProposeCheckPreRestart(t, c, out)
	at, hashes := concurrentProposeConverge(ctx, t, c.hosts, want)
	concurrentProposeCheck(t, c, out, barrierKey, barriers)
	concurrentProposeSameCount(t, c, keys)
	if hashes[0] != hashes[1] || hashes[0] != hashes[2] {
		t.Fatalf("replica state hashes differ at index %d: %v", at, hashes)
	}
}

// concurrentProposeResult is one SyncPropose call's key and outcome.
type concurrentProposeResult struct {
	key string
	err error
}

// concurrentProposeSameCount fails the test unless each key is applied at
// most once, the same number of times on every replica.
func concurrentProposeSameCount(t *testing.T, c *concurrentProposeCluster, keys []string) {
	t.Helper()
	for _, key := range keys {
		var counts [3]int
		for id := uint64(1); id <= 3; id++ {
			counts[id-1] = c.machine(id).snapshot()[key]
		}
		if counts[0] > 1 || counts[0] != counts[1] || counts[0] != counts[2] {
			t.Errorf("key %s applied %v times on replicas 1-3, want the same count, at most 1, on every replica", key, counts)
		}
	}
}

// concurrentProposeProbeReachedStoppedLeader fails the test unless at least
// one orphan probe was forwarded to the stopped leader. The survivors can
// elect a replacement before the orphan goroutines submit anything, and then
// every probe goes to the new leader (and commits) or is refused in the
// leaderless window (a definite refusal, never maybe-applied); neither
// exercises the forward to a dead replica. A probe the proposer's step worker
// handed to raft while it still followed the stopped leader is failed by the
// proposer's leader-change path (failLeaderChangeRequests in host.go) as a
// maybe-applied *NotLeaderError naming no leader, or, if the change comes
// after cancelOrphans, ends as a maybe-applied cancellation; and it was never
// appended, so no replica applied it after the drain and the convergence.
func concurrentProposeProbeReachedStoppedLeader(t *testing.T, c *concurrentProposeCluster,
	out *proposeOutcomes, keys []string, leaderID uint64) {
	t.Helper()
	seen := make([]string, 0, len(keys))
	for _, key := range keys {
		out.mu.Lock()
		err, maybe := out.maybe[key]
		_, acked := out.acked[key]
		out.mu.Unlock()
		applied := 0
		for id := uint64(1); id <= 3; id++ {
			applied += c.machine(id).snapshot()[key]
		}
		seen = append(seen, fmt.Sprintf("%s acked=%v err=%v applied=%d", key, acked, err, applied))
		// Only the follower's leader-change failure proves the probe was
		// handed to raft and forwarded to the stopped leader; a caller
		// cancellation is not accepted (it resolves an untaken probe too).
		var nl *NotLeaderError
		if maybe && errors.As(err, &nl) && nl.LeaderID != leaderID && applied == 0 {
			return
		}
	}
	t.Fatalf("no orphan probe was forwarded to the stopped leader %d: every probe "+
		"committed or was refused outright, so the survivors elected a "+
		"replacement before any probe reached raft: %v", leaderID, seen)
}

// TestConcurrentPropose_ProposalToStoppedFormerLeader is the regression for
// a proposal forwarded to a leader that is gone by the time the replicas are
// compared (#928 review, finding 1). No test hook delays a single forwarded
// message (the only hook is testHookTryRecycle, pkg/requeststate.go; HostOptions
// inject no transport), so the leader's host is stopped instead: a follower
// that still names it forwards the proposals to it, the survivors elect a new
// leader, and the drain's restart brings the stopped host back from its WAL.
// Each orphaned proposal is then applied at most once, the same number of
// times on every replica.
func TestConcurrentPropose_ProposalToStoppedFormerLeader(t *testing.T) {
	c := newConcurrentProposeCluster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	out := newProposeOutcomes()
	for i := range 3 {
		c.startShard(t, i)
	}
	// A proposal through a follower proves it forwards to the leader. The
	// first leader can still lose its term just after the election; such
	// a forward fails with a classified error (recorded, a may-commit key
	// is checked later like any other), and the warm-up re-resolves the
	// leader and tries again with a fresh key.
	var (
		leader   *Host
		leaderID uint64
		proposer *Host
		other    *Host
		otherID  uint64
		pns      *nodeState
		pnode    *engine.Node
	)
	for attempt := 0; ; attempt++ {
		if attempt == 5 {
			t.Fatal("no proposal through a follower was acknowledged, with the proposer frozen naming its leader, in 5 attempts")
		}
		leader = c.waitLeader(t)
		info, err := leader.ShardInfo(concurrentProposeShard)
		if err != nil {
			t.Fatalf("ShardInfo: %v", err)
		}
		leaderID = info.ReplicaID
		follower := leaderID%3 + 1
		proposer = c.hosts[follower-1]
		// The wait also ends when the named leader no longer leads: the
		// follower may then never name it, and the attempt resolves the
		// leader again.
		learned := false
		if !waitUntil(10*time.Second, func() bool {
			info, err := proposer.ShardInfo(concurrentProposeShard)
			if err == nil && info.LeaderID == leaderID {
				learned = true
				return true
			}
			li, err := leader.ShardInfo(concurrentProposeShard)
			return err == nil && !li.IsLeader
		}) {
			t.Fatalf("replica %d never learned leader %d", follower, leaderID)
		}
		if !learned {
			t.Logf("leader %d lost its term before replica %d learned it; resolving the leader again",
				leaderID, follower)
			continue
		}
		key := fmt.Sprintf("acked-%02d", attempt)
		_, err = proposer.SyncPropose(ctx, concurrentProposeShard, []byte(key))
		out.record(key, err)
		if err != nil {
			if !MaybeApplied(err) && !errors.Is(err, ErrNotLeader) {
				t.Fatalf("SyncPropose(%s) through a follower: %v", key, err)
			}
			t.Logf("SyncPropose(%s) through a follower raced a leader change: %v", key, err)
			continue
		}

		// The election is held behind a gate until a probe handoff is recorded.
		// The third replica is paused, so it neither campaigns nor votes and no
		// survivor can win a quorum. The proposer's engine node is paused, so its
		// raft clock is frozen as a follower of the leader while the probes
		// queue; the host still admits them, and a resumed follower keeps the
		// leader it knew (raft.Peer.RejoinAfterPause). Neither the leader's
		// shutdown nor scheduling can then elect a replacement before a probe is
		// forwarded to the stopped leader.
		//
		// The leader can still change between the acknowledgement and the
		// pause; the attempt then resumes both replicas and resolves the
		// leader again.
		otherID = 6 - leaderID - follower
		other = c.hosts[otherID-1]
		if err := other.PauseShard(ctx, concurrentProposeShard); err != nil {
			t.Fatalf("PauseShard(replica %d): %v", otherID, err)
		}
		pns, err = proposer.getNode(concurrentProposeShard)
		if err != nil {
			t.Fatalf("getNode: %v", err)
		}
		pnode = proposer.engine.GetNode(concurrentProposeShard)
		if pnode == nil {
			t.Fatal("the proposer has no engine node")
		}
		proposer.engine.BeginPause(pnode)
		if err := proposer.engine.AwaitPause(ctx, pnode); err != nil {
			t.Fatalf("AwaitPause: %v", err)
		}
		// The view and the proposer's Raft must both name the leader: a
		// resumed follower forwards through its Raft's leader.
		got := pns.leaderID.Load()
		raftLeader, _ := pnode.LeaderAndTerm()
		if got == leaderID && raftLeader == leaderID {
			break
		}
		t.Logf("the proposer named leader %d (view) and %d (Raft), not %d, when its clock froze; resuming and resolving the leader again",
			got, raftLeader, leaderID)
		proposer.engine.ResumeNode(pnode)
		if err := other.ResumeShard(ctx, concurrentProposeShard); err != nil {
			t.Fatalf("ResumeShard(replica %d): %v", otherID, err)
		}
	}
	const orphans = 8
	// The probes' context stays alive until a leader-change result arrives:
	// a canceled probe resolves through the caller's cancellation, which
	// proves nothing about where it went.
	orphanCtx, cancelOrphans := context.WithCancel(ctx)
	defer cancelOrphans()
	results := make(chan concurrentProposeResult, orphans)
	keys := make([]string, 0, orphans)
	for i := range orphans {
		key := fmt.Sprintf("orphan-%02d", i)
		keys = append(keys, key)
		go func() {
			_, err := proposer.SyncPropose(orphanCtx, concurrentProposeShard, []byte(key))
			results <- concurrentProposeResult{key, err}
		}()
	}
	// Every probe is queued on the frozen proposer before the leader stops.
	// The probes are captured here, so a handoff is recorded through the
	// queue even after a probe has resolved and left pendingProposals.
	var probes []*pendingProposal
	if !waitUntil(10*time.Second, func() bool {
		probes = probes[:0]
		pns.pendingProposals.Range(func(_, value any) bool {
			if pp, ok := value.(*pendingProposal); ok && pp.node == pnode {
				probes = append(probes, pp)
			}
			return true
		})
		return len(probes) >= orphans
	}) {
		t.Fatalf("only %d of %d probes were queued on the paused proposer", len(probes), orphans)
	}
	// Stop the leader as a crash would, without a hand-off. The regression
	// needs the orphans forwarded to the stopped leader: the proposer must
	// still name it once its host is gone. A Close that had already handed
	// leadership off would send them to the new leader and test nothing.
	leader.skipCloseHandoff.Store(true)
	c.closeHost(t, leader)
	if info, err := proposer.ShardInfo(concurrentProposeShard); err != nil {
		t.Fatalf("proposer ShardInfo: %v", err)
	} else if info.LeaderID != leaderID {
		t.Fatalf("after replica %d stopped the proposer names leader %d, not the stopped one: the orphans would not be forwarded to it",
			leaderID, info.LeaderID)
	}
	proposer.engine.ResumeNode(pnode)
	// No replacement can be elected yet, so the resumed proposer hands a
	// probe to raft while it still names the stopped leader, and raft
	// forwards it there.
	if !waitUntil(10*time.Second, func() bool {
		for _, pp := range probes {
			if taken, _ := pnode.ProposalTaken(&pp.enqueuedAt); taken {
				return true
			}
		}
		return false
	}) {
		t.Fatalf("no probe was handed to raft after the proposer resumed "+
			"naming the stopped leader %d", leaderID)
	}
	// Release the election.
	if err := other.ResumeShard(ctx, concurrentProposeShard); err != nil {
		t.Fatalf("ResumeShard(replica %d): %v", otherID, err)
	}
	if !waitUntil(30*time.Second, func() bool {
		for id := uint64(1); id <= 3; id++ {
			if id == leaderID {
				continue
			}
			info, err := c.hosts[id-1].ShardInfo(concurrentProposeShard)
			if err == nil && info.IsLeader {
				return true
			}
		}
		return false
	}) {
		t.Fatalf("the survivors never elected a leader after replica %d stopped", leaderID)
	}
	leaderChange := time.NewTimer(30 * time.Second)
	defer leaderChange.Stop()
	for range keys {
		select {
		case r := <-results:
			out.record(r.key, r.err)
			var nl *NotLeaderError
			if MaybeApplied(r.err) && errors.As(r.err, &nl) {
				// The leader-change result arrived; release the rest.
				cancelOrphans()
			}
		case <-leaderChange.C:
			t.Fatal("no probe forwarded to the stopped leader received a " +
				"leader-change result")
		case <-ctx.Done():
			t.Fatal("a proposal forwarded to the stopped leader never returned")
		}
	}
	for key, err := range out.failed {
		t.Errorf("SyncPropose(%s): %v", key, err)
	}

	concurrentProposeVerify(ctx, t, c, out, keys)
	concurrentProposeProbeReachedStoppedLeader(t, c, out, keys, leaderID)
}
