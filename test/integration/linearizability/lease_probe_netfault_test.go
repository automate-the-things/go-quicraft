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

//go:build integration && quicraft_netfault

// What Raft decided about the lease for one read, for the stale-read probe of
// TestFaults_Partitions. The caller's error cannot say it: a read the lease
// check refused and a read that never reached the check both end in a timeout
// or a NotLeaderError. The two debug records the leader writes after the check
// can, and both carry the replica and the request key.

package linearizability_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"os"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/test/netfault"
)

// The debug records a leader writes for a read once it has evaluated its
// lease (handleLeaderReadIndex). TestFaults_LeaseProbe_DecisionIsSeen pins
// their text and fields.
const (
	leaseRefusedRecord = "read index queued for heartbeat confirmation"
	leaseHeldRecord    = "read index fast path"
)

// leaseDecision is what the lease check of one replica said about one read.
type leaseDecision int

const (
	// leaseDecisionNone: no record of a lease check for that read there. The
	// read was refused earlier, met no leader, or shared a batch that Raft
	// handled under another read's key.
	leaseDecisionNone leaseDecision = iota
	// leaseDecisionRefused: no valid lease, the read went to the quorum round.
	leaseDecisionRefused
	// leaseDecisionHeld: a valid lease, the read was served from it.
	leaseDecisionHeld
)

func (d leaseDecision) String() string {
	switch d {
	case leaseDecisionRefused:
		return "refused"
	case leaseDecisionHeld:
		return "held"
	default:
		return "none"
	}
}

// leaseReadID names one read on one replica.
type leaseReadID struct {
	replica, key uint64
}

// leaseDecisions collects the lease decisions of every replica in the process.
type leaseDecisions struct {
	mu   sync.Mutex
	seen map[leaseReadID]leaseDecision
}

func newLeaseDecisions() *leaseDecisions {
	return &leaseDecisions{seen: make(map[leaseReadID]leaseDecision)}
}

// decision returns what replica's lease check said about the read key.
func (d *leaseDecisions) decision(replica, key uint64) leaseDecision {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.seen[leaseReadID{replica: replica, key: key}]
}

// observe keeps r's decision if r is one of the two lease records.
func (d *leaseDecisions) observe(r slog.Record) {
	var decision leaseDecision
	switch r.Message {
	case leaseRefusedRecord:
		decision = leaseDecisionRefused
	case leaseHeldRecord:
		decision = leaseDecisionHeld
	default:
		return
	}
	var (
		id                       leaseReadID
		hasReplica, hasKey, held bool
	)
	r.Attrs(func(a slog.Attr) bool {
		switch {
		case a.Key == "replica" && a.Value.Kind() == slog.KindUint64:
			id.replica, hasReplica = a.Value.Uint64(), true
		case a.Key == "key" && a.Value.Kind() == slog.KindUint64:
			id.key, hasKey = a.Value.Uint64(), true
		case a.Key == "lease_valid" && a.Value.Kind() == slog.KindBool:
			held = a.Value.Bool()
		}
		return true
	})
	if !hasReplica || !hasKey {
		return
	}
	// A single voter takes the fast path without a lease.
	if decision == leaseDecisionHeld && !held {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.seen[id] = max(d.seen[id], decision)
}

// leaseDecisionHandler feeds the lease records to seen, drops every other
// record below info and passes the rest to out.
type leaseDecisionHandler struct {
	seen *leaseDecisions
	out  slog.Handler
}

// newLeaseDecisionHandler returns a handler that writes to os.Stderr. It does
// not wrap the default handler it replaces: slog's initial one writes through
// the log package, which slog.SetDefault points back at the new handler, and
// the two deadlock.
func newLeaseDecisionHandler(seen *leaseDecisions) slog.Handler {
	return leaseDecisionHandler{
		seen: seen,
		out:  slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}),
	}
}

func (h leaseDecisionHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= slog.LevelDebug
}

func (h leaseDecisionHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level < slog.LevelInfo {
		h.seen.observe(r)
		return nil
	}
	return h.out.Handle(ctx, r)
}

func (h leaseDecisionHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return leaseDecisionHandler{seen: h.seen, out: h.out.WithAttrs(attrs)}
}

func (h leaseDecisionHandler) WithGroup(name string) slog.Handler {
	return leaseDecisionHandler{seen: h.seen, out: h.out.WithGroup(name)}
}

// installLeaseDecisions records the lease decisions of every replica until the
// test ends. Call it before the cluster is created, so the cleanup restores
// the loggers after the hosts have closed.
func installLeaseDecisions(t *testing.T) *leaseDecisions {
	t.Helper()
	seen := newLeaseDecisions()
	logger, writer, flags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		// slog.SetDefault redirects the log package too, so its writer and
		// flags are restored after it.
		slog.SetDefault(logger)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})
	slog.SetDefault(slog.New(newLeaseDecisionHandler(seen)))
	return seen
}

// leaseRefusals is the number of lease refusals one probe read is evidence
// for: one if Raft refused the lease for that very read, else none. leading
// says whether the replica reported that it led just before the read was sent;
// it can step down in between, so it is logged and decides nothing.
func leaseRefusals(t *testing.T, replica, key uint64, decision leaseDecision, leading bool) int {
	t.Helper()
	t.Logf("probe read %d on replica %d (leading=%v before it was sent): lease decision %v", key, replica, leading, decision)
	if decision == leaseDecisionRefused {
		return 1
	}
	return 0
}

// repeatLeasePhase reports whether the isolated-leader phase runs again after
// the attempt numbered attempt, from zero, of limit: only with LeaseRead on,
// and only until a probe read was refused by the lease check.
func repeatLeasePhase(leaseRead bool, refusals, attempt, limit int) bool {
	return leaseRead && refusals == 0 && attempt+1 < limit
}

// startLeaseProbeCluster starts a three-node shard and a workload without
// clients, so a probe read shares its batch with no other read.
func startLeaseProbeCluster(t *testing.T, shardID uint64, leaseRead bool) *faultWorkload {
	t.Helper()
	cluster := newTestCluster(t, 3)
	t.Cleanup(cluster.close)
	cluster.startShardWithConfig(shardID, func(sid, rid uint64) config.Config {
		c := config.Config{ShardID: sid, ReplicaID: rid, LeaseRead: leaseRead}
		c.SetDefaults()
		return c
	})
	cluster.waitForClusterLeader(shardID, leaderElectionTimeout)
	return startFaultWorkload(t, cluster, shardID, 0, 1, &opRecorder{})
}

// TestFaults_LeaseProbe_KeepsReadsApart checks that a decision belongs to one
// read on one replica, and that a fast path without a lease is no decision.
func TestFaults_LeaseProbe_KeepsReadsApart(t *testing.T) {
	seen := newLeaseDecisions()
	logger := slog.New(newLeaseDecisionHandler(seen))
	logger.Debug(leaseRefusedRecord, "replica", uint64(1), "key", uint64(7))
	logger.Debug(leaseHeldRecord, "replica", uint64(2), "key", uint64(8), "lease_valid", true)
	logger.Debug(leaseHeldRecord, "replica", uint64(1), "key", uint64(9), "lease_valid", false)

	for _, tc := range []struct {
		replica, key uint64
		want         leaseDecision
	}{
		{1, 7, leaseDecisionRefused},
		{2, 8, leaseDecisionHeld},
		{1, 8, leaseDecisionNone},
		{2, 7, leaseDecisionNone},
		{1, 9, leaseDecisionNone},
	} {
		if got := seen.decision(tc.replica, tc.key); got != tc.want {
			t.Errorf("decision(replica %d, key %d) = %v, want %v", tc.replica, tc.key, got, tc.want)
		}
	}
}

// TestFaults_LeaseProbe_RepeatsWithoutRefusal checks when the isolated-leader
// phase runs again.
func TestFaults_LeaseProbe_RepeatsWithoutRefusal(t *testing.T) {
	const limit = 4
	for _, tc := range []struct {
		name              string
		leaseRead         bool
		refusals, attempt int
		want              bool
	}{
		{"no refusal on the first attempt", true, 0, 0, true},
		{"no refusal on the last attempt", true, 0, limit - 1, false},
		{"one refusal", true, 1, 0, false},
		{"LeaseRead off", false, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := repeatLeasePhase(tc.leaseRead, tc.refusals, tc.attempt, limit); got != tc.want {
				t.Errorf("repeatLeasePhase(%v, %d, %d, %d) = %v, want %v",
					tc.leaseRead, tc.refusals, tc.attempt, limit, got, tc.want)
			}
		})
	}
}

// TestFaults_LeaseProbe_DecisionIsSeen checks on a healthy cluster that the
// decision for a served read is found under its replica and key. It pins the
// text and the fields of the two records: a changed record fails here instead
// of turning every LeaseRead run of TestFaults_Partitions into a skip.
func TestFaults_LeaseProbe_DecisionIsSeen(t *testing.T) {
	const shardID = 1
	for _, tc := range []struct {
		name      string
		leaseRead bool
		want      leaseDecision
	}{
		{"quorum_round", false, leaseDecisionRefused},
		{"lease_held", true, leaseDecisionHeld},
	} {
		t.Run(tc.name, func(t *testing.T) {
			startFaults(t)
			decisions := installLeaseDecisions(t)
			w := startLeaseProbeCluster(t, shardID, tc.leaseRead)
			clientID := int(w.readers.Add(1))

			sent, last := 0, "no read was sent"
			defer func() {
				if t.Failed() {
					t.Logf("%d probe reads; the last: %s", sent, last)
				}
			}()
			waitForCondition(t, failoverTimeout, "a read the leader serves has the lease decision "+tc.want.String(), func() bool {
				leader := w.cluster.findLeader(shardID)
				if leader < 0 {
					return false
				}
				w.cluster.hostsMu.RLock()
				host := w.cluster.hosts[leader]
				w.cluster.hostsMu.RUnlock()
				key, err := w.probeGet(clientID, leader, host, staleReadKey)
				got := decisions.decision(uint64(leader+1), key)
				sent++
				last = fmt.Sprintf("replica %d, key %d, decision %v, error %v", leader+1, key, got, err)
				return err == nil && got == tc.want
			})
		})
	}
}

// TestFaults_LeaseProbe_StepDownIsNotEvidence sends the read a probe would
// send if the old leader stepped down right after it was seen leading. The
// lease check never sees that read, so the phase has to run again.
func TestFaults_LeaseProbe_StepDownIsNotEvidence(t *testing.T) {
	const shardID = 1
	startFaults(t)
	decisions := installLeaseDecisions(t)
	w := startLeaseProbeCluster(t, shardID, true)

	leader := w.cluster.waitForClusterLeader(shardID, failoverTimeout)
	replica := uint64(leader + 1)
	v, ok := viewOf(w.cluster, leader, shardID)
	leading := ok && v.isLeader
	if !leading {
		t.Fatalf("node[%d] did not report that it leads before the cut", leader)
	}
	netfault.Isolate(replica)
	requireInstalled(t)
	waitForCondition(t, failoverTimeout, "the isolated leader no longer reports that it leads", func() bool {
		v, ok := viewOf(w.cluster, leader, shardID)
		return ok && !v.isLeader
	})

	w.cluster.hostsMu.RLock()
	host := w.cluster.hosts[leader]
	w.cluster.hostsMu.RUnlock()
	key, err := w.probeGet(int(w.readers.Add(1)), leader, host, staleReadKey)
	if err == nil {
		t.Errorf("the isolated replica %d served a read after it stepped down", replica)
	}
	if key == 0 {
		t.Fatalf("the read on replica %d was not submitted: %v", replica, err)
	}
	decision := decisions.decision(replica, key)
	if decision != leaseDecisionNone {
		t.Errorf("lease decision of replica %d for a read sent after it stepped down = %v, want none", replica, decision)
	}
	if refusals := leaseRefusals(t, replica, key, decision, leading); !repeatLeasePhase(true, refusals, 0, 2) {
		t.Errorf("a read that met no lease check counted as %d refusals and ended the repeats", refusals)
	}
}
