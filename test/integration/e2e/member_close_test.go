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

//go:build integration

package e2e_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// cutOff is the index of the host whose connections the other two close.
const cutOff = 2

// newMemberCloseCluster starts a three-host shard with the shared-key hook
// on every host, moves leadership to replica 1 so the host that is cut off
// is a follower, and waits until hosts 0 and 1 hold a connection in each
// direction, so the counts between them are settled before a test reads
// them.
func newMemberCloseCluster(t *testing.T) (*testCluster, []*smTracker, []*sharedKeyVerifier, []*atomic.Int32) {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	verifiers := []*sharedKeyVerifier{{key: key}, {key: key}, {key: key}}
	cluster, refusals := newPeerVerifierCluster(t, []quicraft.PeerVerifier{verifiers[0], verifiers[1], verifiers[2]})
	t.Cleanup(cluster.close)

	trackers := cluster.startShard(1)
	cluster.waitForClusterLeader(1, leaderElectionTimeout)
	waitForCondition(t, leaderElectionTimeout, "replica 1 to lead the shard", func() bool {
		if cluster.findLeader(1) == 0 {
			return true
		}
		if h := cluster.leaderHost(1); h != nil {
			tctx, tcancel := context.WithTimeout(context.Background(), defaultTimeout)
			_ = h.RequestLeaderTransfer(tctx, 1, 1)
			tcancel()
		}
		return false
	})
	proposeAndWait(t, cluster, trackers, 1, "mc-setup", "ready")
	waitForReplication(t, cluster, trackers, 1, "mc-setup", "ready", defaultTimeout)
	settleVerifyCounts(t, cluster, trackers, verifiers)
	return cluster, trackers, verifiers, refusals
}

// verifyCounts returns, for every ordered pair of hosts, how many times the
// first host's hook verified the second.
func verifyCounts(cluster *testCluster, verifiers []*sharedKeyVerifier) [3][3]int {
	var counts [3][3]int
	for i := range 3 {
		for j := range 3 {
			if i != j {
				counts[i][j] = verifiers[i].verifiesOf(cluster.ids[j])
			}
		}
	}
	return counts
}

// settleVerifyCounts waits until the Verify counts of all three pairs stay
// the same across several commits that every host, hosts 1 and 2 included,
// has applied. First contact between two hosts can cost more than one Verify
// per direction (a dial race), so a fixed count is not a settled one.
func settleVerifyCounts(t *testing.T, cluster *testCluster, trackers []*smTracker, verifiers []*sharedKeyVerifier) {
	t.Helper()
	const stableRounds = 3
	deadline := time.Now().Add(defaultTimeout)
	last, stable := verifyCounts(cluster, verifiers), 0
	for round := 0; stable < stableRounds; round++ {
		if time.Now().After(deadline) {
			t.Fatalf("Verify counts did not settle within %v: %v", defaultTimeout, last)
		}
		key, value := fmt.Sprintf("mc-settle-%d", round), "settled"
		proposeAndWait(t, cluster, trackers, 1, key, value)
		waitForReplication(t, cluster, trackers, 1, key, value, defaultTimeout)
		now := verifyCounts(cluster, verifiers)
		if now == last {
			stable++
		} else {
			last, stable = now, 0
		}
	}
}

// closeCutOff makes hosts 0 and 1 close their connections with the host
// that is cut off. Host 0 leads, so it holds a connection with the cut-off
// host and must close at least one; host 1 is a follower like the cut-off
// host, and two followers need not have connected at all.
func closeCutOff(t *testing.T, cluster *testCluster) {
	t.Helper()
	for _, i := range []int{0, 1} {
		identity := cluster.ids[cutOff]
		if i == 0 {
			// Host 0 passes the hex digits in upper case: the call must
			// lower them before the lookup.
			identity = "spki:" + strings.ToUpper(strings.TrimPrefix(identity, "spki:"))
		}
		n, err := cluster.hosts[i].CloseMemberConnections(identity)
		if err != nil {
			t.Fatalf("host %d CloseMemberConnections: %v", i, err)
		}
		if i == 0 && n == 0 {
			t.Fatalf("the leader's host closed no connection with host %d", cutOff)
		}
	}
}

// TestCloseMemberConnections_OthersStayConnected: two hosts close the third's
// connections. Their connections with each other are not touched (their
// Verify counts for each other do not move), the shard keeps committing, and
// the third reconnects, proving again, and catches up.
func TestCloseMemberConnections_OthersStayConnected(t *testing.T) {
	cluster, trackers, verifiers, refusals := newMemberCloseCluster(t)
	ids := cluster.ids
	between01, between10 := verifiers[0].verifiesOf(ids[1]), verifiers[1].verifiesOf(ids[0])
	of2on0 := verifiers[0].verifiesOf(ids[cutOff])
	of0on2 := verifiers[cutOff].verifiesOf(ids[0])

	closeCutOff(t, cluster)

	for i := range 3 {
		key, value := fmt.Sprintf("mc-others-%d", i), fmt.Sprintf("value-%d", i)
		proposeAndWait(t, cluster, trackers, 1, key, value)
		waitForReplication(t, cluster, trackers, 1, key, value, defaultTimeout)
	}
	waitForCondition(t, defaultTimeout, "the cut-off host and the leader's host to prove themselves to each other again", func() bool {
		return verifiers[0].verifiesOf(ids[cutOff]) > of2on0 &&
			verifiers[cutOff].verifiesOf(ids[0]) > of0on2
	})
	if got := verifiers[0].verifiesOf(ids[1]); got != between01 {
		t.Fatalf("host 0 verified host 1 %d times, %d before the call: a connection between them was closed", got, between01)
	}
	if got := verifiers[1].verifiesOf(ids[0]); got != between10 {
		t.Fatalf("host 1 verified host 0 %d times, %d before the call: a connection between them was closed", got, between10)
	}
	// The cut-off host may report a refusal of its own: an exchange the call
	// ended on its side can end as one.
	for i, r := range refusals[:cutOff] {
		if n := r.Load(); n != 0 {
			t.Fatalf("host %d refused %d peers, want 0", i, n)
		}
	}
}

// TestCloseMemberConnections_RefusedMemberCannotReconnect: two hosts refuse
// the third's identity and then close its connections. The leader's host
// reports the refusal, a value committed afterwards does not reach the third while the
// other two have it, and membership is unchanged. Once the refusal is lifted
// the third catches up without being added again.
func TestCloseMemberConnections_RefusedMemberCannotReconnect(t *testing.T) {
	cluster, trackers, verifiers, refusals := newMemberCloseCluster(t)
	ids := cluster.ids
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	defer cancel()
	before, err := cluster.hosts[0].SyncGetShardMembership(ctx, 1)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	r0 := refusals[0].Load()

	// The hook first, then the call.
	verifiers[0].refuse(ids[cutOff], true)
	verifiers[1].refuse(ids[cutOff], true)
	closeCutOff(t, cluster)
	waitForCondition(t, defaultTimeout, "the leader's host to report refusing the cut-off host", func() bool {
		return refusals[0].Load() > r0
	})

	const key, value = "mc-refused", "after-the-call"
	proposeAndWait(t, cluster, trackers, 1, key, value)
	for _, idx := range []int{0, 1} {
		waitForCondition(t, defaultTimeout, fmt.Sprintf("host %d applies %s", idx, key), func() bool {
			sm := resolveStateMachine(cluster, trackers, 1, idx)
			if sm == nil {
				return false
			}
			got, ok := sm.Get(key)
			return ok && got == value
		})
	}
	// The cut-off host keeps trying and is refused again after the value
	// was committed; it still does not hold the value.
	again := refusals[0].Load()
	waitForCondition(t, defaultTimeout, "the cut-off host to be refused again", func() bool {
		return refusals[0].Load() > again
	})
	if sm := resolveStateMachine(cluster, trackers, 1, cutOff); sm != nil {
		if _, ok := sm.Get(key); ok {
			t.Fatalf("the refused host applied %s, committed after its connections were closed", key)
		}
	}
	after, err := cluster.hosts[0].SyncGetShardMembership(ctx, 1)
	if err != nil {
		t.Fatalf("SyncGetShardMembership: %v", err)
	}
	if !maps.Equal(before.Nodes, after.Nodes) || !maps.Equal(before.Identities, after.Identities) {
		t.Fatalf("membership changed: nodes %v -> %v, identities %v -> %v",
			before.Nodes, after.Nodes, before.Identities, after.Identities)
	}

	verifiers[0].refuse(ids[cutOff], false)
	verifiers[1].refuse(ids[cutOff], false)
	waitForReplication(t, cluster, trackers, 1, key, value, defaultTimeout)
}
