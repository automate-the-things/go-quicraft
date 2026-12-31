//go:build integration

package upgrade

import (
	"fmt"
	"testing"
)

// bothModes runs fn once without and once with at-rest encryption.
func bothModes(t *testing.T, fn func(t *testing.T, encrypted bool)) {
	t.Run("plain", func(t *testing.T) { fn(t, false) })
	t.Run("encrypted", func(t *testing.T) { fn(t, true) })
}

// startOld starts the three replicas on the old build, waits for each to
// serve and report the old commit, and starts the clients.
func startOld(h *harness, oldB build) {
	h.t.Helper()
	for _, r := range h.reps {
		h.start(r, oldB)
	}
	for _, r := range h.reps {
		h.waitServing(r)
	}
	h.startClients()
	h.converge("old cluster")
}

// finish stops the clients and checks every acknowledged write on every
// replica, and that the readers had linearizable reads answered.
func finish(h *harness) {
	h.t.Helper()
	h.stopClients()
	n := h.converge("final")
	if h.reads.Load() == 0 {
		h.fatalf("no linearizable read of an acknowledged write was answered")
	}
	h.t.Logf("final: %d acknowledged writes on all %d replicas; %d linearizable reads matched", n, replicas, h.reads.Load())
}

// rollingUpgrade restarts each replica in turn on the new build over its
// directories, under constant writes. Each first starts on the new build
// isolated from its peers (no transport) and must serve a write it applied
// before it stopped, recovered from its own directories, while the transport
// boundary shows it reached none of them: the harness holds its raft address
// and it owns no UDP socket, and it lacks a write they committed while it was
// stopped (#1512, #1537). With killed set, every second replica is SIGKILLed
// instead of stopped, and the first is SIGKILLed on its first
// new-build start, held at the checkpoint after StartShard has returned (its
// WAL open, its shard started) and before it serves, and must have died by
// that SIGKILL.
func rollingUpgrade(t *testing.T, encrypted, killed bool) {
	oldB, newB := builds(t)
	h := newHarness(t, encrypted)
	startOld(h, oldB)
	for i, r := range h.reps {
		ids := dirIDs(t, r)
		before := h.puts.Load()
		step := fmt.Sprintf("upgrade of replica %d", r.id+1)
		// The marker is applied on r (a linearizable read on r saw it) before
		// it stops; it must come back from r's own directories.
		mk, mv := h.readAfterStep(r, "marker before the "+step)
		how := "stopped"
		if killed && i%2 == 1 {
			h.kill(r)
			how = "SIGKILLed"
		} else {
			h.shutdown(r)
		}
		// A write the peers commit while r is stopped: the isolated r must
		// not hold it. From r's first new-build start until the isolation
		// check, the harness holds r's raft address, r's transport boundary.
		peer := h.reps[(i+1)%len(h.reps)]
		ik, _ := h.readAfterStep(peer, "write while replica stopped in the "+step)
		terms := h.peerTerms(r, step)
		held := h.holdRaftAddr(r, step)
		if killed && i == 0 {
			h.startIsolatedHeld(r, newB, "shard-started")
			h.killAtCheckpoint(r, "shard-started")
			how += ", then SIGKILLed on the new build held after StartShard had returned, before it served"
		}
		// Isolated from its peers, the new build must serve the marker from
		// what it recovered locally; only then does it rejoin.
		h.startIsolated(r, newB)
		h.waitLocal(r, mk, mv, step)
		h.assertIsolated(r, ik, held, terms, step)
		h.shutdown(r)
		h.start(r, newB)
		h.waitServing(r)
		if got := dirIDs(t, r); got != ids {
			h.fatalf("replica %d came back on other directories: %s, was %s", r.id+1, got, ids)
		}
		h.readAfterStep(r, step)
		h.waitAcks(10, "after the "+step)
		n := h.converge(step)
		t.Logf("%s: %s, recovered its marker write on the new build isolated from its peers, restarted over %s; %d writes acknowledged during the step; all %d acknowledged writes on every replica",
			step, how, ids, h.puts.Load()-before, n)
	}
	for _, r := range h.reps {
		h.assertVersion(r)
	}
	finish(h)
}

// TestUpgrade_FromPreviousCandidateKeepsAcknowledgedWrites: a rolling
// upgrade from the previous build, one replica at a time under constant
// writes, keeps every acknowledged write on every replica and needs no wipe.
func TestUpgrade_FromPreviousCandidateKeepsAcknowledgedWrites(t *testing.T) {
	bothModes(t, func(t *testing.T, encrypted bool) { rollingUpgrade(t, encrypted, false) })
}

// TestUpgrade_KilledDuringUpgrade: the same upgrade with replica 2 SIGKILLed
// on the old build instead of stopped, and replica 1 SIGKILLed on its first
// start on the new build, after StartShard has returned and before it serves.
func TestUpgrade_KilledDuringUpgrade(t *testing.T) {
	bothModes(t, func(t *testing.T, encrypted bool) { rollingUpgrade(t, encrypted, true) })
}

// snapshotCatchUp SIGKILLs victim, waits until every replica in others has
// compacted its log past what victim holds, restarts victim on build b and
// requires it to catch up from a snapshot the cluster sends.
func snapshotCatchUp(h *harness, victim *replica, b build, others []*replica, from string) {
	h.t.Helper()
	pre := h.waitSnap(victim, "an applied index", func(s snapStatus) bool { return s.Applied > 0 })
	h.kill(victim)
	// Entries the victim applied between the read above and the kill are
	// few; the margin puts the others' compaction past its whole log.
	past := pre.Applied + 2*snapshotEntries
	var floor uint64
	for i, o := range others {
		s := h.waitSnap(o, fmt.Sprintf("a log compaction past index %d", past),
			func(s snapStatus) bool { return s.Compacted > past })
		if i == 0 || s.Compacted < floor {
			floor = s.Compacted
		}
	}
	h.start(victim, b)
	h.waitServing(victim)
	post := h.waitSnap(victim, fmt.Sprintf("a recovery from %s at index %d or later", from, floor),
		func(s snapStatus) bool { return s.SMRecoveries > 0 && s.Recovered >= floor })
	step := fmt.Sprintf("replica %d on the %s build catching up from %s", victim.id+1, b.name, from)
	h.readAfterStep(victim, step)
	n := h.converge(step)
	h.t.Logf("%s: killed at applied index %d, the cluster compacted through %d, recovered from the snapshot at index %d; all %d acknowledged writes on every replica",
		step, pre.Applied, floor, post.Recovered, n)
}

// TestUpgrade_SnapshotAcrossBuilds: a replica restarted on the new build
// catches up from an old-build leader's snapshot, and an old-build replica
// catches up from a new-build leader's snapshot.
func TestUpgrade_SnapshotAcrossBuilds(t *testing.T) {
	bothModes(t, func(t *testing.T, encrypted bool) {
		oldB, newB := builds(t)
		h := newHarness(t, encrypted)
		startOld(h, oldB)
		a, b, c := h.reps[0], h.reps[1], h.reps[2]

		// Old to new: a and b (old) are the only voters up, so the
		// snapshot c receives is an old-build leader's.
		snapshotCatchUp(h, c, newB, []*replica{a, b}, "an old-build snapshot")

		h.shutdown(a)
		h.start(a, newB)
		h.waitServing(a)
		h.converge("upgrade of replica 1")

		// New to old: a and c (new) are the only voters up, so the
		// snapshot b, back on the old build, receives is a new-build
		// leader's.
		snapshotCatchUp(h, b, oldB, []*replica{a, c}, "a new-build snapshot")

		h.shutdown(b)
		h.start(b, newB)
		h.waitServing(b)
		h.converge("upgrade of replica 2")
		finish(h)
	})
}
