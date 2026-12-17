//go:build integration

package upgrade

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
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
// directories, under constant writes. With killed set, every second replica
// is SIGKILLed instead of stopped, and the first is SIGKILLed again right
// after its first start on the new build.
// rollingUpgrade restarts each replica in turn on the new build over its
// directories, under constant writes. Before each restart the replica holds
// a marker write; its first start on the new build hears no peer and must
// serve the marker from its own directories before it rejoins. With killed
// set, every second replica is SIGKILLed instead of stopped, and the first
// is SIGKILLed on the new build once its WAL is open, before that check.
func rollingUpgrade(t *testing.T, encrypted, killed bool) {
	oldB, newB := builds(t)
	h := newHarness(t, encrypted)
	startOld(h, oldB)
	for i, r := range h.reps {
		step := fmt.Sprintf("upgrade of replica %d", r.id+1)
		ids := dirIDs(t, r)
		mk, mv := h.markLocal(r, step)
		before := h.puts.Load()
		how := "stopped"
		if killed && i%2 == 1 {
			h.kill(r)
			how = "SIGKILLed"
		} else {
			h.shutdown(r)
		}
		if killed && i == 0 {
			h.crashAfterWALOpen(r, newB, step)
			how += ", SIGKILLed on the new build once its WAL was open"
		}
		h.recoverIsolated(r, newB, mk, mv, step)
		h.start(r, newB)
		h.waitServing(r)
		if got := dirIDs(t, r); got != ids {
			h.fatalf("replica %d came back on other directories: %s, was %s", r.id+1, got, ids)
		}
		h.readAfterStep(r, step)
		h.waitAcks(10, "after the "+step)
		n := h.converge(step)
		t.Logf("%s: %s, recovered its marker on the new build with no peer, restarted over %s; %d writes acknowledged during the step; all %d acknowledged writes on every replica",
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

// TestUpgrade_KilledDuringUpgrade: the same upgrade with SIGKILLs instead of
// clean stops, one of them right after a replica's first start on the new
// build.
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

// TestUpgrade_IsolatedStartSeesALostDirectory: the no-peer start the rolling
// upgrade makes before a replica rejoins tells recovered state from state
// the cluster would resend. A replica whose directories were emptied in
// place serves, with no peer, without its acknowledged marker.
func TestUpgrade_IsolatedStartSeesALostDirectory(t *testing.T) {
	_, newB := builds(t)
	h := newHarness(t, false)
	startOld(h, newB)
	r := h.reps[0]
	step := "emptied replica 1"
	k, v := h.markLocal(r, step)
	h.shutdown(r)
	for _, d := range []string{r.spec.WALDir, r.spec.NodeHostDir} {
		entries, err := os.ReadDir(d)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if err := os.RemoveAll(filepath.Join(d, e.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	h.startSpec(r, newB, r.isolatedSpecPath)
	// Long enough for a replica that kept its state to have applied it.
	got, found, err := h.waitLocal(r, k, v, 10*time.Second, step)
	if err != nil {
		h.fatalf("%s: no answer from the emptied replica with no peer: %v", step, err)
	}
	if found {
		h.fatalf("%s: the emptied replica, with no peer, served the marker %s=%q: the isolated start does not isolate it", step, k, got)
	}
	h.shutdown(r)
	h.stopClients()
}
