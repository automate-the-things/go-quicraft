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

// This file deliberately carries NO build tag, unlike the suites that drive the
// injector. The injector's own logic must be tested in an ordinary build,
// because a defect in it does not produce a failure — it produces a partition
// test that passes against a perfectly healthy cluster. That is the exact class
// of vacuous gate this package was written to eliminate, so leaving the
// eliminator itself untested would be self-defeating.
package netfault

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// reset returns the injector to its pristine state. Every test starts from it,
// because the state is process-global by design.
func reset(t *testing.T) {
	t.Helper()
	Heal()
	// Settle the copies an earlier test decided and left on no timer.
	held.Store(0)
	t.Cleanup(Heal)
}

// TestDropIsFalseWhenNothingIsInjected pins the production-shaped case: with no
// faults installed, nothing is dropped. If this were ever true by accident the
// transport would silently discard traffic in the tagged build.
func TestDropIsFalseWhenNothingIsInjected(t *testing.T) {
	reset(t)
	if Drop(1, 2, 3) {
		t.Fatal("Drop reported true with no faults installed")
	}
	if got := BlockedCount(); got != 0 {
		t.Fatalf("BlockedCount() = %d with no faults installed, want 0", got)
	}
}

// TestBlockLinkIsDirectional is the property asymmetric-partition tests rest on.
// Blocking A->B must leave B->A intact; if BlockLink were symmetric, every
// "asymmetric" test would silently be testing a full partition instead.
func TestBlockLinkIsDirectional(t *testing.T) {
	reset(t)
	BlockLink(2, 3)

	if !Drop(1, 2, 3) {
		t.Error("the blocked edge 2->3 was not dropped")
	}
	if Drop(1, 3, 2) {
		t.Error("blocking 2->3 also dropped 3->2; the cut is symmetric, so no " +
			"asymmetric partition can be expressed")
	}
	if Drop(1, 2, 4) {
		t.Error("blocking 2->3 also dropped an unrelated edge 2->4")
	}
	if got := BlockedCount(); got != 1 {
		t.Errorf("BlockedCount() = %d after one BlockLink, want 1", got)
	}

	HealLink(2, 3)
	if Drop(1, 2, 3) {
		t.Error("HealLink did not restore the edge")
	}
}

// TestIsolateCutsBothDirections pins the primitive the deposed-leader tests use.
// An isolated replica must be unable to send OR receive; if only one direction
// were cut it would still hear a quorum, or still be heard by one, and would not
// be isolated at all.
func TestIsolateCutsBothDirections(t *testing.T) {
	reset(t)
	Isolate(3)

	if !Drop(1, 3, 1) {
		t.Error("an isolated replica could still SEND")
	}
	if !Drop(1, 1, 3) {
		t.Error("an isolated replica could still RECEIVE")
	}
	if Drop(1, 1, 2) {
		t.Error("isolating 3 also dropped traffic between 1 and 2")
	}
	if got := BlockedCount(); got != 1 {
		t.Errorf("BlockedCount() = %d after one Isolate, want 1", got)
	}

	Rejoin(3)
	if Drop(1, 3, 1) || Drop(1, 1, 3) {
		t.Error("Rejoin did not restore the isolated replica")
	}
}

// TestPartitionCutsAcrossAndNotWithin is what makes a split-brain test mean
// anything: each side must remain internally connected so it can elect among
// itself, while nothing crosses the cut. A partition that also severed traffic
// WITHIN a side would prevent either side from electing, and a
// "minority cannot elect" test would pass for the wrong reason.
func TestPartitionCutsAcrossAndNotWithin(t *testing.T) {
	reset(t)
	left, right := []uint64{1, 2}, []uint64{3, 4, 5}
	Partition(left, right)

	for _, a := range left {
		for _, b := range right {
			if !Drop(1, a, b) {
				t.Errorf("edge %d->%d crosses the cut but was not dropped", a, b)
			}
			if !Drop(1, b, a) {
				t.Errorf("edge %d->%d crosses the cut but was not dropped", b, a)
			}
		}
	}
	if Drop(1, 1, 2) || Drop(1, 2, 1) {
		t.Error("traffic WITHIN the left side was dropped; that side cannot elect")
	}
	if Drop(1, 3, 4) || Drop(1, 4, 5) {
		t.Error("traffic WITHIN the right side was dropped; that side cannot elect")
	}

	// 2 x 3 pairs, both directions.
	if got, want := BlockedCount(), 12; got != want {
		t.Errorf("BlockedCount() = %d, want %d", got, want)
	}
}

// TestHealRemovesEverything pins the cleanup every test registers with
// t.Cleanup. The state is process-global, so a fault left standing leaks into
// whatever runs next — and it would leak as a test failing for a reason that has
// nothing to do with what it asserts.
func TestHealRemovesEverything(t *testing.T) {
	reset(t)
	BlockLink(1, 2)
	Isolate(4)
	Partition([]uint64{1}, []uint64{5})
	if BlockedCount() == 0 {
		t.Fatal("fixture installed no faults")
	}

	Heal()

	if got := BlockedCount(); got != 0 {
		t.Fatalf("BlockedCount() = %d after Heal, want 0", got)
	}
	for _, e := range [][2]uint64{{1, 2}, {4, 1}, {1, 4}, {1, 5}, {5, 1}} {
		if Drop(1, e[0], e[1]) {
			t.Errorf("edge %d->%d still dropped after Heal", e[0], e[1])
		}
	}
}

// TestMutatorsAreSafeUnderConcurrentReads exercises the copy-on-write
// publication. The send path calls Drop from every sender goroutine while a test
// flips a partition, so a mutator that edited a published map in place would be
// a data race in the suite that is supposed to be finding races.
func TestMutatorsAreSafeUnderConcurrentReads(t *testing.T) {
	reset(t)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = Drop(1, 2, 3)
					_ = BlockedCount()
				}
			}
		}()
	}

	for i := uint64(0); i < 200; i++ {
		BlockLink(i, i+1)
		Isolate(i)
		HealLink(i, i+1)
		Rejoin(i)
	}
	close(stop)
	wg.Wait()

	if got := BlockedCount(); got != 0 {
		t.Fatalf("BlockedCount() = %d after paired install/remove, want 0", got)
	}
}

// TestShardIDIsNotConsulted pins that cuts are node-level, which is what a
// network partition actually is. If the shard were part of the key, a partition
// installed by one test would not affect a shard it did not name, and a
// multi-shard host would keep replicating across a cut that was supposed to be
// total.
func TestShardIDIsNotConsulted(t *testing.T) {
	reset(t)
	BlockLink(1, 2)
	for _, shard := range []uint64{0, 1, 7, 1 << 40} {
		if !Drop(shard, 1, 2) {
			t.Errorf("edge 1->2 was not dropped for shard %d; the cut is "+
				"per-shard rather than per-node", shard)
		}
	}
}

// planRun installs one seeded plan and returns the first n decisions on the
// directed link from->to. Between them it also decides on the reverse link, so
// a run proves the decisions of one link do not depend on traffic on another.
func planRun(seed int64, f LinkFaults, from, to uint64, n int) []Action {
	Heal()
	SetSeed(seed)
	SetLinkFaults(from, to, f)
	SetLinkFaults(to, from, f)
	out := make([]Action, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, Decide(1, from, to))
		if i%3 == 0 {
			Decide(1, to, from)
		}
	}
	return out
}

// TestPlan_SameSeedSameFaults pins what makes a fault run worth reporting:
// the seed alone fixes every decision on a link. Two runs with one seed must
// agree decision for decision, and a different seed must give a different
// schedule, or the printed seed reproduces nothing.
func TestPlan_SameSeedSameFaults(t *testing.T) {
	reset(t)
	seed := time.Now().UnixNano()
	t.Logf("netfault seed %d", seed)
	f := LinkFaults{Loss: 0.2, Duplicate: 0.2, Delay: time.Millisecond, Jitter: 5 * time.Millisecond}

	first := planRun(seed, f, 1, 2, 300)
	c := Injected()
	if c.Dropped == 0 || c.Delayed == 0 || c.Duplicated == 0 {
		t.Fatalf("Injected() = %+v after 300 faulted decisions, want every counter non-zero", c)
	}
	second := planRun(seed, f, 1, 2, 300)
	for i := range first {
		if decision(first[i]) != decision(second[i]) {
			t.Fatalf("seed %d: decision %d differs between runs: %+v vs %+v", seed, i, first[i], second[i])
		}
	}

	other := seed + 1
	t.Logf("netfault seed %d (second seed)", other)
	third := planRun(other, f, 1, 2, 300)
	same := true
	for i := range first {
		if decision(first[i]) != decision(third[i]) {
			same = false
			break
		}
	}
	if same {
		t.Fatalf("seeds %d and %d gave the identical schedule", seed, other)
	}
}

// TestPlan_DelayReordersOneLink pins reordering: per-message delays on one
// directed link must let a later message overtake an earlier one, while every
// other link, including the reverse direction, sees no fault at all.
func TestPlan_DelayReordersOneLink(t *testing.T) {
	reset(t)
	seed := time.Now().UnixNano()
	t.Logf("netfault seed %d", seed)
	SetSeed(seed)
	const base, jitter = time.Millisecond, 10 * time.Millisecond
	SetLinkFaults(1, 2, LinkFaults{Delay: base, Jitter: jitter})
	if got := BlockedCount(); got != 1 {
		t.Fatalf("BlockedCount() = %d after one SetLinkFaults, want 1", got)
	}

	const n, gap = 200, 100 * time.Microsecond
	arrival := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		a := Decide(1, 1, 2)
		if a.Drop || a.Duplicates != 0 {
			t.Fatalf("decision %d = %+v; a delay-only link dropped or duplicated", i, a)
		}
		if a.Delay < base || a.Delay >= base+jitter {
			t.Fatalf("decision %d delay %v outside [%v, %v)", i, a.Delay, base, base+jitter)
		}
		arrival[i] = time.Duration(i)*gap + a.Delay
	}
	reordered := false
	for i := 1; i < n && !reordered; i++ {
		for j := 0; j < i; j++ {
			if arrival[i] < arrival[j] {
				reordered = true
				break
			}
		}
	}
	if !reordered {
		t.Fatal("no later message overtook an earlier one on the delayed link")
	}
	if got := Injected().Delayed; got != n {
		t.Fatalf("Injected().Delayed = %d, want %d", got, n)
	}

	for _, l := range [][2]uint64{{2, 1}, {1, 3}, {3, 1}, {2, 3}, {3, 2}} {
		if a := Decide(1, l[0], l[1]); a != (Action{}) {
			t.Errorf("link %d->%d got %+v; only 1->2 carries faults", l[0], l[1], a)
		}
	}
}

// TestPlan_HealClearsEverything pins cleanup: the state is process-global, so
// Heal must remove link faults, partitions, the per-link sequence and the
// counters, or one test's schedule leaks into the next.
func TestPlan_HealClearsEverything(t *testing.T) {
	reset(t)
	seed := time.Now().UnixNano()
	t.Logf("netfault seed %d", seed)
	f := LinkFaults{Loss: 0.3, Duplicate: 0.3, Delay: time.Millisecond, Jitter: time.Millisecond}
	before := planRun(seed, f, 1, 2, 50)
	BlockLink(2, 3)
	Isolate(4)

	Heal()
	for _, l := range [][2]uint64{{1, 2}, {2, 1}, {2, 3}, {4, 1}, {1, 4}} {
		if a := Decide(1, l[0], l[1]); a != (Action{}) {
			t.Errorf("after Heal link %d->%d got %+v, want the zero action", l[0], l[1], a)
		}
	}
	if got := BlockedCount(); got != 0 {
		t.Errorf("BlockedCount() = %d after Heal, want 0", got)
	}
	if c := Injected(); c != (Counters{}) {
		t.Errorf("Injected() = %+v after Heal, want zero", c)
	}

	// The per-link sequence restarts too: the same seed replays from the top.
	after := planRun(seed, f, 1, 2, 50)
	for i := range before {
		if decision(before[i]) != decision(after[i]) {
			t.Fatalf("decision %d after Heal = %+v, want %+v", i, after[i], before[i])
		}
	}
}

// TestSetSeedKeepsDeliveryObserver reseeds an installed link and then reports
// its receptions: the reseeded plan must still count reordering, not panic on
// a missing observer.
func TestSetSeedKeepsDeliveryObserver(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	SetSeed(7)
	first, second := Decide(1, 1, 2), Decide(1, 1, 2)
	if first.Seq == 0 || second.Seq <= first.Seq {
		t.Fatalf("Decide numbered the link's messages %d then %d, want increasing positions", first.Seq, second.Seq)
	}
	first.Sent(10)
	second.Sent(20)
	Received(1, 2, 20)
	Received(1, 2, 10)
	if got := Inversions(1, 2); got != 1 {
		t.Fatalf("Inversions(1, 2) = %d after receiving the second message before the first, want 1", got)
	}
}

// TestReceivedCountsFirstDeliveryOfDistinctMessages pins the receiver-side
// reorder count: only the first reception of a message counts, so a late
// duplicate of an earlier message is not an inversion; a reception the
// injector cannot match to a sent message is ignored; and two distinct
// messages with the same content are not judged, as neither reception can be
// told from a duplicate.
func TestReceivedCountsFirstDeliveryOfDistinctMessages(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	var sends [5]Action
	for i := range sends {
		sends[i] = Decide(1, 1, 2)
	}
	sends[0].Sent(1)
	sends[1].Sent(2)
	sends[2].Sent(3)
	Received(1, 2, 1)
	Received(1, 2, 2)
	Received(1, 2, 1) // a duplicate of the first, received after the second
	Received(1, 2, 99)
	Received(1, 2, 3)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d for distinct messages first received in send order, want 0", got)
	}
	// Registered out of order, as concurrent senders on one link may.
	sends[4].Sent(7)
	sends[3].Sent(7)
	Received(1, 2, 7)
	Received(1, 2, 7)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d for two equal messages, want 0", got)
	}
	Action{}.Sent(0) // a message without a send position is not tracked
	Received(1, 2, 0)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d after an untracked message, want 0", got)
	}
}

// TestReceivedDuplicateDoesNotStandInForLaterEqualMessage sends A1, B2 and A3,
// where A1 and A3 carry the same content and A1 is duplicated, and receives
// A1, its duplicate, B2 and A3: every first delivery is in send order, so the
// duplicate must not take A3's send position and make B2 look reordered.
func TestReceivedDuplicateDoesNotStandInForLaterEqualMessage(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	const keyA, keyB = 1, 2
	a1, b2, a3 := Decide(1, 1, 2), Decide(1, 1, 2), Decide(1, 1, 2)
	a1.Sent(keyA)
	b2.Sent(keyB)
	a3.Sent(keyA)
	Received(1, 2, keyA) // A1
	Received(1, 2, keyA) // the duplicate of A1
	Received(1, 2, keyB) // B2
	Received(1, 2, keyA) // A3
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d for A1, dup A1, B2, A3 received in send order, want 0", got)
	}
}

// decision is a without its delivery observer: the part of an action a seed
// fixes, comparable across plans.
func decision(a Action) Action {
	a.order = nil
	return a
}

// TestSentBindsToDecidingObserver decides messages under one plan, reseeds the
// link, and registers them only then: they belong to the run that numbered
// them, so the reseeded run neither judges them nor counts their receptions.
// The same holds for a plan reinstalled after it was cleared.
func TestSentBindsToDecidingObserver(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	old1, old2, old3 := Decide(1, 1, 2), Decide(1, 1, 2), Decide(1, 1, 2)
	SetSeed(9)
	fresh := Decide(1, 1, 2) // position 1 of the new run
	fresh.Sent(100)
	Received(1, 2, 100)
	// Registered after the reseed, received after the new run's first
	// message: had they joined the new run, old1 and old2 would be
	// inversions below it.
	old3.Sent(3)
	old1.Sent(1)
	old2.Sent(2)
	Received(1, 2, 3)
	Received(1, 2, 1)
	Received(1, 2, 2)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d after messages decided before a reseed were registered and received, want 0", got)
	}
	// A plan cleared and installed again starts a new observer too.
	SetLinkFaults(1, 2, LinkFaults{})
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	fresh.Sent(200)
	next := Decide(1, 1, 2)
	next.Sent(300)
	Received(1, 2, 300)
	Received(1, 2, 200)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d after a message of a cleared plan was received behind the new plan's, want 0", got)
	}
}

// TestPartitionedCountsOnlyCutDrops checks that random link loss is counted
// as a drop and as a loss but not as a partition drop, and that a cut counts
// as a drop and a partition drop but not as a loss.
func TestPartitionedCountsOnlyCutDrops(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Loss: 1})
	if a := Decide(1, 1, 2); !a.Drop {
		t.Fatalf("a link with loss 1 delivered: %+v", a)
	}
	if c := Injected(); c.Dropped != 1 || c.Partitioned != 0 || c.Lost != 1 {
		t.Fatalf("after one random loss Injected() = %+v, want 1 dropped, 0 partitioned and 1 lost", c)
	}
	Isolate(3)
	Decide(1, 3, 1)
	Decide(1, 1, 3)
	if c := Injected(); c.Dropped != 3 || c.Partitioned != 2 || c.Lost != 1 {
		t.Fatalf("after two drops by the cut Injected() = %+v, want 3 dropped, 2 partitioned and 1 lost", c)
	}
}

// TestCutDroppedCountsPerEdge checks that CutDropped counts a partition's
// drops on the edge they happened on, ignores random loss, and survives Heal.
func TestCutDroppedCountsPerEdge(t *testing.T) {
	reset(t)
	base12, base21, base13 := CutDropped(1, 2), CutDropped(2, 1), CutDropped(1, 3)
	SetLinkFaults(1, 3, LinkFaults{Loss: 1})
	if a := Decide(1, 1, 3); !a.Drop {
		t.Fatalf("a link with loss 1 delivered: %+v", a)
	}
	BlockLink(1, 2)
	Decide(1, 1, 2)
	Decide(1, 1, 2)
	Decide(1, 2, 1) // the reverse edge is not blocked
	Heal()
	if got := CutDropped(1, 2) - base12; got != 2 {
		t.Fatalf("CutDropped(1, 2) rose by %d, want 2", got)
	}
	if got := CutDropped(2, 1) - base21; got != 0 {
		t.Fatalf("CutDropped(2, 1) rose by %d on an open edge, want 0", got)
	}
	if got := CutDropped(1, 3) - base13; got != 0 {
		t.Fatalf("CutDropped(1, 3) rose by %d for random loss, want 0", got)
	}
}

// TestHeldCopiesOutliveHeal checks that a copy Decide delays is pending until
// its timer is reported settled, through a Heal, so a caller can wait for the
// network to drain.
func TestHeldCopiesOutliveHeal(t *testing.T) {
	reset(t)
	before := Holds()
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond, Duplicate: 1})
	if a := Decide(1, 1, 2); a.Delay <= 0 || a.Duplicates != 1 {
		t.Fatalf("Decide on a delayed, always duplicated link = %+v", a)
	}
	Heal()
	if got := Pending(); got != 2 {
		t.Fatalf("Pending() = %d after a delayed message with one duplicate and a Heal, want 2", got)
	}
	Settle()
	Settle()
	if got := Pending(); got != 0 {
		t.Fatalf("Pending() = %d after both held copies settled, want 0", got)
	}
	if got := Holds() - before; got != 2 {
		t.Fatalf("Holds() advanced by %d, want 2", got)
	}
}

// TestDecideRegistersHolds checks that Decide registers every delayed copy it
// asks for before it returns, so no decided copy is outside Pending even
// before the transport has put it on a timer.
func TestDecideRegistersHolds(t *testing.T) {
	reset(t)
	SetSeed(1)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond, Duplicate: 1})
	SetLinkFaults(1, 3, LinkFaults{Duplicate: 1})
	before := Holds()
	if a := Decide(1, 1, 2); a.Delay <= 0 || a.Duplicates != 1 {
		t.Fatalf("Decide on a delayed, always duplicated link = %+v", a)
	}
	if got, holds := Pending(), Holds()-before; got != 2 || holds != 2 {
		t.Fatalf("after a delayed message with one duplicate Pending() = %d and Holds() advanced by %d, want 2 and 2", got, holds)
	}
	if a := Decide(1, 1, 3); a.Delay != 0 {
		t.Fatalf("Decide on an undelayed link = %+v", a)
	}
	if got, holds := Pending(), Holds()-before; got != 2 || holds != 2 {
		t.Fatalf("after an undelayed message Pending() = %d and Holds() advanced by %d, want 2 and 2", got, holds)
	}
	Settle()
	Settle()
	if got := Pending(); got != 0 {
		t.Fatalf("Pending() = %d after both copies settled, want 0", got)
	}
}

// TestHealExcludesDecide runs Decide on a faulted link from several
// goroutines while Heal runs: once Heal returns, no decision made under the
// cleared plan may still be counted, and every delayed copy decided is
// pending until it is settled.
func TestHealExcludesDecide(t *testing.T) {
	reset(t)
	for round := range 50 {
		SetLinkFaults(1, 2, LinkFaults{Loss: 0.3, Delay: time.Millisecond, Duplicate: 0.3})
		var wg sync.WaitGroup
		var copies atomic.Int64
		stop := make(chan struct{})
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					if a := Decide(1, 1, 2); a.Delay > 0 {
						copies.Add(int64(1 + a.Duplicates))
					}
				}
			}()
		}
		time.Sleep(time.Millisecond)
		Heal()
		after := Injected()
		close(stop)
		wg.Wait()
		if after != (Counters{}) || Injected() != (Counters{}) {
			t.Fatalf("round %d: Injected() = %+v when Heal returned and %+v after, want zero", round, after, Injected())
		}
		if got := Pending(); got != copies.Load() {
			t.Fatalf("round %d: Pending() = %d, want the %d delayed copies decided", round, got, copies.Load())
		}
		for Pending() > 0 {
			Settle()
		}
	}
}

// TestSnapshotStreamsCountPerReplica checks that every snapshot stream started
// to a replica is counted for that replica, and that Heal does not reset the
// count, so a caller can take a baseline across a fault.
func TestSnapshotStreamsCountPerReplica(t *testing.T) {
	reset(t)
	before3, before4 := SnapshotStreams(3), SnapshotStreams(4)
	SnapshotStarted(1, 3)
	SnapshotStarted(2, 3)
	Heal()
	if got := SnapshotStreams(3) - before3; got != 2 {
		t.Fatalf("SnapshotStreams(3) advanced by %d after two streams and a Heal, want 2", got)
	}
	if got := SnapshotStreams(4) - before4; got != 0 {
		t.Fatalf("SnapshotStreams(4) advanced by %d with no stream to it, want 0", got)
	}
}
