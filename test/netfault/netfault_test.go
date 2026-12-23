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
	"errors"
	"slices"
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
	// Release the copies an earlier test decided and left on no timer.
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
// Each decision's identity and generation name one send of one run, not a
// fault, so they are checked here and cleared from what is returned.
func planRun(seed int64, f LinkFaults, from, to uint64, n int) []Action {
	Heal()
	SetSeed(seed)
	SetLinkFaults(from, to, f)
	SetLinkFaults(to, from, f)
	out := make([]Action, 0, n)
	for i := 0; i < n; i++ {
		a := Decide(1, from, to)
		if !a.Drop && (a.ID == 0 || a.Gen == 0) {
			panic("netfault: a delivered planned decision carries no identity")
		}
		a.ID, a.Gen = 0, 0
		out = append(out, a)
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
		if first[i] != second[i] {
			t.Fatalf("seed %d: decision %d differs between runs: %+v vs %+v", seed, i, first[i], second[i])
		}
	}

	other := seed + 1
	t.Logf("netfault seed %d (second seed)", other)
	third := planRun(other, f, 1, 2, 300)
	same := true
	for i := range first {
		if first[i] != third[i] {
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
		if before[i] != after[i] {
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
	sent(first, second)
	received(second, first)
	if got := Inversions(1, 2); got != 1 {
		t.Fatalf("Inversions(1, 2) = %d after receiving the second message before the first, want 1", got)
	}
}

// sent registers each action as sent on the link 1->2, as the transport does
// for a message the plan numbered.
func sent(as ...Action) {
	for _, a := range as {
		Sent(1, 2, a.ID, a.Gen, a.Seq)
	}
}

// received reports each action's message as taken by the receiver of the
// link 1->2, under the identity the sender gave it.
func received(as ...Action) {
	for _, a := range as {
		Received(1, 2, a.ID, a.Gen)
	}
}

// decideN decides n messages on the link 1->2.
func decideN(n int) []Action {
	as := make([]Action, n)
	for i := range as {
		as[i] = Decide(1, 1, 2)
	}
	return as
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

// TestCutChangesWaitForOutstandingDecisions holds a decision open, as a send
// that saw a blocked edge and has not yet counted its drop would, and checks
// that lifting the cut (HealLink, Rejoin) and installing the next one wait for
// it: an earlier cut's drop cannot land after the next cut's baseline.
func TestCutChangesWaitForOutstandingDecisions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cut, lift func()
	}{
		{"HealLink", func() { BlockLink(1, 2) }, func() { HealLink(1, 2) }},
		{"Rejoin", func() { Isolate(2) }, func() { Rejoin(2) }},
		{"BlockLink", func() {}, func() { BlockLink(1, 2) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset(t)
			tc.cut()
			decideMu.RLock() // a decision under the current cut, still open
			done := make(chan struct{})
			go func() {
				tc.lift()
				close(done)
			}()
			select {
			case <-done:
				decideMu.RUnlock()
				t.Fatalf("%s returned while a decision made under the earlier state was outstanding", tc.name)
			case <-time.After(50 * time.Millisecond):
			}
			decideMu.RUnlock()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatalf("%s never returned once the outstanding decision completed", tc.name)
			}
		})
	}
}

// TestReceptionBindsToDecidingPlan checks that a message is judged only by the
// plan that numbered it: messages decided before a SetSeed, registered after
// it and received behind the new run's first message count no inversion, and
// neither does a message decided under a plan that was then cleared and
// reinstalled, received behind the new plan's message.
func TestReceptionBindsToDecidingPlan(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	old := decideN(3)
	SetSeed(9)
	fresh := Decide(1, 1, 2) // position 1 of the new run
	sent(fresh)
	received(fresh)
	sent(old[2], old[0], old[1])
	received(old[2], old[0], old[1])
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d after messages decided before a reseed were registered and received, want 0", got)
	}
	stale := Decide(1, 1, 2)
	SetLinkFaults(1, 2, LinkFaults{})
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	sent(stale)
	next := decideN(3)[2] // sent after stale's position in its own run
	sent(next)
	received(next, stale)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d after a message of a cleared plan was received behind the new plan's, want 0", got)
	}
}

// TestReceivedCountsFirstDeliveryOfDistinctMessages pins the receiver-side
// reorder count: only the first reception of a message counts, so a late
// duplicate of an earlier message is not an inversion; a reception the
// injector cannot match to a sent message is ignored; and messages registered
// out of order, as concurrent senders on one link may, are judged by their
// send positions.
func TestReceivedCountsFirstDeliveryOfDistinctMessages(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	as := decideN(5)
	sent(as[0], as[1], as[2])
	received(as[0], as[1], as[0]) // a duplicate of the first, received after the second
	Received(1, 2, as[4].ID+100, as[0].Gen)
	received(as[2])
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d for distinct messages first received in send order, want 0", got)
	}
	sent(as[4], as[3])
	received(as[3], as[4], as[4])
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d for messages registered out of order but received in send order, want 0", got)
	}
	Sent(1, 2, 0, 0, 0) // a message without an identity is not tracked
	Received(1, 2, 0, 0)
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
	as := decideN(3)
	sent(as...)
	received(as[0], as[0], as[1], as[2])
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d for A1, dup A1, B2, A3 received in send order, want 0", got)
	}
}

// TestEveryDecisionHasItsOwnIdentity checks that two messages on one link,
// whatever their content, are told apart: each delivered decision carries a
// distinct non-zero identity and the generation of the plan that decided it.
func TestEveryDecisionHasItsOwnIdentity(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	a, b := Decide(1, 1, 2), Decide(1, 1, 2)
	if a.ID == 0 || b.ID == 0 || a.ID == b.ID {
		t.Fatalf("Decide gave identities %d and %d, want two distinct non-zero ones", a.ID, b.ID)
	}
	if a.Gen == 0 || a.Gen != b.Gen {
		t.Fatalf("Decide gave generations %d and %d under one plan, want one non-zero generation", a.Gen, b.Gen)
	}
	if pre := Decide(1, 2, 1); pre.ID != 0 || pre.Gen != 0 {
		t.Fatalf("Decide on a link without a plan gave identity %d generation %d, want 0 and 0", pre.ID, pre.Gen)
	}
}

// TestEqualContentInOrderCountsNoInversion receives two messages of equal
// content in their send order: identity, not content, names a message, so the
// second is not taken for a duplicate of the first and nothing is reordered.
func TestEqualContentInOrderCountsNoInversion(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	as := decideN(3)
	sent(as...)
	received(as...)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d for equal-content messages received in send order, want 0", got)
	}
}

// TestEqualContentSwapCountsOne receives two messages of equal content in the
// reverse of their send order: the swap is one inversion, even though the
// content cannot tell the two apart.
func TestEqualContentSwapCountsOne(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	as := decideN(2)
	sent(as...)
	received(as[1], as[0])
	if got := Inversions(1, 2); got != 1 {
		t.Fatalf("Inversions(1, 2) = %d for one swap of equal-content messages, want 1", got)
	}
}

// TestStaleGenerationReceptionIsIgnored sends a message under a plan, clears
// and reinstalls the plan, and receives the old message after the new ones:
// a reception from a cleared plan's generation is not judged, even though its
// send position is below the new plan's.
func TestStaleGenerationReceptionIsIgnored(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	old := Decide(1, 1, 2)
	sent(old)
	SetLinkFaults(1, 2, LinkFaults{})
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	as := decideN(2)
	if as[0].Gen == old.Gen {
		t.Fatalf("reinstalling the plan kept generation %d, want a new one", old.Gen)
	}
	sent(as...)
	received(as[0], as[1], old)
	if got := Inversions(1, 2); got != 0 {
		t.Fatalf("Inversions(1, 2) = %d after a reception from a cleared plan, want 0", got)
	}
}

// TestPrePlanSendIsNotTakenForALaterSend sends a message before a plan is
// installed and one of the same content after, and receives the pre-plan
// message first: it must not count as the later send's first delivery, so a
// real swap of the planned messages is still seen.
func TestPrePlanSendIsNotTakenForALaterSend(t *testing.T) {
	reset(t)
	pre := Decide(1, 1, 2)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond})
	as := decideN(2)
	sent(as...)
	received(pre, as[1], as[0])
	if got := Inversions(1, 2); got != 1 {
		t.Fatalf("Inversions(1, 2) = %d for a pre-plan reception then a swap, want 1", got)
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
	Release()
	Release()
	if got := Pending(); got != 0 {
		t.Fatalf("Pending() = %d after both held copies settled, want 0", got)
	}
	if got := Holds() - before; got != 2 {
		t.Fatalf("Holds() advanced by %d, want 2", got)
	}
}

// TestDecideRegistersHolds checks that Decide registers every copy of a
// planned send it asks for, delayed or not, before it returns, so no decided
// copy is outside Pending even before the transport has queued it or put it
// on a timer; an undelayed copy can wait in a send queue as long as a delayed
// one. A send on a link without a plan is not held.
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
	if a := Decide(1, 1, 3); a.Delay != 0 || a.Duplicates != 1 {
		t.Fatalf("Decide on an undelayed, always duplicated link = %+v", a)
	}
	if got, holds := Pending(), Holds()-before; got != 4 || holds != 4 {
		t.Fatalf("after an undelayed message with one duplicate Pending() = %d and Holds() advanced by %d, want 4 and 4", got, holds)
	}
	if a := Decide(1, 1, 4); a != (Action{}) {
		t.Fatalf("Decide on a link without a plan = %+v, want the zero action", a)
	}
	if got, holds := Pending(), Holds()-before; got != 4 || holds != 4 {
		t.Fatalf("after a send outside any plan Pending() = %d and Holds() advanced by %d, want 4 and 4", got, holds)
	}
	for range 4 {
		Release()
	}
	if got := Pending(); got != 0 {
		t.Fatalf("Pending() = %d after every copy was released, want 0", got)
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
			Release()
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

// TestSnapshotRecoveryNeedsAStreamOpenedAfterTheMark takes a stream mark, as a
// case does at a rejoin, and reports deliveries: a snapshot delivered from a
// stream opened before the mark (one that sat queued across the fault) does
// not satisfy the check, and neither does a stream opened after it that never
// delivered; a delivery from a stream opened after the mark does.
func TestSnapshotRecoveryNeedsAStreamOpenedAfterTheMark(t *testing.T) {
	reset(t)
	old, _ := SnapshotStarted(1, 3)
	mark := SnapshotMark()
	if old == 0 || mark < old {
		t.Fatalf("SnapshotStarted gave stream %d and SnapshotMark %d, want a non-zero stream at or below the mark", old, mark)
	}
	SnapshotDelivered(1, 3, old)
	if SnapshotDeliveredAfter(3, mark) {
		t.Fatal("a delivery from a stream opened before the mark satisfied the check")
	}
	attempt, _ := SnapshotStarted(2, 3)
	if attempt <= mark {
		t.Fatalf("a stream started after the mark got identity %d, want above the mark %d", attempt, mark)
	}
	if SnapshotDeliveredAfter(3, mark) {
		t.Fatal("a stream opened after the mark satisfied the check without delivering")
	}
	other, _ := SnapshotStarted(1, 4)
	SnapshotDelivered(1, 4, other)
	if SnapshotDeliveredAfter(3, mark) {
		t.Fatal("a delivery to another replica satisfied the check for replica 3")
	}
	SnapshotDelivered(2, 3, attempt)
	if !SnapshotDeliveredAfter(3, mark) {
		t.Fatal("a delivery from a stream opened after the mark did not satisfy the check")
	}
}

// TestSnapshotStartRefusedOnACutLink checks that a stream whose link is cut
// does not start: it takes no identity and is not counted, so a mark taken once
// the cut is in place excludes it. A stream on a link the cut spares starts.
func TestSnapshotStartRefusedOnACutLink(t *testing.T) {
	reset(t)
	Isolate(3)
	mark, before := SnapshotMark(), SnapshotStreams(3)
	if id, ok := SnapshotStarted(1, 3); ok || id != 0 {
		t.Fatalf("SnapshotStarted(1, 3) with 3 isolated = (%d, %v), want (0, false)", id, ok)
	}
	if SnapshotMark() != mark || SnapshotStreams(3) != before {
		t.Fatal("a refused stream took an identity or was counted")
	}
	if id, ok := SnapshotStarted(1, 2); !ok || id <= mark {
		t.Fatalf("SnapshotStarted(1, 2) on a spared link = (%d, %v), want an identity above %d", id, ok, mark)
	}
}

// TestSnapshotLeaksSplitsFinishedFromInProgress checks the record a cut
// window is judged by: a stream whose final chunk was written before the cut
// and that is received during it is no leak; a stream whose final chunk the
// cut refused, and one whose final write failed, never finished, so their
// receptions during the cut are leaks. A reception during the cut counts
// even when its handler returns, and its delivery is reported, after the
// rejoin. Receptions before the cut or after the rejoin, deliveries without a
// reception, and unnamed streams are never judged.
func TestSnapshotLeaksSplitsFinishedFromInProgress(t *testing.T) {
	reset(t)
	written := func() error { return nil }
	finalWrite := func(stream uint64, write func() error) (bool, error) {
		return SnapshotChunkWrite(1, 3, stream, true, write)
	}
	early, _ := SnapshotStarted(1, 3)
	if ok, err := finalWrite(early, written); !ok || err != nil {
		t.Fatalf("the final chunk on an uncut link = (%v, %v), want written", ok, err)
	}
	SnapshotReceived(1, 3, early) // before the cut: never judged
	done, _ := SnapshotStarted(1, 3)
	failed, _ := SnapshotStarted(1, 3)
	open, _ := SnapshotStarted(1, 3)
	if ok, err := finalWrite(done, written); !ok || err != nil {
		t.Fatalf("the final chunk on an uncut link = (%v, %v), want written", ok, err)
	}
	broken := errors.New("write failed")
	if ok, err := finalWrite(failed, func() error { return broken }); !ok || !errors.Is(err, broken) {
		t.Fatalf("a failing final write = (%v, %v), want cleared with its error", ok, err)
	}
	SnapshotReceived(1, 3, 0)  // an unnamed stream: ignored
	SnapshotDelivered(1, 3, 0) // ignored
	cut := IsolateMark(3)
	ran := false
	if ok, err := finalWrite(open, func() error { ran = true; return nil }); ok || err != nil || ran {
		t.Fatalf("the final chunk to an isolated replica = (%v, %v), write run %v; want refused unwritten", ok, err, ran)
	}
	SnapshotReceived(1, 3, done)
	SnapshotReceived(1, 3, failed)
	SnapshotReceived(1, 3, open)
	SnapshotDelivered(1, 3, early) // a delivery is not a reception: never judged
	rejoin := RejoinMark(3)
	if rejoin <= cut {
		t.Fatalf("RejoinMark = %d, not above the cut's %d", rejoin, cut)
	}
	SnapshotDelivered(1, 3, open) // its handler returned after the rejoin
	after, _ := SnapshotStarted(1, 3)
	SnapshotReceived(1, 3, after) // past the window: never judged
	if in := SnapshotReceptions(3, cut, rejoin); !slices.Equal(in, []uint64{done, failed, open}) {
		t.Fatalf("SnapshotReceptions = %v, want the three streams received during the cut", in)
	}
	want := []uint64{failed, open}
	if leaks := SnapshotLeaks(3, cut, rejoin); !slices.Equal(leaks, want) {
		t.Fatalf("SnapshotLeaks = %v, want %v: the stream finished before the cut is no leak; the one whose final write failed, and the one the cut refused, are", leaks, want)
	}
	SnapshotFinished(open) // a stream is recorded finished once
	if leaks := SnapshotLeaks(3, cut, rejoin); !slices.Equal(leaks, want) {
		t.Fatalf("SnapshotLeaks = %v after a late finish, want %v", leaks, want)
	}
}

// TestSnapshotFinalWriteOrderedAgainstCut holds the write of a stream's final
// chunk open and checks that a cut cannot go in until the write has returned
// and the stream is recorded finished: no cut falls between a completed final
// write and its finish, so the stream, received during the cut, is no leak.
// The write of a chunk before the final one holds no cut back.
func TestSnapshotFinalWriteOrderedAgainstCut(t *testing.T) {
	reset(t)
	stream, _ := SnapshotStarted(1, 3)
	for _, final := range []bool{false, true} {
		writing := make(chan struct{})
		release := make(chan struct{})
		wrote := make(chan bool, 1)
		go func() {
			ok, _ := SnapshotChunkWrite(1, 3, stream, final, func() error {
				close(writing)
				<-release
				return nil
			})
			wrote <- ok
		}()
		<-writing
		marked := make(chan uint64, 1)
		go func() { marked <- IsolateMark(3) }()
		var cut uint64
		select {
		case <-marked:
			if final {
				close(release)
				t.Fatal("a cut went in while the final chunk was being written")
			}
		case <-time.After(100 * time.Millisecond):
			if !final {
				close(release)
				t.Fatal("a cut waited on the write of a chunk before the final one")
			}
		}
		close(release)
		if ok := <-wrote; !ok {
			t.Fatalf("final=%v: a chunk that cleared the check reported refused", final)
		}
		if final {
			cut = <-marked
			SnapshotReceived(1, 3, stream)
			rejoin := RejoinMark(3)
			if leaks := SnapshotLeaks(3, cut, rejoin); len(leaks) != 0 {
				t.Fatalf("SnapshotLeaks = %v for a stream whose final write completed before the cut", leaks)
			}
			if in := SnapshotReceptions(3, cut, rejoin); !slices.Equal(in, []uint64{stream}) {
				t.Fatalf("SnapshotReceptions = %v, want the stream received during the cut", in)
			}
		}
		Rejoin(3)
	}
}

// TestSnapshotFinalWriteDoesNotHoldUpDecide stalls the final write of a
// snapshot stream, puts a cut change in line behind it, and checks that
// ordinary messages are still decided on every link while the cut waits: the
// final write is ordered against cut changes without blocking Decide. The cut
// still goes in only after the stream's finish.
func TestSnapshotFinalWriteDoesNotHoldUpDecide(t *testing.T) {
	reset(t)
	stream, _ := SnapshotStarted(1, 3)
	writing := make(chan struct{})
	release := make(chan struct{})
	wrote := make(chan bool, 1)
	go func() {
		ok, _ := SnapshotChunkWrite(1, 3, stream, true, func() error {
			close(writing)
			<-release
			return nil
		})
		wrote <- ok
	}()
	<-writing
	marked := make(chan uint64, 1)
	go func() { marked <- IsolateMark(3) }()
	select {
	case <-marked:
		close(release)
		t.Fatal("a cut went in while the final chunk was being written")
	case <-time.After(100 * time.Millisecond):
	}
	// The cut is waiting on the final write. Messages on a link the cut
	// does not touch, and on the link the snapshot uses, are still decided.
	for _, l := range []link{{from: 1, to: 2}, {from: 2, to: 1}, {from: 1, to: 3}} {
		decided := make(chan Action, 1)
		go func() { decided <- Decide(1, l.from, l.to) }()
		select {
		case a := <-decided:
			if a.Drop {
				close(release)
				t.Fatalf("Decide(%d->%d) dropped a message before the cut went in", l.from, l.to)
			}
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatalf("Decide(%d->%d) blocked behind a cut waiting on a final snapshot write", l.from, l.to)
		}
	}
	close(release)
	if ok := <-wrote; !ok {
		t.Fatal("the final chunk that cleared the check reported refused")
	}
	cut := <-marked
	streamsMu.Lock()
	fin, ok := finished[stream]
	streamsMu.Unlock()
	if !ok || fin >= cut {
		t.Fatalf("finish numbered %d (recorded %v), want before the cut's mark %d", fin, ok, cut)
	}
	if a := Decide(1, 1, 3); !a.Drop {
		t.Fatal("Decide(1->3) after the cut went in did not drop")
	}
}

// TestSnapshotReceptionOrderedAgainstRejoin checks that a reception report
// and a partition change are one order: a rejoin cannot be published while a
// reception is being numbered, so every reception falls on one side of the
// rejoin's mark and a leak check bounded by it covers the whole window up to
// the rejoin.
func TestSnapshotReceptionOrderedAgainstRejoin(t *testing.T) {
	reset(t)
	cut := IsolateMark(3)
	// Stand in for a reception being numbered: SnapshotReceived holds
	// snapMu shared while it does.
	snapMu.RLock()
	marked := make(chan uint64, 1)
	go func() { marked <- RejoinMark(3) }()
	select {
	case <-marked:
		snapMu.RUnlock()
		t.Fatal("the rejoin was published while a reception was being numbered")
	case <-time.After(100 * time.Millisecond):
	}
	seq := snapSeq.Add(1)
	snapMu.RUnlock()
	rejoin := <-marked
	if seq <= cut || seq >= rejoin {
		t.Fatalf("a reception numbered %d during the cut fell outside (%d, %d)", seq, cut, rejoin)
	}
}

// TestCutWaitsForAStartingSnapshotStream holds a stream start mid-step and
// checks that a cut cannot be published until it finishes: the start's check
// and its identity are one step against cut changes, so a mark taken after the
// cut returns covers every stream that started without seeing it.
func TestCutWaitsForAStartingSnapshotStream(t *testing.T) {
	reset(t)
	// Stand in for a cut being published: every cut change holds snapMu
	// exclusively while it does.
	snapMu.Lock()
	type result struct {
		id uint64
		ok bool
	}
	done := make(chan result, 1)
	go func() {
		id, ok := SnapshotStarted(1, 3)
		done <- result{id, ok}
	}()
	select {
	case r := <-done:
		snapMu.Unlock()
		t.Fatalf("SnapshotStarted returned %+v while a cut was being published", r)
	case <-time.After(50 * time.Millisecond):
	}
	// The cut lands before the start can proceed, so the start must see it.
	cur.Store(&state{
		blocked:  make(map[link]struct{}),
		isolated: map[uint64]struct{}{3: {}},
		links:    make(map[link]*linkPlan),
	})
	snapMu.Unlock()
	select {
	case r := <-done:
		if r.ok || r.id != 0 {
			t.Fatalf("SnapshotStarted after the cut landed = %+v, want refused", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SnapshotStarted did not return after the cut was published")
	}
}

// TestPendingCountsHeldCopiesUntilReleased checks that a delayed copy stays
// pending until the transport releases it, whatever became of its timer: the
// count covers a copy until it is written or discarded.
func TestPendingCountsHeldCopiesUntilReleased(t *testing.T) {
	reset(t)
	SetLinkFaults(1, 2, LinkFaults{Delay: time.Millisecond, Duplicate: 1})
	a := Decide(1, 1, 2)
	if a.Delay == 0 || a.Duplicates != 1 {
		t.Fatalf("Decide = %+v, want a delayed message with one duplicate", a)
	}
	if got := Pending(); got != 2 {
		t.Fatalf("Pending() = %d after two held copies, want 2", got)
	}
	Release()
	if got := Pending(); got != 1 {
		t.Fatalf("Pending() = %d after one copy was released, want 1", got)
	}
	Release()
	if got := Pending(); got != 0 {
		t.Fatalf("Pending() = %d after both copies were released, want 0", got)
	}
}

// TestInversionJudgedAfterReplacementIsCarried judges an inversion on a
// link's observer after a newer plan's observer copied its count but before
// that plan was published: the count read through the newer observer must
// include it, and one more replacement must carry it again.
func TestInversionJudgedAfterReplacementIsCarried(t *testing.T) {
	old := newDeliveryOrder(1, nil)
	old.sent(10, 1, 1)
	old.sent(11, 1, 2)
	old.received(11, 1)
	replaced := newDeliveryOrder(2, old)
	old.received(10, 1)
	replaced.mu.Lock()
	got := replaced.inversions
	replaced.mu.Unlock()
	if got != 1 {
		t.Fatalf("inversions after replacement = %d, want the 1 judged on the replaced observer", got)
	}
	newest := newDeliveryOrder(3, replaced)
	newest.mu.Lock()
	got = newest.inversions
	newest.mu.Unlock()
	if got != 1 {
		t.Fatalf("inversions after a second replacement = %d, want 1", got)
	}
}
