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

package proposer

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// These tests pin the ONE loop every exported form is built on. They script
// the attempt rather than standing up a cluster, so they run untagged under
// go test ./... and guard the loop in the unit suite; the netfault fixture in
// test/integration/host proves the same rule against a real deposed leader.

// host is a resolvable target the scripted attempts never dereference.
var host = &quicraft.Host{}

// preflightNotLeader is the refusal handleFollowerReadIndex and the propose
// path produce when the addressed replica does not know the leader.
func preflightNotLeader() error {
	return &quicraft.NotLeaderError{ShardID: 1}
}

// postDeliveryNotLeader is what a pending request sees when the leader it was
// delivered to loses the shard.
func postDeliveryNotLeader() error {
	return &quicraft.MaybeAppliedError{Err: &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2}}
}

// possiblyAppliedTransfer is what the host returns for a committed command whose
// state machine failed with ErrTransferInProgress, for example because its
// Update asked another shard. The leader did not refuse this command.
func possiblyAppliedTransfer() error {
	return &quicraft.MaybeAppliedError{
		Err: &quicraft.ApplyError{ShardID: 1, ReplicaID: 1, Err: quicraft.ErrTransferInProgress},
	}
}

// possiblyAppliedTransferNotLeader is the same error when it holds a not-leader
// rejection as well, which alone in that form is retried. A loop that looks for
// the rejection first submits the command again.
func possiblyAppliedTransferNotLeader() error {
	return &quicraft.MaybeAppliedError{
		Err: errors.Join(quicraft.ErrTransferInProgress, quicraft.ErrNotLeader),
	}
}

// possiblyAppliedTransfers are the possibly applied errors that Try and ToLeader
// must not retry.
var possiblyAppliedTransfers = []struct {
	name string
	err  func() error
}{
	{"transfer", possiblyAppliedTransfer},
	{"transfer and not leader", possiblyAppliedTransferNotLeader},
}

// countingResolver returns host every time and counts how often it is asked.
func countingResolver(calls *int) Resolver {
	return func(uint64) *quicraft.Host {
		*calls++
		return host
	}
}

// scripted returns each error in turn, then succeeds with value.
func scripted(attempts *int, value string, errs ...error) func(*quicraft.Host, time.Duration) (string, error) {
	return func(*quicraft.Host, time.Duration) (string, error) {
		i := *attempts
		*attempts++
		if i < len(errs) {
			return "", errs[i]
		}
		return value, nil
	}
}

// TestDrive_ReResolvesBeforeEveryAttempt is the mutation guard for the class
// this package exists to end. Hoisting the resolve out of the loop makes the
// second attempt go to the first attempt's replica; this test sees that as a
// resolver asked once for two attempts. The post-delivery row is the form a
// pending read or proposal sees when the leader loses the shard underneath it,
// wrapped in MaybeAppliedError, and must still be retried.
func TestDrive_ReResolvesBeforeEveryAttempt(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"pre-flight", preflightNotLeader()},
		{"post-delivery", postDeliveryNotLeader()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var resolves, attempts int
			got, err := drive(countingResolver(&resolves), 1, time.Second, IsNotLeaderRejection,
				scripted(&attempts, "ok", tc.err))
			if err != nil {
				t.Fatalf("drive returned %v, want success after one not-leader rejection", err)
			}
			if got != "ok" {
				t.Fatalf("drive returned %q, want %q", got, "ok")
			}
			if attempts != 2 {
				t.Fatalf("attempts = %d, want 2 (one refusal, one success)", attempts)
			}
			if resolves != attempts {
				t.Fatalf("resolver asked %d time(s) for %d attempt(s): the leader must be "+
					"resolved before EVERY attempt, not once before the loop", resolves, attempts)
			}
		})
	}
}

// TestDrive_RetriesOnlyTheNotLeaderRejection: every other error is a real
// result from the replica that genuinely leads, and re-resolving cannot change
// it, so it reaches the caller on its first occurrence.
func TestDrive_RetriesOnlyTheNotLeaderRejection(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"timeout", quicraft.ErrTimeout},
		{"read index not ready", quicraft.ErrReadIndexNotReady},
		{"system busy", quicraft.ErrSystemBusy},
		{"rejected", quicraft.ErrRejected},
		{"barrier sealed", quicraft.ErrBarrierSealed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var resolves, attempts int
			_, err := drive(countingResolver(&resolves), 1, time.Second, IsNotLeaderRejection,
				scripted(&attempts, "never", tc.err, tc.err))
			if !errors.Is(err, tc.err) {
				t.Fatalf("drive returned %v, want %v unchanged", err, tc.err)
			}
			if attempts != 1 {
				t.Fatalf("attempts = %d, want 1: %v is not the not-leader rejection "+
					"and must not be retried", attempts, tc.err)
			}
		})
	}
}

// TestDrive_NoLeaderExhaustsBudgetWithoutAnAttempt: a resolver that never
// names a leader is itself a not-leader condition, reported as ErrNotLeader
// once the budget is spent and without ever calling attempt.
func TestDrive_NoLeaderExhaustsBudgetWithoutAnAttempt(t *testing.T) {
	var attempts int
	none := func(uint64) *quicraft.Host { return nil }
	start := time.Now()
	_, err := drive(none, 1, 100*time.Millisecond, IsNotLeaderRejection,
		scripted(&attempts, "never"))
	if !errors.Is(err, quicraft.ErrNotLeader) {
		t.Fatalf("drive returned %v, want ErrNotLeader", err)
	}
	if attempts != 0 {
		t.Fatalf("attempts = %d, want 0: there was never a host to attempt against", attempts)
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("drive gave up after %v, before the %v budget", elapsed, 100*time.Millisecond)
	}
}

// TestDrive_BudgetBelowMinAttemptIsNotStarted: an attempt that would time out
// on arrival would overwrite the real cause with ErrTimeout, so the loop
// reports the last not-leader instead of starting it.
func TestDrive_BudgetBelowMinAttemptIsNotStarted(t *testing.T) {
	var resolves, attempts int
	_, err := drive(countingResolver(&resolves), 1, minAttempt/2, IsNotLeaderRejection,
		scripted(&attempts, "never"))
	if !errors.Is(err, quicraft.ErrNotLeader) {
		t.Fatalf("drive returned %v, want ErrNotLeader", err)
	}
	if attempts != 0 {
		t.Fatalf("attempts = %d, want 0 with a budget under minAttempt", attempts)
	}
}

// TestIsNotLeaderRejection pins the predicate's edges: both not-leader forms
// in, everything else out.
func TestIsNotLeaderRejection(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"sentinel", quicraft.ErrNotLeader, true},
		{"pre-flight", preflightNotLeader(), true},
		{"post-delivery", postDeliveryNotLeader(), true},
		{"closed", quicraft.ErrClosed, false},
		// A sealed node refuses until an operator unseals it. Leadership has
		// not moved, so re-resolving and retrying would only spin.
		{"barrier sealed", quicraft.ErrBarrierSealed, false},
		{"barrier sealed, wrapped", fmt.Errorf("propose: %w", quicraft.ErrBarrierSealed), false},
	} {
		if got := IsNotLeaderRejection(tc.err); got != tc.want {
			t.Errorf("IsNotLeaderRejection(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestDrive_PinnedReadPolicyRetriesWhatOnlyWaitingFixes is the policy
// TryReadWith exists to serve.
//
// A pinned caller's remedy is "wait, and ask the SAME replica again", so its
// retryable is quicraft.Temporary rather than IsNotLeaderRejection. The
// difference is load-bearing for syncReadExact: right after an election the new
// leader rejects ReadIndex with ErrReadIndexNotReady until it commits its
// term's no-op, and that error is Temporary but is NOT a not-leader rejection.
// A TryReadWith wired to IsNotLeaderRejection instead of the caller's predicate
// would fail on the first such refusal; that IsNotLeaderRejection does not
// retry it is TestDrive_RetriesOnlyTheNotLeaderRejection/read_index_not_ready.
func TestDrive_PinnedReadPolicyRetriesWhatOnlyWaitingFixes(t *testing.T) {
	notReady := quicraft.ErrReadIndexNotReady
	if !quicraft.Temporary(notReady) {
		t.Fatal("ErrReadIndexNotReady is not Temporary, so the pinned policy " +
			"would not retry it and syncReadExact's wait is unfounded")
	}

	var attempts int
	got, err := drive(Pinned(host), 1, time.Second, quicraft.Temporary,
		scripted(&attempts, "value", notReady, notReady))
	if err != nil {
		t.Fatalf("pinned read with quicraft.Temporary: %v", err)
	}
	if got != "value" || attempts != 3 {
		t.Fatalf("got %q after %d attempt(s), want \"value\" after 3", got, attempts)
	}
}

// TestDriveRead_RetriesANewLeadersReadIndexNotReady is the regression guard for
// go-quicraft#275. The resolver names a leader the instant it wins, and until
// that leader commits an entry of its term it refuses ReadIndex with
// ErrReadIndexNotReady (Raft PhD 6.4). TryRead and TryReadIndex used to return
// that refusal as final and failed an ordinary election as a read.
//
// Mutation: give driveRead IsNotLeaderRejection instead of readRefusal and this
// test fails on the first attempt.
func TestDriveRead_RetriesANewLeadersReadIndexNotReady(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"sentinel", quicraft.ErrReadIndexNotReady},
		{"wrapped", fmt.Errorf("read index: %w", quicraft.ErrReadIndexNotReady)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var resolves, attempts int
			got, err := driveRead(countingResolver(&resolves), 1, time.Second,
				scripted(&attempts, "value", tc.err, tc.err))
			if err != nil {
				t.Fatalf("driveRead returned %v, want success once the new leader "+
					"has committed in its term", err)
			}
			if got != "value" || attempts != 3 {
				t.Fatalf("got %q after %d attempt(s), want \"value\" after 3", got, attempts)
			}
			if resolves != attempts {
				t.Fatalf("resolver asked %d time(s) for %d attempt(s): a refused read "+
					"must re-resolve, in case the refusing leader was superseded",
					resolves, attempts)
			}
		})
	}
}

// TestDriveRead_ANeverReadyLeaderReportsItsCause: a leader that never commits
// in its term is a real fault. The loop spends its budget and returns
// ErrReadIndexNotReady itself, not a timeout that hides the cause.
func TestDriveRead_ANeverReadyLeaderReportsItsCause(t *testing.T) {
	var attempts int
	never := func(*quicraft.Host, time.Duration) (string, error) {
		attempts++
		return "", quicraft.ErrReadIndexNotReady
	}
	_, err := driveRead(Pinned(host), 1, 2*minAttempt, never)
	if !errors.Is(err, quicraft.ErrReadIndexNotReady) {
		t.Fatalf("driveRead returned %v, want ErrReadIndexNotReady", err)
	}
	if attempts < 2 {
		t.Fatalf("attempts = %d, want the refusal retried at least once", attempts)
	}
}

// TestDriveRead_RetriesNothingElse: driveRead retries on readRefusal and
// nothing more. Which errors are refusals is TestReadRefusal's to pin; this
// test pins the wiring — an error the predicate rejects reaches the caller
// unchanged on its first occurrence, because it came from a leader that has
// already committed in its term and neither the wait nor the re-resolve
// changes it.
func TestDriveRead_RetriesNothingElse(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"timeout", quicraft.ErrTimeout},
		// A sealed node refuses until an operator unseals it; re-resolving
		// and retrying would only spin.
		{"barrier sealed", quicraft.ErrBarrierSealed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var resolves, attempts int
			_, err := driveRead(countingResolver(&resolves), 1, time.Second,
				scripted(&attempts, "never", tc.err, tc.err))
			if !errors.Is(err, tc.err) {
				t.Fatalf("driveRead returned %v, want %v unchanged", err, tc.err)
			}
			if attempts != 1 {
				t.Fatalf("attempts = %d, want 1: a non-refusal must not be retried", attempts)
			}
		})
	}
}

// TestReadRefusal is the home of the read predicate's edges: the not-leader
// rejection in every form, bare or wrapped, ErrReadIndexNotReady and
// ErrTransferInProgress in; everything else — including the errors a reader might mistake for a
// transient refusal — out.
func TestReadRefusal(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"not leader", quicraft.ErrNotLeader, true},
		{"pre-flight", preflightNotLeader(), true},
		{"post-delivery", postDeliveryNotLeader(), true},
		{"wrapped sentinel", fmt.Errorf("read: %w", quicraft.ErrNotLeader), true},
		{"wrapped pre-flight", fmt.Errorf("read: %w", preflightNotLeader()), true},
		{"wrapped post-delivery", fmt.Errorf("read: %w", postDeliveryNotLeader()), true},
		{"read index not ready", quicraft.ErrReadIndexNotReady, true},
		{"wrapped read index not ready", fmt.Errorf("read: %w", quicraft.ErrReadIndexNotReady), true},
		{"transfer in progress", quicraft.ErrTransferInProgress, true},
		{"wrapped transfer in progress", fmt.Errorf("read: %w", quicraft.ErrTransferInProgress), true},
		{"busy", quicraft.ErrBusy, false},
		// The Host surfaces the raft layer's ErrReadIndexOverloaded as
		// ErrSystemBusy, so this row is the overloaded read index too.
		{"system busy / read index overloaded", quicraft.ErrSystemBusy, false},
		{"closed", quicraft.ErrClosed, false},
		{"shard not ready", quicraft.ErrShardNotReady, false},
		{"leadership changed", quicraft.ErrLeadershipChanged, false},
		{"no leader", quicraft.ErrNoLeader, false},
		{"dropped", quicraft.ErrDropped, false},
		{"aborted", quicraft.ErrAborted, false},
		{"barrier sealed", quicraft.ErrBarrierSealed, false},
		{"barrier sealed, wrapped", fmt.Errorf("read index: %w", quicraft.ErrBarrierSealed), false},
	} {
		if got := readRefusal(tc.err); got != tc.want {
			t.Errorf("readRefusal(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestProposalRefusal is the home of the edges of the rule of Try: the
// not-leader rejection and ErrTransferInProgress in, everything else out. An
// ErrTransferInProgress inside an error that reports a possibly applied command
// is out, also when the error holds a not-leader rejection as well, while a
// not-leader rejection alone in that form (post-delivery) is in.
// ErrReadIndexNotReady is out because no proposal is refused with it.
func TestProposalRefusal(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"not leader", quicraft.ErrNotLeader, true},
		{"pre-flight", preflightNotLeader(), true},
		{"post-delivery", postDeliveryNotLeader(), true},
		{"transfer in progress", quicraft.ErrTransferInProgress, true},
		{"wrapped transfer in progress", fmt.Errorf("propose: %w", quicraft.ErrTransferInProgress), true},
		{"transfer in progress, possibly applied", possiblyAppliedTransfer(), false},
		{"wrapped transfer in progress, possibly applied", fmt.Errorf("propose: %w", possiblyAppliedTransfer()), false},
		{"transfer in progress and not leader", errors.Join(quicraft.ErrTransferInProgress, quicraft.ErrNotLeader), true},
		{"transfer in progress and not leader, possibly applied", possiblyAppliedTransferNotLeader(), false},
		{"transfer in progress, possibly applied, and not leader", errors.Join(possiblyAppliedTransfer(), preflightNotLeader()), false},
		{"read index not ready", quicraft.ErrReadIndexNotReady, false},
		{"timeout", quicraft.ErrTimeout, false},
		{"system busy", quicraft.ErrSystemBusy, false},
		{"rejected", quicraft.ErrRejected, false},
		{"dropped", quicraft.ErrDropped, false},
		{"closed", quicraft.ErrClosed, false},
		{"barrier sealed", quicraft.ErrBarrierSealed, false},
	} {
		if got := proposalRefusal(tc.err); got != tc.want {
			t.Errorf("proposalRefusal(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// transferLoops are the two re-resolving loops, which share the rule for a
// leadership transfer.
var transferLoops = []struct {
	name string
	run  func(Resolver, uint64, time.Duration, func(*quicraft.Host, time.Duration) (string, error)) (string, error)
}{
	{"read", driveRead[string]},
	{"proposal", driveProposal[string]},
}

// TestTransferRefusal_ResolvesTheLeaderAgain: an old leader can report itself
// as leader for a moment after the transfer is complete on the new one, and it
// refuses with ErrTransferInProgress. The loop must ask for the leader again,
// and the attempt that succeeds must go to the new leader.
func TestTransferRefusal_ResolvesTheLeaderAgain(t *testing.T) {
	for _, loop := range transferLoops {
		t.Run(loop.name, func(t *testing.T) {
			oldLeader, newLeader := &quicraft.Host{}, &quicraft.Host{}
			var resolves int
			resolve := func(uint64) *quicraft.Host {
				resolves++
				if resolves <= 2 {
					return oldLeader
				}
				return newLeader
			}
			var asked []*quicraft.Host
			got, err := loop.run(resolve, 1, time.Second,
				func(h *quicraft.Host, _ time.Duration) (string, error) {
					asked = append(asked, h)
					if h == oldLeader {
						return "", quicraft.ErrTransferInProgress
					}
					return "value", nil
				})
			if err != nil {
				t.Fatalf("the loop returned %v, want success from the new leader", err)
			}
			if got != "value" {
				t.Fatalf("the loop returned %q, want %q", got, "value")
			}
			if len(asked) != 3 || asked[2] != newLeader {
				t.Fatalf("%d attempt(s), want 3 with the last one to the new leader", len(asked))
			}
			if resolves != len(asked) {
				t.Fatalf("resolver asked %d time(s) for %d attempt(s)", resolves, len(asked))
			}
		})
	}
}

// TestTransferRefusal_EndsAtTheBudget: a leader that refuses for the whole
// budget is a real fault, and the loop reports the refusal as the cause. Every
// attempt gets the budget that is left at its start, the last one may start with
// exactly minAttempt, and none starts with less.
//
// The test sets the time, which moves only while an attempt runs. The budget is
// an hour so that the real timer of drive cannot end the loop first.
func TestTransferRefusal_EndsAtTheBudget(t *testing.T) {
	const budget = time.Hour
	attempts := []struct{ left, takes time.Duration }{
		{left: budget, takes: 20 * time.Minute},
		{left: 40 * time.Minute, takes: 30 * time.Minute},
		{left: 10 * time.Minute, takes: 10*time.Minute - minAttempt},
		{left: minAttempt, takes: time.Nanosecond},
	}
	for _, loop := range transferLoops {
		t.Run(loop.name, func(t *testing.T) {
			clock := time.Now()
			swap(t, &now, func() time.Time { return clock })

			errTooMany := errors.New("an attempt started after the cutoff")
			var got []time.Duration
			_, err := loop.run(Pinned(host), 1, budget,
				func(_ *quicraft.Host, left time.Duration) (string, error) {
					i := len(got)
					got = append(got, left)
					if i >= len(attempts) {
						return "", errTooMany
					}
					clock = clock.Add(attempts[i].takes)
					return "", quicraft.ErrTransferInProgress
				})
			if !errors.Is(err, quicraft.ErrTransferInProgress) {
				t.Errorf("the loop returned %v, want ErrTransferInProgress", err)
			}
			if len(got) != len(attempts) {
				t.Fatalf("%d attempt(s) with the budgets %v, want %d", len(got), got, len(attempts))
			}
			for i, want := range attempts {
				if got[i] != want.left {
					t.Errorf("attempt %d got the budget %v, want the %v that were left",
						i+1, got[i], want.left)
				}
			}
		})
	}
}

// TestTransferRefusal_BudgetIsTakenAfterTheLeaderIsResolved: the time a resolver
// takes counts against the budget. An attempt gets what is left after the
// resolver returned, and none starts when the resolver returned with less than
// minAttempt left.
//
// The test sets the time, which moves only while the resolver runs. The budget
// is an hour so that the real timer of drive cannot end the loop first.
func TestTransferRefusal_BudgetIsTakenAfterTheLeaderIsResolved(t *testing.T) {
	const budget = time.Hour
	resolutions := []time.Duration{
		20 * time.Minute,
		40*time.Minute - minAttempt,
		time.Nanosecond, // crosses the cutoff
	}
	want := []time.Duration{40 * time.Minute, minAttempt}
	for _, loop := range transferLoops {
		t.Run(loop.name, func(t *testing.T) {
			clock := time.Now()
			swap(t, &now, func() time.Time { return clock })

			var resolves int
			resolve := func(uint64) *quicraft.Host {
				if resolves < len(resolutions) {
					clock = clock.Add(resolutions[resolves])
				}
				resolves++
				return host
			}
			errTooMany := errors.New("an attempt started after the cutoff")
			var got []time.Duration
			_, err := loop.run(resolve, 1, budget,
				func(_ *quicraft.Host, left time.Duration) (string, error) {
					got = append(got, left)
					if len(got) > len(want) {
						return "", errTooMany
					}
					return "", quicraft.ErrTransferInProgress
				})
			if !errors.Is(err, quicraft.ErrTransferInProgress) {
				t.Errorf("the loop returned %v, want ErrTransferInProgress", err)
			}
			if !slices.Equal(got, want) {
				t.Errorf("the attempts got the budgets %v, want %v", got, want)
			}
			if resolves != len(resolutions) {
				t.Errorf("resolver asked %d time(s), want %d", resolves, len(resolutions))
			}
		})
	}
}

// swap sets *target to value until the test ends. The tests of this package do
// not run in parallel, so no other test sees the value.
func swap[T any](t *testing.T, target *T, value T) {
	t.Helper()
	old := *target
	*target = value
	t.Cleanup(func() { *target = old })
}

// TestExportedProposals_RetryATransferRefusal holds the rule that the exported
// functions use, where TestProposalRefusal holds the rule itself: Try and
// ToLeader each propose the command again, to the new leader, after an old
// leader refused it with ErrTransferInProgress.
func TestExportedProposals_RetryATransferRefusal(t *testing.T) {
	const shardID = 7
	for _, tc := range []struct {
		name    string
		propose func(*testing.T, Resolver, []byte) quicraft.RequestResult
	}{
		{"Try", func(t *testing.T, resolve Resolver, cmd []byte) quicraft.RequestResult {
			result, err := Try(resolve, shardID, cmd, time.Minute)
			if err != nil {
				t.Fatalf("Try returned %v, want success from the new leader", err)
			}
			return result
		}},
		{"ToLeader", func(t *testing.T, resolve Resolver, cmd []byte) quicraft.RequestResult {
			return ToLeader(t, resolve, shardID, cmd, time.Minute)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldLeader, newLeader := &quicraft.Host{}, &quicraft.Host{}
			var asked []*quicraft.Host
			swap(t, &proposeOnce, func(
				h *quicraft.Host, shard uint64, cmd []byte, _ time.Duration,
			) (quicraft.RequestResult, error) {
				asked = append(asked, h)
				if shard != shardID || string(cmd) != "cmd" {
					t.Errorf("attempt %d proposed %q to shard %d, want %q to shard %d",
						len(asked), cmd, shard, "cmd", shardID)
				}
				if h == oldLeader {
					return quicraft.RequestResult{}, quicraft.ErrTransferInProgress
				}
				return quicraft.RequestResult{Value: 42}, nil
			})
			resolve := func(uint64) *quicraft.Host {
				if len(asked) == 0 {
					return oldLeader
				}
				return newLeader
			}
			if got := tc.propose(t, resolve, []byte("cmd")); got.Value != 42 {
				t.Errorf("the result has the value %d, want the 42 of the new leader", got.Value)
			}
			if len(asked) != 2 || asked[0] != oldLeader || asked[1] != newLeader {
				t.Errorf("%d attempt(s), want one to the old leader and one to the new", len(asked))
			}
		})
	}
}

// possiblyAppliedBudget leaves enough for a second attempt after the first one,
// however slow the machine is, so that a wrong second submission is counted.
const possiblyAppliedBudget = time.Minute

// refusePossiblyApplied makes the first attempt of the exported functions fail
// with err, and accepts every later one, until the test ends. It returns the
// number of attempts. A wrong second submission thus ends the loop at once.
func refusePossiblyApplied(t *testing.T, err error) *int {
	t.Helper()
	attempts := new(int)
	swap(t, &proposeOnce, func(
		*quicraft.Host, uint64, []byte, time.Duration,
	) (quicraft.RequestResult, error) {
		*attempts++
		if *attempts > 1 {
			return quicraft.RequestResult{}, nil
		}
		return quicraft.RequestResult{}, err
	})
	return attempts
}

// TestTry_ReturnsAPossiblyAppliedTransferError: a second submission could apply
// the command twice, so Try submits it once and returns the error it got.
func TestTry_ReturnsAPossiblyAppliedTransferError(t *testing.T) {
	for _, tc := range possiblyAppliedTransfers {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.err()
			attempts := refusePossiblyApplied(t, want)
			_, err := Try(Pinned(host), 7, []byte("cmd"), possiblyAppliedBudget)
			// want is a pointer, so errors.Is finds that very error; equal texts
			// show that nothing was wrapped around it.
			if !errors.Is(err, want) || err.Error() != want.Error() {
				t.Errorf("Try returned %v, want the error of the attempt itself, %v", err, want)
			}
			if *attempts != 1 {
				t.Errorf("Try submitted the command %d time(s), want 1", *attempts)
			}
		})
	}
}

// toLeaderChildEnv is set in the process in which ToLeader fails its test, to
// the name of the entry of possiblyAppliedTransfers that it gets.
const toLeaderChildEnv = "PROPOSER_TO_LEADER_CHILD"

// TestToLeader_FailsOnAPossiblyAppliedTransferError is the same rule for
// ToLeader, which ends the test instead of returning the error. That test runs
// in a process of its own, so that its failure can be the expected result.
func TestToLeader_FailsOnAPossiblyAppliedTransferError(t *testing.T) {
	if child := os.Getenv(toLeaderChildEnv); child != "" {
		for _, tc := range possiblyAppliedTransfers {
			if tc.name != child {
				continue
			}
			attempts := refusePossiblyApplied(t, tc.err())
			t.Cleanup(func() { t.Logf("submissions: %d.", *attempts) })
			ToLeader(t, Pinned(host), 7, []byte("cmd"), possiblyAppliedBudget)
			t.Log("ToLeader returned")
		}
		return
	}
	// The test log indents the later lines of a message, and a joined error has
	// more than one.
	oneLine := func(text string) string { return strings.Join(strings.Fields(text), " ") }
	for _, tc := range possiblyAppliedTransfers {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0],
				"-test.run=^TestToLeader_FailsOnAPossiblyAppliedTransferError$", "-test.v", "-test.count=1")
			cmd.Env = append(os.Environ(), toLeaderChildEnv+"="+tc.name)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				t.Fatalf("the child ended with %v, want a failed test; output:\n%s", err, out)
			}
			for _, want := range []string{
				"propose to the leader of shard 7 failed within " + possiblyAppliedBudget.String() +
					": " + tc.err().Error(),
				"submissions: 1.",
			} {
				if !strings.Contains(oneLine(string(out)), oneLine(want)) {
					t.Errorf("the output of the child does not hold %q:\n%s", want, out)
				}
			}
			if strings.Contains(string(out), "ToLeader returned") {
				t.Errorf("ToLeader returned after the failure:\n%s", out)
			}
		})
	}
}
