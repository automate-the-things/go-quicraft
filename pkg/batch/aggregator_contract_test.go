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

package batch

import (
	"context"
	"errors"
	"testing"
	"time"
)

// pendingCounts returns the shard's admitted proposals without a result, and
// that count over every shard.
func pendingCounts(a *Aggregator, shardID uint64) (shard, total int) {
	a.shardMu.Lock()
	defer a.shardMu.Unlock()
	return a.shardPending[shardID], a.totalPending
}

// wantIndeterminateFlush checks that err is a *FlushError of shard 1 with an
// unknown outcome.
func wantIndeterminateFlush(t *testing.T, err error) {
	t.Helper()
	var flushErr *FlushError
	if !errors.As(err, &flushErr) {
		t.Fatalf("Submit = %T (%v), want *FlushError", err, err)
	}
	if !flushErr.Indeterminate || flushErr.ShardID != 1 {
		t.Fatalf("Submit = %+v, want an indeterminate outcome of shard 1", flushErr)
	}
}

// TestSubmit_AbandonedProposalsReturnBudget: a proposal whose caller has gone
// gives its place in the shard's budget back when its batch is flushed, so
// abandoned proposals do not use the budget up for later callers.
func TestSubmit_AbandonedProposalsReturnBudget(t *testing.T) {
	const queueSize = 4
	agg := newConfiguredAggregator(t, &mockProposer{}, Config{
		MaxBatchSize:  1000,
		FlushInterval: 5 * time.Millisecond,
		QueueSize:     queueSize,
	})
	canceled, cancel := context.WithCancel(context.Background())
	cancel()

	for round := range 2 {
		for i := range queueSize {
			if err := agg.Submit(canceled, 1, []byte("gone")); !errors.Is(err, context.Canceled) {
				t.Fatalf("round %d, Submit %d = %v, want context.Canceled", round, i, err)
			}
		}
		waitForCondition(t, 5*time.Second, "abandoned proposals still hold the shard's budget", func() bool {
			shard, _ := pendingCounts(agg, 1)
			return shard == 0
		})
	}

	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	if err := agg.Submit(ctx, 1, []byte("live")); err != nil {
		t.Fatalf("live Submit = %v, want nil", err)
	}
	if shard, total := pendingCounts(agg, 1); shard != 0 || total != 0 {
		t.Fatalf("pending = %d for the shard, %d in total after every result, want 0 and 0", shard, total)
	}
}

// lateErrorProposer waits for the end of its context and then returns an
// error that is not the context's.
type lateErrorProposer struct{ err error }

func (p lateErrorProposer) SyncPropose(ctx context.Context, _ uint64, _ []byte) error {
	<-ctx.Done()
	return p.err
}

// TestSubmit_ProposerCanceledOrLateErrorIsIndeterminate: a propose that was
// canceled, or that failed after its time had ended, may still be applied,
// whatever error the proposer returned.
func TestSubmit_ProposerCanceledOrLateErrorIsIndeterminate(t *testing.T) {
	errLate := errors.New("connection lost")
	for _, tc := range []struct {
		name     string
		proposer Proposer
		want     error
	}{
		{"canceled", rejectingProposer{err: context.Canceled}, context.Canceled},
		{"another error after the timeout", lateErrorProposer{err: errLate}, errLate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agg := newConfiguredAggregator(t, tc.proposer, Config{
				MaxBatchSize:   1,
				ProposeTimeout: 50 * time.Millisecond,
			})
			wait, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			err := awaitSubmit(wait, t, submitAsync(context.Background(), t, agg.Submit, []byte("write")))
			wantIndeterminateFlush(t, err)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Submit = %v, want it to wrap %v", err, tc.want)
			}
		})
	}
}

// TestSubmit_CallerTimeoutIsIndeterminate: a caller whose own deadline ends
// while its proposal waits for a flush is told the outcome is unknown.
func TestSubmit_CallerTimeoutIsIndeterminate(t *testing.T) {
	agg := newConfiguredAggregator(t, &mockProposer{}, Config{
		MaxBatchSize:  1000,
		FlushInterval: time.Hour,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	wait, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()

	err := awaitSubmit(wait, t, submitAsync(ctx, t, agg.Submit, []byte("write")))
	wantIndeterminateFlush(t, err)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Submit = %v, want it to wrap context.DeadlineExceeded", err)
	}
}

// TestProposeContext_MixedAndAllBoundedDeadlines: a caller without a deadline
// leaves only ProposeTimeout to bound the batch; when every caller has one,
// the latest bounds it.
func TestProposeContext_MixedAndAllBoundedDeadlines(t *testing.T) {
	agg := &Aggregator{cfg: Config{ProposeTimeout: 30 * time.Second}, lifetimeCtx: context.Background()}
	bounded := func(d time.Duration) context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), d)
		t.Cleanup(cancel)
		return ctx
	}
	batchDeadline := func(callers ...context.Context) time.Time {
		t.Helper()
		proposals := make([]*proposal, 0, len(callers))
		for _, ctx := range callers {
			proposals = append(proposals, &proposal{ctx: ctx, shardID: 1})
		}
		ctx, cancel, ok := agg.proposeContext(proposals)
		if !ok {
			t.Fatal("proposeContext found no live caller")
		}
		defer cancel()
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Fatal("the batch context has no deadline")
		}
		return deadline
	}

	short, unbounded := bounded(200*time.Millisecond), context.Background()
	for _, callers := range [][]context.Context{{unbounded, short}, {short, unbounded}} {
		if left := time.Until(batchDeadline(callers...)); left <= 5*time.Second {
			t.Errorf("the batch of an unbounded and a 200ms caller has %v left, want more than 5s", left)
		}
	}

	two, three := bounded(2*time.Second), bounded(3*time.Second)
	want, _ := three.Deadline()
	for _, callers := range [][]context.Context{{two, three}, {three, two}} {
		if got := batchDeadline(callers...); !got.Equal(want) {
			t.Errorf("the batch of a 2s and a 3s caller ends %v from the 3s caller's deadline, want at it",
				got.Sub(want))
		}
	}
}

// TestDrainQueue_MovesQueuedProposalsIntoBatch: a drain empties the queue into
// the current batch, in arrival order.
func TestDrainQueue_MovesQueuedProposalsIntoBatch(t *testing.T) {
	agg := &Aggregator{cfg: DefaultConfig(), queue: make(chan *proposal, 3)}
	want := []string{"a", "b", "c"}
	for _, data := range want {
		agg.queue <- &proposal{ctx: context.Background(), shardID: 1, data: []byte(data)}
	}

	agg.drainQueue()

	if n := len(agg.queue); n != 0 {
		t.Errorf("%d proposals left in the queue, want 0", n)
	}
	if n := agg.BatchLen(); n != len(want) {
		t.Fatalf("the batch holds %d proposals, want %d", n, len(want))
	}
	for i, data := range want {
		if got := string(agg.currentBatch[i].data); got != data {
			t.Errorf("batch[%d] = %q, want %q", i, got, data)
		}
	}
}

// TestSubmit_FullChannelReleasesBudget: a proposal the full queue refuses
// gives back the budget it was admitted under.
func TestSubmit_FullChannelReleasesBudget(t *testing.T) {
	agg := &Aggregator{
		cfg:          Config{QueueSize: 1},
		queue:        make(chan *proposal, 1),
		shardPending: make(map[uint64]int),
		pendingLimit: 10,
	}
	agg.queue <- &proposal{ctx: context.Background(), shardID: 1}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := agg.Submit(ctx, 2, []byte("refused"))
	var full *QueueFullError
	if !errors.As(err, &full) {
		t.Fatalf("Submit = %T (%v), want *QueueFullError", err, err)
	}
	if _, held := agg.shardPending[2]; held || agg.totalPending != 0 {
		t.Fatalf("shard 2 pending entry %v, total %d after a refusal, want none and 0", held, agg.totalPending)
	}
}
