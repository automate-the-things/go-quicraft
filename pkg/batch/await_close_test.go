package batch

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// heldProposer signals when the final flush reaches SyncPropose, then holds
// the call until the test releases it, ignoring ctx so the caller's deadline
// expires while the batch is still in flight. It then reports success: the
// batch commits.
type heldProposer struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// triggeredDeadlineContext is a context with a deadline that expires only
// when the test calls expire: Done closes and Err returns
// context.DeadlineExceeded, exactly as a real deadline expiry would, but at
// a point the test chooses instead of a wall-clock instant.
type triggeredDeadlineContext struct {
	context.Context
	deadline time.Time
	done     chan struct{}
	once     sync.Once
}

func newTriggeredDeadlineContext(d time.Duration) *triggeredDeadlineContext {
	return &triggeredDeadlineContext{
		Context:  context.Background(),
		deadline: time.Now().Add(d),
		done:     make(chan struct{}),
	}
}

func (c *triggeredDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

func (c *triggeredDeadlineContext) Done() <-chan struct{} { return c.done }

func (c *triggeredDeadlineContext) Err() error {
	select {
	case <-c.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

func (c *triggeredDeadlineContext) expire() { c.once.Do(func() { close(c.done) }) }

func (p *heldProposer) SyncPropose(_ context.Context, _ uint64, _ []byte) error {
	p.once.Do(func() { close(p.entered) })
	<-p.release
	return nil
}

// TestSubmit_CloseThenDeadlineIsIndeterminate pins #1225: a caller parked in
// awaitResult's Close branch whose deadline expires during the final flush's
// SyncPropose must see an indeterminate FlushError, not a bare
// context.DeadlineExceeded, because the close path still proposes (and here
// commits) its batch.
func TestSubmit_CloseThenDeadlineIsIndeterminate(t *testing.T) {
	t.Parallel()

	hp := &heldProposer{entered: make(chan struct{}), release: make(chan struct{})}
	agg, err := NewAggregator(hp,
		WithConfig(Config{
			// Neither size nor timer flushes: only the close path does.
			MaxBatchSize:  1000,
			FlushInterval: 10 * time.Second,
			QueueSize:     100,
		}),
		WithRegistry(newTestRegistry(t)),
	)
	if err != nil {
		t.Fatalf("NewAggregator failed: %v", err)
	}

	// The caller's deadline must expire only after the final flush has
	// entered SyncPropose: a wall-clock timeout can fire first on a loaded
	// runner, and the flush then rejects the abandoned proposal without
	// proposing it.
	ctx := newTriggeredDeadlineContext(time.Hour)
	defer ctx.expire()

	const shardID = 7
	resultCh := make(chan error, 1)
	go func() {
		resultCh <- agg.Submit(ctx, shardID, []byte("close-then-deadline"))
	}()

	// Wait until the proposal is enqueued or batched, so Close cannot win
	// against the enqueue.
	waitUntil := time.Now().Add(5 * time.Second)
	for len(agg.queue) == 0 && agg.BatchLen() == 0 {
		if time.Now().After(waitUntil) {
			t.Fatal("proposal never reached the queue")
		}
		time.Sleep(time.Millisecond)
	}

	closeDone := make(chan struct{})
	go func() {
		defer close(closeDone)
		_ = agg.Close()
	}()

	select {
	case <-hp.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("final flush never reached SyncPropose")
	}

	// The caller's deadline expires while the final flush is in flight.
	ctx.expire()
	var submitErr error
	select {
	case submitErr = <-resultCh:
	case <-time.After(5 * time.Second):
		t.Fatal("Submit did not return after its deadline")
	}
	close(hp.release)
	<-closeDone

	var fe *FlushError
	if !errors.As(submitErr, &fe) {
		t.Fatalf("Submit error = %v (%T), want *FlushError", submitErr, submitErr)
	}
	if !fe.Indeterminate {
		t.Fatalf("FlushError.Indeterminate = false, want true")
	}
	if fe.ShardID != shardID {
		t.Fatalf("FlushError.ShardID = %d, want %d", fe.ShardID, shardID)
	}
	if !errors.Is(submitErr, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false for %v", submitErr)
	}
}
