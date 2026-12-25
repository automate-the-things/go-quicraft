package waldb

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// TestSealPinReleaseDoesNotHoldDataMu is the regression for the seal-pin
// release ordering (#1246). Barrier.PurgeEpochsBefore holds the barrier's
// inFlightMu across the synchronous StatePersister call, and
// DeregisterInFlightEpoch waits for inFlightMu. A commit whose record's epoch
// the shard already pins hands its own pin back; if it did so while holding
// dataMu, every reader of the shard would wait on the purge's I/O. The test
// blocks the persister mid-purge, commits such a record, and requires a
// shard read to complete while the purge is still blocked.
func TestSealPinReleaseDoesNotHoldDataMu(t *testing.T) {
	ctx := context.Background()
	_ = seal.AllowWeakKDFParams()
	strategy, err := newTestSealStrategy([]byte("test-passphrase"))
	if err != nil {
		t.Fatalf("newTestSealStrategy: %v", err)
	}
	t.Cleanup(func() { strategy.Close() })

	var blockPersist atomic.Bool
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce atomic.Bool
	unblock := func() {
		if releaseOnce.CompareAndSwap(false, true) {
			close(release)
		}
	}
	t.Cleanup(unblock)

	cfg := seal.DefaultBarrierConfig(1)
	cfg.StatePersister = func(*seal.SealedRootKey) error {
		if blockPersist.Load() {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
		}
		return nil
	}
	barrier := seal.MustNewBarrier(cfg)
	if err := barrier.Initialize(ctx, strategy, seal.Credentials{}); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}

	db, err := Open(t.TempDir(),
		WithBlockSize(1024),
		WithMaxFileSize(64*1024),
		WithBarrier(barrier),
	)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		unblock()
		_ = db.Close()
	})
	shard := db.getShard(1)

	// Epoch 1 seals nothing, so a purge below 2 has an epoch to drop and
	// reaches the persister. Both records are sealed under epoch 2.
	rotateBarrierTo(t, db, 2)

	// write runs with shard.mu held, so it reports a failure instead of
	// failing the test: the caller unlocks first, and the cleanup's Close
	// does not wait on a mutex the failed test still holds.
	write := func() (recordLanding, error) {
		if err := shard.ensureActiveSegment(); err != nil {
			return recordLanding{}, fmt.Errorf("ensureActiveSegment: %w", err)
		}
		shard.batchMode = true
		landing, err := shard.writeRecord([]byte{payloadTypeCompact, 0})
		shard.batchMode = false
		if err != nil {
			return recordLanding{}, fmt.Errorf("writeRecord: %w", err)
		}
		if landing.epoch != 2 || landing.pinnedEpoch != 2 {
			return recordLanding{}, fmt.Errorf("landing epoch=%d pinned=%d, want 2/2",
				landing.epoch, landing.pinnedEpoch)
		}
		return landing, nil
	}

	// The first record is committed: the shard now holds the epoch-2 pin.
	// The second is sealed and durable but not yet committed; its own pin
	// is still in its landing.
	shard.mu.Lock()
	first, err := write()
	var second recordLanding
	if err == nil {
		var committed pendingMemUpdates
		committed.stageEpoch(first)
		committed.applyTo(shard)
		second, err = write()
	}
	shard.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}

	// Rotate past epoch 2 so the in-flight bookkeeping is the only thing
	// keeping it, then block the purge inside the persister call, which
	// runs with inFlightMu held.
	rotateBarrierTo(t, db, 2) // one more rotation: current epoch 3
	blockPersist.Store(true)
	purgeDone := make(chan error, 1)
	go func() {
		_, err := barrier.PurgeEpochsBefore(ctx, 2)
		purgeDone <- err
	}()
	select {
	case <-entered:
	case err := <-purgeDone:
		t.Fatalf("PurgeEpochsBefore(2) returned (%v) without calling the persister", err)
	case <-time.After(10 * time.Second):
		t.Fatal("PurgeEpochsBefore(2) never reached the persister")
	}

	// Commit the second record while the purge is blocked. Its pin is a
	// duplicate of the one the shard holds, so the commit hands it back.
	commitDone := make(chan struct{})
	go func() {
		defer close(commitDone)
		shard.mu.Lock()
		defer shard.mu.Unlock()
		var pending pendingMemUpdates
		pending.stageEpoch(second)
		pending.applyTo(shard)
	}()

	// Wait until the commit has applied its in-memory state and is handing
	// its pin back: it is blocked in DeregisterInFlightEpoch on the
	// inFlightMu the purge holds. Released under dataMu, that wait would
	// also hold every reader of the shard.
	if err := waitForGoroutineBlockedIn(10*time.Second,
		"DeregisterInFlightEpoch", "applyTo"); err != nil {
		t.Fatalf("the commit never reached its seal pin release: %v", err)
	}

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, _, _ = db.ReadState(1, 1)
	}()
	select {
	case <-readDone:
	case <-time.After(2 * time.Second):
		unblock()
		select {
		case <-readDone:
		case <-time.After(10 * time.Second):
			t.Fatal("ReadState still blocked after the purge was released")
		}
		t.Fatal("ReadState blocked while a purge held inFlightMu: " +
			"the commit released its seal pin under dataMu")
	}

	unblock()
	select {
	case err := <-purgeDone:
		if err != nil {
			t.Fatalf("PurgeEpochsBefore: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("PurgeEpochsBefore did not return after the persister was released")
	}
	select {
	case <-commitDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the commit did not finish after the purge was released")
	}
}

// waitForGoroutineBlockedIn waits until some goroutine's stack shows it
// waiting on a sync.Mutex with every one of frames on its stack.
func waitForGoroutineBlockedIn(timeout time.Duration, frames ...string) error {
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(timeout)
	for {
		n := runtime.Stack(buf, true)
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			if !strings.Contains(g, "sync.(*Mutex).Lock") {
				continue
			}
			found := true
			for _, f := range frames {
				if !strings.Contains(g, f) {
					found = false
					break
				}
			}
			if found {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return errors.New("no goroutine in " + strings.Join(frames, ", ") +
				" is waiting on a mutex after " + timeout.String())
		}
		time.Sleep(time.Millisecond)
	}
}
