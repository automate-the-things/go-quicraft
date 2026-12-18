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

package quicraft

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

// TestHost_Drain_InFlightSyncProposeThenClose drives Drain while 16
// goroutines issue SyncPropose on an in-process single-replica shard. A call
// that starts before Drain returns ends in success or ErrDraining (the drain
// flag went up while it was being admitted); every call that starts after
// Drain returns is refused with ErrDraining. A second Drain is safe, and
// Close then returns within 5s and leaves no goroutine behind.
// boundedCloser runs Host.Close at most once, in its own goroutine, and never
// blocks a caller past its deadline. A second synchronous Close after a hung
// one would join the stuck stopOnce and hang the test binary, so the test and
// its cleanup share the single attempt, and the cleanup skips waiting once an
// earlier wait has timed out.
type boundedCloser struct {
	h        *Host
	mu       sync.Mutex
	done     chan struct{}
	err      error
	timedOut bool
}

// newBoundedCloser returns a boundedCloser for h and registers a cleanup that
// closes h within d unless an explicit close already timed out.
func newBoundedCloser(t *testing.T, h *Host, d time.Duration) *boundedCloser {
	t.Helper()
	c := &boundedCloser{h: h}
	t.Cleanup(func() {
		c.mu.Lock()
		skip := c.timedOut
		c.mu.Unlock()
		if skip {
			return
		}
		if ok, _ := c.close(d); !ok {
			t.Errorf("cleanup: Close did not return within %v", d)
		}
	})
	return c
}

// close starts the single Close attempt if none is running and waits up to d
// for it. ok is false when the attempt did not finish in time.
func (c *boundedCloser) close(d time.Duration) (ok bool, err error) {
	c.mu.Lock()
	if c.done == nil {
		c.done = make(chan struct{})
		go func() {
			c.err = c.h.Close()
			close(c.done)
		}()
	}
	done := c.done
	c.mu.Unlock()

	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-done:
		return true, c.err
	case <-timer.C:
		c.mu.Lock()
		c.timedOut = true
		c.mu.Unlock()
		return false, nil
	}
}

func TestHost_Drain_InFlightSyncProposeThenClose(t *testing.T) {
	const (
		workers         = 16
		minPreDrainOK   = 4 * workers
		closeDeadline   = 5 * time.Second
		perCallDeadline = 5 * time.Second
	)

	self := currentGoroutineID()
	before := goroutineStacks()

	cfg := testHostConfig(t)
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	closer := newBoundedCloser(t, h, closeDeadline)

	members := map[uint64]string{1: "127.0.0.1:5000"}
	if err := h.StartShard(members, false, testCreateFunc, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard failed: %v", err)
	}
	waitForLeader(t, h, 1)

	var (
		drained    atomic.Bool           // set once Drain has returned
		drainedC   = make(chan struct{}) // closed right after drained is set
		drainOnce  sync.Once             // closes drainedC
		preOK      atomic.Int64          // successes from calls started before Drain returned
		preRefused atomic.Int64          // ErrDraining from calls started before Drain returned
		wg         sync.WaitGroup
		mu         sync.Mutex
		failures   []string
	)
	fail := func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		failures = append(failures, fmt.Sprintf(format, args...))
	}
	// markDrained records that Drain has returned and wakes every worker
	// waiting on drainedC.
	markDrained := func() {
		drained.Store(true)
		drainOnce.Do(func() { close(drainedC) })
	}
	// releaseWorkers is the early-exit path: it marks Drain returned so no
	// worker stays blocked on drainedC, and waits for the workers within
	// perCallDeadline plus a second. It reports whether they all returned.
	releaseWorkers := func() bool {
		markDrained()
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
			return true
		case <-time.After(perCallDeadline + time.Second):
			return false
		}
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				afterDrain := drained.Load()
				ctx, cancel := context.WithTimeout(context.Background(), perCallDeadline)
				_, err := h.SyncPropose(ctx, 1, []byte("drain-813"))
				cancel()
				if afterDrain {
					if !errors.Is(err, ErrDraining) {
						fail("worker %d: SyncPropose after Drain = %v, want ErrDraining", w, err)
					}
					return
				}
				switch {
				case err == nil:
					preOK.Add(1)
				case errors.Is(err, ErrDraining):
					preRefused.Add(1)
					// The flag is up and is never cleared, so every later call
					// is refused at once. Looping straight back would make 16
					// goroutines spin until Drain returns and, with GOMAXPROCS
					// 1 or 2 under -race, starve the engine goroutines that
					// finish the in-flight proposals Drain waits for: Drain
					// then took 300-990ms against a 500ms ShutdownTimeout,
					// where without the spin it takes about 1ms. Wait for Drain
					// to return, then make the one call that must be refused.
					<-drainedC
				default:
					fail("worker %d: SyncPropose before Drain returned = %v, want success or ErrDraining", w, err)
					return
				}
			}
		}(w)
	}

	// Drain only once every worker is in its loop and proposals commit.
	deadline := time.Now().Add(5 * time.Second)
	for preOK.Load() < minPreDrainOK {
		if time.Now().After(deadline) {
			_ = h.Drain()
			if !releaseWorkers() {
				t.Error("workers did not finish after Drain")
			}
			t.Fatalf("only %d proposals committed before Drain, want %d", preOK.Load(), minPreDrainOK)
		}
		runtime.Gosched()
	}

	if err := h.Drain(); err != nil {
		if !releaseWorkers() {
			t.Error("workers did not finish after Drain failed")
		}
		t.Fatalf("Drain = %v, want nil: every in-flight proposal should finish within ShutdownTimeout", err)
	}
	markDrained()

	if !h.IsDraining() {
		t.Fatal("IsDraining = false after Drain")
	}
	if n := h.pendingOps.Load(); n > 0 {
		t.Errorf("pendingOps = %d right after Drain returned nil, want 0", n)
	}

	workersDone := make(chan struct{})
	go func() { wg.Wait(); close(workersDone) }()
	select {
	case <-workersDone:
	case <-time.After(perCallDeadline + time.Second):
		t.Fatal("workers did not finish after Drain")
	}
	mu.Lock()
	for _, f := range failures {
		t.Error(f)
	}
	mu.Unlock()

	// After Drain, a fresh SyncPropose is refused too.
	if _, err := h.SyncPropose(context.Background(), 1, []byte("late")); !errors.Is(err, ErrDraining) {
		t.Errorf("SyncPropose after Drain = %v, want ErrDraining", err)
	}

	// A second Drain is safe: it returns the first one's result at once.
	secondDone := make(chan error, 1)
	go func() { secondDone <- h.Drain() }()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Errorf("second Drain = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second Drain did not return")
	}
	if !h.IsDraining() {
		t.Error("IsDraining = false after the second Drain")
	}

	ok, err := closer.close(closeDeadline)
	if !ok {
		t.Fatalf("Close did not return within %v", closeDeadline)
	}
	if err != nil {
		t.Errorf("Close after Drain = %v, want nil", err)
	}

	// Every goroutine the host and the workers started must exit.
	if leaked := leakedModuleGoroutines(before, self, goroutineLeakWait); len(leaked) != 0 {
		t.Fatalf("%d goroutine(s) started during the test still running %v after Close:\n\n%s",
			len(leaked), goroutineLeakWait, strings.Join(leaked, "\n\n"))
	}

	t.Logf("before Drain returned: %d committed, %d refused with ErrDraining",
		preOK.Load(), preRefused.Load())
}

// drainHoldCmd is the proposal payload holdingStateMachine holds in Update.
var drainHoldCmd = []byte("drain-813-hold")

// holdingStateMachine holds an admitted proposal inside Update: when it meets
// drainHoldCmd it closes entered and blocks until release is closed, then
// sets applied before it returns.
type holdingStateMachine struct {
	mockStateMachine
	entered     chan struct{}
	release     chan struct{}
	applied     atomic.Bool
	enteredOnce sync.Once
}

func newHoldingStateMachine() *holdingStateMachine {
	return &holdingStateMachine{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (m *holdingStateMachine) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	held := false
	for i := range entries {
		if bytes.Equal(entries[i].Cmd, drainHoldCmd) {
			held = true
			m.enteredOnce.Do(func() { close(m.entered) })
			select {
			case <-m.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	if err := m.mockStateMachine.Update(ctx, entries, results); err != nil {
		return err
	}
	if held {
		m.applied.Store(true)
	}
	return nil
}

// TestHost_Drain_WaitsForHeldProposal holds one admitted SyncPropose inside
// the state machine's Update, so pendingOps is non-zero when Drain starts.
// Drain must stay blocked while the proposal is held and must return only
// after the released proposal has been applied.
func TestHost_Drain_WaitsForHeldProposal(t *testing.T) {
	const (
		deadline     = 5 * time.Second
		blockedProbe = 200 * time.Millisecond
	)

	hsm := newHoldingStateMachine()
	cfg := testHostConfig(t)
	// The test itself holds the proposal for blockedProbe (200ms) plus a
	// SyncPropose call after Drain has started its ShutdownTimeout clock, so
	// the default 500ms left Drain about 300ms for release, apply and
	// completion. Under -race with -cpu 1,2 and a CPU burner the hold
	// measured 200-280ms and release-to-return up to 73ms, and 2 of 400 runs
	// went past 500ms. The budget bounds the wait for the held proposal, not
	// the probe, so it is the test's own deadline.
	cfg.ShutdownTimeout = deadline
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	newBoundedCloser(t, h, deadline)
	// Cleanups run last-registered first: release a still-held Update
	// before the host is closed.
	var releaseOnce sync.Once
	releaseHeld := func() { releaseOnce.Do(func() { close(hsm.release) }) }
	t.Cleanup(releaseHeld)

	members := map[uint64]string{1: "127.0.0.1:5000"}
	create := func(shardID, replicaID uint64) interface{} { return hsm }
	if err := h.StartShard(members, false, create, testShardConfig(1, 1)); err != nil {
		t.Fatalf("StartShard failed: %v", err)
	}
	waitForLeader(t, h, 1)

	proposeDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*deadline)
		defer cancel()
		_, err := h.SyncPropose(ctx, 1, drainHoldCmd)
		proposeDone <- err
	}()

	select {
	case <-hsm.entered:
	case err := <-proposeDone:
		t.Fatalf("SyncPropose returned %v before Update held it", err)
	case <-time.After(deadline):
		t.Fatal("the held proposal never reached Update")
	}
	if n := h.pendingOps.Load(); n <= 0 {
		t.Fatalf("pendingOps = %d while a proposal is held in Update, want > 0", n)
	}

	drainDone := make(chan error, 1)
	go func() { drainDone <- h.Drain() }()

	select {
	case err := <-drainDone:
		t.Fatalf("Drain returned %v while an admitted proposal was held", err)
	case <-time.After(blockedProbe):
	}
	if !h.IsDraining() {
		t.Fatal("IsDraining = false while Drain is waiting")
	}
	if _, err := h.SyncPropose(context.Background(), 1, []byte("late")); !errors.Is(err, ErrDraining) {
		t.Errorf("SyncPropose during Drain = %v, want ErrDraining", err)
	}
	if hsm.applied.Load() {
		t.Fatal("held proposal applied before it was released")
	}

	releaseHeld()

	select {
	case err := <-drainDone:
		if err != nil {
			t.Fatalf("Drain = %v, want nil", err)
		}
	case <-time.After(deadline):
		t.Fatal("Drain did not return after the held proposal was released")
	}
	if !hsm.applied.Load() {
		t.Error("Drain returned before the held proposal was applied")
	}
	select {
	case err := <-proposeDone:
		if err != nil {
			t.Errorf("held SyncPropose = %v, want success", err)
		}
	case <-time.After(deadline):
		t.Fatal("held SyncPropose did not return after Drain")
	}
}

// TestHost_Drain_CompletionOnStaleZeroDoesNotReleaseDrain holds a completion
// between its CAS, which took pendingOps from 1 to 0, and its draining check.
// Meanwhile a new operation is admitted (pendingOps 1) and Drain starts and
// waits on drainC. When the held completion resumes it must not close drainC
// on the zero it read before the flag went up: Drain stays blocked until the
// second operation completes, and only then returns nil (#1084).
func TestHost_Drain_CompletionOnStaleZeroDoesNotReleaseDrain(t *testing.T) {
	const (
		deadline     = 5 * time.Second
		blockedProbe = 200 * time.Millisecond
	)

	cfg := testHostConfig(t)
	cfg.ShutdownTimeout = deadline
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost failed: %v", err)
	}
	newBoundedCloser(t, h, deadline)

	// The hook holds only the first completion that reaches it.
	parked := make(chan struct{})
	release := make(chan struct{})
	var holdOnce, releaseOnce sync.Once
	releaseHeld := func() { releaseOnce.Do(func() { close(release) }) }
	hook := func() {
		holdOnce.Do(func() {
			close(parked)
			<-release
		})
	}
	completePendingOpHook.Store(&hook)
	// Cleanups run last-registered first: the held completion is released
	// and the second op completed, then the hook cleared, then the host
	// closed.
	t.Cleanup(func() { completePendingOpHook.Store(nil) })
	t.Cleanup(releaseHeld)

	if err := h.admitPendingOp(); err != nil {
		t.Fatalf("admitPendingOp (first) = %v, want nil", err)
	}
	completerDone := make(chan struct{})
	go func() {
		h.completePendingOp()
		close(completerDone)
	}()
	select {
	case <-parked:
	case <-time.After(deadline):
		t.Fatal("the first completion never reached the hook")
	}
	if n := h.pendingOps.Load(); n != 0 {
		t.Fatalf("pendingOps = %d with the first completion parked after its CAS, want 0", n)
	}

	if err := h.admitPendingOp(); err != nil {
		t.Fatalf("admitPendingOp (second) = %v, want nil", err)
	}
	var secondOnce sync.Once
	completeSecond := func() { secondOnce.Do(h.completePendingOp) }
	// The second completion waits in holdOnce.Do for the first, which is
	// parked on release: release the first before completing the second, or
	// a failure before releaseHeld hangs the cleanup.
	t.Cleanup(func() {
		releaseHeld()
		select {
		case <-completerDone:
		case <-time.After(deadline):
			t.Error("cleanup: the held completion did not return after release")
		}
		completeSecond()
	})

	drainDone := make(chan error, 1)
	go func() { drainDone <- h.Drain() }()

	waitUntil := time.Now().Add(deadline)
	var drainC chan struct{}
	for {
		h.drainCMu.Lock()
		drainC = h.drainC
		h.drainCMu.Unlock()
		if drainC != nil && h.IsDraining() {
			break
		}
		select {
		case err := <-drainDone:
			t.Fatalf("Drain returned %v with the second operation pending", err)
		default:
		}
		if time.Now().After(waitUntil) {
			t.Fatal("Drain never created drainC")
		}
		time.Sleep(time.Millisecond)
	}

	releaseHeld()
	select {
	case <-completerDone:
	case <-time.After(deadline):
		t.Fatal("the held completion did not return after release")
	}
	// Check drainC itself, not only Drain's result: a scheduling delay could
	// keep Drain from reporting an early close until after the probe below.
	select {
	case <-drainC:
		t.Fatalf("drainC closed by the held completion while the second operation was pending "+
			"(pendingOps = %d): it closed drainC on a count read before the draining flag",
			h.pendingOps.Load())
	default:
	}

	select {
	case err := <-drainDone:
		t.Fatalf("Drain returned %v while the second operation was pending (pendingOps = %d): "+
			"a completion closed drainC on a count read before the draining flag",
			err, h.pendingOps.Load())
	case <-time.After(blockedProbe):
	}
	if n := h.pendingOps.Load(); n != 1 {
		t.Fatalf("pendingOps = %d while Drain waits on the second operation, want 1", n)
	}

	completeSecond()
	select {
	case err := <-drainDone:
		if err != nil {
			t.Fatalf("Drain = %v, want nil once the second operation completed", err)
		}
	case <-time.After(deadline):
		t.Fatal("Drain did not return after the second operation completed")
	}
	if n := h.pendingOps.Load(); n != 0 {
		t.Errorf("pendingOps = %d after Drain returned nil, want 0", n)
	}
}
