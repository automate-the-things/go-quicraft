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

package supervise

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// hostileHandler is a slog handler — user-configurable through slog.SetDefault
// — that runs act on every record: a panic, runtime.Goexit or a block.
type hostileHandler struct{ act func() }

func (h hostileHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h hostileHandler) Handle(context.Context, slog.Record) error {
	h.act()
	return nil
}
func (h hostileHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h hostileHandler) WithGroup(string) slog.Handler      { return h }

// installHostileLogger makes the default slog handler run act until the test
// ends.
func installHostileLogger(t *testing.T, act func()) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(slog.New(hostileHandler{act: act}))
	t.Cleanup(func() { slog.SetDefault(prev) })
}

// hostileExits are the two ways a slog handler can leave its caller.
var hostileExits = map[string]func(){
	"panic":  func() { panic("slog handler panicked") },
	"Goexit": runtime.Goexit,
}

// await fails the test unless c closes or delivers a value within five seconds.
func await(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(5 * time.Second):
		t.Fatal(what)
	}
}

func TestClassifyExit(t *testing.T) {
	cases := map[string]struct {
		recovered    any
		normalReturn bool
		wantValue    any
		wantAbnormal bool
	}{
		"normal return": {nil, true, nil, false},
		"panic":         {"boom", false, "boom", true},
		"Goexit":        {nil, false, ErrGoexit, true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			v, abnormal := ClassifyExit(c.recovered, c.normalReturn)
			if v != c.wantValue || abnormal != c.wantAbnormal {
				t.Fatalf("ClassifyExit = (%v, %v), want (%v, %v)", v, abnormal, c.wantValue, c.wantAbnormal)
			}
		})
	}
}

// TestSupervise_RestartsAfterGoexit: a loop ended by runtime.Goexit is run
// again on a fresh goroutine, and wg is released once it returns normally.
func TestSupervise_RestartsAfterGoexit(t *testing.T) {
	var wg sync.WaitGroup
	stopC := make(chan struct{})
	var runs atomic.Int32
	finished := make(chan struct{})
	Supervise(&wg, stopC, func() {
		if runs.Add(1) == 1 {
			runtime.Goexit()
		}
		close(finished)
	}, nil)
	await(t, finished, "the loop was not restarted after a Goexit")
	wg.Wait()
	if got := runs.Load(); got != 2 {
		t.Fatalf("loop ran %d times, want 2", got)
	}
}

// TestSupervise_StoppedRunsInsteadOfRestart: once stopC is closed, a loop
// ended by runtime.Goexit is not restarted; stopped runs instead.
func TestSupervise_StoppedRunsInsteadOfRestart(t *testing.T) {
	var wg sync.WaitGroup
	stopC := make(chan struct{})
	close(stopC)
	var runs atomic.Int32
	stopped := make(chan struct{})
	Supervise(&wg, stopC, func() {
		runs.Add(1)
		runtime.Goexit()
	}, func() { close(stopped) })
	await(t, stopped, "stopped did not run")
	wg.Wait()
	if got := runs.Load(); got != 1 {
		t.Fatalf("loop ran %d times, want 1", got)
	}
}

// TestRunResilient_PublishesBeforeLogging: RunResilient reports a run's
// outcome before it logs anything, so a slog handler that panics or Goexits
// cannot leave its caller waiting forever.
func TestRunResilient_PublishesBeforeLogging(t *testing.T) {
	for exitName, exit := range hostileExits {
		t.Run(exitName, func(t *testing.T) {
			// The diagnostic is submitted after the outcome is published:
			// wait for it, so a later test does not receive it.
			awaitIdle(t, math.MaxInt)
			baseline := runtime.NumGoroutine()
			installHostileLogger(t, exit)
			done := make(chan struct{})
			go func() {
				defer close(done)
				first := true
				RunResilient(func() {
					if first {
						first = false
						panic("fn panicked")
					}
				})
			}()
			await(t, done, "RunResilient never returned: its diagnostic ran before the outcome was published")
			awaitIdle(t, baseline)
		})
	}
}

// TestRunResilient_ResumesAfterGoexit: a run ended by runtime.Goexit is run
// again until it returns normally.
func TestRunResilient_ResumesAfterGoexit(t *testing.T) {
	// The diagnostic is submitted after the outcome is published: wait for
	// it, so a later test does not receive it.
	awaitIdle(t, math.MaxInt)
	baseline := runtime.NumGoroutine()
	var runs atomic.Int32
	RunResilient(func() {
		if runs.Add(1) == 1 {
			runtime.Goexit()
		}
	})
	if got := runs.Load(); got != 2 {
		t.Fatalf("fn ran %d times, want 2", got)
	}
	awaitIdle(t, baseline)
}

// TestRunEach_IsolatesEveryCall: a call that panics or calls runtime.Goexit
// ends only itself — every other call runs, in order, exactly once — and the
// caller is not ended.
func TestRunEach_IsolatesEveryCall(t *testing.T) {
	for exitName, exit := range hostileExits {
		t.Run(exitName, func(t *testing.T) {
			// Records earlier tests left queued go to their own handlers
			// first; the subtest then waits for its own goroutines, the
			// caller below and the diagnostics worker, to end.
			awaitIdle(t, math.MaxInt)
			baseline := runtime.NumGoroutine()
			defer awaitIdle(t, baseline)
			var order []int
			done := make(chan struct{})
			go func() {
				defer close(done)
				RunEach(4, func(i int) {
					order = append(order, i)
					if i == 0 || i == 2 {
						exit()
					}
				})
			}()
			await(t, done, "RunEach never returned")
			if len(order) != 4 || order[0] != 0 || order[1] != 1 || order[2] != 2 || order[3] != 3 {
				t.Fatalf("calls ran as %v, want [0 1 2 3]", order)
			}
		})
	}
}

// recordingHandler is a slog handler that keeps every record it is given as
// its message followed by its attributes' values.
type recordingHandler struct {
	mu      *sync.Mutex
	records *[]string
}

func (h recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h recordingHandler) Handle(_ context.Context, r slog.Record) error {
	line := r.Message
	r.Attrs(func(a slog.Attr) bool {
		line += " " + a.Value.String()
		return true
	})
	h.mu.Lock()
	*h.records = append(*h.records, line)
	h.mu.Unlock()
	return nil
}
func (h recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h recordingHandler) WithGroup(string) slog.Handler      { return h }

// TestRunEachQuiet_ReportsNothing: the calls are isolated from each other and
// from the caller as RunEach does it, and no call gives a contained diagnostic,
// however it ends.
func TestRunEachQuiet_ReportsNothing(t *testing.T) {
	for exitName, exit := range hostileExits {
		t.Run(exitName, func(t *testing.T) {
			// Records earlier tests left queued go to their own handlers first.
			awaitIdle(t, math.MaxInt)
			baseline := runtime.NumGoroutine()
			var mu sync.Mutex
			var records []string
			prev := slog.Default()
			slog.SetDefault(slog.New(recordingHandler{mu: &mu, records: &records}))
			t.Cleanup(func() { slog.SetDefault(prev) })
			dropped := DiagnosticsDropped()

			const calls = 2 * DiagnosticQueueCapacity
			var order []int
			done := make(chan struct{})
			go func() {
				defer close(done)
				RunEachQuiet(calls, func(i int) {
					order = append(order, i)
					if i%2 == 0 {
						exit()
					}
				})
			}()
			await(t, done, "RunEachQuiet never returned")
			if len(order) != calls || !slices.IsSorted(order) {
				t.Errorf("%d calls ran, in order %v; want %d, each once and in order", len(order), slices.IsSorted(order), calls)
			}
			// A diagnostic is written by its worker, which ends when its queue
			// is empty.
			awaitIdle(t, baseline)
			mu.Lock()
			defer mu.Unlock()
			if len(records) != 0 || DiagnosticsDropped() != dropped {
				t.Errorf("%d records and %d dropped, want none", len(records), DiagnosticsDropped()-dropped)
			}
		})
	}
}

// TestRunEach_ReportsGoexit: a callback that calls runtime.Goexit ends only
// itself, every other callback runs, and the run gives exactly one contained
// diagnostic, which names ErrGoexit, as a panic gives one naming its value.
func TestRunEach_ReportsGoexit(t *testing.T) {
	// Records earlier tests left queued go to their own handlers first.
	awaitIdle(t, math.MaxInt)
	baseline := runtime.NumGoroutine()
	var mu sync.Mutex
	var records []string
	prev := slog.Default()
	slog.SetDefault(slog.New(recordingHandler{mu: &mu, records: &records}))
	t.Cleanup(func() { slog.SetDefault(prev) })

	var order []int
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunEach(3, func(i int) {
			order = append(order, i)
			if i == 1 {
				runtime.Goexit()
			}
		})
	}()
	await(t, done, "RunEach never returned")
	if fmt.Sprint(order) != "[0 1 2]" {
		t.Fatalf("calls ran as %v, want [0 1 2]", order)
	}
	// The record is written by the contained-diagnostics worker, after
	// RunEach returns: poll for it, then let the worker drain so that a
	// second record would be seen too.
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		mu.Lock()
		n := len(records)
		mu.Unlock()
		if n > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("no record of the Goexit within five seconds")
		case <-tick.C:
		}
	}
	awaitIdle(t, baseline)
	mu.Lock()
	defer mu.Unlock()
	if len(records) != 1 {
		t.Fatalf("records %q, want exactly one naming ErrGoexit", records)
	}
	if !strings.Contains(records[0], ErrGoexit.Error()) {
		t.Fatalf("record %q does not name ErrGoexit", records[0])
	}
	// docs/observability/engineering.md catalogues this message.
	if msg := "user code ended a resilient run; resuming it"; !strings.HasPrefix(records[0], msg) {
		t.Fatalf("record %q does not start with %q", records[0], msg)
	}
}
