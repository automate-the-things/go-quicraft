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
	"context"
	"log/slog"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/internal/supervise"
)

// alwaysPanickingCollector panics on every method of both interfaces: each
// promoted method is called on a nil interface. A method added to either
// interface later is covered without an edit here.
type alwaysPanickingCollector struct {
	MetricsCollector
	LogMemoryMetrics
}

// collectorPanicLogs counts the log records about a panic in one collector
// method. Records of anything else the process logs are ignored.
type collectorPanicLogs struct {
	op      string
	records *atomic.Int32
}

func (l collectorPanicLogs) Enabled(context.Context, slog.Level) bool { return true }
func (l collectorPanicLogs) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "op" && a.Value.String() == l.op {
			l.records.Add(1)
			return false
		}
		return true
	})
	return nil
}
func (l collectorPanicLogs) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l collectorPanicLogs) WithGroup(string) slog.Handler      { return l }

// drainCollectorPanicLogs returns when every record submitted so far has been
// logged. The wrapper logs through a worker that runs records in order.
func drainCollectorPanicLogs(t *testing.T) {
	t.Helper()
	drained := make(chan struct{})
	supervise.LogContained(func() { close(drained) })
	select {
	case <-drained:
	case <-time.After(10 * time.Second):
		t.Fatal("the contained log records were not all handled within 10s")
	}
}

// TestSafeMetricsCollector_EveryMethodContainsPanic calls every method of the
// wrapper over a collector that always panics. The methods are listed by
// reflection, so one added without the guard fails here.
func TestSafeMetricsCollector_EveryMethodContainsPanic(t *testing.T) {
	installDefaultLogger(t, slog.DiscardHandler)
	safe := &safeMetricsCollector{inner: alwaysPanickingCollector{}}
	wrapper := reflect.ValueOf(safe)

	var called uint64
	for i := range wrapper.NumMethod() {
		name := wrapper.Type().Method(i).Name
		if name == "PanicCount" {
			continue // the wrapper's own accessor: it calls no collector
		}
		method := wrapper.Method(i)
		args := make([]reflect.Value, method.Type().NumIn())
		for j := range args {
			args[j] = reflect.Zero(method.Type().In(j))
		}
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s let the collector's panic escape: %v", name, r)
				}
			}()
			method.Call(args)
		}()
		called++
		if got := safe.PanicCount(); got != called {
			t.Fatalf("PanicCount = %d after %s, call %d, want one panic counted per call", got, name, called)
		}
	}

	want := reflect.TypeFor[MetricsCollector]().NumMethod() + reflect.TypeFor[LogMemoryMetrics]().NumMethod()
	if called != uint64(want) {
		t.Fatalf("called %d wrapper methods, want the %d of the wrapped interfaces", called, want)
	}
}

// TestSafeMetricsCollector_LogsOnPowersOfTwoAndContainsHandlerPanic: a
// collector that panics on every call is logged on the 1st, 2nd, 4th and 8th
// panic only, and a log handler that panics in turn does not reach the caller.
func TestSafeMetricsCollector_LogsOnPowersOfTwoAndContainsHandlerPanic(t *testing.T) {
	t.Run("powers of two", func(t *testing.T) {
		var records atomic.Int32
		drainCollectorPanicLogs(t)
		installDefaultLogger(t, collectorPanicLogs{op: "IncElection", records: &records})
		safe := &safeMetricsCollector{inner: alwaysPanickingCollector{}}
		for range 9 {
			safe.IncElection(1)
		}
		if got := safe.PanicCount(); got != 9 {
			t.Errorf("PanicCount = %d, want 9", got)
		}
		drainCollectorPanicLogs(t)
		if got := records.Load(); got != 4 {
			t.Errorf("9 panics gave %d log records, want 4", got)
		}
	})

	t.Run("panicking log handler", func(t *testing.T) {
		var handled atomic.Int32
		drainCollectorPanicLogs(t)
		installDefaultLogger(t, exitingLogHandler{exit: func() {
			handled.Add(1)
			panic("slog handler panicked")
		}})
		safe := &safeMetricsCollector{inner: alwaysPanickingCollector{}}
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("the log handler's panic reached the caller: %v", r)
				}
			}()
			safe.IncElection(1)
		}()
		drainCollectorPanicLogs(t)
		if handled.Load() == 0 {
			t.Error("the log handler was never called")
		}
		if got := safe.PanicCount(); got != 1 {
			t.Errorf("PanicCount = %d, want 1", got)
		}
	})
}
