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

package waldb

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"testing"
)

// checkCallbackExit takes a monitor whose first full callback ends with exit
// through a recovery and a second full sample. first runs the sample that
// calls exit and returns when that sample has ended; firstEvents is what has
// run by then. A callback of the first sample that has not run by then must run
// at the next sample, before that sample's own callbacks.
func checkCallbackExit(t *testing.T, exit func(), firstEvents []string, first func(sample func())) {
	t.Helper()
	usage := &scriptedUsage{}
	var events []string
	exited := false
	dm := NewDiskMonitor("/fake", 100,
		WithCheckEvery(1),
		WithFullPercent(0.90),
		WithOnFull(func(used, _ uint64) {
			events = append(events, fmt.Sprintf("full %d", used))
			if !exited {
				exited = true
				exit()
			}
		}),
		WithOnRecovery(func(used, _ uint64) { events = append(events, fmt.Sprintf("recovery %d", used)) }),
		WithOnSample(func(s DiskSample) func() {
			return func() { events = append(events, fmt.Sprintf("published %d", s.Used)) }
		}),
		WithDiskUsageFunc(usage.query),
	)

	usage.used = 95
	returned := false
	first(func() {
		err := dm.MaybeCheck()
		returned = true
		t.Errorf("MaybeCheck returned %v from a callback that ended its goroutine", err)
	})
	if returned {
		return
	}
	if !slices.Equal(events, firstEvents) {
		t.Fatalf("callbacks of the first sample = %q, want %q", events, firstEvents)
	}

	usage.used = 10
	if err := dm.MaybeCheck(); err != nil {
		t.Fatalf("MaybeCheck at 10%% = %v, want nil", err)
	}
	if want := []string{"full 95", "published 95", "recovery 10", "published 10"}; !slices.Equal(events, want) {
		t.Fatalf("callbacks after the sample at 10%% = %q, want %q", events, want)
	}
	usage.used = 96
	if err := dm.MaybeCheck(); !errors.Is(err, ErrDiskFull) {
		t.Fatalf("MaybeCheck at 96%% = %v, want ErrDiskFull", err)
	}
	want := []string{"full 95", "published 95", "recovery 10", "published 10", "full 96", "published 96"}
	if !slices.Equal(events, want) {
		t.Fatalf("callbacks = %q, want %q", events, want)
	}
}

// TestDiskMonitorCallbackGoexitDoesNotWedgeDrain checks that the callbacks
// after one that called runtime.Goexit still run, in sample order, the ones of
// its own sample without another sample.
func TestDiskMonitorCallbackGoexitDoesNotWedgeDrain(t *testing.T) {
	checkCallbackExit(t, runtime.Goexit, []string{"full 95", "published 95"}, func(sample func()) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			sample()
		}()
		<-done
	})
}

// TestDiskMonitorPanickingCallbackDoesNotWedgeDrain checks that the panic of a
// callback reaches the caller of the sample with its own value, and that the
// later callbacks still run, in sample order.
func TestDiskMonitorPanickingCallbackDoesNotWedgeDrain(t *testing.T) {
	boom := errors.New("full callback failed")
	checkCallbackExit(t, func() { panic(boom) }, []string{"full 95"}, func(sample func()) {
		defer func() {
			if r := recover(); r != boom {
				t.Errorf("recovered %v, want the callback's panic value %v", r, boom)
			}
		}()
		sample()
	})
}

// TestDiskMonitorNilPanicReachesCaller checks that a callback's panic(nil)
// reaches the caller of the sample also with GODEBUG=panicnil=1, where recover
// returns nil for it as it does for runtime.Goexit.
func TestDiskMonitorNilPanicReachesCaller(t *testing.T) {
	t.Setenv("GODEBUG", "panicnil=1")
	checkCallbackExit(t, func() { panic(nil) }, []string{"full 95"}, func(sample func()) {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("recovered %v, want the callback's nil panic value", r)
			}
		}()
		sample()
	})
}

// TestDiskMonitorPanicDuringGoexitReachesCaller checks that the panic of a
// callback whose goroutine is already ending by runtime.Goexit reaches the
// caller of the sample with its own value.
func TestDiskMonitorPanicDuringGoexitReachesCaller(t *testing.T) {
	boom := errors.New("deferred call of the full callback failed")
	exit := func() {
		defer func() { panic(boom) }()
		runtime.Goexit()
	}
	checkCallbackExit(t, exit, []string{"full 95"}, func(sample func()) {
		done := make(chan struct{})
		go func() {
			defer close(done)
			defer func() {
				if r := recover(); r != boom {
					t.Errorf("recovered %v, want the callback's panic value %v", r, boom)
				}
			}()
			sample()
		}()
		<-done
	})
}

// checkFreedInCallback takes one full sample whose full callback frees the
// space, samples again with ForceCheck and calls runtime.Goexit. recovery and
// published end the callbacks they are named after. It returns the monitor, the
// callbacks that ran by the time the goroutine of the sample had ended, and the
// value recovered there.
func checkFreedInCallback(t *testing.T, recovery, published func()) (*DiskMonitor, *[]string, any) {
	t.Helper()
	usage := &scriptedUsage{used: 95}
	events := &[]string{}
	record := func(name string, used uint64) { *events = append(*events, fmt.Sprintf("%s %d", name, used)) }
	var dm *DiskMonitor
	dm = NewDiskMonitor("/fake", 100,
		WithCheckEvery(1),
		WithFullPercent(0.90),
		WithOnFull(func(used, _ uint64) {
			record("full", used)
			usage.used = 10
			if err := dm.ForceCheck(); err != nil {
				t.Errorf("ForceCheck after the space was freed = %v, want nil", err)
			}
			runtime.Goexit()
		}),
		WithOnRecovery(func(used, _ uint64) {
			record("recovery", used)
			recovery()
		}),
		WithOnSample(func(s DiskSample) func() {
			return func() {
				record("published", s.Used)
				published()
			}
		}),
		WithDiskUsageFunc(usage.query),
	)

	var recovered any
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { recovered = recover() }()
		err := dm.MaybeCheck()
		t.Errorf("MaybeCheck returned %v from a callback that ended its goroutine", err)
	}()
	<-done
	return dm, events, recovered
}

// TestDiskMonitorGoexitRunsQueuedCallbacks checks that the callbacks queued
// behind one that called runtime.Goexit run in sample order without another
// sample, also when they end the same way.
func TestDiskMonitorGoexitRunsQueuedCallbacks(t *testing.T) {
	for name, end := range map[string]func(){
		"one":   func() {},
		"every": runtime.Goexit,
	} {
		t.Run(name, func(t *testing.T) {
			_, events, recovered := checkFreedInCallback(t, end, end)
			if recovered != nil {
				t.Errorf("recovered %v, want no panic", recovered)
			}
			want := []string{"full 95", "published 95", "recovery 10", "published 10"}
			if !slices.Equal(*events, want) {
				t.Fatalf("callbacks without another sample = %q, want %q", *events, want)
			}
		})
	}
}

// TestDiskMonitorPanicAfterGoexitReachesCaller checks that the panic of a
// callback queued behind one that called runtime.Goexit reaches the caller that
// runs the drain, and that the callback behind it runs at the next sample.
func TestDiskMonitorPanicAfterGoexitReachesCaller(t *testing.T) {
	boom := errors.New("recovery callback failed")
	dm, events, recovered := checkFreedInCallback(t, func() { panic(boom) }, func() {})
	if recovered != boom {
		t.Errorf("recovered %v, want the callback's panic value %v", recovered, boom)
	}
	want := []string{"full 95", "published 95", "recovery 10"}
	if !slices.Equal(*events, want) {
		t.Fatalf("callbacks up to the panic = %q, want %q", *events, want)
	}
	if err := dm.ForceCheck(); err != nil {
		t.Fatalf("ForceCheck after the panic = %v, want nil", err)
	}
	want = append(want, "published 10", "published 10")
	if !slices.Equal(*events, want) {
		t.Fatalf("callbacks after the next sample = %q, want %q", *events, want)
	}
}
