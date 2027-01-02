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
// calls exit and returns when that sample has ended. The function WithOnSample
// returned for the first sample is still queued then: it must run at the next
// sample, before that sample's own callbacks.
func checkCallbackExit(t *testing.T, exit func(), first func(sample func())) {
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
	if want := []string{"full 95"}; !slices.Equal(events, want) {
		t.Fatalf("callbacks of the first sample = %q, want %q", events, want)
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
// after one that called runtime.Goexit still run, in sample order.
func TestDiskMonitorCallbackGoexitDoesNotWedgeDrain(t *testing.T) {
	checkCallbackExit(t, runtime.Goexit, func(sample func()) {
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
	checkCallbackExit(t, func() { panic(boom) }, func(sample func()) {
		defer func() {
			if r := recover(); r != boom {
				t.Errorf("recovered %v, want the callback's panic value %v", r, boom)
			}
		}()
		sample()
	})
}
