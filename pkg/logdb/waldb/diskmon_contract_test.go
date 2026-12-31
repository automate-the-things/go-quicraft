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
	"slices"
	"testing"
)

// scriptedUsage is a disk usage source a test sets between samples. The
// monitor calls it on the test's goroutine.
type scriptedUsage struct {
	used    uint64
	err     error
	queries int
}

func (u *scriptedUsage) query(string) (uint64, error) {
	u.queries++
	return u.used, u.err
}

// TestDiskMonitorFullBypassesThrottle pins that every check samples the disk
// while the monitor is full, so no write is let through unchecked, and that
// the throttle is back once the disk has room.
func TestDiskMonitorFullBypassesThrottle(t *testing.T) {
	const every = 100
	usage := &scriptedUsage{used: 96}
	dm := NewDiskMonitor("/fake", 100, WithCheckEvery(every), WithDiskUsageFunc(usage.query))

	check := func(want error, wantQueries int) {
		t.Helper()
		before := usage.queries
		if err := dm.MaybeCheck(); !errors.Is(err, want) {
			t.Fatalf("check %d = %v, want %v", dm.WriteCount(), err, want)
		}
		if got := usage.queries - before; got != wantQueries {
			t.Fatalf("check %d queried the usage %d times, want %d", dm.WriteCount(), got, wantQueries)
		}
	}

	if err := dm.ForceCheck(); !errors.Is(err, ErrDiskFull) {
		t.Fatalf("ForceCheck at 96%% = %v, want ErrDiskFull", err)
	}
	for range 5 {
		check(ErrDiskFull, 1)
	}
	usage.used = 50
	check(nil, 1) // the sample that sees the recovery
	for dm.WriteCount() < every-1 {
		check(nil, 0)
	}
	check(nil, 1)
	check(nil, 0)
}

// TestDiskMonitorOnSampleContract pins WithOnSample: one call per successful
// sample, with a rising Seq and the state of that sample, whose returned
// function runs after the sample's other callbacks. A failed query is no
// sample.
func TestDiskMonitorOnSampleContract(t *testing.T) {
	usage := &scriptedUsage{}
	var samples []DiskSample
	var events []string
	dm := NewDiskMonitor("/fake", 100, WithDiskUsageFunc(usage.query),
		WithOnFull(func(used, _ uint64) { events = append(events, fmt.Sprintf("full %d", used)) }),
		WithOnSample(func(s DiskSample) func() {
			samples = append(samples, s)
			events = append(events, fmt.Sprintf("sample %d", s.Used))
			return func() { events = append(events, fmt.Sprintf("published %d", s.Used)) }
		}))

	for _, step := range []struct {
		used uint64
		err  error
		want error
	}{
		{used: 50},
		{used: 96, want: ErrDiskFull},
		{used: 97, err: errors.New("simulated statfs failure")},
	} {
		usage.used, usage.err = step.used, step.err
		if err := dm.ForceCheck(); !errors.Is(err, step.want) {
			t.Fatalf("ForceCheck at %d%% (query error %v) = %v, want %v", step.used, step.err, err, step.want)
		}
	}

	if usage.queries != 3 {
		t.Fatalf("the usage was queried %d times, want 3", usage.queries)
	}
	if len(samples) != 2 {
		t.Fatalf("onSample calls = %+v, want one for each of the two successful samples", samples)
	}
	if samples[1].Seq <= samples[0].Seq {
		t.Fatalf("Seq went from %d to %d, want it to rise", samples[0].Seq, samples[1].Seq)
	}
	for i, want := range []DiskSample{
		{Seq: samples[0].Seq, Full: false, Used: 50, MaxBytes: 100},
		{Seq: samples[1].Seq, Full: true, Used: 96, MaxBytes: 100},
	} {
		if samples[i] != want {
			t.Fatalf("sample %d = %+v, want %+v", i, samples[i], want)
		}
	}
	want := []string{"sample 50", "published 50", "sample 96", "full 96", "published 96"}
	if !slices.Equal(events, want) {
		t.Fatalf("callback order = %q, want %q", events, want)
	}
}

// TestDiskMonitorUsageErrorKeepsFullState pins that a failed usage query does
// not refuse the write and does not count as a recovery either: the monitor
// stays full until a sample shows room.
func TestDiskMonitorUsageErrorKeepsFullState(t *testing.T) {
	usage := &scriptedUsage{used: 96}
	recoveries := 0
	dm := NewDiskMonitor("/fake", 100, WithDiskUsageFunc(usage.query),
		WithOnRecovery(func(_, _ uint64) { recoveries++ }))
	if err := dm.ForceCheck(); !errors.Is(err, ErrDiskFull) {
		t.Fatalf("ForceCheck at 96%% = %v, want ErrDiskFull", err)
	}

	usage.used, usage.err = 0, errors.New("simulated statfs failure")
	if err := dm.ForceCheck(); err != nil {
		t.Fatalf("ForceCheck with a failing query = %v, want nil", err)
	}
	if !dm.Full() {
		t.Fatal("a failed usage query cleared the full state")
	}
	if recoveries != 0 {
		t.Fatalf("a failed usage query ran the recovery callback %d times", recoveries)
	}

	usage.used, usage.err = 50, nil
	if err := dm.ForceCheck(); err != nil {
		t.Fatalf("ForceCheck at 50%% = %v, want nil", err)
	}
	if dm.Full() || recoveries != 1 {
		t.Fatalf("after a sample with room: Full = %v, recoveries = %d; want false and 1", dm.Full(), recoveries)
	}
}
