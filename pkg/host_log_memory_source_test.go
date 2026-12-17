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
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// TestHostClose_LogMemorySourceOwnedByInstallingHost: hosts sharing one
// collector each clear only the log-memory source they installed.
func TestHostClose_LogMemorySourceOwnedByInstallingHost(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	newHost := func(store logdb.LogDB) *Host {
		t.Helper()
		h, err := NewHost(testHostConfig(t), WithLogDB(store), WithoutTransport(), WithoutEncryption(), WithMetrics(prom))
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		return h
	}

	older := newHost(&fixedLogMemoryStore{LogDB: memdb.New(), total: 1111})
	newer := newHost(&fixedLogMemoryStore{LogDB: memdb.New(), total: 2222})
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge with two hosts = %d, want 2222 (the newer host's bytes)", got)
	}

	if err := older.Close(); err != nil {
		t.Fatalf("Close older: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing the older host = %d, want 2222: it cleared the newer host's source", got)
	}

	if _, ok := logdb.LogDB(&plainLogStore{}).(logdb.LogMemoryReporter); ok {
		t.Fatal("plainLogStore implements LogMemoryReporter: the case below would prove nothing")
	}
	plain := newHost(&plainLogStore{LogDB: memdb.New()})
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after a host without a reporter started = %d, want 2222", got)
	}
	if err := plain.Close(); err != nil {
		t.Fatalf("Close plain: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing a host without a reporter = %d, want 2222: it cleared a source it never installed", got)
	}

	if err := newer.Close(); err != nil {
		t.Fatalf("Close newer: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge after closing the owning host = %d, want 0", got)
	}
}

// faultingLogMemoryCollector holds the log-memory source the host installs.
// A fault set with failNextInstall runs at the next install, before the
// source is stored; onSet runs on every call, before anything else.
type faultingLogMemoryCollector struct {
	NoOpMetricsCollector
	mu    sync.Mutex
	src   func() uint64
	fault func()
	onSet func(src func() uint64)
}

func (c *faultingLogMemoryCollector) SetLogMemorySource(src func() uint64) {
	c.mu.Lock()
	hook := c.onSet
	var fault func()
	if src != nil {
		fault, c.fault = c.fault, nil
	}
	c.mu.Unlock()
	if hook != nil {
		hook(src)
	}
	if fault != nil {
		fault()
	}
	c.mu.Lock()
	c.src = src
	c.mu.Unlock()
}

func (c *faultingLogMemoryCollector) failNextInstall(fault func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fault = fault
}

// read returns the bytes the held source reports and whether one is held.
func (c *faultingLogMemoryCollector) read() (uint64, bool) {
	c.mu.Lock()
	src := c.src
	c.mu.Unlock()
	if src == nil {
		return 0, false
	}
	return src(), true
}

// openLogMemoryHost opens a host over a store reporting total bytes.
func openLogMemoryHost(t *testing.T, m MetricsCollector, total uint64) *Host {
	t.Helper()
	h, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: total}),
		WithoutTransport(), WithoutEncryption(), WithMetrics(m))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	return h
}

// within runs fn in a goroutine and fails the test if it does not return in
// time.
func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return: deadlock", what)
	}
}

// TestLogMemorySource_CallbackClosingAnotherHostDoesNotDeadlock: the
// collector is called outside the process-wide ownership lock, so a
// collector whose install or clear closes another host does not deadlock.
func TestLogMemorySource_CallbackClosingAnotherHostDoesNotDeadlock(t *testing.T) {
	first := openLogMemoryHost(t, &faultingLogMemoryCollector{}, 1111)
	second := openLogMemoryHost(t, &faultingLogMemoryCollector{}, 2222)

	var once sync.Once
	closing := &faultingLogMemoryCollector{}
	closing.onSet = func(src func() uint64) {
		if src != nil {
			once.Do(func() {
				if err := first.Close(); err != nil {
					t.Errorf("Close from the install callback: %v", err)
				}
			})
		}
	}
	var h *Host
	within(t, "NewHost with an install callback that closes another host", func() {
		var err error
		h, err = NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 3333}),
			WithoutTransport(), WithoutEncryption(), WithMetrics(closing))
		if err != nil {
			t.Errorf("NewHost: %v", err)
		}
	})
	if h == nil {
		t.FailNow()
	}
	if got, held := closing.read(); !held || got != 3333 {
		t.Fatalf("gauge = %d (held %v), want 3333", got, held)
	}

	closing.mu.Lock()
	closing.onSet = func(src func() uint64) {
		if src == nil {
			if err := second.Close(); err != nil {
				t.Errorf("Close from the clear callback: %v", err)
			}
		}
	}
	closing.mu.Unlock()
	within(t, "Close with a clear callback that closes another host", func() {
		if err := h.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	if _, held := closing.read(); held {
		t.Fatal("the closed host's source is still held")
	}
}

// TestLogMemorySource_OwnerIsTheCollectorUnderWrappers: two sampling wrappers
// of one Prometheus collector are one collector, so closing the older host
// keeps the newer host's gauge.
func TestLogMemorySource_OwnerIsTheCollectorUnderWrappers(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	older := openLogMemoryHost(t, NewSampledMetricsCollector(prom, 10), 1111)
	newer := openLogMemoryHost(t, NewSampledMetricsCollector(prom, 10), 2222)
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge = %d, want the newer host's 2222", got)
	}
	if err := older.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing the older host = %d, want 2222: it cleared the newer host's source", got)
	}
	if err := newer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge after closing the newer host = %d, want 0", got)
	}
}

// sharedSlot is the state behind a collector passed by value.
type sharedSlot struct {
	mu  sync.Mutex
	src func() uint64
}

// sliceValueCollector is a collector value that cannot be a map key: its
// copies share one slot.
type sliceValueCollector struct {
	NoOpMetricsCollector
	slot   *sharedSlot
	labels []string
}

func (c sliceValueCollector) SetLogMemorySource(src func() uint64) {
	c.slot.mu.Lock()
	defer c.slot.mu.Unlock()
	c.slot.src = src
}

// TestLogMemorySource_NonComparableCollectorSharedByHosts: one collector
// value that cannot be a map key, passed to two hosts, is one collector:
// closing the older host keeps the newer host's source, and closing the
// newer one clears it.
func TestLogMemorySource_NonComparableCollectorSharedByHosts(t *testing.T) {
	slot := &sharedSlot{}
	c := sliceValueCollector{slot: slot, labels: []string{"a"}}
	read := func() (uint64, bool) {
		slot.mu.Lock()
		src := slot.src
		slot.mu.Unlock()
		if src == nil {
			return 0, false
		}
		return src(), true
	}
	older := openLogMemoryHost(t, c, 1111)
	newer := openLogMemoryHost(t, c, 2222)
	if err := older.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got, held := read(); !held || got != 2222 {
		t.Fatalf("after closing the older host the gauge = %d (held %v), want 2222", got, held)
	}
	if err := newer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, held := read(); held {
		t.Fatal("after closing both hosts the collector still holds a source")
	}
}

// TestLogMemorySource_PanickingInstallDoesNotTakeOwnership: a setter that
// panicked installed nothing, so the host that held the gauge keeps it and
// closing the failed installer leaves it alone.
func TestLogMemorySource_PanickingInstallDoesNotTakeOwnership(t *testing.T) {
	c := &faultingLogMemoryCollector{}
	owner := openLogMemoryHost(t, c, 1111)
	c.failNextInstall(func() { panic("install refused") })
	failed := openLogMemoryHost(t, c, 2222)
	if got, held := c.read(); !held || got != 1111 {
		t.Fatalf("after the panicking install the gauge = %d (held %v), want the owner's 1111", got, held)
	}
	if err := failed.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got, held := c.read(); !held || got != 1111 {
		t.Fatalf("after closing the host whose install panicked the gauge = %d (held %v), want 1111", got, held)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, held := c.read(); held {
		t.Fatal("after closing the owner the collector still holds a source")
	}
}

// TestLogMemorySource_GoexitInstallDoesNotTakeOwnership: an install that ends
// in runtime.Goexit before it replaced the callback never becomes the owner:
// the failed NewHost's cleanup leaves the owner's source in place.
func TestLogMemorySource_GoexitInstallDoesNotTakeOwnership(t *testing.T) {
	c := &faultingLogMemoryCollector{}
	owner := openLogMemoryHost(t, c, 1111)
	c.failNextInstall(runtime.Goexit)
	done := make(chan bool, 1)
	go func() {
		returned := false
		defer func() { done <- returned }()
		h, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 2222}),
			WithoutTransport(), WithoutEncryption(), WithMetrics(c))
		if err == nil {
			h.Close()
		}
		returned = true
	}()
	select {
	case returned := <-done:
		if returned {
			t.Fatal("NewHost returned although the install called runtime.Goexit")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("NewHost did not finish")
	}
	if got, held := c.read(); !held || got != 1111 {
		t.Fatalf("after the failed install the gauge = %d (held %v), want the owner's 1111", got, held)
	}
	if err := owner.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, held := c.read(); held {
		t.Fatal("after closing the owner the collector still holds a source")
	}
}
