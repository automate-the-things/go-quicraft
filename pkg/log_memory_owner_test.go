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
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// closingCollector closes another host from inside its log-memory setter.
type closingCollector struct {
	NoOpMetricsCollector
	other *Host
	once  sync.Once
	err   error
}

func (c *closingCollector) SetLogMemorySource(func() uint64) {
	c.once.Do(func() { c.err = c.other.Close() })
}

// TestNewHost_LogMemorySetterClosingAnotherHostDoesNotDeadlock: an embedder
// setter that synchronously closes another host, which uses a different
// collector, must not wait on a lock the installing host holds: the closed
// host has to release its LogDB and directory lock, and the new host has to
// finish starting (#1559).
func TestNewHost_LogMemorySetterClosingAnotherHostDoesNotDeadlock(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	other, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 1111}), WithoutTransport(), WithoutEncryption(), WithMetrics(prom))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	closer := &closingCollector{other: other}
	cfg := testHostConfig(t)
	type result struct {
		h   *Host
		err error
	}
	done := make(chan result, 1)
	go func() {
		h, err := NewHost(cfg, WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 2222}), WithoutTransport(), WithoutEncryption(), WithMetrics(closer))
		done <- result{h, err}
	}()
	var r result
	select {
	case r = <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("NewHost did not finish: the setter's Close of another host deadlocked")
	}
	if r.err != nil {
		t.Fatalf("NewHost: %v", r.err)
	}
	if closer.err != nil {
		t.Fatalf("Close from the setter: %v", closer.err)
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge of the closed host = %d, want 0", got)
	}
	if err := r.h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestHostClose_SampledWrappersShareOwnership: two sampling wrappers around
// one Prometheus collector write the same gauge. Closing the older host must
// leave the gauge on the newer host, and closing that one makes it read 0
// (#1559; reporting slice of the log-memory-bounds row, docs/SPEC.md).
func TestHostClose_SampledWrappersShareOwnership(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	open := func(total uint64) *Host {
		t.Helper()
		h, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: total}), WithoutTransport(), WithoutEncryption(), WithMetrics(NewSampledMetricsCollector(prom, 10)))
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		return h
	}
	older := open(1111)
	newer := open(2222)
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge = %d, want the newer host's 2222", got)
	}
	if err := older.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing the older host through its own wrapper = %d, want the newer host's 2222", got)
	}
	if err := newer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge after closing the newer host = %d, want 0", got)
	}
}

// goexitInstallCollector forwards to a Prometheus collector, but once armed
// calls runtime.Goexit from an install before it forwards it, so the
// collector keeps the running host's callback.
type goexitInstallCollector struct {
	*PrometheusMetricsCollector
	armed atomic.Bool
}

func (c *goexitInstallCollector) SetLogMemorySource(src func() uint64) {
	if src != nil && c.armed.Load() {
		runtime.Goexit()
	}
	c.PrometheusMetricsCollector.SetLogMemorySource(src)
}

// TestNewHost_LogMemoryAttachGoexitKeepsRunningHostsGauge: a startup whose
// setter exits before installing its callback must not clear the callback of
// the host already running on the same collector (#1559).
func TestNewHost_LogMemoryAttachGoexitKeepsRunningHostsGauge(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	collector := &goexitInstallCollector{PrometheusMetricsCollector: prom}
	running, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 1111}), WithoutTransport(), WithoutEncryption(), WithMetrics(collector))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 1111 {
		t.Fatalf("gauge = %d, want the running host's 1111", got)
	}

	collector.armed.Store(true)
	cfg := testHostConfig(t)
	done := make(chan bool, 1)
	go func() {
		returned := false
		defer func() { done <- returned }()
		h, err := NewHost(cfg, WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 2222}), WithoutTransport(), WithoutEncryption(), WithMetrics(collector))
		if err == nil {
			h.Close()
		}
		returned = true
	}()
	select {
	case returned := <-done:
		if returned {
			t.Fatal("NewHost returned although the install callback called runtime.Goexit")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("NewHost did not finish")
	}
	collector.armed.Store(false)

	if got := logMemoryGauge(t, prom); got != 1111 {
		t.Fatalf("gauge after a failed startup = %d, want the running host's 1111", got)
	}
	if err := running.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge after closing the running host = %d, want 0", got)
	}
}
