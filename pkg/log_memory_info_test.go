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
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb"
)

// logMemoryGauge reads quicraft_logdb_memory_bytes from the collector's
// registry, failing the test when the metric is absent.
func logMemoryGauge(t *testing.T, c *PrometheusMetricsCollector) uint64 {
	t.Helper()
	families, err := c.Registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, f := range families {
		if f.GetName() != "quicraft_logdb_memory_bytes" {
			continue
		}
		ms := f.GetMetric()
		if len(ms) != 1 {
			t.Fatalf("quicraft_logdb_memory_bytes has %d series, want 1", len(ms))
		}
		return uint64(ms[0].GetGauge().GetValue())
	}
	t.Fatal("quicraft_logdb_memory_bytes not registered")
	return 0
}

func TestShardInfo_LogMemoryReportsHeldEntries(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	h := newMetricsLifecycleHost(t, prom)
	const shardID = 91
	// A second replica on the host holds more bytes, so the host total
	// differs from the replica's own and ShardInfo cannot pass by
	// reporting the total.
	const otherShardID = 95
	startLifecycleShard(t, h, shardID)
	startLifecycleShard(t, h, otherShardID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := h.SyncPropose(ctx, shardID, make([]byte, 512)); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	if _, err := h.SyncPropose(ctx, otherShardID, make([]byte, 2048)); err != nil {
		t.Fatalf("SyncPropose (shard %d): %v", otherShardID, err)
	}

	info, err := h.ShardInfo(shardID)
	if err != nil {
		t.Fatalf("ShardInfo: %v", err)
	}
	if info.LogMemory < 512+68 {
		t.Fatalf("ShardInfo.LogMemory = %d, want at least %d", info.LogMemory, 512+68)
	}
	rep, ok := h.logdb.(logdb.LogMemoryReporter)
	if !ok {
		t.Fatalf("%T does not implement logdb.LogMemoryReporter", h.logdb)
	}
	if want := rep.LogMemory(shardID, 1); info.LogMemory != want {
		t.Fatalf("ShardInfo.LogMemory = %d, store reports %d", info.LogMemory, want)
	}
	other := rep.LogMemory(otherShardID, 1)
	if other == 0 {
		t.Fatalf("store reports 0 bytes for shard %d", otherShardID)
	}
	if total := rep.TotalLogMemory(); info.LogMemory >= total || info.LogMemory+other > total {
		t.Fatalf("ShardInfo.LogMemory = %d, shard %d holds %d, host total %d: want the replica's own bytes",
			info.LogMemory, otherShardID, other, total)
	}
	if got, want := logMemoryGauge(t, prom), rep.TotalLogMemory(); got != want || got == 0 {
		t.Fatalf("quicraft_logdb_memory_bytes = %d, store total %d", got, want)
	}
}

func TestPrometheusLogMemoryGauge_ReadsSourceAtScrape(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge without a source = %d, want 0", got)
	}
	var v uint64 = 4096
	var lm LogMemoryMetrics = prom
	lm.SetLogMemorySource(func() uint64 { return v })
	if got := logMemoryGauge(t, prom); got != 4096 {
		t.Fatalf("gauge = %d, want 4096", got)
	}
	v = 100
	if got := logMemoryGauge(t, prom); got != 100 {
		t.Fatalf("gauge after change = %d, want 100", got)
	}
}

// panickingLogMemoryCollector panics from SetLogMemorySource.
type panickingLogMemoryCollector struct {
	NoOpMetricsCollector
}

func (panickingLogMemoryCollector) SetLogMemorySource(func() uint64) {
	panic("collector failure")
}

func TestSafeMetricsCollector_ForwardsSetLogMemorySource(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	wrapped := newSafeMetricsCollector(prom)
	lm, ok := wrapped.(LogMemoryMetrics)
	if !ok {
		t.Fatalf("%T does not implement LogMemoryMetrics", wrapped)
	}
	lm.SetLogMemorySource(func() uint64 { return 777 })
	if got := logMemoryGauge(t, prom); got != 777 {
		t.Fatalf("gauge through the wrapper = %d, want 777", got)
	}

	// An inner collector without the interface: the forward is a no-op.
	plain := newSafeMetricsCollector(&lifecycleCollector{})
	plain.(LogMemoryMetrics).SetLogMemorySource(func() uint64 { return 1 })

	// A panicking inner collector is contained and counted.
	bad := newSafeMetricsCollector(panickingLogMemoryCollector{}).(*safeMetricsCollector)
	bad.SetLogMemorySource(func() uint64 { return 1 })
	if bad.PanicCount() != 1 {
		t.Fatalf("PanicCount = %d, want 1", bad.PanicCount())
	}
}

// TestSampledMetricsCollector_ReportsLogMemory covers the documented setup
// WithMetrics(NewSampledMetricsCollector(prom, n)): the sampling wrapper must
// pass the log-memory source through, or quicraft_logdb_memory_bytes stays 0.
func TestSampledMetricsCollector_ReportsLogMemory(t *testing.T) {
	prom := NewPrometheusMetricsCollector()
	sampled := NewSampledMetricsCollector(prom, 100)
	var c MetricsCollector = sampled
	lm, ok := c.(LogMemoryMetrics)
	if !ok {
		t.Fatalf("%T does not implement LogMemoryMetrics", sampled)
	}
	lm.SetLogMemorySource(func() uint64 { return 321 })
	if got := logMemoryGauge(t, prom); got != 321 {
		t.Fatalf("gauge through the sampling wrapper = %d, want 321", got)
	}
	lm.SetLogMemorySource(nil)
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge after a nil source = %d, want 0", got)
	}

	// An inner collector without the interface: the forward is a no-op.
	NewSampledMetricsCollector(&lifecycleCollector{}, 10).SetLogMemorySource(func() uint64 { return 1 })

	// The host gauge, end to end, with the sampled collector installed.
	h := newMetricsLifecycleHost(t, NewSampledMetricsCollector(prom, 100))
	const shardID = 92
	startLifecycleShard(t, h, shardID)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := h.SyncPropose(ctx, shardID, make([]byte, 256)); err != nil {
		t.Fatalf("SyncPropose: %v", err)
	}
	rep, ok := h.logdb.(logdb.LogMemoryReporter)
	if !ok {
		t.Fatalf("%T does not implement logdb.LogMemoryReporter", h.logdb)
	}
	if got, want := logMemoryGauge(t, prom), rep.TotalLogMemory(); got != want || got == 0 {
		t.Fatalf("quicraft_logdb_memory_bytes (sampled) = %d, store total %d", got, want)
	}
}

// logMemorySourceRecorder records every source the host hands it.
type logMemorySourceRecorder struct {
	NoOpMetricsCollector
	mu      sync.Mutex
	sources []func() uint64
}

func (r *logMemorySourceRecorder) SetLogMemorySource(total func() uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sources = append(r.sources, total)
}

func (r *logMemorySourceRecorder) last() (func() uint64, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.sources) == 0 {
		return nil, 0
	}
	return r.sources[len(r.sources)-1], len(r.sources)
}

// TestHostClose_DetachesLogMemorySource: a closed host must not keep its log
// store reachable through the metrics collector, and its gauge must read 0.
func TestHostClose_DetachesLogMemorySource(t *testing.T) {
	rec := &logMemorySourceRecorder{}
	h, err := NewHost(testHostConfig(t), WithLogDB(&fixedLogMemoryStore{LogDB: memdb.New(), total: 4242}), WithoutTransport(), WithoutEncryption(), WithMetrics(rec))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	if src, _ := rec.last(); src == nil || src() != 4242 {
		t.Fatal("a running host installed no log-memory source reading its store")
	}
	_, n := rec.last()
	if err := h.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	src, _ := rec.last()
	if got := src(); got != 0 {
		t.Fatalf("after Close the collector's source reads %d, want 0", got)
	}
	if _, after := rec.last(); after != n {
		t.Fatalf("Close called the collector's setter (%d calls, want %d): a clear can land after a newer host's install", after, n)
	}

	// The Prometheus gauge, over a store whose total stays non-zero after
	// Close: the gauge reads 0 only if Close released the host's callback.
	prom := NewPrometheusMetricsCollector()
	store := &fixedLogMemoryStore{LogDB: memdb.New(), total: 4242}
	h2, err := NewHost(testHostConfig(t), WithLogDB(store), WithoutTransport(), WithoutEncryption(), WithMetrics(prom))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 4242 {
		t.Fatalf("gauge of a running host = %d, want 4242", got)
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if store.TotalLogMemory() == 0 {
		t.Fatal("the fixed store's total dropped to 0: the assertion below would prove nothing")
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge of a closed host = %d, want 0: the collector still reads the host's store", got)
	}
}

// plainLogStore is a log store that does not report log memory.
type plainLogStore struct {
	logdb.LogDB
}

// TestHostClose_SharedCollectorKeepsOtherHostsSource: hosts sharing one
// collector each clear only the source they installed. Closing an older host,
// or a host whose LogDB reports no log memory, leaves the gauge on the host
// whose source the collector holds.
func TestHostClose_SharedCollectorKeepsOtherHostsSource(t *testing.T) {
	if _, ok := any(plainLogStore{}).(logdb.LogMemoryReporter); ok {
		t.Fatal("plainLogStore reports log memory: the test proves nothing")
	}
	prom := NewPrometheusMetricsCollector()
	open := func(store logdb.LogDB) *Host {
		t.Helper()
		h, err := NewHost(testHostConfig(t), WithLogDB(store), WithoutTransport(), WithoutEncryption(), WithMetrics(prom))
		if err != nil {
			t.Fatalf("NewHost: %v", err)
		}
		return h
	}
	older := open(&fixedLogMemoryStore{LogDB: memdb.New(), total: 1111})
	newer := open(&fixedLogMemoryStore{LogDB: memdb.New(), total: 2222})
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge = %d, want the newer host's 2222", got)
	}

	plain := open(plainLogStore{LogDB: memdb.New()})
	if err := plain.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing a host that installed no source = %d, want 2222", got)
	}

	if err := older.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 2222 {
		t.Fatalf("gauge after closing the older host = %d, want the newer host's 2222", got)
	}

	if err := newer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := logMemoryGauge(t, prom); got != 0 {
		t.Fatalf("gauge after closing the newer host = %d, want 0", got)
	}
}

// fixedLogMemoryStore is a log store whose in-memory byte count is fixed and
// survives Close, so a gauge reading 0 proves its source was released.
type fixedLogMemoryStore struct {
	logdb.LogDB
	total uint64
}

func (s *fixedLogMemoryStore) LogMemory(uint64, uint64) uint64 { return 0 }

func (s *fixedLogMemoryStore) TotalLogMemory() uint64 { return s.total }

// goexitDetachCollector calls runtime.Goexit when the host detaches its
// log-memory source, which no panic guard can recover.
type goexitDetachCollector struct {
	NoOpMetricsCollector
}

func (goexitDetachCollector) SetLogMemorySource(src func() uint64) {
	if src == nil {
		runtime.Goexit()
	}
}

// TestHostClose_DetachGoexitDoesNotAbortShutdown: a collector whose detach
// callback calls runtime.Goexit must not end Close's goroutine inside
// stopOnce, which would skip closing the LogDB, sealing the barriers and
// releasing the host directory lock for good.
func TestHostClose_DetachGoexitDoesNotAbortShutdown(t *testing.T) {
	cfg := testHostConfig(t)
	h, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption(), WithMetrics(goexitDetachCollector{}))
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	done := make(chan bool, 1)
	go func() {
		returned := false
		defer func() { done <- returned }()
		if err := h.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		returned = true
	}()
	select {
	case returned := <-done:
		if !returned {
			t.Fatal("the detach callback's runtime.Goexit ended Close before it returned")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Close did not finish")
	}

	// Shutdown ran to the end: the host directory lock is released, so a new
	// host opens on the same directory.
	h2, err := NewHost(cfg, WithMemoryLogDB(), WithoutTransport(), WithoutEncryption())
	if err != nil {
		t.Fatalf("NewHost on the closed host's directory: %v", err)
	}
	if err := h2.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
