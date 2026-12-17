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
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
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
	startLifecycleShard(t, h, shardID)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := h.SyncPropose(ctx, shardID, make([]byte, 512)); err != nil {
		t.Fatalf("SyncPropose: %v", err)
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
