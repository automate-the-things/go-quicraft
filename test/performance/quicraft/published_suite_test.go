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

//go:build benchmark

package quicraft_perf_test

import (
	"testing"

	"github.com/jeremyhahn/go-quicraft/test/performance/perfresult"
)

// TestPublishedSuiteConfiguration checks the run configuration the QuicRaft
// benchmarks publish: TLS on, the concurrency the concurrent benchmarks use,
// and the shared defaults, which the harness is checked against, for the rest.
func TestPublishedSuiteConfiguration(t *testing.T) {
	got := newQuicRaftSuite().Config
	if !got.TLS {
		t.Error("the suite publishes TLS off, but every connection uses mTLS")
	}
	if got.ConcurrentGoroutines != concurrentGoroutines {
		t.Errorf("the suite publishes %d concurrent goroutines, the benchmarks run %d",
			got.ConcurrentGoroutines, concurrentGoroutines)
	}

	want := perfresult.NewBenchmarkSuite("quicraft", "test").Config
	want.TLS = got.TLS
	want.ConcurrentGoroutines = got.ConcurrentGoroutines
	if got != want {
		t.Errorf("the suite publishes %+v, want the shared defaults %+v", got, want)
	}
}
