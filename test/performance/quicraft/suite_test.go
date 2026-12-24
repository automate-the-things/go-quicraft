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

package quicraft_perf_test

import (
	"log"

	"github.com/jeremyhahn/go-quicraft/test/performance/benchutil"
	"github.com/jeremyhahn/go-quicraft/test/performance/perfresult"
)

// newQuicRaftSuite returns the empty suite the benchmarks fill and publish.
func newQuicRaftSuite() *perfresult.BenchmarkSuite {
	// The version is the project's VERSION file -- stamped in by the
	// Dockerfile, read from the repository for a bare run -- never a
	// placeholder: a result recorded as "0.0.0" measured nothing anyone can
	// name.
	version, err := benchutil.ProjectVersion()
	if err != nil {
		log.Fatal(err)
	}
	s := perfresult.NewBenchmarkSuite("quicraft", version)
	s.Config.TLS = true // mTLS is mandatory for all QUIC transport connections
	return s
}

// concurrentGoroutines is the number of goroutines for concurrent benchmarks.
const concurrentGoroutines = 8
