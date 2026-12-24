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

package etcd_perf

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-quicraft/test/performance/benchutil"
)

// TestEveryTolerantLoopIsFloored gates every loop in etcd_bench.go that
// counts a failed operation and carries on: it must hand its counts to
// benchutil.RequireFloor, or a run in which every operation failed reports no
// samples and passes clean. Each counter must also have a RecordError call
// beside it. The scan parses the file, so it needs no cluster.
func TestEveryTolerantLoopIsFloored(t *testing.T) {
	loops, err := benchutil.TolerantLoops("etcd_bench.go")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	for _, loop := range loops {
		if !loop.Recorded {
			t.Errorf("%s counts a failed operation without calling RecordError beside it: "+
				"the result's error count would miss that failure", loop.Func)
		}
		if !loop.Floored {
			t.Errorf("%s counts failed operations but never calls benchutil.RequireFloor: "+
				"a run in which every operation failed would report no samples and pass "+
				"clean", loop.Func)
		}
	}
	// The single-node and the cluster concurrent loops. Fewer means the scan
	// no longer recognises them and this gate verifies nothing.
	if len(loops) < 2 {
		t.Fatalf("found only %d tolerant loop(s); there are two", len(loops))
	}
}

// TestCommitLatencyDurationExcludesWarmup pins that every commit latency
// benchmark takes its duration from b.Elapsed. The bench functions make 100
// warm-up proposals and then reset the timer; a wall-clock duration taken
// around the call would count the warm-up in the throughput, which the
// QuicRaft and Dragonboat harnesses do not. benchmark_test.go carries the
// benchmark build tag, which parsing ignores.
func TestCommitLatencyDurationExcludesWarmup(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "benchmark_test.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var checked int
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil || !strings.HasPrefix(fn.Name.Name, "BenchmarkCommitLatency") {
			continue
		}
		checked++
		var elapsed, wallClock bool
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if id, ok := sel.X.(*ast.Ident); ok {
				switch {
				case id.Name == "b" && sel.Sel.Name == "Elapsed":
					elapsed = true
				case id.Name == "time" && (sel.Sel.Name == "Since" || sel.Sel.Name == "Now"):
					wallClock = true
				}
			}
			return true
		})
		if !elapsed || wallClock {
			t.Errorf("%s does not take its duration from b.Elapsed alone: the 100 "+
				"warm-up proposals would be counted in its throughput", fn.Name.Name)
		}
	}
	if checked < 4 {
		t.Fatalf("found only %d commit latency benchmark(s); there are four", checked)
	}
}
