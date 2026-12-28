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

package benchutil

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// maxErrorRate is the share of a benchmark loop's iterations that may fail
// before its latencies are not published.
const maxErrorRate = 0.20

// minFloorSample is the number of attempts below which the floor withholds
// judgement instead of applying a rate.
//
// Go's benchmark runner invokes every benchmark first with b.N=1, and only
// launches the larger calibrated runs if that invocation returns without
// failing. At b.N=1 the sequential loops and etcd's concurrent helpers make ONE
// operation and the other concurrent helpers make eight (one per goroutine), so
// a single transient refusal is a 100% or 12.5% error rate -- and a rate-based floor would call b.Fatal on the
// calibration probe and abort the whole benchmark before it measured anything.
//
// A rate is not meaningful over a handful of attempts anyway. Below this many,
// the floor applies only the zero-completions check (a probe that could not
// complete anything IS a real failure and should stop calibration) and lets the
// calibrated run, with thousands of attempts, be the one that is judged.
const minFloorSample = 100

// RequireFloor fails the benchmark unless enough of its operations completed
// for the recorded latencies to mean anything. Every Go harness calls it
// after each loop that counts failures and continues, so the three Go
// harnesses end a run on the same rule.
//
// # Why this exists at all
//
// Calling b.Fatalf on the FIRST error, under a per-operation deadline, would
// let one transient "shard is not ready" destroy a whole run, so an engine
// could not be measured at all on a host carrying ordinary CI load.
//
// # Why a floor and not merely tolerance
//
// Tolerance alone replaces a loud failure with a silent one: a loop that only
// counts and logs its errors reports ZERO successful operations as a clean
// pass. A benchmark that publishes percentiles over no samples is worse than
// one that crashes, since the number reaches a comparison table.
//
// So both halves are here: a transient error does not abort the run, and a
// run that failed to measure the thing it exists to measure fails loudly and
// says which of the two it was.
func RequireFloor(tb testing.TB, op string, completed, errored int) {
	tb.Helper()
	note, fatal := floorVerdict(op, completed, errored)
	if note == "" {
		return
	}
	if fatal {
		tb.Fatal(note)
	}
	tb.Log(note)
}

// floorVerdict is RequireFloor's decision, separated from the testing.TB it
// reports through so the thresholds can be tested at their boundaries rather
// than only exercised by a 30-minute benchmark run.
//
// It returns the message to report and whether it is fatal; an empty message
// means the loop was clean and there is nothing to say.
func floorVerdict(op string, completed, errored int) (string, bool) {
	attempted := completed + errored
	if attempted == 0 {
		return "", false // b.N was 0; nothing was asked of the engine.
	}
	if completed == 0 {
		return fmt.Sprintf("every one of %d %s failed: there are no samples "+
			"to report, so this benchmark measured nothing", attempted, op), true
	}
	rate := float64(errored) / float64(attempted)
	if attempted < minFloorSample {
		// A calibration probe, or a run too short to rate. Something
		// completed, so calibration may continue; the calibrated run is
		// where the rate is judged. Still say what happened.
		if errored > 0 {
			return fmt.Sprintf("total %s errors: %d/%d (%.1f%%) -- below the "+
				"%d-attempt sample floor, not judged", op, errored, attempted, 100*rate,
				minFloorSample), false
		}
		return "", false
	}
	if rate > maxErrorRate {
		return fmt.Sprintf("%d of %d %s failed (%.1f%%, limit %.0f%%): the "+
			"surviving samples describe a contended host rather than the engine, so "+
			"publishing them would put a measurement of this machine's load into a "+
			"comparison table. Re-run on a quiet host.",
			errored, attempted, op, 100*rate, 100*maxErrorRate), true
	}
	if errored > 0 {
		return fmt.Sprintf("total %s errors: %d/%d (%.1f%%)",
			op, errored, attempted, 100*rate), false
	}
	return "", false
}

// TolerantLoop describes one function of a harness source file that counts a
// failed operation and carries on: it increments `errored` or calls
// `errCount.Add`.
type TolerantLoop struct {
	// Func is the function's name.
	Func string
	// Floored reports whether the function calls benchutil.RequireFloor.
	Floored bool
	// Calls holds the names of the plain (unqualified) functions it calls,
	// so a harness can check a classification such as tolerable as well.
	Calls map[string]bool
	// Recorded reports whether every statement list (a block, or the body of
	// a case or select clause) that directly holds a counter statement
	// ("errored++" or "errCount.Add(...)") also directly holds at least as many
	// calls of a method named RecordError as counter statements, so each counted
	// failure reaches the result's recorder. A counter anywhere else, such as in
	// a condition or an assignment, makes Recorded false. The scan does not check
	// order or early exits between the two.
	Recorded bool
}

// isCounterStmt reports whether st counts a failed operation: "errored++" or
// a call of errCount.Add.
func isCounterStmt(st ast.Stmt) bool {
	switch x := st.(type) {
	case *ast.IncDecStmt:
		id, ok := x.X.(*ast.Ident)
		return ok && id.Name == "errored" && x.Tok == token.INC
	case *ast.ExprStmt:
		call, ok := x.X.(*ast.CallExpr)
		if !ok {
			return false
		}
		f, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		id, ok := f.X.(*ast.Ident)
		return ok && id.Name == "errCount" && f.Sel.Name == "Add"
	}
	return false
}

// isRecordStmt reports whether st is a call of a method named RecordError.
func isRecordStmt(st ast.Stmt) bool {
	es, ok := st.(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := es.X.(*ast.CallExpr)
	if !ok {
		return false
	}
	f, ok := call.Fun.(*ast.SelectorExpr)
	return ok && f.Sel.Name == "RecordError"
}

// recordedCounts returns the number of counter statements that are direct
// members of list and have a RecordError statement of their own in it: no more
// than there are RecordError statements in list.
func recordedCounts(list []ast.Stmt) int {
	var counts, records int
	for _, st := range list {
		if isCounterStmt(st) {
			counts++
		}
		if isRecordStmt(st) {
			records++
		}
	}
	return min(counts, records)
}

// TolerantLoops parses a harness source file and returns every function that
// counts failed operations. Each harness's wiring test requires every one of
// them to be Floored: a loop that is counted, logged and never checked would
// report a run in which every operation failed as a clean pass. Parsing costs
// nothing and needs no cluster.
func TolerantLoops(path string) ([]TolerantLoop, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var loops []TolerantLoop
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		loop := TolerantLoop{Func: fn.Name.Name, Calls: make(map[string]bool)}
		var counted, recorded int
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.BlockStmt:
				recorded += recordedCounts(x.List)
			case *ast.CaseClause:
				recorded += recordedCounts(x.Body)
			case *ast.CommClause:
				recorded += recordedCounts(x.Body)
			case *ast.IncDecStmt:
				if id, ok := x.X.(*ast.Ident); ok && id.Name == "errored" && x.Tok == token.INC {
					counted++
				}
			case *ast.CallExpr:
				switch f := x.Fun.(type) {
				case *ast.SelectorExpr:
					if id, ok := f.X.(*ast.Ident); ok {
						if id.Name == "errCount" && f.Sel.Name == "Add" {
							counted++
						}
						if id.Name == "benchutil" && f.Sel.Name == "RequireFloor" {
							loop.Floored = true
						}
					}
				case *ast.Ident:
					loop.Calls[f.Name] = true
				}
			}
			return true
		})
		if counted > 0 {
			loop.Recorded = recorded == counted
			loops = append(loops, loop)
		}
	}
	return loops, nil
}
