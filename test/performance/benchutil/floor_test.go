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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestFloorVerdict pins the floor at both ends, because the failure has
// two ends and guarding one of them alone reintroduces the other.
//
// Calling b.Fatalf on the FIRST error lets a single transient "shard is not
// ready" destroy a whole run, so the baseline cannot be measured on a host
// carrying ordinary CI load at all.
//
// The naive alternative — tolerate everything and log a count — is worse in a
// quieter way: a run in which EVERY operation failed reports no samples and
// passes clean, so a comparison table could publish percentiles over nothing.
//
// The rows below are two real runs, one at each end, plus the boundaries of
// the threshold between them.
func TestFloorVerdict(t *testing.T) {
	for _, tc := range []struct {
		name      string
		completed int
		errored   int
		fatal     bool
		quiet     bool // no message at all
		wants     string
	}{
		{
			name: "clean run says nothing",
			// 399 proposals, none failed: the loop has nothing to report.
			completed: 399, errored: 0, quiet: true,
		},
		{
			name: "calibration probe with one transient failure is NOT judged",
			// Go runs every benchmark at b.N=1 first. The concurrent helpers
			// make eight proposals there; one refusal is 12.5%, which a
			// rate-based floor would have called fatal and aborted calibration.
			completed: 7, errored: 1, fatal: false, wants: "not judged",
		},
		{
			name: "calibration probe that could not propose at all IS fatal",
			// The sample floor withholds the RATE, not the zero check: a probe
			// that got nothing through is a real failure, and stopping
			// calibration there is right.
			completed: 0, errored: 1, fatal: true, wants: "measured nothing",
		},
		{
			name: "the loaded run's raw 21 of 24 is below the sample floor",
			// The real figures, unscaled. Twenty-four attempts is not enough to
			// rate, so this is reported and admitted, and the calibrated run
			// that follows -- with thousands of attempts -- is what gets judged.
			completed: 3, errored: 21, fatal: false, wants: "not judged",
		},
		{
			name: "exactly at the limit is allowed",
			// 20 of 100 is 20%, which is not GREATER than the limit.
			completed: 80, errored: 20, fatal: false, wants: "20.0%",
		},
		{
			name:      "one past the limit is refused",
			completed: 79, errored: 21, fatal: true, wants: "contended host",
		},
		{
			name: "an empty loop is not a failure",
			// b.N can be 0; nothing was asked of the engine.
			completed: 0, errored: 0, quiet: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			note, fatal := floorVerdict("proposals", tc.completed, tc.errored)
			if tc.quiet {
				if note != "" || fatal {
					t.Fatalf("want silence, got fatal=%v %q", fatal, note)
				}
				return
			}
			if note == "" {
				t.Fatal("want a message, got silence")
			}
			if fatal != tc.fatal {
				t.Errorf("fatal = %v, want %v (message: %q)", fatal, tc.fatal, note)
			}
			if !strings.Contains(note, tc.wants) {
				t.Errorf("message does not mention %q: %s", tc.wants, note)
			}
		})
	}
}

// TestFloorNamesTheOperationItJudged pins that a read loop's failure says
// "reads", not "proposals": a message calling a read loop's failures proposals
// would send an operator looking at the wrong code path.
func TestFloorNamesTheOperationItJudged(t *testing.T) {
	note, fatal := floorVerdict("reads", 0, 50)
	if !fatal {
		t.Fatal("total failure must be fatal regardless of operation")
	}
	if !strings.Contains(note, "50 reads failed") {
		t.Fatalf("message does not name the operation: %s", note)
	}
	if strings.Contains(note, "proposal") {
		t.Fatalf("a read loop's verdict mentions proposals: %s", note)
	}
}

// TestFloorAdmitsTheQuietRunAndRefusesTheLoadedOne checks maxErrorRate sits
// between the two measured Dragonboat rates.
func TestFloorAdmitsTheQuietRunAndRefusesTheLoadedOne(t *testing.T) {
	const (
		quietRate  = 24.0 / 399.0 // benchtime=5s,  load ~3.4/20 cores
		loadedRate = 21.0 / 24.0  // benchtime=30s, load ~14-24/20 cores
	)
	if maxErrorRate < quietRate {
		t.Errorf("maxErrorRate=%.2f is below the measured quiet-box rate "+
			"%.3f: a usable run would be discarded", maxErrorRate, quietRate)
	}
	if maxErrorRate >= loadedRate {
		t.Errorf("maxErrorRate=%.2f is at or above the measured contended "+
			"rate %.3f: a run measuring the box would be published",
			maxErrorRate, loadedRate)
	}
}

// floorRecorder is a testing.TB that records what RequireFloor reports
// instead of ending the test.
type floorRecorder struct {
	testing.TB
	fatal, logged string
}

func (r *floorRecorder) Helper()             {}
func (r *floorRecorder) Fatal(args ...any)   { r.fatal = args[0].(string) }
func (r *floorRecorder) Log(args ...any)     { r.logged = args[0].(string) }
func (r *floorRecorder) Logf(string, ...any) {}

// TestRequireFloorReportsThroughTheBenchmark pins that the verdict reaches the
// benchmark: a fatal verdict ends it, a note is logged, a clean loop is silent.
func TestRequireFloorReportsThroughTheBenchmark(t *testing.T) {
	r := &floorRecorder{TB: t}
	RequireFloor(r, "proposals", 0, 5)
	if !strings.Contains(r.fatal, "measured nothing") {
		t.Fatalf("total failure did not end the benchmark: fatal=%q", r.fatal)
	}

	r = &floorRecorder{TB: t}
	RequireFloor(r, "proposals", 90, 10)
	if r.fatal != "" || !strings.Contains(r.logged, "10/100") {
		t.Fatalf("a tolerable rate must be logged, not fatal: fatal=%q logged=%q", r.fatal, r.logged)
	}

	r = &floorRecorder{TB: t}
	RequireFloor(r, "proposals", 100, 0)
	if r.fatal != "" || r.logged != "" {
		t.Fatalf("a clean loop must be silent: fatal=%q logged=%q", r.fatal, r.logged)
	}
}

// TestTolerantLoopsFindsAnUnflooredLoop pins the scan the harness wiring
// tests rely on: a counting loop without RequireFloor is found and marked, a
// floored one is marked floored, and a function that counts nothing is
// ignored.
func TestTolerantLoopsFindsAnUnflooredLoop(t *testing.T) {
	const src = `package x

func floored(n int) {
	var completed, errored int
	for i := 0; i < n; i++ {
		if tolerable(nil) {
			errored++
			continue
		}
		completed++
	}
	benchutil.RequireFloor(nil, "proposals", completed, errored)
}

func unfloored(n int) {
	var errCount counter
	for i := 0; i < n; i++ {
		errCount.Add(1)
	}
}

func halfRecorded(n int, rec *recorder) {
	var errored int
	for i := 0; i < n; i++ {
		switch i % 2 {
		case 0:
			errored++
			rec.RecordError()
		default:
			errored++
		}
	}
	benchutil.RequireFloor(nil, "proposals", n-errored, errored)
}

func recorded(n int, rec *recorder, done chan error) {
	var errCount counter
	for i := 0; i < n; i++ {
		select {
		case <-done:
			errCount.Add(1)
			rec.RecordError()
		default:
			if i%2 == 0 {
				rec.RecordError()
				errCount.Add(1)
			}
		}
	}
	benchutil.RequireFloor(nil, "proposals", n, int(errCount.Load()))
}

func sharedRecord(n int, rec *recorder) {
	var errored int
	var errCount counter
	for i := 0; i < n; i++ {
		errored++
		errCount.Add(1)
		rec.RecordError()
	}
}

func conditionCounted(n int) {
	var errCount counter
	for i := 0; i < n; i++ {
		if errCount.Add(1) > 5 {
			return
		}
	}
}

func clean() {}
`
	path := filepath.Join(t.TempDir(), "x.go")
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	loops, err := TolerantLoops(path)
	if err != nil {
		t.Fatalf("TolerantLoops: %v", err)
	}
	got := map[string]TolerantLoop{}
	for _, l := range loops {
		got[l.Func] = l
	}
	if len(got) != 6 {
		t.Fatalf("found %d loops (%v); want floored, unfloored, halfRecorded, recorded, sharedRecord and conditionCounted",
			len(got), loops)
	}
	if !got["floored"].Floored || !got["floored"].Calls["tolerable"] {
		t.Errorf("floored = %+v; want Floored and a tolerable call", got["floored"])
	}
	if got["unfloored"].Floored {
		t.Errorf("unfloored marked floored")
	}
	if got["unfloored"].Recorded {
		t.Errorf("unfloored counts without RecordError but is marked recorded")
	}
	if got["halfRecorded"].Recorded {
		t.Errorf("halfRecorded counts at two sites and records at one but is marked recorded")
	}
	if got["sharedRecord"].Recorded {
		t.Errorf("sharedRecord has two counters and one RecordError in one block but is marked recorded")
	}
	if got["conditionCounted"].Recorded {
		t.Errorf("conditionCounted counts in a condition without RecordError but is marked recorded")
	}
	if !got["recorded"].Recorded {
		t.Errorf("recorded records at both counting sites but is not marked recorded")
	}
}
