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

package perfresult

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestNewBenchmarkSuite(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "1.0.0")

	if suite.System != "quicraft" {
		t.Fatalf("expected system %q, got %q", "quicraft", suite.System)
	}
	if suite.Version != "1.0.0" {
		t.Fatalf("expected version %q, got %q", "1.0.0", suite.Version)
	}
	if suite.Timestamp == "" {
		t.Fatal("expected non-empty timestamp")
	}
	if _, err := time.Parse(time.RFC3339, suite.Timestamp); err != nil {
		t.Fatalf("expected RFC3339 timestamp, got parse error: %v", err)
	}
	if suite.Results == nil {
		t.Fatal("expected non-nil results map")
	}
	if len(suite.Results) != 0 {
		t.Fatalf("expected empty results map, got %d entries", len(suite.Results))
	}

	// Default config.
	if suite.Config.PayloadSize != 128 {
		t.Fatalf("expected payload size 128, got %d", suite.Config.PayloadSize)
	}
	if suite.Config.ConcurrentGoroutines != 8 {
		t.Fatalf("expected concurrent goroutines 8, got %d", suite.Config.ConcurrentGoroutines)
	}
	if suite.Config.TLS {
		t.Fatal("expected TLS to be false by default (single-node has no transport)")
	}
	if suite.Config.RTTMs != 1 {
		t.Fatalf("expected RTT 1ms, got %d", suite.Config.RTTMs)
	}
	if suite.Config.ElectionRTT != 10 {
		t.Fatalf("expected election RTT 10, got %d", suite.Config.ElectionRTT)
	}
	if suite.Config.HeartbeatRTT != 1 {
		t.Fatalf("expected heartbeat RTT 1, got %d", suite.Config.HeartbeatRTT)
	}
}

func TestAddResultWithRecorder(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "1.0.0")
	rec := NewLatencyRecorder(100)
	for i := 1; i <= 100; i++ {
		rec.Record(time.Duration(i) * time.Microsecond)
	}

	suite.AddResult(ScenarioProposeSEQWAL, 1000, 2*time.Second, rec)

	r, ok := suite.Results[ScenarioProposeSEQWAL]
	if !ok {
		t.Fatal("expected result for scenario")
	}
	if r.Ops != 1000 {
		t.Fatalf("expected ops 1000, got %d", r.Ops)
	}
	if r.DurationNs != (2 * time.Second).Nanoseconds() {
		t.Fatalf("expected duration 2s in ns, got %d", r.DurationNs)
	}
	if r.OpsPerSec != 500.0 {
		t.Fatalf("expected 500 ops/sec, got %f", r.OpsPerSec)
	}
	if r.Latency.Count != 100 {
		t.Fatalf("expected latency count 100, got %d", r.Latency.Count)
	}
	if r.Latency.P999Ns <= 0 {
		t.Fatal("expected positive P999 latency")
	}
	if r.Latency.MinNs <= 0 {
		t.Fatal("expected positive min latency")
	}
	if r.Latency.MaxNs <= 0 {
		t.Fatal("expected positive max latency")
	}
}

func TestAddResultWithoutSamples(t *testing.T) {
	tests := []struct {
		name string
		rec  *LatencyRecorder
	}{
		{name: "nil_recorder", rec: nil},
		{name: "empty_recorder", rec: NewLatencyRecorder(10)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			suite := NewBenchmarkSuite("quicraft", "1.0.0")
			suite.AddResult(ScenarioElectionWAL, 50, 500*time.Millisecond, tt.rec)

			r := suite.Results[ScenarioElectionWAL]
			if r.Latency != (LatencyStats{}) {
				t.Fatalf("expected zero latency stats, got %+v", r.Latency)
			}
		})
	}
}

func TestAddResultZeroDuration(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "1.0.0")
	suite.AddResult(ScenarioElectionWAL, 100, 0, nil)

	r := suite.Results[ScenarioElectionWAL]
	if r.OpsPerSec != 0 {
		t.Fatalf("expected 0 ops/sec for zero duration, got %f", r.OpsPerSec)
	}
}

func TestAddResultOverwrite(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "1.0.0")
	suite.AddResult(ScenarioElectionWAL, 100, time.Second, nil)
	suite.AddResult(ScenarioElectionWAL, 200, time.Second, nil)

	r := suite.Results[ScenarioElectionWAL]
	if r.Ops != 200 {
		t.Fatalf("expected overwritten ops 200, got %d", r.Ops)
	}
}

func TestWriteSuiteToAndReadSuiteFromOutput(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "1.0.0")
	rec := NewLatencyRecorder(10)
	for i := 1; i <= 10; i++ {
		rec.Record(time.Duration(i) * time.Millisecond)
	}
	suite.AddResult(ScenarioProposeSEQWAL, 500, time.Second, rec)

	var buf bytes.Buffer
	if err := WriteSuiteTo(&buf, suite); err != nil {
		t.Fatalf("WriteSuiteTo failed: %v", err)
	}

	output := buf.Bytes()

	// Verify sentinel markers are present.
	if !bytes.Contains(output, []byte(SentinelBegin)) {
		t.Fatal("output missing begin sentinel")
	}
	if !bytes.Contains(output, []byte(SentinelEnd)) {
		t.Fatal("output missing end sentinel")
	}

	// Parse it back.
	parsed, err := ReadSuiteFromOutput(output)
	if err != nil {
		t.Fatalf("ReadSuiteFromOutput failed: %v", err)
	}
	if parsed.System != "quicraft" {
		t.Fatalf("expected system %q, got %q", "quicraft", parsed.System)
	}
	if parsed.Version != "1.0.0" {
		t.Fatalf("expected version %q, got %q", "1.0.0", parsed.Version)
	}
	r, ok := parsed.Results[ScenarioProposeSEQWAL]
	if !ok {
		t.Fatal("expected result for scenario after round-trip")
	}
	if r.Ops != 500 {
		t.Fatalf("expected ops 500, got %d", r.Ops)
	}
}

func TestWriteSuiteToMixedOutput(t *testing.T) {
	suite := NewBenchmarkSuite("etcd", "3.5.0")
	suite.AddResult(ScenarioElectionWAL, 10, 100*time.Millisecond, nil)

	var buf bytes.Buffer
	// Simulate mixed test output surrounding the sentinel block.
	buf.WriteString("PASS\nok  some/package 0.123s\n")
	if err := WriteSuiteTo(&buf, suite); err != nil {
		t.Fatalf("WriteSuiteTo failed: %v", err)
	}
	buf.WriteString("more output after sentinel\n")

	parsed, err := ReadSuiteFromOutput(buf.Bytes())
	if err != nil {
		t.Fatalf("ReadSuiteFromOutput with mixed output failed: %v", err)
	}
	if parsed.System != "etcd" {
		t.Fatalf("expected system %q, got %q", "etcd", parsed.System)
	}
}

func TestReadSuiteFromOutputMissingBeginSentinel(t *testing.T) {
	output := []byte("no sentinel here\n===PERF_JSON_END===\n")
	_, err := ReadSuiteFromOutput(output)
	if err == nil {
		t.Fatal("expected error for missing begin sentinel")
	}
	var noSentinel *NoSentinelError
	if !errors.As(err, &noSentinel) {
		t.Fatalf("expected NoSentinelError, got %T: %v", err, err)
	}
}

func TestReadSuiteFromOutputMissingEndSentinel(t *testing.T) {
	output := []byte("===PERF_JSON_BEGIN===\n{}\n")
	_, err := ReadSuiteFromOutput(output)
	if err == nil {
		t.Fatal("expected error for missing end sentinel")
	}
	var noSentinel *NoSentinelError
	if !errors.As(err, &noSentinel) {
		t.Fatalf("expected NoSentinelError, got %T: %v", err, err)
	}
}

func TestReadSuiteFromOutputMalformedJSON(t *testing.T) {
	output := []byte("===PERF_JSON_BEGIN===\n{not-valid-json}\n===PERF_JSON_END===\n")
	_, err := ReadSuiteFromOutput(output)
	if err == nil {
		t.Fatal("expected error for malformed JSON")
	}
	var parseErr *ParseFailureError
	if !errors.As(err, &parseErr) {
		t.Fatalf("expected ParseFailureError, got %T: %v", err, err)
	}
}

func TestCoreAndAllScenariosNotEmpty(t *testing.T) {
	if len(CoreScenarios) == 0 {
		t.Fatal("CoreScenarios must not be empty")
	}
	if len(AllScenarios) == 0 {
		t.Fatal("AllScenarios must not be empty")
	}
	if len(AllScenarios) < len(CoreScenarios) {
		t.Fatal("AllScenarios must contain at least all CoreScenarios")
	}

	allSet := make(map[string]bool, len(AllScenarios))
	for _, s := range AllScenarios {
		allSet[s] = true
	}
	for _, s := range CoreScenarios {
		if !allSet[s] {
			t.Fatalf("CoreScenario %q missing from AllScenarios", s)
		}
	}
}

// errWriter is an io.Writer that always returns an error.
type errWriter struct{}

func (ew *errWriter) Write([]byte) (int, error) {
	return 0, &ParseFailureError{Detail: "write failed"}
}

func TestWriteSuiteToWriterError(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "1.0.0")
	err := WriteSuiteTo(&errWriter{}, suite)
	if err == nil {
		t.Fatal("expected error from failing writer")
	}
}

func TestErrorTypes(t *testing.T) {
	t.Run("NoResultsError", func(t *testing.T) {
		err := &NoResultsError{}
		msg := err.Error()
		if msg == "" {
			t.Fatal("expected non-empty error message")
		}
		if msg != "no benchmark results collected" {
			t.Fatalf("unexpected error message: %q", msg)
		}
	})

	t.Run("ParseFailureError", func(t *testing.T) {
		err := &ParseFailureError{Detail: "bad json"}
		msg := err.Error()
		if msg == "" {
			t.Fatal("expected non-empty error message")
		}
		if msg != "failed to parse benchmark output: bad json" {
			t.Fatalf("unexpected error message: %q", msg)
		}
	})

	t.Run("NoSentinelError", func(t *testing.T) {
		err := &NoSentinelError{}
		msg := err.Error()
		if msg == "" {
			t.Fatal("expected non-empty error message")
		}
		if msg != "sentinel markers not found in benchmark output" {
			t.Fatalf("unexpected error message: %q", msg)
		}
	})

	t.Run("UnknownSystemError", func(t *testing.T) {
		err := &UnknownSystemError{System: "myraft"}
		msg := err.Error()
		if msg == "" {
			t.Fatal("expected non-empty error message")
		}
		if msg != "unknown benchmark system: myraft" {
			t.Fatalf("unexpected error message: %q", msg)
		}
	})
}

// limitWriter writes at most N bytes and then returns an error.
type limitWriter struct {
	limit   int
	written int
}

func (lw *limitWriter) Write(p []byte) (int, error) {
	remaining := lw.limit - lw.written
	if remaining <= 0 {
		return 0, &ParseFailureError{Detail: "limit exceeded"}
	}
	n := len(p)
	if n > remaining {
		n = remaining
	}
	lw.written += n
	return n, nil
}

func TestWriteSuiteToPartialWriteErrors(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "1.0.0")
	suite.AddResult(ScenarioElectionWAL, 100, 500*time.Millisecond, nil)

	// Allow only a small number of bytes to be written, then fail.
	// This tests the intermediate write error paths in WriteSuiteTo.
	// The sentinel begin line is ~22 bytes.
	lw := &limitWriter{limit: 25}
	err := WriteSuiteTo(lw, suite)
	if err == nil {
		t.Fatal("expected error from limit writer")
	}
}

// TestAddResultRecordsFailedOperations pins the error count end to end through
// the stored form: three samples and one failure store "errors": 1, and the
// failure is not in the latency count.
func TestAddResultRecordsFailedOperations(t *testing.T) {
	suite := NewBenchmarkSuite("quicraft", "test")
	rec := NewLatencyRecorder(4)
	for i := 1; i <= 3; i++ {
		rec.Record(time.Duration(i) * time.Millisecond)
	}
	rec.RecordError()
	suite.AddResult(ScenarioProposeSEQWAL, 3, 10*time.Millisecond, rec)

	data, err := json.Marshal(suite)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !bytes.Contains(data, []byte(`"errors":1`)) {
		t.Fatalf("stored result does not carry the failure count: %s", data)
	}
	var back BenchmarkSuite
	if err := json.Unmarshal(data, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	r := back.Results[ScenarioProposeSEQWAL]
	if got := r.FailedOps(); got != 1 {
		t.Fatalf("FailedOps() = %d, want 1", got)
	}
	if r.Latency.Count != 3 {
		t.Fatalf("latency count = %d, want 3: percentiles cover successes only", r.Latency.Count)
	}
}

// TestStoredResultWithoutErrorCountIsNotRecorded pins that a result written
// before the field existed reads as "not recorded", not as a parse failure or
// as zero failures stated as a fact.
func TestStoredResultWithoutErrorCountIsNotRecorded(t *testing.T) {
	var r ScenarioResult
	if err := json.Unmarshal([]byte(`{"ops":5,"duration_ns":10,"ops_per_sec":1}`), &r); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if r.Errors != nil {
		t.Fatalf("Errors = %d, want nil for a result that never recorded it", *r.Errors)
	}
	if r.FailedOps() != 0 {
		t.Fatalf("FailedOps() = %d, want 0", r.FailedOps())
	}
}

// completeSuite returns a suite with every scenario system's harness always
// runs, each with one operation.
func completeSuite(system string) *BenchmarkSuite {
	s := NewBenchmarkSuite(system, "test")
	for _, name := range RequiredScenarios(system) {
		s.AddResult(name, 1, time.Millisecond, nil)
	}
	return s
}

// TestCheckCompleteNamesEmptyAndMissingScenarios pins that a suite with one
// zero-operation row and one missing row is refused, and that the error names
// both, so the operator knows which benchmark to look at.
func TestCheckCompleteNamesEmptyAndMissingScenarios(t *testing.T) {
	s := completeSuite("dragonboat")
	if err := CheckComplete(s); err != nil {
		t.Fatalf("a complete suite was refused: %v", err)
	}
	s.Results[ScenarioSyncReadWAL].Ops = 0
	delete(s.Results, ScenarioStaleRead5NWAL)

	err := CheckComplete(s)
	var inc *IncompleteSuiteError
	if !errors.As(err, &inc) {
		t.Fatalf("error = %T (%v); want *IncompleteSuiteError", err, err)
	}
	for _, name := range []string{ScenarioSyncReadWAL, ScenarioStaleRead5NWAL} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error does not name %s: %v", name, err)
		}
	}
	if len(inc.Empty) != 1 || len(inc.Missing) != 1 {
		t.Fatalf("Empty=%v Missing=%v; want one of each", inc.Empty, inc.Missing)
	}
}

// TestCheckCompleteForRefusesAnotherSystem pins that a suite naming no, an
// unknown or another system is refused for the system it was run for.
// CheckComplete alone passes the empty and the unknown name with no rows at all.
func TestCheckCompleteForRefusesAnotherSystem(t *testing.T) {
	for _, name := range []string{"", "unknown", "etcd"} {
		s := &BenchmarkSuite{System: name, Results: map[string]*ScenarioResult{}}
		if name != "etcd" {
			if err := CheckComplete(s); err != nil {
				t.Fatalf("precondition: CheckComplete refused %q: %v", name, err)
			}
		}
		err := CheckCompleteFor("quicraft", s)
		var mismatch *SystemMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("suite %q: error = %T (%v); want *SystemMismatchError", name, err, err)
		}
		if mismatch.Want != "quicraft" || mismatch.Got != name {
			t.Errorf("suite %q: mismatch = %+v", name, mismatch)
		}
	}
	if err := CheckCompleteFor("dragonboat", completeSuite("dragonboat")); err != nil {
		t.Fatalf("a complete suite of the right system was refused: %v", err)
	}
}

// TestCheckCompleteKeepsDocumentedExceptions pins the documented gaps: OpenRaft
// may have or lack the single-node election rows, and a harness's optional row
// is not demanded of another.
func TestCheckCompleteKeepsDocumentedExceptions(t *testing.T) {
	s := completeSuite("openraft")
	if err := CheckComplete(s); err != nil {
		t.Fatalf("openraft without single-node election rows refused: %v", err)
	}
	s.AddResult(ScenarioElectionWAL, 1, time.Millisecond, nil)
	s.AddResult(ScenarioElectionMemory, 1, time.Millisecond, nil)
	if err := CheckComplete(s); err != nil {
		t.Fatalf("openraft with single-node election rows refused: %v", err)
	}
	for _, sys := range []string{"quicraft", "dragonboat", "etcd"} {
		if len(RequiredScenarios(sys)) == 0 {
			t.Fatalf("%s has no required scenarios: the check would accept anything", sys)
		}
		for _, name := range RequiredScenarios(sys) {
			if !slices.Contains(AllScenarios, name) {
				t.Errorf("%s requires %q, which is not a known scenario", sys, name)
			}
		}
	}
}
