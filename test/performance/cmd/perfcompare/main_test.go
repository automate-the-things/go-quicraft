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

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/test/performance/perfprofile"
	"github.com/jeremyhahn/go-quicraft/test/performance/perfresult"
)

// newProfileDir creates an empty profile directory with the systems named
// already measured into it.
func newProfileDir(t *testing.T, systems ...string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "testprofile")
	profile, err := perfprofile.Open(dir)
	if err != nil {
		t.Fatalf("open profile: %v", err)
	}
	if err := profile.EnsureDirs(); err != nil {
		t.Fatalf("create profile dirs: %v", err)
	}
	for _, sys := range systems {
		writeSuiteJSON(t, profile.ResultsDir(), sys)
	}
	return dir
}

// generatedDocs lists the markdown documents in a profile directory.
func generatedDocs(t *testing.T, profileDir string) []string {
	t.Helper()
	entries, err := os.ReadDir(profileDir)
	if err != nil {
		t.Fatalf("read profile dir: %v", err)
	}
	var docs []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".md") {
			docs = append(docs, entry.Name())
		}
	}
	return docs
}

// writeSuiteJSON writes a minimal but complete result file for one system.
func writeSuiteJSON(t *testing.T, dir, system string) {
	t.Helper()
	suite := perfresult.NewBenchmarkSuite(system, "test")
	rec := perfresult.NewLatencyRecorder(1)
	rec.Record(time.Millisecond)
	// Every scenario the harness always runs, or reading refuses the suite.
	for _, scenario := range perfresult.RequiredScenarios(system) {
		suite.AddResult(scenario, 1, time.Millisecond, rec)
	}

	data, err := json.MarshalIndent(suite, "", "  ")
	if err != nil {
		t.Fatalf("marshal %s suite: %v", system, err)
	}
	if err := os.WriteFile(filepath.Join(dir, system+".json"), data, 0644); err != nil {
		t.Fatalf("write %s suite: %v", system, err)
	}
}

// TestGenerateFailsWhenRequestedSystemMissing is the regression test for the
// smoke run that lost dragonboat and then printed
//
//	report: etcd.md
//	report: openraft.md
//	Generation complete.
//
// A three-way comparison rendered as two reports must not be announced as
// complete, and must not exit zero. Generation is asked here for all four known
// systems with dragonboat's results absent, exactly as after that run.
func TestGenerateFailsWhenRequestedSystemMissing(t *testing.T) {
	profileDir := newProfileDir(t, "quicraft", "etcd", "openraft")

	err := runGenerate([]string{"--profile=" + profileDir})
	if err == nil {
		t.Fatal("runGenerate returned nil with dragonboat results missing; " +
			"a partial comparison must not be reported as complete")
	}

	var missing *MissingResultsError
	if !asMissingResults(err, &missing) {
		t.Fatalf("runGenerate error = %T (%v); want *MissingResultsError", err, err)
	}
	if len(missing.Missing) != 1 || missing.Missing[0] != "dragonboat" {
		t.Fatalf("missing systems = %v; want [dragonboat]", missing.Missing)
	}
	if !strings.Contains(err.Error(), "dragonboat") {
		t.Fatalf("error %q does not name the missing system", err.Error())
	}
	if !strings.Contains(err.Error(), profileDir) {
		t.Fatalf("error %q does not name the results directory searched", err.Error())
	}

	// Nothing may have been written: the run refused, it did not half-do it.
	if docs := generatedDocs(t, profileDir); len(docs) != 0 {
		t.Fatalf("generation wrote %v despite refusing to complete", docs)
	}
}

// TestGenerateRequiresAProfile asserts there is no default machine. A document
// that does not name the machine its numbers came from cannot be interpreted,
// so the profile is never inferred.
func TestGenerateRequiresAProfile(t *testing.T) {
	err := runGenerate(nil)
	if err == nil {
		t.Fatal("runGenerate returned nil with no --profile")
	}
	if _, ok := err.(*NoProfileError); !ok {
		t.Fatalf("error = %T (%v); want *NoProfileError", err, err)
	}
}

// asMissingResults is a local errors.As without pulling the dependency into a
// package that has none.
func asMissingResults(err error, target **MissingResultsError) bool {
	m, ok := err.(*MissingResultsError)
	if ok {
		*target = m
	}
	return ok
}

// TestGenerateSucceedsWhenAllRequestedSystemsPresent is the positive half: the
// same call must still work, and still say so, when nothing is missing.
func TestGenerateSucceedsWhenAllRequestedSystemsPresent(t *testing.T) {
	profileDir := newProfileDir(t, knownSystems...)

	if err := runGenerate([]string{"--profile=" + profileDir}); err != nil {
		t.Fatalf("runGenerate with a complete result set: %v", err)
	}

	for _, sys := range []string{"etcd", "dragonboat", "openraft"} {
		if _, err := os.Stat(filepath.Join(profileDir, sys+".md")); err != nil {
			t.Fatalf("expected report %s.md: %v", sys, err)
		}
	}
}

// TestGenerateRefusesIncompleteSuite pins that generation refuses a stored
// suite with one zero-operation row and one missing row, and names both.
func TestGenerateRefusesIncompleteSuite(t *testing.T) {
	profileDir := newProfileDir(t, knownSystems...)
	path := filepath.Join(profileDir, "results", "etcd.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read etcd suite: %v", err)
	}
	var suite perfresult.BenchmarkSuite
	if err := json.Unmarshal(data, &suite); err != nil {
		t.Fatalf("parse etcd suite: %v", err)
	}
	suite.Results[perfresult.ScenarioCommitLatencyWAL].Ops = 0
	delete(suite.Results, perfresult.ScenarioElection5NWAL)
	if data, err = json.Marshal(&suite); err != nil {
		t.Fatalf("marshal etcd suite: %v", err)
	}
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatalf("write etcd suite: %v", err)
	}

	err = runGenerate([]string{"--profile=" + profileDir})
	if err == nil {
		t.Fatal("runGenerate accepted a suite with an empty and a missing scenario")
	}
	for _, name := range []string{perfresult.ScenarioCommitLatencyWAL, perfresult.ScenarioElection5NWAL} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("error does not name %s: %v", name, err)
		}
	}
}

// TestGenerateNarrowedExplicitly asserts the escape hatch works: a caller who
// genuinely wants a subset says so, and then it is not a silent omission.
func TestGenerateNarrowedExplicitly(t *testing.T) {
	profileDir := newProfileDir(t, "quicraft", "etcd")

	if err := runGenerate([]string{
		"--profile=" + profileDir,
		"--systems=quicraft,etcd",
	}); err != nil {
		t.Fatalf("runGenerate with an explicitly narrowed system list: %v", err)
	}
	if _, err := os.Stat(filepath.Join(profileDir, "etcd.md")); err != nil {
		t.Fatalf("expected report etcd.md: %v", err)
	}

	// Narrowing is permission to generate, not permission to go quiet. The
	// systems this profile has never measured are still named in what it wrote.
	body, err := os.ReadFile(filepath.Join(profileDir, "etcd.md"))
	if err != nil {
		t.Fatalf("read etcd.md: %v", err)
	}
	for _, want := range []string{"dragonboat", "openraft", "Not yet measured"} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("narrowed generation omits %q from the document it wrote:\n%s", want, body)
		}
	}
}

// TestGenerateFailsWhenResultsDirEmpty covers the degenerate case: an empty
// directory must fail, not produce an empty "complete" run.
func TestGenerateFailsWhenResultsDirEmpty(t *testing.T) {
	err := runGenerate([]string{"--profile=" + newProfileDir(t)})
	if err == nil {
		t.Fatal("runGenerate returned nil for an empty results directory")
	}
}

// TestRunBenchmarksFailsWhenSystemProducesNoResults is the regression test for
// the other half of the smoke run: dragonboat printed ERROR and the process
// still exited successfully. runBenchmarks must return a non-nil error so main
// exits non-zero. Docker is not available in unit tests, so every system fails
// to run here — which is precisely the condition under test.
func TestRunBenchmarksFailsWhenSystemProducesNoResults(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // no docker binary reachable
	stubPrepareHost(t, nil)
	profileDir := newProfileDir(t)

	err := runBenchmarks(t.Context(), []string{"--benchtime=1x", "--no-build", "--profile=" + profileDir, "dragonboat"})
	if err == nil {
		t.Fatal("runBenchmarks returned nil after the only requested system produced no results")
	}
	if !strings.Contains(err.Error(), "dragonboat") {
		t.Fatalf("error %q does not name the system that failed", err.Error())
	}

	// Every run has somewhere to put the container's console, and the run
	// creates it before starting the container — including this one, which
	// never got a container started at all.
	logPath := filepath.Join(profileDir, "logs", "dragonboat.log")
	if _, statErr := os.Stat(logPath); statErr != nil {
		t.Fatalf("the run left no container log at %s: %v", logPath, statErr)
	}
}

// TestRunContainerPreservesTheWholeConsole pins what makes a perf failure
// diagnosable: capturing the container's stdout only to parse the JSON out of
// it would leave the run log of a failing container with no "--- FAIL:", no
// "=== RUN" and no "ok".
// The container's console must survive verbatim, and the caller must still get
// the stdout it parses.
func TestRunContainerPreservesTheWholeConsole(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("no shell to stand in for a container: %v", err)
	}

	logPath := filepath.Join(t.TempDir(), "dragonboat.log")
	const script = `echo '=== RUN   BenchmarkProposeThroughput_5N_Dragonboat'
echo '    benchmark_test.go:141: propose 17 errors in 10000 iterations'
echo 'raft: node 3 became leader at term 11' >&2
echo '--- FAIL: BenchmarkProposeThroughput_5N_Dragonboat-112'
echo 'FAIL'
exit 1`

	stdout, err := runContainer(exec.CommandContext(t.Context(), "sh", "-c", script), logPath)
	if err == nil {
		t.Fatal("runContainer returned nil for a container that exited 1")
	}

	// The caller still receives stdout: parsing and diagnosis are unaffected.
	for _, want := range []string{"=== RUN", "--- FAIL: BenchmarkProposeThroughput_5N_Dragonboat-112"} {
		if !strings.Contains(string(stdout), want) {
			t.Fatalf("returned stdout is missing %q:\n%s", want, stdout)
		}
	}

	body, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read container log: %v", err)
	}
	// Both streams, verbatim: the test output AND what the engine printed
	// while failing.
	for _, want := range []string{
		"=== RUN   BenchmarkProposeThroughput_5N_Dragonboat",
		"    benchmark_test.go:141: propose 17 errors in 10000 iterations",
		"raft: node 3 became leader at term 11",
		"--- FAIL: BenchmarkProposeThroughput_5N_Dragonboat-112",
		"FAIL",
	} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("container log is missing %q:\n%s", want, body)
		}
	}
}

func TestResolveSystems(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    []string
		wantErr bool
	}{
		{name: "all", args: []string{"all"}, want: knownSystems},
		{name: "comma split with spaces", args: []string{"quicraft", " etcd "}, want: []string{"quicraft", "etcd"}},
		{name: "empty entries ignored", args: []string{"", "etcd"}, want: []string{"etcd"}},
		{name: "unknown", args: []string{"zookeeper"}, wantErr: true},
		{name: "none", args: nil, want: nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := resolveSystems(tt.args)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("resolveSystems(%v) = %v, nil; want error", tt.args, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveSystems(%v): %v", tt.args, err)
			}
			if strings.Join(got, ",") != strings.Join(tt.want, ",") {
				t.Fatalf("resolveSystems(%v) = %v; want %v", tt.args, got, tt.want)
			}
		})
	}
}

// TestExtractDiagnostic asserts the container failure summary picks out the
// lines that explain a failure and drops the benchmark result rows. The input
// is a trimmed copy of the real smoke-run output.
func TestExtractDiagnostic(t *testing.T) {
	output := strings.Join([]string{
		"goos: linux",
		"BenchmarkElectionTime_5N_Dragonboat",
		"BenchmarkElectionTime_5N_Dragonboat-20               \t       9\t 117598100 ns/op",
		"BenchmarkProposeThroughput_5N_Dragonboat",
		"    benchmark_test.go:220: NewNodeHost[3] failed: listen tcp 127.0.0.1:41461: bind: address already in use",
		"--- FAIL: BenchmarkProposeThroughput_5N_Dragonboat-20",
		"BenchmarkStaleRead_5N_Dragonboat",
		"    benchmark_test.go:282: seed propose failed: request dropped as the shard is not ready",
		"--- FAIL: BenchmarkStaleRead_5N_Dragonboat",
		"FAIL",
	}, "\n")

	got := extractDiagnostic(output)
	if len(got) != 5 {
		t.Fatalf("extractDiagnostic returned %d lines, want 5:\n%s", len(got), strings.Join(got, "\n"))
	}
	joined := strings.Join(got, "\n")
	for _, want := range []string{
		"bind: address already in use",
		"--- FAIL: BenchmarkProposeThroughput_5N_Dragonboat-20",
		"shard is not ready",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("diagnostic missing %q:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "ns/op") {
		t.Fatalf("diagnostic kept benchmark result rows:\n%s", joined)
	}
	if strings.Contains(joined, "goos:") {
		t.Fatalf("diagnostic kept the platform header:\n%s", joined)
	}
}

// TestExtractDiagnosticTruncates keeps a pathological container from burying
// the summary it is supposed to be.
func TestExtractDiagnosticTruncates(t *testing.T) {
	lines := make([]string, 0, 200)
	for i := 0; i < 200; i++ {
		lines = append(lines, "--- FAIL: BenchmarkSomething")
	}
	got := extractDiagnostic(strings.Join(lines, "\n"))
	if len(got) != maxDiagnosticLines+1 {
		t.Fatalf("extractDiagnostic returned %d lines; want %d plus a truncation marker",
			len(got), maxDiagnosticLines)
	}
	if !strings.Contains(got[len(got)-1], "truncated") {
		t.Fatalf("last line %q is not a truncation marker", got[len(got)-1])
	}
}

// TestExtractDiagnosticKeepsTheVerdictUnderAFloodOfDetail pins the verdict
// budget. `go test` prints every relayed b.Errorf BEFORE the "--- FAIL:" naming
// the benchmark, so a summary that kept the first maxDiagnosticLines matches and
// stopped cut off at precisely the line the operator needed: the dragonboat run
// relayed 40 tolerated propose errors and then said "(diagnostic truncated)".
// The verdict is not expendable; the detail is.
func TestExtractDiagnosticKeepsTheVerdictUnderAFloodOfDetail(t *testing.T) {
	lines := []string{"=== RUN   BenchmarkProposeThroughput_5N_Dragonboat"}
	for i := 0; i < 200; i++ {
		lines = append(lines, fmt.Sprintf(
			"    benchmark_test.go:141: propose %d failed: request dropped as the shard is not ready", i))
	}
	lines = append(lines,
		"--- FAIL: BenchmarkProposeThroughput_5N_Dragonboat-112",
		"FAIL")

	got := extractDiagnostic(strings.Join(lines, "\n"))
	if len(got) > maxDiagnosticLines+1 {
		t.Fatalf("extractDiagnostic returned %d lines; the budget is %d plus a marker",
			len(got), maxDiagnosticLines)
	}

	verdictAt := slices.Index(got, "--- FAIL: BenchmarkProposeThroughput_5N_Dragonboat-112")
	if verdictAt < 0 {
		t.Fatalf("the verdict naming the failed benchmark was dropped:\n%s", strings.Join(got, "\n"))
	}
	if !slices.Contains(got, "FAIL") {
		t.Fatalf("the trailing FAIL was dropped:\n%s", strings.Join(got, "\n"))
	}

	// Detail is still reported, and still in the container's own order: the
	// verdict reads after the messages that led to it.
	if !strings.Contains(got[0], "benchmark_test.go:141") {
		t.Fatalf("first summary line %q is not the first relayed message", got[0])
	}
	if verdictAt == 0 {
		t.Fatal("the verdict was hoisted above the detail it explains")
	}
	if !strings.Contains(got[len(got)-1], "truncated") {
		t.Fatalf("a summary that dropped detail must say so, got %q", got[len(got)-1])
	}
}

// TestDockerRunErrorNamesTheReason asserts an exit-status-1 container never
// reports only "exit status 1".
func TestDockerRunErrorNamesTheReason(t *testing.T) {
	err := &DockerRunError{
		System: "dragonboat",
		Err:    &exitStatusStub{},
		Diagnostic: []string{
			"benchmark_test.go:220: NewNodeHost[3] failed: listen tcp 127.0.0.1:41461: bind: address already in use",
		},
	}
	msg := err.Error()
	for _, want := range []string{"dragonboat", "exit status 1", "bind: address already in use"} {
		if !strings.Contains(msg, want) {
			t.Fatalf("DockerRunError message %q missing %q", msg, want)
		}
	}

	bare := &DockerRunError{
		System:  "dragonboat",
		Err:     &exitStatusStub{},
		LogPath: "profiles/bench-01/logs/dragonboat.log",
	}
	if !strings.Contains(bare.Error(), "no failure lines found") {
		t.Fatalf("a container with no diagnostics must say so, got %q", bare.Error())
	}
	// A container that said nothing the summary understands is exactly when
	// the operator needs the whole console, so the failure names where it is.
	if !strings.Contains(bare.Error(), "profiles/bench-01/logs/dragonboat.log") {
		t.Fatalf("the failure does not name the container log, got %q", bare.Error())
	}
}

type exitStatusStub struct{}

func (e *exitStatusStub) Error() string { return "exit status 1" }

// failAfterWriter accepts n bytes and then fails every write, standing in for
// a log disk that fills mid-run.
type failAfterWriter struct {
	n    int
	seen int
	err  error
}

func (f *failAfterWriter) Write(p []byte) (int, error) {
	if f.seen >= f.n {
		return 0, f.err
	}
	f.seen += len(p)
	return len(p), nil
}

// TestConsoleLogKeepsDrainingAndReportsTheFailure pins two properties of the
// console tee.
//
// A short write from the log would stop os/exec's copier for that stream, and
// a container with nobody reading its pipe blocks -- so a full log disk would
// turn into a hung benchmark. And a write error would be reported nowhere:
// os/exec drops a copier's error when the process exits non-zero, and a
// deferred Close drops its own always, so a console truncated exactly where
// the late `--- FAIL:` lines land would be presented as complete.
//
// The writer must therefore do two things that pull in opposite directions:
// never short-write (keep draining), and never hide the failure (report it).
func TestConsoleLogKeepsDrainingAndReportsTheFailure(t *testing.T) {
	diskFull := fmt.Errorf("write: no space left on device")
	sink := &failAfterWriter{n: 10, err: diskFull}
	c := &consoleLog{w: sink}

	for _, chunk := range []string{"=== RUN   B\n", "relay 1\n", "relay 2\n", "--- FAIL: B\n"} {
		n, err := c.Write([]byte(chunk))
		if err != nil || n != len(chunk) {
			t.Fatalf("Write(%q) = (%d, %v); the console must keep draining after the "+
				"log fails, or the container blocks on a full pipe", chunk, n, err)
		}
	}
	if got := c.err(); got == nil {
		t.Fatal("err() = nil after the log failed; a truncated console would be " +
			"reported as complete, which is the defect this exists to end")
	} else if got != diskFull {
		t.Fatalf("err() = %v, want the FIRST failure %v", got, diskFull)
	}
}

// TestRunContainerReportsAnIncompleteLog runs a real process through
// runContainer with the log pointed at a path that cannot be written past
// creation, and asserts the incompleteness reaches the caller even though the
// process itself succeeded.
func TestRunContainerReportsAnIncompleteLog(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not on PATH")
	}
	// /dev/full accepts the open and fails every write with ENOSPC, which is
	// exactly the disk-full shape without needing a filesystem to fill.
	if _, err := os.Stat("/dev/full"); err != nil {
		t.Skip("/dev/full not available")
	}

	cmd := exec.CommandContext(t.Context(), "sh", "-c", "echo '=== RUN   B'; echo '--- FAIL: B' >&2; exit 0")
	out, err := runContainer(cmd, "/dev/full")
	if err == nil {
		t.Fatal("runContainer returned nil error with an unwritable log; the " +
			"console is incomplete and the caller was not told")
	}
	if !strings.Contains(err.Error(), "INCOMPLETE") {
		t.Fatalf("error does not say the log is incomplete: %v", err)
	}
	// The container's stdout must still have been captured for parsing --
	// draining continued past the log failure.
	if !strings.Contains(string(out), "=== RUN   B") {
		t.Fatalf("stdout was not captured after the log failed: %q", out)
	}
}

// TestModuleAuthIsTheSectionSixPayload pins the three shapes: a runner-injected
// environment becomes the four K='V' lines the Dockerfile sources, a
// pre-composed GOMODAUTH passes through untouched, and nothing means nothing --
// the public build must not receive a secret made of empty strings.
func TestModuleAuthIsTheSectionSixPayload(t *testing.T) {
	const token = "9f3c0deadbeef"
	runner := map[string]string{
		"GOPRIVATE":          "github.com/jeremyhahn/*",
		"GIT_CONFIG_COUNT":   "1",
		"GIT_CONFIG_KEY_0":   "url.http://x:" + token + "@forge.example/jeremyhahn/.insteadOf",
		"GIT_CONFIG_VALUE_0": "https://github.com/jeremyhahn/",
	}
	getenv := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}

	got := moduleAuth(getenv(runner))
	want := "GOPRIVATE='github.com/jeremyhahn/*'\n" +
		"GIT_CONFIG_COUNT='1'\n" +
		"GIT_CONFIG_KEY_0='url.http://x:" + token + "@forge.example/jeremyhahn/.insteadOf'\n" +
		"GIT_CONFIG_VALUE_0='https://github.com/jeremyhahn/'\n"
	if got != want {
		t.Fatalf("runner environment:\n got %q\nwant %q", got, want)
	}

	if got := moduleAuth(getenv(map[string]string{moduleAuthEnv: "GOPRIVATE='x'\n", "GIT_CONFIG_KEY_0": "ignored"})); got != "GOPRIVATE='x'\n" {
		t.Fatalf("a composed payload must pass through verbatim, got %q", got)
	}
	if got := moduleAuth(getenv(map[string]string{"GOPRIVATE": "github.com/jeremyhahn/*"})); got != "" {
		t.Fatalf("GOPRIVATE without a rewrite is not a credential, got %q", got)
	}
	if got := moduleAuth(getenv(map[string]string{"GIT_CONFIG_KEY_0": "it's"})); !strings.Contains(got, `GIT_CONFIG_KEY_0='it'\''s'`) {
		t.Fatalf("a quote in a value must survive sourcing, got %q", got)
	}
}

// TestBuildImageKeepsTheTokenOffTheCommandLine stands a shell script in for
// docker and checks the credential contract: the token reaches the
// build as a secret through the CLI's environment and appears in no argument,
// and a build with no credentials asks for no secret at all.
func TestBuildImageKeepsTheTokenOffTheCommandLine(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("no shell to stand in for docker: %v", err)
	}
	bin := t.TempDir()
	argv := filepath.Join(bin, "argv")
	payload := filepath.Join(bin, "payload")
	fake := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argv + "\nprintf '%s' \"$GOMODAUTH\" > " + payload + "\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	const token = "9f3c0deadbeef"
	t.Setenv(moduleAuthEnv, "")
	t.Setenv("GOPRIVATE", "github.com/jeremyhahn/*")
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "url.http://x:"+token+"@forge.example/jeremyhahn/.insteadOf")
	t.Setenv("GIT_CONFIG_VALUE_0", "https://github.com/jeremyhahn/")

	if err := buildImage(t.Context(), "quicraft-bench-quicraft", "quicraft/Dockerfile", "/repo"); err != nil {
		t.Fatalf("buildImage: %v", err)
	}
	args, _ := os.ReadFile(argv)
	if !strings.Contains(string(args), "--secret\nid=gomodauth,env="+moduleAuthEnv+"\n") {
		t.Fatalf("the secret was not requested from the environment:\n%s", args)
	}
	if strings.Contains(string(args), token) {
		t.Fatalf("the token is on the docker command line:\n%s", args)
	}
	got, _ := os.ReadFile(payload)
	if !strings.Contains(string(got), "GIT_CONFIG_KEY_0='url.http://x:"+token+"@") {
		t.Fatalf("the payload did not reach docker's environment: %q", got)
	}

	// No credentials: no secret, and nothing left over from the last build.
	for _, k := range moduleAuthVars {
		t.Setenv(k, "")
	}
	if err := buildImage(t.Context(), "quicraft-bench-etcd", "etcd/Dockerfile", "/repo"); err != nil {
		t.Fatalf("buildImage without credentials: %v", err)
	}
	args, _ = os.ReadFile(argv)
	// Only the credentials secret is checked: the runner's apt cache, when
	// DEVCACHE_APT_PROXY is set, is a secret of its own.
	if strings.Contains(string(args), "id=gomodauth") {
		t.Fatalf("a build without credentials asked for the credentials secret:\n%s", args)
	}
	if got, _ := os.ReadFile(payload); len(got) != 0 {
		t.Fatalf("a build without credentials carried a payload: %q", got)
	}
}

// TestRunSystemRefusesAnotherSystemsSuite runs dragonboat through a stand-in
// docker that prints a complete etcd suite. The run must be refused before it
// is saved, or the etcd numbers would be filed as dragonboat's. The same
// stand-in run as etcd must pass, which shows the refusal comes from the name.
func TestRunSystemRefusesAnotherSystemsSuite(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("no shell to stand in for docker: %v", err)
	}
	bin := t.TempDir()
	suite := perfresult.NewBenchmarkSuite("etcd", "test")
	rec := perfresult.NewLatencyRecorder(1)
	rec.Record(time.Millisecond)
	for _, scenario := range perfresult.RequiredScenarios("etcd") {
		suite.AddResult(scenario, 1, time.Millisecond, rec)
	}
	out := filepath.Join(bin, "suite.out")
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	if err := perfresult.WriteSuiteTo(f, suite); err != nil {
		t.Fatalf("write suite: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	fake := "#!/bin/sh\ncat '" + out + "'\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	cfg := runConfig{benchtime: "1x", timeout: "1s", noBuild: true, logDir: t.TempDir()}
	_, err = runSystem(t.Context(), "dragonboat", cfg)
	var mismatch *perfresult.SystemMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("runSystem(dragonboat) with an etcd suite = %v; want *perfresult.SystemMismatchError", err)
	}
	if mismatch.Want != "dragonboat" || mismatch.Got != "etcd" {
		t.Fatalf("mismatch = %+v; want Want dragonboat, Got etcd", mismatch)
	}
	if _, err := runSystem(t.Context(), "etcd", cfg); err != nil {
		t.Fatalf("runSystem(etcd) with an etcd suite: %v", err)
	}
}

// TestBuildImagePassesTheAptProxy stands a shell script in for docker and
// checks that a runner's apt cache reaches the build as the apt_proxy BuildKit
// secret read from DEVCACHE_APT_PROXY, never as a build arg or a value on the
// command line, and that a build with no cache asks for no such secret.
func TestBuildImagePassesTheAptProxy(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("no shell to stand in for docker: %v", err)
	}
	bin := t.TempDir()
	argv := filepath.Join(bin, "argv")
	fake := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argv + "\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(moduleAuthEnv, "")
	for _, k := range moduleAuthVars {
		t.Setenv(k, "")
	}

	const proxy = "http://apt-cache.example:3142"
	t.Setenv("DEVCACHE_APT_PROXY", proxy)
	if err := buildImage(t.Context(), "quicraft-bench-quicraft", "quicraft/Dockerfile", "/repo"); err != nil {
		t.Fatalf("buildImage: %v", err)
	}
	args, _ := os.ReadFile(argv)
	// The proxy reaches the build as a BuildKit secret read from the
	// environment, so neither its name as a build arg nor its value is
	// in the argv (and so in the image history).
	if !strings.Contains(string(args), "--secret\nid=apt_proxy,env=DEVCACHE_APT_PROXY\n") {
		t.Fatalf("the apt proxy was not passed as a build secret:\n%s", args)
	}
	if strings.Contains(string(args), "--build-arg") {
		t.Fatalf("the build passed a build arg:\n%s", args)
	}
	if strings.Contains(string(args), "APT_PROXY=") || strings.Contains(string(args), proxy) {
		t.Fatalf("the apt proxy value is in the docker argv:\n%s", args)
	}
	if !strings.HasSuffix(string(args), "\n/repo\n") {
		t.Fatalf("the build context is not the last argument:\n%s", args)
	}

	t.Setenv("DEVCACHE_APT_PROXY", "")
	if err := buildImage(t.Context(), "quicraft-bench-etcd", "etcd/Dockerfile", "/repo"); err != nil {
		t.Fatalf("buildImage without an apt proxy: %v", err)
	}
	args, _ = os.ReadFile(argv)
	if strings.Contains(string(args), "apt_proxy") || strings.Contains(string(args), "APT_PROXY") {
		t.Fatalf("a build with no apt proxy passed one:\n%s", args)
	}
}

// TestBuildImagePassesTheGoProxy stands a shell script in for docker and
// checks that a caller's GO_BUILD_PROXY reaches the build as the goproxy
// BuildKit secret read from the environment, never as a build arg or a value
// on the command line, and that a build without one asks for no such secret.
func TestBuildImagePassesTheGoProxy(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("no shell to stand in for docker: %v", err)
	}
	bin := t.TempDir()
	argv := filepath.Join(bin, "argv")
	env := filepath.Join(bin, "env")
	fake := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argv + "\nprintf '%s' \"${GO_BUILD_PROXY:-}\" > " + env + "\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(moduleAuthEnv, "")
	for _, k := range moduleAuthVars {
		t.Setenv(k, "")
	}
	t.Setenv("DEVCACHE_APT_PROXY", "")

	const proxy = "http://module-cache.invalid:3000|https://proxy.golang.org"
	t.Setenv("GO_BUILD_PROXY", proxy)
	if err := buildImage(t.Context(), "quicraft-bench-quicraft", "quicraft/Dockerfile", "/repo"); err != nil {
		t.Fatalf("buildImage: %v", err)
	}
	args, _ := os.ReadFile(argv)
	if !strings.Contains(string(args), "--secret\nid=goproxy,env=GO_BUILD_PROXY\n") {
		t.Fatalf("the module proxy was not passed as a build secret:\n%s", args)
	}
	if strings.Contains(string(args), "--build-arg") || strings.Contains(string(args), "GO_BUILD_PROXY=") ||
		strings.Contains(string(args), "module-cache.invalid") {
		t.Fatalf("the module proxy is in the docker argv:\n%s", args)
	}
	if got, _ := os.ReadFile(env); string(got) != proxy {
		t.Fatalf("the goproxy secret's source holds %q, want %q", got, proxy)
	}

	t.Setenv("GO_BUILD_PROXY", "")
	if err := buildImage(t.Context(), "quicraft-bench-etcd", "etcd/Dockerfile", "/repo"); err != nil {
		t.Fatalf("buildImage without a module proxy: %v", err)
	}
	args, _ = os.ReadFile(argv)
	if strings.Contains(string(args), "goproxy") {
		t.Fatalf("a build with no module proxy asked for the goproxy secret:\n%s", args)
	}
}

// TestDockerfilesTakeTheAptProxy reads every benchmark Dockerfile and checks
// that no proxy is declared as an ARG (the image history records build args),
// that each RUN calling apt-get mounts the apt_proxy BuildKit secret and points
// apt at /run/secrets/apt_proxy in that same RUN, and that it removes that
// setting before the layer ends, so the proxy never stays in the image.
func TestDockerfilesTakeTheAptProxy(t *testing.T) {
	for _, sys := range knownSystems {
		t.Run(sys, func(t *testing.T) {
			path := filepath.Join("..", "..", sys, "Dockerfile")
			body, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			// Fold continuation lines so each instruction is one string.
			var instrs []string
			var cur strings.Builder
			for _, line := range strings.Split(string(body), "\n") {
				trimmed := strings.TrimSpace(line)
				if cur.Len() == 0 && (trimmed == "" || strings.HasPrefix(trimmed, "#")) {
					continue
				}
				if strings.HasSuffix(trimmed, "\\") {
					cur.WriteString(strings.TrimSuffix(trimmed, "\\") + " ")
					continue
				}
				cur.WriteString(trimmed)
				instrs = append(instrs, cur.String())
				cur.Reset()
			}

			aptRuns := 0
			for _, in := range instrs {
				switch {
				case strings.HasPrefix(in, "ARG ") && strings.Contains(strings.ToUpper(in), "PROXY"):
					t.Errorf("%s: a proxy is declared as a build arg, which the image history records:\n%s", path, in)
				case strings.HasPrefix(in, "RUN ") && strings.Contains(in, "apt-get"):
					aptRuns++
					if !strings.HasPrefix(in, "RUN --mount=type=secret,id=apt_proxy ") {
						t.Errorf("%s: RUN calls apt-get without mounting the apt_proxy secret:\n%s", path, in)
					}
					if !strings.Contains(in, "/run/secrets/apt_proxy") {
						t.Errorf("%s: RUN calls apt-get without reading /run/secrets/apt_proxy:\n%s", path, in)
					}
					if strings.Contains(in, "$APT_PROXY") {
						t.Errorf("%s: RUN still reads the proxy from $APT_PROXY:\n%s", path, in)
					}
					if !strings.Contains(in, "rm -f /etc/apt/apt.conf.d/01proxy") {
						t.Errorf("%s: RUN leaves the apt proxy setting in the image:\n%s", path, in)
					}
				}
			}
			if aptRuns == 0 {
				t.Fatalf("%s: no RUN calls apt-get; the check would pass vacuously", path)
			}
		})
	}
}
