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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-quicraft/test/performance/perfresult"
)

// containerScriptDeadline bounds one runBenchmarks call against the scripted
// docker, which only prints a file.
const containerScriptDeadline = time.Minute

// containerScript is a stand-in for the docker binary. For each image it knows
// it prints a prepared suite and exits 0; any other command line exits 1.
type containerScript struct {
	dir string
}

// newContainerScript puts the script first on PATH as docker.
func newContainerScript(t *testing.T) *containerScript {
	t.Helper()
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skipf("no shell to stand in for docker: %v", err)
	}
	c := &containerScript{dir: t.TempDir()}
	script := `#!/bin/sh
dir='` + c.dir + `'
printf '%s\n' "$1" >> "$dir/calls"
for arg in "$@"; do
	if [ -f "$dir/$arg.suite" ]; then
		printf '%s\n' "$@" > "$dir/$arg.args"
		cat "$dir/$arg.suite"
		exit 0
	fi
done
echo "no suite prepared for: $*" >&2
exit 1
`
	if err := os.WriteFile(filepath.Join(c.dir, "docker"), []byte(script), 0o755); err != nil {
		t.Fatalf("write the docker script: %v", err)
	}
	t.Setenv("PATH", c.dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return c
}

// prints makes a run of image print suite the way an engine's container does.
func (c *containerScript) prints(t *testing.T, image string, suite *perfresult.BenchmarkSuite) {
	t.Helper()
	var out bytes.Buffer
	if err := perfresult.WriteSuiteTo(&out, suite); err != nil {
		t.Fatalf("write the %s suite: %v", suite.System, err)
	}
	if err := os.WriteFile(filepath.Join(c.dir, image+".suite"), out.Bytes(), 0o644); err != nil {
		t.Fatalf("store the output of %s: %v", image, err)
	}
}

// lines returns the lines of a file the script wrote.
func (c *containerScript) lines(t *testing.T, name string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(c.dir, name))
	if err != nil {
		t.Fatalf("the docker script recorded no %s: %v", name, err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

// containerImage names the image an engine's benchmarks run in.
func containerImage(system string) string {
	if system == "openraft" {
		return openraftImage
	}
	return dockerGoSystems[system].image
}

// containerSuite is a complete suite for system: ops operations in every
// scenario its harness always runs.
func containerSuite(system string, ops int) *perfresult.BenchmarkSuite {
	suite := perfresult.NewBenchmarkSuite(system, "scripted")
	rec := perfresult.NewLatencyRecorder(1)
	rec.Record(2 * time.Millisecond)
	for _, scenario := range perfresult.RequiredScenarios(system) {
		suite.AddResult(scenario, ops, 2*time.Millisecond, rec)
	}
	return suite
}

// runScripted is runBenchmarks under a deadline.
func runScripted(t *testing.T, args ...string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), containerScriptDeadline)
	defer cancel()
	err := runBenchmarks(ctx, args)
	if ctx.Err() != nil {
		t.Fatalf("runBenchmarks did not finish within %s: %v", containerScriptDeadline, err)
	}
	return err
}

// TestRunKeepsStoredResultsWhenSuiteIsIncomplete covers a container that exits
// 0 with a partial suite: the system is reported as failed and the results
// already stored for it are left alone. A complete suite replaces them.
func TestRunKeepsStoredResultsWhenSuiteIsIncomplete(t *testing.T) {
	const system = "quicraft"
	required := perfresult.RequiredScenarios(system)
	if len(required) == 0 {
		t.Fatalf("no required scenarios for %s", system)
	}
	const newOps = 7

	for _, tc := range []struct {
		name     string
		change   func(*perfresult.BenchmarkSuite)
		complete bool
	}{
		{
			name:   "required scenario missing",
			change: func(s *perfresult.BenchmarkSuite) { delete(s.Results, required[0]) },
		},
		{
			name: "required scenario with zero operations",
			change: func(s *perfresult.BenchmarkSuite) {
				s.AddResult(required[0], 0, 0, perfresult.NewLatencyRecorder(1))
			},
		},
		{
			name:     "complete",
			change:   func(*perfresult.BenchmarkSuite) {},
			complete: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubPrepareHost(t, nil)
			docker := newContainerScript(t)
			suite := containerSuite(system, newOps)
			tc.change(suite)
			docker.prints(t, containerImage(system), suite)

			profileDir := newProfileDir(t, system)
			stored := filepath.Join(profileDir, "results", system+".json")
			before, err := os.ReadFile(stored)
			if err != nil {
				t.Fatalf("read the stored results: %v", err)
			}

			err = runScripted(t, "--no-build", "--profile="+profileDir, system)

			// The script must have run, or the outcome says nothing about
			// what the container printed.
			if calls := docker.lines(t, "calls"); !slices.Equal(calls, []string{"run"}) {
				t.Fatalf("docker calls = %q, want one run", calls)
			}
			after, readErr := os.ReadFile(stored)
			if readErr != nil {
				t.Fatalf("read the results after the run: %v", readErr)
			}

			if !tc.complete {
				var failed *SystemsFailedError
				if !errors.As(err, &failed) {
					t.Errorf("runBenchmarks error = %v, want a *SystemsFailedError", err)
				} else if !slices.Equal(failed.Failed, []string{system}) {
					t.Errorf("Failed = %q, want only %s", failed.Failed, system)
				}
				if !bytes.Equal(before, after) {
					t.Errorf("an incomplete run changed the stored results:\nbefore %s\nafter %s", before, after)
				}
				return
			}

			if err != nil {
				t.Fatalf("runBenchmarks with a complete suite: %v", err)
			}
			var got perfresult.BenchmarkSuite
			if err := json.Unmarshal(after, &got); err != nil {
				t.Fatalf("parse the stored results: %v", err)
			}
			for _, scenario := range required {
				if r := got.Results[scenario]; r == nil || r.Ops != newOps {
					t.Errorf("stored %s = %+v, want the new run's %d operations", scenario, r, newOps)
				}
			}
		})
	}
}

// hasAdjacent reports whether args holds flag directly followed by value.
func hasAdjacent(args []string, flag, value string) bool {
	for i := 1; i < len(args); i++ {
		if args[i-1] == flag && args[i] == value {
			return true
		}
	}
	return false
}

// TestEveryEngineRunsUnderTheSameContainerConditions checks the docker command
// line of all four engines: the same network, the same temporary directory, no
// extra privileges, and the benchtime and timeout that were asked for.
func TestEveryEngineRunsUnderTheSameContainerConditions(t *testing.T) {
	const (
		benchtime = "7s"
		timeout   = "123s"
	)
	engines := []string{"quicraft", "etcd", "dragonboat", "openraft"}

	stubPrepareHost(t, nil)
	benchTmp := t.TempDir()
	t.Setenv("BENCH_TMPDIR", benchTmp)
	docker := newContainerScript(t)
	for _, system := range engines {
		docker.prints(t, containerImage(system), containerSuite(system, 1))
	}

	args := append([]string{"--no-build", "--benchtime=" + benchtime, "--timeout=" + timeout,
		"--profile=" + newProfileDir(t)}, engines...)
	if err := runScripted(t, args...); err != nil {
		t.Fatalf("runBenchmarks: %v", err)
	}

	if calls := docker.lines(t, "calls"); !slices.Equal(calls, []string{"run", "run", "run", "run"}) {
		t.Errorf("docker calls = %q, want exactly four run calls", calls)
	}
	for _, system := range engines {
		t.Run(system, func(t *testing.T) {
			image := containerImage(system)
			argv := docker.lines(t, image+".args")
			at := slices.Index(argv, image)
			if at < 0 {
				t.Fatalf("docker %q does not name the image %s", argv, image)
			}
			// What precedes the image is for docker, what follows it is for
			// the engine: an option on the wrong side has no effect.
			options, engineArgs := argv[:at], argv[at+1:]

			if !slices.Contains(options, "--network=host") {
				t.Errorf("docker options %q lack host networking", options)
			}
			if !hasAdjacent(options, "-v", benchTmp+":/bench-tmp") {
				t.Errorf("docker options %q do not mount %s at /bench-tmp", options, benchTmp)
			}
			if !hasAdjacent(options, "-e", "TMPDIR=/bench-tmp") {
				t.Errorf("docker options %q do not set TMPDIR=/bench-tmp", options)
			}
			for _, option := range options {
				if strings.HasPrefix(option, "--privileged") {
					t.Errorf("the container runs with %s", option)
				}
			}

			prefix := "-test."
			if system == "openraft" {
				prefix = "--"
			}
			for _, want := range []string{prefix + "benchtime=" + benchtime, prefix + "timeout=" + timeout} {
				if !slices.Contains(engineArgs, want) {
					t.Errorf("engine arguments %q lack %s", engineArgs, want)
				}
			}
		})
	}
}
