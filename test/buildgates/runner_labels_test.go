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

package buildgates

import (
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

// runnerLabelsTests is the preflight step `Runner labels (ruling 633)`'s own
// test, from the CI template: it reads the step's python out of ci.yml, runs
// its permitted and forbidden cases, and reads every job's runs-on in ci.yml
// with the step's own reader.
const runnerLabelsTests = "testdata/runner-labels-tests.py"

// runTemplateTests runs one of the CI template's python test scripts and
// fails unless it exits 0 and reports ALL PASS.
func runTemplateTests(t *testing.T, script string) {
	t.Helper()
	py, err := exec.LookPath("python3")
	if err != nil {
		// LOCAL (CI wave 1): the preflight Runner template tests step is
		// gone (TestPreflightHasNoRunnerTemplateTestsStep); a host without
		// python3 skips here.
		t.Skipf("python3 not found; %s needs it", script)
	}
	out, err := exec.CommandContext(t.Context(), py, "-I", script).CombinedOutput()
	if err != nil || !strings.Contains(string(out), "ALL PASS") {
		t.Fatalf("%s: err %v, want exit 0 and ALL PASS; output:\n%s", script, err, out)
	}
}

func TestRunnerLabelsStepRejects(t *testing.T) {
	runTemplateTests(t, runnerLabelsTests)
}

// TestPreflightHasNoRunnerTemplateTestsStep pins that the preflight Runner
// template tests step, removed in CI wave 1, stays removed: the template test
// scripts run through their Go wrappers in this package instead.
func TestPreflightHasNoRunnerTemplateTestsStep(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatal(err)
	}
	body := string(raw)
	start := strings.Index(body, "\n  preflight:\n")
	if start < 0 {
		t.Fatal("ci.yml has no preflight job")
	}
	job := body[start+len("\n  preflight:\n"):]
	if loc := regexp.MustCompile(`\n  [^ \n]`).FindStringIndex(job); loc != nil {
		job = job[:loc[0]]
	}
	// LOCAL (CI wave 1): the step is gone; the scripts run through their
	// Go wrappers (runTemplateTests, TestRunnerTemplateScripts).
	if strings.Contains(job, "- name: Runner template tests") {
		t.Error("preflight still has the Runner template tests step; CI wave 1 removed it")
	}
	for _, script := range []string{runnerLabelsTests, runnerSelectTests, rowJobTests} {
		if strings.Contains(job, "python3 -I test/buildgates/"+script) {
			t.Errorf("preflight still runs %q", script)
		}
	}
}

// TestRunnerTemplateScripts runs, with the arguments the removed preflight
// Runner template tests step gave them, the template test scripts that have
// no Go wrapper of their own (runner-labels, runner-select and row-job have
// theirs). It skips where python3 is absent.
func TestRunnerTemplateScripts(t *testing.T) {
	const ci = "../../.github/workflows/ci.yml"
	const cr = "../../.github/workflows/code-review.yml"
	cases := [][]string{
		{"testdata/merge-queue-tests.py"},
		{"testdata/code-review-v51213-tests.py", cr},
		{"testdata/code-review-v51214-tests.py", cr},
		{"testdata/code-review-v51215-tests.py", cr},
		{"testdata/code-review-v5141-tests.py", cr},
		{"testdata/code-review-v5142-tests.py", cr},
		{"testdata/code-review-v5143-tests.py", cr},
		{"testdata/code-review-v5144-tests.py", cr},
		{"testdata/code-review-v5145-tests.py", cr},
		{"testdata/code-review-v5147-tests.py", cr},
		{"testdata/hold-tests.py"},
		{"testdata/ci-gate-cancel-tests.py"},
		{"testdata/main-proof-tests.py", ci},
		{"testdata/gomod-govulncheck-tests.py", ci},
	}
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not found; the template test scripts need it")
	}
	for _, c := range cases {
		t.Run(c[0], func(t *testing.T) {
			args := append([]string{"-I"}, c...)
			out, err := exec.CommandContext(t.Context(), py, args...).CombinedOutput()
			if err != nil {
				t.Fatalf("%s: err %v, want exit 0; output:\n%s", c[0], err, out)
			}
		})
	}
}
