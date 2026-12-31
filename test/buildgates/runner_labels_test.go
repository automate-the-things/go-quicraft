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
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// runnerLabelsTests is the preflight step `Runner labels`'s own
// test, from the CI template: it reads the step's python out of ci.yml, runs
// its permitted and forbidden cases, and reads every job's runs-on in ci.yml
// with the step's own reader.
const runnerLabelsTests = "testdata/runner-labels-tests.py"

// suiteTempParentMax is the longest parent directory suiteTempDir uses. Linux
// limits the path of a Unix socket to 107 bytes, and code-review-v5200-tests.py
// binds s.sock in a tempfile.TemporaryDirectory() of its own below its TMPDIR.
// That takes, after the parent:
//
//	/suite-4294967295  17 bytes, the longest name os.MkdirTemp makes here
//	/tmpabcdefgh       12 bytes, Python's directory
//	/s.sock             7 bytes
const suiteTempParentMax = 107 - 17 - 12 - 7

// suiteTempShortParent is the parent suiteTempDir uses when the inherited
// temporary directory is too long or cannot be written to.
const suiteTempShortParent = "/tmp"

// makeSuiteTempDir makes a directory with a short name in the first of parents
// that is short enough for a script's socket and can be written to. Its error
// names every parent it refused. Each parent is made absolute before it is
// measured, as Python's tempfile does with TMPDIR, so the result is absolute.
func makeSuiteTempDir(parents ...string) (string, error) {
	var refused []error
	for _, parent := range parents {
		abs, err := filepath.Abs(parent)
		if err != nil {
			refused = append(refused, fmt.Errorf("make %q absolute: %w", parent, err))
			continue
		}
		if len(abs) > suiteTempParentMax {
			refused = append(refused, fmt.Errorf("%s is longer than %d bytes: no room for a socket path below it", abs, suiteTempParentMax))
			continue
		}
		dir, err := os.MkdirTemp(abs, "suite-")
		if err == nil {
			return dir, nil
		}
		refused = append(refused, err)
	}
	return "", errors.Join(refused...)
}

// suiteTempDir makes the TMPDIR of one template test script and removes it when
// the test ends. t.TempDir puts the full test name in the path, which leaves a
// script too little room for the path of its Unix socket (suiteTempParentMax).
func suiteTempDir(t *testing.T) string {
	t.Helper()
	dir, err := makeSuiteTempDir(os.TempDir(), suiteTempShortParent)
	if err != nil {
		t.Fatalf("no directory for the script's TMPDIR: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("remove the script's TMPDIR: %v", err)
		}
	})
	return dir
}

// TestSuiteTempDir pins that each script's TMPDIR is its own, has a short name
// without the test's name in it, and is gone when the test ends. It is made in
// the inherited temporary directory, or in the short parent when that one does
// not exist.
func TestSuiteTempDir(t *testing.T) {
	base, err := makeSuiteTempDir(suiteTempShortParent)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(base); err != nil {
			t.Error(err)
		}
	})
	for _, tc := range []struct {
		name, inherited, parent string
	}{
		{"inherited", base, base},
		{"inherited does not exist", filepath.Join(base, "missing"), suiteTempShortParent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("TMPDIR", tc.inherited)
			var a, b string
			t.Run("made", func(t *testing.T) {
				a, b = suiteTempDir(t), suiteTempDir(t)
				if a == b {
					t.Errorf("two scripts share %s", a)
				}
				for _, dir := range []string{a, b} {
					if name := filepath.Base(dir); filepath.Dir(dir) != tc.parent || len(name) > 20 || strings.Contains(name, "Test") {
						t.Errorf("TMPDIR %s is not a short name directly in %s", dir, tc.parent)
					}
					if info, err := os.Stat(dir); err != nil || !info.IsDir() {
						t.Errorf("TMPDIR %s is no directory: %v", dir, err)
					}
				}
			})
			for _, dir := range []string{a, b} {
				if _, err := os.Stat(dir); !os.IsNotExist(err) {
					t.Errorf("TMPDIR %s is left after the test: %v", dir, err)
				}
			}
		})
	}
}

// TestSuiteTempDirLeavesRoomForASocket sets inherited temporary directories of
// several lengths and binds a socket where code-review-v5200-tests.py does. A
// parent that leaves room is used; a longer one is replaced by the short one. A
// relative one is measured by its absolute path.
func TestSuiteTempDirLeavesRoomForASocket(t *testing.T) {
	for _, tc := range []struct {
		name      string
		length    int  // of the inherited TMPDIR as an absolute path
		relative  bool // TMPDIR is ".", in a directory of that length
		inherited bool
	}{
		{"short", 40, false, true},
		{"longest that leaves room", suiteTempParentMax, false, true},
		{"one byte too long", suiteTempParentMax + 1, false, false},
		{"longer than a socket path", 150, false, false},
		{"relative that leaves room", suiteTempParentMax, true, true},
		{"relative, one byte too long", suiteTempParentMax + 1, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, err := makeSuiteTempDir(suiteTempShortParent)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.RemoveAll(base); err != nil {
					t.Error(err)
				}
			})
			tmp := filepath.Join(base, strings.Repeat("d", tc.length-len(base)-1))
			if err := os.Mkdir(tmp, 0o700); err != nil {
				t.Fatal(err)
			}
			if tc.relative {
				t.Chdir(tmp)
				t.Setenv("TMPDIR", ".")
			} else {
				t.Setenv("TMPDIR", tmp)
			}
			parent := suiteTempShortParent
			if tc.inherited {
				parent = tmp
			}

			var dir string
			t.Run("made", func(t *testing.T) {
				dir = suiteTempDir(t)
				if filepath.Dir(dir) != parent {
					t.Errorf("TMPDIR %s is not directly in %s", dir, parent)
				}
				own := filepath.Join(dir, "tmpabcdefgh") // as long as Python's names
				if err := os.Mkdir(own, 0o700); err != nil {
					t.Fatal(err)
				}
				var lc net.ListenConfig
				l, err := lc.Listen(t.Context(), "unix", filepath.Join(own, "s.sock"))
				if err != nil {
					t.Fatalf("bind a script's socket: %v", err)
				}
				if err := l.Close(); err != nil {
					t.Error(err)
				}
			})
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Errorf("TMPDIR %s is left after the test: %v", dir, err)
			}
		})
	}
}

// TestSuiteTempDirNamesTheRefusedParents pins that the helper reports each
// parent it could not use when none is left.
func TestSuiteTempDirNamesTheRefusedParents(t *testing.T) {
	t.Parallel()
	long := "/" + strings.Repeat("d", suiteTempParentMax)
	const missing = "/nonexistent-suite-parent"
	dir, err := makeSuiteTempDir(long, missing)
	if err == nil {
		t.Fatalf("made %s, want an error", dir)
	}
	for _, parent := range []string{long, missing} {
		if !strings.Contains(err.Error(), parent) {
			t.Errorf("the error does not name %s: %v", parent, err)
		}
	}
}

// TestSuiteTempDirNamesAnUnresolvableParent pins that a relative parent is
// named, with the cause, when the working directory it depends on is gone. It
// runs with the inherited TMPDIR and with a relative one, for which the test
// must make its own directory's path absolute. It changes the working
// directory, so it is not parallel.
func TestSuiteTempDirNamesAnUnresolvableParent(t *testing.T) {
	// Made here, as a subtest's t.TempDir would fix the parent of its later ones.
	work, err := filepath.Abs(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Run("inherited TMPDIR", testUnresolvableParent)
	t.Run("relative TMPDIR", func(t *testing.T) {
		t.Chdir(work)
		t.Setenv("TMPDIR", ".")
		testUnresolvableParent(t)
	})
}

// testUnresolvableParent is one case of
// TestSuiteTempDirNamesAnUnresolvableParent.
func testUnresolvableParent(t *testing.T) {
	t.Helper()
	// Absolute, as a relative TMPDIR makes t.TempDir relative too.
	cwd, err := filepath.Abs(filepath.Join(t.TempDir(), "removed"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(cwd, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(cwd)
	t.Setenv("PWD", "") // os.Getwd must ask the system
	if err := os.Remove(cwd); err != nil {
		t.Fatal(err)
	}
	_, cause := filepath.Abs("relative-parent")
	if cause == nil {
		t.Fatal("a relative path is resolved in a removed working directory")
	}

	long := "/" + strings.Repeat("d", suiteTempParentMax)
	dir, err := makeSuiteTempDir("relative-parent", long)
	if err == nil {
		t.Fatalf("made %s, want an error", dir)
	}
	for _, parent := range []string{"relative-parent", long} {
		if !strings.Contains(err.Error(), parent) {
			t.Errorf("the error does not name %s: %v", parent, err)
		}
	}
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the error does not wrap the cause %v: %v", cause, err)
	}
}

// runTemplateTests runs one of the CI template's python test scripts, with env
// added to the process environment, and fails unless it exits 0 and reports
// ALL PASS.
func runTemplateTests(t *testing.T, script string, env ...string) {
	t.Helper()
	py, err := exec.LookPath("python3")
	if err != nil {
		// LOCAL (CI wave 1): the preflight Runner template tests step is
		// gone (TestPreflightHasNoRunnerTemplateTestsStep). ci-template
		// v1.78: the template-harness job sets CI_REQUIRE_PYTHON3=1, under
		// which a missing python3 fails; elsewhere it skips.
		if os.Getenv("CI_REQUIRE_PYTHON3") == "1" {
			t.Fatalf("python3 not found and CI_REQUIRE_PYTHON3=1: %s must run (ci-template v1.78)", script)
		}
		t.Skipf("python3 not found; %s needs it", script)
	}
	// -B: a script that imports a file beside it (ci_data.py) leaves no
	// __pycache__ in the checkout.
	defer holdCommandSlot()()
	cmd := exec.CommandContext(t.Context(), py, "-I", "-B", script)
	cmd.Env = append(os.Environ(), append(env, "TMPDIR="+suiteTempDir(t))...)
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "ALL PASS") {
		t.Fatalf("%s: err %v, want exit 0 and ALL PASS; output:\n%s", script, err, out)
	}
}

func TestRunnerLabelsStepRejects(t *testing.T) {
	t.Parallel()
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

// TestRunnerTemplateScripts runs the template test scripts listed in cases,
// each with its arguments (runner-labels, runner-select and row-job have Go
// wrappers of their own). It skips where python3 is absent,
// unless CI_REQUIRE_PYTHON3=1 is
// set: then a missing python3 fails the test (ci-template v1.78). ci.yml's
// template-harness job sets it on a hosted runner, so CI never passes on a
// skip.
func TestRunnerTemplateScripts(t *testing.T) {
	t.Parallel()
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
		{"testdata/code-review-v5150-tests.py", cr},
		{"testdata/code-review-v5152-tests.py", cr},
		{"testdata/code-review-v5160-tests.py", cr},
		{"testdata/code-review-v5161-tests.py", cr},
		{"testdata/code-review-v5162-tests.py", cr},
		{"testdata/code-review-v5180-tests.py", cr},
		{"testdata/code-review-v5190-tests.py", cr},
		{"testdata/code-review-v5200-tests.py", cr},
		{"testdata/code-review-v5206-tests.py", cr},
		{"testdata/code-review-v5211-tests.py", cr},
		{"testdata/code-review-v5212-tests.py", cr},
		{"testdata/code-review-v5220-tests.py", cr},
		{"testdata/code-review-v5230-tests.py", cr},
		{"testdata/code-review-v5240-tests.py", cr},
		{"testdata/code-review-v5250-tests.py", cr},
		{"testdata/code-review-v5260-tests.py", cr},
		{"testdata/code-review-v5262-tests.py", cr},
		{"testdata/hold-tests.py"},
		{"testdata/ci-gate-cancel-tests.py"},
		{"testdata/main-proof-tests.py", ci},
		{"testdata/gomod-govulncheck-tests.py", ci},
		{"testdata/template-harness-tests.py", ci},
		{"testdata/toolchain-image-tests.py", ci},
		{"testdata/ci-image-once-tests.py"},
		{"testdata/ci-trigger-gate-name-tests.py", ci},
		{"testdata/ci-v184-tests.py", ci},
		{"testdata/ci-v185-tests.py", ci},
		{"testdata/ci-v186-tests.py", ci},
		{"testdata/ci-download-timeout-tests.py"},
		{"testdata/ci-docs-push-tests.py"},
		{"testdata/spec-roadmap-check-tests.py"},
	}
	const script = "the template test scripts"
	py, err := exec.LookPath("python3")
	if err != nil {
		if os.Getenv("CI_REQUIRE_PYTHON3") == "1" {
			t.Fatalf("python3 not found and CI_REQUIRE_PYTHON3=1: %s must run (ci-template v1.78)", script)
		}
		t.Skipf("python3 not found; %s needs it", script)
	}
	// ci-v186-tests.py's wiring checks read ci.yml with PyYAML, which not
	// every host has; without it they read this JSON copy, parsed here from
	// the same ci.yml (#1512), so they run on every host.
	ciJSON := workflowJSON(t, ci)
	for _, c := range cases {
		t.Run(c[0], func(t *testing.T) {
			// Every script works only below its TMPDIR, reads the checkout
			// without writing to it, binds no fixed port (code-review-v5200's
			// socket is in its temporary directory) and has no deadline near
			// its run time, so the scripts run in parallel with each other
			// (#1202) and with the package's other tests (#2048). TMPDIR is a
			// directory of the script's own because code-review-v5200 also
			// writes files with fixed names directly in it: with a shared
			// /tmp, two runs of this package on one host read each other's
			// (#2375).
			t.Parallel()
			tmp := suiteTempDir(t)
			// -B: ci-v185-tests.py and ci-v186-tests.py import ci_data.py; no
			// __pycache__ is left in the checkout.
			args := append([]string{"-I", "-B"}, c...)
			defer holdCommandSlot()()
			cmd := exec.CommandContext(t.Context(), py, args...)
			cmd.Env = gitFixtureEnv(append(os.Environ(), "CI_WORKFLOW_JSON="+ciJSON, "TMPDIR="+tmp))
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("%s: err %v, want exit 0; output:\n%s", c[0], err, out)
			}
		})
	}
}

// workflowJSON parses the workflow at path and writes it as JSON to a file in
// t's temporary directory, returning the file's path.
func workflowJSON(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var wf map[string]any
	if err := yaml.Unmarshal(raw, &wf); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	b, err := json.Marshal(wf)
	if err != nil {
		t.Fatalf("%s as JSON: %v", path, err)
	}
	out := filepath.Join(t.TempDir(), "ci.json")
	if err := os.WriteFile(out, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return out
}

// TestTemplateHarnessJobRequiresPython3 pins ci.yml's template-harness job:
// ci-template v1.78's job with CI_REQUIRE_PYTHON3=1, running the wrappers that
// skip without python3 through TEMPLATE_HARNESS_TEST, so the scripts never pass
// CI on a skip; CI Gate needs it and checks it as code. It takes the light pool
// (v1.90.0) only under the condition of lightRunsOn: on github.com, with
// CI_RUNNER_POOL=balanced and CI_LIGHT_RUNNER naming one of the three permitted
// labels, for a push to main or a pull request from this repository. Otherwise,
// in a merge_group run too, it falls back to the hosted ubuntu-latest runner on
// github.com, and to `batch` anywhere else.
func TestTemplateHarnessJobRequiresPython3(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	body := string(raw)
	job := regexp.MustCompile(`(?m)^  template-harness:\n(?:(?:    |      |\n).*\n)*`).FindString(body)
	if job == "" {
		t.Fatalf("%s has no template-harness job (ci-template v1.78)", ciWorkflowPath)
	}
	for _, want := range []string{
		"\n    runs-on: ${{ " + lightRunsOn + "github.server_url == 'https://github.com' && 'ubuntu-latest' || 'batch' }}",
		"\n      CI_REQUIRE_PYTHON3: '1'\n",
		`eval "go test -count=1 -v ${TEMPLATE_HARNESS_TEST}"`,
	} {
		if !strings.Contains(job, want) {
			t.Errorf("ci.yml's template-harness job lacks %q", want)
		}
	}
	const harness = `  TEMPLATE_HARNESS_TEST: "./test/buildgates -run 'TemplateScripts|RunnerLabels|RunnerSelect|RowJob'"`
	if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(harness)).MatchString(body) {
		t.Errorf("%s's TEMPLATE_HARNESS_TEST is not %s", ciWorkflowPath, harness)
	}
	// Not anchored on `\]$`: the template's ci-gate needs line ends in a
	// comment.
	if !regexp.MustCompile(`(?m)^    needs: \[[^\]]*\btemplate-harness\b[^\]]*\]`).MatchString(body) {
		t.Errorf("no job needs template-harness; %s must", gateJobName)
	}
	if !regexp.MustCompile(`(?m)^          check template-harness "\$\{\{ needs\.template-harness\.result \}\}" code\b`).MatchString(body) {
		t.Errorf("%s does not check template-harness as code", gateJobName)
	}
}
