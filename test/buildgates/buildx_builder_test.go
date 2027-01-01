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
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// pinnedBuildKitImage is the BuildKit image the self-hosted builder runs,
// pinned by digest so a moved tag never changes what builds the CI images.
const pinnedBuildKitImage = "moby/buildkit:v0.35.1@sha256:baf6138eb8c37644800c7c913fba051e840ebb9ba13eaf92d92ef9a1712d0b4c"

// makeVarDef returns a Makefile variable's definition, its continuation lines
// joined, for the first line that assigns name with =, ?=, := or +=. It fails
// when the variable is absent, so a rename fails here instead of passing.
func makeVarDef(t *testing.T, makefile, name string) string {
	t.Helper()
	lines := strings.Split(makefile, "\n")
	for i, line := range lines {
		rest, ok := strings.CutPrefix(line, name)
		if !ok {
			continue
		}
		rest = strings.TrimLeft(rest, " ")
		if !strings.HasPrefix(rest, "=") && !strings.HasPrefix(rest, "?=") &&
			!strings.HasPrefix(rest, ":=") && !strings.HasPrefix(rest, "+=") {
			continue
		}
		def := []string{line}
		for j := i; strings.HasSuffix(lines[j], "\\") && j+1 < len(lines); j++ {
			def = append(def, strings.TrimSpace(lines[j+1]))
		}
		return strings.Join(def, "\n")
	}
	t.Fatalf("Makefile defines no variable %s; if it was renamed, re-point this test.", name)
	return ""
}

// TestBuildxBuilderPinnedImage checks that the self-hosted builder runs the
// BuildKit image pinned by digest and nothing else.
func TestBuildxBuilderPinnedImage(t *testing.T) {
	mk := readRepoFile(t, makefilePath)

	if got := makeVarDef(t, mk, "BUILDKIT_IMAGE"); got != "BUILDKIT_IMAGE := "+pinnedBuildKitImage {
		t.Errorf("BUILDKIT_IMAGE is %q, want %q: the builder's BuildKit image is pinned by digest", got, "BUILDKIT_IMAGE := "+pinnedBuildKitImage)
	}
	setup := makeVarDef(t, mk, "BUILDX_SETUP")
	for _, want := range []string{
		"--driver docker-container",
		"--driver-opt 'image=$(BUILDKIT_IMAGE)'",
		"--driver-opt 'cgroup-parent=$(BUILDX_CGROUP_PARENT)'",
	} {
		if !strings.Contains(setup, want) {
			t.Errorf("BUILDX_SETUP lacks %q:\n%s", want, setup)
		}
	}
	if n := strings.Count(setup, "--driver-opt 'image="); n != 1 {
		t.Errorf("BUILDX_SETUP sets the BuildKit image %d times, want once:\n%s", n, setup)
	}
	if got := makeVarDef(t, mk, "BUILDX_CGROUP_PARENT"); got != "BUILDX_CGROUP_PARENT ?= ci.slice" {
		t.Errorf("BUILDX_CGROUP_PARENT is %q, want the CI slice: %q", got, "BUILDX_CGROUP_PARENT ?= ci.slice")
	}
}

// TestBuildxBuilderPerJobRemoved checks that each build's builder is named for
// its job and is removed when the recipe's shell exits, on failure, INT or
// TERM as on success.
func TestBuildxBuilderPerJobRemoved(t *testing.T) {
	mk := readRepoFile(t, makefilePath)
	setup := makeVarDef(t, mk, "BUILDX_SETUP")

	for _, want := range []string{
		// The name is the job's: run, attempt and job id, plus the shell's PID.
		// A matrix leg's BUILDX_LEG keeps sibling legs' builders apart (#1418).
		`builder="go-quicraft-ci-$${GITHUB_RUN_ID:-local}-$${GITHUB_RUN_ATTEMPT:-0}-$${GITHUB_JOB:-job}-$${BUILDX_LEG:+$${BUILDX_LEG}-}$$$$"`,
		// Removed on any exit of the recipe's shell, the build failed or not,
		// and a failed removal (but "no builder") fails the target (#1418).
		`trap 'rc=$$?; "$(CURDIR)/scripts/ci-buildx-reap.sh" "$$builder" >/dev/null || { [ $$rc -ne 0 ] || rc=1; }; exit $$rc' EXIT`,
		// A signal exits through the EXIT trap.
		"trap 'exit 130' INT",
		"trap 'exit 143' TERM",
		`--name "$$builder"`,
	} {
		if !strings.Contains(setup, want) {
			t.Errorf("BUILDX_SETUP lacks %q:\n%s", want, setup)
		}
	}
	if i, j := strings.Index(setup, "EXIT"), strings.Index(setup, "docker buildx create"); i < 0 || j < 0 || i > j {
		t.Errorf("BUILDX_SETUP must set its EXIT trap before it creates the builder:\n%s", setup)
	}
	if got := makeVarDef(t, mk, "BUILDX_PER_JOB"); got != "BUILDX_PER_JOB ?= $(filter self-hosted,$(RUNNER_ENVIRONMENT))" {
		t.Errorf("BUILDX_PER_JOB is %q, want it on for self-hosted runners only", got)
	}

	build := makeVarDef(t, mk, "DEVCONTAINER_BUILD")
	if !strings.Contains(build, `$(if $(strip $(BUILDX_PER_JOB)), --builder "$$builder")`) {
		t.Errorf("DEVCONTAINER_BUILD does not build on the job's builder:\n%s", build)
	}

	// Each target that builds creates its builder in the same shell.
	for _, target := range []string{"docker-build-toolchain", "docker-build-it"} {
		recipe := strings.Join(makeRecipe(t, mk, target), "\n")
		s, b := strings.Index(recipe, "$(BUILDX_SETUP)"), strings.Index(recipe, "$(DEVCONTAINER_BUILD)")
		if s < 0 || b < 0 || s > b {
			t.Errorf("%s does not run $(BUILDX_SETUP) before $(DEVCONTAINER_BUILD) in one shell:\n%s", target, recipe)
		}
	}
}

// buildxReapScript removes a job's per-job builders from an `if: always()`
// step, which runs on a cancelled job, where BUILDX_SETUP's EXIT trap does
// not (#1418).
const buildxReapScript = "scripts/ci-buildx-reap.sh"

// buildxTargetRe matches a make target whose recipe runs BUILDX_SETUP, or
// docker-build, which runs both.
var buildxTargetRe = regexp.MustCompile(`\bdocker-build(-toolchain|-it)?\b`)

// buildxWorkflows are the workflows whose jobs build on a per-job builder. The
// release workflows run the same targets on GitHub-hosted runners, where
// BUILDX_SETUP is empty.
var buildxWorkflows = []string{"ci.yml", "nightly.yml", "scans.yml"}

type buildxStep struct {
	Name string `yaml:"name"`
	If   string `yaml:"if"`
	Run  string `yaml:"run"`
}

type buildxWorkflow struct {
	Jobs map[string]struct {
		Strategy struct {
			Matrix yaml.Node `yaml:"matrix"`
		} `yaml:"strategy"`
		Env   map[string]string `yaml:"env"`
		Steps []buildxStep      `yaml:"steps"`
	} `yaml:"jobs"`
}

// TestBuildxSetupTargets pins the targets that create a per-job builder to
// the ones buildxTargetRe finds in a workflow: a new user of BUILDX_SETUP
// must be added there, or its jobs go unchecked for the reap step.
func TestBuildxSetupTargets(t *testing.T) {
	mk := readRepoFile(t, makefilePath)
	if n := strings.Count(mk, "$(BUILDX_SETUP)"); n != 2 {
		t.Errorf("the Makefile runs $(BUILDX_SETUP) in %d recipes, want 2 "+
			"(docker-build-toolchain, docker-build-it); extend buildxTargetRe "+
			"for a new one", n)
	}
}

// TestBuildxBuilderReapedOnCancel: every workflow job that runs a make
// target building on a per-job builder runs scripts/ci-buildx-reap.sh in an
// `if: always()` step after it, so a cancelled job's builder and its state
// volume do not stay on the host (#1418).
func TestBuildxBuilderReapedOnCancel(t *testing.T) {
	for _, file := range buildxWorkflows {
		body := readRepoFile(t, filepath.Join(workflowsDir, file))
		var wf buildxWorkflow
		if err := yaml.Unmarshal([]byte(body), &wf); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		for name, job := range wf.Jobs {
			build := -1
			for i, s := range job.Steps {
				if build < 0 && buildxTargetRe.MatchString(s.Run) {
					build = i
				}
			}
			if build < 0 {
				continue
			}
			// Matrix legs share GITHUB_JOB: each leg's builders carry its
			// index, or one leg's reap would remove a sibling's mid-build.
			if !job.Strategy.Matrix.IsZero() && job.Env["BUILDX_LEG"] != "${{ strategy.job-index }}" {
				t.Errorf("%s matrix job %s builds with BUILDX_SETUP but its env sets "+
					"BUILDX_LEG to %q, want ${{ strategy.job-index }}", file, name, job.Env["BUILDX_LEG"])
			}
			reaped := false
			for _, s := range job.Steps[build+1:] {
				if strings.Contains(s.Run, buildxReapScript) && strings.Contains(s.If, "always()") {
					reaped = true
				}
			}
			if !reaped {
				t.Errorf("%s job %s builds with BUILDX_SETUP (step %q) but runs no "+
					"%s in an `if: always()` step after it", file, name,
					job.Steps[build].Name, buildxReapScript)
			}
		}
	}
}

// buildxBuilderName evaluates BUILDX_SETUP's builder name in bash with env.
func buildxBuilderName(t *testing.T, env []string) string {
	t.Helper()
	setup := makeVarDef(t, readRepoFile(t, makefilePath), "BUILDX_SETUP")
	m := regexp.MustCompile(`builder="([^"]+)"`).FindStringSubmatch(setup)
	if m == nil {
		t.Fatalf("BUILDX_SETUP sets no builder=\"...\":\n%s", setup)
	}
	assign := strings.ReplaceAll(m[1], "$$", "$")
	cmd := exec.CommandContext(t.Context(), "bash", "-c", `builder="`+assign+`"; echo "$builder"`)
	cmd.Env = env
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("evaluate %s: %v", assign, err)
	}
	return strings.TrimSpace(string(out))
}

// TestBuildxReapScript runs the script against a fake docker: it removes
// exactly the builders BUILDX_SETUP names for this job, treats "no builder"
// as success, and fails, printing docker's error, on any other failure.
func TestBuildxReapScript(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Fatalf("bash is required to run %s: %v", buildxReapScript, err)
	}
	script, err := filepath.Abs(filepath.Join(repoRoot, buildxReapScript))
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.CommandContext(t.Context(), "bash", "-n", script).CombinedOutput(); err != nil {
		t.Fatalf("bash -n %s: %v\n%s", script, err, out)
	}

	dir := t.TempDir()
	log := filepath.Join(dir, "rm.log")
	fake := `#!/usr/bin/env bash
case "$1 $2" in
"buildx ls") printf '%s\n' "$FAKE_LS" ;;
"buildx rm")
	echo "${@: -1}" >>"$FAKE_LOG"
	case "${@: -1}" in
	*-gone-*|*-7777) echo "ERROR: no builder \"${@: -1}\" found" >&2; exit 1 ;;
	*-9999) echo "ERROR: permission denied" >&2; exit 1 ;;
	esac ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "docker"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	base := []string{
		"PATH=" + dir + ":" + os.Getenv("PATH"),
		"GITHUB_RUN_ID=4766", "GITHUB_RUN_ATTEMPT=2", "GITHUB_JOB=contrib",
		"FAKE_LOG=" + log,
	}
	mine := buildxBuilderName(t, base)
	prefix := strings.TrimRight(mine, "0123456789")
	if prefix == mine || !strings.HasPrefix(mine, "go-quicraft-ci-4766-2-contrib-") {
		t.Fatalf("BUILDX_SETUP names the builder %q, want go-quicraft-ci-<run>-<attempt>-<job>-<pid>", mine)
	}

	run := func(ls string, args ...string) (string, []string, error) {
		_ = os.Remove(log)
		cmd := exec.CommandContext(t.Context(), script, args...)
		cmd.Env = append(append([]string{}, base...), "FAKE_LS="+ls)
		out, err := cmd.CombinedOutput()
		raw, _ := os.ReadFile(log)
		return string(out), strings.Fields(string(raw)), err
	}

	ls := strings.Join([]string{
		"default",
		mine,
		prefix + "123",
		prefix + "7777",                     // gone between ls and rm
		"go-quicraft-ci-4766-1-contrib-123", // another attempt
		"go-quicraft-ci-4766-2-lint-123",    // another job
		"go-quicraft-ci-4766-2-contrib-x-1", // not a PID suffix
		prefix,                              // no PID
	}, "\n")
	out, removed, err := run(ls)
	if err != nil {
		t.Fatalf("reap: %v\n%s", err, out)
	}
	if want := []string{mine, prefix + "123", prefix + "7777"}; strings.Join(removed, " ") != strings.Join(want, " ") {
		t.Errorf("reap removed %q, want %q", removed, want)
	}

	if out, _, err := run("default\n" + prefix + "9999"); err == nil || !strings.Contains(out, "permission denied") {
		t.Errorf("a failed rm must fail the script with docker's error; err=%v out=%q", err, out)
	}
	if out, removed, err := run("", "go-quicraft-ci-gone-1"); err != nil || len(removed) != 1 {
		t.Errorf("rm of a builder already gone must succeed; err=%v out=%q removed=%q", err, out, removed)
	}
	if _, _, err := run("", prefix+"9999"); err == nil {
		t.Errorf("a named rm that fails must fail the script")
	}

	// A matrix leg reaps its own builders and no sibling leg's.
	legEnv := append(append([]string{}, base...), "BUILDX_LEG=1")
	leg := buildxBuilderName(t, legEnv)
	if !strings.HasPrefix(leg, prefix+"1-") {
		t.Fatalf("with BUILDX_LEG=1 BUILDX_SETUP names the builder %q, want %s1-<pid>", leg, prefix)
	}
	base = legEnv
	_, removed, err = run(strings.Join([]string{mine, leg, prefix + "2-55", prefix + "1-66"}, "\n"))
	if err != nil {
		t.Fatalf("leg reap: %v", err)
	}
	if want := []string{leg, prefix + "1-66"}; strings.Join(removed, " ") != strings.Join(want, " ") {
		t.Errorf("leg 1 reap removed %q, want %q", removed, want)
	}
}
