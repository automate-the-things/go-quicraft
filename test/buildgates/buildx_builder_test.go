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
	"strings"
	"testing"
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
// its job and is removed when the recipe's shell exits, on failure or
// cancellation as on success.
func TestBuildxBuilderPerJobRemoved(t *testing.T) {
	mk := readRepoFile(t, makefilePath)
	setup := makeVarDef(t, mk, "BUILDX_SETUP")

	for _, want := range []string{
		// The name is the job's: run, attempt and job id, plus the shell's PID.
		`builder="go-quicraft-ci-$${GITHUB_RUN_ID:-local}-$${GITHUB_RUN_ATTEMPT:-0}-$${GITHUB_JOB:-job}-$$$$"`,
		// Removed on any exit of the recipe's shell, the build failed or not.
		`trap 'docker buildx rm --force "$$builder" >/dev/null 2>&1 || true' EXIT`,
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
