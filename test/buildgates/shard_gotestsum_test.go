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
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// gotestsumModfile is the tools module that pins gotestsum, apart from the
// library module; gotestsumVersion is the version it pins.
const (
	gotestsumModfile = "tools/gotestsum/go.mod"
	gotestsumVersion = "v1.13.0"
)

// TestShardsNameFailuresWithGotestsum pins that the integration shards run
// under gotestsum --format=testname, so every failing test is named in the job
// log, and that no target re-runs a failed test: an automatic rerun would turn
// an intermittent race into a green run and hide it. gotestsum is pinned as a
// tool of its own module (gotestsumModfile), so the images bake it with the
// module cache and `go tool -modfile=...` works offline, while the library
// go.mod passes none of its dependencies on to downstream modules.
func TestShardsNameFailuresWithGotestsum(t *testing.T) {
	// The library module names no gotestsum: a `tool` line there raises the
	// minimums of gotestsum's dependencies (x/mod, x/tools, x/text) for every
	// downstream module through MVS. gotestsum lives in its own tools module.
	gomod := readRepoFile(t, filepath.Join("..", "..", "go.mod"))
	for i, line := range strings.Split(gomod, "\n") {
		if strings.Contains(line, "gotestsum") {
			t.Errorf("go.mod line %d names gotestsum (%q): it belongs in %s only",
				i+1, strings.TrimSpace(line), gotestsumModfile)
		}
	}

	toolsMod := readRepoFile(t, filepath.Join("..", "..", gotestsumModfile))
	var tool, pinned bool
	for _, line := range strings.Split(toolsMod, "\n") {
		f := strings.Fields(strings.TrimPrefix(strings.TrimSpace(line), "require "))
		switch {
		case len(f) == 2 && f[0] == "tool" && f[1] == "gotest.tools/gotestsum":
			tool = true
		case len(f) >= 2 && f[0] == "gotest.tools/gotestsum" && f[1] == gotestsumVersion:
			pinned = true
		}
	}
	if !tool {
		t.Errorf("%s has no `tool gotest.tools/gotestsum` line", gotestsumModfile)
	}
	if !pinned {
		t.Errorf("%s does not require gotest.tools/gotestsum %s", gotestsumModfile, gotestsumVersion)
	}

	makefile := readRepoFile(t, makefilePath)
	// GOTESTSUM and IT_CMD share their tool prefix through one variable.
	shared := makefileAssign(t, makefile, "GOTESTSUM_TOOL")
	expand := func(v string) string {
		v = strings.ReplaceAll(v, "$(GOTESTSUM_TOOL)", shared)
		return strings.ReplaceAll(v, "$(GO)", "go")
	}
	toolCmd := "go tool -modfile=" + gotestsumModfile + " gotestsum --format=testname"

	// A failed test is never re-run, by any target.
	const forbidden = "--rerun-fails"
	for i, line := range strings.Split(makefile, "\n") {
		if strings.Contains(line, forbidden) {
			t.Errorf("Makefile line %d re-runs failed tests (%q): a rerun hides "+
				"intermittent races:\n%s", i+1, forbidden, line)
		}
	}

	gotestsum := expand(makefileAssign(t, makefile, "GOTESTSUM"))
	if !strings.Contains(gotestsum, toolCmd) {
		t.Errorf("GOTESTSUM = %q, missing %q", gotestsum, toolCmd)
	}

	itCmd := expand(makefileAssign(t, makefile, "IT_CMD"))
	if strings.HasPrefix(itCmd, "go test") {
		t.Errorf("IT_CMD = %q runs go test directly: a failure in the "+
			"integration shards is not named", itCmd)
	}
	for _, want := range []string{toolCmd, "--packages=", "-race", "-count=1", "-timeout=", "-p 1"} {
		if !strings.Contains(itCmd, want) {
			t.Errorf("IT_CMD = %q, missing %q", itCmd, want)
		}
	}
	// The go test flags follow `--`; before it gotestsum would read them as
	// its own and fail.
	if dd := strings.Index(itCmd, " -- "); dd < 0 || strings.Index(itCmd, "-race") < dd {
		t.Errorf("IT_CMD = %q: the go test flags must follow ` -- `", itCmd)
	}

	recipe := strings.Join(makeRecipe(t, makefile, "coverage-shard"), "\n")
	if !strings.Contains(recipe, "-coverprofile=$(call cover_shard_profile,$(SHARD))") {
		t.Errorf("coverage-shard no longer writes its shard profile:\n%s", recipe)
	}
}

// TestGotestsumToolsModuleNotInModuleDirs pins that the per-module loops
// (lint, vet, cross-build, module tests) skip the gotestsum tools module: it
// holds a go.mod and no Go source, so golangci-lint stops there with "no go
// files to analyze".
func TestGotestsumToolsModuleNotInModuleDirs(t *testing.T) {
	cmd := exec.CommandContext(t.Context(), "make", "-s", "--no-print-directory",
		"--eval", "print-module-dirs-for-test: ; @printf '%s\\n' $(MODULE_DIRS)",
		"print-module-dirs-for-test")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make: %v\n%s", err, out)
	}
	dirs := strings.Fields(string(out))
	toolsDir := "./" + filepath.ToSlash(filepath.Dir(gotestsumModfile))
	if slices.Contains(dirs, toolsDir) {
		t.Errorf("MODULE_DIRS lists %s, a tools-only module with no Go source: %v", toolsDir, dirs)
	}
	if !slices.Contains(dirs, ".") {
		t.Errorf("MODULE_DIRS does not list the root module: %v", dirs)
	}
}
