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
	"path/filepath"
	"strings"
	"testing"
)

// TestShardsNameFailuresWithGotestsum pins that the integration shards run
// under gotestsum --format=testname, so every failing test is named in the job
// log, and that no target re-runs a failed test: an automatic rerun would turn
// an intermittent race into a green run and hide it. gotestsum is pinned as a
// go.mod tool, so the images bake it with the module cache and
// `go tool gotestsum` works offline.
func TestShardsNameFailuresWithGotestsum(t *testing.T) {
	gomod := readRepoFile(t, filepath.Join("..", "..", "go.mod"))
	var pinned bool
	for _, line := range strings.Split(gomod, "\n") {
		if strings.TrimSpace(line) == "tool gotest.tools/gotestsum" {
			pinned = true
			break
		}
	}
	if !pinned {
		t.Errorf("go.mod has no `tool gotest.tools/gotestsum` line: the images " +
			"would not bake gotestsum and `go tool gotestsum` fails offline")
	}

	makefile := readRepoFile(t, makefilePath)

	// A failed test is never re-run, by any target.
	const forbidden = "--rerun-fails"
	for i, line := range strings.Split(makefile, "\n") {
		if strings.Contains(line, forbidden) {
			t.Errorf("Makefile line %d re-runs failed tests (%q): a rerun hides "+
				"intermittent races:\n%s", i+1, forbidden, line)
		}
	}

	gotestsum := strings.ReplaceAll(makefileAssign(t, makefile, "GOTESTSUM"), "$(GO)", "go")
	for _, want := range []string{"go tool gotestsum", "--format=testname"} {
		if !strings.Contains(gotestsum, want) {
			t.Errorf("GOTESTSUM = %q, missing %q", gotestsum, want)
		}
	}

	itCmd := makefileAssign(t, makefile, "IT_CMD")
	if strings.HasPrefix(itCmd, "go test") {
		t.Errorf("IT_CMD = %q runs go test directly: a failure in the "+
			"integration shards is not named", itCmd)
	}
	for _, want := range []string{"go tool gotestsum", "--format=testname", "--packages=", "-race", "-count=1", "-timeout=", "-p 1"} {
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
