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

// TestShardsRerunFailedTestsWithGotestsum pins that the integration shards
// run under gotestsum --rerun-fails: a failing test is named in the job log
// and a single flaky test re-runs by name instead of failing the whole shard.
// gotestsum is pinned as a go.mod tool, so the images bake it with the module
// cache and `go tool gotestsum` works offline.
//
// coverage-shard is deliberately not on gotestsum: a rerun repeats the go test
// arguments, -coverprofile included, so the pinned gotestsum (v1.13.0) would
// overwrite the shard's profile with the rerun's alone.
func TestShardsRerunFailedTestsWithGotestsum(t *testing.T) {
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
	rerunFlags := []string{"--format=testname", "--rerun-fails=", "--rerun-fails-max-failures="}

	gotestsum := makefileAssign(t, makefile, "GOTESTSUM")
	for _, want := range append([]string{"tool gotestsum"}, rerunFlags...) {
		if !strings.Contains(gotestsum, want) {
			t.Errorf("GOTESTSUM = %q, missing %q", gotestsum, want)
		}
	}

	itCmd := makefileAssign(t, makefile, "IT_CMD")
	if strings.HasPrefix(itCmd, "go test") {
		t.Errorf("IT_CMD = %q runs go test directly: a failure in the "+
			"integration shards is neither named nor re-run", itCmd)
	}
	for _, want := range append([]string{"go tool gotestsum", "--packages=", "-race", "-count=1", "-timeout=", "-p 1"}, rerunFlags...) {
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
