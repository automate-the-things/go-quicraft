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
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// benchCompareCleanCheck returns the one line of scripts/bench-compare.sh
// that marks the current tree dirty.
func benchCompareCleanCheck(t *testing.T) string {
	t.Helper()
	body := readRepoFile(t, filepath.Join(repoRoot, "scripts", "bench-compare.sh"))
	var found []string
	for _, line := range strings.Split(body, "\n") {
		code := strings.TrimSpace(line)
		if !strings.HasPrefix(code, "#") && strings.Contains(code, `CURRENT_DIRTY="dirty`) {
			found = append(found, code)
		}
	}
	if len(found) != 1 {
		t.Fatalf("scripts/bench-compare.sh has %d lines setting CURRENT_DIRTY to dirty, want 1: %q", len(found), found)
	}
	return found[0]
}

// TestBenchCompareCountsUntrackedFiles runs the script's own clean check in
// a throwaway repository (#1202): an untracked file changes what the
// benchmark builds, so a tree holding one is not clean, even when the
// repository's config hides untracked files from `git status`.
func TestBenchCompareCountsUntrackedFiles(t *testing.T) {
	t.Parallel()
	requireTools(t, "bash", "git")
	check := benchCompareCleanCheck(t)
	env := gitIsolatedEnv()

	newRepo := func(t *testing.T) string {
		dir := t.TempDir()
		git := func(args ...string) {
			tagGuardGit(t, dir, env, append([]string{"-c", "user.name=probe", "-c", "user.email=probe@example.invalid",
				"-c", "commit.gpgsign=false"}, args...)...)
		}
		git("init", "-q", "-b", "main", ".")
		writeFile(t, filepath.Join(dir, "tracked.go"), "package probe\n", 0o644)
		git("add", "tracked.go")
		git("commit", "-q", "-m", "init")
		return dir
	}
	state := func(t *testing.T, dir string) string {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		script := "set -euo pipefail\nREPO_ROOT=\"$1\"\nCURRENT_DIRTY=clean\n" + check + "\nprintf '%s' \"$CURRENT_DIRTY\"\n"
		cmd := exec.CommandContext(ctx, "bash", "-c", script, "bash", dir)
		cmd.Env = env
		out, err := cmd.CombinedOutput()
		if ctx.Err() != nil {
			t.Fatal("the clean check did not finish within 30s")
		}
		if err != nil {
			t.Fatalf("the clean check failed: %v\n%s", err, out)
		}
		return string(out)
	}

	cases := []struct {
		name   string
		change func(t *testing.T, dir string)
		clean  bool
	}{
		{"committed tree", func(*testing.T, string) {}, true},
		{"one untracked file", func(t *testing.T, dir string) {
			writeFile(t, filepath.Join(dir, "untracked.go"), "package probe\n", 0o644)
		}, false},
		{"untracked file hidden by status.showUntrackedFiles=no", func(t *testing.T, dir string) {
			tagGuardGit(t, dir, env, "config", "status.showUntrackedFiles", "no")
			writeFile(t, filepath.Join(dir, "untracked.go"), "package probe\n", 0o644)
		}, false},
		{"modified tracked file", func(t *testing.T, dir string) {
			writeFile(t, filepath.Join(dir, "tracked.go"), "package probe // changed\n", 0o644)
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := newRepo(t)
			tc.change(t, dir)
			got := state(t, dir)
			if tc.clean && got != "clean" {
				t.Fatalf("CURRENT_DIRTY = %q, want clean", got)
			}
			if !tc.clean && !strings.HasPrefix(got, "dirty") {
				t.Fatalf("CURRENT_DIRTY = %q, want dirty", got)
			}
		})
	}
}
