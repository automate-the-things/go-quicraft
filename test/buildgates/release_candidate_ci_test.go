// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package buildgates

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// candidateCIFixture is one run of the validate step for one version.
type candidateCIFixture struct {
	commit    any    // the commits API document, or a raw string
	runs      any    // the runs API document for the parent, or a raw string
	tagged    any    // the runs API document for the tagged commit; nil is no run
	exitAPI   string // "commit" or "tagged" makes that call fail, "runs" both runs calls
	offMain   bool   // the parent is not an ancestor of main
	overrides []string
}

// TestReleaseCandidateCIRequiresParentCI runs release-gates.yml's validate step
// against a stub gh: a candidate or final tag is accepted only when ci.yml passed on
// main for the tagged commit or, for a release commit pushed with its tag,
// for the commit it was cut from.
func TestReleaseCandidateCIRequiresParentCI(t *testing.T) {
	t.Parallel()
	step := workflowStep(t, "release-gates.yml", "validate", "Validate version and commit")
	start := strings.LastIndex(step, `case "$VERSION" in`)
	end := strings.LastIndex(step, "esac\n")
	if start < 0 || end < start {
		t.Fatal("the validate step has no candidate CI block")
	}
	// The same step without the candidate CI block: every refused case must
	// pass it, so each refusal is the block's.
	without := step[:start] + step[end+len("esac\n"):]

	root := t.TempDir()
	writeFile(t, filepath.Join(root, "go"), "#!/bin/sh\necho example.test/quicraft\n", 0o755)
	writeFile(t, filepath.Join(root, "gh"), `#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$CALLS"
[ "$1" = api ] && [ "$2" = --method ] && [ "$3" = GET ] || exit 2
case "$4" in
"repos/$GITHUB_REPOSITORY/commits/$APPROVED")
  [ "$EXIT_API" != commit ] || exit 1
  printf '%s\n' "$COMMIT" ;;
"repos/$GITHUB_REPOSITORY/actions/workflows/ci.yml/runs")
  [ "$5" = -f ] || exit 2
  case "$6" in
  "head_sha=$APPROVED")
    [ "$EXIT_API" != runs ] && [ "$EXIT_API" != tagged ] || exit 1
    printf '%s\n' "$TAGGED" ;;
  "head_sha=$PARENT")
    [ "$EXIT_API" != runs ] || exit 1
    printf '%s\n' "$RUNS" ;;
  *) exit 2 ;;
  esac ;;
*) exit 2 ;;
esac
`, 0o755)
	// The checkout is shallow, so the step must unshallow it before it asks
	// whether the parent is on main.
	writeFile(t, filepath.Join(root, "git"), `#!/bin/sh
set -eu
printf 'git %s\n' "$*" >> "$CALLS"
case "$*" in
"rev-parse HEAD") echo "$APPROVED" ;;
"rev-parse --is-shallow-repository") echo true ;;
"fetch --no-tags --quiet --unshallow origin +refs/heads/main:refs/remotes/origin/main") ;;
"merge-base --is-ancestor $PARENT refs/remotes/origin/main") [ "$OFF_MAIN" != true ] || exit 1 ;;
*) exit 2 ;;
esac
`, 0o755)

	sha := strings.Repeat("a", 40)
	parent := strings.Repeat("b", 40)
	repo := "example/quicraft"
	// The patches of the files the commits below change; {{V}} is the tag's version.
	patches := map[string]string{
		"VERSION":                   "@@ -1 +1 @@\n-1.0.0-rc.2\n+{{V}}",
		"contrib/dragonboat/go.mod": "@@ -11,7 +11,7 @@ go 1.25\n \n-require github.com/jeremyhahn/go-quicraft v1.0.0-rc.2\n+require github.com/jeremyhahn/go-quicraft v{{V}}\n \n require (",
		"CHANGELOG.md":              "@@ -1,3 +1,5 @@\n+## [{{V}}]\n+\n",
		"go.mod":                    "@@ -1 +1 @@\n-go 1.25\n+go 1.26",
	}
	files := func(names ...string) []map[string]string {
		out := make([]map[string]string, 0, len(names))
		for _, n := range names {
			out = append(out, map[string]string{"filename": n, "patch": patches[n]})
		}
		return out
	}
	commit := func(parents []string, changed ...string) map[string]any {
		ps := make([]map[string]string, 0, len(parents))
		for _, p := range parents {
			ps = append(ps, map[string]string{"sha": p})
		}
		return map[string]any{"sha": sha, "parents": ps, "files": files(changed...)}
	}
	releaseCommit := commit([]string{parent}, "contrib/dragonboat/go.mod", "VERSION")
	// withPatch is the release commit with the patch of one file replaced.
	withPatch := func(name, patch string) map[string]any {
		c := commit([]string{parent}, "contrib/dragonboat/go.mod", "VERSION")
		for _, f := range c["files"].([]map[string]string) {
			if f["filename"] == name {
				f["patch"] = patch
			}
		}
		return c
	}
	runOf := func(event, branch, conclusion, head, owner string) map[string]any {
		return map[string]any{"workflow_runs": []map[string]any{{
			"event": event, "head_branch": branch, "conclusion": conclusion,
			"status": "completed", "head_sha": head,
			"head_repository": map[string]string{"full_name": owner},
		}}}
	}
	green := runOf("push", "main", "success", parent, repo)
	taggedGreen := runOf("push", "main", "success", sha, repo)
	// A release commit merged through a pull request also changes the changelog.
	merged := commit([]string{parent}, "CHANGELOG.md", "VERSION", "contrib/dragonboat/go.mod")
	none := map[string]any{"workflow_runs": []any{}}
	encode := func(v any) string {
		if s, ok := v.(string); ok {
			return s
		}
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	run := func(script, version string, f candidateCIFixture) (string, error) {
		t.Helper()
		calls := filepath.Join(root, "calls")
		writeFile(t, calls, "", 0o644)
		cmd := exec.CommandContext(t.Context(), "bash", "-c", script)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "PATH="+root+":"+os.Getenv("PATH"),
			"VERSION="+version, "APPROVED="+sha, "PARENT="+parent,
			"GITHUB_REPOSITORY="+repo, "CALLS="+calls,
			"COMMIT="+strings.ReplaceAll(encode(f.commit), "{{V}}", version),
			"RUNS="+encode(f.runs), "EXIT_API="+f.exitAPI, "OFF_MAIN="+strconv.FormatBool(f.offMain))
		tagged := f.tagged
		if tagged == nil {
			tagged = none
		}
		cmd.Env = append(cmd.Env, "TAGGED="+encode(tagged))
		cmd.Env = append(cmd.Env, f.overrides...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	// An alpha is the commit CI tested: its own run releases it, and the
	// release commit below, accepted for a candidate, is refused for it.
	t.Run("1.2.3-alpha", func(t *testing.T) {
		if out, err := run(step, "1.2.3-alpha", candidateCIFixture{commit: releaseCommit, runs: none, tagged: taggedGreen}); err != nil {
			t.Fatalf("alpha of a commit with green main CI refused: %v\n%s", err, out)
		}
		out, err := run(step, "1.2.3-alpha", candidateCIFixture{commit: releaseCommit, runs: green})
		if err == nil || !strings.Contains(out, "no successful main push CI run for "+sha) {
			t.Fatalf("an alpha took its parent's CI run: %v\n%s", err, out)
		}
	})
	// Any other pre-release form has no release commit either, and is no
	// version this project makes.
	for _, version := range []string{"1.2.3-alpha.1", "1.2.3-beta", "1.2.3-rc", "1.2.3-rc.1.2", "01.2.3-alpha", "1.2"} {
		t.Run("refused "+version, func(t *testing.T) {
			if out, err := run(step, version, candidateCIFixture{commit: releaseCommit, runs: green, tagged: taggedGreen}); err == nil {
				t.Fatalf("version %s accepted\n%s", version, out)
			}
		})
	}

	refused := []struct {
		name string
		f    candidateCIFixture
	}{
		{"no CI runs", candidateCIFixture{commit: releaseCommit, runs: none}},
		{"failed CI", candidateCIFixture{commit: releaseCommit, runs: runOf("push", "main", "failure", parent, repo)}},
		{"pull request run", candidateCIFixture{commit: releaseCommit, runs: runOf("pull_request", "main", "success", parent, repo)}},
		{"other branch", candidateCIFixture{commit: releaseCommit, runs: runOf("push", "feature", "success", parent, repo)}},
		{"other repository", candidateCIFixture{commit: releaseCommit, runs: runOf("push", "main", "success", parent, "other/quicraft")}},
		{"merged release commit, only the parent green", candidateCIFixture{commit: merged, runs: green}},
		{"tagged: failed CI", candidateCIFixture{commit: merged, runs: none, tagged: runOf("push", "main", "failure", sha, repo)}},
		{"tagged: pull request run", candidateCIFixture{commit: merged, runs: none, tagged: runOf("pull_request", "main", "success", sha, repo)}},
		{"tagged: other branch", candidateCIFixture{commit: merged, runs: none, tagged: runOf("push", "feature", "success", sha, repo)}},
		{"tagged: other repository", candidateCIFixture{commit: merged, runs: none, tagged: runOf("push", "main", "success", sha, "other/quicraft")}},
		{"tagged: run for another commit", candidateCIFixture{commit: merged, runs: none, tagged: green}},
		{"tagged: malformed JSON", candidateCIFixture{commit: merged, runs: none, tagged: "not JSON"}},
		{"runs API error on both commits", candidateCIFixture{commit: releaseCommit, runs: green, tagged: taggedGreen, exitAPI: "runs"}},
		{"commit API error", candidateCIFixture{commit: releaseCommit, runs: green, exitAPI: "commit"}},
		{"runs API error", candidateCIFixture{commit: releaseCommit, runs: green, exitAPI: "runs"}},
		{"malformed commit JSON", candidateCIFixture{commit: "not JSON", runs: green}},
		{"malformed runs JSON", candidateCIFixture{commit: releaseCommit, runs: "not JSON"}},
		{"two parents", candidateCIFixture{commit: commit([]string{parent, strings.Repeat("c", 40)}, "VERSION", "contrib/dragonboat/go.mod"), runs: green}},
		{"no parent", candidateCIFixture{commit: commit(nil, "VERSION", "contrib/dragonboat/go.mod"), runs: green}},
		{"extra changed file", candidateCIFixture{commit: commit([]string{parent}, "VERSION", "contrib/dragonboat/go.mod", "go.mod"), runs: green}},
		{"only VERSION changed", candidateCIFixture{commit: commit([]string{parent}, "VERSION"), runs: green}},
		{"tagged: failed CI, parent green", candidateCIFixture{commit: releaseCommit, runs: green, tagged: runOf("push", "main", "failure", sha, repo)}},
		{"tagged: cancelled CI, parent green", candidateCIFixture{commit: releaseCommit, runs: green, tagged: runOf("push", "main", "cancelled", sha, repo)}},
		{"another require changed", candidateCIFixture{commit: withPatch("contrib/dragonboat/go.mod", "@@ -11,8 +11,8 @@\n-require github.com/jeremyhahn/go-quicraft v1.0.0-rc.2\n+require github.com/jeremyhahn/go-quicraft v{{V}}\n-\tgithub.com/lni/dragonboat/v4 v4.0.0\n+\tgithub.com/lni/dragonboat/v4 v4.0.1"), runs: green}},
		{"another require removed", candidateCIFixture{commit: withPatch("contrib/dragonboat/go.mod", "@@ -11,8 +11,7 @@\n-require github.com/jeremyhahn/go-quicraft v1.0.0-rc.2\n+require github.com/jeremyhahn/go-quicraft v{{V}}\n-\tgithub.com/lni/goutils v1.4.0"), runs: green}},
		{"require set to another version", candidateCIFixture{commit: withPatch("contrib/dragonboat/go.mod", "@@ -14 +14 @@\n-require github.com/jeremyhahn/go-quicraft v1.0.0-rc.2\n+require github.com/jeremyhahn/go-quicraft v9.9.9"), runs: green}},
		{"VERSION differs from the tag", candidateCIFixture{commit: withPatch("VERSION", "@@ -1 +1 @@\n-1.0.0-rc.2\n+9.9.9"), runs: green}},
		{"no patch", candidateCIFixture{commit: withPatch("VERSION", ""), runs: green}},
		{"parent not on main", candidateCIFixture{commit: releaseCommit, runs: green, offMain: true}},
	}
	for _, version := range []string{"1.2.3-rc.1", "1.2.3"} {
		t.Run(version, func(t *testing.T) {
			if out, err := run(step, version, candidateCIFixture{commit: releaseCommit, runs: green}); err != nil {
				t.Fatalf("release commit on a green main parent refused: %v\n%s", err, out)
			}
			for name, f := range map[string]candidateCIFixture{
				"tagged commit green":                  {commit: releaseCommit, runs: none, tagged: taggedGreen},
				"merged release commit green":          {commit: merged, runs: none, tagged: taggedGreen},
				"tagged runs API error, parent green":  {commit: releaseCommit, runs: green, exitAPI: "tagged"},
				"tagged green, commit API unreachable": {commit: releaseCommit, runs: none, tagged: taggedGreen, exitAPI: "commit"},
				"tagged run in progress, parent green": {commit: releaseCommit, runs: green, tagged: map[string]any{"workflow_runs": []map[string]any{{
					"event": "push", "head_branch": "main", "conclusion": nil, "status": "in_progress", "head_sha": sha,
					"head_repository": map[string]string{"full_name": repo},
				}}}},
				"tagged malformed JSON, parent green": {commit: releaseCommit, runs: green, tagged: "not JSON"},
				"go.mod require in a block":           {commit: withPatch("contrib/dragonboat/go.mod", "@@ -14 +14 @@\n-\tgithub.com/jeremyhahn/go-quicraft v1.0.0-rc.2\n+\tgithub.com/jeremyhahn/go-quicraft v{{V}}"), runs: green},
			} {
				if out, err := run(step, version, f); err != nil {
					t.Fatalf("%s refused: %v\n%s", name, err, out)
				}
			}
			for _, tc := range refused {
				t.Run(tc.name, func(t *testing.T) {
					if out, err := run(step, version, tc.f); err == nil {
						t.Fatalf("v%s accepted (%s): a release must have green main CI on its own commit or on the main commit its release commit was cut from\n%s", version, tc.name, out)
					}
					if out, err := run(without, version, tc.f); err != nil {
						t.Fatalf("the step without the candidate CI block refused it too, so the test proves nothing: %v\n%s", err, out)
					}
				})
			}
		})
	}
}
