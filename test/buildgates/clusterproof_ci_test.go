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
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// clusterproofScopes are the trees the clusterproof-ci SPEC row names: the
// Raft core, the log store, the transport and the harness. A pull request
// changing any file under one of them must run the clusterproof job (#1302).
var clusterproofScopes = []string{
	"pkg/internal/raft",
	"pkg/logdb",
	"pkg/internal/transport",
	"test/clusterproof",
}

func clusterproofJob(t *testing.T, body string) string {
	t.Helper()
	// LOCAL (CI wave 1): the cluster proof is the clusterproof step of the
	// toolchain-suites job.
	job := regexp.MustCompile(`(?m)^  toolchain-suites:\n(?:(?:    |\n).*\n)*`).FindString(body)
	if job == "" {
		t.Fatalf("%s has no toolchain-suites job, which runs the cluster proof (#1302)", ciWorkflowPath)
	}
	if !strings.Contains(job, "      - name: make test-clusterproof\n        id: clusterproof\n") {
		t.Fatalf("%s's toolchain-suites job has no clusterproof step (#1302)", ciWorkflowPath)
	}
	return job
}

// TestClusterproofCIScope pins the clusterproof job's selection: every file
// under the raft, log store, transport and harness trees selects it on a pull
// request, a file elsewhere does not, and a push to main always runs it.
func TestClusterproofCIScope(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	body := string(raw)

	m := regexp.MustCompile(`(?m)^  CLUSTERPROOF_PATTERN: '([^']+)'`).FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("%s sets no top-level CLUSTERPROOF_PATTERN (#1302)", ciWorkflowPath)
	}
	pattern := regexp.MustCompile(m[1])

	for _, dir := range clusterproofScopes {
		var sample string
		walkErr := filepath.WalkDir(filepath.Join(repoRoot, dir), func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if sample == "" && !d.IsDir() && strings.HasSuffix(p, ".go") {
				rel, relErr := filepath.Rel(repoRoot, p)
				if relErr != nil {
					return relErr
				}
				sample = filepath.ToSlash(rel)
			}
			return nil
		})
		if walkErr != nil {
			t.Fatalf("walk %s: %v (the row names it; a move must update CLUSTERPROOF_PATTERN)", dir, walkErr)
		}
		if sample == "" {
			t.Fatalf("%s holds no Go file; the row names it", dir)
		}
		if !pattern.MatchString(sample) {
			t.Errorf("CLUSTERPROOF_PATTERN %q does not match %s; a PR changing %s must run clusterproof", m[1], sample, dir)
		}
		if nested := dir + "/sub/x.go"; !pattern.MatchString(nested) {
			t.Errorf("CLUSTERPROOF_PATTERN %q does not match %s", m[1], nested)
		}
	}
	for _, other := range []string{"docs/SPEC.md", "pkg/host.go", "README.md", "test/integration/x_test.go"} {
		if pattern.MatchString(other) {
			t.Errorf("CLUSTERPROOF_PATTERN %q matches %s, outside the row's scope", m[1], other)
		}
	}

	// A push to main: the output defaults to true and only a pull request
	// without ci:full turns it off, when no changed file matches.
	for _, want := range []string{
		"clusterproof=true",
		`grep -qE "$CLUSTERPROOF_PATTERN" || clusterproof=false`,
		`echo "clusterproof=$clusterproof"`,
		"clusterproof: ${{ steps.diff.outputs.clusterproof }}",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("preflight lacks %q (#1302)", want)
		}
	}
	if !regexp.MustCompile(`(?m)^  push:\n(?:    #.*\n)*    branches: \[main\]$`).MatchString(body) {
		t.Errorf("%s does not run on a push to main", ciWorkflowPath)
	}

	cond, ok := jobCondition(clusterproofJob(t, body))
	if !ok {
		t.Fatalf("clusterproof job has no if: line")
	}
	if strings.Contains(cond, "github.event_name == 'pull_request'") || strings.Contains(cond, "github.event_name != 'push'") {
		t.Errorf("clusterproof `if:` %q excludes a push to main", cond)
	}
}

// TestClusterproofCIScopeWireAndUpgrade: CLUSTERPROOF_PATTERN alone selects
// the wire types, the version switch and the upgrade test, which the
// clusterproof-ci SPEC row names. TestUpgradeRunsInCI checks them only against
// the union with NEXTWIRE_PATTERN, which the clusterproof step does not use.
func TestClusterproofCIScopeWireAndUpgrade(t *testing.T) {
	pattern := ciPattern(t, []byte(readFile(t, ciWorkflowPath)), "CLUSTERPROOF_PATTERN")
	for _, p := range []string{"pkg/proto/entry.go", "pkg/wireswitch.go", "test/upgrade/upgrade_test.go"} {
		if _, err := os.Stat(filepath.Join(repoRoot, p)); err != nil {
			t.Errorf("%v; the row names it, so a move must update CLUSTERPROOF_PATTERN and this list", err)
		}
		if !pattern.MatchString(p) {
			t.Errorf("CLUSTERPROOF_PATTERN %q does not match %s; a PR changing it must run clusterproof", pattern, p)
		}
	}
}

// TestImageJobRunsForTheSuitesThatNeedIt pins the image job's selection to the
// toolchain-suites job's: the suites need the image job, so a diff with no Go
// path must still run it when the cluster proof or the mixed-version test is
// selected. CI Gate refuses a suites skip while either is selected.
func TestImageJobRunsForTheSuitesThatNeedIt(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	body := string(raw)

	suites := clusterproofJob(t, body)
	if !regexp.MustCompile(`(?m)^    needs: \[(?:[\w-]+, )*image[,\]]`).MatchString(suites) {
		t.Fatalf("toolchain-suites no longer needs the image job; this test pins that dependency (#1611)")
	}
	image := regexp.MustCompile(`(?m)^  image:\n(?:(?:    |\n).*\n)*`).FindString(body)
	if image == "" {
		t.Fatalf("%s has no image job", ciWorkflowPath)
	}
	cond, ok := jobCondition(image)
	if !ok {
		t.Fatalf("image job has no if: line")
	}
	want := "(needs.preflight.outputs.go_paths != 'false' || needs.preflight.outputs.clusterproof == 'true' || needs.preflight.outputs.nextwire == 'true')"
	if !strings.Contains(cond, want) {
		t.Errorf("image `if:` %q skips on a diff with no Go path while toolchain-suites is selected; want the term %s (#1611)", cond, want)
	}
}

// TestClusterproofCIKeepsTheHarnessLog pins the failure path: the harness's
// exit status fails the step (pipefail through tee), the log is written to
// the runner, and a failed run uploads it on both forges.
func TestClusterproofCIKeepsTheHarnessLog(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	job := clusterproofJob(t, string(raw))

	for _, want := range []string{
		"set -o pipefail",
		`make test-clusterproof 2>&1 | tee "$RUNNER_TEMP/clusterproof.log"`,
	} {
		if !strings.Contains(job, want) {
			t.Errorf("clusterproof job lacks %q", want)
		}
	}

	uploads := regexp.MustCompile(`(?m)^      - name: Upload the harness log.*\n        if: \$\{\{ !cancelled\(\) && steps\.clusterproof\.outcome == 'failure' && github\.server_url (==|!=) 'https://github\.com' \}\}\n        uses: actions/upload-artifact@[0-9a-f]{40} # v\S+\n        with:\n          name: clusterproof-log\n          path: \$\{\{ runner\.temp \}\}/clusterproof\.log\n`).FindAllStringSubmatch(job, -1)
	forges := map[string]bool{}
	for _, u := range uploads {
		forges[u[1]] = true
	}
	if !forges["=="] || !forges["!="] {
		t.Errorf("clusterproof job uploads the harness log on failure for %d of 2 forges; want GitHub and Gitea", len(forges))
	}
}
