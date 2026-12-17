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
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// releaseWorkflow is the part of release.yml the release upgrade gate reads.
type releaseWorkflow struct {
	Jobs map[string]struct {
		Needs any    `yaml:"needs"` // a job id or a list of them
		If    string `yaml:"if"`
		Steps []struct {
			ID   string            `yaml:"id"`
			Uses string            `yaml:"uses"`
			With map[string]any    `yaml:"with"`
			If   string            `yaml:"if"`
			Env  map[string]string `yaml:"env"`
			Run  string            `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// TestReleaseCandidateRunsUpgrade: a release candidate tag publishes only
// after `make test-upgrade` passes on the tagged tree with the preceding
// candidate, named by scripts/previous-rc.sh from the tag, passed explicitly
// as UPGRADE_FROM (docs/SPEC.md rolling-upgrade-proof, #1537).
func TestReleaseCandidateRunsUpgrade(t *testing.T) {
	var wf releaseWorkflow
	if err := yaml.Unmarshal(readWorkflow(t, "release.yml"), &wf); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}
	pub, ok := wf.Jobs["release"]
	if !ok {
		t.Fatalf("release.yml has no release (Publish) job")
	}
	needs, _ := pub.Needs.([]any)
	if !slices.Contains(needs, any("upgrade")) {
		t.Errorf("the Publish job's needs %v lack the upgrade job: a candidate could publish without the two-build test", pub.Needs)
	}
	job, ok := wf.Jobs["upgrade"]
	if !ok {
		t.Fatalf("release.yml has no upgrade job")
	}
	if job.If != "" {
		t.Errorf("the upgrade job has if: %q; a skipped job would skip Publish, so the job always runs and its test step decides", job.If)
	}
	var full, named, ran bool
	for _, s := range job.Steps {
		switch {
		case strings.HasPrefix(s.Uses, "actions/checkout@"):
			depth, _ := s.With["fetch-depth"].(int)
			persist, set := s.With["persist-credentials"].(bool)
			full = depth == 0 && s.With["fetch-depth"] != nil && set && !persist
		case s.ID == "previous":
			named = strings.Contains(s.Run, `scripts/previous-rc.sh "$TAG"`) &&
				s.Env["TAG"] == "${{ github.ref_name }}" &&
				strings.Contains(s.Run, `echo "from=$from" >> "$GITHUB_OUTPUT"`)
		case strings.Contains(s.Run, "make test-upgrade"):
			ran = s.Env["UPGRADE_FROM"] == "${{ steps.previous.outputs.from }}" &&
				strings.Contains(s.Run, `UPGRADE_FROM="$UPGRADE_FROM"`) &&
				s.If == "${{ steps.previous.outputs.from != '' }}"
		}
	}
	if !full {
		t.Errorf("the upgrade job's checkout does not fetch the full history and tags (fetch-depth: 0) without persisting credentials")
	}
	if !named {
		t.Errorf("the upgrade job has no `previous` step naming the preceding candidate with scripts/previous-rc.sh from the tag")
	}
	if !ran {
		t.Errorf("the upgrade job has no step running make test-upgrade with UPGRADE_FROM set from the previous step, skipped only for a tag that is not a candidate")
	}
}

// TestPreviousRC: scripts/previous-rc.sh names the preceding release
// candidate by version, not by name or date, skips a candidate on the same
// commit, prints nothing for a tag that is not a candidate, and fails for a
// candidate with no predecessor (#1537).
func TestPreviousRC(t *testing.T) {
	script, err := filepath.Abs(filepath.Join(repoRoot, "scripts", "previous-rc.sh"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	git := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null",
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	git("init", "-q")
	commit := func(tags ...string) {
		t.Helper()
		git("commit", "-q", "--allow-empty", "--no-gpg-sign", "-m", "c")
		for _, tag := range tags {
			git("tag", tag)
		}
	}
	commit("v0.9.0-rc.1")
	commit("v1.0.0-rc.9")
	commit("v1.0.0-rc.10", "v1.0.0-alpha")
	commit("v1.0.0-rc.11", "v1.0.0-rc.12")
	commit("v1.0.1-rc.1")

	run := func(tag string) (string, error) {
		t.Helper()
		cmd := exec.Command(script, tag)
		cmd.Dir = dir
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), err
	}
	for tag, want := range map[string]string{
		"v1.0.0-rc.10": "v1.0.0-rc.9",  // by version: rc.10 follows rc.9
		"v1.0.0-rc.12": "v1.0.0-rc.10", // rc.11 is the same commit
		"v1.0.1-rc.1":  "v1.0.0-rc.12",
		"v1.0.0-rc.9":  "v0.9.0-rc.1",
		"v1.0.1-rc.2":  "v1.0.1-rc.1", // a tag not fetched here still sorts
		"v1.0.0-alpha": "",            // not a candidate
		"v1.0.0":       "",
	} {
		got, err := run(tag)
		if err != nil {
			t.Errorf("previous-rc.sh %s: %v", tag, err)
			continue
		}
		if got != want {
			t.Errorf("previous-rc.sh %s = %q, want %q", tag, got, want)
		}
	}
	if got, err := run("v0.9.0-rc.1"); err == nil {
		t.Errorf("previous-rc.sh v0.9.0-rc.1 = %q with no error; the first candidate has no predecessor and must fail", got)
	}
}
