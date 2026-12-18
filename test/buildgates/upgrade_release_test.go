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

	"gopkg.in/yaml.v3"
)

// releaseWorkflow is the part of release.yml the release upgrade gate reads.
type releaseWorkflow struct {
	Jobs map[string]struct {
		If    string `yaml:"if"`
		Steps []struct {
			Uses string            `yaml:"uses"`
			With map[string]any    `yaml:"with"`
			Env  map[string]string `yaml:"env"`
			Run  string            `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// TestReleaseUpgradeJobSeesEveryTag: release.yml's upgrade job, whose step
// names the preceding candidate with test/upgrade/previous-candidate.sh
// (TestReleasePublishNeedsUpgrade), always runs, so Publish is never skipped
// with it, and checks out the full history and every tag the selector reads
// without persisting a credential (docs/SPEC.md rolling-upgrade-proof, #1537).
func TestReleaseUpgradeJobSeesEveryTag(t *testing.T) {
	var wf releaseWorkflow
	if err := yaml.Unmarshal(readWorkflow(t, "release.yml"), &wf); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}
	job, ok := wf.Jobs["upgrade"]
	if !ok {
		t.Fatalf("release.yml has no upgrade job")
	}
	if job.If != "" {
		t.Errorf("the upgrade job has if: %q; a skipped job would skip Publish, so the job always runs and its test step decides", job.If)
	}
	var full, named bool
	for _, s := range job.Steps {
		switch {
		case strings.HasPrefix(s.Uses, "actions/checkout@"):
			persist, set := s.With["persist-credentials"].(bool)
			full = fullFetchDepth(s.With["fetch-depth"]) && set && !persist
		case strings.Contains(s.Run, `test/upgrade/previous-candidate.sh "$TAG"`):
			named = s.Env["TAG"] == "${{ github.ref_name }}"
		}
	}
	if !full {
		t.Errorf("the upgrade job's checkout does not fetch the full history and tags (fetch-depth: 0) without persisting credentials")
	}
	if !named {
		t.Errorf("the upgrade job has no step naming the preceding candidate with test/upgrade/previous-candidate.sh from the tag (TAG: ${{ github.ref_name }})")
	}
}

// fullFetchDepth reports whether a checkout's fetch-depth value asks for the
// full history: an integer 0 or the string "0", nothing else (#1537).
func fullFetchDepth(v any) bool {
	switch d := v.(type) {
	case int:
		return d == 0
	case string:
		return d == "0"
	}
	return false
}

// TestFullFetchDepth: only fetch-depth 0, quoted or not, is the full
// history; a nonzero depth, quoted or not, or none, fails the gate.
func TestFullFetchDepth(t *testing.T) {
	for _, tc := range []struct {
		yaml string
		want bool
	}{
		{"fetch-depth: 0", true},
		{`fetch-depth: "0"`, true},
		{"fetch-depth: 1", false},
		{`fetch-depth: "1"`, false},
		{`fetch-depth: ""`, false},
		{"fetch-depth: 0.0", false},
		{"fetch-depth: false", false},
		{"other: 0", false},
	} {
		var with map[string]any
		if err := yaml.Unmarshal([]byte(tc.yaml), &with); err != nil {
			t.Fatalf("parse %q: %v", tc.yaml, err)
		}
		if got := fullFetchDepth(with["fetch-depth"]); got != tc.want {
			t.Errorf("%s: full history = %v, want %v", tc.yaml, got, tc.want)
		}
	}
}
