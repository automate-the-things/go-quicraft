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
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// upgradeWorkflow is the part of a workflow the upgrade gate reads.
type upgradeWorkflow struct {
	Jobs map[string]struct {
		If    string `yaml:"if"`
		Steps []struct {
			ID   string            `yaml:"id"`
			Name string            `yaml:"name"`
			If   string            `yaml:"if"`
			Env  map[string]string `yaml:"env"`
			Run  string            `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

func parseUpgradeWorkflow(t *testing.T, name string) upgradeWorkflow {
	t.Helper()
	var wf upgradeWorkflow
	if err := yaml.Unmarshal(readWorkflow(t, name), &wf); err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	return wf
}

// TestUpgradeRunsInCI: the two-build upgrade test is a step of the
// toolchain-suites job on the clusterproof condition, and that condition's
// pattern covers the transport, the wire types, the version switch and the
// harness (docs/SPEC.md rolling-upgrade-proof, #1512).
func TestUpgradeRunsInCI(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	m := regexp.MustCompile(`(?m)^  CLUSTERPROOF_PATTERN: '([^']+)'`).FindSubmatch(raw)
	if m == nil {
		t.Fatalf("%s sets no CLUSTERPROOF_PATTERN", ciWorkflowPath)
	}
	pattern := regexp.MustCompile(string(m[1]))
	for _, p := range []string{
		"pkg/internal/transport/quic.go", "pkg/proto/entry.go", "pkg/wireswitch.go",
		"test/upgrade/upgrade_test.go", "test/upgrade/node/main.go",
	} {
		if !pattern.MatchString(p) {
			t.Errorf("CLUSTERPROOF_PATTERN %q does not match %s; a PR changing it must run the upgrade test", m[1], p)
		}
	}

	job, ok := parseUpgradeWorkflow(t, "ci.yml").Jobs["toolchain-suites"]
	if !ok {
		t.Fatalf("ci.yml has no toolchain-suites job")
	}
	var proof, upgrade, report string
	for _, s := range job.Steps {
		switch {
		case s.ID == "clusterproof":
			proof = s.If
		case s.ID == "upgrade":
			if !strings.Contains(s.Run, "make test-upgrade") {
				t.Errorf("the upgrade step runs %q, not make test-upgrade", s.Run)
			}
			upgrade = s.If
		case s.Name == "Report the failed suites":
			report = s.Env["UPGRADE"]
		}
	}
	if upgrade == "" {
		t.Fatalf("toolchain-suites has no `upgrade` step running make test-upgrade")
	}
	if upgrade != proof {
		t.Errorf("the upgrade step's if: %q differs from the clusterproof step's %q", upgrade, proof)
	}
	if report != "${{ steps.upgrade.outcome }}" {
		t.Errorf("the failed-suites report does not name the upgrade step (UPGRADE=%q)", report)
	}
}
