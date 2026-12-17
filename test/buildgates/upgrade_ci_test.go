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
			ID             string            `yaml:"id"`
			Name           string            `yaml:"name"`
			Uses           string            `yaml:"uses"`
			With           map[string]any    `yaml:"with"`
			If             string            `yaml:"if"`
			Env            map[string]string `yaml:"env"`
			Run            string            `yaml:"run"`
			TimeoutMinutes int               `yaml:"timeout-minutes"`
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

// upgradeSelector matches the path selector of a step's if: one
// `needs.preflight.outputs.<name> == 'true'` term, or several joined by ||
// in parentheses.
var upgradeSelector = regexp.MustCompile(`\(?needs\.preflight\.outputs\.\w+ == 'true'(?: \|\| needs\.preflight\.outputs\.\w+ == 'true')*\)?`)

// selectorOutputs returns the preflight outputs a step's if selects on.
func selectorOutputs(cond string) []string {
	var outs []string
	for _, m := range regexp.MustCompile(`needs\.preflight\.outputs\.(\w+) == 'true'`).FindAllStringSubmatch(upgradeSelector.FindString(cond), -1) {
		outs = append(outs, m[1])
	}
	return outs
}

// ciPattern returns the extended regex ci.yml sets as env var name.
func ciPattern(t *testing.T, raw []byte, name string) *regexp.Regexp {
	t.Helper()
	m := regexp.MustCompile(`(?m)^  ` + name + `: '([^']+)'`).FindSubmatch(raw)
	if m == nil {
		t.Fatalf("%s sets no %s", ciWorkflowPath, name)
	}
	return regexp.MustCompile(string(m[1]))
}

// upgradeScopePaths are files a pull request may change alone that must run
// the two-build upgrade test: the transport, the wire types, the version
// switch with the message handler that feeds it the peers' advertisements
// and the host that sets its window and retries it (#1537), and the harness.
var upgradeScopePaths = []string{
	"pkg/internal/transport/quic.go", "pkg/proto/entry.go", "pkg/wireswitch.go",
	"pkg/messagehandler.go", "pkg/host.go",
	"test/upgrade/upgrade_test.go", "test/upgrade/node/main.go",
}

// TestUpgradeRunsInCI: the two-build upgrade test and its tag fetch are steps
// of the toolchain-suites job on the clusterproof step's condition, its path
// selector widened to outputs whose patterns together cover the transport,
// the wire types, the version switch (pkg/messagehandler.go and pkg/host.go
// included) and the harness (docs/SPEC.md rolling-upgrade-proof, #1512,
// #1537).
func TestUpgradeRunsInCI(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	patterns := map[string]*regexp.Regexp{
		"clusterproof": ciPattern(t, raw, "CLUSTERPROOF_PATTERN"),
		"nextwire":     ciPattern(t, raw, "NEXTWIRE_PATTERN"),
	}

	job, ok := parseUpgradeWorkflow(t, "ci.yml").Jobs["toolchain-suites"]
	if !ok {
		t.Fatalf("ci.yml has no toolchain-suites job")
	}
	var proof, tags, upgrade, report string
	for _, s := range job.Steps {
		switch {
		case s.ID == "clusterproof":
			proof = s.If
		case s.ID == "upgrade-tags":
			tags = s.If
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
	if tags != upgrade {
		t.Errorf("the upgrade-tags step's if: %q differs from the upgrade step's %q", tags, upgrade)
	}
	if got, want := upgradeSelector.ReplaceAllString(upgrade, "SEL"), upgradeSelector.ReplaceAllString(proof, "SEL"); got != want {
		t.Errorf("the upgrade step's if: %q is not the clusterproof step's %q with another path selector", upgrade, proof)
	}
	outs := selectorOutputs(upgrade)
	if len(outs) == 0 {
		t.Fatalf("the upgrade step's if: %q selects on no preflight output", upgrade)
	}
	for _, p := range upgradeScopePaths {
		matched := false
		for _, o := range outs {
			re, ok := patterns[o]
			if !ok {
				t.Fatalf("the upgrade step selects on preflight output %q, which has no pattern here", o)
			}
			matched = matched || re.MatchString(p)
		}
		if !matched {
			t.Errorf("no pattern of the upgrade step's selector %v matches %s; a PR changing it alone must run the upgrade test", outs, p)
		}
	}
	if report != "${{ steps.upgrade.outcome }}" {
		t.Errorf("the failed-suites report does not name the upgrade step (UPGRADE=%q)", report)
	}
}

// imageCredentialVars are the forge credential variables
// scripts/in-toolchain-image.sh passes into a bridge stage by name.
var imageCredentialVars = []string{"GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0"}

// TestUpgradeStageCarriesNoCredential: make test-upgrade runs this tree's
// code in the toolchain image with a network, so no forge credential may
// reach that container (#1512). The image gets the checkout as a tar of the
// workspace and only the variables in-toolchain-image.sh names, so the
// toolchain-suites checkout persists no credentials, the upgrade step blanks
// every credential variable the script passes through (it skips an empty
// one), names no secret or token, and the script passes no other one.
func TestUpgradeStageCarriesNoCredential(t *testing.T) {
	job, ok := parseUpgradeWorkflow(t, "ci.yml").Jobs["toolchain-suites"]
	if !ok {
		t.Fatalf("ci.yml has no toolchain-suites job")
	}
	checkouts, found := 0, false
	for _, s := range job.Steps {
		if strings.HasPrefix(s.Uses, "actions/checkout@") {
			checkouts++
			if v, ok := s.With["persist-credentials"].(bool); !ok || v {
				t.Errorf("the toolchain-suites checkout does not set persist-credentials: false (with: %v)", s.With)
			}
		}
		if s.ID != "upgrade" {
			continue
		}
		found = true
		for _, v := range imageCredentialVars {
			got, set := s.Env[v]
			if !set || got != "" {
				t.Errorf("the upgrade step does not blank %s (env: %v)", v, s.Env)
			}
		}
		for k, v := range s.Env {
			if strings.Contains(v, "secrets.") || strings.Contains(v, "github.token") {
				t.Errorf("the upgrade step's env %s names a credential: %q", k, v)
			}
		}
		if s.TimeoutMinutes < 1200/60+5 {
			t.Errorf("the upgrade step's timeout-minutes %d does not cover two builds and the 1200 s test", s.TimeoutMinutes)
		}
	}
	if checkouts == 0 {
		t.Errorf("toolchain-suites has no checkout step")
	}
	if !found {
		t.Fatalf("toolchain-suites has no `upgrade` step")
	}

	raw, err := os.ReadFile("../../scripts/in-toolchain-image.sh")
	if err != nil {
		t.Fatalf("read in-toolchain-image.sh: %v", err)
	}
	m := regexp.MustCompile(`(?m)^  for v in ([^;]+); do\s*\n\s*if \[ -n "\$\{!v:-\}" \]; then args\+=\(--env "\$v"\); fi`).FindSubmatch(raw)
	if m == nil {
		t.Fatalf("in-toolchain-image.sh: no bridge pass-through loop found; re-check which variables reach the container")
	}
	allowed := map[string]bool{"GOPRIVATE": true, "TRIVY_DB_REPOSITORY": true, "TRIVY_JAVA_DB_REPOSITORY": true, "TRIVY_INSECURE": true}
	for _, v := range imageCredentialVars {
		allowed[v] = true
	}
	for _, v := range strings.Fields(strings.ReplaceAll(string(m[1]), "\\", " ")) {
		if !allowed[v] {
			t.Errorf("in-toolchain-image.sh passes %s into a bridge stage; blank it in the upgrade step and list it here", v)
		}
	}
}
