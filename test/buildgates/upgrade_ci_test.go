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
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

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

// releaseNeeds is the part of release.yml TestReleasePublishNeedsUpgrade
// reads: each job's needs (a name or a list) and its run steps.
type releaseNeeds struct {
	Jobs map[string]struct {
		Needs yaml.Node `yaml:"needs"`
		Steps []struct {
			Run string `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

// jobNeeds returns a job's needs whether written as one name or a list.
func jobNeeds(t *testing.T, n yaml.Node) []string {
	t.Helper()
	var one string
	if n.Kind == yaml.ScalarNode && n.Decode(&one) == nil {
		return []string{one}
	}
	var list []string
	if n.Kind != 0 {
		if err := n.Decode(&list); err != nil {
			t.Fatalf("decode needs: %v", err)
		}
	}
	return list
}

// TestReleasePublishNeedsUpgrade: release.yml's Publish job (`release`)
// needs the `upgrade` job, which needs validate and runs the two-build
// upgrade test from the release previous-candidate.sh picks, so no release
// publishes without it (#1512).
func TestReleasePublishNeedsUpgrade(t *testing.T) {
	var wf releaseNeeds
	if err := yaml.Unmarshal(readWorkflow(t, "release.yml"), &wf); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}
	release, ok := wf.Jobs["release"]
	if !ok {
		t.Fatalf("release.yml has no `release` (Publish) job")
	}
	if !slices.Contains(jobNeeds(t, release.Needs), "upgrade") {
		t.Errorf("release.yml's Publish job needs %v, not `upgrade`: a release would publish without the upgrade test", jobNeeds(t, release.Needs))
	}
	upgrade, ok := wf.Jobs["upgrade"]
	if !ok {
		t.Fatalf("release.yml has no `upgrade` job")
	}
	if needs := jobNeeds(t, upgrade.Needs); !slices.Equal(needs, []string{"validate"}) {
		t.Errorf("release.yml's upgrade job needs %v, want validate", needs)
	}
	found := false
	for _, s := range upgrade.Steps {
		if strings.Contains(s.Run, "test/upgrade/previous-candidate.sh") && strings.Contains(s.Run, "make test-upgrade") {
			found = true
			requireStepUpgradesFromRC(t, s.Run)
			requireStepPassesAlpha(t, s.Run)
			requireStepPassesBeforeTheWipe(t, s.Run)
		}
	}
	if !found {
		t.Errorf("release.yml's upgrade job has no step running test/upgrade/previous-candidate.sh and make test-upgrade")
	}
}

// requireStepUpgradesFromRC runs release.yml's upgrade step script for
// v1.9.5-rc.2 in a throwaway repository that holds the earlier candidate
// v1.9.4-rc.1, the final v1.9.4 after it and, ordering above both, the alpha
// v1.9.5-alpha (#1512). A stub make on PATH records UPGRADE_FROM and its
// arguments: make test-upgrade must run once, from the base line v1.9.4, the
// newest earlier tag that is not an alpha.
func requireStepUpgradesFromRC(t *testing.T, script string) {
	t.Helper()
	f := &releaseFixture{t: t, dir: t.TempDir()}
	if err := os.MkdirAll(filepath.Join(f.dir, "test/upgrade"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(f.dir, "test/upgrade/previous-candidate.sh"),
		readFile(t, filepath.Join(repoRoot, "test/upgrade/previous-candidate.sh")), 0o755)
	commit := func(msg string) {
		f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", msg)
	}
	f.git("init", "-q", "-b", "main", ".")
	f.git("add", ".")
	for _, tag := range []string{"v1.9.4-rc.1", "v1.9.4", "v1.9.5-alpha"} {
		commit(tag)
		f.git("tag", tag)
	}
	commit("candidate")
	f.git("tag", "v1.9.5-rc.2")

	bin := t.TempDir()
	record := filepath.Join(t.TempDir(), "make.log")
	writeFile(t, filepath.Join(bin, "make"),
		"#!/usr/bin/env bash\nprintf '%s|%s\\n' \"$UPGRADE_FROM\" \"$*\" >>\""+record+"\"\n", 0o755)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", script)
	cmd.Dir = f.dir
	cmd.Env = append(isolatedEnv(), "TAG=v1.9.5-rc.2", "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("release.yml's upgrade step failed for v1.9.5-rc.2: %v\n%s", err, out)
	}
	if got, want := readFile(t, record), "v1.9.4|test-upgrade\n"; got != want {
		t.Errorf("release.yml's upgrade step ran make as %q (UPGRADE_FROM|args), want %q: it must upgrade from the base line, the newest earlier tag that is not an alpha", got, want)
	}
}

// requireStepPassesAlpha runs release.yml's upgrade step script for alpha
// tags (#1512): the alpha line does not support rolling upgrades, so the step
// must succeed without running make, whether an earlier release candidate
// exists (v1.9.6-alpha above v1.9.4-rc.1) or none does (v0.9.3-alpha, the
// case that blocked every alpha release).
func requireStepPassesAlpha(t *testing.T, script string) {
	t.Helper()
	for _, tag := range []string{"v1.9.6-alpha", "v0.9.3-alpha"} {
		f := &releaseFixture{t: t, dir: t.TempDir()}
		if err := os.MkdirAll(filepath.Join(f.dir, "test/upgrade"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(f.dir, "test/upgrade/previous-candidate.sh"),
			readFile(t, filepath.Join(repoRoot, "test/upgrade/previous-candidate.sh")), 0o755)
		commit := func(msg string) {
			f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", msg)
		}
		f.git("init", "-q", "-b", "main", ".")
		f.git("add", ".")
		commit("earlier")
		f.git("tag", "v1.9.4-rc.1")
		commit("alpha")
		f.git("tag", tag)

		bin := t.TempDir()
		record := filepath.Join(t.TempDir(), "make.log")
		writeFile(t, filepath.Join(bin, "make"),
			"#!/usr/bin/env bash\nprintf '%s|%s\\n' \"$UPGRADE_FROM\" \"$*\" >>\""+record+"\"\n", 0o755)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		cmd := exec.CommandContext(ctx, "bash", "-c", script)
		cmd.Dir = f.dir
		cmd.Env = append(isolatedEnv(), "TAG="+tag, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Errorf("release.yml's upgrade step failed for the alpha %s, blocking its release: %v\n%s", tag, err, out)
		}
		if _, err := os.Stat(record); err == nil {
			t.Errorf("release.yml's upgrade step ran make for the alpha %s (%q); the alpha line does not support rolling upgrades", tag, readFile(t, record))
		}
	}
}


// requireStepPassesBeforeTheWipe runs release.yml's upgrade step script for
// v1.0.0-rc.2 and v1.0.0-rc.1 with the earlier candidates v1.0.0-rc.1 and
// v0.9.4 tagged (#1512): a target at or before v1.0.0-rc.2 has no base line,
// because data directories written before it are wiped, not upgraded
// (docs/compatibility/architecture.md). The step must say so and succeed
// without running make.
func requireStepPassesBeforeTheWipe(t *testing.T, script string) {
	t.Helper()
	for _, tag := range []string{"v1.0.0-rc.2", "v1.0.0-rc.1"} {
		f := &releaseFixture{t: t, dir: t.TempDir()}
		if err := os.MkdirAll(filepath.Join(f.dir, "test/upgrade"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(f.dir, "test/upgrade/previous-candidate.sh"),
			readFile(t, filepath.Join(repoRoot, "test/upgrade/previous-candidate.sh")), 0o755)
		commit := func(msg string) {
			f.git("-c", "commit.gpgsign=false", "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", msg)
		}
		f.git("init", "-q", "-b", "main", ".")
		f.git("add", ".")
		commit("v0.9.4")
		f.git("tag", "v0.9.4")
		if tag != "v1.0.0-rc.1" {
			commit("v1.0.0-rc.1")
			f.git("tag", "v1.0.0-rc.1")
		}
		commit("target")
		f.git("tag", tag)

		bin := t.TempDir()
		record := filepath.Join(t.TempDir(), "make.log")
		writeFile(t, filepath.Join(bin, "make"),
			"#!/usr/bin/env bash\nprintf '%s|%s\\n' \"$UPGRADE_FROM\" \"$*\" >>\""+record+"\"\n", 0o755)
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		cmd := exec.CommandContext(ctx, "bash", "-c", script)
		cmd.Dir = f.dir
		cmd.Env = append(isolatedEnv(), "TAG="+tag, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Errorf("release.yml's upgrade step failed for %s, which has no base line: %v\n%s", tag, err, out)
		}
		if !strings.Contains(string(out), "no base line") {
			t.Errorf("release.yml's upgrade step for %s did not say it has no base line:\n%s", tag, out)
		}
		if _, err := os.Stat(record); err == nil {
			t.Errorf("release.yml's upgrade step ran make for %s (%q); a target at or before v1.0.0-rc.2 has no base line", tag, readFile(t, record))
		}
	}
}
