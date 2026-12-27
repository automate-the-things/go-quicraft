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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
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

// releaseNeeds is the part of release.yml and release-gates.yml the upgrade
// tests read: each job's needs (a name or a list), its if and its run steps.
type releaseNeeds struct {
	Jobs map[string]struct {
		Needs yaml.Node `yaml:"needs"`
		If    string    `yaml:"if"`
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

// releaseNeedsGatesProblems lists every job of doc, a release.yml, that would
// build or publish a release without the gates, or run them on a refused tag.
func releaseNeedsGatesProblems(t *testing.T, doc string) []string {
	t.Helper()
	var wf releaseNeeds
	if err := yaml.Unmarshal([]byte(doc), &wf); err != nil {
		t.Fatalf("parse release.yml: %v", err)
	}
	var problems []string
	for _, name := range []string{"release-build", "release"} {
		job, ok := wf.Jobs[name]
		if !ok {
			problems = append(problems, fmt.Sprintf("release.yml has no %s job", name))
			continue
		}
		if needs := jobNeeds(t, job.Needs); !slices.Contains(needs, "gates") {
			problems = append(problems, fmt.Sprintf("release.yml's %s job needs %v, not `gates`: it would run without the upgrade test", name, needs))
		}
		if runsAfterFailedNeed(job.If) {
			problems = append(problems, fmt.Sprintf("release.yml's %s job runs if %q: it would run after a failed upgrade (#1653)", name, job.If))
		}
	}
	if gates := wf.Jobs["gates"]; runsAfterFailedNeed(gates.If) {
		problems = append(problems, fmt.Sprintf("release.yml's gates job runs if %q: it would run on a refused tag", gates.If))
	}
	return problems
}

// TestReleasePublishNeedsUpgrade: release.yml's build job (`release-build`)
// and its Publish job (`release`) each
// need the `gates` job, which calls release-gates.yml. The `upgrade` job
// there needs validate and runs the two-build upgrade test from the release previous-candidate.sh picks, so no release
// publishes without it (#1512).
func TestReleasePublishNeedsUpgrade(t *testing.T) {
	doc := string(readWorkflow(t, "release.yml"))
	for _, p := range releaseNeedsGatesProblems(t, doc) {
		t.Error(p)
	}
	for _, name := range []string{"release-build", "release"} {
		t.Run(name+" without the gates", func(t *testing.T) {
			at := strings.Index(doc, "\n  "+name+":\n")
			if at < 0 {
				t.Fatalf("release.yml has no job %s", name)
			}
			changed := doc[:at] + mustEdit(t, doc[at:], ", gates", "")
			requireProblem(t, releaseNeedsGatesProblems(t, changed), "release.yml's "+name+" job needs")
		})
	}
	var called releaseNeeds
	if err := yaml.Unmarshal(readWorkflow(t, "release-gates.yml"), &called); err != nil {
		t.Fatalf("parse release-gates.yml: %v", err)
	}
	upgrade, ok := called.Jobs["upgrade"]
	if !ok {
		t.Fatalf("release-gates.yml has no `upgrade` job")
	}
	if needs := jobNeeds(t, upgrade.Needs); !slices.Equal(needs, []string{"validate"}) {
		t.Errorf("release-gates.yml's upgrade job needs %v, want validate", needs)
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
		t.Errorf("release-gates.yml's upgrade job has no step running test/upgrade/previous-candidate.sh and make test-upgrade")
	}
}

// requireStepUpgradesFromRC runs release-gates.yml's upgrade step script for
// v1.9.5-rc.2 in a throwaway repository that holds the earlier candidate
// v1.9.4-rc.1, the final v1.9.4 after it and, ordering above both, the alpha
// v1.9.5-alpha (#1512). A stub make on PATH records UPGRADE_FROM and its
// arguments: make test-upgrade must run once, from the base line v1.9.4, the
// newest earlier tag that is not an alpha.
// requireStepUpgradesFromRC runs release-gates.yml's upgrade step script for
// v1.9.5-rc.2 in a throwaway repository that holds the earlier candidate
// v1.9.4-rc.1, the final v1.9.4 after it and, ordering above both, the alpha
// v1.9.5-alpha (#1512). A stub make on PATH records UPGRADE_FROM and its
// arguments: make test-upgrade must run once, from the base line v1.9.4, the
// newest earlier tag that is not an alpha.
func requireStepUpgradesFromRC(t *testing.T, script string) {
	t.Helper()
	out, record, err := runRCUpgradeStep(t, script, 0)
	if err != nil {
		t.Fatalf("release-gates.yml's upgrade step failed for v1.9.5-rc.2: %v\n%s", err, out)
	}
	if got, want := record, "v1.9.4|test-upgrade\n"; got != want {
		t.Errorf("release-gates.yml's upgrade step ran make as %q (UPGRADE_FROM|args), want %q: it must upgrade from the base line, the newest earlier tag that is not an alpha", got, want)
	}
}

// runRCUpgradeStep runs script, an upgrade step, under bash for v1.9.5-rc.2
// in a throwaway repository that holds v1.9.4-rc.1, v1.9.4 and v1.9.5-alpha
// (see requireStepUpgradesFromRC). A stub make on PATH records UPGRADE_FROM
// and its arguments, then exits makeExit. It returns the step's output, the
// make record ("" when make never ran) and the step's error.
func runRCUpgradeStep(t *testing.T, script string, makeExit int) ([]byte, string, error) {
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
		"#!/usr/bin/env bash\nprintf '%s|%s\\n' \"$UPGRADE_FROM\" \"$*\" >>\""+record+"\"\nexit "+strconv.Itoa(makeExit)+"\n", 0o755)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", script)
	cmd.Dir = f.dir
	cmd.Env = append(isolatedEnv(), "TAG=v1.9.5-rc.2", "SHA=HEAD", "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("release-gates.yml's upgrade step timed out for v1.9.5-rc.2: %v\n%s", ctx.Err(), out)
	}
	got, rerr := os.ReadFile(record)
	if rerr != nil && !os.IsNotExist(rerr) {
		t.Fatalf("read the make record %s: %v", record, rerr)
	}
	return out, string(got), err
}

// upgradeFailureProblem runs script, an upgrade step, for v1.9.5-rc.2 with a
// make that fails test-upgrade (#1653). It returns "" when the step ran make
// test-upgrade and exited nonzero, so a failed upgrade stops the release
// job, which needs the gates job, from publishing; otherwise what went wrong.
func upgradeFailureProblem(t *testing.T, script string) string {
	t.Helper()
	out, record, err := runRCUpgradeStep(t, script, 1)
	if want := "v1.9.4|test-upgrade\n"; record != want {
		return fmt.Sprintf("the upgrade step ran make as %q (UPGRADE_FROM|args), want %q\n%s", record, want, out)
	}
	if err == nil {
		return fmt.Sprintf("the upgrade step exited 0 after make test-upgrade failed: a failed upgrade would not stop publication\n%s", out)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		return fmt.Sprintf("the upgrade step did not run: %v\n%s", err, out)
	}
	return ""
}

// TestUpgradeStepFailsOnFailedUpgrade runs release-gates.yml's upgrade step under
// bash with a make that fails test-upgrade: the step must exit nonzero, so
// the upgrade job fails and with it release.yml's gates job, and the release
// job, which needs gates, never publishes
// (#1653). The same check must refuse the step with its failure swallowed, so
// it can fail.
func TestUpgradeStepFailsOnFailedUpgrade(t *testing.T) {
	var wf releaseNeeds
	if err := yaml.Unmarshal(readWorkflow(t, "release-gates.yml"), &wf); err != nil {
		t.Fatalf("parse release-gates.yml: %v", err)
	}
	var script string
	for _, s := range wf.Jobs["upgrade"].Steps {
		if strings.Contains(s.Run, "test/upgrade/previous-candidate.sh") && strings.Contains(s.Run, "make test-upgrade") {
			script = s.Run
		}
	}
	if script == "" {
		t.Fatalf("release-gates.yml's upgrade job has no step running test/upgrade/previous-candidate.sh and make test-upgrade")
	}
	if p := upgradeFailureProblem(t, script); p != "" {
		t.Errorf("release-gates.yml's upgrade step: %s", p)
	}
	swallowed := strings.Replace(script, "make test-upgrade", "make test-upgrade || true", 1)
	if p := upgradeFailureProblem(t, swallowed); p == "" {
		t.Errorf("the failed-upgrade check passed a step that runs `make test-upgrade || true`")
	}
}

// runsAfterFailedNeed reports whether cond, a job-level `if:`, can run its
// job after a dependency failed. With no status function Actions adds
// success(), so the job runs only when every need succeeded. Any explicit
// status function replaces that implicit check, so cond must then guarantee
// success itself: always(), cancelled() and failure() are refused anywhere,
// and success() must be an unnegated conjunct of the whole expression, with
// no top-level || (!success(), success() || x and !(success() && x) all run
// after a failed need). Expressions are case-insensitive and may be wrapped
// in ${{ }}.
func runsAfterFailedNeed(cond string) bool {
	c := strings.Join(strings.Fields(strings.ToLower(cond)), "")
	if strings.HasPrefix(c, "${{") && strings.HasSuffix(c, "}}") {
		c = c[len("${{") : len(c)-len("}}")]
	}
	for _, f := range []string{"always(", "cancelled(", "failure("} {
		if strings.Contains(c, f) {
			return true
		}
	}
	if !strings.Contains(c, "success(") {
		return false
	}
	c = stripOuterParens(c)
	if len(splitTopLevel(c, "||")) > 1 {
		return true
	}
	for _, conj := range splitTopLevel(c, "&&") {
		if stripOuterParens(conj) == "success()" {
			return false
		}
	}
	return true
}

// splitTopLevel splits expr on op where op is outside parentheses, outside
// index brackets and outside '...' string literals (a quote inside one is
// doubled): a && inside x[...] is part of the index, not a guard.
func splitTopLevel(expr, op string) []string {
	var parts []string
	depth, start, inStr := 0, 0, false
	for i := 0; i < len(expr); i++ {
		switch ch := expr[i]; {
		case ch == '\'':
			inStr = !inStr
		case inStr:
		case ch == '(' || ch == '[':
			depth++
		case ch == ')' || ch == ']':
			depth--
		case depth == 0 && strings.HasPrefix(expr[i:], op):
			parts = append(parts, expr[start:i])
			start = i + len(op)
			i += len(op) - 1
		}
	}
	return append(parts, expr[start:])
}

// stripOuterParens removes parentheses that enclose the whole of expr.
func stripOuterParens(expr string) string {
	for len(expr) >= 2 && expr[0] == '(' && expr[len(expr)-1] == ')' {
		depth, inStr := 0, false
		for i := 0; i < len(expr); i++ {
			switch ch := expr[i]; {
			case ch == '\'':
				inStr = !inStr
			case inStr:
			case ch == '(':
				depth++
			case ch == ')':
				depth--
			}
			if depth == 0 && i < len(expr)-1 {
				return expr
			}
		}
		expr = expr[1 : len(expr)-1]
	}
	return expr
}

// TestRunsAfterFailedNeed: the conditions that run a job after a failed
// dependency are refused; plain conditions, which imply success(), are not.
func TestRunsAfterFailedNeed(t *testing.T) {
	for _, tc := range []struct {
		cond string
		want bool
	}{
		{"", false},
		{"github.ref_type == 'tag'", false},
		{"${{ success() && startsWith(github.ref, 'refs/tags/') }}", false},
		{"startsWith(github.ref, 'refs/tags/') && success()", false},
		{"(success()) && github.ref_type == 'tag'", false},
		{"${{ (success() && github.ref_type == 'tag') }}", false},
		{"success() && (github.ref_type == 'tag' || github.event_name == 'push')", false},
		{"success() && github.ref_name != '||'", false},
		{"success() && fromJSON(env.TARGETS)[github.ref_type == 'tag' || github.event_name == 'push']", false},
		{"always()", true},
		{"${{ always() }}", true},
		{"!cancelled()", true},
		{"${{ ! Cancelled ( ) }}", true},
		{"success() || failure()", true},
		{"failure()", true},
		{"ALWAYS() && github.ref_type == 'tag'", true},
		// Negated success() suppresses the implicit check and runs on failure.
		{"!success()", true},
		{"${{ !success() && github.ref_type == 'tag' }}", true},
		{"!(success() && github.ref_type == 'tag')", true},
		{"!(success())", true},
		// A permissive disjunct lets the job run after a failed need.
		{"success() || github.ref_type == 'tag'", true},
		{"github.ref_type == 'tag' || success()", true},
		{"(success() || github.event_name == 'push') && github.ref_type == 'tag'", true},
		{"success() && github.ref_type == 'tag' || github.event_name == 'push'", true},
		{"success() == false", true},
		// A success() inside an index expression guards nothing.
		{"fromJSON(env.TARGETS)[github.ref_type == 'tag' && success() && 'publish']", true},
		{"github.ref_type == 'tag' && fromJSON(env.TARGETS)[success() && 'publish']", true},
	} {
		if got := runsAfterFailedNeed(tc.cond); got != tc.want {
			t.Errorf("runsAfterFailedNeed(%q) = %v, want %v", tc.cond, got, tc.want)
		}
	}
}

// requireStepPassesAlpha runs release-gates.yml's upgrade step script for alpha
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
		cmd.Env = append(isolatedEnv(), "TAG="+tag, "SHA=HEAD", "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Errorf("release-gates.yml's upgrade step failed for the alpha %s, blocking its release: %v\n%s", tag, err, out)
		}
		if _, err := os.Stat(record); err == nil {
			t.Errorf("release-gates.yml's upgrade step ran make for the alpha %s (%q); the alpha line does not support rolling upgrades", tag, readFile(t, record))
		}
	}
}

// requireStepPassesBeforeTheWipe runs release-gates.yml's upgrade step script for
// v1.0.0-rc.2 and v1.0.0-rc.1 with v1.0.0-rc.1 and the final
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
		cmd.Env = append(isolatedEnv(), "TAG="+tag, "SHA=HEAD", "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		out, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Errorf("release-gates.yml's upgrade step failed for %s, which has no base line: %v\n%s", tag, err, out)
		}
		if !strings.Contains(string(out), "no base line") {
			t.Errorf("release-gates.yml's upgrade step for %s did not say it has no base line:\n%s", tag, out)
		}
		if _, err := os.Stat(record); err == nil {
			t.Errorf("release-gates.yml's upgrade step ran make for %s (%q); a target at or before v1.0.0-rc.2 has no base line", tag, readFile(t, record))
		}
	}
}
