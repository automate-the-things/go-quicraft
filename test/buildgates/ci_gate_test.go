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
	"sort"
	"strings"
	"testing"
)

var ciWorkflowPath = filepath.Join(repoRoot, ".github", "workflows", "ci.yml")

// gateJobName is the job that publishes the one required check, `CI Gate`.
const gateJobName = "ci-gate"

// ciJobs returns every top-level job id in ci.yml, in file order.
func ciJobs(t *testing.T, body string) []string {
	t.Helper()
	var jobs []string
	inJobs := false
	for _, line := range strings.Split(body, "\n") {
		if line == "jobs:" {
			inJobs = true
			continue
		}
		if !inJobs {
			continue
		}
		if m := regexp.MustCompile(`^  ([a-z0-9][a-z0-9-]*):\s*$`).FindStringSubmatch(line); m != nil {
			jobs = append(jobs, m[1])
		}
	}
	if len(jobs) < 2 {
		t.Fatalf("found %d jobs in %s; discovery has broken and every assertion "+
			"below would pass over an empty set", len(jobs), ciWorkflowPath)
	}
	return jobs
}

// TestCIGateDependsOnEveryJobAndChecksEveryDependency is the gate's own gate.
//
// Exactly ONE check is required, so `CI Gate` speaks
// for the whole pipeline. Two ways that claim rots, both silent:
//
//   - a NEW JOB is added and not wired into `needs`. The gate goes green while
//     that job is red, which is worse than having no gate: the rollup's whole
//     value is that a reader can trust one context.
//   - a job IS in `needs` but has no `check` line. `needs` only orders
//     execution; with gateIf the gate runs regardless of the
//     dependency's result, so an unchecked dependency is decorative.
//
// The second is the nastier one, because the job appears in the workflow and
// appears in the gate, and still gates nothing.
func TestCIGateDependsOnEveryJobAndChecksEveryDependency(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	body := string(raw)

	jobs := ciJobs(t, body)
	var gateFound bool
	var substantive []string
	for _, j := range jobs {
		if j == gateJobName {
			gateFound = true
			continue
		}
		if outsideGate[j] {
			continue
		}
		substantive = append(substantive, j)
	}
	if !gateFound {
		t.Fatalf("ci.yml has no %q job. Branch protection requires the single "+
			"context it publishes (CI / CI Gate); without it the only options are "+
			"to require nothing or to require one leg and leave the rest advisory.",
			gateJobName)
	}

	// The gate's own `needs:` list.
	needsRe := regexp.MustCompile(`(?m)^  ` + gateJobName + `:\n(?:.*\n)*?    needs: \[([^\]]*)\]`)
	m := needsRe.FindStringSubmatch(body)
	if m == nil {
		t.Fatalf("%s has no `needs: [...]` line. A gate that depends on nothing "+
			"reports success the moment the workflow starts.", gateJobName)
	}
	var needs []string
	for _, n := range strings.Split(m[1], ",") {
		if n = strings.TrimSpace(n); n != "" {
			needs = append(needs, n)
		}
	}

	// Every `check <job> "..."` line in the gate's script.
	var checked []string
	for _, c := range regexp.MustCompile(`(?m)^\s+check\s+(\S+)\s+"`).FindAllStringSubmatch(body, -1) {
		checked = append(checked, c[1])
	}
	if len(checked) == 0 {
		t.Fatal("the CI Gate job runs no `check` lines at all; it passes unconditionally")
	}

	sort.Strings(substantive)
	sort.Strings(needs)
	sort.Strings(checked)

	if diff := missing(substantive, needs); len(diff) > 0 {
		t.Errorf("jobs exist in ci.yml but are NOT in %s's needs: %v\n\n"+
			"The gate would report success while these are red. Add each to `needs` "+
			"AND to a `check` line.", gateJobName, diff)
	}
	if diff := missing(needs, checked); len(diff) > 0 {
		t.Errorf("jobs are in %s's needs but have NO `check` line: %v\n\n"+
			"`needs` only orders execution. With `if: always()` the gate runs whatever "+
			"the dependency did, so an unchecked dependency gates nothing.", gateJobName, diff)
	}
	if diff := missing(checked, needs); len(diff) > 0 {
		t.Errorf("jobs have a `check` line but are NOT in %s's needs: %v\n\n"+
			"`needs.<job>.result` is empty for a job that is not a dependency, so the "+
			"check reads a blank string and never matches `success` — it would fail "+
			"the gate permanently.", gateJobName, diff)
	}
}

// TestCIGateRunsEvenWhenADependencyFails pins gateIf.
//
// Without a status function in its `if:` the gate is SKIPPED when any
// dependency fails. A skipped required check counts as passed, so the merge
// would go through on a failed job.
func TestCIGateRunsEvenWhenADependencyFails(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	gate := regexp.MustCompile(`(?m)^  ` + gateJobName + `:\n(?:(?:    |      |\n).*\n)*`).FindString(string(raw))
	if gate == "" {
		t.Fatalf("could not isolate the %s job body", gateJobName)
	}
	if !regexp.MustCompile(`(?m)^    if: ` + regexp.QuoteMeta(gateIf) + `\s*$`).MatchString(gate) {
		t.Errorf("%s is missing `if: %s`:\n%s\n\n"+
			"Without it the gate is skipped when a dependency fails, publishes no "+
			"status, and a required context never arrives.", gateJobName, gateIf, gate)
	}
	// Fail-closed: anything that is not success, or a skip the job's tier
	// excuses, must be treated as failure.
	// ci-template v1.21 breaks the line after `in`.
	if !regexp.MustCompile(`case "\$2" in\s+success\)`).MatchString(gate) {
		t.Errorf("%s's check does not compare against `success` explicitly. It must "+
			"treat skipped and cancelled as failure — a job skipped because its own "+
			"dependency failed has not passed.", gateJobName)
	}
}

// fullTierIf is the condition every full-tier job carries, the workflow's
// CI_FULL_TIER expression (ci-template v1.67): every event but a
// workflow_dispatch off main and off ci/deps-bump, and a pull request only
// when it is labelled ci:full. The merge_group run is the full tier.
const fullTierIf = `(github.event_name != 'workflow_dispatch' || github.ref == 'refs/heads/main' || github.ref == 'refs/heads/ci/deps-bump') && (github.event_name != 'pull_request' || ` + fullLabelEnv + `)`

// fullLabelEnv is the workflow's CI_FULL_LABEL (ci-template v1.41): `ci:full`
// on a pull request turns off the docs-only and lint-gates path scopes and,
// since v1.67, selects the full tier (fullTierIf reads it too).
const fullLabelEnv = `contains(github.event.pull_request.labels.*.name, 'ci:full')`

// pullIf is the Row job's condition (ci-template v1.55, v1.67): a non-draft
// pull request whose run preflight did not hold. CI Gate checks it as `pull`.
const pullIf = `github.event_name == 'pull_request' && ` + notDraft + ` && ` + notHeld + ` && ` + docsOnlySkip

// nightlyIf is the condition every nightly job carries: schedule and workflow_dispatch only.
const nightlyIf = `github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'`

// notDraft is the guard that runs no CI for a draft pull request.
const notDraft = `!github.event.pull_request.draft`

// notHeld skips a job on a run preflight held (ci-template v1.67), whose CI
// Gate reports HELD in its own step before it checks any job (v1.70: a pass
// only under the merge queue).
const notHeld = `needs.preflight.outputs.verdict != 'held'`

// draftFullTierIf is fullTierIf with the v1.26 draft guard.
const draftFullTierIf = fullTierIf + ` && ` + notDraft

// docsOnlySkip is the term a job carries to skip on a docs-only pull request.
const docsOnlySkip = `needs.preflight.outputs.docs_only != 'true'`

// codePathsSkip is the term a code job carries to skip on a pull request
// under the merge queue whose diff misses CODE_PATTERN (ci-template v1.84.0).
const codePathsSkip = `needs.preflight.outputs.code_paths != 'false'`

// releasabilityAlone is the condition under which make coverage skips and the
// lint job runs the releasability test alone (ci-template v1.26.1, v1.84.0).
const releasabilityAlone = `(needs.preflight.outputs.docs_only == 'true' || needs.preflight.outputs.code_paths == 'false')`

// codeSelGateSkip is CI Gate's one reading of CODE_SEL (ci-template v1.84.0):
// a skipped code job passes on it only on a pull request.
const codeSelGateSkip = `elif [ "$3" = code ] && [ "${PULL}" = true ] && [ "${CODE_SEL}" != true ]; then`

// guardedFullTierIf is the integration job's condition (ci-template v1.67):
// the full tier with the draft guard, the schedule guard's verdict and the
// docs-only skip.
const guardedFullTierIf = draftFullTierIf + ` && ` + guardRun + ` && ` + docsOnlySkip

// integrationFullTierIf is the integration job's condition as of ci-template
// v1.76: guardedFullTierIf, and on a ci:full pull request a changed file
// matching INTEGRATION_PATTERN (preflight's integration_paths, never false
// off a pull request). v1.86.0: and integration-image selected a shard
// (it_shards is `[]` only on a scoped pull request that selected none).
const integrationFullTierIf = guardedFullTierIf + ` && needs.integration-image.outputs.it_shards != '[]' && needs.preflight.outputs.integration_paths != 'false'`

// integrationImageFullTierIf is integration-image's: the guarded full tier,
// and (ci-template v1.86.0) code_paths and go_paths as the template's.
const integrationImageFullTierIf = guardedFullTierIf + ` && ` + codePathsSkip + ` && needs.preflight.outputs.go_paths != 'false'`

// draftGateFail is the line that makes ci-gate fail on a draft, so no skipped
// draft run reads as passed.
const draftGateFail = `if [ "${DRAFT}" = true ]; then`

// fullTierEnv is the workflow's CI_FULL_TIER (ci-template v1.30 fix 5,
// v1.67): the full tier is every event but a workflow_dispatch off main and
// off ci/deps-bump, and a pull request only with ci:full; the schedule guard
// refuses such a dispatch, so its full-tier jobs skip on the verdict.
const fullTierEnv = fullTierIf

// guardRun is the schedule guard's verdict (ci-template v1.29.3, v1.30): every
// bigdisk job ANDs it onto its condition, and ci-gate reads its skip as passed
// only on a proven tree.
const guardRun = `needs.preflight.outputs.verdict == 'run'`

// gateIf is ci-gate's condition (ci-template v1.29.3): !cancelled(), except that a
// busy schedule run skips the gate so it never posts a green nightly. v1.64: a
// merge_group run takes always(), so a cancelled queue run posts a failing
// gate, never a skip the queue could read as passed. v1.67: a pull request
// takes always() too, unless the repository variable CI_MERGE_QUEUE is `true`.
// v1.73: with it `true`, a run preflight held as a draft skips the gate.
const gateIf = `${{ ((github.event_name == 'merge_group' || (startsWith(github.event_name, 'pull_request') && vars.CI_MERGE_QUEUE != 'true')) && always() || !cancelled()) && (github.event_name != 'schedule' || needs.preflight.outputs.verdict != 'busy') && !(github.event_name == 'pull_request' && vars.CI_MERGE_QUEUE == 'true' && needs.preflight.result == 'success' && needs.preflight.outputs.verdict == 'held' && startsWith(needs.preflight.outputs.hold, 'draft')) }}`

// outsideGate is the jobs ci-gate does not need (ci-template v1.30):
// publish-images and publish-integration-image publish from main alone,
// queue-sweep cancels superseded merge_group runs, and affected-audit judges
// the day's runs on a schedule run. ci-template v1.81: failure-issue runs after
// the gate (it needs ci-gate) to file an issue for a failed schedule run;
// TestCIFailureIssueCallerShape holds it to its own rules.
var outsideGate = map[string]bool{"publish-images": true, "failure-issue": true, "publish-integration-image": true, "queue-sweep": true, "affected-audit": true}

// TestCIFailureIssueCallerShape keeps the failure-issue exemption to the
// exact v1.81 caller: a schedule-only `uses:` of failure-issue.yml that
// needs ci-gate and is never checked by it.
func TestCIFailureIssueCallerShape(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	body := string(raw)
	job := regexp.MustCompile(`(?m)^  failure-issue:\n(?:(?:    |      |\n).*\n)*`).FindString(body)
	if job == "" {
		t.Fatalf("ci.yml has no failure-issue job (ci-template v1.81)")
	}
	for _, want := range []string{
		"    if: ${{ always() && github.server_url == 'https://github.com' && github.event_name == 'schedule' }}\n",
		"    uses: ./.github/workflows/failure-issue.yml\n",
		"      gate-job: " + gateJobName + "\n",
	} {
		if !strings.Contains(job, want) {
			t.Errorf("the failure-issue job lacks %q (ci-template v1.81)", strings.TrimSpace(want))
		}
	}
	if !regexp.MustCompile(`(?m)^    needs: \[[^\]]*\b` + gateJobName + `\b[^\]]*\]$`).MatchString(job) {
		t.Errorf("the failure-issue job does not need %s; it must run after the verdict", gateJobName)
	}
	if strings.Contains(job, "runs-on:") || strings.Contains(job, "steps:") {
		t.Errorf("the failure-issue job is a `uses:` caller and carries no runs-on or steps")
	}
	if regexp.MustCompile(`(?m)^\s+check\s+failure-issue\s+"`).MatchString(body) {
		t.Errorf("%s checks failure-issue, which runs after it", gateJobName)
	}
}

// jobCondition is a job's `if:` expression with the schedule guard's verdict
// removed, so the tier checks compare the condition the job had before it.
func jobCondition(job string) (string, bool) {
	m := regexp.MustCompile(`(?m)^    if: \$\{\{ (.*) \}\}(?:\s+#.*)?$`).FindStringSubmatch(job)
	if m == nil {
		return "", false
	}
	c := m[1]
	// v1.85.0: the handover terms a job that needs toolchain carries, the
	// integration-image job's merge queue pair and coverage's unit success
	// do not change a job's tier.
	c = strings.Replace(c, " && "+handoverTerms, "", 1)
	c = strings.Replace(c, handoverTerms+" && ", "", 1)
	c = strings.Replace(c, integrationImageMQSkip, "", 1)
	c = strings.Replace(c, unitSucceeded, "", 1)
	c = strings.Replace(c, takesIntegrationImage, "", 1)
	c = strings.Replace(c, soakTakesIntegrationImage, "", 1)
	// LOCAL (v1.80): a job that needs image runs on image's success, or on
	// its skip when the merge queue proof proved image; the tier condition
	// is the parenthesised rest.
	if rest, ok := strings.CutPrefix(c, imageProvenPrefix+"("); ok && strings.HasSuffix(rest, ")") {
		c = rest[:len(rest)-1]
	}
	// v1.80: a merge_group run skips a job a green pull_request run of the
	// same tree proved; CI Gate passes that skip only on the proof
	// (mqproven), so the term does not change the job's tier.
	c = mqSkipTerm.ReplaceAllString(c, "")
	c = strings.TrimSuffix(c, " && "+guardRun)
	c = strings.TrimPrefix(c, guardRun+" && ")
	if c == guardRun {
		c = ""
	}
	return c, true
}

// mqSkipTerm is the v1.80 merge queue proof term a job ANDs onto its `if:`.
var mqSkipTerm = regexp.MustCompile(` && !contains\(needs\.preflight\.outputs\.mq_skip, ',[a-z-]+,'\)`)

// cancelFunc is GitHub Actions' status function that is true once a run is
// canceled.
const cancelFunc = "cancelled()"

const (
	// handoverTerms (ci-template v1.85.0, v1.85.1 adoption note (b)) are the
	// terms a tier's job that needs toolchain carries before or after its tier's terms;
	// without them Actions skips the job whenever toolchain skips on a hit.
	handoverTerms = "!" + cancelFunc + ` && needs.preflight.result == 'success' && contains(fromJSON('["success","skipped"]'), needs.toolchain.result)`
	// integrationImageMQSkip skips integration-image on a merge_group run
	// only when a pull_request run proved both it and integration.
	integrationImageMQSkip = ` && !(contains(needs.preflight.outputs.mq_skip, ',integration-image,') && contains(needs.preflight.outputs.mq_skip, ',integration,'))`
	// unitSucceeded is coverage's own term: the handover terms' status
	// function would run it after a skipped or failed unit leg.
	unitSucceeded = ` && needs.unit.result == 'success'`
	// takesIntegrationImage is integration's term (from the go-enclave
	// canary): integration-image ran past a skipped toolchain job, so the
	// legs name its success with a status function or Actions skips them.
	takesIntegrationImage = " && !" + cancelFunc + ` && needs.preflight.result == 'success' && needs.integration-image.result == 'success'`
	// soakTakesIntegrationImage is soak's, which follows integration too.
	soakTakesIntegrationImage = " && !" + cancelFunc + ` && needs.preflight.result == 'success' && needs.integration.result == 'success' && needs.integration-image.result == 'success'`
	// toolchainIf is the toolchain job's condition (CI Gate reads it `once`):
	// github.com, the guard's run, a registry miss, hosted image jobs and no
	// docs-only push to main.
	toolchainIf = `github.server_url == 'https://github.com' && ` + guardRun + ` && needs.preflight.outputs.toolchain_hit == 'false' && needs.preflight.outputs.docs_push != 'true' && !contains(needs.preflight.outputs.runner_docker, 'self-hosted')`
)

// imageProvenPrefix opens the `if:` of a job that needs image (LOCAL v1.80):
// it runs when image succeeded or was skipped as proven by the merge queue.
const imageProvenPrefix = `!cancelled() && (needs.image.result == 'success' || (needs.image.result == 'skipped' && contains(needs.preflight.outputs.mq_skip, ',image,'))) && `

// diffIf is the v1.80 gitleaks job's condition (CI Gate tier `diff`), with
// the schedule guard's verdict and the merge queue proof term removed.
const diffIf = `(github.event_name == 'pull_request' || github.event_name == 'merge_group') && ` + notDraft

// TestCIGateTiersMatchTheJobs pins each job's tier to the gate.
//
// ci-gate passes a skipped job only when the tier on its check line excuses the
// skip in that run (a `full` job when the run did not select the full tier, a
// `nightly` job when it is neither scheduled nor dispatched), when the push to
// main is docs-only, or when another run proved the tree. Two drifts would break
// that: a job whose `if:` differs from its tier's condition, so the
// gate excuses a skip in a run that should have executed it; and a PR-tier
// job that gains an `if:` beyond the draft guard, the verdict and the held
// skip, so it skips on some event and fails the gate there.
func TestCIGateTiersMatchTheJobs(t *testing.T) {
	raw, err := os.ReadFile(ciWorkflowPath)
	if err != nil {
		t.Fatalf("read %s: %v", ciWorkflowPath, err)
	}
	body := string(raw)

	if !strings.Contains(body, "\n  CI_FULL_TIER: ${{ "+fullTierEnv+" }}\n") {
		t.Errorf("the workflow's CI_FULL_TIER is not the full-tier condition %q (ci-template v1.30)", fullTierEnv)
	}
	if !strings.Contains(body, "\n  CI_FULL_LABEL: ${{ "+fullLabelEnv+" }}\n") {
		t.Errorf("the workflow's CI_FULL_LABEL is not %q (ci-template v1.41)", fullLabelEnv)
	}
	if !strings.Contains(body, `if [ "$EVENT" = pull_request ] && [ "$CI_FULL_LABEL" != true ]; then`) {
		t.Errorf("the changed-files step does not turn the path scopes off on CI_FULL_LABEL (ci-template v1.41)")
	}
	if !strings.Contains(body, "FULL_TIER: ${{ env.CI_FULL_TIER }}") {
		t.Errorf("%s's FULL_TIER is not ${{ env.CI_FULL_TIER }}", gateJobName)
	}
	if !strings.Contains(body, "NIGHTLY: ${{ "+nightlyIf+" }}") {
		t.Errorf("%s's NIGHTLY is not the nightly condition %q", gateJobName, nightlyIf)
	}
	if !strings.Contains(body, "DRAFT: ${{ github.event.pull_request.draft == true }}") ||
		!strings.Contains(body, draftGateFail) {
		t.Errorf("%s does not fail a draft pull request (ci-template v1.26)", gateJobName)
	}
	// A docs-only PR skips make coverage and runs only the releasability test, when the workflow names one.
	if !regexp.MustCompile(`(?m)^  RELEASABILITY_TEST: "\./test/releasability/\.\.\."`).MatchString(body) {
		t.Errorf("the workflow's RELEASABILITY_TEST is not ./test/releasability/... (ci-template v1.26.1)")
	}
	// v1.84.0: a pull request whose diff misses CODE_PATTERN skips make
	// coverage too, so it runs the releasability test alone as well.
	if !strings.Contains(body, "env.RELEASABILITY_TEST != '' && "+releasabilityAlone) {
		t.Errorf("no step runs RELEASABILITY_TEST on a docs-only PR or one that misses CODE_PATTERN (ci-template v1.26.1, v1.84.0)")
	}
	// v1.84.0: CI Gate passes a code job skipped on code_paths on a pull
	// request only; on merge_group, push and schedule the skip fails.
	if !strings.Contains(body, "CODE_SEL: ${{ "+codePathsSkip+" }}") {
		t.Errorf("%s's CODE_SEL is not ${{ %s }} (ci-template v1.84.0)", gateJobName, codePathsSkip)
	}
	if !strings.Contains(body, "PULL: ${{ github.event_name == 'pull_request' }}") {
		t.Errorf("%s's PULL is not ${{ github.event_name == 'pull_request' }} (ci-template v1.55)", gateJobName)
	}
	if got := regexp.MustCompile(`(?m)^.*\$\{CODE_SEL\}.*$`).FindAllString(body, -1); len(got) != 1 || strings.TrimSpace(got[0]) != codeSelGateSkip {
		t.Errorf("%s must read CODE_SEL in one line, %q; it reads it in %q (ci-template v1.84.0)", gateJobName, codeSelGateSkip, got)
	}

	tiers := map[string]string{}
	for _, c := range regexp.MustCompile(`(?m)^\s+check\s+(\S+)\s+"[^"]*"\s*(\S*)\s*(?:#.*)?$`).FindAllStringSubmatch(body, -1) {
		tiers[c[1]] = c[2]
	}
	// ci:full selects the full tier on a pull request (v1.67), so only a job
	// CI Gate checks as `full` may read it in its if:.
	for _, j := range ciJobs(t, body) {
		job := regexp.MustCompile(`(?m)^  ` + regexp.QuoteMeta(j) + `:\n(?:(?:    |      |\n).*\n)*`).FindString(body)
		// LOCAL (CI wave 1): a `suites` job's if: is a full-tier half OR a
		// clusterproof half (the suites case below).
		if cond, _ := jobCondition(job); strings.Contains(cond, "ci:full") && tiers[j] != "full" && tiers[j] != "suites" {
			t.Errorf("job %q's `if:` reads the ci:full label but %s checks it as %q, not full (ci-template v1.67)", j, gateJobName, tiers[j])
		}
	}
	// lint-gates is path-scoped on a pull request.
	if tiers["lint-gates"] != "scoped" {
		t.Errorf("%s checks lint-gates as %q; want scoped (ci-template v1.30)", gateJobName, tiers["lint-gates"])
	}
	// LOCAL (#1302): the chaos harness is a required, path-scoped suite.
	// LOCAL (CI wave 1): it is a step of toolchain-suites, checked as
	// `suites`, with errfs and modules; none of the four old jobs
	// is left.
	if tiers["toolchain-suites"] != "suites" {
		t.Errorf("%s checks toolchain-suites as %q; want suites (CI wave 1)", gateJobName, tiers["toolchain-suites"])
	}
	if !regexp.MustCompile(`(?m)^    needs: \[[^\]]*\btoolchain-suites\b[^\]]*\](?:\s+#.*)?$`).MatchString(body) {
		t.Errorf("no job needs toolchain-suites; %s must (CI wave 1)", gateJobName)
	}
	for _, old := range []string{"clusterproof", "errfs", "zero-rtt", "modules"} {
		if _, ok := tiers[old]; ok {
			t.Errorf("%s still checks %s; CI wave 1 merged it into toolchain-suites", gateJobName, old)
		}
		if regexp.MustCompile(`(?m)^  ` + regexp.QuoteMeta(old) + `:\n`).MatchString(body) {
			t.Errorf("ci.yml still has a %s job; CI wave 1 merged it into toolchain-suites", old)
		}
	}
	if !strings.Contains(body, "make test-clusterproof") {
		t.Errorf("ci.yml does not run make test-clusterproof (#1302)")
	}

	for _, j := range ciJobs(t, body) {
		if j == gateJobName || outsideGate[j] {
			continue
		}
		job := regexp.MustCompile(`(?m)^  ` + regexp.QuoteMeta(j) + `:\n(?:(?:    |      |\n).*\n)*`).FindString(body)
		cond, hasIf := jobCondition(job)
		switch tiers[j] {
		case "full":
			if cond != fullTierIf && cond != draftFullTierIf && cond != guardedFullTierIf && cond != integrationFullTierIf && cond != integrationImageFullTierIf {
				t.Errorf("job %q is tagged full in %s but lacks `if: ${{ %s }}` (or its v1.26 draft-guarded form, with the verdict and docs-only terms)", j, gateJobName, fullTierIf)
			}
		case "nightly":
			if cond != "("+nightlyIf+")" && cond != nightlyIf {
				t.Errorf("job %q is tagged nightly in %s but lacks `if: ${{ %s }}`", j, gateJobName, nightlyIf)
			}
		case "code":
			// A code job skips on a docs-only PR, or on one whose diff
			// the path scopes leave out.
			if !strings.Contains(cond, "needs.preflight.outputs.docs_only != 'true'") {
				t.Errorf("job %q is tagged code in %s but its `if:` does not skip on docs_only", j, gateJobName)
			}
		case "scoped":
			// A scoped job skips when no file matches LINT_GATES_PATTERN.
			if !strings.Contains(cond, "needs.preflight.outputs.lint_gates != 'false'") {
				t.Errorf("job %q is tagged scoped in %s but its `if:` does not test lint_gates", j, gateJobName)
			}
		case "clusterproof":
			// LOCAL (#1302): a clusterproof job skips on a docs-only PR
			// and when no changed file matches CLUSTERPROOF_PATTERN.
			if !strings.Contains(cond, "needs.preflight.outputs.clusterproof == 'true'") ||
				!strings.Contains(cond, "needs.preflight.outputs.docs_only != 'true'") {
				t.Errorf("job %q is tagged clusterproof in %s but its `if:` does not test clusterproof and docs_only", j, gateJobName)
			}
		case "openraft":
			// LOCAL (#1506): the openraft-tls job skips on a pull request
			// when no changed file matches OPENRAFT_PATTERN.
			if !strings.Contains(cond, "needs.preflight.outputs.openraft == 'true'") {
				t.Errorf("job %q is tagged openraft in %s but its `if:` does not test openraft", j, gateJobName)
			}
		case "suites":
			// LOCAL (CI wave 1): the job runs on a full-tier half OR the
			// clusterproof half, and each suite step carries its own half.
			full, cp, ok := splitSuitesCondition(cond)
			if !ok {
				t.Errorf("job %q is tagged suites in %s but its `if:` is not `(<full tier>) || (<clusterproof>)`: %q", j, gateJobName, cond)
				break
			}
			if full != fullTierIf && full != draftFullTierIf && full != guardedFullTierIf && full != integrationFullTierIf {
				t.Errorf("job %q's full-tier half %q is not the full-tier condition", j, full)
			}
			if !strings.Contains(cp, "needs.preflight.outputs.clusterproof == 'true'") ||
				!strings.Contains(cp, "needs.preflight.outputs.docs_only != 'true'") || strings.Contains(cp, "ci:full") {
				t.Errorf("job %q's clusterproof half %q does not test clusterproof and docs_only, or reads ci:full", j, cp)
			}
			// LOCAL (#1465): the path half selects on clusterproof or
			// nextwire; the clusterproof step keeps the clusterproof term
			// alone, and the nextwire step runs on the full tier or the
			// nextwire term.
			if !strings.Contains(cp, pathSuitesSelection) {
				t.Errorf("job %q's path half %q does not select on %s (#1465)", j, cp, pathSuitesSelection)
			}
			cpStep := strings.Replace(cp, pathSuitesSelection, "needs.preflight.outputs.clusterproof == 'true'", 1)
			nwStep := "(" + full + ") || (" + strings.Replace(cp, pathSuitesSelection, "needs.preflight.outputs.nextwire == 'true'", 1) + ")"
			for id, half := range map[string]string{"errfs": full, "modules": full, "clusterproof": cpStep, "nextwire": nwStep} {
				want := "        id: " + id + "\n        if: ${{ !cancelled() && env.TOOLCHAIN_IMAGE != '' && " + half + " }}\n"
				if !strings.Contains(job, want) {
					t.Errorf("job %q has no %s step under its old job's condition; want:\n%s", j, id, want)
				}
			}
		case "once":
			if cond != toolchainIf {
				t.Errorf("job %q is tagged once in %s but lacks `if: ${{ %s }}`", j, gateJobName, toolchainIf)
			}
		case "pull":
			// The Row job runs only on a non-draft pull request with a
			// file outside the docs-only class.
			if cond != pullIf {
				t.Errorf("job %q is tagged pull in %s but lacks `if: ${{ %s }}`", j, gateJobName, pullIf)
			}
		case "pr":
			// The v1.26 draft guard, with the schedule guard's verdict, is the
			// one `if:` a PR-tier job may carry; v1.67 adds the held skip.
			if hasIf && cond != "" && cond != notDraft && cond != notDraft+" && "+notHeld {
				t.Errorf("job %q is PR tier but carries a job-level `if:`; a PR-tier job "+
					"must run on every event, and %s fails it when skipped", j, gateJobName)
			}
		case "diff":
			// v1.80: gitleaks scans the diff of a non-draft pull_request or
			// merge_group run only; CI Gate passes its skip on any other event.
			if cond != diffIf {
				t.Errorf("job %q is tagged diff in %s but lacks `if: ${{ %s }}`", j, gateJobName, diffIf)
			}
		default:
			t.Errorf("job %q's check line in %s has tier %q; want `pr`, `code`, `scoped`, `full`, `suites`, `pull`, `diff`, `once` or `nightly`",
				j, gateJobName, tiers[j])
		}
	}
}

// pathSuitesSelection is the toolchain-suites path half's selection term:
// the cluster proof's paths or the mixed-version test's (LOCAL #1465).
const pathSuitesSelection = "(needs.preflight.outputs.clusterproof == 'true' || needs.preflight.outputs.nextwire == 'true')"

// splitSuitesCondition splits a `suites` job's `(<full>) || (<clusterproof>)`
// condition (LOCAL, CI wave 1) into its two halves.
func splitSuitesCondition(cond string) (full, cp string, ok bool) {
	const sep = ") || ("
	if !strings.HasPrefix(cond, "(") || !strings.HasSuffix(cond, ")") || strings.Count(cond, sep) != 1 {
		return "", "", false
	}
	full, cp, _ = strings.Cut(cond[1:len(cond)-1], sep)
	return full, cp, true
}

// missing returns the elements of want that are absent from got.
func missing(want, got []string) []string {
	have := make(map[string]bool, len(got))
	for _, g := range got {
		have[g] = true
	}
	var out []string
	for _, w := range want {
		if !have[w] {
			out = append(out, w)
		}
	}
	return out
}
