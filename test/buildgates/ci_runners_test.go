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
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The hosted-first runner rule (ci-template v1.46, code-review-template
// v5.12.4): every workflow job runs on hostedRunner, the standard
// GitHub-hosted runner. A job leaves it only with a waiver on its runs-on
// line that names the category of its reason:
//
//	runs-on: <label>  # self-hosted: hardware: <reason>
//	runs-on: <label>  # self-hosted: oversize: <reason>
//
// hardware is a device, GPU or dedicated host the job needs; oversize is
// more than a standard runner's 4 vCPU, 16 GB, about 45 GB of disk or 6
// hours. `credential:` is accepted only for code-review.yml's Codex review
// job, whose reviewer token is mounted on one runner. ci.yml and release.yml
// carry no waiver at all: every job in them runs on hostedRunner, a job that
// names the `release` label included, except that the ci.yml jobs in
// ciRunnerSelection run on the template's expressions (the runner selection
// of ci-template v1.54, the light runner of v1.90.0), exactly, whose hosted
// default is hostedRunner.
const (
	hostedRunner     = "ubuntu-latest"
	selfHostedWaiver = "# self-hosted: "
)

// waiverCategories are the categories any waived job may name.
var waiverCategories = []string{"hardware", "oversize"}

// credentialJob is the one workflow job a `credential:` waiver may carry.
var credentialJob = struct{ file, job string }{"code-review.yml", "review"}

// hostedOnlyWorkflows are the workflows in which no job is waived.
var hostedOnlyWorkflows = []string{"ci.yml", "release.yml", "release-gates.yml", "release-on-push.yml"}

// The ci-template v1.54 runs-on expressions. preflightRunsOn is the
// withdrawn v1.66 preflight expression (CI_RUNNER_POOL=balanced placing a
// push to main, a same-repository pull request and a merge-queue build on
// CI_PREFLIGHT_RUNS_ON or bigdisk); ci-template v1.76 withdrew it, so the
// expression is kept only as a regression a mutation puts back.
// The image jobs and CI Gate read the runs-on JSON that preflight's runner
// selection step writes, hostedRunner unless it picks the self-hosted pool.
// The preflight step `Runner labels` checks what each can pick.
// lightRunsOn is the start of preflight's expression (ci-template v1.95.0):
// under CI_RUNNER_POOL=balanced the first attempt of a pull request from this
// repository takes the self-hosted pool CI_LIGHT_RUNNER names, one of three
// literals. Unset, on a re-run, a push, a fork's pull request or in a
// merge_group run, the job keeps the expression that follows it.
const (
	lightRunsOn     = `github.server_url == 'https://github.com' && vars.CI_RUNNER_POOL == 'balanced' && github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository && github.run_attempt == 1 && contains(fromJSON('["light","bigdisk","bigdisk-docker"]'), vars.CI_LIGHT_RUNNER) && fromJSON(format('["self-hosted","linux","x64","{0}","pr-tier"]', vars.CI_LIGHT_RUNNER)) || `
	preflightRunsOn = `${{ vars.CI_RUNNER_POOL == 'balanced' && (github.server_url == 'https://github.com' && github.event_name == 'push' && github.ref == 'refs/heads/main' && vars.CI_MAIN_RUNNER_LABEL && vars.CI_MAIN_RUNNER_LABEL_DOCKER && 'ubuntu-latest' || github.server_url == 'https://github.com' && ((github.event_name == 'push' && github.ref == 'refs/heads/main') || (github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository) || github.event_name == 'merge_group') && fromJSON(vars.CI_PREFLIGHT_RUNS_ON || '["self-hosted","linux","x64","bigdisk"]') || 'ubuntu-latest') || 'ubuntu-latest' }}`
	dockerRunsOn    = `${{ github.server_url == 'https://github.com' && fromJSON(needs.preflight.outputs.runner_docker) || 'bigdisk' }}`
	gateRunsOn      = `${{ github.server_url == 'https://github.com' && fromJSON(needs.preflight.outputs.runner || '"ubuntu-latest"') || 'ci-gate' }}`
	// The withdrawn v1.89.0 expression: a merge queue runner in a merge_group
	// run, with no hosted overflow. Kept only as a regression a mutation puts
	// back (ci-template v1.89.1).
	queueUnitRunsOn = `${{ github.event_name == 'merge_group' && vars.CI_QUEUE_RUNNER_LABEL == 'merge-queue' && fromJSON('["self-hosted","linux","x64","bigdisk","merge-queue"]') || 'ubuntu-latest' }}`
	// LOCAL: the preflight runner selection in a merge_group run only.
	queueSelectionRunsOn = `${{ github.event_name == 'merge_group' && fromJSON(needs.preflight.outputs.runner || '"ubuntu-latest"') || 'ubuntu-latest' }}`
)

// ciRunnerSelection maps each ci.yml job the template gives a runner
// selection to its runs-on expression; every other ci.yml job runs on
// hostedRunner.
var ciRunnerSelection = map[string]string{
	"lint":               dockerRunsOn,
	"image":              dockerRunsOn,
	"unit":               dockerRunsOn,
	"coverage":           dockerRunsOn,
	"lint-gates":         dockerRunsOn,
	"integration-image":  dockerRunsOn, // ci-template v1.85.0: wherever image runs
	"integration":        dockerRunsOn,
	"soak":               dockerRunsOn,
	"netfault":           dockerRunsOn,
	"toolchain-suites":   dockerRunsOn, // LOCAL (CI wave 1): errfs, modules, clusterproof (#1302)
	"cross-arch":         dockerRunsOn,
	"contrib-dragonboat": dockerRunsOn,
	"fips":               dockerRunsOn,
	// Preflight alone may take the light runner (ci-template v1.95.0).
	"preflight": "${{ " + lightRunsOn + "'ubuntu-latest' }}",
	"row":       gateRunsOn,
	"ci-gate":   gateRunsOn,
	// ci-template v1.78: ubuntu-latest on github.com (python3 on the runner);
	// `batch` only off github.com.
	"template-harness": "${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'batch' }}",
	// ci-template v1.80: gitleaks scans the pull request diff on the runner
	// template-harness takes; `batch` only off github.com.
	"gitleaks":   "${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'batch' }}",
	"signatures": queueSelectionRunsOn,
}

// workflowJob is one job of a workflow and its runs-on node.
type workflowJob struct {
	name   string
	runsOn *yaml.Node
	uses   bool // a reusable-workflow call, which has no runs-on
}

// runnerJobs parses a workflow and returns its jobs in order, or a problem.
func runnerJobs(file string, body []byte) ([]workflowJob, string) {
	var doc yaml.Node
	if err := yaml.Unmarshal(body, &doc); err != nil || len(doc.Content) == 0 {
		return nil, file + " does not parse: " + errString(err)
	}
	jobs := mapValue(doc.Content[0], "jobs")
	if jobs == nil || len(jobs.Content) == 0 {
		return nil, file + " has no jobs"
	}
	var out []workflowJob
	for i := 0; i+1 < len(jobs.Content); i += 2 {
		def := jobs.Content[i+1]
		out = append(out, workflowJob{
			name:   jobs.Content[i].Value,
			runsOn: mapValue(def, "runs-on"),
			uses:   mapValue(def, "uses") != nil,
		})
	}
	return out, ""
}

// hasWaiver reports whether a runs-on line comment carries a waiver marker.
func hasWaiver(comment string) bool {
	return strings.Contains(comment+" ", strings.TrimSpace(selfHostedWaiver)+" ")
}

// waiverProblem checks the waiver in a runs-on line comment and returns ""
// when it names a category allowed for this job and a non-empty reason.
func waiverProblem(comment string, credentialOK bool) string {
	marker := strings.TrimSpace(selfHostedWaiver)
	i := strings.Index(comment+" ", marker+" ")
	if i < 0 {
		return "carries no `" + selfHostedWaiver + "hardware: <reason>` or `" + selfHostedWaiver + "oversize: <reason>` waiver"
	}
	rest := strings.TrimSpace(comment[i+len(marker):])
	category, reason, ok := strings.Cut(rest, ":")
	category = strings.TrimSpace(category)
	switch {
	case ok && category == "credential" && !credentialOK:
		return "has a credential: waiver, which only code-review.yml's Codex review job may carry"
	case !ok || (!slices.Contains(waiverCategories, category) && category != "credential"):
		return "has a waiver that names no category: want `" + selfHostedWaiver + "hardware: <reason>` or `" + selfHostedWaiver + "oversize: <reason>`, got " + strconv.Quote(comment)
	case strings.TrimSpace(reason) == "":
		return "has a " + category + ": waiver with an empty reason"
	}
	return ""
}

// runnerProblems lists every job of the workflow file (its base name) whose
// runs-on breaks the hosted-first rule, given the workflow's text.
func runnerProblems(file string, body []byte) []string {
	jobs, problem := runnerJobs(file, body)
	if problem != "" {
		return []string{problem}
	}
	hostedOnly := slices.Contains(hostedOnlyWorkflows, file)
	var problems []string
	for _, j := range jobs {
		where := file + " job " + j.name
		credentialOK := file == credentialJob.file && j.name == credentialJob.job
		switch {
		case j.runsOn == nil:
			if !j.uses {
				problems = append(problems, where+" has no runs-on")
			}
			continue
		case hostedOnly && hasWaiver(j.runsOn.LineComment):
			problems = append(problems, where+" carries a self-hosted waiver; every "+file+" job runs on "+hostedRunner)
			continue
		case j.runsOn.Kind != yaml.ScalarNode:
			problems = append(problems, where+" runs on a label list; a job runs on "+hostedRunner+" or one self-hosted label with a waiver")
			if p := waiverProblem(j.runsOn.LineComment, credentialOK); p != "" {
				problems = append(problems, where+" "+p)
			}
		case file == "ci.yml" && j.runsOn.Kind == yaml.ScalarNode && ciRunnerSelection[j.name] != "" &&
			j.runsOn.Value == ciRunnerSelection[j.name]:
			continue
		case strings.Contains(j.runsOn.Value, "${{"):
			problems = append(problems, where+" runs on an expression, which can pick a self-hosted label: "+strconv.Quote(j.runsOn.Value))
		case j.runsOn.Value == hostedRunner:
			if hasWaiver(j.runsOn.LineComment) {
				problems = append(problems, where+" runs on "+hostedRunner+" but carries a self-hosted waiver")
			}
		case hostedOnly:
			problems = append(problems, where+" runs on "+strconv.Quote(j.runsOn.Value)+"; every "+file+" job runs on "+hostedRunner)
		default:
			if p := waiverProblem(j.runsOn.LineComment, credentialOK); p != "" {
				problems = append(problems, where+" runs on "+strconv.Quote(j.runsOn.Value)+" and "+p)
			}
		}
	}
	return problems
}

// mapValue returns the value of key in the mapping n, or nil.
func mapValue(n *yaml.Node, key string) *yaml.Node {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i+1]
		}
	}
	return nil
}

func errString(err error) string {
	if err == nil {
		return "empty document"
	}
	return err.Error()
}

func readWorkflow(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(workflowsDir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return b
}

// TestCIRunsHostedFirst holds the hosted-first rule on every workflow file.
func TestCIRunsHostedFirst(t *testing.T) {
	entries, err := os.ReadDir(workflowsDir)
	if err != nil {
		t.Fatalf("read %s: %v", workflowsDir, err)
	}
	seen := 0
	for _, e := range entries {
		if e.IsDir() || !isWorkflowFile(e.Name()) {
			continue
		}
		seen++
		for _, p := range runnerProblems(e.Name(), readWorkflow(t, e.Name())) {
			t.Error(p)
		}
	}
	if seen < 3 {
		t.Fatalf("found %d workflow files in %s; discovery has broken", seen, workflowsDir)
	}
}

// TestRunnerProblems shows that runnerProblems reports each regression of
// the runner rule, and accepts a categorised waiver where one is allowed.
func TestRunnerProblems(t *testing.T) {
	const expr = `${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'bigdisk' }}`
	cr := func(job, runsOn string) func(string) (string, string) {
		return func(b string) (string, string) { return "code-review.yml", replaceJobRunner(t, b, job, runsOn) }
	}
	ci := func(job, runsOn string) func(string) (string, string) {
		return func(b string) (string, string) { return "ci.yml", replaceJobRunner(t, b, job, runsOn) }
	}
	for _, c := range []struct {
		name   string
		mutate func(string) (string, string)
		want   string // "" when the mutation is allowed
	}{
		{"a job sent to a self-hosted label", cr("scope", "bigdisk"), "job scope runs on \"bigdisk\" and carries no"},
		{"a job sent to a label list", cr("scope", "[self-hosted, linux, x64, bigdisk]"), "job scope runs on a label list"},
		{"the server-conditional expression put back", cr("gate", expr), "job gate runs on an expression"},
		{"an expression with a waiver", cr("gate", expr+"  "+selfHostedWaiver+"oversize: big"), "job gate runs on an expression"},
		{"a bare waiver", cr("scope", "bigdisk  # self-hosted:"), "names no category"},
		{"a waiver with no category", cr("scope", "bigdisk  "+selfHostedWaiver+"needs a big disk"), "names no category"},
		{"an unknown category", cr("scope", "bigdisk  "+selfHostedWaiver+"speed: faster"), "names no category"},
		{"a credential waiver off the Codex job", cr("review-opencode", "qwen  "+selfHostedWaiver+"credential: a token"), "credential: waiver, which only"},
		{"a hardware waiver with an empty reason", cr("scope", "bigdisk  "+selfHostedWaiver+"hardware: "), "hardware: waiver with an empty reason"},
		{"an oversize waiver with an empty reason", cr("scope", "bigdisk  "+selfHostedWaiver+"oversize:"), "oversize: waiver with an empty reason"},
		{"a credential waiver with an empty reason", cr("review", "codex  "+selfHostedWaiver+"credential:"), "credential: waiver with an empty reason"},
		{"a waiver on a hosted line", cr("scope", hostedRunner+"  "+selfHostedWaiver+"hardware: none"), "runs on ubuntu-latest but carries a self-hosted waiver"},
		{"a ci.yml job sent to a self-hosted label", ci("coverage", "bigdisk"), "ci.yml job coverage runs on \"bigdisk\"; every ci.yml job"},
		{"a waived ci.yml job", ci("coverage", "bigdisk  "+selfHostedWaiver+"oversize: measured 40 GB of disk"), "ci.yml job coverage carries a self-hosted waiver"},
		{"a ci.yml expression", ci("coverage", expr), "ci.yml job coverage runs on an expression"},
		{"the runner selection on a job the template gives none", ci("signatures", dockerRunsOn), "ci.yml job signatures runs on an expression"},
		{"signatures on the selection on every event", ci("signatures", gateRunsOn), "ci.yml job signatures runs on an expression"},
		{"the queue runner on a job the template gives none", ci("openraft-tls", queueUnitRunsOn), "ci.yml job openraft-tls runs on an expression"},
		{"preflight back on the queue runner", ci("preflight", queueUnitRunsOn), "ci.yml job preflight runs on an expression"},
		{"gitleaks back on the queue runner", ci("gitleaks", queueUnitRunsOn), "ci.yml job gitleaks runs on an expression"},
		{"queue-sweep back on the queue runner", ci("queue-sweep", queueUnitRunsOn), "ci.yml job queue-sweep runs on an expression"},
		{"the light runner on a job the template gives none", ci("signatures", ciRunnerSelection["preflight"]), "ci.yml job signatures runs on an expression"},
		{"the light runner before a job's selection", ci("lint", "${{ "+lightRunsOn+strings.TrimPrefix(dockerRunsOn, "${{ ")), "ci.yml job lint runs on an expression"},
		{"the light runner without its fork check", ci("preflight", strings.Replace(ciRunnerSelection["preflight"], " && github.event.pull_request.head.repo.full_name == github.repository", "", 1)), "ci.yml job preflight runs on an expression"},
		{"the light runner in a merge_group run", ci("preflight", strings.Replace(ciRunnerSelection["preflight"], "github.event_name == 'pull_request' && ", "(github.event_name == 'merge_group' || github.event_name == 'pull_request') && ", 1)), "ci.yml job preflight runs on an expression"},
		{"the light runner on a re-run", ci("preflight", strings.Replace(ciRunnerSelection["preflight"], " && github.run_attempt == 1", "", 1)), "ci.yml job preflight runs on an expression"},
		{"the light runner back on the CI gate", ci("ci-gate", "${{ "+lightRunsOn+strings.TrimPrefix(gateRunsOn, "${{ ")), "ci.yml job ci-gate runs on an expression"},
		{"the light runner with a fourth label", ci("preflight", strings.Replace(ciRunnerSelection["preflight"], `"bigdisk-docker"]`, `"bigdisk-docker","release"]`, 1)), "ci.yml job preflight runs on an expression"},
		{"another job's selection", ci("lint", gateRunsOn), "ci.yml job lint runs on an expression"},
		{"preflight's expression on another job", ci("ci-gate", preflightRunsOn), "ci.yml job ci-gate runs on an expression"},
		{"a selection with another overflow label", ci("image", strings.Replace(dockerRunsOn, "'bigdisk'", "'release'", 1)), "ci.yml job image runs on an expression"},
		{"preflight's withdrawn v1.66 balanced expression put back", ci("preflight", preflightRunsOn), "ci.yml job preflight runs on an expression"},
		{"preflight's fork clause dropped", ci("preflight", strings.Replace(preflightRunsOn, "((github.event_name == 'push' && github.ref == 'refs/heads/main') || (github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository) || github.event_name == 'merge_group') && ", "", 1)), "ci.yml job preflight runs on an expression"},
		{"a waived selection", ci("lint", dockerRunsOn+"  "+selfHostedWaiver+"oversize: measured 40 GB of disk"), "ci.yml job lint carries a self-hosted waiver"},
		{"a selection job put back on the hosted runner is allowed", ci("lint", hostedRunner), ""},
		{"a hardware waiver is allowed", cr("scope", "bigdisk  "+selfHostedWaiver+"hardware: needs the attached device"), ""},
		{"an oversize waiver is allowed", cr("scope", "bigdisk  "+selfHostedWaiver+"oversize: measured 40 GB of disk"), ""},
		{"a waiver after another comment is allowed", cr("review-opencode", "qwen  # CUSTOMIZE: the label "+selfHostedWaiver+"hardware: the model host"), ""},
		{"the Codex job's credential waiver is allowed", cr("review", "codex  "+selfHostedWaiver+"credential: the token is here"), ""},
		{"the Gitea release arm put back", ci("publish-images", `${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'release' }}`), "ci.yml job publish-images runs on an expression"},
	} {
		t.Run(c.name, func(t *testing.T) {
			file, _ := c.mutate("")
			body := string(readWorkflow(t, file))
			if p := runnerProblems(file, []byte(body)); len(p) != 0 {
				t.Fatalf("%s itself has problems: %v", file, p)
			}
			_, mutated := c.mutate(body)
			if mutated == body {
				t.Fatal("the mutation changed nothing")
			}
			p := runnerProblems(file, []byte(mutated))
			if c.want == "" {
				if len(p) != 0 {
					t.Fatalf("want no problem, got %v", p)
				}
				return
			}
			if !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, c.want) }) {
				t.Fatalf("want a problem containing %q, got %v", c.want, p)
			}
		})
	}
}

// TestRunnerProblems_Unparsable shows a broken or empty workflow is reported.
func TestRunnerProblems_Unparsable(t *testing.T) {
	for in, want := range map[string]string{
		"jobs: [":                      "does not parse",
		"on: push\n":                   "has no jobs",
		"jobs:\n  a:\n    steps: []\n": "job a has no runs-on",
	} {
		if p := runnerProblems("x.yml", []byte(in)); len(p) != 1 || !strings.Contains(p[0], want) {
			t.Errorf("runnerProblems(%q) = %v; want one problem containing %q", in, p, want)
		}
	}
	if p := runnerProblems("x.yml", []byte("jobs:\n  a:\n    uses: ./.github/workflows/b.yml\n")); len(p) != 0 {
		t.Errorf("a reusable-workflow call has no runs-on and needs none; got %v", p)
	}
}

// replaceJobRunner replaces the runs-on line of job in the workflow text;
// with an empty body it returns it unchanged, so a case can name its file.
func replaceJobRunner(t *testing.T, body, job, runsOn string) string {
	t.Helper()
	if body == "" {
		return ""
	}
	start := strings.Index(body, "\n  "+job+":\n")
	if start < 0 {
		t.Fatalf("the workflow has no job %s", job)
	}
	i := strings.Index(body[start:], "    runs-on: ")
	if i < 0 {
		t.Fatalf("job %s has no runs-on line", job)
	}
	i += start
	end := strings.Index(body[i:], "\n") + i
	return body[:i] + "    runs-on: " + runsOn + body[end:]
}
