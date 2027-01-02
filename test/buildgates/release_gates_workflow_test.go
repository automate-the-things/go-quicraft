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
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// releaseGateNames are the jobs of release-gates.yml: every check a commit
// passes before it is released. A gate leaves this list only with the
// requirement it proves.
var releaseGateNames = []string{
	"validate", "lint", "security", "trivy", "integration", "netfault", "errfs",
	"nextwire", "upgrade", "fips", "fuzz", "process-crash", "modules",
	"contrib-dragonboat", "build-test",
}

// releaseGateStepIfs are the conditions a gate's step may carry, by "job/step".
// Under any other condition a gate could pass without running its check.
var releaseGateStepIfs = map[string]string{
	"lint/Verify baked analysis tools":                "github.server_url != 'https://github.com'",
	"lint/Provision analysis tools (GitHub-hosted)":   "github.server_url == 'https://github.com'",
	"trivy/Trivy scan (SARIF for code scanning)":      "github.server_url == 'https://github.com'",
	"trivy/Upload Trivy SARIF":                        "always() && github.server_url == 'https://github.com'",
	"trivy/Trivy gate (fail on CRITICAL/HIGH)":        "github.server_url == 'https://github.com'",
	"trivy/Install Trivy (Gitea)":                     "github.server_url != 'https://github.com'",
	"trivy/Trivy gate (Gitea)":                        "github.server_url != 'https://github.com'",
	"process-crash/Remove the module credential file": "always()",
}

// callWorkflow is what the release order tests read of a workflow.
type callWorkflow struct {
	On   map[string]yaml.Node `yaml:"on"`
	Env  map[string]string    `yaml:"env"`
	Jobs map[string]callJob   `yaml:"jobs"`
}

type callJob struct {
	If              string            `yaml:"if"`
	Needs           yaml.Node         `yaml:"needs"`
	Uses            string            `yaml:"uses"`
	With            map[string]string `yaml:"with"`
	Permissions     map[string]string `yaml:"permissions"`
	Environment     string            `yaml:"environment"`
	Outputs         map[string]string `yaml:"outputs"`
	ContinueOnError any               `yaml:"continue-on-error"`
	Steps           []callStep        `yaml:"steps"`
}

type callStep struct {
	Name            string            `yaml:"name"`
	If              string            `yaml:"if"`
	Uses            string            `yaml:"uses"`
	Run             string            `yaml:"run"`
	With            map[string]string `yaml:"with"`
	Env             map[string]string `yaml:"env"`
	ContinueOnError any               `yaml:"continue-on-error"`
}

func parseCallWorkflow(t *testing.T, doc string) callWorkflow {
	t.Helper()
	var wf callWorkflow
	if err := yaml.Unmarshal([]byte(doc), &wf); err != nil {
		t.Fatalf("parse workflow: %v", err)
	}
	return wf
}

// callerCommit matches an expression that reads the commit or the ref of the
// run's event. For a run started by another workflow they name the newest
// commit of the default branch.
var callerCommit = regexp.MustCompile(`github\.(sha\b|ref\b|ref_name\b|head_ref\b|event\.)`)

// callerCommitEnv matches the runner's variables for the same values, as a
// script reads them.
var callerCommitEnv = regexp.MustCompile(`GITHUB_(SHA|REF|HEAD_REF)`)

// releaseGatesProblems lists every way doc falls short of release-gates.yml's
// contract: each gate is there, always runs, cannot be ignored, and checks the
// commit the caller names.
func releaseGatesProblems(t *testing.T, doc string) []string {
	t.Helper()
	wf := parseCallWorkflow(t, doc)
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	if got := slices.Sorted(maps.Keys(wf.On)); !slices.Equal(got, []string{"workflow_call"}) {
		add("release-gates.yml runs on %v, want only workflow_call: the caller names the commit", got)
	}
	for _, name := range releaseGateNames {
		if _, ok := wf.Jobs[name]; !ok {
			add("release-gates.yml has no %s gate", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
		job := wf.Jobs[name]
		if !slices.Contains(releaseGateNames, name) {
			add("job %s is not in releaseGateNames: add it, so that it cannot go missing", name)
		}
		if job.If != "" {
			add("gate %s has if: %q; a skipped gate counts as passed for the caller", name, job.If)
		}
		if job.ContinueOnError != nil {
			add("gate %s has continue-on-error; its failure would count as passed", name)
		}
		needs := jobNeeds(t, job.Needs)
		if name != "validate" && !slices.Contains(needs, "validate") {
			add("gate %s needs %v, not validate", name, needs)
		}
		checkouts := 0
		for _, step := range job.Steps {
			if step.ContinueOnError != nil {
				add("gate %s: step %q has continue-on-error", name, step.Name)
			}
			if step.If != releaseGateStepIfs[name+"/"+step.Name] {
				add("gate %s: step %q has if: %q; a skipped step counts as passed", name, step.Name, step.If)
			}
			if callerCommit.MatchString(step.Run) || callerCommitEnv.MatchString(step.Run) {
				add("gate %s: step %q reads the commit or ref of the event, not inputs.sha", name, step.Name)
			}
			for key, value := range step.Env {
				if callerCommit.MatchString(value) {
					add("gate %s: step %q reads %s from %s, not from the inputs", name, step.Name, key, value)
				}
			}
			if strings.HasPrefix(step.Uses, "actions/checkout@") {
				checkouts++
				if ref := step.With["ref"]; ref != "${{ inputs.sha }}" {
					add("gate %s checks out ref %q, want ${{ inputs.sha }}", name, ref)
				}
			}
		}
		if checkouts == 0 {
			add("gate %s checks out nothing", name)
		}
	}
	needs := jobNeeds(t, wf.Jobs["build-test"].Needs)
	for _, name := range releaseGateNames {
		if name != "build-test" && !slices.Contains(needs, name) {
			add("build-test does not need %s", name)
		}
	}
	return problems
}

// mustEdit replaces one text in doc and fails when it is not there, so a
// mutation case cannot pass on an unchanged workflow.
func mustEdit(t *testing.T, doc, from, to string) string {
	t.Helper()
	if !strings.Contains(doc, from) {
		t.Fatalf("the workflow has no %q to change", from)
	}
	return strings.Replace(doc, from, to, 1)
}

// cutJob removes one job from a workflow.
func cutJob(t *testing.T, doc, name string) string {
	t.Helper()
	at := regexp.MustCompile(`(?m)^  ` + regexp.QuoteMeta(name) + `:\n(?:(?:    .*|)\n)*`).FindStringIndex(doc)
	if at == nil {
		t.Fatalf("the workflow has no job %s to remove", name)
	}
	return doc[:at[0]] + doc[at[1]:]
}

func requireProblem(t *testing.T, problems []string, want string) {
	t.Helper()
	if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, want) }) {
		t.Fatalf("no problem with %q; got %q", want, problems)
	}
}

// conditionStep gives the named step of a job an `if`, in place of the one it
// has.
func conditionStep(t *testing.T, doc, job, step, condition string) string {
	t.Helper()
	at := strings.Index(doc, "\n  "+job+":\n")
	if at < 0 {
		t.Fatalf("the workflow has no job %s", job)
	}
	header := regexp.MustCompile(`(?m)^      - name: ` + regexp.QuoteMeta(step) + `\n(?:        if: .*\n)?`).FindStringIndex(doc[at:])
	if header == nil {
		t.Fatalf("job %s has no step %q", job, step)
	}
	return doc[:at+header[0]] + "      - name: " + step + "\n        if: " + condition + "\n" + doc[at+header[1]:]
}

// TestReleaseGatesWorkflow: release-gates.yml holds every gate, none of them
// can be skipped or ignored, and each checks the commit the caller names
// (#1961).
func TestReleaseGatesWorkflow(t *testing.T) {
	doc := string(readWorkflow(t, "release-gates.yml"))
	for _, p := range releaseGatesProblems(t, doc) {
		t.Error(p)
	}
	const step = `step "Validate version and commit" `
	for _, read := range []string{"${{ github.ref }}", "${{ github.head_ref }}"} {
		t.Run("env reads "+read, func(t *testing.T) {
			changed := mustEdit(t, doc, "          VERSION: ${{ inputs.version }}\n", "          VERSION: "+read+"\n")
			requireProblem(t, releaseGatesProblems(t, changed), step+"reads VERSION from "+read+", not from the inputs")
		})
	}
	for _, read := range []string{"${{ github.sha }}", "${{ github.ref }}", "${{ github.head_ref }}", "$GITHUB_SHA", "$GITHUB_HEAD_REF"} {
		t.Run("run text reads "+read, func(t *testing.T) {
			const first = `          if ! [[ "$APPROVED" =~`
			changed := mustEdit(t, doc, first, "          APPROVED=\""+read+"\"\n"+first)
			requireProblem(t, releaseGatesProblems(t, changed), step+"reads the commit or ref of the event")
		})
	}
	for _, name := range releaseGateNames {
		t.Run("without "+name, func(t *testing.T) {
			requireProblem(t, releaseGatesProblems(t, cutJob(t, doc, name)), "has no "+name+" gate")
		})
		t.Run("skippable "+name, func(t *testing.T) {
			changed := mustEdit(t, doc, "\n  "+name+":\n", "\n  "+name+":\n    if: ${{ !endsWith(inputs.version, '-alpha') }}\n")
			requireProblem(t, releaseGatesProblems(t, changed), "gate "+name+" has if:")
		})
		t.Run("ignored "+name, func(t *testing.T) {
			changed := mustEdit(t, doc, "\n  "+name+":\n", "\n  "+name+":\n    continue-on-error: true\n")
			requireProblem(t, releaseGatesProblems(t, changed), "gate "+name+" has continue-on-error")
		})
		// Every named step, so the one that runs the gate's check is among them.
		for _, step := range parseCallWorkflow(t, doc).Jobs[name].Steps {
			if step.Name == "" {
				continue
			}
			t.Run("conditional step in "+name+"/"+step.Name, func(t *testing.T) {
				changed := conditionStep(t, doc, name, step.Name, "${{ !endsWith(inputs.version, '-alpha') }}")
				requireProblem(t, releaseGatesProblems(t, changed), fmt.Sprintf("gate %s: step %q has if:", name, step.Name))
			})
		}
		t.Run("other commit in "+name, func(t *testing.T) {
			at := strings.Index(doc, "\n  "+name+":\n")
			if at < 0 {
				t.Fatalf("no job %s", name)
			}
			for from, to := range map[string]string{
				"ref: ${{ inputs.sha }}":             "ref: ${{ github.sha }}",
				"          ref: ${{ inputs.sha }}\n": "",
			} {
				changed := doc[:at] + mustEdit(t, doc[at:], from, to)
				requireProblem(t, releaseGatesProblems(t, changed), "gate "+name+" checks out ref")
			}
		})
	}
}

// releaseGatesCallProblems lists every way a caller falls short: one job calls
// release-gates.yml with the approved commit and version, and grants every
// permission a gate asks for, because a called job gets no more than that.
func releaseGatesCallProblems(t *testing.T, doc, sha, version string) []string {
	t.Helper()
	var problems []string
	granted := map[string]string{}
	calls := 0
	for name, job := range parseCallWorkflow(t, doc).Jobs {
		if job.Uses != "./.github/workflows/release-gates.yml" {
			continue
		}
		calls++
		granted = job.Permissions
		if name != "gates" {
			problems = append(problems, fmt.Sprintf("job %s calls the gates, want the job gates", name))
		}
		want := map[string]string{"sha": sha, "version": version}
		if !maps.Equal(job.With, want) {
			problems = append(problems, fmt.Sprintf("the gates are called with %v, want %v", job.With, want))
		}
	}
	if calls != 1 {
		problems = append(problems, fmt.Sprintf("%d jobs call release-gates.yml, want 1", calls))
	}
	asked := map[string]string{"contents": "read"}
	for _, job := range parseCallWorkflow(t, string(readWorkflow(t, "release-gates.yml"))).Jobs {
		for scope, access := range job.Permissions {
			if asked[scope] != "write" {
				asked[scope] = access
			}
		}
	}
	if !maps.Equal(granted, asked) {
		problems = append(problems, fmt.Sprintf("the gates job grants %v, want what the gates ask for: %v", granted, asked))
	}
	return problems
}

// TestReleaseGatesCallers: release.yml and release-on-push.yml, and no other
// workflow, run the one list of gates, on the commit their first job approved.
func TestReleaseGatesCallers(t *testing.T) {
	callers := map[string][2]string{
		"release.yml":         {"${{ needs.validate.outputs.approved_sha }}", "${{ needs.validate.outputs.version }}"},
		"release-on-push.yml": {"${{ needs.plan.outputs.sha }}", "${{ needs.plan.outputs.version }}"},
	}
	entries, err := os.ReadDir(workflowsDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if _, ok := callers[entry.Name()]; ok || entry.IsDir() {
			continue
		}
		if strings.Contains(string(readWorkflow(t, entry.Name())), "uses: ./.github/workflows/release-gates.yml") {
			t.Errorf("%s calls release-gates.yml and is not checked here", entry.Name())
		}
	}
	for name, args := range callers {
		t.Run(name, func(t *testing.T) {
			doc := string(readWorkflow(t, name))
			for _, p := range releaseGatesCallProblems(t, doc, args[0], args[1]) {
				t.Error(p)
			}
			for change, tc := range map[string][3]string{
				"other commit":       {"sha: " + args[0], "sha: ${{ github.sha }}", "the gates are called with"},
				"missing permission": {"actions: read", "checks: read", "the gates job grants"},
				"no call":            {"uses: ./.github/workflows/release-gates.yml", "uses: ./.github/workflows/ci.yml", "0 jobs call"},
			} {
				t.Run(change, func(t *testing.T) {
					// Edit the gates job only: another job may hold the same text.
					at := strings.Index(doc, "\n  gates:\n")
					if at < 0 {
						t.Fatal("no job gates")
					}
					changed := doc[:at] + mustEdit(t, doc[at:], tc[0], tc[1])
					requireProblem(t, releaseGatesCallProblems(t, changed, args[0], args[1]), tc[2])
				})
			}
		})
	}
}
