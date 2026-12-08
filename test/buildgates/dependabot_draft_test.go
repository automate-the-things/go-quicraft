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
	"fmt"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// dependabotDraftMark is the LOCAL mark the workflow carries (#1202,
// ruling 1877 Q1(b)).
const dependabotDraftMark = "LOCAL (#1202, ruling 1877)"

// dependabotDraftIf lists what the job's `if` must test: github.com only,
// a dependabot/ head from this repository, and a PR not already a draft.
var dependabotDraftIf = []string{
	"github.server_url == 'https://github.com'",
	"startsWith(github.event.pull_request.head.ref, 'dependabot/')",
	"github.event.pull_request.head.repo.full_name == github.repository",
	"!github.event.pull_request.draft",
}

// seqValues returns the scalar values of a sequence node, or nil when n is
// not a sequence.
func seqValues(n *yaml.Node) []string {
	if n == nil || n.Kind != yaml.SequenceNode {
		return nil
	}
	out := make([]string, 0, len(n.Content))
	for _, c := range n.Content {
		out = append(out, c.Value)
	}
	return out
}

// dependabotDraftProblems checks the dependabot draft workflow's trigger,
// permissions, job guard and steps, and returns one line per problem.
func dependabotDraftProblems(text []byte) []string {
	var doc yaml.Node
	if err := yaml.Unmarshal(text, &doc); err != nil {
		return []string{"unparsable: " + err.Error()}
	}
	if len(doc.Content) != 1 {
		return []string{"not a single YAML document"}
	}
	root := doc.Content[0]
	var problems []string
	add := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}

	on := mapValue(root, "on")
	if on == nil || on.Kind != yaml.MappingNode || len(on.Content) != 2 || on.Content[0].Value != "pull_request_target" {
		add("`on` must have exactly one key, pull_request_target")
	} else {
		prt := on.Content[1]
		if got := seqValues(mapValue(prt, "branches")); !slices.Equal(got, []string{"main"}) {
			add("pull_request_target branches = %q, want [main]", got)
		}
		if got := seqValues(mapValue(prt, "types")); !slices.Equal(got, []string{"opened", "reopened"}) {
			add("pull_request_target types = %q, want [opened reopened]", got)
		}
	}

	if p := mapValue(root, "permissions"); p == nil || p.Kind != yaml.MappingNode || len(p.Content) != 0 {
		add("top-level permissions must be an empty mapping")
	}

	jobs := mapValue(root, "jobs")
	if jobs == nil || jobs.Kind != yaml.MappingNode || len(jobs.Content) != 2 {
		add("want exactly one job")
	} else {
		job := jobs.Content[1]
		p := mapValue(job, "permissions")
		if p == nil || p.Kind != yaml.MappingNode || len(p.Content) != 2 ||
			p.Content[0].Value != "pull-requests" || p.Content[1].Value != "write" {
			add("job permissions must be exactly pull-requests: write")
		}
		if r := mapValue(job, "runs-on"); r == nil || r.Kind != yaml.ScalarNode || r.Value != hostedRunner {
			add("job runs-on must be %s", hostedRunner)
		}
		cond := ""
		if c := mapValue(job, "if"); c != nil {
			cond = c.Value
		}
		for _, want := range dependabotDraftIf {
			if !strings.Contains(cond, want) {
				add("job if does not test %s", want)
			}
		}
		steps := mapValue(job, "steps")
		if steps == nil || steps.Kind != yaml.SequenceNode || len(steps.Content) == 0 {
			add("job has no steps")
		} else {
			for i, s := range steps.Content {
				if mapValue(s, "uses") != nil {
					add("step %d has uses: (nothing is checked out or run from an action)", i)
				}
				if r := mapValue(s, "run"); r != nil && strings.Contains(r.Value, "${{") {
					add("step %d run: interpolates ${{ }}; pass event values through env:", i)
				}
			}
		}
	}

	if !strings.Contains(string(text), dependabotDraftMark) {
		add("missing the %s mark", dependabotDraftMark)
	}
	return problems
}

// TestDependabotDraftWorkflow pins the workflow that holds every Dependabot
// pull request as a draft (#1202, ruling 1877 Q1(b)).
func TestDependabotDraftWorkflow(t *testing.T) {
	for _, p := range dependabotDraftProblems(readWorkflow(t, "dependabot-draft.yml")) {
		t.Error(p)
	}
}

// dependabotDraftFixture is a minimal workflow that passes every check.
const dependabotDraftFixture = `# LOCAL (#1202, ruling 1877): fixture
name: Dependabot draft
on:
  pull_request_target:
    branches: [main]
    types: [opened, reopened]
permissions: {}
jobs:
  draft:
    if: >-
      ${{ github.server_url == 'https://github.com'
      && startsWith(github.event.pull_request.head.ref, 'dependabot/')
      && github.event.pull_request.head.repo.full_name == github.repository
      && !github.event.pull_request.draft }}
    runs-on: ubuntu-latest
    permissions:
      pull-requests: write
    steps:
      - run: gh pr ready --undo "$PR_NUMBER" --repo "$REPO"
`

func TestDependabotDraftWorkflow_CanFail(t *testing.T) {
	if got := dependabotDraftProblems([]byte(dependabotDraftFixture)); len(got) != 0 {
		t.Fatalf("the passing fixture reports problems: %q", got)
	}
	bad := map[string]string{
		"pull_request":        strings.Replace(dependabotDraftFixture, "pull_request_target:", "pull_request:", 1),
		"write-all":           strings.Replace(dependabotDraftFixture, "permissions: {}", "permissions: write-all", 1),
		"uses":                strings.Replace(dependabotDraftFixture, "      - run:", "      - uses: actions/checkout@x\n      - run:", 1),
		"interpolated run":    strings.Replace(dependabotDraftFixture, `"$PR_NUMBER"`, "${{ github.event.pull_request.number }}", 1),
		"no head-repo check":  strings.Replace(dependabotDraftFixture, "github.event.pull_request.head.repo.full_name", "github.actor", 1),
		"self-hosted runner":  strings.Replace(dependabotDraftFixture, "runs-on: ubuntu-latest", "runs-on: [self-hosted]", 1),
		"no LOCAL mark":       strings.Replace(dependabotDraftFixture, dependabotDraftMark, "fixture", 1),
		"extra job grant":     strings.Replace(dependabotDraftFixture, "pull-requests: write", "pull-requests: write\n      contents: write", 1),
		"synchronize trigger": strings.Replace(dependabotDraftFixture, "[opened, reopened]", "[opened, reopened, synchronize]", 1),
	}
	for name, text := range bad {
		if text == dependabotDraftFixture {
			t.Fatalf("%s: the replacement did not apply", name)
		}
		if got := dependabotDraftProblems([]byte(text)); len(got) == 0 {
			t.Errorf("%s: no problem reported", name)
		}
	}
}
