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
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// consensusNightlyFile is the nightly of docs/plans/1466.md slice 4: it runs
// every consensus-evidence suite on a schedule, apart from nightly.yml.
const consensusNightlyFile = "consensus-nightly.yml"

// consensusSuite is one consensus-evidence suite the nightly must invoke:
// some step's run script contains every one of the markers.
type consensusSuite struct {
	name    string
	markers []string
}

// consensusSuites are the suites of docs/plans/1466.md: the simulated
// cluster (the pull-request seeds, then more seeds replayed one at a time),
// the live-fault suites on real QUIC, and linearizability under live faults.
var consensusSuites = []consensusSuite{
	{name: "the simulated cluster tests", markers: []string{"go test", "TestClusterSim_", "./pkg/internal/raft"}},
	{name: "the simulated cluster on more seeds than the pull-request run", markers: []string{"TestClusterSim_Replay", "-sim.seed="}},
	{name: "make ci-netfault", markers: []string{"make ci-netfault"}},
	{name: "make ci-fault-linearizability", markers: []string{"make ci-fault-linearizability"}},
}

type nightlyStep struct {
	Name string `yaml:"name"`
	Uses string `yaml:"uses"`
	Run  string `yaml:"run"`
}

type nightlyJob struct {
	Needs          yaml.Node     `yaml:"needs"`
	If             string        `yaml:"if"`
	Uses           string        `yaml:"uses"`
	RunsOn         string        `yaml:"runs-on"`
	TimeoutMinutes int           `yaml:"timeout-minutes"`
	Steps          []nightlyStep `yaml:"steps"`
}

type nightlyWorkflow struct {
	On          yaml.Node             `yaml:"on"`
	Permissions map[string]string     `yaml:"permissions"`
	Jobs        map[string]nightlyJob `yaml:"jobs"`
}

func parseNightly(body []byte) (*nightlyWorkflow, error) {
	var wf nightlyWorkflow
	if err := yaml.Unmarshal(body, &wf); err != nil {
		return nil, err
	}
	return &wf, nil
}

// runsMarkers reports whether a step's run script contains every marker.
// Comment lines and message lines (echo, printf) do not count: a
// commented-out suite runs nothing, and neither does a line that only prints
// the command that would replay it.
func runsMarkers(run string, markers []string) bool {
	var live []string
	for _, l := range strings.Split(run, "\n") {
		if !isMessageLine(l) {
			live = append(live, l)
		}
	}
	script := strings.Join(live, "\n")
	for _, m := range markers {
		if !strings.Contains(script, m) {
			return false
		}
	}
	return true
}

// isMessageLine reports whether a run-script line runs nothing a suite needs:
// a comment, or a line that prints text (echo, printf) such as an error
// annotation naming the replay command.
func isMessageLine(l string) bool {
	l = strings.TrimSpace(l)
	return strings.HasPrefix(l, "#") || l == "echo" || l == "printf" ||
		strings.HasPrefix(l, "echo ") || strings.HasPrefix(l, "printf ")
}

// consensusNightlyProblems lists what keeps the workflow from being the
// consensus nightly: a missing suite, a trigger other than the schedule, a
// write scope at workflow level, a job with no time limit, or a failure
// issue job that does not need every other job.
func consensusNightlyProblems(wf *nightlyWorkflow) []string {
	var problems []string
	for _, s := range consensusSuites {
		found := false
		for _, j := range wf.Jobs {
			for _, st := range j.Steps {
				if runsMarkers(st.Run, s.markers) {
					found = true
				}
			}
		}
		if !found {
			problems = append(problems, "no step runs "+s.name+" (a step whose run has "+strings.Join(s.markers, ", ")+")")
		}
	}

	// A schedule only: nothing else starts the long run.
	trigger := mapValue(&wf.On, "schedule")
	if trigger == nil {
		problems = append(problems, "no schedule trigger")
	}
	if wf.On.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(wf.On.Content); i += 2 {
			if k := wf.On.Content[i].Value; k != "schedule" {
				problems = append(problems, "triggered by "+k+"; the consensus nightly runs on its schedule only")
			}
		}
	} else {
		problems = append(problems, "on: is not a mapping of triggers")
	}

	for k, v := range wf.Permissions {
		if strings.Contains(v, "write") {
			problems = append(problems, "grants "+k+": "+v+" at workflow level")
		}
	}

	var others []string
	failureIssue, hasFailureIssue := wf.Jobs["failure-issue"]
	for name, j := range wf.Jobs {
		if name == "failure-issue" {
			continue
		}
		others = append(others, name)
		if j.TimeoutMinutes <= 0 {
			problems = append(problems, "job "+name+" has no timeout-minutes")
		}
		if j.RunsOn != hostedRunner {
			problems = append(problems, "job "+name+" runs on "+j.RunsOn+", not "+hostedRunner)
		}
	}
	if !hasFailureIssue {
		problems = append(problems, "no failure-issue job: a failed night would be silent")
	} else {
		var needs []string
		switch failureIssue.Needs.Kind {
		case yaml.SequenceNode:
			for _, n := range failureIssue.Needs.Content {
				needs = append(needs, n.Value)
			}
		case yaml.ScalarNode:
			needs = []string{failureIssue.Needs.Value}
		}
		for _, o := range others {
			if !slices.Contains(needs, o) {
				problems = append(problems, "failure-issue does not need job "+o)
			}
		}
		if failureIssue.Uses != "./.github/workflows/failure-issue.yml" {
			problems = append(problems, "failure-issue does not call failure-issue.yml")
		}
		if !strings.Contains(failureIssue.If, "always()") {
			problems = append(problems, "failure-issue does not run with always()")
		}
	}
	slices.Sort(problems)
	return problems
}

func readConsensusNightly(t *testing.T) *nightlyWorkflow {
	t.Helper()
	wf, err := parseNightly(readWorkflow(t, consensusNightlyFile))
	if err != nil {
		t.Fatalf("%s does not parse as YAML: %v", consensusNightlyFile, err)
	}
	return wf
}

// TestConsensusNightly_RunsEverySuite: the consensus nightly invokes every
// consensus-evidence suite of docs/plans/1466.md, on a schedule only, and a
// failed night opens the workflow's failure issue.
func TestConsensusNightly_RunsEverySuite(t *testing.T) {
	for _, p := range consensusNightlyProblems(readConsensusNightly(t)) {
		t.Errorf("%s: %s", consensusNightlyFile, p)
	}
}

// TestConsensusNightly_RunsEverySuite_FailsWithoutASuite: the gate is not
// vacuous. Removing the steps of any one suite from the real workflow, or
// commenting its command out, makes it report that suite.
func TestConsensusNightly_RunsEverySuite_FailsWithoutASuite(t *testing.T) {
	for _, s := range consensusSuites {
		t.Run(s.name, func(t *testing.T) {
			for _, mutate := range []struct {
				how string
				fn  func(st nightlyStep) (nightlyStep, bool)
			}{
				{"step removed", func(st nightlyStep) (nightlyStep, bool) {
					return st, !runsMarkers(st.Run, s.markers)
				}},
				{"command commented out", func(st nightlyStep) (nightlyStep, bool) {
					if runsMarkers(st.Run, s.markers) {
						st.Run = "# " + strings.ReplaceAll(st.Run, "\n", "\n# ")
					}
					return st, true
				}},
				// Only the message naming the replay command is left: an
				// echo of "go test ... -run TestClusterSim_Replay
				// -sim.seed=N" runs no seed.
				{"invocation removed, its replay message kept", func(st nightlyStep) (nightlyStep, bool) {
					if !runsMarkers(st.Run, s.markers) {
						return st, true
					}
					var kept []string
					for _, l := range strings.Split(st.Run, "\n") {
						msg := strings.HasPrefix(strings.TrimSpace(l), "echo ")
						if msg || !slices.ContainsFunc(s.markers, func(m string) bool { return strings.Contains(l, m) }) {
							kept = append(kept, l)
						}
					}
					st.Run = strings.Join(kept, "\n")
					return st, true
				}},
			} {
				wf := readConsensusNightly(t)
				removed := 0
				for name, j := range wf.Jobs {
					var kept []nightlyStep
					for _, st := range j.Steps {
						st2, keep := mutate.fn(st)
						if !keep || st2.Run != st.Run {
							removed++
						}
						if keep {
							kept = append(kept, st2)
						}
					}
					j.Steps = kept
					wf.Jobs[name] = j
				}
				if removed == 0 {
					t.Fatalf("%s: the workflow has no step running %s", mutate.how, s.name)
				}
				want := "no step runs " + s.name + " "
				if !slices.ContainsFunc(consensusNightlyProblems(wf), func(p string) bool {
					return strings.HasPrefix(p, want)
				}) {
					t.Errorf("%s: the gate passed a workflow without %s", mutate.how, s.name)
				}
			}
		})
	}
}

// TestConsensusNightly_ProblemsCatchTriggersAndJobs: the non-suite checks
// each fire on a workflow that breaks them.
func TestConsensusNightly_ProblemsCatchTriggersAndJobs(t *testing.T) {
	body := `
on:
  schedule:
    - cron: '0 1 * * *'
  pull_request:
permissions:
  contents: write
jobs:
  sim:
    runs-on: self-hosted
    steps:
      - run: go test -run '^TestClusterSim_' ./pkg/internal/raft/
  failure-issue:
    needs: [other]
    uses: ./.github/workflows/failure-issue.yml
`
	wf, err := parseNightly([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(consensusNightlyProblems(wf), "\n")
	for _, want := range []string{
		"triggered by pull_request",
		"grants contents: write",
		"job sim has no timeout-minutes",
		"job sim runs on self-hosted",
		"failure-issue does not need job sim",
		"failure-issue does not run with always()",
		"no step runs make ci-netfault",
		"no step runs make ci-fault-linearizability",
		"no step runs the simulated cluster on more seeds",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("problems lack %q; got:\n%s", want, got)
		}
	}
	if strings.Contains(got, "no step runs the simulated cluster tests ") {
		t.Errorf("the pull-request seed step was not recognised; got:\n%s", got)
	}
}
