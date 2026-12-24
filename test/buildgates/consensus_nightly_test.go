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
	"maps"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// consensusNightlyFile is the nightly of docs/plans/1466.md slice 4: it runs
// every consensus-evidence suite on a schedule, apart from nightly.yml.
const consensusNightlyFile = "consensus-nightly.yml"

// consensusSuite is one consensus-evidence suite the nightly must invoke:
// some step's run script contains every one of the markers, all on one
// command line when oneLine is set. One line tells the suites apart: the
// fresh-seeds script builds the package with go test -c on one line and
// replays TestClusterSim_Replay on another, so it does not run the
// pull-request seeds.
type consensusSuite struct {
	name    string
	markers []string
	oneLine bool
}

// consensusSuites are the suites of docs/plans/1466.md: the simulated
// cluster (the pull-request seeds, then more seeds replayed one at a time),
// the live-fault suites on real QUIC, and linearizability under live faults.
var consensusSuites = []consensusSuite{
	{name: "the simulated cluster tests", markers: []string{"go test", "TestClusterSim_", "./pkg/internal/raft"}, oneLine: true},
	{name: "the simulated cluster on more seeds than the pull-request run", markers: []string{"TestClusterSim_Replay", "-sim.seed="}, oneLine: true},
	{name: "make ci-netfault", markers: []string{"make ci-netfault"}, oneLine: true},
	{name: "make ci-fault-linearizability", markers: []string{"make ci-fault-linearizability"}, oneLine: true},
	fuzzSuite,
}

// fuzzSuite is the mutation fuzzing of the SPEC row consensus-fault-evidence:
// the consensus packages' fuzz targets, each for FUZZ_TIME of wall clock,
// through the Makefile's fuzz-pkg targets.
var fuzzSuite = consensusSuite{
	name:    "mutation fuzzing of the consensus packages",
	markers: []string{"make", "fuzz-raft", "fuzz-session", "fuzz-engine", "FUZZ_TIME="},
}

// replaySuite is the suite whose seeds are replayed one at a time.
var replaySuite = consensusSuites[1]

// faultLinearizabilitySuite is the suite whose failed cases are reported
// with their seeds.
var faultLinearizabilitySuite = consensusSuites[3]

// crashSeedMarkers are what the fault-linearizability script's one line
// holds when it reports the running case's seed after the run failed with
// no case recorded: a test binary that times out or crashes prints no
// "--- FAIL:" line for the case it was running.
var crashSeedMarkers = []string{`"$rc"`, `-z "$failed"`, `seed_of[$cur]`}

// seedsJob comments a failed night's seeds and their replay commands on the
// open failure issue, after failure-issue has opened or updated it.
const seedsJob = "failure-seeds"

// seededJobs are the jobs whose failing seeds reach the failure issue, each
// through its job output "seeds".
var seededJobs = []string{"cluster-sim", "fault-linearizability"}

type nightlyStep struct {
	Name string            `yaml:"name"`
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	With map[string]string `yaml:"with"`
	Env  map[string]string `yaml:"env"`
}

type nightlyJob struct {
	Needs          yaml.Node         `yaml:"needs"`
	If             string            `yaml:"if"`
	Uses           string            `yaml:"uses"`
	RunsOn         string            `yaml:"runs-on"`
	TimeoutMinutes int               `yaml:"timeout-minutes"`
	Steps          []nightlyStep     `yaml:"steps"`
	Permissions    map[string]string `yaml:"permissions"`
	Outputs        map[string]string `yaml:"outputs"`
	Env            map[string]string `yaml:"env"`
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

// runsSuite reports whether a step runs the suite: its run script contains
// every marker, on one live line when the suite asks for one.
func runsSuite(run string, s consensusSuite) bool {
	if !s.oneLine {
		return runsMarkers(run, s.markers)
	}
	for _, l := range strings.Split(run, "\n") {
		if runsMarkers(l, s.markers) {
			return true
		}
	}
	return false
}

// isMessageLine reports whether a run-script line runs nothing a suite needs:
// a comment, or a line that prints text (echo, printf) such as an error
// annotation naming the replay command.
func isMessageLine(l string) bool {
	l = strings.TrimSpace(l)
	if strings.HasPrefix(l, "#") {
		return true
	}
	fields := strings.Fields(l)
	return len(fields) > 0 && (fields[0] == "echo" || fields[0] == "printf")
}

// TestIsMessageLine_EchoAndPrintfAnyBlank verifies that a line printing a
// suite's command with echo or printf, whether a space or a tab follows the
// command word, does not count as a run of the suite, and that the bare
// suite command does.
func TestIsMessageLine_EchoAndPrintfAnyBlank(t *testing.T) {
	suite := consensusSuites[2] // make ci-netfault
	for _, tc := range []struct {
		name string
		run  string
		want bool
	}{
		{"echo and a space", "echo make ci-netfault", false},
		{"echo and a tab", "echo\tmake ci-netfault", false},
		{"printf and a space", "printf '%s\\n' 'make ci-netfault'", false},
		{"printf and a tab", "printf\t'%s\\n' 'make ci-netfault'", false},
		{"indented echo and a tab", "  echo\t\"make ci-netfault\"", false},
		{"the bare command", "make ci-netfault", true},
	} {
		if got := runsSuite(tc.run, suite); got != tc.want {
			t.Errorf("%s: runsSuite(%q) = %v, want %v", tc.name, tc.run, got, tc.want)
		}
	}
}

// consensusNightlyProblems lists what keeps the workflow from being the
// consensus nightly: a missing suite, a trigger other than the schedule, a
// write scope at workflow level, a job with no time limit, or a failure
// issue job that does not need every other job.
func consensusNightlyProblems(wf *nightlyWorkflow) []string {
	var problems []string
	for _, s := range consensusSuites {
		found := false
		for name, j := range wf.Jobs {
			// The seeds job only names replay commands in its comment.
			if name == seedsJob {
				continue
			}
			for _, st := range j.Steps {
				if runsSuite(st.Run, s) {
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
		if !slices.Contains(needsOf(j), "failure-issue") {
			others = append(others, name)
		}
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
		needs := needsOf(failureIssue)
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
	problems = append(problems, evidenceProblems(wf)...)
	slices.Sort(problems)
	return problems
}

// needsOf returns the jobs a job needs.
func needsOf(j nightlyJob) []string {
	switch j.Needs.Kind {
	case yaml.SequenceNode:
		var needs []string
		for _, n := range j.Needs.Content {
			needs = append(needs, n.Value)
		}
		return needs
	case yaml.ScalarNode:
		return []string{j.Needs.Value}
	}
	return nil
}

// evidenceProblems lists what keeps a failed night from leaving its evidence:
// a fuzz job that keeps no failing input, a seed replay with no bound or not
// named before it runs, and failing seeds that never reach the failure issue.
// Only failure-issue and the seeds job may write anything.
func evidenceProblems(wf *nightlyWorkflow) []string {
	var problems []string
	for name, j := range wf.Jobs {
		fuzzes, uploads := false, false
		for _, st := range j.Steps {
			if runsMarkers(st.Run, fuzzSuite.markers) {
				fuzzes = true
			}
			if strings.HasPrefix(st.Uses, "actions/upload-artifact@") && strings.Contains(st.With["path"], "testdata/fuzz") {
				uploads = true
			}
			// The seeds job names the replay command in its comment and
			// replays nothing.
			if name != seedsJob && runsMarkers(st.Run, replaySuite.markers) {
				for _, p := range replayBoundProblems(st.Run) {
					problems = append(problems, "job "+name+": "+p)
				}
			}
			if name != seedsJob && runsSuite(st.Run, faultLinearizabilitySuite) &&
				!runsSuite(st.Run, consensusSuite{markers: crashSeedMarkers, oneLine: true}) {
				problems = append(problems, "job "+name+": a run that times out or crashes does not report the running case's seed")
			}
		}
		if fuzzes && !uploads {
			problems = append(problems, "job "+name+" fuzzes but uploads no failing input (testdata/fuzz)")
		}
		for k, v := range j.Permissions {
			if strings.Contains(v, "write") && name != "failure-issue" && name != seedsJob {
				problems = append(problems, "job "+name+" grants "+k+": "+v)
			}
		}
	}

	sj, ok := wf.Jobs[seedsJob]
	if !ok {
		return append(problems, "no "+seedsJob+" job: the failure issue never names a failing seed")
	}
	needs := needsOf(sj)
	for _, n := range append([]string{"failure-issue"}, seededJobs...) {
		if !slices.Contains(needs, n) {
			problems = append(problems, seedsJob+" does not need job "+n)
		}
	}
	if !strings.Contains(sj.If, "always()") {
		problems = append(problems, seedsJob+" does not run with always()")
	}
	if sj.Permissions["issues"] != "write" {
		problems = append(problems, seedsJob+" does not grant issues: write")
	}
	env := maps.Clone(sj.Env)
	for _, st := range sj.Steps {
		if strings.Contains(st.Run, "${{") {
			problems = append(problems, seedsJob+" interpolates an expression into its script; pass it through env")
		}
		maps.Copy(env, st.Env)
	}
	for _, n := range seededJobs {
		if wf.Jobs[n].Outputs["seeds"] == "" {
			problems = append(problems, "job "+n+" has no seeds output")
		}
		ref := "needs." + n + ".outputs.seeds"
		if !slices.ContainsFunc(slices.Collect(maps.Values(env)), func(v string) bool { return strings.Contains(v, ref) }) {
			problems = append(problems, seedsJob+" does not take "+ref+" through env")
		}
	}
	return problems
}

// replayBoundProblems lists what keeps a seed-replay script from bounding
// each seed: the seed is printed before it runs, and its run line passes
// -test.timeout= and runs under timeout(1), whose larger limit kills a seed
// that hangs past the test binary's own timeout.
func replayBoundProblems(run string) []string {
	named := false
	for _, l := range strings.Split(run, "\n") {
		if isMessageLine(l) {
			if strings.Contains(l, "$seed") {
				named = true
			}
			continue
		}
		if !strings.Contains(l, replaySuite.markers[0]) {
			continue
		}
		var problems []string
		if !named {
			problems = append(problems, "the seed replay does not print its seed before it runs")
		}
		if !strings.Contains(l, "-test.timeout=") {
			problems = append(problems, "the seed replay passes no -test.timeout")
		}
		if !strings.Contains(l, "timeout ") || strings.Index(l, "timeout ") > strings.Index(l, "\"$bin\"") {
			problems = append(problems, "the seed replay does not run under timeout")
		}
		return problems
	}
	return []string{"no line runs the seed replay"}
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
// vacuous. Removing any one step that runs a suite, or every step of a job
// that runs it, or commenting its command out, makes it report that suite.
func TestConsensusNightly_RunsEverySuite_FailsWithoutASuite(t *testing.T) {
	type mutation struct {
		how string
		fn  func(wf *nightlyWorkflow)
	}
	for _, s := range consensusSuites {
		t.Run(s.name, func(t *testing.T) {
			var mutations []mutation
			wf := readConsensusNightly(t)
			for _, name := range slices.Sorted(maps.Keys(wf.Jobs)) {
				if name == seedsJob {
					continue
				}
				runs := false
				for i, st := range wf.Jobs[name].Steps {
					if !runsSuite(st.Run, s) {
						continue
					}
					runs = true
					step := func(how string, edit func(st *nightlyStep) bool) mutation {
						return mutation{how + " (job " + name + ", step " + st.Name + ")", func(wf *nightlyWorkflow) {
							j := wf.Jobs[name]
							j.Steps = slices.Clone(j.Steps)
							if edit(&j.Steps[i]) {
								j.Steps = slices.Delete(j.Steps, i, i+1)
							}
							wf.Jobs[name] = j
						}}
					}
					mutations = append(mutations,
						step("step removed", func(*nightlyStep) bool { return true }),
						step("command commented out", func(st *nightlyStep) bool {
							st.Run = "# " + strings.ReplaceAll(st.Run, "\n", "\n# ")
							return false
						}),
						// Only the message naming the replay command is
						// left: an echo of "go test ... -run
						// TestClusterSim_Replay -sim.seed=N" runs no seed.
						step("invocation removed, its replay message kept", func(st *nightlyStep) bool {
							var kept []string
							for _, l := range strings.Split(st.Run, "\n") {
								msg := strings.HasPrefix(strings.TrimSpace(l), "echo ")
								if msg || !slices.ContainsFunc(s.markers, func(m string) bool { return strings.Contains(l, m) }) {
									kept = append(kept, l)
								}
							}
							st.Run = strings.Join(kept, "\n")
							return false
						}),
					)
				}
				if runs {
					mutations = append(mutations, mutation{"every step of job " + name + " removed", func(wf *nightlyWorkflow) {
						j := wf.Jobs[name]
						j.Steps = nil
						wf.Jobs[name] = j
					}})
				}
			}
			if len(mutations) == 0 {
				t.Fatalf("the workflow has no step running %s", s.name)
			}
			want := "no step runs " + s.name + " "
			for _, m := range mutations {
				wf := readConsensusNightly(t)
				m.fn(wf)
				if !slices.ContainsFunc(consensusNightlyProblems(wf), func(p string) bool {
					return strings.HasPrefix(p, want)
				}) {
					t.Errorf("%s: the gate passed a workflow without %s", m.how, s.name)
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

// TestConsensusNightly_EvidenceProblemsFire: each evidence check fires on
// the real workflow with that evidence taken out.
func TestConsensusNightly_EvidenceProblemsFire(t *testing.T) {
	for _, c := range []struct {
		want   string
		mutate func(wf *nightlyWorkflow)
	}{
		{"fuzzes but uploads no failing input", func(wf *nightlyWorkflow) {
			for name, j := range wf.Jobs {
				j.Steps = slices.DeleteFunc(j.Steps, func(st nightlyStep) bool {
					return strings.HasPrefix(st.Uses, "actions/upload-artifact@")
				})
				wf.Jobs[name] = j
			}
		}},
		{"passes no -test.timeout", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, "-test.timeout=", "-test.v=")
		}},
		{"does not run under timeout", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, "timeout --kill-after=", "nice --adjustment=")
		}},
		{"does not print its seed before it runs", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, "echo \"==> seed $seed\"", ":")
		}},
		{"does not report the running case's seed", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `seed_of[$cur]`, `seed_of[$name]`)
		}},
		{"no " + seedsJob + " job", func(wf *nightlyWorkflow) { delete(wf.Jobs, seedsJob) }},
		{seedsJob + " does not need job failure-issue", func(wf *nightlyWorkflow) {
			j := wf.Jobs[seedsJob]
			j.Needs = yaml.Node{Kind: yaml.SequenceNode, Content: []*yaml.Node{{Kind: yaml.ScalarNode, Value: "cluster-sim"}}}
			wf.Jobs[seedsJob] = j
		}},
		{seedsJob + " interpolates an expression", func(wf *nightlyWorkflow) {
			j := wf.Jobs[seedsJob]
			j.Steps[0].Run += "\necho ${{ needs.cluster-sim.outputs.seeds }}"
			wf.Jobs[seedsJob] = j
		}},
		{"job cluster-sim has no seeds output", func(wf *nightlyWorkflow) {
			j := wf.Jobs["cluster-sim"]
			delete(j.Outputs, "seeds")
			wf.Jobs["cluster-sim"] = j
		}},
		{"does not take needs.fault-linearizability.outputs.seeds through env", func(wf *nightlyWorkflow) {
			j := wf.Jobs[seedsJob]
			for k, v := range j.Env {
				if strings.Contains(v, "needs.fault-linearizability.outputs.seeds") {
					delete(j.Env, k)
				}
			}
			for i := range j.Steps {
				for k, v := range j.Steps[i].Env {
					if strings.Contains(v, "needs.fault-linearizability.outputs.seeds") {
						delete(j.Steps[i].Env, k)
					}
				}
			}
			wf.Jobs[seedsJob] = j
		}},
		{"job cluster-sim grants issues: write", func(wf *nightlyWorkflow) {
			j := wf.Jobs["cluster-sim"]
			j.Permissions = map[string]string{"issues": "write"}
			wf.Jobs["cluster-sim"] = j
		}},
	} {
		t.Run(c.want, func(t *testing.T) {
			wf := readConsensusNightly(t)
			if got := consensusNightlyProblems(wf); len(got) != 0 {
				t.Fatalf("the real workflow already has problems: %v", got)
			}
			c.mutate(wf)
			got := strings.Join(consensusNightlyProblems(wf), "\n")
			if !strings.Contains(got, c.want) {
				t.Errorf("problems lack %q; got:\n%s", c.want, got)
			}
		})
	}
}

// replaceInRuns replaces old with new in every step's run script, failing
// nothing: a case whose text is absent then finds its problem missing.
func replaceInRuns(wf *nightlyWorkflow, old, new string) {
	for name, j := range wf.Jobs {
		for i := range j.Steps {
			j.Steps[i].Run = strings.ReplaceAll(j.Steps[i].Run, old, new)
		}
		wf.Jobs[name] = j
	}
}
