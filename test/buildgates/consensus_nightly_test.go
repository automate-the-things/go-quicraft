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
	"maps"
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
	clusterproofSuite,
}

// fuzzSuite is the mutation fuzzing of the SPEC row consensus-fault-evidence:
// every fuzz target of the consensus packages, each run alone for FUZZ_TIME
// of wall clock (make fuzz-list, then make fuzz-one per target), so a target
// that stops does not skip the rest of its package.
var fuzzSuite = consensusSuite{
	name:    "mutation fuzzing of the consensus packages",
	markers: append([]string{"make", "fuzz-list", "fuzz-one", "FUZZ_TIME="}, nightlyFuzzPackages...),
}

// nightlyFuzzPackages are the consensus packages the nightly fuzzes.
var nightlyFuzzPackages = []string{"./pkg/internal/raft", "./pkg/internal/session", "./pkg/internal/engine"}

// nightlyFuzzMakeTargets are the Makefile targets that fuzz the consensus
// packages (fuzz-all runs them); the nightly fuzzes the same packages.
var nightlyFuzzMakeTargets = []string{"fuzz-raft", "fuzz-session", "fuzz-engine"}

// clusterproofSuite is the SIGKILL-restart harness on a cycle count and a
// seed of its own (docs/clusterproof-harness), CLUSTERPROOF_TIMEOUT long.
var clusterproofSuite = consensusSuite{
	name:    "the clusterproof harness",
	markers: []string{"make test-clusterproof", "-clusterproof.cycles=", "-clusterproof.seed=", "CLUSTERPROOF_TIMEOUT="},
}

// replaySuite is the suite whose seeds are replayed one at a time.
var replaySuite = consensusSuites[1]

// faultLinearizabilitySuite is the suite whose failed cases are reported
// with their seeds.
var faultLinearizabilitySuite = consensusSuites[3]

// crashSeedMarkers are what the fault-linearizability script's one line
// holds when it reports the running case's seed after the run failed: a test
// binary that times out or crashes prints no "--- FAIL:" line for the case
// it was running, so that case is the one that started and never ended,
// whether or not earlier cases failed.
var crashSeedMarkers = []string{`"$rc"`, `ended[$cur]`, `seed_of[$cur]`}

// seedsJob comments a failed night's seeds and their replay commands on the
// open failure issue, after failure-issue has opened or updated it.
const seedsJob = "failure-seeds"

// seededJobs are the jobs whose failing seeds reach the failure issue, each
// through its job output "seeds".
var seededJobs = []string{"cluster-sim", "fault-linearizability", nightlyClusterproofJob}

// nightlyClusterproofJob runs clusterproofSuite.
const nightlyClusterproofJob = "clusterproof"

type nightlyStep struct {
	ID   string            `yaml:"id"`
	Name string            `yaml:"name"`
	If   string            `yaml:"if"`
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
	Env         map[string]string     `yaml:"env"`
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

// TestConsensusNightly_EchoAndPrintfAnyBlank verifies that a line printing a
// suite's command with echo or printf, whether a space or a tab follows the
// command word, does not count as a run of the suite, and that the bare
// suite command does.
func TestConsensusNightly_EchoAndPrintfAnyBlank(t *testing.T) {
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

// The lengths of docs/plans/1466.md ("A nightly of its own"): 50 clusterproof
// cycles and 60 minutes of mutation fuzzing every night.
const (
	nightlyClusterproofCycles = 50
	nightlyFuzzBudget         = 60 * time.Minute
	// A job's timeout-minutes must leave this much over its budget: the
	// fuzz job one checkout, setup and build per target, the clusterproof
	// job its build and the report of its seed before the job is cut.
	nightlyFuzzHeadroom         = 20 * time.Minute
	nightlyClusterproofHeadroom = 10 * time.Minute
	// The least CLUSTERPROOF_TIMEOUT: one slow wait may last two minutes,
	// so 50 cycles get well over their five.
	nightlyClusterproofMinTimeout = 1200 * time.Second
)

var (
	cyclesArg          = regexp.MustCompile(`-clusterproof\.cycles=(\d+)`)
	seedArg            = regexp.MustCompile(`-clusterproof\.seed=(\S+)`)
	nightlyFuzzPkgCall = regexp.MustCompile(`\$\(call fuzz-pkg,\./([^)]+)\)`)
	fuzzFuncDecl       = regexp.MustCompile(`(?m)^func Fuzz\w*\(`)
	// shellRef is a value that is one shell variable: $NAME or ${NAME}.
	shellRef = regexp.MustCompile(`^\$\{?(\w+)\}?$`)
	// wholeFuzzTime is a FUZZ_TIME the workflow's fuzz step accepts: whole
	// seconds or whole minutes. It stops on any other duration.
	wholeFuzzTime = regexp.MustCompile(`^[0-9]+[sm]$`)
)

// fuzzedPackages returns the packages nightlyFuzzMakeTargets fuzz, each from
// its Makefile recipe's $(call fuzz-pkg,./<pkg>).
func fuzzedPackages(t *testing.T) []string {
	t.Helper()
	makefile := readRepoFile(t, filepath.Join(repoRoot, "Makefile"))
	var pkgs []string
	for _, m := range nightlyFuzzMakeTargets {
		found := false
		for _, l := range makeRecipe(t, makefile, m) {
			if sm := nightlyFuzzPkgCall.FindStringSubmatch(l); sm != nil {
				pkgs = append(pkgs, sm[1])
				found = true
			}
		}
		if !found {
			t.Fatalf("Makefile target %s calls no fuzz-pkg", m)
		}
	}
	return pkgs
}

// countFuzzTargets counts the func Fuzz targets in the test files of the
// packages, which fuzz-pkg runs one after another for FUZZ_TIME each.
func countFuzzTargets(t *testing.T, pkgs []string) int {
	t.Helper()
	n := 0
	for _, p := range pkgs {
		files, err := filepath.Glob(filepath.Join(repoRoot, p, "*_test.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			n += len(fuzzFuncDecl.FindAll(b, -1))
		}
	}
	return n
}

// envOf returns a step's environment over its job's over the workflow's.
func envOf(wf *nightlyWorkflow, j nightlyJob, st nightlyStep) map[string]string {
	env := maps.Clone(wf.Env)
	if env == nil {
		env = map[string]string{}
	}
	maps.Copy(env, j.Env)
	maps.Copy(env, st.Env)
	return env
}

// assignedArg returns the value a replay command quoted in a message line
// assigns to name (name=value), without its quotes; commandAssignment reads
// a command the step runs. A line that
// assigns name more than once gives the last value: GNU make takes the last
// of its command-line assignments, and a make argument overrides a prefix.
func assignedArg(line, name string) (string, bool) {
	re := regexp.MustCompile(`(?:^|[\s` + "`" + `])` + regexp.QuoteMeta(name) + `=("[^"]*"|'[^']*'|[^\s` + "`" + `]+)`)
	all := re.FindAllStringSubmatch(line, -1)
	if len(all) == 0 {
		return "", false
	}
	return strings.Trim(all[len(all)-1][1], `"'`), true
}

// effectiveValue returns the value of name for the command on line: the
// line's own name= argument, a $VAR in it resolved through env, else the
// environment's name, which make takes for a ?= variable. ok is false when
// the value cannot be resolved.
func effectiveValue(line, name string, env map[string]string) (string, bool) {
	v, assigned := assignedArg(line, name)
	return resolveValue(v, assigned, name, env)
}

// resolveValue resolves the value v assigned to name (assigned false: none,
// so the environment's name, which make takes for a ?= variable); a $VAR is
// resolved through env.
func resolveValue(v string, assigned bool, name string, env map[string]string) (string, bool) {
	if !assigned {
		v, ok := env[name]
		return v, ok
	}
	if ref := shellRef.FindStringSubmatch(v); ref != nil {
		r, ok := env[ref[1]]
		return r, ok
	}
	return v, !strings.Contains(v, "$")
}

// shellWord is one word of a bash command line, its quotes removed.
// literalDollar is set when a $ in it was single-quoted or backslash-escaped
// (bare or inside double quotes): bash leaves it, and make expands it as one of
// its own variables.
type shellWord struct {
	text          string
	literalDollar bool
}

// shellWords splits a line of a bash script into words as bash does: quotes
// removed, backslash escapes taken, ending at an unquoted # that starts a
// word. code is the line before that comment.
func shellWords(line string) (words []shellWord, code string) {
	var cur strings.Builder
	in, lit := false, false
	flush := func() {
		if in {
			words = append(words, shellWord{cur.String(), lit})
		}
		cur.Reset()
		in, lit = false, false
	}
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case c == ' ' || c == '\t':
			flush()
		case c == '#' && !in:
			flush()
			return words, line[:i]
		case c == '\\' && i+1 < len(line):
			i++
			lit = lit || line[i] == '$'
			cur.WriteByte(line[i])
			in = true
		case c == '\'':
			end := strings.IndexByte(line[i+1:], '\'')
			if end < 0 {
				end = len(line) - i - 1
			}
			seg := line[i+1 : i+1+end]
			lit = lit || strings.Contains(seg, "$")
			cur.WriteString(seg)
			i += 1 + end
			in = true
		case c == '"':
			for i++; i < len(line) && line[i] != '"'; i++ {
				if line[i] == '\\' && i+1 < len(line) && strings.IndexByte("$`\"\\", line[i+1]) >= 0 {
					i++
					lit = lit || line[i] == '$'
				}
				cur.WriteByte(line[i])
			}
			in = true
		default:
			cur.WriteByte(c)
			in = true
		}
	}
	flush()
	return words, line
}

// makeAssign is a GNU make command-line variable definition: a name, an
// assignment operator (longest first) and the value after it.
var makeAssign = regexp.MustCompile(`^\s*(\w+)\s*(:::=|::=|:=|\?=|\+=|!=|=)\s*`)

// commandAssignment returns the value the command on line assigns to name:
// the last plain name=value among its words, as make takes the last of its
// command-line assignments and an argument overrides a prefix; a trailing
// comment is no argument. Any other assignment form of name (:=, ::=, :::=,
// ?=, +=, !=) is an error: its value is not the text after the operator (it
// is expanded, appended to, or the output of a command), so the gate cannot
// tell the value make gets. So is a single-quoted or escaped $, which make
// expands.
func commandAssignment(line, name string) (string, bool, error) {
	words, _ := shellWords(line)
	v, assigned, lit := "", false, false
	for _, w := range words {
		m := makeAssign.FindStringSubmatch(w.text)
		if m == nil || m[1] != name {
			continue
		}
		if m[2] != "=" {
			return "", false, fmt.Errorf("the line %q assigns %s with %s, which the gate cannot resolve: assign it as %s=<value>", strings.TrimSpace(line), name, m[2], name)
		}
		v, assigned, lit = w.text[len(m[0]):], true, w.literalDollar
	}
	if lit {
		return "", false, fmt.Errorf("the line %q assigns %s a single-quoted or escaped $, which make expands and the gate cannot resolve", strings.TrimSpace(line), name)
	}
	return v, assigned, nil
}

// commandValue is effectiveValue for a command the step runs.
func commandValue(line, name string, env map[string]string) (string, bool, error) {
	v, assigned, err := commandAssignment(line, name)
	if err != nil {
		return "", false, err
	}
	r, ok := resolveValue(v, assigned, name, env)
	return r, ok, nil
}

// seedFromRun reports whether a seed argument's value comes from the run:
// it is an environment variable set from github.run_id, or a script
// variable whose last assignment before the command uses one.
func seedFromRun(run, line, val string, env map[string]string) bool {
	ref := shellRef.FindStringSubmatch(strings.Trim(val, `"'`))
	if ref == nil {
		return false
	}
	var runVars []string
	for k, v := range env {
		if strings.Contains(v, "github.run_id") {
			runVars = append(runVars, k)
		}
	}
	if slices.Contains(runVars, ref[1]) {
		return true
	}
	assign := regexp.MustCompile(`^\s*` + regexp.QuoteMeta(ref[1]) + `=(.*)$`)
	rhs := ""
	for _, l := range strings.Split(run, "\n") {
		if l == line {
			break
		}
		if m := assign.FindStringSubmatch(l); m != nil && !isMessageLine(l) {
			rhs = m[1]
		}
	}
	return slices.ContainsFunc(runVars, func(v string) bool {
		return regexp.MustCompile(`\b` + regexp.QuoteMeta(v) + `\b`).MatchString(rhs)
	})
}

// scriptLines splits a step script into its command lines as bash reads them:
// a line that ends in an unescaped backslash goes on with the next, the
// backslash and newline removed.
func scriptLines(run string) []string {
	var lines []string
	cur := ""
	for _, l := range strings.Split(run, "\n") {
		trail := len(l) - len(strings.TrimRight(l, `\`))
		if trail%2 == 1 {
			cur += l[:len(l)-1]
			continue
		}
		lines = append(lines, cur+l)
		cur = ""
	}
	if cur != "" {
		lines = append(lines, cur)
	}
	return lines
}

// nightlyLengthProblems lists what keeps the nightly from its lengths: the
// clusterproof job runs nightlyClusterproofCycles cycles on a seed of the
// run, FUZZ_TIME is the fewest whole seconds that give fuzzTargets targets
// nightlyFuzzBudget together, and each job's timeout-minutes exceeds its
// budget by its headroom.
func nightlyLengthProblems(wf *nightlyWorkflow, fuzzTargets int) []string {
	var problems []string

	cp, ok := wf.Jobs[nightlyClusterproofJob]
	runTimeout := ""
	if !ok {
		problems = append(problems, "no "+nightlyClusterproofJob+" job")
	} else {
		ran := false
		for _, st := range cp.Steps {
			if !runsMarkers(st.Run, clusterproofSuite.markers) {
				continue
			}
			env := envOf(wf, cp, st)
			lines := scriptLines(st.Run)
			for _, l := range lines {
				// A trailing comment is no argument.
				_, code := shellWords(l)
				if isMessageLine(l) || !strings.Contains(code, clusterproofSuite.markers[0]) {
					continue
				}
				ran = true
				// The arguments the harness gets: the command's last
				// CLUSTERPROOF_ARGS=, and in it the last of each flag.
				args, _, err := commandAssignment(l, "CLUSTERPROOF_ARGS")
				if err != nil {
					problems = append(problems, fmt.Sprintf("%s: %v", nightlyClusterproofJob, err))
				} else {
					cycles := "none"
					if all := cyclesArg.FindAllStringSubmatch(args, -1); len(all) > 0 {
						cycles = all[len(all)-1][1]
					}
					if cycles != strconv.Itoa(nightlyClusterproofCycles) {
						problems = append(problems, fmt.Sprintf("%s runs %s clusterproof cycles, want %d", nightlyClusterproofJob, cycles, nightlyClusterproofCycles))
					}
					all := seedArg.FindAllStringSubmatch(args, -1)
					if len(all) == 0 || !seedFromRun(strings.Join(lines, "\n"), l, all[len(all)-1][1], env) {
						problems = append(problems, nightlyClusterproofJob+" passes no -clusterproof.seed taken from the run")
					}
				}
				// The timeout make test-clusterproof gets: the command's
				// own CLUSTERPROOF_TIMEOUT=, else the environment's.
				raw, ok, unresolved := commandValue(l, "CLUSTERPROOF_TIMEOUT", env)
				d, err := time.ParseDuration(raw)
				switch {
				case unresolved != nil:
					problems = append(problems, fmt.Sprintf("%s: %v", nightlyClusterproofJob, unresolved))
				case !ok || err != nil:
					problems = append(problems, fmt.Sprintf("%s: CLUSTERPROOF_TIMEOUT %q is not a duration", nightlyClusterproofJob, raw))
				case d < nightlyClusterproofMinTimeout:
					problems = append(problems, fmt.Sprintf("%s: CLUSTERPROOF_TIMEOUT %s is under %s", nightlyClusterproofJob, d, nightlyClusterproofMinTimeout))
				case time.Duration(cp.TimeoutMinutes)*time.Minute < d+nightlyClusterproofHeadroom:
					problems = append(problems, fmt.Sprintf("%s: timeout-minutes %d does not exceed CLUSTERPROOF_TIMEOUT %s by %s", nightlyClusterproofJob, cp.TimeoutMinutes, d, nightlyClusterproofHeadroom))
				default:
					runTimeout = raw
				}
			}
		}
		if !ran {
			problems = append(problems, nightlyClusterproofJob+" runs no "+clusterproofSuite.name)
		}
	}
	if runTimeout != "" {
		problems = append(problems, clusterproofReplayProblems(wf, runTimeout)...)
	}

	fuzzed := false
	for name, j := range wf.Jobs {
		for _, st := range j.Steps {
			if !runsMarkers(st.Run, fuzzSuite.markers) {
				continue
			}
			fuzzed = true
			env := envOf(wf, j, st)
			// The step checks its environment's FUZZ_TIME before it fuzzes,
			// whatever the command passes to make.
			stepTime := env["FUZZ_TIME"]
			stepTimeOK := wholeFuzzTime.MatchString(stepTime)
			if !stepTimeOK {
				problems = append(problems, fmt.Sprintf("job %s: the step's FUZZ_TIME %q is not whole seconds or minutes", name, stepTime))
			}
			calls := 0
			for _, l := range scriptLines(st.Run) {
				_, code := shellWords(l)
				if isMessageLine(l) || !strings.Contains(code, "make ") || !strings.Contains(code, "fuzz-one") {
					continue
				}
				calls++
				// The time each target gets: the command's own FUZZ_TIME=,
				// else the environment's.
				raw, _, unresolved := commandValue(l, "FUZZ_TIME", env)
				if unresolved != nil {
					problems = append(problems, fmt.Sprintf("job %s: %v", name, unresolved))
					continue
				}
				if !stepTimeOK && raw == stepTime {
					continue // reported above
				}
				per, err := time.ParseDuration(raw)
				if err != nil {
					problems = append(problems, fmt.Sprintf("job %s: FUZZ_TIME %q is not a duration", name, raw))
					continue
				}
				if !wholeFuzzTime.MatchString(raw) {
					problems = append(problems, fmt.Sprintf("job %s: FUZZ_TIME %q is not whole seconds or minutes", name, raw))
					continue
				}
				total := per * time.Duration(fuzzTargets)
				if total < nightlyFuzzBudget || total-nightlyFuzzBudget >= time.Duration(fuzzTargets)*time.Second {
					problems = append(problems, fmt.Sprintf("job %s: FUZZ_TIME %s x %d targets is %s of fuzzing, want %s", name, per, fuzzTargets, total, nightlyFuzzBudget))
				}
				if time.Duration(j.TimeoutMinutes)*time.Minute < total+nightlyFuzzHeadroom {
					problems = append(problems, fmt.Sprintf("job %s: timeout-minutes %d does not exceed %s of fuzzing by %s", name, j.TimeoutMinutes, total, nightlyFuzzHeadroom))
				}
			}
			if calls == 0 {
				problems = append(problems, fmt.Sprintf("job %s: no line runs make fuzz-one", name))
			}
		}
	}
	if !fuzzed {
		problems = append(problems, "no job fuzzes the consensus packages")
	}
	slices.Sort(problems)
	return problems
}

// clusterproofReplayProblems lists the clusterproof replay commands (the
// error annotation of the clusterproof job and the line seedsJob comments)
// that do not name the timeout the night ran with: without it a replay gets
// the Makefile's shorter default and can time out before the failure.
func clusterproofReplayProblems(wf *nightlyWorkflow, runTimeout string) []string {
	var problems []string
	for _, job := range []string{nightlyClusterproofJob, seedsJob} {
		j, ok := wf.Jobs[job]
		if !ok {
			continue
		}
		replays := 0
		for _, st := range j.Steps {
			env := envOf(wf, j, st)
			for _, l := range scriptLines(st.Run) {
				if !strings.Contains(l, clusterproofSuite.markers[0]) || (!isMessageLine(l) && !strings.Contains(l, "lines+=")) {
					continue
				}
				replays++
				if _, named := assignedArg(l, "CLUSTERPROOF_TIMEOUT"); !named {
					problems = append(problems, fmt.Sprintf("job %s: a clusterproof replay command names no CLUSTERPROOF_TIMEOUT, so it replays with the default", job))
					continue
				}
				if v, ok := effectiveValue(l, "CLUSTERPROOF_TIMEOUT", env); !ok || v != runTimeout {
					problems = append(problems, fmt.Sprintf("job %s: a clusterproof replay command names CLUSTERPROOF_TIMEOUT %q, not the night's %s", job, v, runTimeout))
				}
			}
		}
		if replays == 0 {
			problems = append(problems, fmt.Sprintf("job %s: no clusterproof replay command", job))
		}
	}
	return problems
}

// TestConsensusNightly_Lengths: the nightly runs 50 clusterproof cycles and
// 60 minutes of fuzzing, counted over the fuzz targets on disk, so a target
// added later fails this until FUZZ_TIME is set again; and no job's time
// limit cuts it before its budget ends.
func TestConsensusNightly_Lengths(t *testing.T) {
	pkgs := fuzzedPackages(t)
	for _, p := range pkgs {
		if !slices.Contains(nightlyFuzzPackages, "./"+p) {
			t.Errorf("the nightly does not fuzz %s, which a Makefile target of %v fuzzes", p, nightlyFuzzMakeTargets)
		}
	}
	n := countFuzzTargets(t, pkgs)
	if n == 0 {
		t.Fatal("no func Fuzz target in the fuzzed packages")
	}
	for _, p := range nightlyLengthProblems(readConsensusNightly(t), n) {
		t.Errorf("%s: %s", consensusNightlyFile, p)
	}
}

// TestConsensusNightly_Lengths_FailOnChangedCopies: each length check fires
// on the real workflow with that length changed.
func TestConsensusNightly_Lengths_FailOnChangedCopies(t *testing.T) {
	n := countFuzzTargets(t, fuzzedPackages(t))
	setJob := func(wf *nightlyWorkflow, name string, fn func(j *nightlyJob)) {
		j := wf.Jobs[name]
		fn(&j)
		wf.Jobs[name] = j
	}
	for _, c := range []struct {
		want   string
		mutate func(wf *nightlyWorkflow)
	}{
		{"runs 49 clusterproof cycles", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, "-clusterproof.cycles=50", "-clusterproof.cycles=49")
		}},
		{"no " + nightlyClusterproofJob + " job", func(wf *nightlyWorkflow) { delete(wf.Jobs, nightlyClusterproofJob) }},
		{"passes no -clusterproof.seed taken from the run", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `-clusterproof.seed=$seed`, `-clusterproof.seed=0`)
		}},
		{"of fuzzing, want 1h0m0s", func(wf *nightlyWorkflow) {
			setJob(wf, "fuzz", func(j *nightlyJob) { j.Env["FUZZ_TIME"] = "180s" })
		}},
		// The fuzz step stops on a fraction or on mixed units before it
		// fuzzes; both values are within the budget.
		{`FUZZ_TIME "327.5s" is not whole seconds or minutes`, func(wf *nightlyWorkflow) {
			setJob(wf, "fuzz", func(j *nightlyJob) { j.Env["FUZZ_TIME"] = "327.5s" })
		}},
		{`FUZZ_TIME "5m28s" is not whole seconds or minutes`, func(wf *nightlyWorkflow) {
			setJob(wf, "fuzz", func(j *nightlyJob) { j.Env["FUZZ_TIME"] = "5m28s" })
		}},
		// The step stops on its environment's value also when the command
		// passes make a good one of its own.
		{`the step's FUZZ_TIME "327.5s" is not whole seconds or minutes`, func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `FUZZ_TIME="$FUZZ_TIME"`, `FUZZ_TIME=328s`)
			setJob(wf, "fuzz", func(j *nightlyJob) { j.Env["FUZZ_TIME"] = "327.5s" })
		}},
		// The environment is good here: only the check of the value the
		// command passes to make reports these two.
		{`job fuzz: FUZZ_TIME "327.5s" is not whole seconds or minutes`, func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `FUZZ_TIME="$FUZZ_TIME"`, `FUZZ_TIME=327.5s`)
		}},
		{`job fuzz: FUZZ_TIME "5m28s" is not whole seconds or minutes`, func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `FUZZ_TIME="$FUZZ_TIME"`, `FUZZ_TIME=5m28s`)
		}},
		// The command's own FUZZ_TIME= is what make uses, whatever the
		// environment says.
		{"FUZZ_TIME 3m0s x", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `FUZZ_TIME="$FUZZ_TIME"`, `FUZZ_TIME=180s`)
		}},
		{"CLUSTERPROOF_TIMEOUT 10m0s is under", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_TIMEOUT="$CLUSTERPROOF_TIMEOUT"`, `CLUSTERPROOF_TIMEOUT=600s`)
		}},
		// make takes the last of two assignments: one appended after the
		// night's value is the one the harness runs with.
		{"CLUSTERPROOF_TIMEOUT 10m0s is under", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_TIMEOUT="$CLUSTERPROOF_TIMEOUT" `, `CLUSTERPROOF_TIMEOUT="$CLUSTERPROOF_TIMEOUT" CLUSTERPROOF_TIMEOUT=600s `)
		}},
		{"FUZZ_TIME 3m0s x", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `FUZZ_TIME="$FUZZ_TIME"`, `FUZZ_TIME="$FUZZ_TIME" FUZZ_TIME=180s`)
		}},
		// A seed variable assigned a constant is the same seed every night.
		{"passes no -clusterproof.seed taken from the run", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `seed=$(( RUN_ID * 100 + RUN_ATTEMPT ))`, `seed=7`)
		}},
		{"job " + nightlyClusterproofJob + ": a clusterproof replay command names no CLUSTERPROOF_TIMEOUT", func(wf *nightlyWorkflow) {
			setJob(wf, nightlyClusterproofJob, func(j *nightlyJob) {
				for i := range j.Steps {
					j.Steps[i].Run = strings.ReplaceAll(j.Steps[i].Run, `rerun with make test-clusterproof CLUSTERPROOF_TIMEOUT=$CLUSTERPROOF_TIMEOUT `, `rerun with make test-clusterproof `)
				}
			})
		}},
		{"job " + seedsJob + ": a clusterproof replay command names no CLUSTERPROOF_TIMEOUT", func(wf *nightlyWorkflow) {
			setJob(wf, seedsJob, func(j *nightlyJob) {
				for i := range j.Steps {
					j.Steps[i].Run = strings.ReplaceAll(j.Steps[i].Run, `make test-clusterproof CLUSTERPROOF_TIMEOUT=$CLUSTERPROOF_TIMEOUT `, `make test-clusterproof `)
				}
			})
		}},
		{"names CLUSTERPROOF_TIMEOUT \"600s\", not the night's", func(wf *nightlyWorkflow) {
			setJob(wf, seedsJob, func(j *nightlyJob) {
				for i := range j.Steps {
					j.Steps[i].Run = strings.ReplaceAll(j.Steps[i].Run, `CLUSTERPROOF_TIMEOUT=$CLUSTERPROOF_TIMEOUT `, `CLUSTERPROOF_TIMEOUT=600s `)
				}
			})
		}},
		// A trailing comment is no argument: cycles named only there are
		// none.
		{"runs none clusterproof cycles", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_ARGS="-clusterproof.cycles=50 -clusterproof.seed=$seed" 2>&1 | tee "$log" || rc=$?`,
				`CLUSTERPROOF_ARGS="-clusterproof.seed=$seed" 2>&1 | tee "$log" || rc=$? # -clusterproof.cycles=50`)
		}},
		// A backslash-escaped $, bare or inside double quotes, reaches make,
		// which expands it as its own variable: the gate cannot tell it.
		{"assigns CLUSTERPROOF_TIMEOUT a single-quoted or escaped $", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_TIMEOUT="$CLUSTERPROOF_TIMEOUT" `, `CLUSTERPROOF_TIMEOUT=\$CLUSTERPROOF_TIMEOUT `)
		}},
		{"assigns FUZZ_TIME a single-quoted or escaped $", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `FUZZ_TIME="$FUZZ_TIME"`, `FUZZ_TIME="\$FUZZ_TIME"`)
		}},
		// A line that ends in a backslash goes on with the next: an
		// assignment on the continued line is the command's.
		{"CLUSTERPROOF_TIMEOUT 10m0s is under", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_TIMEOUT="$CLUSTERPROOF_TIMEOUT" `, "CLUSTERPROOF_TIMEOUT=\"$CLUSTERPROOF_TIMEOUT\" \\\n            CLUSTERPROOF_TIMEOUT=600s ")
		}},
		// make takes the last CLUSTERPROOF_ARGS, and the harness's flag
		// parser the last value of a repeated flag.
		{"runs 1 clusterproof cycles", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_ARGS="-clusterproof.cycles=50 -clusterproof.seed=$seed"`,
				`CLUSTERPROOF_ARGS="-clusterproof.cycles=50 -clusterproof.seed=$seed" CLUSTERPROOF_ARGS="-clusterproof.cycles=1 -clusterproof.seed=$seed"`)
		}},
		{"runs 1 clusterproof cycles", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_ARGS="-clusterproof.cycles=50 `, `CLUSTERPROOF_ARGS="-clusterproof.cycles=50 -clusterproof.cycles=1 `)
		}},
		{"passes no -clusterproof.seed taken from the run", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `-clusterproof.seed=$seed" `, `-clusterproof.seed=$seed -clusterproof.seed=7" `)
		}},
		{"assigns CLUSTERPROOF_ARGS with +=, which the gate cannot resolve", func(wf *nightlyWorkflow) {
			replaceInRuns(wf, `CLUSTERPROOF_ARGS="-clusterproof.cycles=50 `, `CLUSTERPROOF_ARGS+="-clusterproof.cycles=50 `)
		}},
		{"timeout-minutes 60 does not exceed 1h0m", func(wf *nightlyWorkflow) {
			setJob(wf, "fuzz", func(j *nightlyJob) { j.TimeoutMinutes = 60 })
		}},
		{"does not exceed CLUSTERPROOF_TIMEOUT", func(wf *nightlyWorkflow) {
			setJob(wf, nightlyClusterproofJob, func(j *nightlyJob) {
				d, _ := time.ParseDuration(wf.Env["CLUSTERPROOF_TIMEOUT"])
				j.TimeoutMinutes = int(d/time.Minute) - 1
			})
		}},
		{"CLUSTERPROOF_TIMEOUT 10m0s is under", func(wf *nightlyWorkflow) {
			wf.Env["CLUSTERPROOF_TIMEOUT"] = "600s"
		}},
	} {
		t.Run(c.want, func(t *testing.T) {
			wf := readConsensusNightly(t)
			if got := nightlyLengthProblems(wf, n); len(got) != 0 {
				t.Fatalf("the real workflow already has problems: %v", got)
			}
			c.mutate(wf)
			got := strings.Join(nightlyLengthProblems(wf, n), "\n")
			if !strings.Contains(got, c.want) {
				t.Errorf("problems lack %q; got:\n%s", c.want, got)
			}
		})
	}
	// make resolves every other assignment form itself (expanded, appended,
	// a command's output, set only when unset): the gate refuses each, in
	// the line that has it, also after the night's plain value.
	for _, op := range []string{":=", "::=", ":::=", "?=", "+=", "!="} {
		for _, c := range []struct{ name, old string }{
			{"CLUSTERPROOF_TIMEOUT", `CLUSTERPROOF_TIMEOUT="$CLUSTERPROOF_TIMEOUT" `},
			{"FUZZ_TIME", `FUZZ_TIME="$FUZZ_TIME" `},
		} {
			t.Run(c.name+op, func(t *testing.T) {
				wf := readConsensusNightly(t)
				replaceInRuns(wf, c.old, c.old+c.name+op+"600s ")
				got := strings.Join(nightlyLengthProblems(wf, n), "\n")
				want := "assigns " + c.name + " with " + op + ","
				if !strings.Contains(got, want) || !strings.Contains(got, c.name+op+"600s") {
					t.Errorf("problems lack %q and the line; got:\n%s", want, got)
				}
			})
		}
	}
	// A trailing comment is no argument: what it names is not the length.
	t.Run("a trailing comment", func(t *testing.T) {
		wf := readConsensusNightly(t)
		replaceInRuns(wf, `-clusterproof.seed=$seed" 2>&1 | tee "$log" || rc=$?`, `-clusterproof.seed=$seed" 2>&1 | tee "$log" || rc=$? # CLUSTERPROOF_TIMEOUT=600s`)
		replaceInRuns(wf, `FUZZ_TIME="$FUZZ_TIME" > "$log" 2>&1 || status=$?`, `FUZZ_TIME="$FUZZ_TIME" > "$log" 2>&1 || status=$? # FUZZ_TIME=180s`)
		if got := nightlyLengthProblems(wf, n); len(got) != 0 {
			t.Errorf("a comment counted as an argument: %v", got)
		}
	})
	// One target more without a new FUZZ_TIME is no longer 60 minutes.
	if got := strings.Join(nightlyLengthProblems(readConsensusNightly(t), n+1), "\n"); !strings.Contains(got, "of fuzzing, want 1h0m0s") {
		t.Errorf("an added fuzz target passed; got:\n%s", got)
	}
}

// fuzzStepStubMake stands in for make when the nightly's fuzz step runs in a
// test: fuzz-list prints two targets, FuzzStop and FuzzRun; fuzz-one records
// the target in $STUB_RAN and, for FuzzRun, prints Go's "fuzz: elapsed:"
// lines of one second's fuzzing. FuzzStop does what $STUB_STOP says: early
// (a deadline error after 0s of fuzzing, no failing input), quick (status 0
// after 0s), late (a deadline error after its second), slowbuild (two seconds
// of wall clock, as a slow build takes, then a deadline error after 0s of
// fuzzing), minutes (status 0 after 1m0s), crash (a failing input), or, when
// empty, what FuzzRun does.
const fuzzStepStubMake = `#!/usr/bin/env bash
pkg=""; target=""; goal=""
for a in "$@"; do
  case "$a" in
    FUZZ_PKG=*) pkg=${a#FUZZ_PKG=} ;;
    FUZZ_TARGET=*) target=${a#FUZZ_TARGET=} ;;
    fuzz-*) goal=$a ;;
  esac
done
case "$goal" in
  fuzz-list) echo "FuzzStop FuzzRun"; exit 0 ;;
  fuzz-one) ;;
  *) echo "stub make: unexpected $*" >&2; exit 2 ;;
esac
echo "$pkg $target" >> "$STUB_RAN"
how=""
if [ "$target" = FuzzStop ]; then how=$STUB_STOP; fi
echo "fuzz: elapsed: 0s, gathering baseline coverage: 0/3 completed"
case "$how" in
  early) echo "context deadline exceeded"; exit 1 ;;
  quick) exit 0 ;;
  late) echo "fuzz: elapsed: 1s, execs: 90 (90/sec), new interesting: 0 (total: 3)"; echo "context deadline exceeded"; exit 1 ;;
  slowbuild) sleep 2; echo "context deadline exceeded"; exit 1 ;;
  minutes) echo "fuzz: elapsed: 1m0s, execs: 90 (2/sec), new interesting: 0 (total: 3)"; exit 0 ;;
  crash) echo "Failing input written to testdata/fuzz/FuzzStop/0"; exit 1 ;;
esac
echo "fuzz: elapsed: 1s, execs: 90 (90/sec), new interesting: 0 (total: 3)"
`

// fuzzStepScript returns the run script of the nightly's fuzz step.
func fuzzStepScript(t *testing.T) string {
	t.Helper()
	for _, j := range readConsensusNightly(t).Jobs {
		for _, st := range j.Steps {
			if runsMarkers(st.Run, fuzzSuite.markers) {
				return st.Run
			}
		}
	}
	t.Fatal("no step runs " + fuzzSuite.name)
	return ""
}

// TestConsensusNightly_FuzzStepFailsOnIncompleteFuzzing runs the nightly's
// fuzz step with make stubbed and FUZZ_TIME=1s: a target that stops before
// its time is up keeps no other target from running, and the step fails; a
// target that ran its full time passes, even when it ends on the deadline.
func TestConsensusNightly_FuzzStepFailsOnIncompleteFuzzing(t *testing.T) {
	t.Parallel()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	script := fuzzStepScript(t)
	pkgs := nightlyFuzzPackages
	for _, c := range []struct {
		stop   string
		passes bool
	}{
		{"", true},
		{"late", true},
		{"minutes", true},
		{"early", false},
		{"quick", false},
		// The wall clock counts the build; only the test's own count is
		// fuzzing time.
		{"slowbuild", false},
		{"crash", false},
	} {
		t.Run("FuzzStop="+c.stop, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			if err := os.Mkdir(bin, 0o755); err != nil {
				t.Fatal(err)
			}
			writeFile(t, filepath.Join(bin, "make"), fuzzStepStubMake, 0o755)
			// The step lists new failing inputs with git, in the checkout.
			if out, err := exec.CommandContext(t.Context(), "git", "init", "-q", dir).CombinedOutput(); err != nil {
				t.Fatalf("git init: %v\n%s", err, out)
			}
			ran := filepath.Join(dir, "ran")
			cmd := exec.CommandContext(t.Context(), bash, "-e", "-c", script) // #nosec G204 -- the workflow's own step
			cmd.Dir = dir
			cmd.Env = append(os.Environ(),
				"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"FUZZ_TIME=1s",
				"STUB_STOP="+c.stop,
				"STUB_RAN="+ran,
				"RUNNER_TEMP="+dir,
				"GITHUB_STEP_SUMMARY="+filepath.Join(dir, "summary"),
			)
			out, err := cmd.CombinedOutput()
			if c.passes != (err == nil) {
				t.Fatalf("passes=%v, want %v (err %v); output:\n%s", err == nil, c.passes, err, out)
			}
			b, _ := os.ReadFile(ran)
			for _, p := range pkgs {
				for _, target := range []string{"FuzzStop", "FuzzRun"} {
					if !strings.Contains(string(b), p+" "+target+"\n") {
						t.Errorf("%s %s did not run; ran:\n%s\noutput:\n%s", p, target, b, out)
					}
				}
			}
			if !c.passes && !strings.Contains(string(out), "::error::") {
				t.Errorf("a failed step printed no error annotation; output:\n%s", out)
			}
		})
	}
}

// nightlyStubTool stands in for go or make when a seeded step runs in a test:
// it prints $STUB_OUT and exits with $STUB_RC.
const nightlyStubTool = `#!/usr/bin/env bash
printf '%s' "$STUB_OUT"
exit "${STUB_RC:-0}"
`

// nightlyStepRun is what one step script did under stub tools.
type nightlyStepRun struct {
	out    string
	passed bool
	seeds  string // the seeds= the step wrote to GITHUB_OUTPUT
}

// runNightlyStep runs the real script of step id in job with bash -e -c, as
// the runner starts a step that sets no shell, with the named stub tools first on PATH and env added to the environment.
func runNightlyStep(t *testing.T, job, id string, stubs map[string]string, env ...string) nightlyStepRun {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	script := ""
	for _, st := range readConsensusNightly(t).Jobs[job].Steps {
		if st.ID == id {
			script = st.Run
		}
	}
	if script == "" {
		t.Fatalf("job %s has no step with id %s", job, id)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range stubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte(body), 0o755); err != nil { // #nosec G306 -- a test stub that must run
			t.Fatal(err)
		}
	}
	output := filepath.Join(dir, "output")
	cmd := exec.CommandContext(t.Context(), bash, "-e", "-c", script) // #nosec G204 -- the workflow's own step
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(),
		"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
		"RUNNER_TEMP="+dir,
		"GITHUB_OUTPUT="+output,
		"GITHUB_STEP_SUMMARY="+filepath.Join(dir, "summary"),
	), env...)
	out, err := cmd.CombinedOutput()
	r := nightlyStepRun{out: string(out), passed: err == nil}
	b, _ := os.ReadFile(output)
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "seeds="); ok {
			r.seeds = v
		}
	}
	return r
}

// TestConsensusNightly_FixedSeedReachesTheIssue: a fixed seed of the
// pull-request run that fails goes to cluster-sim's seeds output, and the
// failure issue's comment names it with the command that reruns it.
func TestConsensusNightly_FixedSeedReachesTheIssue(t *testing.T) {
	stubs := map[string]string{"go": nightlyStubTool}
	// Output as go test -v prints it (go1.27): a subtest's --- line comes
	// when its parent ends, so a run that times out in TestClusterSim_KnownSeeds
	// prints none for its seeds, and its panic lists the tests running.
	const (
		simRun = "=== RUN   TestClusterSim_KnownSeeds\n=== RUN   TestClusterSim_KnownSeeds/seed=1\n=== RUN   TestClusterSim_KnownSeeds/seed=2\n"
		// A finished test whose seed 7 failed.
		simOtherFailed = "=== RUN   TestClusterSim_Other\n=== RUN   TestClusterSim_Other/seed=7\n    cluster_sim_test.go:9: seed=7: two leaders\n--- FAIL: TestClusterSim_Other (0.10s)\n    --- FAIL: TestClusterSim_Other/seed=7 (0.10s)\n"
		simTimeout     = "panic: test timed out after 15m0s\n\trunning tests:\n\t\tTestClusterSim_KnownSeeds (15m0s)\n\t\tTestClusterSim_KnownSeeds/seed=2 (14m59s)\n\ngoroutine 9 [running]:\ntesting.(*M).startAlarm.func1()\n\t/usr/local/go/src/testing/testing.go:2961 +0x34a\nFAIL\tgithub.com/x/pkg/internal/raft\t900.01s\nFAIL\n"
		simPassed      = "--- PASS: TestClusterSim_KnownSeeds (0.20s)\n    --- PASS: TestClusterSim_KnownSeeds/seed=1 (0.10s)\n    --- PASS: TestClusterSim_KnownSeeds/seed=2 (0.10s)\nPASS\nok  \tgithub.com/x/pkg/internal/raft\t0.3s\n"
	)
	for _, c := range []struct {
		name, out, rc string
		passes        bool
		seeds         string
	}{
		{"a failing fixed seed", "--- FAIL: TestClusterSim_KnownSeeds (0.50s)\n    --- FAIL: TestClusterSim_KnownSeeds/seed=1459 (0.10s)\n        cluster_sim_test.go:9: seed=1459 mode=gated step=12: two leaders\nFAIL\n", "1", false, "TestClusterSim_KnownSeeds/seed=1459"},
		{"a failure with no seed", "--- FAIL: TestClusterSim_InvariantReportsDivergentPrefix (0.00s)\nFAIL\n", "1", false, ""},
		// A run that times out prints no --- line for the subtest it was in.
		{"a timed-out seed", simRun + simTimeout, "2", false, "TestClusterSim_KnownSeeds/seed=2"},
		{"a failed and a timed-out seed", simOtherFailed + simRun + simTimeout, "2", false, "TestClusterSim_Other/seed=7 TestClusterSim_KnownSeeds/seed=2"},
		{"no failure, verbose", simRun + simPassed, "0", true, ""},
		{"no failure", "ok  \tgithub.com/x/pkg/internal/raft\t1.2s\n", "0", true, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := runNightlyStep(t, "cluster-sim", "fixed", stubs, "STUB_OUT="+c.out, "STUB_RC="+c.rc)
			if r.passed != c.passes || r.seeds != c.seeds {
				t.Fatalf("passed=%v seeds=%q, want %v %q; output:\n%s", r.passed, r.seeds, c.passes, c.seeds, r.out)
			}
			// Each seed's rerun command once; the job log without the
			// verbose run's RUN and PASS lines.
			for _, seed := range strings.Fields(c.seeds) {
				test, n, _ := strings.Cut(seed, "/seed=")
				if cmd := "-run '^" + test + "$/^seed=" + n + "$'"; strings.Count(r.out, cmd) != 1 {
					t.Errorf("the output names %q %d times, want once:\n%s", cmd, strings.Count(r.out, cmd), r.out)
				}
			}
			if strings.Contains(r.out, "=== RUN") || strings.Contains(r.out, "--- PASS") {
				t.Errorf("the job log shows the verbose lines:\n%s", r.out)
			}
		})
	}
	ref := "steps.fixed.outputs.seeds"
	if got := readConsensusNightly(t).Jobs["cluster-sim"].Outputs["seeds"]; !strings.Contains(got, ref) {
		t.Errorf("cluster-sim's seeds output %q does not take %s", got, ref)
	}

	// The seeds job comments the seed with the command that reruns it.
	dir := t.TempDir()
	body := filepath.Join(dir, "body")
	r := runNightlyStep(t, seedsJob, "", map[string]string{
		"gh": "#!/usr/bin/env bash\ncat >> \"$STUB_BODY\"\n",
		"jq": "#!/usr/bin/env bash\ncase \"$1\" in -rs) cat > /dev/null; echo 7 ;; -n) printf '%s' \"$4\" ;; esac\n",
	}, "STUB_BODY="+body, "SIM_SEEDS=TestClusterSim_KnownSeeds/seed=1459", "FAULT_SEEDS=", "CLUSTERPROOF_SEEDS=1203",
		"CLUSTERPROOF_TIMEOUT=1500s", "REPO=o/r", "WORKFLOW=w", "REF_NAME=main", "RUN_URL=u")
	b, _ := os.ReadFile(body)
	for _, want := range []string{
		`-run '^TestClusterSim_KnownSeeds$/^seed=1459$'`,
		`make test-clusterproof CLUSTERPROOF_TIMEOUT=1500s CLUSTERPROOF_ARGS='-clusterproof.cycles=50 -clusterproof.seed=1203'`,
	} {
		if !r.passed || !strings.Contains(string(b), want) {
			t.Errorf("passed=%v, the comment lacks %q; comment:\n%s\noutput:\n%s", r.passed, want, b, r.out)
		}
	}
}

// TestConsensusNightly_ClusterproofSeedReachesTheIssue runs the clusterproof
// step with a stub make: a failed run fails the step with make's status and
// exports the night's seed, digits only, for the failure issue; a passing
// run exports none. A failed run's harness log is uploaded.
func TestConsensusNightly_ClusterproofSeedReachesTheIssue(t *testing.T) {
	stubs := map[string]string{"make": nightlyStubTool}
	for _, c := range []struct {
		name, rc string
		passes   bool
		seeds    string
	}{
		{"a passing run", "0", true, ""},
		{"a failing run", "2", false, "1203"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := runNightlyStep(t, nightlyClusterproofJob, "run", stubs, "STUB_OUT=--- FAIL: TestClusterproof\n", "STUB_RC="+c.rc,
				"RUN_ID=12", "RUN_ATTEMPT=3", "CLUSTERPROOF_TIMEOUT=1500s")
			if r.passed != c.passes || r.seeds != c.seeds {
				t.Fatalf("passed=%v seeds=%q, want %v %q; output:\n%s", r.passed, r.seeds, c.passes, c.seeds, r.out)
			}
			if r.seeds != "" && !regexp.MustCompile(`^[0-9]+$`).MatchString(r.seeds) {
				t.Errorf("seeds %q is not one seed of digits", r.seeds)
			}
		})
	}
	j := readConsensusNightly(t).Jobs[nightlyClusterproofJob]
	if got := j.Outputs["seeds"]; !strings.Contains(got, "steps.run.outputs.seeds") {
		t.Errorf("%s's seeds output %q does not take steps.run.outputs.seeds", nightlyClusterproofJob, got)
	}
	uploaded := false
	for _, st := range j.Steps {
		if strings.HasPrefix(st.Uses, "actions/upload-artifact@") && strings.Contains(st.With["path"], "clusterproof.log") && strings.Contains(st.If, "failure") {
			uploaded = true
		}
	}
	if !uploaded {
		t.Errorf("job %s uploads no clusterproof.log when it fails", nightlyClusterproofJob)
	}
}

// TestConsensusNightly_CrashedCaseSeedReachesTheIssue: a fault-linearizability
// run that crashes or times out exports the seed of the case it was running,
// which printed no result line, whether or not an earlier case failed, and
// never the seed of a case that ended.
func TestConsensusNightly_CrashedCaseSeedReachesTheIssue(t *testing.T) {
	const (
		runA  = "=== RUN   TestLinA\n    a_test.go:1: netfault seed 11 (replay with QUICRAFT_FAULT_SEED=11)\n"
		runB  = "=== RUN   TestLinB\n    b_test.go:1: netfault seed 22 (replay with QUICRAFT_FAULT_SEED=22)\n"
		crash = "panic: test timed out after 30m0s\n"
	)
	stubs := map[string]string{"make": nightlyStubTool}
	for _, c := range []struct {
		name, out, rc string
		passes        bool
		seeds         string
	}{
		{"a crash with no earlier failure", runA + "--- PASS: TestLinA (1.00s)\n" + runB + crash, "2", false, "TestLinB=22"},
		{"a crash after an earlier failure", runA + "--- FAIL: TestLinA (1.00s)\n" + runB + crash, "2", false, "TestLinA=11 TestLinB=22"},
		{"a failure and no crash", runA + "--- FAIL: TestLinA (1.00s)\n" + runB + "--- PASS: TestLinB (1.00s)\nFAIL\n", "1", false, "TestLinA=11"},
		{"no failure", runA + "--- PASS: TestLinA (1.00s)\nPASS\n", "0", true, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := runNightlyStep(t, "fault-linearizability", "run", stubs, "STUB_OUT="+c.out, "STUB_RC="+c.rc)
			if r.passed != c.passes || r.seeds != c.seeds {
				t.Fatalf("passed=%v seeds=%q, want %v %q; output:\n%s", r.passed, r.seeds, c.passes, c.seeds, r.out)
			}
		})
	}
}
