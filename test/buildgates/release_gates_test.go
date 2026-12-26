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
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The release gates are ci.yml's gates run on the released commit (#1202): every
// package with a fuzz target is fuzzed on it, and the process-crash
// suites (test/clusterproof and test/durable) run on it before anything is
// built or published.

// processCrashJob is the release-gates.yml job that runs the process-crash suites.
const processCrashJob = "process-crash"

// releaseGateJobsAfterGates are the release-gates.yml jobs that must wait for
// every other gate.
var releaseGateJobsAfterGates = []string{"build-test"}

var fuzzFuncPattern = regexp.MustCompile(`(?m)^func Fuzz\w*\(`)

// fuzzPackagesInTree returns, as ./-relative package paths, every directory of
// the root module whose _test.go files declare a func Fuzz target.
func fuzzPackagesInTree(t *testing.T) []string {
	t.Helper()
	root := filepath.Join("..", "..")
	seen := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		name := d.Name()
		if d.IsDir() {
			if path == root {
				return nil
			}
			if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") ||
				name == "testdata" || name == "vendor" || name == "node_modules" {
				return filepath.SkipDir
			}
			if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
				return filepath.SkipDir // another module
			}
			return nil
		}
		if !strings.HasSuffix(name, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if fuzzFuncPattern.Match(raw) {
			rel, err := filepath.Rel(root, filepath.Dir(path))
			if err != nil {
				return err
			}
			seen["./"+filepath.ToSlash(rel)] = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk the tree for fuzz targets: %v", err)
	}
	var pkgs []string
	for p := range seen {
		pkgs = append(pkgs, p)
	}
	sort.Strings(pkgs)
	if len(pkgs) < 10 {
		t.Fatalf("found %d fuzz packages (%v); discovery has broken", len(pkgs), pkgs)
	}
	return pkgs
}

// makeVariable returns the words of a Makefile `name ?=` or `name :=`
// assignment, continuation lines included; ok is false when there is none.
func makeVariable(makefile, name string) (words []string, ok bool) {
	lines := strings.Split(makefile, "\n")
	for i, line := range lines {
		rest, found := strings.CutPrefix(line, name)
		if !found {
			continue
		}
		rest = strings.TrimLeft(rest, " \t")
		var value string
		for _, op := range []string{"?=", ":=", "="} {
			if v, cut := strings.CutPrefix(rest, op); cut {
				value, found = v, true
				break
			}
			found = false
		}
		if !found {
			continue
		}
		for strings.HasSuffix(strings.TrimSpace(value), `\`) && i+1 < len(lines) {
			value = strings.TrimSuffix(strings.TrimSpace(value), `\`) + " " + lines[i+1]
			i++
		}
		return strings.Fields(value), true
	}
	return nil, false
}

// makeTargetLines returns the prerequisites and the recipe lines of a Makefile
// target; ok is false when there is no such target.
func makeTargetLines(makefile, name string) (prereqs, recipe []string, ok bool) {
	lines := strings.Split(makefile, "\n")
	for i, line := range lines {
		rest, found := strings.CutPrefix(line, name+":")
		if !found || strings.HasPrefix(rest, "=") {
			continue
		}
		deps := rest
		for strings.HasSuffix(strings.TrimSpace(deps), `\`) && i+1 < len(lines) {
			deps = strings.TrimSuffix(strings.TrimSpace(deps), `\`) + " " + lines[i+1]
			i++
		}
		for _, l := range lines[i+1:] {
			if !strings.HasPrefix(l, "\t") {
				break
			}
			recipe = append(recipe, strings.TrimSpace(l))
		}
		return strings.Fields(deps), recipe, true
	}
	return nil, nil, false
}

// gatesJob is the part of a release-gates.yml job these tests read.
type gatesJob struct {
	Needs           yaml.Node         `yaml:"needs"`
	If              string            `yaml:"if"`
	ContinueOnError any               `yaml:"continue-on-error"`
	Defaults        releaseDefaults   `yaml:"defaults"`
	Env             map[string]string `yaml:"env"`
	Strategy        struct {
		Matrix struct {
			Package []string `yaml:"package"`
		} `yaml:"matrix"`
	} `yaml:"strategy"`
	Steps []releaseStep `yaml:"steps"`
}

type gatesWorkflow struct {
	Defaults releaseDefaults     `yaml:"defaults"`
	Env      map[string]string   `yaml:"env"`
	Jobs     map[string]gatesJob `yaml:"jobs"`
}

func parseGatesWorkflow(body string) (gatesWorkflow, error) {
	var wf gatesWorkflow
	err := yaml.Unmarshal([]byte(body), &wf)
	return wf, err
}

// gateNeeds returns a job's needs whether written as one name or a list.
func gateNeeds(j gatesJob) []string {
	switch j.Needs.Kind {
	case yaml.ScalarNode:
		return []string{j.Needs.Value}
	case yaml.SequenceNode:
		var out []string
		for _, n := range j.Needs.Content {
			out = append(out, n.Value)
		}
		return out
	}
	return nil
}

var fuzzPkgCall = regexp.MustCompile(`\$\(call fuzz-pkg,\s*([^)\s]+)\s*\)`)

// fuzzMatrix returns the package matrix of the fuzz job of a workflow.
func fuzzMatrix(name, workflow string) ([]string, []string) {
	wf, err := parseGatesWorkflow(workflow)
	if err != nil {
		return nil, []string{"parse " + name + ": " + err.Error()}
	}
	job, ok := wf.Jobs["fuzz"]
	if !ok {
		return nil, []string{name + " has no fuzz job"}
	}
	return job.Strategy.Matrix.Package, nil
}

// hasBudget reports whether a shell case arm `<pkg>) <key>=<count>` exists.
func hasBudget(text, pkg, key string) bool {
	return regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(pkg) + `\)\s+` + key + `=\d+ ;;`).MatchString(text)
}

// fuzzGateProblems names every fuzz package that release-gates.yml's or fuzz.yml's
// fuzz matrix, the budgets of either, FUZZ_MUT_PKGS or a fuzz-all target leaves
// out.
func fuzzGateProblems(pkgs []string, releaseYML, fuzzYML, makefile string) []string {
	releaseMatrix, problems := fuzzMatrix("release-gates.yml", releaseYML)
	nightlyMatrix, p := fuzzMatrix("fuzz.yml", fuzzYML)
	problems = append(problems, p...)

	mutPkgs, ok := makeVariable(makefile, "FUZZ_MUT_PKGS")
	if !ok {
		problems = append(problems, "Makefile assigns no FUZZ_MUT_PKGS")
	}

	allDeps, _, ok := makeTargetLines(makefile, "fuzz-all")
	if !ok {
		problems = append(problems, "Makefile has no fuzz-all target")
	}
	inFuzzAll := map[string]bool{}
	for _, dep := range allDeps {
		_, recipe, ok := makeTargetLines(makefile, dep)
		if !ok {
			problems = append(problems, "fuzz-all names "+dep+", which is no target")
			continue
		}
		for _, l := range recipe {
			for _, m := range fuzzPkgCall.FindAllStringSubmatch(l, -1) {
				inFuzzAll[m[1]] = true
			}
		}
	}

	for _, p := range pkgs {
		if !inFuzzAll[p] {
			problems = append(problems, p+" has fuzz targets but no fuzz-<pkg> target in fuzz-all")
		}
		if !slices.Contains(releaseMatrix, p) {
			problems = append(problems, p+" has fuzz targets but is not in release-gates.yml's fuzz matrix")
		}
		if !slices.Contains(nightlyMatrix, p) {
			problems = append(problems, p+" has fuzz targets but is not in fuzz.yml's fuzz matrix")
		}
		if !slices.Contains(mutPkgs, p) {
			problems = append(problems, p+" has fuzz targets but is not in FUZZ_MUT_PKGS")
		}
		if !hasBudget(makefile, p, "base") {
			problems = append(problems, p+" has fuzz targets but no ci-fuzz-mutation budget in the Makefile")
		}
		if !hasBudget(fuzzYML, p, "EXECS") {
			problems = append(problems, p+" has fuzz targets but no EXECS budget in fuzz.yml")
		}
	}
	return problems
}

// TestReleaseGates_FuzzEveryPackage fails if a package with a func Fuzz target
// is missing from release-gates.yml's or fuzz.yml's fuzz matrix, from either one's
// budgets, from FUZZ_MUT_PKGS or from the fuzz-<pkg> targets of fuzz-all: the
// tag would then publish a package whose fuzz targets nothing ran on it.
func TestReleaseGates_FuzzEveryPackage(t *testing.T) {
	pkgs := fuzzPackagesInTree(t)
	files := map[string]string{
		"release-gates.yml": string(readWorkflow(t, "release-gates.yml")),
		"fuzz.yml":          string(readWorkflow(t, "fuzz.yml")),
		"Makefile":          readRepoFile(t, makefilePath),
	}
	problems := func(f map[string]string) []string {
		return fuzzGateProblems(pkgs, f["release-gates.yml"], f["fuzz.yml"], f["Makefile"])
	}

	for _, p := range problems(files) {
		t.Error(p)
	}

	// The check must see a single package dropped from any one place.
	const probe = "./pkg/internal/rsm"
	for _, tc := range []struct {
		name, from, old, new string
	}{
		{"release matrix", "release-gates.yml", "          - " + probe + "\n", ""},
		{"nightly matrix", "fuzz.yml", "          - " + probe + "\n", ""},
		{"nightly budget", "fuzz.yml", probe + ")       EXECS=", "#" + probe + ")       EXECS="},
		{"FUZZ_MUT_PKGS", "Makefile", "./pkg/sm/kv \\\n                 " + probe + "\n", "./pkg/sm/kv\n"},
		{"mutation budget", "Makefile", probe + ")       base=", "#" + probe + ")       base="},
		{"fuzz-all", "Makefile", "fuzz-kv fuzz-rsm\n", "fuzz-kv\n"},
	} {
		if !strings.Contains(files[tc.from], tc.old) {
			t.Errorf("%s: cannot drop %s from %s: %q not found", tc.name, probe, tc.from, tc.old)
			continue
		}
		changed := maps.Clone(files)
		changed[tc.from] = strings.Replace(files[tc.from], tc.old, tc.new, 1)
		if len(problems(changed)) == 0 {
			t.Errorf("%s: dropping %s from %s went unnoticed", tc.name, probe, tc.from)
		}
	}
}

// suiteCommand returns the one command of a crash-suite step's run script,
// or ok false. Continued lines are joined first, with nothing between
// them, as the shell does; the script must then be exactly one non-blank
// line, with no "&&", ";", "|" or "#" in it. A suite
// step is found only when that one command is the suite's command, so a
// commented-out, printed (echo, over one line or several), heredoc-quoted,
// short-circuited, chained or conditional command does not count, and nor
// does one that a line before it (an exit, a "false &&") can skip: the
// script holds nothing but the command.
func suiteCommand(run string) (cmd string, ok bool) {
	var lines []string
	for _, l := range strings.Split(strings.ReplaceAll(run, "\\\n", ""), "\n") {
		if strings.TrimSpace(l) != "" {
			lines = append(lines, strings.TrimSpace(l))
		}
	}
	if len(lines) != 1 || strings.ContainsAny(lines[0], ";|#") || strings.Contains(lines[0], "&&") {
		return "", false
	}
	return lines[0], true
}

// effectiveShell is the shell a step runs under: its own shell, else its
// job's defaults.run.shell, else the workflow's.
func effectiveShell(st releaseStep, job gatesJob, wf gatesWorkflow) string {
	if st.Shell != "" {
		return st.Shell
	}
	if job.Defaults.Run.Shell != "" {
		return job.Defaults.Run.Shell
	}
	return wf.Defaults.Run.Shell
}

// isClusterproofStep reports whether a step runs make test-clusterproof in the
// toolchain image.
func isClusterproofStep(st releaseStep) bool {
	c, ok := suiteCommand(st.Run)
	f := strings.Fields(c)
	return ok && len(f) == 4 && f[0] == "scripts/in-toolchain-image.sh" && f[2] == "make" && f[3] == "test-clusterproof"
}

// isDurableStep reports whether a step runs test/durable through make
// integration-test: its one command must be, word for word, durableRun, the
// command release-gates.yml has. The Makefile chooses the packages by the effective
// IT_PKGS value, so a second IT_PKGS assignment, another assignment form
// (:=, ?=, +=) or a make option such as -n, -q or -t, which runs nothing, is
// not the durable suite although one of its words is the wanted assignment.
func isDurableStep(st releaseStep) bool {
	c, ok := suiteCommand(st.Run)
	return ok && slices.Equal(strings.Fields(c), strings.Fields(durableRun))
}

// mayContinue reports whether a continue-on-error value can let a failure
// through: anything but an absent key or a literal false.
func mayContinue(v any) bool {
	if v == nil {
		return false
	}
	b, ok := v.(bool)
	return !ok || b
}

// swallowsFailure names how a run command could exit 0 although the suite it
// runs failed, or returns "". GitHub's default shell is bash -e without
// pipefail, so a pipe (|| included) hides the suite's status, and so do
// set +e, an exit 0 and a command sent to the background.
func swallowsFailure(run string) string {
	for _, s := range []string{"|", "set +e", "set +o", "exit 0"} {
		if strings.Contains(run, s) {
			return "contains " + strconv.Quote(s)
		}
	}
	if t := strings.TrimSpace(strings.ReplaceAll(run, "&&", "")); strings.Contains(t, "&") {
		return "sends a command to the background"
	}
	return ""
}

// makeEnvVars are the environment variables that change what make runs. make
// reads its options or extra makefiles from the first three: with MAKEFLAGS=-n (or GNUMAKEFLAGS=-n, or a MAKEFILES that
// redefines the target) make prints the suite's commands and exits 0, although
// the step's command is the suite's word for word. IT_CMD is the command
// integration-test runs; the Makefile sets it with ?=, so a value from the
// environment replaces the suite. A variable an earlier step writes to
// $GITHUB_ENV is not seen here.
var makeEnvVars = []string{"MAKEFLAGS", "GNUMAKEFLAGS", "MAKEFILES", "IT_CMD"}

// unconditionalProblems names every way a suite step, or the job holding it,
// could be skipped or pass on the suite's failure: its if, continue-on-error,
// shell (from the step, the job's defaults or the workflow's), run command,
// and a make variable in the env of the step, the job or the workflow.
func unconditionalProblems(what string, st releaseStep, job gatesJob, wf gatesWorkflow) []string {
	var problems []string
	shell := effectiveShell(st, job, wf)
	for _, level := range []struct {
		name string
		env  map[string]string
	}{{"step", st.Env}, {"job", job.Env}, {"workflow", wf.Env}} {
		for _, v := range makeEnvVars {
			if val, ok := level.env[v]; ok {
				problems = append(problems, fmt.Sprintf("%s step has %s=%q in its %s env, so make may run nothing", what, v, val, level.name))
			}
		}
	}
	if st.If != "" {
		problems = append(problems, what+" step runs only if: "+st.If)
	}
	if mayContinue(st.ContinueOnError) {
		problems = append(problems, fmt.Sprintf("%s step has continue-on-error: %v", what, st.ContinueOnError))
	}
	if !bashShell(shell) {
		problems = append(problems, what+" step runs under "+strconv.Quote(shell)+" (from its shell, its job's defaults or the workflow's), not bash, which stops at the first failure")
	}
	if how := swallowsFailure(st.Run); how != "" {
		problems = append(problems, what+" step can pass on a failed suite: its run command "+how)
	}
	return problems
}

// processCrashProblems checks the release gate for the process-crash suites
// and that the build and publish jobs wait for it.
func processCrashProblems(releaseYML string) []string {
	wf, err := parseGatesWorkflow(releaseYML)
	if err != nil {
		return []string{"parse release-gates.yml: " + err.Error()}
	}
	return processCrashWorkflowProblems(wf)
}

// processCrashWorkflowProblems is processCrashProblems on a parsed workflow:
// both suites run in the process-crash job, unconditionally, fail it when they
// fail, and the build and publish jobs need it.
func processCrashWorkflowProblems(wf gatesWorkflow) []string {
	var problems []string
	job, ok := wf.Jobs[processCrashJob]
	if !ok {
		problems = append(problems, "release-gates.yml has no "+processCrashJob+" job")
	} else {
		clusterproof, durable := false, false
		for _, st := range job.Steps {
			if isClusterproofStep(st) {
				clusterproof = true
				problems = append(problems, unconditionalProblems(processCrashJob+": the clusterproof", st, job, wf)...)
			}
			if isDurableStep(st) {
				durable = true
				problems = append(problems, unconditionalProblems(processCrashJob+": the test/durable", st, job, wf)...)
			}
		}
		if !clusterproof {
			problems = append(problems, processCrashJob+" does not run make test-clusterproof in the toolchain image")
		}
		if !durable {
			problems = append(problems, processCrashJob+" does not run test/durable through make integration-test")
		}
		if job.If != "" {
			problems = append(problems, processCrashJob+" runs only if: "+job.If)
		}
		if mayContinue(job.ContinueOnError) {
			problems = append(problems, fmt.Sprintf("%s has continue-on-error: %v", processCrashJob, job.ContinueOnError))
		}
		if !slices.Contains(gateNeeds(job), "validate") {
			problems = append(problems, processCrashJob+" does not need validate")
		}
	}
	for _, after := range releaseGateJobsAfterGates {
		j, ok := wf.Jobs[after]
		if !ok {
			problems = append(problems, "release-gates.yml has no "+after+" job")
			continue
		}
		if !slices.Contains(gateNeeds(j), processCrashJob) {
			problems = append(problems, after+" does not need "+processCrashJob)
		}
	}
	return problems
}

// TestReleaseGates_ProcessCrashSuites fails if the tag can be built or
// published without the process-crash suites having passed on it.
func TestReleaseGates_ProcessCrashSuites(t *testing.T) {
	releaseYML := string(readWorkflow(t, "release-gates.yml"))
	for _, p := range processCrashProblems(releaseYML) {
		t.Error(p)
	}

	needsLine := regexp.MustCompile(`(?m)^    needs: \[.*\]$`)
	for _, after := range releaseGateJobsAfterGates {
		start := strings.Index(releaseYML, "\n  "+after+":\n")
		if start < 0 {
			t.Errorf("release-gates.yml has no %s job to drop a needs entry from", after)
			continue
		}
		loc := needsLine.FindStringIndex(releaseYML[start:])
		if loc == nil {
			t.Errorf("%s has no one-line needs list", after)
			continue
		}
		line := releaseYML[start+loc[0] : start+loc[1]]
		dropped := strings.Replace(line, ", "+processCrashJob, "", 1)
		if dropped == line {
			t.Errorf("%s: %s is not in its needs line %q", after, processCrashJob, line)
			continue
		}
		mutated := releaseYML[:start+loc[0]] + dropped + releaseYML[start+loc[1]:]
		if len(processCrashProblems(mutated)) == 0 {
			t.Errorf("dropping %s from the needs of %s went unnoticed", processCrashJob, after)
		}
	}

	// A parsed copy whose suite step, or whose job, is made conditional or
	// made to pass on a failed suite must be noticed, for each suite.
	for _, tc := range []struct {
		name  string
		alter func(job *gatesJob, st *releaseStep)
	}{
		{"step if", func(_ *gatesJob, st *releaseStep) { st.If = "github.event_name == 'push'" }},
		{"step continue-on-error", func(_ *gatesJob, st *releaseStep) { st.ContinueOnError = true }},
		{"step continue-on-error expression", func(_ *gatesJob, st *releaseStep) { st.ContinueOnError = "${{ github.ref_type == 'tag' }}" }},
		{"step || true", func(_ *gatesJob, st *releaseStep) { st.Run += " || true" }},
		{"step pipe", func(_ *gatesJob, st *releaseStep) { st.Run += " | tee suite.log" }},
		{"step set +e", func(_ *gatesJob, st *releaseStep) { st.Run = "set +e\n" + st.Run }},
		{"step exit 0", func(_ *gatesJob, st *releaseStep) { st.Run += "\nexit 0" }},
		{"step background", func(_ *gatesJob, st *releaseStep) { st.Run += " &" }},
		{"step shell", func(_ *gatesJob, st *releaseStep) { st.Shell = "sh {0}" }},
		{"job if", func(job *gatesJob, _ *releaseStep) { job.If = "github.event_name == 'push'" }},
		{"job continue-on-error", func(job *gatesJob, _ *releaseStep) { job.ContinueOnError = true }},
	} {
		for _, suite := range []struct {
			name string
			is   func(releaseStep) bool
		}{
			{"clusterproof", isClusterproofStep},
			{"test/durable", isDurableStep},
		} {
			wf, err := parseGatesWorkflow(releaseYML)
			if err != nil {
				t.Fatalf("parse release-gates.yml: %v", err)
			}
			job := wf.Jobs[processCrashJob]
			i := slices.IndexFunc(job.Steps, suite.is)
			if i < 0 {
				t.Errorf("%s: release-gates.yml has no %s step to alter", tc.name, suite.name)
				continue
			}
			tc.alter(&job, &job.Steps[i])
			wf.Jobs[processCrashJob] = job
			if len(processCrashWorkflowProblems(wf)) == 0 {
				t.Errorf("%s on the %s step of %s went unnoticed", tc.name, suite.name, processCrashJob)
			}
		}
	}
}

// The commands release-gates.yml's process-crash job runs the two crash suites
// with, as the job has them.
const (
	clusterproofRun = `scripts/in-toolchain-image.sh "$TOOLCHAIN_IMAGE" make test-clusterproof`
	durableRun      = `make integration-test MODULE_ENV_FILE="$RUNNER_TEMP/gomodauth.env" IT_PKGS='./test/durable/...' IT_WALSYNC=0`
)

// TestReleaseGates_CrashSuiteCommands pins that a suite step is found only
// when its script is the suite's command and nothing else (suiteCommand): a
// command that is commented out, printed, quoted in a heredoc,
// short-circuited, chained, run under an if or preceded by a line that can
// skip it does not make the step a suite step, and the workflow check then
// reports the job. The durable command must also match release-gates.yml's word
// for word (isDurableStep).
func TestReleaseGates_CrashSuiteCommands(t *testing.T) {
	wf, err := parseGatesWorkflow(string(readWorkflow(t, "release-gates.yml")))
	if err != nil {
		t.Fatalf("parse release-gates.yml: %v", err)
	}
	for _, want := range []string{clusterproofRun, durableRun} {
		if !slices.ContainsFunc(wf.Jobs[processCrashJob].Steps, func(st releaseStep) bool { return strings.TrimSpace(st.Run) == want }) {
			t.Errorf("release-gates.yml's %s job has no step whose run is %q; update this test's copy", processCrashJob, want)
		}
	}
	type runCase struct {
		name string
		run  string
		want bool
	}
	// replace returns cmd with old replaced by new once, and fails the test
	// when old is not in it, so a case never tests the unchanged command.
	replace := func(name, cmd, old, repl string) string {
		got := strings.Replace(cmd, old, repl, 1)
		if got == cmd {
			t.Errorf("case %s: %q is not in %q, so the case changes nothing", name, old, cmd)
		}
		return got
	}
	for _, suite := range []struct {
		name  string
		cmd   string
		split string // where the "continued over two lines" case breaks the command
		is    func(releaseStep) bool
		extra func(cmd string) []runCase
	}{
		{"clusterproof", clusterproofRun, " make ", isClusterproofStep, nil},
		{"test/durable", durableRun, " IT_PKGS=", isDurableStep, func(cmd string) []runCase {
			return []runCase{
				{"second IT_PKGS", cmd + " IT_PKGS=./pkg/...", false},
				{"IT_PKGS :=", replace("IT_PKGS :=", cmd, "IT_PKGS=", "IT_PKGS:="), false},
				{"IT_PKGS ?=", replace("IT_PKGS ?=", cmd, "IT_PKGS=", "IT_PKGS?="), false},
				{"IT_PKGS +=", replace("IT_PKGS +=", cmd, "IT_PKGS=", "IT_PKGS+="), false},
				{"make -n", replace("make -n", cmd, "make ", "make -n "), false},
				{"make -q", replace("make -q", cmd, "make ", "make -q "), false},
				{"make -t", replace("make -t", cmd, "make ", "make -t "), false},
			}
		}},
	} {
		cases := []runCase{
			{"as release-gates.yml has it", suite.cmd, true},
			{"indented between blank lines", "\n  " + suite.cmd + "\n\n", true},
			{"continued over two lines", replace(suite.name+" continued over two lines", suite.cmd, suite.split, " \\\n  "+strings.TrimPrefix(suite.split, " ")), true},
			{"continued inside a word", replace(suite.name+" continued inside a word", suite.cmd, "make ", "ma\\\nke "), true},
			{"two words joined by a continuation", replace(suite.name+" two words joined by a continuation", suite.cmd, suite.split, "\\\n"+strings.TrimPrefix(suite.split, " ")), false},
			{"after set -euo pipefail", "set -euo pipefail\n" + suite.cmd + "\n", false},
			{"after a one-line if", "if [ -n \"$CI\" ]; then echo ci; fi\n" + suite.cmd, false},
			{"comment", "# " + suite.cmd, false},
			{"trailing comment", suite.cmd + " # suite", false},
			{"echo", "echo " + suite.cmd, false},
			{"multi-line echo", "echo \"\n" + suite.cmd + "\n\"", false},
			{"heredoc", "cat <<'EOF'\n" + suite.cmd + "\nEOF", false},
			{"heredoc with tabs", "cat <<-EOF > plan.txt\n\t" + suite.cmd + "\n\tEOF", false},
			{"false &&", "false && " + suite.cmd, false},
			{"false && at a line end", "false &&\n" + suite.cmd, false},
			{"bare exit before it", "exit\n" + suite.cmd, false},
			{"&& echo ok after it", suite.cmd + " && echo ok", false},
			{"; after it", suite.cmd + "; echo ok", false},
			{"if block", "if [ \"$RUN\" = yes ]; then\n  " + suite.cmd + "\nfi", false},
			{"one-line if", "if [ \"$RUN\" = yes ]; then " + suite.cmd + "; fi", false},
			{"function", "suite() {\n  " + suite.cmd + "\n}", false},
		}
		if suite.extra != nil {
			cases = append(cases, suite.extra(suite.cmd)...)
		}
		for _, tc := range cases {
			if got := suite.is(releaseStep{Run: tc.run}); got != tc.want {
				t.Errorf("%s step, %s: found = %v, want %v (run %q)", suite.name, tc.name, got, tc.want, tc.run)
			}
			if tc.want {
				continue
			}
			// A step that is not found is reported by the workflow check.
			wf, err := parseGatesWorkflow(string(readWorkflow(t, "release-gates.yml")))
			if err != nil {
				t.Fatalf("parse release-gates.yml: %v", err)
			}
			job := wf.Jobs[processCrashJob]
			i := slices.IndexFunc(job.Steps, suite.is)
			if i < 0 {
				t.Fatalf("release-gates.yml has no %s step", suite.name)
			}
			job.Steps[i].Run = tc.run
			wf.Jobs[processCrashJob] = job
			if len(processCrashWorkflowProblems(wf)) == 0 {
				t.Errorf("%s step, %s: the workflow check reported nothing (run %q)", suite.name, tc.name, tc.run)
			}
		}
	}
}

// TestReleaseGates_CrashSuiteShell pins that a suite step is accepted only
// when the shell it runs under, its own, else its job's defaults.run.shell,
// else the workflow's, is bash, which stops at the first failure.
func TestReleaseGates_CrashSuiteShell(t *testing.T) {
	const sh = "sh {0}"
	for _, tc := range []struct {
		name  string
		alter func(wf *gatesWorkflow, job *gatesJob, st *releaseStep)
		ok    bool
	}{
		{"as release-gates.yml has it", func(*gatesWorkflow, *gatesJob, *releaseStep) {}, true},
		{"step shell bash", func(_ *gatesWorkflow, _ *gatesJob, st *releaseStep) { st.Shell = "bash" }, true},
		{"steps bash over job sh", func(_ *gatesWorkflow, job *gatesJob, _ *releaseStep) {
			job.Defaults.Run.Shell = sh
			for i := range job.Steps {
				job.Steps[i].Shell = "bash"
			}
		}, true},
		{"job bash over workflow sh", func(wf *gatesWorkflow, job *gatesJob, _ *releaseStep) {
			wf.Defaults.Run.Shell, job.Defaults.Run.Shell = sh, "bash"
		}, true},
		{"step shell sh", func(_ *gatesWorkflow, _ *gatesJob, st *releaseStep) { st.Shell = sh }, false},
		{"step shell bash without -e", func(_ *gatesWorkflow, _ *gatesJob, st *releaseStep) { st.Shell = "bash {0}" }, false},
		{"job defaults sh", func(_ *gatesWorkflow, job *gatesJob, _ *releaseStep) { job.Defaults.Run.Shell = sh }, false},
		{"workflow defaults sh", func(wf *gatesWorkflow, _ *gatesJob, _ *releaseStep) { wf.Defaults.Run.Shell = sh }, false},
		{"workflow defaults pwsh", func(wf *gatesWorkflow, _ *gatesJob, _ *releaseStep) { wf.Defaults.Run.Shell = "pwsh" }, false},
	} {
		for _, suite := range []struct {
			name string
			is   func(releaseStep) bool
		}{
			{"clusterproof", isClusterproofStep},
			{"test/durable", isDurableStep},
		} {
			wf, err := parseGatesWorkflow(string(readWorkflow(t, "release-gates.yml")))
			if err != nil {
				t.Fatalf("parse release-gates.yml: %v", err)
			}
			job := wf.Jobs[processCrashJob]
			i := slices.IndexFunc(job.Steps, suite.is)
			if i < 0 {
				t.Fatalf("release-gates.yml has no %s step", suite.name)
			}
			tc.alter(&wf, &job, &job.Steps[i])
			wf.Jobs[processCrashJob] = job
			problems := processCrashWorkflowProblems(wf)
			if tc.ok && len(problems) > 0 {
				t.Errorf("%s on the %s step: unexpected problems %q", tc.name, suite.name, problems)
			}
			if !tc.ok && len(problems) == 0 {
				t.Errorf("%s on the %s step went unnoticed", tc.name, suite.name)
			}
		}
	}
}

// TestReleaseGates_CrashSuiteMakeEnv pins that a suite step is reported when
// one of makeEnvVars is set in the env of the step, its job or the workflow:
// with MAKEFLAGS=-n make prints the suite and exits 0, although the step's
// command is the suite's word for word. A variable not in that list passes.
func TestReleaseGates_CrashSuiteMakeEnv(t *testing.T) {
	set := func(env *map[string]string, k, v string) {
		if *env == nil {
			*env = map[string]string{}
		}
		(*env)[k] = v
	}
	type alter func(wf *gatesWorkflow, job *gatesJob, st *releaseStep)
	type envCase struct {
		name  string
		alter alter
		ok    bool
	}
	cases := []envCase{
		{"as release-gates.yml has it", func(*gatesWorkflow, *gatesJob, *releaseStep) {}, true},
		{"other step env", func(_ *gatesWorkflow, _ *gatesJob, st *releaseStep) { set(&st.Env, "GOFLAGS", "-count=1") }, true},
	}
	for _, v := range makeEnvVars {
		cases = append(cases,
			envCase{"step " + v, func(_ *gatesWorkflow, _ *gatesJob, st *releaseStep) { set(&st.Env, v, "-n") }, false},
			envCase{"job " + v, func(_ *gatesWorkflow, job *gatesJob, _ *releaseStep) { set(&job.Env, v, "-n") }, false},
			envCase{"workflow " + v, func(wf *gatesWorkflow, _ *gatesJob, _ *releaseStep) { set(&wf.Env, v, "-n") }, false},
		)
	}
	for _, tc := range cases {
		for _, suite := range []struct {
			name string
			is   func(releaseStep) bool
		}{
			{"clusterproof", isClusterproofStep},
			{"test/durable", isDurableStep},
		} {
			wf, err := parseGatesWorkflow(string(readWorkflow(t, "release-gates.yml")))
			if err != nil {
				t.Fatalf("parse release-gates.yml: %v", err)
			}
			job := wf.Jobs[processCrashJob]
			i := slices.IndexFunc(job.Steps, suite.is)
			if i < 0 {
				t.Fatalf("release-gates.yml has no %s step", suite.name)
			}
			tc.alter(&wf, &job, &job.Steps[i])
			wf.Jobs[processCrashJob] = job
			problems := processCrashWorkflowProblems(wf)
			if tc.ok && len(problems) > 0 {
				t.Errorf("%s on the %s step: unexpected problems %q", tc.name, suite.name, problems)
			}
			if !tc.ok && len(problems) == 0 {
				t.Errorf("%s on the %s step went unnoticed", tc.name, suite.name)
			}
		}
	}
}

// perfGenerateSystems runs make -n perf-generate with the given PERF_SYSTEMS,
// against makefile (a path), and returns the --systems value it would pass.
func perfGenerateSystems(t *testing.T, makefile, systems string) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "make", "--no-print-directory", "-C", root, "-f", makefile, "-n",
		"perf-generate", "PERF_PROFILE=probe", "PERF_SYSTEMS="+systems)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n perf-generate PERF_SYSTEMS=%q: %v\n%s", systems, err, out)
	}
	m := regexp.MustCompile(`perfcompare generate .*--systems=(\S*)(.*)$`).FindStringSubmatch(lastLineWith(string(out), "perfcompare generate"))
	if m == nil {
		t.Fatalf("make -n perf-generate prints no perfcompare generate line:\n%s", out)
	}
	if rest := strings.TrimSpace(m[2]); rest != "" {
		return m[1] + " " + rest
	}
	return m[1]
}

func lastLineWith(out, s string) string {
	lines := strings.Split(out, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.Contains(lines[i], s) {
			return lines[i]
		}
	}
	return ""
}

// TestPerfSystemsIsOneForm fails if PERF_SYSTEMS means one thing to perf-run
// (space-separated positional systems) and another to perf-generate
// (--systems, comma-separated): make perf-all with two systems would then fail
// in its second half.
func TestPerfSystemsIsOneForm(t *testing.T) {
	if _, err := exec.LookPath("make"); err != nil {
		t.Fatalf("make is not on PATH: %v", err)
	}
	mk, err := filepath.Abs(makefilePath)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ systems, want string }{
		{"quicraft dragonboat", "quicraft,dragonboat"},
		{" quicraft  dragonboat openraft ", "quicraft,dragonboat,openraft"},
		{"etcd", "etcd"},
		{"all", "all"},
		{"", ""},
	} {
		if got := perfGenerateSystems(t, mk, tc.systems); got != tc.want {
			t.Errorf("PERF_SYSTEMS=%q: perf-generate passes --systems=%q, want %q", tc.systems, got, tc.want)
		}
	}

	// A copy that passes PERF_SYSTEMS to --systems unconverted must fail.
	makefile := readRepoFile(t, makefilePath)
	_, recipe, ok := makeTargetLines(makefile, "perf-generate")
	if !ok {
		t.Fatal("Makefile has no perf-generate target")
	}
	var gen string
	for _, l := range recipe {
		if strings.Contains(l, "--systems=") {
			gen = l
		}
	}
	i := strings.Index(gen, "--systems=")
	if i < 0 {
		t.Fatal("perf-generate passes no --systems")
	}
	raw := gen[:i] + "--systems=$(PERF_SYSTEMS)"
	if raw == gen {
		t.Fatal("perf-generate passes PERF_SYSTEMS to --systems unconverted")
	}
	copyPath := filepath.Join(t.TempDir(), "Makefile")
	if err := os.WriteFile(copyPath, []byte(strings.Replace(makefile, gen, raw, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := perfGenerateSystems(t, copyPath, "quicraft dragonboat"); got == "quicraft,dragonboat" {
		t.Error("a perf-generate that passes PERF_SYSTEMS unconverted went unnoticed")
	}
}

// perfRemoteStubs are the commands on PATH for TestPerfSystemsIsOneForm_Remote.
// ssh reads its stdin, logs the remote command, reports no perfcompare running
// and a suite that exited 0; go writes a perfcompare that logs its arguments;
// rsync, scp and sleep do nothing. Nothing reaches the network.
var perfRemoteStubs = map[string]string{
	"ssh": `cat > /dev/null
printf '%s\n--\n' "$2" >> "$PERF_STUB_LOG/ssh.log"
case "$2" in
  *pgrep*) exit 1 ;;
  "cat "*bench-run.rc*) echo 0 ;;
esac
exit 0`,
	"go": `out=
while [ $# -gt 0 ]; do
  if [ "$1" = -o ]; then out=$2; fi
  shift
done
[ -n "$out" ] || exit 2
printf '#!/bin/sh\nprintf "%%s\\n" "$*" >> "$PERF_STUB_LOG/perfcompare.log"\n' > "$out"
chmod +x "$out"`,
	"rsync": "exit 0",
	"scp":   "exit 0",
	"sleep": "exit 0",
}

// perfRemoteProblems runs make perf-remote with PERF_SYSTEMS set to two systems,
// from makefile (contents) and with script (contents) as run-remote.sh, against
// the stub commands, and names every way the systems were not passed through
// as one value: positional to the remote perfcompare, joined by commas to
// --systems of the local generate.
func perfRemoteProblems(t *testing.T, makefile, script string) []string {
	t.Helper()
	makeBin, err := exec.LookPath("make")
	if err != nil {
		t.Fatalf("make is not on PATH: %v", err)
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	bin, logs := filepath.Join(tmp, "bin"), filepath.Join(tmp, "log")
	perfDir := filepath.Join(tmp, "repo", "test", "performance")
	for _, d := range []string{bin, logs, perfDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, body := range perfRemoteStubs {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(perfDir, "run-remote.sh"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	mk := filepath.Join(tmp, "Makefile")
	if err := os.WriteFile(mk, []byte(makefile), 0o600); err != nil {
		t.Fatal(err)
	}

	var env []string
	for _, kv := range os.Environ() {
		drop := false
		for _, p := range []string{"PATH=", "GOMODAUTH=", "GIT_CONFIG_", "GOPRIVATE=", "MAKEFLAGS=", "MFLAGS=", "MAKELEVEL=", "PERF_", "REMOTE_DIR=", "BENCH"} {
			if strings.HasPrefix(kv, p) {
				drop = true
			}
		}
		if !drop {
			env = append(env, kv)
		}
	}
	env = append(env, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "PERF_STUB_LOG="+logs)

	cmd := exec.CommandContext(t.Context(), makeBin, "--no-print-directory", "-C", root, "-f", mk, "perf-remote",
		"PERF_DIR="+perfDir, "PERF_HOST=bench@stub.invalid", "PERF_PROFILE=probe",
		"PERF_SYSTEMS=quicraft dragonboat", "MODULE_ENV_FILE="+filepath.Join(tmp, "no-credentials"))
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		return []string{fmt.Sprintf("make perf-remote PERF_SYSTEMS=\"quicraft dragonboat\": %v\n%s", err, out)}
	}

	var problems []string
	sshLog, _ := os.ReadFile(filepath.Join(logs, "ssh.log"))
	if want := `--profile="profiles/probe" quicraft dragonboat;`; !strings.Contains(string(sshLog), want) {
		problems = append(problems, "the remote perfcompare run is not given the two systems as arguments ("+want+"); ssh was asked:\n"+string(sshLog))
	}
	pcLog, _ := os.ReadFile(filepath.Join(logs, "perfcompare.log"))
	want := "generate --profile=profiles/probe --systems=quicraft,dragonboat"
	if !slices.Contains(strings.Split(strings.TrimSpace(string(pcLog)), "\n"), want) {
		problems = append(problems, "the local generate is not run as "+strconv.Quote(want)+"; perfcompare ran as:\n"+string(pcLog))
	}
	return problems
}

// TestPerfSystemsIsOneForm_Remote fails if make perf-remote with two
// space-separated systems does not reach the bench host as two arguments and
// the local generate as --systems=a,b: the Makefile must quote PERF_SYSTEMS
// into run-remote.sh's environment, and run-remote.sh must join it with commas.
func TestPerfSystemsIsOneForm_Remote(t *testing.T) {
	const scriptPath = "../../test/performance/run-remote.sh"
	makefile := readRepoFile(t, makefilePath)
	script := readRepoFile(t, scriptPath)
	for _, p := range perfRemoteProblems(t, makefile, script) {
		t.Error(p)
	}

	for _, tc := range []struct {
		name, in, old, new string
	}{
		{"unquoted in perf-remote", "Makefile", "PERF_SYSTEMS='$(PERF_SYSTEMS)'", "PERF_SYSTEMS=$(PERF_SYSTEMS)"},
		{"unconverted in run-remote.sh", "run-remote.sh", "systems=$(echo $PERF_SYSTEMS | tr ' ' ',')", `systems="$PERF_SYSTEMS"`},
	} {
		mf, sc := makefile, script
		target := &mf
		if tc.in == "run-remote.sh" {
			target = &sc
		}
		if !strings.Contains(*target, tc.old) {
			t.Errorf("%s: %q not found", tc.name, tc.old)
			continue
		}
		*target = strings.Replace(*target, tc.old, tc.new, 1)
		if len(perfRemoteProblems(t, mf, sc)) == 0 {
			t.Errorf("PERF_SYSTEMS %s went unnoticed", tc.name)
		}
	}
}
