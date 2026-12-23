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
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The release gates are ci.yml's gates run on the tagged tree (#1202): every
// package with a fuzz target is fuzzed on the tag, and the process-crash
// suites (test/clusterproof and test/durable) run on it before anything is
// built or published.

// processCrashJob is the release.yml job that runs the process-crash suites.
const processCrashJob = "process-crash"

// releaseGateJobsAfterGates are the release.yml jobs that must wait for every
// gate: the build and the job that publishes what it built.
var releaseGateJobsAfterGates = []string{"release-build", "release"}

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

// gatesJob is the part of a release.yml job these tests read.
type gatesJob struct {
	Needs    yaml.Node `yaml:"needs"`
	Strategy struct {
		Matrix struct {
			Package []string `yaml:"package"`
		} `yaml:"matrix"`
	} `yaml:"strategy"`
	Steps []releaseStep `yaml:"steps"`
}

type gatesWorkflow struct {
	Jobs map[string]gatesJob `yaml:"jobs"`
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

// fuzzGateProblems names every fuzz package that release.yml's or fuzz.yml's
// fuzz matrix, the budgets of either, FUZZ_MUT_PKGS or a fuzz-all target leaves
// out.
func fuzzGateProblems(pkgs []string, releaseYML, fuzzYML, makefile string) []string {
	releaseMatrix, problems := fuzzMatrix("release.yml", releaseYML)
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
			problems = append(problems, p+" has fuzz targets but is not in release.yml's fuzz matrix")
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
// is missing from release.yml's or fuzz.yml's fuzz matrix, from either one's
// budgets, from FUZZ_MUT_PKGS or from the fuzz-<pkg> targets of fuzz-all: the
// tag would then publish a package whose fuzz targets nothing ran on it.
func TestReleaseGates_FuzzEveryPackage(t *testing.T) {
	pkgs := fuzzPackagesInTree(t)
	files := map[string]string{
		"release.yml": string(readWorkflow(t, "release.yml")),
		"fuzz.yml":    string(readWorkflow(t, "fuzz.yml")),
		"Makefile":    readRepoFile(t, makefilePath),
	}
	problems := func(f map[string]string) []string {
		return fuzzGateProblems(pkgs, f["release.yml"], f["fuzz.yml"], f["Makefile"])
	}

	for _, p := range problems(files) {
		t.Error(p)
	}

	// The check must see a single package dropped from any one place.
	const probe = "./pkg/internal/rsm"
	for _, tc := range []struct {
		name, from, old, new string
	}{
		{"release matrix", "release.yml", "          - " + probe + "\n", ""},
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

// processCrashProblems checks the release gate for the process-crash suites
// and that the build and publish jobs wait for it.
func processCrashProblems(releaseYML string) []string {
	wf, err := parseGatesWorkflow(releaseYML)
	if err != nil {
		return []string{"parse release.yml: " + err.Error()}
	}
	var problems []string
	job, ok := wf.Jobs[processCrashJob]
	if !ok {
		problems = append(problems, "release.yml has no "+processCrashJob+" job")
	} else {
		clusterproof, durable := false, false
		for _, st := range job.Steps {
			if strings.Contains(st.Run, "scripts/in-toolchain-image.sh") && strings.Contains(st.Run, "make test-clusterproof") {
				clusterproof = true
			}
			if strings.Contains(st.Run, "make integration-test ") && strings.Contains(st.Run, "./test/durable/...") {
				durable = true
			}
		}
		if !clusterproof {
			problems = append(problems, processCrashJob+" does not run make test-clusterproof in the toolchain image")
		}
		if !durable {
			problems = append(problems, processCrashJob+" does not run test/durable through make integration-test")
		}
		if !slices.Contains(gateNeeds(job), "validate") {
			problems = append(problems, processCrashJob+" does not need validate")
		}
	}
	for _, after := range releaseGateJobsAfterGates {
		j, ok := wf.Jobs[after]
		if !ok {
			problems = append(problems, "release.yml has no "+after+" job")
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
	releaseYML := string(readWorkflow(t, "release.yml"))
	for _, p := range processCrashProblems(releaseYML) {
		t.Error(p)
	}

	needsLine := regexp.MustCompile(`(?m)^    needs: \[.*\]$`)
	for _, after := range releaseGateJobsAfterGates {
		start := strings.Index(releaseYML, "\n  "+after+":\n")
		if start < 0 {
			t.Errorf("release.yml has no %s job to drop a needs entry from", after)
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
