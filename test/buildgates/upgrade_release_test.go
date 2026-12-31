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
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// releaseStep is the part of a release-gates.yml step the release upgrade gate
// reads.
type releaseStep struct {
	Uses            string            `yaml:"uses"`
	With            map[string]any    `yaml:"with"`
	Env             map[string]string `yaml:"env"`
	Run             string            `yaml:"run"`
	If              string            `yaml:"if"`
	ContinueOnError any               `yaml:"continue-on-error"`
	Shell           string            `yaml:"shell"`
}

// releaseDefaults is the defaults block of a release-gates.yml workflow or job.
type releaseDefaults struct {
	Run struct {
		Shell string `yaml:"shell"`
	} `yaml:"run"`
}

// releaseJob is the part of a release-gates.yml job the release upgrade gate reads.
type releaseJob struct {
	If              string          `yaml:"if"`
	ContinueOnError any             `yaml:"continue-on-error"`
	Defaults        releaseDefaults `yaml:"defaults"`
	Steps           []releaseStep   `yaml:"steps"`
}

// releaseWorkflow is the part of release-gates.yml the release upgrade gate reads.
type releaseWorkflow struct {
	Defaults releaseDefaults       `yaml:"defaults"`
	Jobs     map[string]releaseJob `yaml:"jobs"`
}

// bashShell reports whether a shell: value runs a step under bash -e: unset
// (the runner's default) or bash (which adds -o pipefail), nothing else, so a
// failing command fails the step (#1537).
func bashShell(shell string) bool {
	return shell == "" || shell == "bash"
}

// upgradeSelectorLine is the line of the upgrade step that names the
// preceding candidate from the tag being released.
const upgradeSelectorLine = `UPGRADE_FROM="$(test/upgrade/previous-candidate.sh "$TAG" "$SHA")"`

// TestReleaseUpgradeJobSeesEveryTag: release-gates.yml's upgrade job, whose step
// names the preceding candidate with test/upgrade/previous-candidate.sh
// (TestReleasePublishNeedsUpgrade), always runs, so Publish is never skipped
// with it, checks out the full history and every tag the selector reads
// without persisting a credential, and runs make test-upgrade from the named
// candidate in a fail-fast step that no continue-on-error can turn green
// (docs/SPEC.md rolling-upgrade-proof, #1537).
func TestReleaseUpgradeJobSeesEveryTag(t *testing.T) {
	var wf releaseWorkflow
	if err := yaml.Unmarshal(readWorkflow(t, "release-gates.yml"), &wf); err != nil {
		t.Fatalf("parse release-gates.yml: %v", err)
	}
	job, ok := wf.Jobs["upgrade"]
	if !ok {
		t.Fatalf("release-gates.yml has no upgrade job")
	}
	if !bashShell(wf.Defaults.Run.Shell) {
		t.Errorf("release-gates.yml has defaults.run.shell: %q; the upgrade step must run under bash", wf.Defaults.Run.Shell)
	}
	for _, p := range upgradeJobProblems(job) {
		t.Error(p)
	}
}

// upgradeJobProblems lists every way job falls short of the release upgrade
// gate; none means the job always runs, sees every tag and fails the release
// when the upgrade from the preceding candidate fails (#1537).
func upgradeJobProblems(job releaseJob) []string {
	var problems []string
	if job.If != "" {
		problems = append(problems, fmt.Sprintf("the upgrade job has if: %q; a skipped job would skip Publish, so the job always runs and its test step decides", job.If))
	}
	if job.ContinueOnError != nil {
		problems = append(problems, fmt.Sprintf("the upgrade job has continue-on-error: %v; a failed upgrade must fail the job", job.ContinueOnError))
	}
	if !bashShell(job.Defaults.Run.Shell) {
		problems = append(problems, fmt.Sprintf("the upgrade job has defaults.run.shell: %q; the upgrade step must run under bash", job.Defaults.Run.Shell))
	}
	var full, named bool
	for _, s := range job.Steps {
		if strings.HasPrefix(s.Uses, "actions/checkout@") {
			persist, set := s.With["persist-credentials"].(bool)
			full = fullFetchDepth(s.With["fetch-depth"]) && set && !persist
			continue
		}
		lines := runLines(s.Run)
		sel := indexOfLine(lines, upgradeSelectorLine)
		if sel < 0 {
			continue
		}
		named = true
		// The tag may not exist yet (release-on-push.yml), so the step names
		// the commit as well.
		for name, want := range map[string]string{"TAG": "v${{ inputs.version }}", "SHA": "${{ inputs.sha }}"} {
			if s.Env[name] != want {
				problems = append(problems, fmt.Sprintf("the upgrade step does not set %s: %s", name, want))
			}
		}
		if s.ContinueOnError != nil {
			problems = append(problems, fmt.Sprintf("the upgrade step has continue-on-error: %v; a failed upgrade must fail the step", s.ContinueOnError))
		}
		if s.If != "" {
			problems = append(problems, fmt.Sprintf("the upgrade step has if: %q; a skipped step passes the job without running the test", s.If))
		}
		if !bashShell(s.Shell) {
			problems = append(problems, fmt.Sprintf("the upgrade step has shell: %q; it must run under bash", s.Shell))
		}
		set := indexOfLine(lines, "set -euo pipefail")
		if set < 0 || set > sel {
			problems = append(problems, "the upgrade step does not start with set -euo pipefail before the selector line")
		}
		export := indexOfLine(lines, "export UPGRADE_FROM")
		if export < sel {
			problems = append(problems, "the upgrade step does not export UPGRADE_FROM after the selector line")
		}
		run := indexOfLine(lines, "make test-upgrade")
		if run < 0 || export < 0 || run < export {
			problems = append(problems, "the upgrade step does not run make test-upgrade after export UPGRADE_FROM")
		}
		if run >= 0 && run != len(lines)-1 {
			problems = append(problems, fmt.Sprintf("the upgrade step runs %q after make test-upgrade; make test-upgrade must be its last line, so its status is the step's", lines[run+1]))
		}
		if set >= 0 && run > set {
			for _, l := range lines[set+1 : run] {
				if strings.HasPrefix(l, "set +") || strings.HasPrefix(l, "trap") || strings.HasPrefix(l, "shopt") {
					problems = append(problems, fmt.Sprintf("the upgrade step runs %q between set -euo pipefail and make test-upgrade; nothing may weaken fail-fast before the test", l))
				}
			}
		}
	}
	if !full {
		problems = append(problems, "the upgrade job's checkout does not fetch the full history and tags (fetch-depth: 0) without persisting credentials")
	}
	if !named {
		problems = append(problems, "the upgrade job has no step naming the preceding candidate with "+upgradeSelectorLine)
	}
	return problems
}

// runLines splits a run script into trimmed lines, dropping blanks and
// comments, so a commented-out command does not satisfy the gate.
func runLines(run string) []string {
	var lines []string
	for _, l := range strings.Split(run, "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		lines = append(lines, l)
	}
	return lines
}

// indexOfLine returns the index of the first line equal to want, or -1.
func indexOfLine(lines []string, want string) int {
	for i, l := range lines {
		if l == want {
			return i
		}
	}
	return -1
}

// TestUpgradeJobProblems: the gate passes the release upgrade job as written
// and fails it when make test-upgrade, the export or fail-fast is missing,
// or continue-on-error or an if: condition is set on the job or the step,
// and when the step runs under a shell other than bash, weakens fail-fast
// (set +, trap, shopt) before make test-upgrade or runs anything after it.
func TestUpgradeJobProblems(t *testing.T) {
	const checkout = `
    - uses: actions/checkout@0000000000000000000000000000000000000000
      with:
        fetch-depth: 0
        persist-credentials: false
`
	const good = `set -euo pipefail
UPGRADE_FROM="$(test/upgrade/previous-candidate.sh "$TAG" "$SHA")"
if [ -z "$UPGRADE_FROM" ]; then
  exit 0
fi
export UPGRADE_FROM
make test-upgrade
`
	step := func(run, extra string) string {
		var b strings.Builder
		b.WriteString("    - name: upgrade\n")
		b.WriteString(extra)
		b.WriteString("      env:\n        TAG: v${{ inputs.version }}\n        SHA: ${{ inputs.sha }}\n      run: |\n")
		for _, l := range strings.Split(strings.TrimRight(run, "\n"), "\n") {
			b.WriteString("        " + l + "\n")
		}
		return b.String()
	}
	drop := func(line string) string {
		return strings.Replace(good, line+"\n", "", 1)
	}
	for _, tc := range []struct {
		name string
		yaml string
		pass bool
	}{
		{"as written", "steps:" + checkout + step(good, ""), true},
		{"no make test-upgrade", "steps:" + checkout + step(drop("make test-upgrade"), ""), false},
		{"make test-upgrade commented out", "steps:" + checkout + step(strings.Replace(good, "make test-upgrade", "# make test-upgrade", 1), ""), false},
		{"make test-upgrade before the export", "steps:" + checkout + step(strings.Replace(drop("make test-upgrade"), "export UPGRADE_FROM", "make test-upgrade\nexport UPGRADE_FROM", 1), ""), false},
		{"no export", "steps:" + checkout + step(drop("export UPGRADE_FROM"), ""), false},
		{"no set -euo pipefail", "steps:" + checkout + step(drop("set -euo pipefail"), ""), false},
		{"weaker set -e", "steps:" + checkout + step(strings.Replace(good, "set -euo pipefail", "set -e", 1), ""), false},
		{"step continue-on-error", "steps:" + checkout + step(good, "      continue-on-error: true\n"), false},
		{"job continue-on-error", "continue-on-error: true\nsteps:" + checkout + step(good, ""), false},
		{"job continue-on-error expression", "continue-on-error: ${{ true }}\nsteps:" + checkout + step(good, ""), false},
		{"no selector", "steps:" + checkout + step(drop(upgradeSelectorLine), ""), false},
		{"job if", "if: false\nsteps:" + checkout + step(good, ""), false},
		{"step if", "steps:" + checkout + step(good, "      if: false\n"), false},
		{"step if expression", "steps:" + checkout + step(good, "      if: ${{ github.event_name == 'push' }}\n"), false},
		{"make test-upgrade || true", "steps:" + checkout + step(strings.Replace(good, "make test-upgrade", "make test-upgrade || true", 1), ""), false},
		{"set +e before make", "steps:" + checkout + step(strings.Replace(good, "make test-upgrade", "set +e\nmake test-upgrade", 1), ""), false},
		{"trap exit 0 ERR", "steps:" + checkout + step(strings.Replace(good, "make test-upgrade", "trap 'exit 0' ERR\nmake test-upgrade", 1), ""), false},
		{"shopt before make", "steps:" + checkout + step(strings.Replace(good, "make test-upgrade", "shopt -u -o errexit\nmake test-upgrade", 1), ""), false},
		{"exit 0 after make", "steps:" + checkout + step(strings.Replace(good, "make test-upgrade", "set +e\nmake test-upgrade\nexit 0", 1), ""), false},
		{"line after make", "steps:" + checkout + step(good+"true\n", ""), false},
		{"shell: sh", "steps:" + checkout + step(good, "      shell: sh\n"), false},
		{"shell: bash", "steps:" + checkout + step(good, "      shell: bash\n"), true},
		{"job defaults shell: sh", "defaults:\n  run:\n    shell: sh\nsteps:" + checkout + step(good, ""), false},
	} {
		var job releaseJob
		if err := yaml.Unmarshal([]byte(tc.yaml), &job); err != nil {
			t.Fatalf("%s: parse: %v\n%s", tc.name, err, tc.yaml)
		}
		problems := upgradeJobProblems(job)
		if pass := len(problems) == 0; pass != tc.pass {
			t.Errorf("%s: gate pass = %v, want %v (problems: %q)", tc.name, pass, tc.pass, problems)
		}
	}
}

// fullFetchDepth reports whether a checkout's fetch-depth value asks for the
// full history: an integer 0 or the string "0", nothing else (#1537).
func fullFetchDepth(v any) bool {
	switch d := v.(type) {
	case int:
		return d == 0
	case string:
		return d == "0"
	}
	return false
}

// TestFullFetchDepth: only fetch-depth 0, quoted or not, is the full
// history; a nonzero depth, quoted or not, or none, fails the gate.
func TestFullFetchDepth(t *testing.T) {
	for _, tc := range []struct {
		yaml string
		want bool
	}{
		{"fetch-depth: 0", true},
		{`fetch-depth: "0"`, true},
		{"fetch-depth: 1", false},
		{`fetch-depth: "1"`, false},
		{`fetch-depth: ""`, false},
		{"fetch-depth: 0.0", false},
		{"fetch-depth: false", false},
		{"other: 0", false},
	} {
		var with map[string]any
		if err := yaml.Unmarshal([]byte(tc.yaml), &with); err != nil {
			t.Fatalf("parse %q: %v", tc.yaml, err)
		}
		if got := fullFetchDepth(with["fetch-depth"]); got != tc.want {
			t.Errorf("%s: full history = %v, want %v", tc.yaml, got, tc.want)
		}
	}
}
