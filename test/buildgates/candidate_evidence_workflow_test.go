// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// candidateEvidenceFile runs a candidate's long fault run (docs/plans/1466.md
// slice 5).
const candidateEvidenceFile = "candidate-evidence.yml"

// The steps whose scripts these tests run.
const (
	evidenceTagStep  = "Require a tag vX.Y.Z-rc.N and a first attempt"
	evidenceRunStep  = "make candidate-evidence"
	evidenceJoinStep = "Join the jobs into the record"
)

type evidenceStep struct {
	nightlyStep    `yaml:",inline"`
	TimeoutMinutes int `yaml:"timeout-minutes"`
}

type evidenceWorkflowJob struct {
	Needs           yaml.Node         `yaml:"needs"`
	If              string            `yaml:"if"`
	RunsOn          string            `yaml:"runs-on"`
	TimeoutMinutes  int               `yaml:"timeout-minutes"`
	Permissions     yaml.Node         `yaml:"permissions"`
	Environment     yaml.Node         `yaml:"environment"`
	ContinueOnError yaml.Node         `yaml:"continue-on-error"`
	Env             map[string]string `yaml:"env"`
	Steps           []evidenceStep    `yaml:"steps"`
	Strategy        struct {
		FailFast *bool            `yaml:"fail-fast"`
		Matrix   map[string][]int `yaml:"matrix"`
	} `yaml:"strategy"`
}

type evidenceWorkflow struct {
	On          yaml.Node                      `yaml:"on"`
	Env         map[string]string              `yaml:"env"`
	Permissions map[string]string              `yaml:"permissions"`
	Jobs        map[string]evidenceWorkflowJob `yaml:"jobs"`
}

// step returns the job's step of that name, or an empty one.
func (j evidenceWorkflowJob) step(name string) evidenceStep {
	for _, st := range j.Steps {
		if st.Name == name {
			return st
		}
	}
	return evidenceStep{}
}

// uploads returns the job's artifact uploads.
func (j evidenceWorkflowJob) uploads() []evidenceStep {
	var found []evidenceStep
	for _, st := range j.Steps {
		if strings.HasPrefix(st.Uses, "actions/upload-artifact@") {
			found = append(found, st)
		}
	}
	return found
}

// evidenceSuiteTimeout is the --suite-timeout default of
// candidate-evidence.py: what a job can take after its budget is spent.
func evidenceSuiteTimeout(t *testing.T) int {
	t.Helper()
	m := regexp.MustCompile(`"--suite-timeout", type=int, default=(\d+)`).FindStringSubmatch(readFile(t, filepath.Join(repoRoot, evidenceRunScript)))
	if m == nil {
		t.Fatalf("%s has no --suite-timeout default", evidenceRunScript)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// candidateEvidenceProblems lists every way body falls short of the
// candidate's run in docs/plans/1466.md.
func candidateEvidenceProblems(body string, suiteTimeout int) []string {
	var wf evidenceWorkflow
	if err := yaml.Unmarshal([]byte(body), &wf); err != nil {
		return []string{"does not parse: " + err.Error()}
	}
	var problems []string
	require := func(ok bool, format string, args ...any) {
		if !ok {
			problems = append(problems, fmt.Sprintf(format, args...))
		}
	}

	require(wf.On.Kind == yaml.MappingNode && len(wf.On.Content) == 2 && wf.On.Content[0].Value == "workflow_dispatch",
		"has another trigger than workflow_dispatch")
	require(len(wf.Permissions) == 1 && wf.Permissions["contents"] == "read", "permissions are not contents: read only")
	require(!regexp.MustCompile(`secrets\s*[.\[:]|github\.token`).MatchString(body), "names a secret")

	for name, job := range wf.Jobs {
		require(job.Permissions.IsZero(), "%s has permissions of its own", name)
		require(job.Environment.IsZero(), "%s names an environment", name)
		require(job.ContinueOnError.IsZero(), "%s may fail unseen", name)
		require(job.RunsOn == hostedRunner, "%s runs on %q", name, job.RunsOn)
		for _, st := range job.Steps {
			require(!strings.Contains(st.Run, "${{"), "%s: an expression inside the script of %q", name, st.Name)
			if strings.HasPrefix(st.Uses, "actions/checkout@") {
				require(st.With["persist-credentials"] == "false", "%s: the checkout keeps its credentials", name)
				require(name == "check" || st.With["ref"] == "${{ needs.check.outputs.commit }}", "%s does not check out the checked commit", name)
			}
		}
	}

	check, run, join := wf.Jobs["check"], wf.Jobs["evidence"], wf.Jobs["record"]
	require(check.step(evidenceTagStep).Run != "", "nothing checks the tag")
	require(slices.Contains(evidenceNeeds(run), "check") && run.If == "", "the long jobs do not wait for the tag check")

	jobs := run.Strategy.Matrix["job"]
	for i, n := range jobs {
		require(n == i+1, "the matrix jobs are %v, not 1 to %d", jobs, len(jobs))
	}
	require(len(run.Strategy.Matrix) == 1, "the matrix has other axes than the job")
	require(run.Strategy.FailFast != nil && !*run.Strategy.FailFast, "a failed job stops the others")
	seconds, err := strconv.Atoi(run.Env["EVIDENCE_SECONDS"])
	require(err == nil && len(jobs) == 12 && len(jobs)*seconds >= 60*3600, "%d jobs of %d seconds are not 12 that make 60 machine-hours", len(jobs), seconds)
	require(run.Env["EVIDENCE_JOB"] == "${{ matrix.job }}", "a job does not have its matrix number")

	step := run.step(evidenceRunStep)
	require(runsMarkers(step.Run, []string{"make candidate-evidence", `EVIDENCE_SECONDS="$EVIDENCE_SECONDS"`, `EVIDENCE_JOB="$EVIDENCE_JOB"`, `EVIDENCE_SEED="$EVIDENCE_SEED"`}),
		"no job runs make candidate-evidence on its own seconds, number and seed")
	require(step.TimeoutMinutes*60 >= seconds+suiteTimeout, "the run step's %d minutes do not fit %d seconds and a last suite of %d", step.TimeoutMinutes, seconds, suiteTimeout)
	require(run.TimeoutMinutes >= step.TimeoutMinutes+10, "the job's limit leaves no time for setup and upload")
	require(run.TimeoutMinutes < 360, "the job's limit is not under the hosted 6 hours")

	for name, job := range map[string]evidenceWorkflowJob{"evidence": run, "record": join} {
		ups := job.uploads()
		require(len(ups) == 1, "%s has %d uploads, want 1", name, len(ups))
		for _, up := range ups {
			require(up.If == "always()", "%s uploads only when it passed", name)
			require(strings.Contains(up.With["name"], "attempt-${{ github.run_attempt }}"), "%s: a repeated attempt replaces the artifact", name)
			require(up.With["overwrite"] == "", "%s: the upload overwrites", name)
			if name == "evidence" {
				require(strings.HasPrefix(up.With["name"], "candidate-evidence-job-${{ matrix.job }}-"), "the artifact does not name its job")
				require(strings.Contains(up.With["path"], "/job-*.json") && strings.Contains(up.With["path"], "/*.log"), "the result or the logs are not uploaded")
			}
		}
	}

	require(slices.Contains(evidenceNeeds(join), "evidence") && slices.Contains(evidenceNeeds(join), "check"), "the record does not wait for the jobs")
	require(join.If == "${{ always() && needs.check.outputs.tag != '' }}", "the record is not joined after a failed job")
	joinRun := join.step(evidenceJoinStep).Run
	require(runsMarkers(joinRun, []string{"scripts/candidate-evidence.py record", "--jobs 12 ", `>> "$GITHUB_STEP_SUMMARY"`, `exit "$rc"`}), "the jobs are not joined into the summary")
	downloads := 0
	for _, st := range join.Steps {
		if strings.HasPrefix(st.Uses, "actions/download-artifact@") {
			downloads++
			require(st.With["pattern"] == "candidate-evidence-job-*" && st.With["merge-multiple"] == "false", "the download can put one attempt's result over another's")
		}
	}
	require(downloads == 1, "the record downloads %d times, want 1", downloads)
	return problems
}

func evidenceNeeds(j evidenceWorkflowJob) []string { return needsOf(nightlyJob{Needs: j.Needs}) }

// TestCandidateEvidenceWorkflow checks the workflow as it is, and that each
// property it needs is reported when it is gone.
func TestCandidateEvidenceWorkflow(t *testing.T) {
	body, limit := string(readWorkflow(t, candidateEvidenceFile)), evidenceSuiteTimeout(t)
	for _, p := range candidateEvidenceProblems(body, limit) {
		t.Errorf("%s: %s", candidateEvidenceFile, p)
	}
	for _, tc := range []struct{ name, old, repl, want string }{
		{"a schedule", "  workflow_dispatch:\n", "  workflow_dispatch:\n  schedule:\n    - cron: '1 1 * * *'\n", "another trigger"},
		{"a push", "  workflow_dispatch:\n", "  push:\n", "another trigger"},
		{"a write permission", "  contents: read\n", "  contents: write\n", "permissions"},
		{"a job's permission", "    needs: check\n", "    needs: check\n    permissions:\n      issues: write\n", "permissions of its own"},
		{"an environment", "    needs: check\n", "    needs: check\n    environment: release\n", "environment"},
		{"a secret", "      EVIDENCE_JOB: ", "      TOKEN: ${{ secrets.TOKEN }}\n      EVIDENCE_JOB: ", "names a secret"},
		{"an expression in a script", `commit=$(git rev-parse HEAD)`, `commit=${{ github.sha }}`, "expression inside"},
		{"kept credentials", "persist-credentials: false", "persist-credentials: true", "keeps its credentials"},
		{"another commit", "          ref: ${{ needs.check.outputs.commit }}\n", "", "checked commit"},
		{"another runner", "runs-on: ubuntu-latest", "runs-on: bigdisk", "runs on"},
		{"no wait for the check", "    needs: check\n", "", "wait for the tag check"},
		{"eleven jobs", ", 12]", "]", "60 machine-hours"},
		{"a doubled job", "11, 12]", "11, 11]", "not 1 to 12"},
		{"shorter jobs", `"18000"`, `"17999"`, "60 machine-hours"},
		{"fail fast", "fail-fast: false", "fail-fast: true", "stops the others"},
		{"no room for the last suite", "timeout-minutes: 345", "timeout-minutes: 339", "do not fit"},
		{"no room for the upload", "timeout-minutes: 355", "timeout-minutes: 350", "leaves no time"},
		{"over the hosted limit", "timeout-minutes: 355", "timeout-minutes: 360", "hosted 6 hours"},
		{"no upload on failure", "        if: always()\n", "", "only when it passed"},
		{"one name for all attempts", "-attempt-${{ github.run_attempt }}", "", "replaces the artifact"},
		{"merged attempts", "merge-multiple: false", "merge-multiple: true", "over another's"},
		{"no record after a failure", "always() && needs", "needs", "not joined after"},
		{"no summary", `          cat "$record"`, `          # cat "$record"`, "into the summary"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !strings.Contains(body, tc.old) {
				t.Fatalf("%s does not contain %q", candidateEvidenceFile, tc.old)
			}
			got := candidateEvidenceProblems(strings.Replace(body, tc.old, tc.repl, 1), limit)
			if !strings.Contains(strings.Join(got, "\n"), tc.want) {
				t.Errorf("problems %q, want one with %q", got, tc.want)
			}
		})
	}
}

// evidenceScript is the script of one of the workflow's steps.
func evidenceScript(t *testing.T, job, step string) string {
	t.Helper()
	var wf evidenceWorkflow
	if err := yaml.Unmarshal(readWorkflow(t, candidateEvidenceFile), &wf); err != nil {
		t.Fatal(err)
	}
	run := wf.Jobs[job].step(step).Run
	if run == "" {
		t.Fatalf("%s: %s has no step %q", candidateEvidenceFile, job, step)
	}
	return run
}

// runEvidenceScript runs a step's script as a runner does, at the root of the
// repository.
func runEvidenceScript(t *testing.T, script string, env ...string) (string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "bash", "-e", "-c", script)
	cmd.Dir, cmd.Env = repoRoot, append(isolatedEnv(), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// TestCandidateEvidenceWorkflowTagCheck runs the check over refs: only a
// candidate's tag, in the first attempt, reaches the long jobs.
func TestCandidateEvidenceWorkflowTagCheck(t *testing.T) {
	script := evidenceScript(t, "check", evidenceTagStep)
	for _, tc := range []struct {
		ref, attempt string
		ok           bool
	}{
		{"refs/tags/v1.0.0-rc.3", "1", true},
		{"refs/tags/v1.20.0-rc.10", "1", true},
		{"refs/tags/v1.0.0-rc.3", "2", false},
		{"refs/heads/main", "1", false},
		{"refs/heads/v1.0.0-rc.3", "1", false},
		{"refs/heads/refs/tags/v1.0.0-rc.3", "1", false},
		{"refs/tags/v1.0.0", "1", false},
		{"refs/tags/v1.0.0-alpha.3", "1", false},
		{"refs/tags/v1.0.0-rc.0", "1", false},
		{"refs/tags/v1.0.0-rc.3-x", "1", false},
		{"refs/tags/contrib/x/v1.0.0-rc.3", "1", false},
		{"refs/tags/v01.0.0-rc.3", "1", false},
	} {
		t.Run(tc.ref+" attempt "+tc.attempt, func(t *testing.T) {
			output := filepath.Join(t.TempDir(), "output")
			writeFile(t, output, "", 0o644)
			out, err := runEvidenceScript(t, script, "REF="+tc.ref, "RUN_ATTEMPT="+tc.attempt, "GITHUB_OUTPUT="+output)
			if (err == nil) != tc.ok {
				t.Fatalf("err %v, want accepted %v:\n%s", err, tc.ok, out)
			}
			got := readFile(t, output)
			if !tc.ok {
				if got != "" {
					t.Errorf("a refused ref wrote outputs: %q", got)
				}
				return
			}
			want := regexp.MustCompile(`^tag=` + regexp.QuoteMeta(strings.TrimPrefix(tc.ref, "refs/tags/")) + `\ncommit=[0-9a-f]{40,64}\n$`)
			if !want.MatchString(got) {
				t.Errorf("outputs %q, want %s", got, want)
			}
		})
	}
}

// TestCandidateEvidenceWorkflowSeeds runs the run step with a stand-in for
// make: the bases of all jobs of two consecutive runs are at least a million
// apart and signed 64-bit integers, as the seeds' readers want.
func TestCandidateEvidenceWorkflowSeeds(t *testing.T) {
	script, bin := evidenceScript(t, "evidence", evidenceRunStep), t.TempDir()
	writeFile(t, filepath.Join(bin, "make"), "#!/bin/sh\nfor a; do echo \"arg $a\"; done\n", 0o755)
	arg := regexp.MustCompile(`(?m)^arg EVIDENCE_SEED=(.*)$`)
	var seeds []int64
	for _, id := range []string{"20000000000", "20000000001", "400000000000"} {
		for job := 1; job <= 12; job++ {
			out, err := runEvidenceScript(t, script, "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"RUN_ID="+id, fmt.Sprintf("EVIDENCE_JOB=%d", job), "EVIDENCE_SECONDS=18000", "RUNNER_TEMP="+bin)
			m := arg.FindStringSubmatch(out)
			if err != nil || m == nil || !strings.Contains(out, "arg candidate-evidence\n") {
				t.Fatalf("run %s job %d: err %v\n%s", id, job, err, out)
			}
			seed, err := strconv.ParseInt(m[1], 10, 64)
			if err != nil || seed < 1 {
				t.Fatalf("run %s job %d: seed %q: %v", id, job, m[1], err)
			}
			seeds = append(seeds, seed)
		}
	}
	slices.Sort(seeds)
	for i := 1; i < len(seeds); i++ {
		if seeds[i]-seeds[i-1] < 1_000_000 {
			t.Errorf("bases %d and %d are less than a million apart", seeds[i-1], seeds[i])
		}
	}
}

// TestCandidateEvidenceWorkflowJoin runs the join over the artifacts of a run
// and its repeated attempts. A lost job may be repeated; a job with two
// results fails the record, whatever the second one says.
func TestCandidateEvidenceWorkflowJoin(t *testing.T) {
	t.Parallel()
	const tag, commit = "v1.0.0-rc.3", "0123456789012345678901234567890123456789"
	script := evidenceScript(t, "record", evidenceJoinStep)
	for _, tc := range []struct {
		name   string
		mutate func(put func(job, attempt int, result string), drop func(job int))
		want   string // empty: the record passes
	}{
		{"all passed", func(func(int, int, string), func(int)) {}, ""},
		{"a lost job repeated", func(put func(int, int, string), drop func(int)) { drop(5); put(5, 2, "pass") }, ""},
		{"a lost job", func(_ func(int, int, string), drop func(int)) { drop(5) }, "not 1 to 12"},
		{"a failed job repeated", func(put func(int, int, string), _ func(int)) { put(5, 1, "fail"); put(5, 2, "pass") }, "4, 5, 5, 6"},
		{"a passed job repeated", func(put func(int, int, string), _ func(int)) { put(5, 2, "pass") }, "4, 5, 5, 6"},
		{"nothing uploaded", func(_ func(int, int, string), drop func(int)) {
			for job := 1; job <= 12; job++ {
				drop(job)
			}
		}, "the run has jobs []"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			artifact := func(job, attempt int) string {
				return filepath.Join(tmp, "jobs", fmt.Sprintf("candidate-evidence-job-%d-attempt-%d", job, attempt))
			}
			put := func(job, attempt int, result string) {
				raw, err := json.Marshal(map[string]any{
					"job": job, "commit": commit, "base_seed": job * 1_000_000, "seconds": 18000, "result": result, "failures": []any{},
					"fault_rounds": 1, "operations": 1, "sim_seeds": 1, "netfault_rounds": 1, "fuzz_rounds": 1,
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(artifact(job, attempt), 0o755); err != nil {
					t.Fatal(err)
				}
				writeFile(t, filepath.Join(artifact(job, attempt), fmt.Sprintf("job-%d.json", job)), string(raw), 0o644)
			}
			for job := 1; job <= 12; job++ {
				put(job, 1, "pass")
			}
			tc.mutate(put, func(job int) {
				if err := os.RemoveAll(artifact(job, 1)); err != nil {
					t.Fatal(err)
				}
			})
			summary := filepath.Join(tmp, "summary")
			out, err := runEvidenceScript(t, script, "TAG="+tag, "COMMIT="+commit, "RUN_URL=https://example.invalid/run",
				"RUNNER_TEMP="+tmp, "GITHUB_STEP_SUMMARY="+summary)
			record := readFile(t, filepath.Join(tmp, "record", tag+".md"))
			if got := readFile(t, summary); got != record {
				t.Errorf("the summary is not the record:\n%s", got)
			}
			result := "- Result: pass\n"
			if tc.want != "" {
				result = "- Result: fail\n"
			}
			if (err == nil) != (tc.want == "") || !strings.Contains(record, result) || !strings.Contains(record, tc.want) {
				t.Errorf("err %v, want a record with %q and %q:\n%s", err, result, tc.want, out)
			}
		})
	}
}
