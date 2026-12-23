// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

package buildgates

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const (
	evidenceGateScript = "scripts/check-rc-evidence.sh"
	evidenceRunScript  = "scripts/candidate-evidence.py"
	evidenceMaintainer = "release@example.invalid"
)

// evidenceRecord writes the record of a passing run of tag at commit, as
// candidate-evidence.py record writes it: 12 jobs of seconds each.
func evidenceRecord(t *testing.T, tag, commit string, seconds int) string {
	t.Helper()
	dir := t.TempDir()
	for job := 1; job <= 12; job++ {
		raw, err := json.Marshal(map[string]any{
			"job": job, "commit": commit, "base_seed": 2_000_000_000_000_000_001 + job*1_000_000,
			"seconds": seconds, "result": "pass", "failures": []any{}, "fault_rounds": 9,
			"operations": 1000, "sim_seeds": 500, "netfault_rounds": 9, "fuzz_rounds": 8,
		})
		if err != nil {
			t.Fatalf("marshal job %d: %v", job, err)
		}
		writeFile(t, filepath.Join(dir, fmt.Sprintf("job-%d.json", job)), string(raw), 0o644)
	}
	out, err := joinRecord(t, dir, tag, commit)
	if err != nil {
		t.Fatalf("record of 12 passing jobs: %v\n%s", err, out)
	}
	return out
}

// joinRecord runs candidate-evidence.py record over the job files in dir and
// returns the record it wrote.
func joinRecord(t *testing.T, dir, tag, commit string) (string, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "record.md")
	cmd := exec.CommandContext(t.Context(), "python3", filepath.Join(repoRoot, evidenceRunScript), "record",
		"--tag", tag, "--commit", commit, "--jobs", "12", "--jobs-dir", dir, "--run-url", "https://example.invalid/run", "--out", path)
	out, err := cmd.CombinedOutput()
	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("no record written: %v\n%s", err, out)
	}
	return readFile(t, path), err
}

// commitEvidence commits body as the record of tag.
func commitEvidence(t *testing.T, f *releaseFixture, tag, body string) {
	t.Helper()
	dir := filepath.Join(f.dir, "docs/testing/rc-evidence")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	writeFile(t, filepath.Join(dir, tag+".md"), body, 0o644)
	f.git("add", ".")
	f.git("commit", "-qm", "docs: evidence of "+tag)
}

// tagCandidate tags HEAD as tag and returns its commit.
func tagCandidate(f *releaseFixture, tag string) string {
	f.git("-c", "tag.gpgsign=false", "tag", tag)
	return strings.TrimSpace(f.git("rev-parse", "HEAD"))
}

// TestReleaseNeedsCandidateEvidence drives the release gate's script over a
// repository whose candidate has a genuine passing record, then breaks one
// thing at a time. Each case must be refused for its own reason.
func TestReleaseNeedsCandidateEvidence(t *testing.T) {
	const version, tag = "v1.0.0", "v1.0.0-rc.3"
	source := func(f *releaseFixture, name string) {
		writeFile(t, filepath.Join(f.dir, name), "changed\n", 0o644)
		f.git("add", ".")
		f.git("commit", "-qm", "change "+name)
	}
	edit := func(old, repl string) func(string) string {
		return func(s string) string {
			if !strings.Contains(s, old) {
				t.Fatalf("the record does not contain %q:\n%s", old, s)
			}
			return strings.Replace(s, old, repl, 1)
		}
	}
	for _, tc := range []struct {
		name    string
		version string
		seconds int
		record  func(string) string
		after   func(f *releaseFixture)
		refusal string // empty: the gate passes
	}{
		{name: "passing record"},
		{name: "changelog, VERSION and docs may follow", after: func(f *releaseFixture) {
			for _, name := range []string{"VERSION", "CHANGELOG.md", "docs/x.md"} {
				source(f, name)
			}
		}},
		{name: "an older candidate does not count, numerically", after: func(f *releaseFixture) {
			f.git("-c", "tag.gpgsign=false", "tag", "v1.0.0-rc.10")
		}, refusal: "the newest candidate v1.0.0-rc.10 has no committed record"},
		{name: "no candidate", version: "v1.0.1", refusal: "v1.0.1 has no release candidate"},
		{name: "not a stable version", version: "v1.0.0-rc.3", refusal: "is not a stable version"},
		{name: "source changed since", after: func(f *releaseFixture) { source(f, "main.go") }, refusal: "main.go changed since " + tag},
		{name: "source moved into docs", after: func(f *releaseFixture) {
			f.git("mv", "Makefile", "docs/Makefile")
			f.git("commit", "-qm", "move")
		}, refusal: "Makefile changed since " + tag},
		{name: "record only in the working tree", after: func(f *releaseFixture) {
			f.git("rm", "-q", "--cached", "docs/testing/rc-evidence/"+tag+".md")
			f.git("commit", "-qm", "untrack the record")
		}, refusal: "has no committed record"},
		{name: "failed run", record: edit("- Result: pass", "- Result: fail"), refusal: `its result is not "pass"`},
		{name: "failed job under a passing summary", record: edit("| 7 | pass |", "| 7 | fail |"), refusal: "job 7 did not pass"},
		{name: "another tag's record", record: edit("- Tag: "+tag, "- Tag: v1.0.0-rc.2"), refusal: "the record of another tag"},
		{name: "another commit's record", record: edit("- Commit: ", "- Commit: 0"), refusal: "its commit is not the commit"},
		{name: "no result line", record: edit("- Result: pass\n", ""), refusal: "exactly one Tag"},
		{name: "too short", seconds: 17999, refusal: "machine-hours, not 60"},
		{name: "a job checked nothing", record: edit("| 18000 | 1000 |", "| 18000 | 0 |"), refusal: "no operations checked"},
		{name: "a job names no seeds", record: edit("| 2000000000001000001..2000000000001000009 |", "| none |"), refusal: "does not name its seeds"},
		{name: "a job repeated", record: edit("| 2 | pass | 18000 | 1000 | 2000000000002000001..", "| 2 | pass | 18000 | 1000 | 2000000000001000001.."), refusal: "repeats the seeds"},
		{name: "a job without fuzzing", record: edit("| 9 | 8 |", "| 9 | 0 |"), refusal: "did not run every suite"},
		{name: "empty record", record: func(string) string { return "" }, refusal: "exactly one Tag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, _ := newSigningKey(t)
			f := newReleaseFixture(t, false)
			f.signWith(evidenceMaintainer, key, true, true)
			commit := tagCandidate(f, tag)
			seconds := tc.seconds
			if seconds == 0 {
				seconds = 18000
			}
			body := evidenceRecord(t, tag, commit, seconds)
			if tc.record != nil {
				body = tc.record(body)
			}
			commitEvidence(t, f, tag, body)
			if tc.after != nil {
				tc.after(f)
			}
			v := tc.version
			if v == "" {
				v = version
			}
			cmd := exec.CommandContext(t.Context(), "bash", filepath.Join(f.dir, evidenceGateScript), v)
			cmd.Dir, cmd.Env = f.dir, isolatedEnv()
			out, err := cmd.CombinedOutput()
			if tc.refusal == "" {
				if err != nil {
					t.Fatalf("refused: %v\n%s", err, out)
				}
				return
			}
			if err == nil {
				t.Fatalf("passed, want a refusal with %q:\n%s", tc.refusal, out)
			}
			if !strings.Contains(string(out), tc.refusal) {
				t.Errorf("refused for another reason, want %q:\n%s", tc.refusal, out)
			}
		})
	}
}

// TestReleaseRunsTheEvidenceGate pins that make release runs the gate against
// the remote's candidate before it writes anything, and that a candidate tag
// only this clone has does not count.
func TestReleaseRunsTheEvidenceGate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		local   string
		refusal string
	}{
		{"no record", "", "the newest candidate v0.9.5-rc.1 has no committed record"},
		{"a local-only candidate is not the newest", "v0.9.5-rc.2", "the newest candidate v0.9.5-rc.1 has no committed record"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, pub := newSigningKey(t)
			f := newReleaseFixture(t, true)
			f.signWith(evidenceMaintainer, key, true, true)
			signers := writeSigners(t, evidenceMaintainer+" "+pub)
			appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), "\n## [0.9.5] - 2026-01-02\n\n- fixture stable\n")
			f.git("commit", "-qam", "changelog")
			tagCandidate(f, "v0.9.5-rc.1")
			f.git("push", "-q", fixtureRemote, "refs/heads/main:refs/heads/main", "refs/tags/v0.9.5-rc.1")
			if tc.local != "" {
				tagCandidate(f, tc.local)
			}
			before, pushed := f.version(), f.remoteRefs()

			out, err := f.make("release", "VERSION=v0.9.5", "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
			if err == nil {
				t.Fatalf("release succeeded without evidence:\n%s", out)
			}
			if !strings.Contains(out, tc.refusal) {
				t.Errorf("not refused by the evidence gate, want %q:\n%s", tc.refusal, out)
			}
			if got := f.version(); got != before {
				t.Errorf("VERSION = %q after a refused release, want %q", got, before)
			}
			if refs := f.remoteRefs(); refs != pushed {
				t.Errorf("the remote changed after a refused release:\n%s\nwant:\n%s", refs, pushed)
			}
		})
	}
}

// evidenceJob is what candidate-evidence.py run writes for one job.
type evidenceJob struct {
	Job           int    `json:"job"`
	Commit        string `json:"commit"`
	Seconds       int    `json:"seconds"`
	Result        string `json:"result"`
	Operations    int    `json:"operations"`
	FaultRounds   int    `json:"fault_rounds"`
	SimSeeds      int    `json:"sim_seeds"`
	NetfaultRuns  int    `json:"netfault_rounds"`
	FuzzRounds    int    `json:"fuzz_rounds"`
	FailedReplays []struct {
		Suite  string `json:"suite"`
		Replay string `json:"replay"`
	} `json:"failures"`
}

// runEvidence runs one job for a second over a committed fixture tree, with
// make and go replaced by stubs: make prints fault for the linearizability
// suite and fails the target named by failing, and the simulation binary
// prints sim for a replayed seed.
func runEvidence(t *testing.T, fault, sim, failing string) (evidenceJob, error) {
	t.Helper()
	key, _ := newSigningKey(t)
	f := newReleaseFixture(t, false)
	f.signWith(evidenceMaintainer, key, true, true)
	if err := os.MkdirAll(filepath.Join(f.dir, "pkg/internal/raft"), 0o755); err != nil {
		t.Fatal(err)
	}
	bin, out := t.TempDir(), t.TempDir()
	writeFile(t, filepath.Join(bin, "fault.txt"), fault, 0o644)
	writeFile(t, filepath.Join(bin, "make"), "#!/bin/sh\n"+
		"[ \"$1\" != '"+failing+"' ] || { echo stub failure; exit 2; }\n"+
		"[ \"$1\" != ci-fault-linearizability ] || { [ \"$QUICRAFT_FAULT_SEED\" = 41 ] || sleep 1; cat '"+bin+"/fault.txt'; }\n", 0o755)
	writeFile(t, filepath.Join(bin, "sim"), "#!/bin/sh\n"+
		"case \"$*\" in *-sim.seed=*) echo '"+sim+"' ;; esac\n", 0o755)
	// go test -c -o <binary> <package>
	writeFile(t, filepath.Join(bin, "go"), "#!/bin/sh\ncp '"+bin+"/sim' \"$4\"\n", 0o755)

	// The command runs in the fixture, and repoRoot is relative.
	script, err := filepath.Abs(filepath.Join(repoRoot, evidenceRunScript))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "python3", script, "run",
		"--seconds", "1", "--sim-seconds", "0", "--base-seed", "41", "--job", "3", "--out", out)
	cmd.Dir = f.dir
	cmd.Env = append(isolatedEnv(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	log, err := cmd.CombinedOutput()
	raw, readErr := os.ReadFile(filepath.Join(out, "job-3.json"))
	if readErr != nil {
		t.Fatalf("no job file: %v\n%s", err, log)
	}
	var job evidenceJob
	if jsonErr := json.Unmarshal(raw, &job); jsonErr != nil {
		t.Fatalf("job file: %v\n%s", jsonErr, raw)
	}
	if head := strings.TrimSpace(f.git("rev-parse", "HEAD")); job.Commit != head {
		t.Errorf("job names commit %s, ran %s", job.Commit, head)
	}
	return job, err
}

// TestCandidateEvidenceRun pins what makes a job pass and what fails it: a
// verdict other than Ok, a case with no verdict, a simulation that checked
// nothing and a failing suite each fail the job, with the command to replay.
func TestCandidateEvidenceRun(t *testing.T) {
	const (
		seed = "    x_test.go:1: netfault seed 41 (replay with QUICRAFT_FAULT_SEED=41)\n"
		ok   = "    y_test.go:1: porcupine result: Ok (checked 200 events in 1ms)\n"
		pass = "--- PASS: TestClusterSim_Replay (0.00s)"
	)
	t.Run("passes", func(t *testing.T) {
		job, err := runEvidence(t, seed+ok+seed+ok, pass, "")
		if err != nil || job.Result != "pass" || job.Job != 3 {
			t.Fatalf("clean job: err %v, %+v", err, job)
		}
		// Two cases of 200 events are 200 operations a round.
		if job.FaultRounds < 1 || job.Operations != 200*job.FaultRounds {
			t.Errorf("%d operations over %d rounds, want 200 a round", job.Operations, job.FaultRounds)
		}
		if job.SimSeeds < 1 || job.NetfaultRuns < 1 || job.FuzzRounds < 1 {
			t.Errorf("a suite did not run: %+v", job)
		}
	})
	for _, tc := range []struct{ name, fault, sim, failing, suite, replay string }{
		{"unknown verdict", seed + strings.Replace(ok, "Ok", "Unknown", 1), pass, "", "linearizability", "QUICRAFT_FAULT_SEED=41 "},
		{"case without a verdict", seed + ok + seed, pass, "", "linearizability", "QUICRAFT_FAULT_SEED=41 "},
		{"no case ran", "ok\n", pass, "", "linearizability", "QUICRAFT_FAULT_SEED=41 "},
		{"fault suite fails", seed + ok, pass, "ci-fault-linearizability", "linearizability", "QUICRAFT_FAULT_SEED=41 "},
		{"simulation skipped", seed + ok, "--- SKIP: TestClusterSim_Replay (0.00s)", "", "simulated cluster", "-sim.seed=41"},
		{"live-fault suite fails", seed + ok, pass, "ci-netfault", "live-fault", "make ci-netfault"},
		{"fuzz target fails", seed + ok, pass, "fuzz-session", "fuzz-session", "make fuzz-session"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job, err := runEvidence(t, tc.fault, tc.sim, tc.failing)
			if err == nil || job.Result != "fail" {
				t.Fatalf("err %v, result %q, want a failed job", err, job.Result)
			}
			if len(job.FailedReplays) == 0 || !strings.Contains(job.FailedReplays[0].Suite, tc.suite) || !strings.Contains(job.FailedReplays[0].Replay, tc.replay) {
				t.Errorf("failures %+v, want %q replayed with %q", job.FailedReplays, tc.suite, tc.replay)
			}
		})
	}
}

// TestCandidateEvidenceRecordFails pins that the record of a run with a
// missing job, a failed job, repeated seeds or another commit says fail.
func TestCandidateEvidenceRecordFails(t *testing.T) {
	const commit = "0123456789012345678901234567890123456789"
	for _, tc := range []struct {
		name   string
		mutate func(job int, m map[string]any) bool // false drops the job
		want   string
	}{
		{"missing job", func(job int, _ map[string]any) bool { return job != 5 }, "not 1 to 12"},
		{"failed job", func(job int, m map[string]any) bool {
			if job == 5 {
				m["result"], m["failures"] = "fail", []any{map[string]any{"suite": "sim", "replay": "again 41"}}
			}
			return true
		}, "job 5: sim (`again 41`)"},
		{"same seeds", func(_ int, m map[string]any) bool { m["base_seed"] = 1; return true }, "two jobs ran the same seeds"},
		{"another commit", func(job int, m map[string]any) bool {
			if job == 5 {
				m["commit"] = "beef"
			}
			return true
		}, "job 5 ran commit beef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for job := 1; job <= 12; job++ {
				m := map[string]any{
					"job": job, "commit": commit, "base_seed": job * 1_000_000, "seconds": 18000, "result": "pass", "failures": []any{},
					"fault_rounds": 1, "operations": 1, "sim_seeds": 1, "netfault_rounds": 1, "fuzz_rounds": 1,
				}
				if !tc.mutate(job, m) {
					continue
				}
				raw, err := json.Marshal(m)
				if err != nil {
					t.Fatal(err)
				}
				writeFile(t, filepath.Join(dir, fmt.Sprintf("job-%d.json", job)), string(raw), 0o644)
			}
			out, err := joinRecord(t, dir, "v1.0.0-rc.3", commit)
			if err == nil || !strings.Contains(out, "- Result: fail\n") || !strings.Contains(out, tc.want) {
				t.Errorf("err %v, want a failed record naming %q:\n%s", err, tc.want, out)
			}
		})
	}
}
