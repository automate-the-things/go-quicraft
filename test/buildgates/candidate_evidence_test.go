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
	"sync"
	"testing"
)

const (
	evidenceGateScript = "scripts/check-rc-evidence.sh"
	evidenceRunScript  = "scripts/candidate-evidence.py"
	evidenceMaintainer = "release@example.invalid"
)

// newEvidenceFixture is a release fixture that signs as evidenceMaintainer and
// runs the real evidence gate. It also returns the public half of the key.
func newEvidenceFixture(t *testing.T, withRemote bool) (f *releaseFixture, pub string) {
	t.Helper()
	requireTools(t, "ssh-keygen")
	f = copyFixture(t, fixtureKind{remote: withRemote, evidence: true})
	fields := strings.Fields(readFile(t, filepath.Join(filepath.Dir(f.dir), fixtureKey+".pub")))
	return f, fields[0] + " " + fields[1]
}

// addEvidenceGate makes f, the release fixture built in root, the fixture
// newEvidenceFixture copies. The signing key is part of it, so a copy signs
// with a file of its own.
func addEvidenceGate(t *testing.T, f *releaseFixture, root string) {
	t.Helper()
	made, _ := newSigningKey(t)
	key := filepath.Join(root, fixtureKey)
	writeFile(t, key, readFile(t, made), 0o600)
	writeFile(t, key+".pub", readFile(t, made+".pub"), 0o644)
	f.signWith(evidenceMaintainer, key, true, true)
	writeFile(t, filepath.Join(f.dir, evidenceGateScript), readFile(t, filepath.Join(repoRoot, evidenceGateScript)), 0o755)
	f.git("commit", "-qam", "the real evidence gate")
}

// evidenceRecords holds what evidenceRecord returned, by tag and commit. The
// copies of one prepared fixture have the same commit.
var evidenceRecords struct {
	sync.Mutex
	made map[[2]string]string
}

// evidenceRecord returns the record of a passing run of tag at commit, as
// candidate-evidence.py record writes it: 12 jobs of 5 hours each.
func evidenceRecord(t *testing.T, tag, commit string) string {
	t.Helper()
	evidenceRecords.Lock()
	defer evidenceRecords.Unlock()
	if made, ok := evidenceRecords.made[[2]string{tag, commit}]; ok {
		return made
	}
	dir := t.TempDir()
	for job := 1; job <= 12; job++ {
		raw, err := json.Marshal(map[string]any{
			"job": job, "commit": commit, "base_seed": int64(2_000_000_000_000_000_001) + int64(job)*1_000_000,
			"seconds": 18000, "result": "pass", "failures": []any{}, "fault_rounds": 9,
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
	if evidenceRecords.made == nil {
		evidenceRecords.made = map[[2]string]string{}
	}
	evidenceRecords.made[[2]string{tag, commit}] = out
	return out
}

// joinRecord runs candidate-evidence.py record over the job files in dir and
// returns the record it wrote.
func joinRecord(t *testing.T, dir, tag, commit string) (string, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "record.md")
	defer holdCommandSlot()()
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
	t.Parallel()
	const version, tag = "v1.0.0", "v1.0.0-rc.3"
	source := func(f *releaseFixture, name string) {
		writeFile(f.t, filepath.Join(f.dir, name), "changed\n", 0o644)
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
		record  func(string) string
		after   func(f *releaseFixture)
		refusal string // empty: the gate passes
	}{
		{name: "passing record"},
		{name: "changelog, VERSION and docs may follow", after: func(f *releaseFixture) {
			for _, name := range []string{"VERSION", "CHANGELOG.md", "changelog.d/x.md", "docs/x.md"} {
				if err := os.MkdirAll(filepath.Dir(filepath.Join(f.dir, name)), 0o755); err != nil {
					f.t.Fatal(err)
				}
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
		{name: "too short", record: edit("| 18000 |", "| 17999 |"), refusal: "machine-hours, not 60"},
		{name: "a job checked nothing", record: edit("| 18000 | 1000 |", "| 18000 | 0 |"), refusal: "no operations checked"},
		{name: "a job names no seeds", record: edit("| 2000000000001000001..2000000000001000009 |", "| none |"), refusal: "does not name its seeds"},
		{name: "a job repeated", record: edit("| 2 | pass | 18000 | 1000 | 2000000000002000001..", "| 2 | pass | 18000 | 1000 | 2000000000001000001.."), refusal: "repeats the seeds"},
		// Job 1 has 2000000000001000001..1000500, and job 2 starts at ..2000001.
		{name: "a job's simulation runs into the next job", record: edit("..2000000000001000500 |", "..2000000000002000001 |"), refusal: "job 2 repeats the seeds"},
		{name: "a job's faults run into the next job", record: edit("..2000000000001000009 |", "..2000000000002000001 |"), refusal: "job 2 repeats the seeds"},
		{name: "a job ends right before the next", record: edit("..2000000000001000500 |", "..2000000000002000000 |")},
		{name: "a job's seeds hold another job's, with more digits", record: edit("| 2000000000012000001..2000000000012000009 | 2000000000012000001..2000000000012000500 |", "| 9..10 | 9..10000000000000000000 |"), refusal: "job 12 repeats the seeds"},
		{name: "fault seeds that end below their start", record: edit("..2000000000001000009 |", "..2000000000001000000 |"), refusal: "job 1 has a seed range that ends below its start"},
		{name: "simulation seeds that end below their start", record: edit("..2000000000001000500 |", "..999 |"), refusal: "job 1 has a seed range that ends below its start"},
		{name: "a job without fuzzing", record: edit("| 9 | 8 |", "| 9 | 0 |"), refusal: "did not run every suite"},
		{name: "two result lines", record: edit("- Result: pass\n", "- Result: pass\n- Result: pass\n"), refusal: "exactly one Tag"},
		{name: "a malformed job row", record: edit("| 7 | pass |", "| 7 | pass "), refusal: "job 7 has a malformed row"},
		{name: "no job rows", record: func(s string) string { return strings.Split(s, "\n| 1 |")[0] + "\n" }, refusal: "it lists no job"},
		{name: "candidate on another branch", after: func(f *releaseFixture) {
			f.git("checkout", "-q", "--orphan", "other")
			f.git("commit", "-qm", "the same files, without the candidate")
		}, refusal: "is not an ancestor of HEAD"},
		{name: "empty record", record: func(string) string { return "" }, refusal: "exactly one Tag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, _ := newEvidenceFixture(t, false)
			commit := tagCandidate(f, tag)
			body := evidenceRecord(t, tag, commit)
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
			defer holdCommandSlot()()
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
	t.Parallel()
	for _, tc := range []struct {
		name    string
		local   string
		refusal string
	}{
		{"no record", "", "the newest candidate v0.9.5-rc.1 has no committed record"},
		{"a local-only candidate is not the newest", "v0.9.5-rc.2", "the newest candidate v0.9.5-rc.1 has no committed record"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, pub := newEvidenceFixture(t, true)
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

// TestReleaseEvidenceGateAsksStableVersionsOnly pins that a stable version with
// a passing record is published, and that a candidate needs none: the gate
// refuses every version that is not stable, so running it for a candidate would
// stop it. No alpha is cut by hand (TestReleaseAlphaRefuses).
func TestReleaseEvidenceGateAsksStableVersionsOnly(t *testing.T) {
	t.Parallel()
	const stable, candidate = "v0.9.5", "v0.9.5-rc.1"
	for _, tc := range []struct{ target, version string }{
		{"release", stable},
		{"release-candidate", candidate},
	} {
		t.Run(tc.target, func(t *testing.T) {
			t.Parallel()
			f, pub := newEvidenceFixture(t, true)
			signers := writeSigners(t, evidenceMaintainer+" "+pub)
			appendFile(t, filepath.Join(f.dir, "CHANGELOG.md"), "\n## ["+strings.TrimPrefix(tc.version, "v")+"] - 2026-01-02\n\n- fixture\n")
			f.git("commit", "-qam", "changelog")
			f.pushWireBaseline("v0.9.4")
			if tc.target == "release" {
				commit := tagCandidate(f, candidate)
				f.git("push", "-q", fixtureRemote, "refs/tags/"+candidate)
				commitEvidence(t, f, candidate, evidenceRecord(t, candidate, commit))
			}
			f.pushMain()

			out, err := f.make(tc.target, "VERSION="+tc.version, "RELEASE_REMOTE="+fixtureRemote, "RELEASE_ALLOWED_SIGNERS="+signers)
			if err != nil {
				t.Fatalf("%s refused %s: %v\n%s", tc.target, tc.version, err, out)
			}
			if !strings.Contains(f.remoteRefs(), "refs/tags/"+tc.version) {
				t.Errorf("the remote has no tag %s:\n%s", tc.version, out)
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

// evidenceStubs is what the stand-ins for make and go do in one job.
type evidenceStubs struct {
	fault    string // printed by make ci-fault-linearizability
	fixed    string // printed by the simulation binary for its fixed seeds
	sim      string // printed by the simulation binary for a replayed seed
	netfault string // printed by make ci-netfault, if GOFLAGS asks for -v
	fuzz     string // printed by make fuzz-session
	failing  string // the make target that exits 2 after its output
	hanging  string // the make target that never ends
	leave    string // a file the simulation leaves in its package directory
}

const (
	stubCaseA = "=== RUN   TestFaults_A\n"
	stubCaseB = "=== RUN   TestFaults_B\n"
	stubProbe = "=== RUN   TestFaults_LeaseProbe_StepDownIsNotEvidence\n"
	stubSeed  = "    x_test.go:1: netfault seed 41 (replay with QUICRAFT_FAULT_SEED=41)\n"
	stubOk    = "    y_test.go:1: porcupine result: Ok (checked 200 events in 1ms)\n"
	stubFixed = "--- PASS: TestClusterSim_RandomSchedules (0.00s)\n--- PASS: TestClusterSim_KnownSeeds (0.00s)\n--- SKIP: TestClusterSim_Replay (0.00s)\n"
	stubFuzz  = "==> ./pkg/x FuzzA\nfuzz: elapsed: 57s, execs: 9 (3/sec), new interesting: 0 (total: 1)\nfuzz: elapsed: 1m0s, execs: 10 (3/sec), new interesting: 0 (total: 1)\n"
)

// passingStubs is a job in which every suite passes: two fault cases of 200
// events beside a test of the lease probe, which has a seed and no history,
// and one test in each live-fault package.
func passingStubs() evidenceStubs {
	var netfault strings.Builder
	for _, pkg := range evidenceNetfaultPackages {
		fmt.Fprintf(&netfault, "--- PASS: TestX (0.00s)\nPASS\nok  \texample.invalid/%s\t1.0s\n", pkg)
	}
	return evidenceStubs{
		fault: stubCaseA + stubSeed + stubOk + stubCaseB + stubSeed + stubOk + stubProbe + stubSeed, fixed: stubFixed, sim: "--- PASS: TestClusterSim_Replay (0.00s)\n",
		netfault: netfault.String(), fuzz: stubFuzz,
	}
}

// runEvidence runs one job for a second over a committed fixture tree, with
// make and go replaced by stubs.
func runEvidence(t *testing.T, stubs evidenceStubs) (evidenceJob, error) {
	t.Helper()
	key, _ := newSigningKey(t)
	f := newReleaseFixture(t, false)
	f.signWith(evidenceMaintainer, key, true, true)
	if err := os.MkdirAll(filepath.Join(f.dir, "pkg/internal/raft"), 0o755); err != nil {
		t.Fatal(err)
	}
	bin, out := t.TempDir(), t.TempDir()
	for name, text := range map[string]string{
		"fault": stubs.fault, "fixed": stubs.fixed, "replay": stubs.sim,
		"netfault": stubs.netfault, "fuzz": stubFuzz, "fuzz-session": stubs.fuzz,
	} {
		writeFile(t, filepath.Join(bin, name+".txt"), text, 0o644)
	}
	leave := ":"
	if stubs.leave != "" {
		leave = "touch '" + stubs.leave + "'"
	}
	writeFile(t, filepath.Join(bin, "make"), "#!/bin/sh\ncd '"+bin+"' || exit 1\n"+
		"[ \"$1\" != '"+stubs.hanging+"' ] || sleep 600\n"+
		"case \"$1\" in\n"+
		"ci-fault-linearizability) [ \"$QUICRAFT_FAULT_SEED\" = 41 ] || sleep 1; cat fault.txt ;;\n"+
		"ci-netfault) case \" $GOFLAGS \" in *' -v '*) cat netfault.txt ;; esac ;;\n"+
		"fuzz-session) cat fuzz-session.txt ;;\n"+
		"*) cat fuzz.txt ;;\n"+
		"esac\n"+
		"[ \"$1\" != '"+stubs.failing+"' ] || { echo stub failure; exit 2; }\n", 0o755)
	writeFile(t, filepath.Join(bin, "sim"), "#!/bin/sh\n"+leave+"\n"+
		"case \"$*\" in *-sim.seed=*) cat '"+bin+"/replay.txt' ;; *) cat '"+bin+"/fixed.txt' ;; esac\n", 0o755)
	// go test -c -o <binary> <package>
	writeFile(t, filepath.Join(bin, "go"), "#!/bin/sh\ncp '"+bin+"/sim' \"$4\"\n", 0o755)

	// The command runs in the fixture, and repoRoot is relative.
	script, err := filepath.Abs(filepath.Join(repoRoot, evidenceRunScript))
	if err != nil {
		t.Fatal(err)
	}
	args := []string{script, "run", "--seconds", "1", "--sim-seconds", "0", "--base-seed", "41", "--job", "3", "--out", out}
	if stubs.hanging != "" {
		args = append(args, "--suite-timeout", "3")
	}
	cmd := exec.CommandContext(t.Context(), "python3", args...)
	cmd.Dir = f.dir
	cmd.Env = append(isolatedEnv(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	release := holdCommandSlot()
	log, err := cmd.CombinedOutput()
	release()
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
// verdict other than Ok, a case with no verdict, a suite that skipped, checked
// nothing, failed or hung each fail the job. A suite that failed in a round is
// named with the command to replay it.
func TestCandidateEvidenceRun(t *testing.T) {
	t.Parallel()
	t.Run("passes", func(t *testing.T) {
		t.Parallel()
		job, err := runEvidence(t, passingStubs())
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
	const lin, seed41 = "linearizability", "QUICRAFT_FAULT_SEED=41 "
	for _, tc := range []struct {
		name          string
		mutate        func(*evidenceStubs)
		suite, replay string
	}{
		{"unknown verdict", func(s *evidenceStubs) { s.fault = stubSeed + strings.Replace(stubOk, "Ok", "Unknown", 1) }, lin, seed41},
		{"case without a verdict", func(s *evidenceStubs) { s.fault += "=== RUN   TestFaults_C\n" + stubSeed }, lin, seed41},
		{"a second verdict does not stand for a missing one", func(s *evidenceStubs) {
			s.fault = stubCaseA + stubSeed + stubOk + stubOk + stubCaseB + stubSeed
		}, lin, seed41},
		{"only the probe's tests ran", func(s *evidenceStubs) { s.fault = stubProbe + stubSeed }, lin, seed41},
		{"no case ran", func(s *evidenceStubs) { s.fault = "ok\n" }, lin, seed41},
		{"no operations", func(s *evidenceStubs) { s.fault = stubSeed + strings.Replace(stubOk, "200", "0", 1) }, "no operations", ""},
		{"fault suite fails", func(s *evidenceStubs) { s.failing = "ci-fault-linearizability" }, lin, seed41},
		{"fault suite hangs", func(s *evidenceStubs) { s.hanging = "ci-fault-linearizability" }, "(exit 124", seed41},
		{"fault case always skipped", func(s *evidenceStubs) {
			s.fault += "--- PASS: TestFaults_Partitions (9.00s)\n    --- SKIP: TestFaults_Partitions/LeaseRead (9.00s)\n"
		}, "TestFaults_Partitions/LeaseRead was skipped", ""},
		{"fixed seeds skipped", func(s *evidenceStubs) { s.fixed = "testing: warning: no tests to run\nPASS\n" }, "fixed seeds", "^TestClusterSim_"},
		{"a fixed simulation test skipped", func(s *evidenceStubs) { s.fixed += "--- SKIP: TestClusterSim_X (0.00s)\n" }, "fixed seeds", "^TestClusterSim_"},
		{"simulation skipped", func(s *evidenceStubs) { s.sim = "--- SKIP: TestClusterSim_Replay (0.00s)\n" }, "simulated cluster", "-sim.seed=41"},
		{"live-fault suite fails", func(s *evidenceStubs) { s.failing = "ci-netfault" }, "live-fault", "make ci-netfault"},
		{"a live-fault package skipped", func(s *evidenceStubs) { s.netfault = strings.Replace(s.netfault, "--- PASS", "--- SKIP", 1) }, "no test passed in " + evidenceNetfaultPackages[0], "make ci-netfault"},
		{"fuzz target fails", func(s *evidenceStubs) { s.failing = "fuzz-session" }, "fuzz-session (exit 2)", "make fuzz-session"},
		{"fuzz target fuzzes nothing", func(s *evidenceStubs) { s.fuzz += "==> ./pkg/x FuzzB\nok\n" }, "fuzz-session fuzzed nothing", "make fuzz-session"},
		{"a fuzz target stops early", func(s *evidenceStubs) {
			s.fuzz += "==> ./pkg/x FuzzB\nfuzz: elapsed: 59s, execs: 10 (3/sec), new interesting: 0 (total: 1)\n"
		}, "fuzz-session fuzzed ./pkg/x FuzzB for 59s, not the 60s asked for", "make fuzz-session FUZZ_TIME=60s"},
		{"a fuzz target counts its last line", func(s *evidenceStubs) {
			s.fuzz += "fuzz: elapsed: 9s, execs: 10 (3/sec), new interesting: 0 (total: 1)\n"
		}, "fuzz-session fuzzed ./pkg/x FuzzA for 9s", "make fuzz-session FUZZ_TIME=60s"},
		{"fuzz always ends on its deadline", func(s *evidenceStubs) {
			s.fuzz, s.failing = stubFuzz+"--- FAIL: FuzzA (1.00s)\n    context deadline exceeded\n", "fuzz-session"
		}, "no fuzz rounds", ""},
		{"fuzz seed fails on a deadline of its own", func(s *evidenceStubs) {
			s.fuzz, s.failing = "failure while testing seed corpus entry: FuzzA/seed#0\n    context deadline exceeded\n", "fuzz-session"
		}, "fuzz-session (exit 2)", "make fuzz-session"},
		{"a source file appears during the run", func(s *evidenceStubs) { s.leave = "new_test.go" }, "checkout changed", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			stubs := passingStubs()
			tc.mutate(&stubs)
			job, err := runEvidence(t, stubs)
			if err == nil || job.Result != "fail" {
				t.Fatalf("err %v, result %q, want a failed job", err, job.Result)
			}
			if len(job.FailedReplays) == 0 || !strings.Contains(job.FailedReplays[0].Suite, tc.suite) || !strings.Contains(job.FailedReplays[0].Replay, tc.replay) {
				t.Errorf("failures %+v, want %q replayed with %q", job.FailedReplays, tc.suite, tc.replay)
			}
		})
	}
}

// TestCandidateEvidenceFuzzStopsAtTheBudget pins what candidate-evidence.yml's
// job limit counts on: once the budget is spent, a later round starts no
// further fuzz target and does not count, while the first round runs whole.
// It also pins the durations --fuzz-time and Go's status lines may have.
func TestCandidateEvidenceFuzzStopsAtTheBudget(t *testing.T) {
	const drive = `
import argparse, importlib.util, sys
spec = importlib.util.spec_from_file_location("evidence", sys.argv[1])
ev = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ev)
line = "==> ./pkg/x FuzzA\nfuzz: elapsed: 1m30s, execs: 10 (3/sec), new interesting: 0 (total: 1)\n"
for rnd in (0, 1):
    calls = []
    def execute(cmd, log, timeout):
        calls.append(cmd[1])
        with open(log, "w") as f:
            f.write(line)
        return 0
    ev.execute = execute
    job = ev.Job(argparse.Namespace(out=sys.argv[2], fuzz_time="90s", suite_timeout=1))
    job.spent = lambda: bool(calls)
    job.fuzz(rnd)
    print(rnd, ",".join(calls), job.counts["fuzz_rounds"], len(job.failures))
for text in ("9s", "1m0s", "1h0m5s", "2m", "", "20000x", "1.5s", "500ms"):
    try:
        print(repr(text), ev.duration(text))
    except ValueError:
        print(repr(text), "refused")
`
	const want = `0 fuzz-raft,fuzz-session,fuzz-engine 1 0
1 fuzz-raft 0 0
'9s' 9
'1m0s' 60
'1h0m5s' 3605
'2m' 120
'' refused
'20000x' refused
'1.5s' refused
'500ms' refused
`
	cmd := exec.CommandContext(t.Context(), "python3", "-B", "-c", drive, filepath.Join(repoRoot, evidenceRunScript), t.TempDir())
	out, err := cmd.CombinedOutput()
	if err != nil || string(out) != want {
		t.Errorf("err %v, output:\n%s\nwant:\n%s", err, out, want)
	}
}

// evidenceNetfaultPackages are the packages a job requires a passing test of.
var evidenceNetfaultPackages = []string{"test/integration/e2e", "test/integration/host", "pkg/internal/transport", "test/integration/linearizability"}

// TestCandidateEvidenceSuitesExist pins that every make target, package and
// test the job names is still there under that name: a renamed one would fail
// each job only after hours.
func TestCandidateEvidenceSuitesExist(t *testing.T) {
	script := readFile(t, filepath.Join(repoRoot, evidenceRunScript))
	makefile := readFile(t, filepath.Join(repoRoot, "Makefile"))
	sim := readFile(t, filepath.Join(repoRoot, "pkg/internal/raft/cluster_sim_test.go"))
	requireIn := func(where, text, want string) {
		t.Helper()
		if !strings.Contains(text, want) {
			t.Errorf("%s does not contain %q", where, want)
		}
	}
	for _, target := range []string{"ci-fault-linearizability", "ci-netfault", "fuzz-raft", "fuzz-session", "fuzz-engine"} {
		requireIn(evidenceRunScript, script, `"`+target+`"`)
		requireIn("Makefile", makefile, "\n"+target+":\n")
	}
	for _, name := range []string{"TestClusterSim_RandomSchedules", "TestClusterSim_KnownSeeds", "TestClusterSim_Replay"} {
		requireIn(evidenceRunScript, script, `"`+name+`"`)
		requireIn("cluster_sim_test.go", sim, "\nfunc "+name+"(")
	}
	probe := readFile(t, filepath.Join(repoRoot, "test/integration/linearizability/lease_probe_netfault_test.go"))
	for _, name := range []string{"TestFaults_LeaseProbe_DecisionIsSeen", "TestFaults_LeaseProbe_StepDownIsNotEvidence"} {
		requireIn(evidenceRunScript, script, `"`+name+`"`)
		requireIn("lease_probe_netfault_test.go", probe, "\nfunc "+name+"(")
	}
	requireIn("cluster_sim_test.go", sim, `"sim.seed"`)
	for _, pkg := range evidenceNetfaultPackages {
		requireIn(evidenceRunScript, script, `"`+pkg+`"`)
		if files, err := filepath.Glob(filepath.Join(repoRoot, pkg, "*_test.go")); err != nil || len(files) == 0 {
			t.Errorf("%s has no tests (%v)", pkg, err)
		}
	}
	// The lines the job counts, as the suites print them.
	requireIn("the fault cases", readFile(t, filepath.Join(repoRoot, "test/integration/linearizability/fault_netfault_test.go")), `"netfault seed %d (replay with %s=%d)`)
	requireIn("the checker", readFile(t, filepath.Join(repoRoot, "test/integration/linearizability/linearizability_test.go")), `"porcupine result: %s (checked %d events in %v)"`)
}

// TestCandidateEvidenceRecordFails pins that the record of a run with a
// missing, doubled, unreadable or failed job, repeated seeds, another commit,
// too few hours or a suite that never ran says fail.
func TestCandidateEvidenceRecordFails(t *testing.T) {
	t.Parallel()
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
		{"overlapping seeds", func(job int, m map[string]any) bool {
			if job == 5 {
				m["sim_seeds"] = 1_000_001
			}
			return true
		}, "two jobs ran the same seeds"},
		{"doubled job", func(job int, m map[string]any) bool {
			if job == 5 {
				m["job"] = 4
			}
			return true
		}, "[1, 2, 3, 4, 4, 6, "},
		{"too few hours", func(job int, m map[string]any) bool {
			if job == 5 {
				m["seconds"] = 17999
			}
			return true
		}, "machine-hours, fewer than 60"},
		{"no operations", func(job int, m map[string]any) bool {
			if job == 5 {
				m["operations"] = 0
			}
			return true
		}, "job 5: no operations"},
		{"unreadable job", func(job int, m map[string]any) bool {
			if job == 5 {
				delete(m, "seconds")
			}
			return true
		}, "job-5.json is not a job's result: no valid seconds"},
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
