#!/usr/bin/env python3
# Copyright 2026 Jeremy Hahn
# SPDX-License-Identifier: Apache-2.0
"""The long fault run a release candidate needs (docs/plans/1466.md slice 5).

run     One job. Runs the consensus nightly's suites in rounds until the time
        budget is spent, and writes <out>/job-<n>.json: the commit, the seeds,
        the seconds, the operations checked and the result. The first round
        always runs whole, so a short budget still runs every suite once.
        A round is:
          - make ci-fault-linearizability, with seed <base-seed> + round
          - the simulated cluster: its fixed seeds once per job, then fresh
            seeds from <base-seed> up, one process each
          - make ci-netfault
          - make fuzz-raft fuzz-session fuzz-engine
record  Joins the job files into the Markdown record that is committed as
        docs/testing/rc-evidence/<tag>.md. scripts/check-rc-evidence.sh reads
        it back before `make release` cuts a stable version.

Both exit non-zero on a failure, after writing their file, so a failed run
leaves its evidence too.
"""

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time

# Bases this far apart never share a seed: a job uses no more from its base.
SEED_SPAN = 1_000_000

# Each fault case logs its seed when it starts and its verdict when it ends.
CASE = re.compile(r"netfault seed \d+ \(replay with")
VERDICT = re.compile(r"porcupine result: (\S+) \(checked (\d+) events")
# These check the lease probe itself: they start faults but record no history.
PROBE_TESTS = {"TestFaults_LeaseProbe_DecisionIsSeen", "TestFaults_LeaseProbe_StepDownIsNotEvidence"}

# What go test -v prints: the test whose output follows, one result per test
# and subtest, then one line per package.
OUTPUT_OF = re.compile(r"^=== \w+ +(\S+)$", re.M)
TEST = re.compile(r"^ *--- (PASS|SKIP): (\S+)", re.M)
PACKAGE = re.compile(r"^ok\s+(\S+)\s", re.M)

# The packages make ci-netfault runs; each must pass at least one test.
NETFAULT_PACKAGES = ("test/integration/e2e", "test/integration/host",
                     "pkg/internal/transport", "test/integration/linearizability")

# The tests of the fixed simulation seeds. Only the replay entry point skips.
FIXED_SEED_TESTS = {"TestClusterSim_RandomSchedules", "TestClusterSim_KnownSeeds"}
REPLAY_TEST = "TestClusterSim_Replay"

FUZZ_TARGETS = ("fuzz-raft", "fuzz-session", "fuzz-engine")
# What Go prints when a fuzz target ends on its own deadline, not on a finding.
FUZZ_DEADLINE = re.compile(r"^\s+context deadline exceeded$", re.M)
FUZZ_FINDING = re.compile(r"Failing input written to|seed corpus entry")
# The time a fuzz target has run, by its own count: Go prints a rounded
# time.Duration ("9s", "1m0s", "1h0m0s") every 3 seconds and once at the end.
FUZZ_ELAPSED = re.compile(r"^fuzz: elapsed: ((?:\d+h)?(?:\d+m)?\d+s),", re.M)
DURATION = re.compile(r"(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?")

# What the jobs must add up to; scripts/check-rc-evidence.sh asks the same.
MIN_SECONDS = 60 * 3600

COUNTS = ("fault_rounds", "operations", "sim_seeds", "netfault_rounds", "fuzz_rounds")


def execute(cmd, log, timeout, env=None, cwd=None):
    """Runs cmd with its output in log; returns its exit code, 124 on a timeout."""
    with open(log, "wb") as out:
        proc = subprocess.Popen(
            cmd, stdout=out, stderr=subprocess.STDOUT, cwd=cwd,
            env={**os.environ, **(env or {})}, start_new_session=True)
        try:
            return proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return 124
        finally:
            # The whole group, so nothing the command started outlives it.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()


def read(path):
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read()


def git(*args):
    return subprocess.run(("git",) + args, check=True, capture_output=True, text=True).stdout.strip()


def changes():
    """What the checkout holds beyond its commit: changed files and new sources."""
    return git("status", "--porcelain", "--untracked-files=no") + \
        git("ls-files", "--others", "--exclude-standard", "--", "*.go", "go.mod", "go.sum")


def duration(text):
    """The seconds of a Go duration in whole hours, minutes and seconds."""
    parts = DURATION.fullmatch(text)
    if not text or not parts:
        raise ValueError(f"{text!r} is not a duration in whole hours, minutes and seconds")
    hours, minutes, seconds = (int(n or 0) for n in parts.groups())
    return hours * 3600 + minutes * 60 + seconds


def fuzzed_for(text):
    """The seconds the last status line of one fuzz target's output names."""
    printed = FUZZ_ELAPSED.findall(text)
    return duration(printed[-1]) if printed else 0


def tests(text, result):
    return {name for verdict, name in TEST.findall(text) if verdict == result}


def fault_cases(text):
    """The seeds started and the verdicts reached, by test, but the probe's own."""
    seeds, verdicts = {}, {}
    parts = OUTPUT_OF.split(text)
    for name, output in zip([""] + parts[1::2], parts[::2]):
        if name.split("/")[0] in PROBE_TESTS:
            continue
        for found, pattern in ((seeds, CASE), (verdicts, VERDICT)):
            n = len(pattern.findall(output))
            if n:
                found[name] = found.get(name, 0) + n
    return seeds, verdicts


def packages_that_ran(text):
    """The packages of a go test -v log that passed at least one test."""
    ran, start = set(), 0
    for end in PACKAGE.finditer(text):
        if tests(text[start:end.start()], "PASS"):
            ran.add(end.group(1))
        start = end.end()
    return ran


class Job:
    def __init__(self, args):
        self.args = args
        self.start = time.monotonic()
        self.failures = []
        self.passed, self.skipped = set(), set()
        self.counts = dict.fromkeys(COUNTS, 0)
        self.sim_binary = os.path.join(args.out, "raft.test")

    def elapsed(self):
        return time.monotonic() - self.start

    def spent(self):
        return self.elapsed() >= self.args.seconds

    def log(self, name):
        return os.path.join(self.args.out, name + ".log")

    def fail(self, what, log, replay):
        self.failures.append({"suite": what, "replay": replay})
        print("\n".join(read(log).splitlines()[-60:]))
        print(f"::error::{what} failed; replay: {replay}", flush=True)

    def fault(self, rnd):
        seed = self.args.base_seed + rnd
        replay = f"QUICRAFT_FAULT_SEED={seed} make ci-fault-linearizability"
        log = self.log(f"fault-{seed}")
        rc = execute(["make", "ci-fault-linearizability"], log, self.args.suite_timeout,
                     env={"QUICRAFT_FAULT_SEED": str(seed)})
        text = read(log)
        verdicts = VERDICT.findall(text)
        cases, checked = fault_cases(text)
        self.passed |= tests(text, "PASS")
        self.skipped |= tests(text, "SKIP")
        self.counts["fault_rounds"] += 1
        # An operation is two events, its call and its return.
        self.counts["operations"] += sum(int(n) for _, n in verdicts) // 2
        # A case without a verdict was not checked, and any verdict but Ok
        # ("Unknown" included) is a failure, whatever the exit code says.
        if rc != 0 or not cases or checked != cases or any(v != "Ok" for v, _ in verdicts):
            self.fail(f"linearizability under faults (exit {rc}, {sum(cases.values())} cases, "
                      f"{len(verdicts)} verdicts)", log, replay)
        else:
            os.remove(log)

    def simulate(self, rnd):
        if rnd == 0:
            log = self.log("sim-fixed")
            rc = execute(["go", "test", "-c", "-o", self.sim_binary, "./pkg/internal/raft/"], log, 1200)
            if rc != 0:
                self.fail("build of the simulated cluster", log, "go test -c ./pkg/internal/raft/")
                return
            rc = self.simulation(log, 960, "-test.v", "-test.timeout=900s", "-test.run=^TestClusterSim_")
            text = read(log)
            if rc != 0 or not FIXED_SEED_TESTS <= tests(text, "PASS") or tests(text, "SKIP") - {REPLAY_TEST}:
                self.fail(f"simulated cluster, fixed seeds (exit {rc})", log,
                          "go test ./pkg/internal/raft/ -run '^TestClusterSim_'")
        stop = time.monotonic() + self.args.sim_seconds
        while self.counts["sim_seeds"] < SEED_SPAN:
            seed = self.args.base_seed + self.counts["sim_seeds"]
            log = self.log("sim")
            rc = self.simulation(log, 180, "-test.v", "-test.timeout=120s",
                                 "-test.run=^TestClusterSim_Replay$", f"-sim.seed={seed}")
            self.counts["sim_seeds"] += 1
            # A skipped or missing test exits 0 and checks nothing.
            if rc != 0 or REPLAY_TEST not in tests(read(log), "PASS"):
                self.fail(f"simulated cluster (exit {rc})", log,
                          f"go test ./pkg/internal/raft/ -run '^TestClusterSim_Replay$' -sim.seed={seed}")
            if time.monotonic() >= stop or self.spent():
                return

    def simulation(self, log, timeout, *flags):
        # A test binary runs in its package directory, as go test runs it.
        return execute([self.sim_binary, "-test.count=1", *flags], log, timeout, cwd="pkg/internal/raft")

    def netfault(self, _):
        log = self.log("netfault")
        self.counts["netfault_rounds"] += 1
        # Verbose, or go test says "ok" for a package that skipped every test.
        flags = f"{os.environ.get('GOFLAGS', '')} -v".strip()
        rc = execute(["make", "ci-netfault"], log, self.args.suite_timeout, env={"GOFLAGS": flags})
        ran = packages_that_ran(read(log))
        missing = [p for p in NETFAULT_PACKAGES if not any(name.endswith("/" + p) for name in ran)]
        if rc != 0:
            self.fail(f"live-fault suites (exit {rc})", log, "make ci-netfault")
        elif missing:
            self.fail(f"live-fault suites: no test passed in {', '.join(missing)}", log, "make ci-netfault")

    def fuzz(self, rnd):
        clean, asked = True, duration(self.args.fuzz_time)
        for target in FUZZ_TARGETS:
            # Asked before each target, so a job outlasts its budget by one
            # suite timeout at most. A round cut here does not count.
            if rnd > 0 and self.spent():
                return
            log = self.log(target)
            rc = execute(["make", target, f"FUZZ_TIME={self.args.fuzz_time}"], log,
                         self.args.suite_timeout)
            text = read(log)
            # One "==> <package> <target>" line per fuzz target, then its counts.
            runs = text.split("==> ")[1:]
            fuzzed = runs and all(re.search(r"^fuzz: elapsed: .*execs: [1-9]", r, re.M) for r in runs)
            # The fuzzing clock starts before the -fuzztime deadline is set, so
            # a target that ran its whole time never prints less than it.
            short = [f"{r.splitlines()[0]} for {fuzzed_for(r)}s" for r in runs if fuzzed_for(r) < asked]
            if rc == 0 and fuzzed and not short:
                continue
            clean = False
            if rc not in (0, 124) and FUZZ_DEADLINE.search(text) and not FUZZ_FINDING.search(text):
                # Go can end a fuzz target on its own deadline: no crasher, so
                # no finding, but not a clean round either.
                print(f"::warning::{target} ended on its deadline with no failing input", flush=True)
                continue
            if rc == 0 and fuzzed:
                self.fail(f"{target} fuzzed {', '.join(short)}, not the {asked}s asked for", log,
                          f"make {target} FUZZ_TIME={self.args.fuzz_time}")
            elif rc == 0:
                self.fail(f"{target} fuzzed nothing", log, f"make {target}")
            else:
                self.fail(f"{target} (exit {rc})", log, f"make {target}, with the failing input the log names")
        if clean:
            self.counts["fuzz_rounds"] += 1

    def run(self):
        rnd = 0
        while rnd == 0 or not (self.spent() or self.failures):
            for suite in (self.fault, self.simulate, self.netfault, self.fuzz):
                if rnd > 0 and self.spent():
                    break
                print(f"==> round {rnd}: {suite.__name__} at {self.elapsed():.0f}s", flush=True)
                suite(rnd)
            rnd += 1
        if os.path.exists(self.sim_binary):
            os.remove(self.sim_binary)


def run(args):
    if args.seconds < 1 or args.job < 1 or args.base_seed < 1:
        sys.exit("candidate-evidence: --seconds, --job and --base-seed must be positive")
    try:
        if duration(args.fuzz_time) < 1:
            raise ValueError("it must be positive")
    except ValueError as err:
        sys.exit(f"candidate-evidence: --fuzz-time: {err}")
    commit = git("rev-parse", "HEAD")
    if changes():
        sys.exit("candidate-evidence: the tree has changes, so the run would not be evidence for its commit")
    args.out = os.path.abspath(args.out)
    os.makedirs(args.out, exist_ok=True)
    path = os.path.join(args.out, f"job-{args.job}.json")
    # A run that is cut short must not leave an earlier run's result behind.
    if os.path.exists(path):
        os.remove(path)
    job = Job(args)
    job.run()
    if git("rev-parse", "HEAD") != commit or changes():
        job.failures.append({"suite": "the checkout changed during the run", "replay": ""})
    # A suite that never ran clean once leaves a hole in the evidence.
    for name, n in job.counts.items():
        if n == 0:
            job.failures.append({"suite": f"no {name.replace('_', ' ')}", "replay": ""})
    # A case may skip a round that could not test its property, never every one.
    for name in sorted(job.skipped - job.passed):
        job.failures.append({"suite": f"{name} was skipped in every round", "replay": ""})
    result = {
        "job": args.job, "commit": commit, "base_seed": args.base_seed,
        "seconds": int(job.elapsed()), "result": "fail" if job.failures else "pass",
        "failures": job.failures, **job.counts,
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
        f.write("\n")
    print(json.dumps(result, indent=2))
    return 1 if job.failures else 0


def load(path):
    """Reads a job file; raises ValueError when it is not one run() writes."""
    with open(path, encoding="utf-8") as f:
        job = json.load(f)
    if not isinstance(job, dict):
        raise ValueError("not an object")
    for key in ("job", "base_seed", "seconds") + COUNTS:
        if type(job.get(key)) is not int or job[key] < 0:
            raise ValueError(f"no valid {key}")
    for key in ("commit", "result"):
        if not isinstance(job.get(key), str):
            raise ValueError(f"no valid {key}")
    failures = job.get("failures")
    if not isinstance(failures, list) or not all(
            isinstance(x, dict) and isinstance(x.get("suite"), str) and isinstance(x.get("replay"), str)
            for x in failures):
        raise ValueError("no valid failures")
    return job


def record(args):
    jobs, problems = [], []
    # Subdirectories too: each attempt of a job has its own, so a second result
    # of one job number stands beside the first and fails the record.
    paths = sorted(os.path.join(d, name) for d, _, names in os.walk(args.jobs_dir) for name in names)
    for path in paths:
        if re.fullmatch(r"job-\d+\.json", os.path.basename(path)):
            try:
                jobs.append(load(path))
            except (OSError, ValueError) as err:
                problems.append(f"{os.path.relpath(path, args.jobs_dir)} is not a job's result: {err}")
    jobs.sort(key=lambda j: j["job"])
    if [j["job"] for j in jobs] != list(range(1, args.jobs + 1)):
        problems.append(f"the run has jobs {[j['job'] for j in jobs]}, not 1 to {args.jobs}")
    # Each job counts up from its base, one seed per fault round or simulation.
    spans = sorted((j["base_seed"], j["base_seed"] + max(1, j["fault_rounds"], j["sim_seeds"])) for j in jobs)
    if any(start < end for (_, end), (start, _) in zip(spans, spans[1:])):
        problems.append("two jobs ran the same seeds")
    seconds = sum(j["seconds"] for j in jobs)
    if seconds < MIN_SECONDS:
        problems.append(f"the jobs ran {seconds / 3600:.2f} machine-hours, fewer than {MIN_SECONDS // 3600}")
    for j in jobs:
        problems += [f"job {j['job']}: no {name.replace('_', ' ')}" for name in COUNTS if j[name] == 0]
        if j["commit"] != args.commit:
            problems.append(f"job {j['job']} ran commit {j['commit']}")
        if j["result"] != "pass":
            problems += [f"job {j['job']}: {x['suite']}" + (f" (`{x['replay']}`)" if x["replay"] else "")
                         for x in j["failures"]] or [f"job {j['job']} did not pass"]
    lines = [
        f"# Candidate evidence: {args.tag}", "",
        f"- Tag: {args.tag}",
        f"- Commit: {args.commit}",
        f"- Result: {'fail' if problems else 'pass'}",
        f"- Machine-hours: {seconds / 3600:.1f}",
        f"- Operations checked: {sum(j['operations'] for j in jobs)}",
        f"- Run: {args.run_url}", "",
        "A seed range is inclusive. A fault seed replays with "
        "`QUICRAFT_FAULT_SEED=<seed> make ci-fault-linearizability`, a simulation seed with "
        "`go test ./pkg/internal/raft/ -run '^TestClusterSim_Replay$' -sim.seed=<seed>`.", "",
        "| Job | Result | Seconds | Operations checked | Fault seeds | Simulation seeds | Live-fault rounds | Fuzz rounds |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for j in jobs:
        def seeds(n, base=j["base_seed"]):
            return f"{base}..{base + n - 1}" if n else "none"
        lines.append(f"| {j['job']} | {j['result']} | {j['seconds']} | {j['operations']} | {seeds(j['fault_rounds'])}"
                     f" | {seeds(j['sim_seeds'])} | {j['netfault_rounds']} | {j['fuzz_rounds']} |")
    if problems:
        lines += ["", "## Failures", ""] + [f"- {p}" for p in problems]
    with open(args.out, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    return 1 if problems else 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("run")
    p.add_argument("--seconds", type=int, required=True)
    p.add_argument("--base-seed", type=int, required=True)
    p.add_argument("--job", type=int, default=1)
    p.add_argument("--sim-seconds", type=int, default=600, help="fresh simulation seeds per round")
    p.add_argument("--fuzz-time", default="60s", help="per fuzz target and round, as 90s or 1m30s")
    p.add_argument("--suite-timeout", type=int, default=2400, help="seconds one make target may take before it fails")
    p.add_argument("--out", required=True)
    p.set_defaults(run=run)
    p = sub.add_parser("record")
    p.add_argument("--tag", required=True)
    p.add_argument("--commit", required=True)
    p.add_argument("--jobs", type=int, required=True)
    p.add_argument("--jobs-dir", required=True)
    p.add_argument("--run-url", required=True)
    p.add_argument("--out", required=True)
    p.set_defaults(run=record)
    args = parser.parse_args()
    return args.run(args)


if __name__ == "__main__":
    sys.exit(main())
