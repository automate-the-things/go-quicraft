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

# Seeds of two jobs never meet: each job owns this many from its base.
SEED_SPAN = 1_000_000

# Each fault case logs its seed when it starts and its verdict when it ends.
CASE = re.compile(r"netfault seed \d+ \(replay with")
VERDICT = re.compile(r"porcupine result: (\S+) \(checked (\d+) events")

FUZZ_TARGETS = ("fuzz-raft", "fuzz-session", "fuzz-engine")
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


class Job:
    def __init__(self, args):
        self.args = args
        self.start = time.monotonic()
        self.failures = []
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
        rc = execute(["make", "ci-fault-linearizability"], log, 2400,
                     env={"QUICRAFT_FAULT_SEED": str(seed)})
        text = read(log)
        verdicts = VERDICT.findall(text)
        cases = len(CASE.findall(text))
        self.counts["fault_rounds"] += 1
        # An operation is two events, its call and its return.
        self.counts["operations"] += sum(int(n) for _, n in verdicts) // 2
        # A case without a verdict was not checked, and any verdict but Ok
        # ("Unknown" included) is a failure, whatever the exit code says.
        if rc != 0 or cases == 0 or len(verdicts) != cases or any(v != "Ok" for v, _ in verdicts):
            self.fail(f"linearizability under faults (exit {rc}, {cases} cases, {len(verdicts)} verdicts)", log, replay)
        else:
            os.remove(log)

    def simulate(self, rnd):
        if rnd == 0:
            log = self.log("sim-fixed")
            rc = execute(["go", "test", "-c", "-o", self.sim_binary, "./pkg/internal/raft/"], log, 1200)
            if rc != 0:
                self.fail("build of the simulated cluster", log, "go test -c ./pkg/internal/raft/")
                return
            rc = self.simulation(log, 960, "-test.timeout=900s", "-test.run=^TestClusterSim_")
            if rc != 0:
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
            if rc != 0 or "--- PASS: TestClusterSim_Replay" not in read(log):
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
        rc = execute(["make", "ci-netfault"], log, 2400)
        if rc != 0:
            self.fail(f"live-fault suites (exit {rc})", log, "make ci-netfault")

    def fuzz(self, _):
        clean = True
        for target in FUZZ_TARGETS:
            log = self.log(target)
            rc = execute(["make", target, f"FUZZ_TIME={self.args.fuzz_time}"], log, 2400)
            if rc == 0:
                continue
            clean = False
            text = read(log)
            if rc != 124 and "context deadline exceeded" in text and "Failing input written to" not in text:
                # Go can end a fuzz target on its own deadline: no crasher, so
                # no finding, but not a clean round either.
                print(f"::warning::{target} ended on its deadline with no failing input", flush=True)
                continue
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
    commit = git("rev-parse", "HEAD")
    if git("status", "--porcelain", "--untracked-files=no"):
        sys.exit("candidate-evidence: the tree has changes, so the run would not be evidence for its commit")
    args.out = os.path.abspath(args.out)
    os.makedirs(args.out, exist_ok=True)
    job = Job(args)
    job.run()
    if git("rev-parse", "HEAD") != commit or git("status", "--porcelain", "--untracked-files=no"):
        job.failures.append({"suite": "the checkout changed during the run", "replay": ""})
    # A suite that never ran clean once leaves a hole in the evidence.
    for name, n in job.counts.items():
        if n == 0:
            job.failures.append({"suite": f"no {name.replace('_', ' ')}", "replay": ""})
    result = {
        "job": args.job, "commit": commit, "base_seed": args.base_seed,
        "seconds": int(job.elapsed()), "result": "fail" if job.failures else "pass",
        "failures": job.failures, **job.counts,
    }
    with open(os.path.join(args.out, f"job-{args.job}.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
        f.write("\n")
    print(json.dumps(result, indent=2))
    return 1 if job.failures else 0


def record(args):
    jobs, problems = [], []
    for name in sorted(os.listdir(args.jobs_dir)):
        if re.fullmatch(r"job-\d+\.json", name):
            with open(os.path.join(args.jobs_dir, name), encoding="utf-8") as f:
                jobs.append(json.load(f))
    jobs.sort(key=lambda j: j["job"])
    if [j["job"] for j in jobs] != list(range(1, args.jobs + 1)):
        problems.append(f"the run has jobs {[j['job'] for j in jobs]}, not 1 to {args.jobs}")
    if len({j["base_seed"] for j in jobs}) != len(jobs):
        problems.append("two jobs ran the same seeds")
    for j in jobs:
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
        f"- Machine-hours: {sum(j['seconds'] for j in jobs) / 3600:.1f}",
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
    p.add_argument("--fuzz-time", default="60s", help="per fuzz target and round")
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
