"""runner-select-tests.py -- runs ci.yml's preflight step `Balanced runner
pool (ruling 1137)` (ci-template v1.54, Tenant Agent ruling 1137, which
replaces the hosted first rule of rulings 999 and 1024) against a fake
Actions API and asserts the runs-on JSON it outputs.

The code under test is read out of ci.yml, not copied: the `run: |` block of
the step named `Balanced runner pool (ruling 1137)`, found exactly once or
the test stops with FATAL (exit 9). It runs under `bash --noprofile --norc
-eo pipefail`, as the runner runs a step, with a fake `curl` first on PATH
that answers from canned replies; nothing reaches the network. The fake
also fails a case whose curl command line carries the token.

  A. Hosted first (v1.85.2, ruling 1914: hosted runners kept saturated; the
     Dells take the overflow and the jobs that need a host): H hosted, S1
     bigdisk and S2 bigdisk-docker jobs (in progress plus queued, this run's
     jobs not listed) against HS=CI_HOSTED_SHARE, C1=CI_SELF_HOSTED_BIGDISK
     and C2=CI_SELF_HOSTED_BIGDISK_DOCKER; the run goes hosted while H < HS.
     The Dells are full when S1 >= C1, when S2 plus this run's RUN_D
     bigdisk-docker jobs passes C2, or when any self-hosted job of this
     repository is queued (the units are shared). An idle repository goes
     hosted. Completed jobs, jobs with no runner label and other self-hosted
     labels do not count; a hosted job never counts as self-hosted.
  B. Full pools: one full sends the run to the other (the self-hosted pool
     is full as in A); both full takes the
     shorter queue (bigdisk and bigdisk-docker queued together), and equal
     queues go self-hosted.
  C. No silent pick: under `balanced`, C1, C2 or HS unset, 0 or not a whole
     number fails preflight with an ::error:: and no call (v1.86.1; before,
     hosted with a ::warning for C1 or C2, HS=150 for HS); a reply that is not 200, no total_count, more than 1000
     entries, or a job list that cannot be counted gives hosted with a
     ::warning. A list short of its total is a lower bound (v1.59): it is
     counted and the choice still made, with a ::notice naming the
     shortfall (C8, C9, C12, C13).
  D. Off github.com: no call, the default output, the forge labels kept.
  E. ci-template v1.52 (kept): a pull request whose head repository is not
     this repository (a fork, or one since deleted) gets the hosted default
     with a ::notice and no call, even when self-hosted would win; a
     same-repository pull request and a push still balance.
  G. An event the self-hosted runners refuse (a schedule, a
     workflow_dispatch, a push of another branch, pull_request_target)
     gets the hosted default with a ::notice and no call, a quiet
     schedule run included; a push to main still balances.
  F. ci-template v1.63 (2026-11-28): a push to
     main with CI_MAIN_RUNNER_LABEL (ML) and CI_MAIN_RUNNER_LABEL_DOCKER
     (MLD) both set and matching ^[a-z0-9][a-z0-9-]{0,38}$ gets
     [self-hosted, linux, x64, ML] and [..., MLD] with a ::notice and no
     call. Either unset or empty is the pool balance; an invalid value is
     the pool balance with a ::warning naming it. A same-repository pull
     request with both set still balances and never gets the main label; a
     fork's pull request is hosted; off github.com nothing changes.
  V. ci-template v1.86.1 (owner order 12-11, ruling 1959; v1.64 made every
     value but `balanced` hosted): CI_RUNNER_POOL unset, empty or any value
     but `hosted`, `self-hosted` or `balanced` fails preflight with an
     ::error:: naming it, no output and no call, on every event;
     `balanced` is the selection below (every case above sets it).
     ci-template v1.66: under `balanced`, a merge_group
     run on refs/heads/gh-readonly-queue/* is balanced like a
     same-repository pull request (V6, V8), never takes the main-only label
     (V9); merge_group off a queue ref and other non-PR events stay hosted
     (V10, V11).
  O. A queued self-hosted job (the v1.62 WAIT_LIMIT overflow is gone in
     v1.85.2: any queued self-hosted job marks the Dells full): with hosted
     at its share the v1.79 overflow sends a wait past OW hosted; a shorter
     wait or a private repository is both pools full, the shorter queue;
     old jobs in progress are no wait.
  W. ci-template v1.79 two-way overflow (Tenant Agent order 05:45Z 12-03):
     in a public repository a queued self-hosted job older than OW (90 s)
     with no hosted job queued that long sends the run hosted whatever
     CI_HOSTED_SHARE says (O1, O2, O6, O9, W8); v1.86.0 (owner): a queued
     hosted job older than OW at this repository's hosted share (H >= HS,
     so matrix legs held by max-parallel are no backlog, W1b) with no
     self-hosted backlog kept the run hosted; v1.86.1 (owner order 12-11)
     sends it SELF-HOSTED when the pools are under their caps and nothing of
     this repository is queued there (W1, W9, O8), and to the shorter queue
     when they are not (W2, W2b, W2c); both
     or neither backlogged, a private repository, or the self-hosted caps
     reached keep the earlier choice (W2-W7, O3-O5).
  T. ci-template v1.86.1: CI_RUNNER_POOL=hosted runs every job hosted and
     =self-hosted every job on the pools, with no count and no cap read; a
     fork and a refused event stay hosted; the main-only and queue labels
     apply under self-hosted only.
  Q. ci-template v1.67, changed by v1.68: on a
     merge_group run CI_QUEUE_RUNNER_LABEL replaces the pool label in every
     self-hosted list ([..., label] and [..., label-docker] for the
     host-Docker list); a push to main never takes it and keeps its main-only
     or pool lists; unset, empty or invalid changes nothing; a pull request,
     a fork and a hosted selection never take it.
  M. ci-template v1.89.0 (2026-12-26): under
     balanced, a merge_group run with a valid CI_QUEUE_RUNNER_LABEL takes the
     queue units first, whatever the hosted share, the caps and the other
     events' self-hosted jobs say; hosted is the overflow, only when a job
     that asks for the queue label has waited past OW and longer than the
     oldest queued hosted job. No label, or another event: unchanged.
  P. ci-template v1.88.0 (2026-12-26): on a pull request
     and a push to main CI_PR_RUNNER_LABEL is appended to every self-hosted
     list, beside the pool label; a merge_group run, a fork, a hosted
     selection and the main-only lists never take it; unset, empty or
     invalid changes nothing.

Run: python3 -I software/templates/github-actions/testdata/runner-select-tests.py
"""
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
# LOCAL: this copy lives in test/buildgates/testdata; the workflows it reads are
# the repository's own, in .github/workflows.
WORKFLOWS = HERE.parents[2] / ".github" / "workflows"
WORKFLOW = WORKFLOWS / "ci.yml"
STEP = "      - name: Balanced runner pool (ruling 1137)\n"
TOKEN = "<fake-token-0123456789>"
FAILS = 0
HOSTED = '"ubuntu-latest"'


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def script():
    text = WORKFLOW.read_text()
    if text.count(STEP) != 1:
        fatal("the step `Balanced runner pool (ruling 1137)` is not in ci.yml exactly once")
    rest = text.split(STEP, 1)[1].split("\n")
    out, inside = [], False
    for line in rest:
        if not inside:
            if line == "        run: |":
                inside = True
            elif line.startswith("      - "):
                break
            continue
        if line.strip() and not line.startswith(" " * 10):
            break
        out.append(line[10:])
    if not out:
        fatal("the step's run block is not found")
    return "\n".join(out) + "\n"


SCRIPT = script()

FAKE_CURL = r'''#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
if any(os.environ["FAKE_TOKEN"] in a for a in args):
    print("token on the curl command line", file=sys.stderr)
    sys.exit(97)
out = args[args.index("-o") + 1]
url = args[-1]
with open(os.environ["FAKE_LOG"], "a") as f:
    f.write(url + "\n")
for key, code, body in json.load(open(os.environ["FAKE_RESP"])):
    if key in url:
        with open(out, "w") as f:
            f.write(body)
        sys.stdout.write(str(code))
        sys.exit(0)
with open(out, "w") as f:
    f.write('{"message":"Not Found"}')
sys.stdout.write("404")
'''


def iso(age):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - age))


def jobj(run, status, labels, age=5):
    return {"run_id": run, "status": status, "labels": labels, "created_at": iso(age), "started_at": iso(age)}


def runs(*ids, total=None):
    return json.dumps({"total_count": len(ids) if total is None else total, "workflow_runs": [{"id": i} for i in ids]})


def jobs(*js, total=None):
    return json.dumps({"total_count": len(js) if total is None else total, "jobs": list(js)})


def run(resp, server="https://github.com", hs="10", c1="10", c2="10", event="push", head="", ref="refs/heads/main", private="false",
        ml="", mld="", pool="balanced", ql=None, run_d="5", pl=None):
    with tempfile.TemporaryDirectory() as d:
        d = pathlib.Path(d)
        (d / "bin").mkdir()
        curl = d / "bin" / "curl"
        curl.write_text(FAKE_CURL)
        curl.chmod(0o755)
        (d / "resp.json").write_text(json.dumps(resp))
        (d / "out").write_text("")
        (d / "log").write_text("")
        (d / "tmp").mkdir()
        (d / "step.sh").write_text(SCRIPT)
        env = {
            "PATH": f"{d / 'bin'}:{os.environ.get('PATH', '/usr/bin:/bin')}",
            "FAKE_RESP": str(d / "resp.json"), "FAKE_LOG": str(d / "log"), "FAKE_TOKEN": TOKEN,
            "GITHUB_OUTPUT": str(d / "out"), "RUNNER_TEMP": str(d / "tmp"),
            "SERVER": server, "API": "https://api.github.com/repos/o/r/actions", "RUN_ID": "100",
            "JOB_TOKEN": TOKEN, "HS": hs, "C1": c1, "C2": c2,
            "EVENT": event, "HEAD_REPO": head, "REPO": "o/r", "REF": ref,
            "PRIVATE": private, "OW": "90", "ML": ml, "MLD": mld, "RUN_D": run_d,
        }
        if pool is not None:
            env["POOL"] = pool
        if ql is not None:
            env["QL"] = ql
        if pl is not None:
            env["PL"] = pl
        p = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", str(d / "step.sh")],
                           env=env, capture_output=True, text=True, timeout=60)
        outs = dict(l.split("=", 1) for l in (d / "out").read_text().splitlines() if "=" in l)
        return p.returncode, p.stdout + p.stderr, outs, (d / "log").read_text().splitlines()


def case(label, resp, runner, docker, want=(), not_want=(), calls=None, rc_want=0, **kw):
    """runner and docker None with rc_want 1: the step fails and outputs nothing (v1.86.1)."""
    global FAILS
    rc, out, outs, log = run(resp, **kw)
    ok = (rc == rc_want and outs.get("runner") == runner and outs.get("runner_docker") == docker
          and all((w.search(out) if isinstance(w, re.Pattern) else w in out) for w in want)
          and not any(w in out for w in not_want)
          and (calls is None or len(log) == calls) and TOKEN not in out)
    print(f"{'PASS' if ok else 'FAIL'}: {label}")
    if not ok:
        FAILS += 1
        print(f"  exit {rc}; outputs {outs}; wanted runner={runner} runner_docker={docker}; calls {len(log)}")
        print("  " + out.replace("\n", "\n  "))


U = ["ubuntu-latest"]
SH = ["self-hosted", "linux", "x64", "bigdisk-docker"]


SELF = '["self-hosted","linux","x64","bigdisk"]'
SELF_D = '["self-hosted","linux","x64","bigdisk-docker"]'
B1 = ["self-hosted", "linux", "x64", "bigdisk"]


def pool(h=0, hq=0, s1=0, s1q=0, s2=0, s2q=0, extra=()):
    """Run 101 holds h hosted in progress and hq queued, s1/s1q bigdisk and
    s2/s2q bigdisk-docker; run 100 (this run) is listed but its jobs are
    never read (the fake answers 404 for them)."""
    js = ([jobj(101, "in_progress", U) for _ in range(h)] + [jobj(101, "queued", U) for _ in range(hq)]
          + [jobj(101, "in_progress", B1) for _ in range(s1)] + [jobj(101, "queued", B1) for _ in range(s1q)]
          + [jobj(101, "in_progress", SH) for _ in range(s2)] + [jobj(101, "queued", SH) for _ in range(s2q)]
          + list(extra))
    return [["runs?status=queued", 200, runs()], ["runs?status=in_progress", 200, runs(100, 101)],
            ["runs/101/jobs", 200, jobs(*js)]]


# A. hosted first (v1.85.2, ruling 1914; HS, C1, C2 default to 10, RUN_D to 5)
HF = "hosted first (ruling 1914)"
case("A1 hosted below its share: hosted",
     pool(h=2, s1=5), HOSTED, HOSTED,
     ["hosted 2 of CI_HOSTED_SHARE=10", "bigdisk 5 of CI_SELF_HOSTED_BIGDISK=10", "bigdisk-docker 0 of CI_SELF_HOSTED_BIGDISK_DOCKER=10", HF], ["::warning::"])
case("A2 self-hosted use lower, hosted below its share: hosted (the v1.54 balance picked self-hosted)",
     pool(h=5, s1=2, s2=2), HOSTED, HOSTED, [HF], ["::warning::", "run on the Dells"])
case("A3 an idle repository (nothing in flight): hosted, never the v1.54 tie at 0",
     pool(), HOSTED, HOSTED, ["hosted 0 of", "bigdisk 0 of", "bigdisk-docker 0 of", HF])
case("A4 idle on the Dells, its one self-hosted job waiting for a shared unit, hosted at its share: hosted",
     pool(h=10, s2q=1), HOSTED, HOSTED, ["both pools full: hosted 0 queued, self-hosted 1 queued"])
case("A5 idle on the Dells, its self-hosted job waiting, hosted below its share: hosted",
     pool(h=3, s1q=1), HOSTED, HOSTED, ["the self-hosted pool is full", "1 self-hosted queued"])
case("A6 this run's bigdisk-docker jobs count against C2 (6 + 5 of 10): the Dells are full",
     pool(h=4, s2=6), HOSTED, HOSTED, ["bigdisk-docker 6 and this run's 5 of 10"])
case("A7 this run's jobs fit (5 + 5 of 10), hosted at its share: self-hosted",
     pool(h=10, s2=5), SELF, SELF_D, ["the hosted pool is full (10 of 10)", "run on the Dells"])
case("A8 RUN_D unset reads as 1",
     pool(h=4, s2=9), HOSTED, HOSTED, ["bigdisk-docker 9 of CI_SELF_HOSTED_BIGDISK_DOCKER=10", HF], run_d="")
case("A9 queued jobs count with in-progress ones",
     pool(h=1, hq=3, s1=1, s1q=1, s2q=1), HOSTED, HOSTED, ["hosted 4 of", "(3 queued)", "bigdisk 2 of", "bigdisk-docker 1 of", "(2 self-hosted queued)"])
case("A10 hosted jobs never count as self-hosted; completed, unlabelled and other self-hosted labels do not count",
     pool(h=10, extra=[jobj(101, "completed", SH) for _ in range(30)] + [jobj(101, "in_progress", []) for _ in range(5)]
          + [jobj(101, "in_progress", ["self-hosted", "linux", "x64", "release"])]
          + [jobj(101, "in_progress", ["self-hosted", "ubuntu-latest"])]),
     SELF, SELF_D, ["hosted 10 of", "bigdisk 0 of", "bigdisk-docker 0 of"])
case("A11 a job on bigdisk-docker counts as S2 only",
     pool(h=10, extra=[jobj(101, "in_progress", ["self-hosted", "bigdisk", "bigdisk-docker"])]),
     SELF, SELF_D, ["bigdisk 0 of", "bigdisk-docker 1 of"])
case("A12 this run's jobs are not read or counted",
     pool(h=10) + [["runs/100/jobs", 200, jobs(*[jobj(100, "in_progress", SH) for _ in range(50)])]],
     SELF, SELF_D, ["bigdisk-docker 0 of"])
case("A13 a run listed as queued and as in progress is read once",
     [["runs?status=queued", 200, runs(101)], ["runs?status=in_progress", 200, runs(100, 101)],
      ["runs/101/jobs", 200, jobs(*[jobj(101, "in_progress", U) for _ in range(10)])]],
     SELF, SELF_D, ["hosted 10 of"], calls=3)
case("A14 a second page is read",
     [["runs?status=queued", 200, runs()],
      ["runs?status=in_progress&per_page=100&page=1", 200, runs(100, total=2)],
      ["runs?status=in_progress&per_page=100&page=2", 200, runs(101, total=2)],
      ["runs/101/jobs", 200, jobs(*[jobj(101, "in_progress", U) for _ in range(10)])]],
     SELF, SELF_D, ["hosted 10 of"])

# B. full pools
case("B1 hosted full, self-hosted free: self-hosted",
     pool(h=10, s1=9, s2=5), SELF, SELF_D, ["the hosted pool is full (10 of 10)"])
case("B2 self-hosted full, hosted free: hosted",
     pool(h=9, s1=10, s2=10), HOSTED, HOSTED, ["the self-hosted pool is full"])
case("B3 only bigdisk full (C1): self-hosted full, hosted",
     pool(h=9, s1=2, s2=0), HOSTED, HOSTED, ["the self-hosted pool is full (bigdisk 2 of 2, bigdisk-docker 0 and this run's 5 of 10, 0 self-hosted queued)"], c1="2")
case("B4 only bigdisk-docker full (C2): self-hosted full, hosted",
     pool(h=9, s1=0, s2=3), HOSTED, HOSTED, ["the self-hosted pool is full (bigdisk 0 of 10, bigdisk-docker 3 and this run's 5 of 7, 0 self-hosted queued)"], c2="7")
case("B5 both full, self-hosted queue shorter: self-hosted",
     pool(h=6, hq=4, s1=9, s1q=1), SELF, SELF_D, ["both pools full: hosted 4 queued, self-hosted 1 queued"])
case("B6 both full, hosted queue shorter: hosted",
     pool(h=10, hq=1, s1=5, s2=8, s2q=2), HOSTED, HOSTED, ["both pools full: hosted 1 queued, self-hosted 2 queued"])
case("B7 both full, the self-hosted queue counts both kinds",
     pool(h=9, hq=1, s1=8, s1q=1, s2=9, s2q=1), HOSTED, HOSTED, ["hosted 1 queued, self-hosted 2 queued"])
case("B8 both full, equal queues: self-hosted",
     pool(h=12, s1=12), SELF, SELF_D, ["both pools full: hosted 0 queued, self-hosted 0 queued"])

# C. no silent pick
# v1.86.1: under balanced a cap or share that is unset, 0 or not a whole
# number fails preflight with an ::error:: naming it, before any call; no
# output is written, so no job picks a pool by default.
for var, kw in (("CI_SELF_HOSTED_BIGDISK", "c1"), ("CI_SELF_HOSTED_BIGDISK_DOCKER", "c2"), ("CI_HOSTED_SHARE", "hs")):
    for label, v in (("unset", ""), ("0", "0"), ("not a number", "ten"), ("negative", "-3"), ("00", "00"), ("a decimal", "1.5")):
        case(f"C1 {var} {label} under balanced: preflight fails with an error naming it, no output, no call (v1.86.1)",
             pool(h=10), None, None, ["::error::", f"needs {var}, a whole number above 0; it is '{v}'", "ci-template v1.86.1"],
             ["::warning::", "HS=150"], calls=0, rc_want=1, **{kw: v})
case("C1b two invalid values: both named, one failure",
     pool(h=10), None, None, ["needs CI_SELF_HOSTED_BIGDISK,", "needs CI_HOSTED_SHARE,"], calls=0, rc_want=1, c1="", hs="x")
case("C2 a value 08 reads as 8, not octal",
     pool(h=10, s1=1), SELF, SELF_D, ["CI_SELF_HOSTED_BIGDISK=8"], c1="08")
for label, hs in (("unset", ""), ("0", "0"), ("not a number", "x12")):
    case(f"C3 CI_HOSTED_SHARE {label}: no default of 150 any more, preflight fails (v1.86.1)",
         pool(h=150, s1=1), None, None, ["::error::", "CI_HOSTED_SHARE"], ["HS=150", "hosted 150 of"], calls=0, rc_want=1, hs=hs)
case("C4 CI_HOSTED_SHARE 150 set: 150 hosted jobs fill the hosted pool",
     pool(h=150, s1=9), SELF, SELF_D, ["the hosted pool is full (150 of 150)"], hs="150")
case("C4b CI_HOSTED_SHARE 150 set: 12 hosted jobs do not fill it",
     pool(h=12, s1=1), HOSTED, HOSTED, ["hosted 12 of CI_HOSTED_SHARE=150"], ["the hosted pool is full"], hs="150")
case("C5 a 403 on the run list: hosted, with a warning naming why",
     [["runs?status=queued", 403, '{"message":"Resource not accessible by integration"}']],
     HOSTED, HOSTED, ["::warning::runner selection: the Actions API gave no complete run list", "403", "ubuntu-latest"])
case("C6 a 500 on a job list: hosted, with a warning",
     pool(h=1)[:2] + [["runs/101/jobs", 500, "{}"]], HOSTED, HOSTED, ["::warning::", "no complete job list", "500"])
case("C7 a 200 with no total_count: hosted, with a warning",
     [["runs?status=queued", 200, '{"workflow_runs":[]}']], HOSTED, HOSTED, ["::warning::", "no total_count"])
# C8, C9, C12, C13 (v1.59): a list short of its total_count is a lower
# bound, counted and still chosen from, with a notice; never hosted for it.
case("C8 a run list short of its total: a lower bound, still chosen (self-hosted), with a notice",
     [["runs?status=queued", 200, runs()],
      ["runs?status=in_progress&per_page=100&page=1", 200, runs(101, total=5)],
      ["runs?status=in_progress&per_page=100&page=2", 200, runs(total=5)],
      ["runs/101/jobs", 200, jobs(*[jobj(101, "in_progress", U) for _ in range(10)])]],
     SELF, SELF_D, ["::notice::", "1 of 5 entries", "lower bound", "hosted 10 of CI_HOSTED_SHARE=10"], ["::warning::"])
case("C9 a job list short of its total: a lower bound, still chosen (hosted first), with a notice",
     pool(h=1)[:2] + [["runs/101/jobs?filter=latest&per_page=100&page=1", 200, jobs(jobj(101, "in_progress", U), total=4)],
                      ["runs/101/jobs?filter=latest&per_page=100&page=2", 200, jobs(total=4)]],
     HOSTED, HOSTED, ["::notice::", "runs/101/jobs?filter=latest: 1 of 4 entries", "lower bound"], ["::warning::"])
case("C12 go-qrdb #1680: runs?status=queued gives 1 of 2 entries, hosted full: self-hosted",
     [["runs?status=queued&per_page=100&page=1", 200, runs(101, total=2)],
      ["runs?status=queued&per_page=100&page=2", 200, runs(total=2)],
      ["runs?status=in_progress", 200, runs(100)],
      ["runs/101/jobs", 200, jobs(*[jobj(101, "queued", U) for _ in range(10)])]],
     SELF, SELF_D, ["::notice::", "runs?status=queued: 1 of 2 entries", "the hosted pool is full (10 of 10)"],
     ["::warning::", "no complete run list"])
case("C13 a short list where hosted use is the lower: hosted, with the notice and no warning",
     [["runs?status=queued&per_page=100&page=1", 200, runs(101, total=2)],
      ["runs?status=queued&per_page=100&page=2", 200, runs(total=2)],
      ["runs?status=in_progress", 200, runs(100)],
      ["runs/101/jobs", 200, jobs(jobj(101, "in_progress", U), *[jobj(101, "in_progress", B1) for _ in range(5)])]],
     HOSTED, HOSTED, ["::notice::", "1 of 2 entries", "hosted 1 of CI_HOSTED_SHARE=10"], ["::warning::"])
case("C10 a job list that is not a list of objects: hosted, with a warning",
     pool(h=1)[:2] + [["runs/101/jobs", 200, '{"total_count":1,"jobs":[7]}']],
     HOSTED, HOSTED, ["::warning::", "could not be counted"])
case("C11 a route the API does not answer (404): hosted, with a warning",
     [], HOSTED, HOSTED, ["::warning::", "404"])

# D. off github.com
case("D1 Gitea: no call, the default output",
     [], HOSTED, HOSTED, ["not github.com"], ["::warning::"], calls=0, server="https://forge.example")
case("D2 Gitea with the self-hosted variables unset: no call, no warning",
     [], HOSTED, HOSTED, ["not github.com"], ["::warning::"], calls=0, server="https://forge.example", c1="", c2="")
case("D3 Gitea with CI_RUNNER_POOL unset: no selection, no error (the forge labels are kept)",
     [], HOSTED, HOSTED, ["not github.com"], ["::error::"], calls=0, server="https://forge.example", pool=None)

# E. a fork's pull request (v1.52, kept)
WIN = pool(h=10)   # hosted at its share: the Dells
case("E1 a fork's pull request where self-hosted would win: hosted, no call",
     WIN, HOSTED, HOSTED, ["::notice::", "a fork", "ci-template v1.52"], ["::warning::"], calls=0,
     event="pull_request", head="fork/r")
case("E2 a pull request whose head repository is gone: hosted, no call",
     WIN, HOSTED, HOSTED, ["a fork"], calls=0, event="pull_request", head="")
case("E3 a fork under pull_request_target: hosted, no call",
     WIN, HOSTED, HOSTED, ["a fork"], calls=0, event="pull_request_target", head="fork/r")
case("E4 a same-repository pull request still balances",
     WIN, SELF, SELF_D, ["::notice::", "run on the Dells"], ["a fork"], event="pull_request", head="o/r")
case("E5 a push still balances",
     WIN, SELF, SELF_D, ["run on the Dells"], ["a fork"])
case("E6 off github.com a fork keeps the forge labels: no call, no fork notice",
     [], HOSTED, HOSTED, ["not github.com"], ["a fork"], calls=0, server="gitea", event="pull_request", head="fork/r")

# F. main-only runner labels (v1.63): WIN balances to self-hosted, pool(h=2, s1=5) to hosted.
ML, MLD = "main-pool", "main-pool-docker"
MAIN = '["self-hosted","linux","x64","main-pool"]'
MAIN_D = '["self-hosted","linux","x64","main-pool-docker"]'
BOTH = dict(ml=ML, mld=MLD)
case("F1 a push to main with both labels valid: the main labels, a notice, no call",
     WIN, MAIN, MAIN_D, ["::notice::", "main-only runners", "ci-template v1.63"], ["::warning::"], calls=0, **BOTH)
case("F2 a push to main, both valid, where hosted would win: still the main labels, no call",
     pool(h=2, s1=5), MAIN, MAIN_D, ["ci-template v1.63"], calls=0, **BOTH)
case("F3 a push to main, both valid, the C1/C2 counts unset: the main labels, no warning",
     WIN, MAIN, MAIN_D, [], ["::warning::"], calls=0, c1="", c2="", **BOTH)
case("F4 the 39-character label is valid",
     WIN, '["self-hosted","linux","x64","' + "a" * 39 + '"]', MAIN_D, ["ci-template v1.63"], calls=0, ml="a" * 39, mld=MLD)
for label, kw in (("CI_MAIN_RUNNER_LABEL unset", dict(mld=MLD)),
                  ("CI_MAIN_RUNNER_LABEL_DOCKER unset", dict(ml=ML)),
                  ("both unset", {})):
    case(f"F5 {label}: the pool balance, no notice or warning of v1.63",
         WIN, SELF, SELF_D, ["run on the Dells"], ["ci-template v1.63", "main-only"], **kw)
    case(f"F5 {label}, hosted below its share: the pool balance",
         pool(h=2, s1=5), HOSTED, HOSTED, ["hosted 2 of CI_HOSTED_SHARE=10"], ["ci-template v1.63"], **kw)
for var, kw in (("CI_MAIN_RUNNER_LABEL", "ml"), ("CI_MAIN_RUNNER_LABEL_DOCKER", "mld")):
    for label, v, shown in (("upper case", "Main-Pool", "Main-Pool"), ("a leading dash", "-main", "-main"),
                            ("40 characters", "a" * 40, "a" * 40), ("a quote", 'main"x', "main?x"),
                            ("a newline", "main\nx", "main?x"), ("a space", "main pool", "main?pool")):
        kws = dict(BOTH, **{kw: v})
        case(f"F6 {var} {label}: a warning naming it and the pool balance",
             WIN, SELF, SELF_D, ["::warning::runner selection: " + f"{var}='{shown}' is not a runner label", "run on the Dells"],
             ["main-only runners, which", "::warning::runner selection: " + ("CI_MAIN_RUNNER_LABEL_DOCKER" if kw == "ml" else "CI_MAIN_RUNNER_LABEL='")],
             **kws)
case("F7 an invalid value, hosted below its share: a warning and the hosted-first choice",
     pool(h=2, s1=5), HOSTED, HOSTED, ["::warning::", "CI_MAIN_RUNNER_LABEL='Bad'", "hosted 2 of"], ml="Bad", mld=MLD)
case("F8 a same-repository pull request with both set: balances, never the main label",
     WIN, SELF, SELF_D, ["run on the Dells"], ["main-pool", "ci-template v1.63"], event="pull_request", head="o/r",
     ref="refs/pull/1/merge", **BOTH)
case("F9 a same-repository pull request with both set, hosted below its share: hosted",
     pool(h=2, s1=5), HOSTED, HOSTED, [], ["main-pool"], event="pull_request", head="o/r", ref="refs/pull/1/merge", **BOTH)
case("F10 a same-repository pull request whose ref reads refs/heads/main: never the main label",
     WIN, SELF, SELF_D, [], ["main-pool"], event="pull_request", head="o/r", ref="refs/heads/main", **BOTH)
case("F11 a fork's pull request with both set: hosted, no call",
     WIN, HOSTED, HOSTED, ["a fork"], ["main-pool"], calls=0, event="pull_request", head="fork/r", **BOTH)
case("F12 a push of another branch with both set: hosted, no call, no main label",
     WIN, HOSTED, HOSTED, ["which the self-hosted runners refuse"], ["main-pool"], calls=0, ref="refs/heads/feature", **BOTH)
case("F13 a schedule on main with both set: hosted, no call",
     WIN, HOSTED, HOSTED, ["which the self-hosted runners refuse"], ["main-pool"], calls=0, event="schedule", **BOTH)
case("F14 off github.com with both set: no call, the forge labels kept",
     [], HOSTED, HOSTED, ["not github.com"], ["main-pool"], calls=0, server="https://forge.example", **BOTH)

# G. an event the self-hosted runners refuse (their job-started hook takes a
# push to main and a same-repository pull request; v1.66,
# adds a merge_group run on its queue ref, see part V): hosted, no call,
# even where self-hosted would win.
for label, event, ref in (("a schedule", "schedule", "refs/heads/main"),
                          ("a workflow_dispatch on main", "workflow_dispatch", "refs/heads/main"),
                          ("a push of another branch", "push", "refs/heads/feature"),
                          ("a same-repository pull_request_target", "pull_request_target", "refs/heads/main")):
    case(f"G1 {label}: hosted, no call", WIN, HOSTED, HOSTED,
         ["::notice::", f"event {event} on {ref}", "which the self-hosted runners refuse"], ["::warning::"],
         calls=0, event=event, ref=ref, head="o/r")
case("G2 a quiet schedule run (a tie at 0) stays hosted", pool(), HOSTED, HOSTED,
     ["self-hosted runners refuse"], calls=0, event="schedule")
case("G3 a push to main still balances", WIN, SELF, SELF_D, ["run on the Dells"], ref="refs/heads/main")

# O. base pool(h=10, s2=2): hosted at its share, so the Dells (v1.85.2: the v1.62
# WAIT_LIMIT branch is gone; any queued self-hosted job marks the Dells full).
OLD_D = [jobj(101, "queued", SH, age=900)]
OLD_1 = [jobj(101, "queued", B1, age=900)]
V79 = "two-way overflow (v1.79), self-hosted backlogged"
case("O1 public, a bigdisk-docker job queued 900 s, hosted 10 of 10: hosted (v1.79 now places it)",
     pool(h=10, s2=2, extra=OLD_D), HOSTED, HOSTED,
     [V79, "bigdisk-docker 9", "hosted 10, CI_HOSTED_SHARE 10"], ["::warning::"])
case("O2 public, a bigdisk job queued 900 s: hosted",
     pool(h=10, s2=2, extra=OLD_1), HOSTED, HOSTED, [V79, "oldest queued bigdisk 9"])
case("O3 public, the oldest queued job waited 60 s (under OW 90 s): both pools full, the shorter hosted queue",
     pool(h=10, s2=2, extra=[jobj(101, "queued", SH, age=60)]), HOSTED, HOSTED, ["both pools full: hosted 0 queued, self-hosted 1 queued"], [V79])
case("O4 private repository, 900 s wait: both pools full, the shorter hosted queue",
     pool(h=10, s2=2, extra=OLD_D), HOSTED, HOSTED, ["both pools full: hosted 0 queued, self-hosted 1 queued"], [V79], private="true")
case("O5 visibility not read (PRIVATE empty), 900 s wait: both pools full, the shorter hosted queue",
     pool(h=10, s2=2, extra=OLD_D), HOSTED, HOSTED, ["both pools full: hosted 0 queued, self-hosted 1 queued"], [V79], private="")
case("O6 hosted share used (10 of 10) but no hosted job queued, 900 s self-hosted wait: hosted (v1.79)",
     pool(h=10, s2=2, extra=OLD_D), HOSTED, HOSTED, [V79, "hosted 10, CI_HOSTED_SHARE 10"])
case("O7 an old in-progress self-hosted job is no wait: self-hosted",
     pool(h=10, s2=1, extra=[jobj(101, "in_progress", SH, age=3600)]), SELF, SELF_D, ["oldest queued bigdisk 0s, bigdisk-docker 0s"], ["overflow"])
case("O8 an old queued hosted job is no self-hosted wait; at the hosted share it is a hosted backlog: self-hosted (v1.86.1)",
     pool(h=10, s2=2, extra=[jobj(101, "queued", U, age=3600)]), SELF, SELF_D, ["bigdisk-docker 0s", "hosted backlogged (v1.86.1)"], ["overflow:", V79])
case("O9 a created_at with fractional seconds is read",
     pool(h=10, s2=2, extra=[dict(jobj(101, "queued", SH), created_at=iso(900)[:-1] + ".250Z")]), HOSTED, HOSTED, [V79])

# W. v1.79 two-way overflow (Tenant Agent order 05:45Z 12-03): a backlog is a
# queued job of this repository older than OW (90 s).
HB = "hosted backlogged (v1.86.1)"
OLD_H = [jobj(101, "queued", U, age=120)]
# The step reports the age against its own clock, which reads a second or
# more after the fixture stamps it, so W1 accepts 120 s to 129 s.
WAITED_120 = re.compile(r"waited 12[0-9]s")
case("W1 hosted at its share with a real hosted backlog (120 s), self-hosted under its caps: self-hosted (v1.86.1, owner order 12-11)",
     pool(h=9, extra=OLD_H), SELF, SELF_D, [HB, WAITED_120, "under their caps", "run on the Dells"], ["::warning::"])
case("W1b matrix legs held by max-parallel (queued 120 s, hosted 6 of 10) are no backlog: hosted",
     pool(h=3, extra=OLD_H * 3), HOSTED, HOSTED, [HF], [HB])
case("W2 hosted backlogged at its share, bigdisk at C1: not the backlog overflow; both pools full, the shorter self-hosted queue (v1.86.1)",
     pool(h=9, s1=10, extra=OLD_H), SELF, SELF_D, ["both pools full: hosted 1 queued, self-hosted 0 queued"], [HB])
case("W2b hosted backlogged at its share, bigdisk-docker would pass C2 with this run's jobs: both pools full, not the backlog overflow",
     pool(h=9, s2=6, extra=OLD_H), SELF, SELF_D, ["both pools full"], [HB])
case("W2c hosted backlogged, a self-hosted job of this repository queued (under OW): both full, the shorter queue, hosted",
     pool(h=9, extra=OLD_H * 1 + [jobj(101, "queued", SH, age=30) for _ in range(2)]), HOSTED, HOSTED,
     ["both pools full: hosted 1 queued, self-hosted 2 queued"], [HB])
case("W3 both backlogged (hosted 120 s at its share, self-hosted 900 s): both pools full, equal queues self-hosted",
     pool(h=9, s2=2, extra=OLD_H + OLD_D), SELF, SELF_D, ["both pools full: hosted 1 queued, self-hosted 1 queued"], [HB, V79])
case("W4 both backlogged, both full: shorter queue (hosted 1 queued, self-hosted 1 queued) self-hosted",
     pool(h=9, s1=10, extra=OLD_H + OLD_1), SELF, SELF_D, ["both pools full"], [HB, V79])
case("W5 private repository, self-hosted backlogged, hosted at its share: no v1.79, both pools full, hosted",
     pool(h=10, s2=1, extra=OLD_D), HOSTED, HOSTED, ["both pools full"], [V79], private="true")
case("W6 private repository, hosted backlogged at its share: no v1.79, the hosted pool is full",
     pool(h=9, extra=OLD_H), SELF, SELF_D, ["the hosted pool is full (10 of 10)"], [HB], private="true")
case("W7 a hosted wait under OW (80 s) is no backlog",
     pool(h=9, extra=[jobj(101, "queued", U, age=80)]), SELF, SELF_D, ["the hosted pool is full (10 of 10)"], [HB])
case("W8 go-qrdb 05:43Z shape: hosted 124 over its share 30, bigdisk-docker 9 of 9 with jobs queued 300 s, no hosted queue: hosted",
     pool(h=124, s2=9, s2q=0, extra=[jobj(101, "queued", SH, age=300) for _ in range(5)]), HOSTED, HOSTED, [V79], hs="30", c2="9")
case("W9 hosted backlogged at its share, self-hosted use higher but under its caps: self-hosted (v1.86.1)",
     pool(h=9, s1=8, s2=4, extra=OLD_H), SELF, SELF_D, [HB])

# V. v1.64 (owner direction 12-01) made every value but `balanced` hosted;
# v1.86.1 (owner order 12-11, ruling 1959): only hosted, self-hosted and
# balanced are values, and any other fails preflight with an ::error::,
# no output and no call, on every event, a fork's pull request included.
V64 = "ci-template v1.64"
V861 = "ci-template v1.86.1"
POOL_ERR = "is not hosted, self-hosted or balanced"
case("V1 CI_RUNNER_POOL unset, push to main: preflight fails, no output, no API call (v1.86.1)",
     pool(h=9, s1=0), None, None, ["::error::", "CI_RUNNER_POOL=''", POOL_ERR, V861], [V64, "overflow:"], calls=0, rc_want=1, pool=None)
case("V2 CI_RUNNER_POOL empty, same-repo pull request: preflight fails",
     pool(h=9), None, None, ["::error::", POOL_ERR], [V64], calls=0, rc_want=1, pool="", event="pull_request", head="o/r",
     ref="refs/pull/1/merge")
case("V3 CI_RUNNER_POOL unset, merge_group on the queue ref: preflight fails",
     pool(h=9), None, None, ["::error::", POOL_ERR], [V64], calls=0, rc_want=1, pool=None, event="merge_group",
     ref="refs/heads/gh-readonly-queue/main/pr-1-0123456789abcdef0123456789abcdef01234567")
for label, v, shown in (("selfhosted", "selfhosted", "selfhosted"), ("self_hosted", "self_hosted", "self_hosted"),
                        ("Balanced", "Balanced", "Balanced"), ("HOSTED", "HOSTED", "HOSTED"),
                        ("a trailing space", "balanced ", "balanced?"), ("a newline", "hosted\nx", "hosted?x"),
                        ("a quote", 'balanced"', "balanced?"), ("on", "on", "on")):
    case(f"V4 CI_RUNNER_POOL {label}: preflight fails with an error naming the value",
         pool(h=9), None, None, ["::error::", f"CI_RUNNER_POOL='{shown}'", POOL_ERR], [V64], calls=0, rc_want=1, pool=v)
case("V4b a fork's pull request with CI_RUNNER_POOL invalid: preflight fails too (the value is checked first)",
     pool(h=9), None, None, ["::error::", POOL_ERR], ["a fork"], calls=0, rc_want=1, pool="x", event="pull_request", head="fork/r")
case("V5 CI_RUNNER_POOL unset, main labels set: preflight fails, the main labels unread",
     pool(h=9), None, None, ["::error::", POOL_ERR], ["main-only"], calls=0, rc_want=1, pool=None, ml="m1", mld="m1-docker")
# v1.66: under `balanced`, a merge_group run on
# its queue ref is balanced like a same-repository pull request.
QREF = "refs/heads/gh-readonly-queue/main/pr-1-0123456789abcdef0123456789abcdef01234567"
case("V6 CI_RUNNER_POOL=balanced, merge_group, hosted at its share: self-hosted (v1.66)",
     pool(h=10, s1=0), SELF, SELF_D, ["run on the Dells"], [V64, "not a push to main"], pool="balanced",
     event="merge_group", ref=QREF)
case("V8 CI_RUNNER_POOL=balanced, merge_group, hosted below its share: hosted first, not the event case",
     pool(h=2, s1=5), HOSTED, HOSTED, ["hosted 2 of CI_HOSTED_SHARE=10"], [V64, "not a push to main"],
     pool="balanced", event="merge_group", ref=QREF)
case("V9 CI_RUNNER_POOL=balanced, merge_group with main labels set: balanced, never the main-only label",
     pool(h=10, s1=0), SELF, SELF_D, ["run on the Dells"], ["m1", V64], pool="balanced",
     event="merge_group", ref=QREF, ml="m1", mld="m1-docker")
case("V10 CI_RUNNER_POOL=balanced, merge_group off a queue ref: hosted by the event case",
     pool(h=9, s1=0), HOSTED, HOSTED, ["not a push to main, a pull request or a merge queue run"], [V64],
     calls=0, pool="balanced", event="merge_group", ref="refs/heads/main")
case("V11 CI_RUNNER_POOL=balanced, schedule: hosted by the event case",
     pool(h=9, s1=0), HOSTED, HOSTED, ["not a push to main, a pull request or a merge queue run"], [V64],
     calls=0, pool="balanced", event="schedule", ref="refs/heads/main")
case("V7 CI_RUNNER_POOL=balanced, push to main, hosted at its share: self-hosted (v1.63 unchanged)",
     pool(h=10, s1=0), SELF, SELF_D, [], [V64], pool="balanced")

# T. v1.86.1 (owner order 12-11, ruling 1959): the toggle. `hosted`: every
# job hosted, no count, nothing else read. `self-hosted`: every job on the
# pools that can take it, no count, the caps unread; a fork's pull request
# and a refused event stay hosted; the main-only and queue labels still
# apply. `balanced` is every case above.
HOSTED_NOTE = "CI_RUNNER_POOL=hosted; every job of this run takes the GitHub-hosted default"
SELF_NOTE = "CI_RUNNER_POOL=self-hosted; this run's jobs run on the self-hosted pools"
QR = "refs/heads/gh-readonly-queue/main/pr-1-0123456789abcdef0123456789abcdef01234567"
for label, kw in (("push to main", {}),
                  ("same-repository pull request", dict(event="pull_request", head="o/r", ref="refs/pull/1/merge")),
                  ("merge_group", dict(event="merge_group", ref=QR))):
    case(f"T1 hosted, {label}, where balanced would pick self-hosted: hosted, a notice, no call",
         pool(h=10), HOSTED, HOSTED, ["::notice::", HOSTED_NOTE, V861], ["::warning::", "::error::"], calls=0, pool="hosted", **kw)
    case(f"T2 self-hosted, {label}, where balanced would pick hosted: self-hosted, a notice, no call",
         pool(h=0, s1=10, s2=10), SELF, SELF_D, ["::notice::", SELF_NOTE, V861], ["::warning::", "::error::"], calls=0,
         pool="self-hosted", **kw)
case("T3 hosted with the caps and the share unset: hosted, no warning, no error",
     pool(h=1), HOSTED, HOSTED, [HOSTED_NOTE], ["::warning::", "::error::"], calls=0, pool="hosted", c1="", c2="", hs="")
case("T4 self-hosted with the caps and the share unset: self-hosted, the caps are not read",
     pool(h=1), SELF, SELF_D, [SELF_NOTE], ["::warning::", "::error::"], calls=0, pool="self-hosted", c1="", c2="", hs="")
case("T5 self-hosted, a fork's pull request: hosted, no call",
     pool(h=1), HOSTED, HOSTED, ["a fork"], [SELF_NOTE], calls=0, pool="self-hosted", event="pull_request", head="fork/r")
case("T6 self-hosted, a schedule run: hosted, the event the self-hosted runners refuse",
     pool(h=1), HOSTED, HOSTED, ["which the self-hosted runners refuse"], [SELF_NOTE], calls=0, pool="self-hosted", event="schedule")
case("T7 self-hosted, merge_group with the queue label: the pool lists with the queue label appended",
     pool(h=1), '["self-hosted","linux","x64","bigdisk","merge-queue"]', '["self-hosted","linux","x64","bigdisk-docker","merge-queue"]',
     [SELF_NOTE, "queue runner label merge-queue"], calls=0, pool="self-hosted", event="merge_group", ref=QR, ql="merge-queue")
case("T8 self-hosted, push to main with the main-only labels: the main-only lists",
     pool(h=1), '["self-hosted","linux","x64","m1"]', '["self-hosted","linux","x64","m1-docker"]',
     ["main-only runners"], [SELF_NOTE], calls=0, pool="self-hosted", ml="m1", mld="m1-docker")
case("T9 hosted, push to main with the main-only labels: hosted, the main labels unread",
     pool(h=1), HOSTED, HOSTED, [HOSTED_NOTE], ["main-only"], calls=0, pool="hosted", ml="m1", mld="m1-docker")
case("T10 hosted, merge_group with the queue label: hosted, no queue label",
     pool(h=1), HOSTED, HOSTED, [HOSTED_NOTE], ["merge-queue"], calls=0, pool="hosted", event="merge_group", ref=QR, ql="merge-queue")
case("T11 self-hosted off github.com: no selection",
     [], HOSTED, HOSTED, ["not github.com"], [SELF_NOTE], calls=0, pool="self-hosted", server="https://forge.example")
case("T12 balanced reads the API (the count is made)",
     pool(h=2, s1=5), HOSTED, HOSTED, [HF, "hosted 2 of"], [HOSTED_NOTE, SELF_NOTE], calls=3, pool="balanced")

# Q. v1.67 (Tenant Agent order 2026-12-01 19:03Z) as changed by v1.68:
# on a merge_group run, CI_QUEUE_RUNNER_LABEL replaces
# the pool label in every self-hosted list (<label>-docker for the host-Docker
# list, bigdisk-docker, which Integration reads); a push to main never takes
# it; unset or empty changes nothing; a pull request never takes it.
# v1.82 (Tenant Agent order 2026-12-09 03:34Z): the label is APPENDED to
# each self-hosted list, beside the pool label, never in its place.
V68 = "ci-template v1.68"
V82 = "ci-template v1.82"
QSELF = '["self-hosted","linux","x64","bigdisk","merge-queue"]'
QSELF_D = '["self-hosted","linux","x64","bigdisk-docker","merge-queue"]'
case("Q1 merge_group, CI_QUEUE_RUNNER_LABEL set: runner is exactly [self-hosted, linux, x64, bigdisk, merge-queue], with a notice (v1.82)",
     pool(h=10, s1=0), QSELF, QSELF_D, ["queue runner label merge-queue", V82],
     ["ci-template v1.67", V68, "merge-queue-docker"], event="merge_group", ref=QREF, ql="merge-queue")
case("Q1b merge_group, label set: the host-Docker list (runner_docker, Integration's) is exactly [..., bigdisk-docker, merge-queue], no -docker queue label",
     pool(h=10, s1=0), QSELF, '["self-hosted","linux","x64","bigdisk-docker","merge-queue"]', [], ["merge-queue-docker"],
     event="merge_group", ref=QREF, ql="merge-queue")
case("Q1c merge_group, another label: appended as given, beside each pool label",
     pool(h=10, s1=0), '["self-hosted","linux","x64","bigdisk","q2"]', '["self-hosted","linux","x64","bigdisk-docker","q2"]',
     ["queue runner label q2"], ["q2-docker"], event="merge_group", ref=QREF, ql="q2")
case("Q2 merge_group, CI_QUEUE_RUNNER_LABEL unset: unchanged",
     pool(h=10, s1=0), SELF, SELF_D, [], [V68], event="merge_group", ref=QREF)
case("Q3 merge_group, CI_QUEUE_RUNNER_LABEL empty: unchanged",
     pool(h=10, s1=0), SELF, SELF_D, [], [V68], event="merge_group", ref=QREF, ql="")
case("Q4 push to main, CI_QUEUE_RUNNER_LABEL set: the pool lists, no queue label (v1.68)",
     pool(h=10, s1=0), SELF, SELF_D, ["run on the Dells"], [V68, "merge-queue"], ql="merge-queue")
case("Q5 push to main, CI_QUEUE_RUNNER_LABEL unset: unchanged",
     pool(h=10, s1=0), SELF, SELF_D, [], [V68])
case("Q6 push to main, CI_QUEUE_RUNNER_LABEL empty: unchanged",
     pool(h=10, s1=0), SELF, SELF_D, [], [V68], ql="")
case("Q7 pull request, CI_QUEUE_RUNNER_LABEL set: never taken",
     pool(h=10, s1=0), SELF, SELF_D, [], [V68, "merge-queue"], event="pull_request", head="o/r",
     ref="refs/pull/1/merge", ql="merge-queue")
case("Q8 pull request, CI_QUEUE_RUNNER_LABEL unset: unchanged",
     pool(h=10, s1=0), SELF, SELF_D, [], [V68], event="pull_request", head="o/r", ref="refs/pull/1/merge")
case("Q9 merge_group, label set, hosted below its share: the queue lists, not hosted (v1.89.0; hosted before it)",
     pool(h=2, s1=5), QSELF, QSELF_D, ["merge queue units first (v1.89.0)", V82], [V68], event="merge_group", ref=QREF, ql="merge-queue")
case("Q10 merge_group, label set, CI_RUNNER_POOL unset: preflight fails, no label (v1.86.1)",
     pool(h=9), None, None, ["::error::"], [V68, "merge-queue\""], calls=0, rc_want=1, pool=None, event="merge_group", ref=QREF,
     ql="merge-queue")
case("Q11 push to main with the main-only labels and the queue label: the main-only lists unchanged, no queue label (v1.68)",
     pool(h=9), '["self-hosted","linux","x64","m1"]', '["self-hosted","linux","x64","m1-docker"]',
     ["main-only runners"], [V68, "merge-queue"], calls=0, ml="m1", mld="m1-docker", ql="merge-queue")
case("Q11b push to main with the main-only labels, queue label unset: the main-only lists (v1.63)",
     pool(h=9), '["self-hosted","linux","x64","m1"]', '["self-hosted","linux","x64","m1-docker"]',
     ["main-only runners"], [V68], calls=0, ml="m1", mld="m1-docker")
case("Q12 merge_group, an invalid CI_QUEUE_RUNNER_LABEL: unchanged, with a warning",
     pool(h=10, s1=0), SELF, SELF_D, ["is not a runner label", V68], ["queue runner label"], event="merge_group", ref=QREF, ql='bad","x')
case("Q12b push to main, an invalid CI_QUEUE_RUNNER_LABEL: unchanged, never read, no warning",
     pool(h=10, s1=0), SELF, SELF_D, [], ["CI_QUEUE_RUNNER_LABEL", V68], ql='bad","x')
case("Q13 a fork's pull request, label set: hosted, no label",
     pool(h=9), HOSTED, HOSTED, [], [V68], calls=0, event="pull_request", head="f/r", ref="refs/pull/1/merge", ql="merge-queue")
case("Q14 off github.com, label set: no selection, no label",
     pool(h=9), HOSTED, HOSTED, [], [V68], calls=0, server="https://forge.example", event="merge_group", ref=QREF, ql="merge-queue")
case("Q15 merge_group with the main labels and the queue label: queue lists only, never the main-only label",
     pool(h=10, s1=0), QSELF, QSELF_D, ["queue runner label merge-queue"], ['"m1'], event="merge_group", ref=QREF,
     ml="m1", mld="m1-docker", ql="merge-queue")

# M. v1.89.0 (2026-12-26): the queue units first.
MF, MO = "merge queue units first (v1.89.0)", "merge queue overflow (v1.89.0)"
MQ = dict(event="merge_group", ref=QREF, ql="merge-queue")
QB1 = ["self-hosted", "linux", "x64", "bigdisk", "merge-queue"]
QB2 = ["self-hosted", "linux", "x64", "bigdisk-docker", "merge-queue"]
case("M1 merge_group, nothing runs anywhere: the queue lists", pool(), QSELF, QSELF_D, [MF], [HF], **MQ)
case("M2 merge_group, both self-hosted caps reached and jobs of other events queued there: still the queue lists",
     pool(s1=10, s1q=3, s2=10, s2q=9), QSELF, QSELF_D, [MF], ["the self-hosted pool is full"], **MQ)
case("M3 merge_group, a pool job without the queue label queued 900 s, public repository: still the queue lists",
     pool(extra=[jobj(101, "queued", SH, 900)]), QSELF, QSELF_D, [MF], ["two-way overflow", MO], **MQ)
case("M4 merge_group, a queue job queued 900 s, no hosted job queued: hosted, the overflow",
     pool(extra=[jobj(101, "queued", QB2, 900)]), HOSTED, HOSTED, [MO], [MF], **MQ)
case("M4b the same on the plain queue list", pool(extra=[jobj(101, "queued", QB1, 900)]), HOSTED, HOSTED, [MO], [MF], **MQ)
case("M5 merge_group, a queue job queued 30 s: the queue lists",
     pool(extra=[jobj(101, "queued", QB2, 30)]), QSELF, QSELF_D, [MF], [MO], **MQ)
case("M6 merge_group, a queue job queued 900 s but a hosted job queued 7200 s: the queue lists, the shorter wait",
     pool(extra=[jobj(101, "queued", QB2, 900), jobj(101, "queued", U, 7200)]), QSELF, QSELF_D, [MF], [MO], **MQ)
case("M7 merge_group, an old queue job in progress is no wait: the queue lists",
     pool(extra=[jobj(101, "in_progress", QB2, 9000)]), QSELF, QSELF_D, [MF], [MO], **MQ)
case("M8 merge_group, the label unset, hosted below its share: hosted first, as before",
     pool(h=2), HOSTED, HOSTED, [HF], [MF, MO], event="merge_group", ref=QREF)
case("M9 pull request, the queue label set, hosted below its share: hosted first, as before",
     pool(h=2), HOSTED, HOSTED, [HF], [MF, MO], event="pull_request", head="o/r", ref="refs/pull/1/merge", ql="merge-queue")
case("M10 merge_group, CI_RUNNER_POOL=hosted: every job hosted, no count", pool(), HOSTED, HOSTED, [], [MF, MO], calls=0, pool="hosted", **MQ)
case("M11 merge_group, an invalid label, hosted below its share: hosted first, as before",
     pool(h=2), HOSTED, HOSTED, [HF], [MF, MO], event="merge_group", ref=QREF, ql='bad","x')

# P. v1.88.0 (2026-12-26): CI_PR_RUNNER_LABEL.
V88 = "ci-template v1.88.0"
PSELF = '["self-hosted","linux","x64","bigdisk","pr-tier"]'
PSELF_D = '["self-hosted","linux","x64","bigdisk-docker","pr-tier"]'
PR = dict(event="pull_request", head="o/r", ref="refs/pull/1/merge")
case("P1 pull request, CI_PR_RUNNER_LABEL set: the label beside each pool label, with a notice; no queue label",
     pool(h=10, s1=0), PSELF, PSELF_D, ["a pull_request run", "the label pr-tier", V88], ["merge-queue\"", V82], pl="pr-tier", ql="merge-queue", **PR)
case("P2 push to main, label set: the label beside each pool label",
     pool(h=10, s1=0), PSELF, PSELF_D, ["a push run", V88], [V82], pl="pr-tier", ql="merge-queue")
case("P3 merge_group, both labels set: the queue label only, never pr-tier",
     pool(h=10, s1=0), QSELF, QSELF_D, [V82], ["pr-tier", V88], event="merge_group", ref=QREF, pl="pr-tier", ql="merge-queue")
case("P4 merge_group, only CI_PR_RUNNER_LABEL set: the pool lists, never pr-tier",
     pool(h=10, s1=0), SELF, SELF_D, [], ["pr-tier", V88], event="merge_group", ref=QREF, pl="pr-tier")
case("P5 pull request, label unset: unchanged", pool(h=10, s1=0), SELF, SELF_D, [], [V88], **PR)
case("P6 push to main, label empty: unchanged", pool(h=10, s1=0), SELF, SELF_D, [], [V88], pl="")
case("P7 pull request, an invalid label: unchanged, with a warning",
     pool(h=10, s1=0), SELF, SELF_D, ["CI_PR_RUNNER_LABEL=", "is not a runner label", V88], ["::notice::runner selection: a pull_request run"], pl='bad","x', **PR)
case("P8 push to main with the main-only labels: the main-only lists, never pr-tier",
     pool(h=9), '["self-hosted","linux","x64","m1"]', '["self-hosted","linux","x64","m1-docker"]',
     ["main-only runners"], ["pr-tier", V88], calls=0, ml="m1", mld="m1-docker", pl="pr-tier")
case("P9 a fork's pull request, label set: hosted, no label",
     pool(h=9), HOSTED, HOSTED, [], ["pr-tier", V88], calls=0, event="pull_request", head="f/r", ref="refs/pull/1/merge", pl="pr-tier")
case("P10 pull request, label set, hosted below its share: hosted, no label",
     pool(h=2, s1=5), HOSTED, HOSTED, [], ["pr-tier", V88], pl="pr-tier", **PR)
case("P11 pull request, CI_RUNNER_POOL=self-hosted: the label beside each pool label",
     pool(h=0), PSELF, PSELF_D, [V88], [], calls=0, pool="self-hosted", pl="pr-tier", **PR)

print(f"{'ALL PASS' if not FAILS else f'{FAILS} FAILED'}")
sys.exit(1 if FAILS else 0)
