"""automerge-held-tests.py -- runs automerge.yml's held-CI handling as the
workflow runs it and asserts what it does.

LOCAL (go-quicraft). A CI Gate that passed as HELD (ci.yml Preflight's
`Hold a pull request run`) ran no build, tests or signatures. The code under
test is read out of the workflow file, not copied: the workflow-level
HOLD_LABELS and HELD_RUN_JQ, the merge job's held_reason() and the
restart-held job's run script. Each marker must be found exactly once, or the
test stops with FATAL (exit 9) and measures nothing. `api`, `gh` and `sleep`
are stubs: nothing reaches the network and nothing sleeps.

  S. Sources:
     1. automerge's HOLD_LABELS is ci.yml's HOLD_LABELS;
     2. restart-held's `if:` lists the same labels;
     3. check() asks held_reason after CI is green and before a PR is ready;
     4. the held predicate is written once, and both jobs use HELD_RUN_JQ;
     5. restart-held polls every 20 s for up to 900 s, under a job timeout
        longer than that.
  H. Readiness (held_reason, merge job):
     1. each hold label refuses the PR;
     2. no hold label and a held ci.yml run refuses the PR;
     3. no hold label and a ci.yml run that ran its jobs: ready;
     4. runs that cannot be read, no ci.yml run, or jobs that cannot be read
        refuse the PR (a held run cannot be ruled out).
  R. Restart (restart-held job):
     1. a completed held run is re-run at once;
     2. a run in progress when the label goes is waited for, then re-run
        when it ends held;
     3. a run in progress that ends having run its jobs is not re-run;
     4. a run still in progress after 15 minutes: a ::warning:: naming the
        run, exit 0, no re-run.

Run: python3 -I test/buildgates/testdata/automerge-held-tests.py
"""

import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[2]
AUTOMERGE = ROOT / ".github" / "workflows" / "automerge.yml"
CI = ROOT / ".github" / "workflows" / "ci.yml"

HELD_JOBS = {"jobs": [
    {"name": "Preflight", "conclusion": "success"},
    {"name": "Build", "conclusion": "skipped"},
    {"name": "Tests (unit)", "conclusion": "skipped"},
    {"name": "Signatures", "conclusion": "skipped"},
    {"name": "CI Gate", "conclusion": "success"},
]}
RAN_JOBS = {"jobs": [
    {"name": "Preflight", "conclusion": "success"},
    {"name": "Build", "conclusion": "success"},
    {"name": "Tests (unit)", "conclusion": "success"},
    {"name": "Signatures", "conclusion": "success"},
    {"name": "CI Gate", "conclusion": "success"},
]}

fails = []


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def once(pattern, text, what, flags=re.S | re.M):
    found = re.findall(pattern, text, flags)
    if len(found) != 1:
        fatal(f"{what}: found {len(found)} times, want 1")
    return found[0]


def check(ok, name, detail=""):
    print(f"{'PASS' if ok else 'FAIL'} {name}" + ("" if ok else f"\n    {detail}"))
    if not ok:
        fails.append(name)


def dedent(block, n):
    return "\n".join(l[n:] for l in block.split("\n"))


def key(path):
    return re.sub(r"[^A-Za-z0-9]", "_", path)


def held_reason(fn, env, tmp, labels, runs=None, runs_code="200", jobs=None, jobs_code="200"):
    """Runs held_reason() for PR 7 on head abc with the given API answers."""
    fix = pathlib.Path(tmp) / "fix"
    shutil.rmtree(fix, ignore_errors=True)
    fix.mkdir()

    def serve(path, code, body):
        (fix / (key(path) + ".code")).write_text(code)
        (fix / (key(path) + ".json")).write_text(json.dumps(body))

    serve("/issues/7/labels", "200", [{"name": l} for l in labels])
    if runs is not None:
        serve("/actions/runs?event=pull_request&head_sha=abc", runs_code, runs)
    if jobs is not None:
        serve("/actions/runs/42/jobs?limit=100", jobs_code, jobs)
    script = (
        "set -euo pipefail\nshopt -s inherit_errexit\n"
        "api() {\n"
        "  local f\n"
        "  f=\"$FIX/$(printf '%s' \"$2\" | tr -c 'A-Za-z0-9' _)\"\n"
        "  if [ -f \"$f.code\" ]; then cp \"$f.json\" \"$TMPD/api.json\"; cat \"$f.code\"; else echo 404; fi\n"
        "}\n"
        + fn.replace("/tmp/", "$TMPD/")
        + "\npr=7 head=abc\nheld_reason\n"
    )
    r = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=60,
                       env={**env, "FIX": str(fix), "TMPD": tmp})
    return r.returncode, r.stdout.strip(), r.stderr.strip()


FAKE_GH = r"""#!/bin/bash
# a stub gh: api [-X METHOD] PATH [--jq EXPR]
shift
method=GET
if [ "$1" = -X ]; then method=$2; shift 2; fi
path=$1; shift
jqx=.
if [ "${1:-}" = --jq ]; then jqx=$2; fi
echo "$method $path" >> "$STATE/calls"
case "$path" in
  */actions/workflows/ci.yml/runs*) body=$(cat "$STATE/runs.json") ;;
  */actions/runs/*/jobs*) body=$(cat "$STATE/jobs.json") ;;
  */actions/runs/*/rerun) exit 0 ;;
  */actions/runs/*)
    n=$(cat "$STATE/polls" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$STATE/polls"
    if [ "$n" -ge "$(cat "$STATE/complete_after")" ]; then s=completed; else s=in_progress; fi
    body="{\"status\":\"$s\"}" ;;
  *) exit 1 ;;
esac
printf '%s' "$body" | jq -r "$jqx"
"""

FAKE_SLEEP = """#!/bin/sh
echo "$1" >> "$STATE/sleeps"
"""


def restart(body, env, tmp, status, complete_after, jobs):
    state = pathlib.Path(tmp) / "state"
    shutil.rmtree(state, ignore_errors=True)
    state.mkdir()
    (state / "runs.json").write_text(json.dumps({"workflow_runs": [{"id": 42, "status": status}]}))
    (state / "jobs.json").write_text(json.dumps(jobs))
    (state / "complete_after").write_text(str(complete_after))
    r = subprocess.run(["bash", "-c", body], capture_output=True, text=True, timeout=120,
                       env={**env, "STATE": str(state), "PATH": f"{tmp}/bin:{os.environ['PATH']}",
                            "REPOSITORY": "o/r", "HEAD_SHA": "abc", "LABEL": "do-not-finish",
                            "GH_TOKEN": "placeholder"})
    calls = (state / "calls").read_text().splitlines() if (state / "calls").exists() else []
    sleeps = (state / "sleeps").read_text().split() if (state / "sleeps").exists() else []
    return r.returncode, r.stdout + r.stderr, calls, sleeps


def main():
    for tool in ("jq", "bash", "tr"):
        if shutil.which(tool) is None:
            fatal(f"{tool} is not on PATH")
    am = AUTOMERGE.read_text()
    ci = CI.read_text()

    hold = once(r"^env:\n  HOLD_LABELS: '([^']*)'\n", am, "automerge's workflow-level HOLD_LABELS")
    jq_prog = dedent(once(r"^  HELD_RUN_JQ: \|\n((?:    .*\n)+)", am, "automerge's HELD_RUN_JQ", re.M), 4)
    ci_hold = once(r"^          HOLD_LABELS: '([^']*)'$", ci, "ci.yml's HOLD_LABELS")
    rj = once(r"\n  restart-held:\n(.*)", am, "the restart-held job")
    if_list = json.loads(once(r"contains\(fromJSON\('(\[[^']*\])'\), github\.event\.label\.name\)", rj,
                              "restart-held's label list"))
    fn = once(r"\n(          held_reason\(\) \{\n.*?\n          \}\n)", am, "held_reason()")
    chk = once(r"\n          check\(\) \{\n(.*?)\n          \}\n", am, "check()")
    body = dedent(once(r"^        run: \|\n((?:          .*\n|\n)+)", rj, "restart-held's run script", re.M), 10)
    timeout = int(once(r"^    timeout-minutes: (\d+)$", rj, "restart-held's timeout-minutes"))
    poll = once(r"^          POLL_S: '(\d+)'$", rj, "restart-held's POLL_S")
    wait = once(r"^          WAIT_MAX_S: '(\d+)'$", rj, "restart-held's WAIT_MAX_S")

    # S
    check(hold.split() == ci_hold.split(), "S1 automerge's HOLD_LABELS is ci.yml's", f"{hold!r} vs {ci_hold!r}")
    check(sorted(if_list) == sorted(hold.split()), "S2 restart-held's if: lists the hold labels", str(if_list))
    i_ci, i_why, i_ready = chk.find('ci_state "$head"'), chk.find("why=$(held_reason)"), chk.find("is ready on $head")
    check(0 <= i_ci < i_why < i_ready, "S3 check() refuses a held PR after CI is green, before it is ready")
    check(am.count('all(.conclusion == "skipped")') == 1 and '--jq "$HELD_RUN_JQ"' in body
          and 'jq "$HELD_RUN_JQ"' in fn, "S4 the held predicate is written once; both jobs use HELD_RUN_JQ")
    check(poll == "20" and wait == "900" and timeout * 60 > int(wait) + 60,
          "S5 restart-held polls every 20 s for up to 15 minutes within its job timeout")

    env = {"PATH": os.environ["PATH"], "HOLD_LABELS": hold, "HELD_RUN_JQ": jq_prog,
           "POLL_S": poll, "WAIT_MAX_S": wait}
    with tempfile.TemporaryDirectory() as tmp:
        ci_runs = {"workflow_runs": [{"id": 41, "path": "code-review.yml@refs/pull/7/head"},
                                     {"id": 42, "path": "ci.yml@refs/pull/7/head"}]}
        # H
        for label in hold.split():
            rc, out, err = held_reason(fn, env, tmp, ["code-review", label], ci_runs, jobs=RAN_JOBS)
            check(rc == 0 and out == f"it carries the hold label {label}",
                  f"H1 the hold label {label} refuses the PR", f"rc={rc} out={out!r} err={err!r}")
        rc, out, err = held_reason(fn, env, tmp, ["code-review"], ci_runs, jobs=HELD_JOBS)
        check(rc == 0 and out.startswith("CI run 42 was held"), "H2 a held ci.yml run refuses the PR",
              f"rc={rc} out={out!r} err={err!r}")
        rc, out, err = held_reason(fn, env, tmp, ["code-review"], ci_runs, jobs=RAN_JOBS)
        check(rc == 0 and out == "", "H3 a ci.yml run that ran its jobs: ready", f"rc={rc} out={out!r} err={err!r}")
        for name, kw in (("runs unreadable", {"runs": {}, "runs_code": "500"}),
                         ("no ci.yml run", {"runs": {"workflow_runs": [ci_runs["workflow_runs"][0]]}}),
                         ("jobs unreadable", {"runs": ci_runs, "jobs": {}, "jobs_code": "500"})):
            rc, out, err = held_reason(fn, env, tmp, [], **kw)
            check(rc == 0 and out != "", f"H4 {name} refuses the PR", f"rc={rc} out={out!r} err={err!r}")

        # R
        bindir = pathlib.Path(tmp) / "bin"
        bindir.mkdir()
        for name, text in (("gh", FAKE_GH), ("sleep", FAKE_SLEEP)):
            (bindir / name).write_text(text)
            (bindir / name).chmod(0o755)
        rerun = "POST repos/o/r/actions/runs/42/rerun"
        rc, out, calls, sleeps = restart(body, env, tmp, "completed", 1, HELD_JOBS)
        check(rc == 0 and rerun in calls and not sleeps, "R1 a completed held run is re-run at once", out)
        rc, out, calls, sleeps = restart(body, env, tmp, "in_progress", 3, HELD_JOBS)
        check(rc == 0 and rerun in calls and sleeps == ["20"] * 3 and "re-running held CI run 42" in out,
              "R2 a run in progress is waited for, then re-run when it ends held", f"{out} sleeps={sleeps}")
        rc, out, calls, sleeps = restart(body, env, tmp, "queued", 2, RAN_JOBS)
        check(rc == 0 and rerun not in calls and len(sleeps) == 2 and "not held" in out,
              "R3 a run that ends having run its jobs is not re-run", f"{out} sleeps={sleeps}")
        rc, out, calls, sleeps = restart(body, env, tmp, "in_progress", 10**6, HELD_JOBS)
        check(rc == 0 and rerun not in calls and len(sleeps) == 45 and "::warning::" in out and "CI run 42" in out,
              "R4 a run still in progress after 15 minutes: a warning naming it, no re-run",
              f"{out} sleeps={len(sleeps)}")

    print(f"{'ALL PASS' if not fails else f'{len(fails)} FAILED'}")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
