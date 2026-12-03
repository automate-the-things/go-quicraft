"""Behavioural tests of ci-template v1.72's merge_group proof (ruling 1744
item 405): on github.com a push to main skips its test jobs when a
successful merge_group run of this workflow on the same commit has a green
CI Gate and Integration job.

The schedule guard step (`Is a main push run of this workflow in flight?`)
runs under bash with a fake curl on PATH that answers by URL:

  P1   a green merge_group run on the commit: verdict proven, proof its id
  P2   the newest run whose CI Gate and Integration succeeded is taken
  P3   CI Gate not success: no proof, verdict run
  P4   no Integration job in the run: no proof
  P5   an Integration job skipped: no proof
  P6   no merge_group run on the commit: verdict run
  P7   the runs read fails (HTTP 500): verdict run, warning, empty proof
  P8   the jobs read fails: verdict run, warning, empty proof
  P9   no job token: verdict run, no API call
  P10  a schedule run, a pull_request and a merge_group run on github.com
       are never proven, and make no proof call
  P11  a run listed with another head_sha or event is ignored

Run: python3 -I test/buildgates/testdata/main-proof-tests.py [ci.yml]
"""
import json
import os
import re
import stat
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL (go-quicraft): this repository keeps the script under
# test/buildgates/testdata, three levels below .github/workflows/ci.yml.
CI = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "..", "..", ".github", "workflows", "ci.yml")
failures = []
SHA = "a" * 40


def check(cond, msg):
    if not cond:
        failures.append(msg)
        print(f"FAIL: {msg}")
    else:
        print(f"PASS: {msg}")


def step_script(text, name):
    m = re.search(r"\n      - name: " + re.escape(name) + r"\n(?:        [^\n]*\n)*?        run: \|\n((?:          [^\n]*\n|\n)*)", text)
    if not m:
        return None
    return "\n".join(line[10:] for line in m.group(1).splitlines())


# Answers by URL: the runs list from $FAKE_DIR/runs, a run's jobs from
# $FAKE_DIR/jobs.<id>. A file's first line is the HTTP code. Every URL is
# logged to $FAKE_DIR/urls.
FAKE_CURL = r"""#!/bin/bash
out= url=
while [ $# -gt 0 ]; do
  case "$1" in -o) out=$2; shift 2;; -H|-w|--max-time) shift 2;; -*) shift;; *) url=$1; shift;; esac
done
echo "$url" >> "$FAKE_DIR/urls"
case "$url" in
  */actions/workflows/ci.yml/runs\?*) f="$FAKE_DIR/runs";;
  */actions/runs/*/jobs\?*) id=${url%/jobs\?*}; id=${id##*/}; f="$FAKE_DIR/jobs.$id";;
  *) f=/nonexistent;;
esac
if [ ! -f "$f" ]; then printf 404; exit 0; fi
head -1 "$f" | tr -d '\n'; tail -n +2 "$f" > "${out:-/dev/null}"
"""


def run(script, runs=None, jobs=None, event="push", ref="refs/heads/main",
        server="https://github.com", token="placeholder"):
    """runs: (code, list of run dicts); jobs: {id: (code, list of (name, conclusion))}."""
    with tempfile.TemporaryDirectory() as d:
        bindir = os.path.join(d, "bin")
        os.mkdir(bindir)
        p = os.path.join(bindir, "curl")
        with open(p, "w") as f:
            f.write(FAKE_CURL)
        os.chmod(p, stat.S_IRWXU)
        if runs is not None:
            with open(os.path.join(d, "runs"), "w") as f:
                f.write(f"{runs[0]}\n{json.dumps({'total_count': len(runs[1]), 'workflow_runs': runs[1]})}\n")
        for i, (code, js) in (jobs or {}).items():
            with open(os.path.join(d, f"jobs.{i}"), "w") as f:
                f.write(f"{code}\n{json.dumps({'jobs': [{'name': n, 'conclusion': c} for n, c in js]})}\n")
        out = os.path.join(d, "output")
        open(out, "w").close()
        env = {"PATH": bindir + ":" + os.environ.get("PATH", "/usr/bin:/bin"),
               "FAKE_DIR": d, "RUNNER_TEMP": d, "GITHUB_OUTPUT": out,
               "HOLD": "", "EVENT": event, "SERVER": server, "REF": ref,
               "HEAD_REF": "" if event != "pull_request" else "feature", "SHA": SHA,
               "RUNS_API": "", "REPO_API": "",
               "GH_RUNS_API": "https://api.github.com/repos/o/r/actions/workflows/ci.yml/runs",
               "GH_REPO_API": "https://api.github.com/repos/o/r",
               "JOB_TOKEN": token, "BOT": ""}
        r = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
        o = open(out).read()
        urls = open(os.path.join(d, "urls")).read().split() if os.path.exists(os.path.join(d, "urls")) else []
    v = re.search(r"^verdict=(.*)$", o, re.M)
    pr = re.search(r"^proof=(.*)$", o, re.M)
    return (v.group(1) if v else None), (pr.group(1) if pr else None), r.stdout + r.stderr, urls


def mg(i, sha=SHA, event="merge_group"):
    return {"id": i, "event": event, "head_sha": sha, "conclusion": "success", "status": "completed"}


GREEN = [("Preflight [changed files, schedule guard, architecture gates]", "success"),
         ("Integration [integration image]", "success"), ("CI Gate", "success")]


def main():
    text = open(CI).read()
    guard = step_script(text, "Is a main push run of this workflow in flight?")
    check(guard is not None and "${{" not in guard, "P0 the guard step is found and its script reads only env")
    if guard is None:
        sys.exit(1)
    check("GH_RUNS_API: ${{ github.api_url }}/repos/${{ github.repository }}/actions/workflows/ci.yml/runs" in text,
          "P0a the guard reads github.com's runs API from github.api_url")

    v, p, out, urls = run(guard, runs=(200, [mg(7)]), jobs={7: (200, GREEN)})
    check(v == "proven" and p == "7", f"P1 a green merge_group run proves the push: {v!r} {p!r} {out[-300:]}")
    check(any("event=merge_group" in u and f"head_sha={SHA}" in u and "status=success" in u for u in urls),
          f"P1a the runs read filters event, head_sha and status: {urls}")

    v, p, out, _ = run(guard, runs=(200, [mg(5), mg(9), mg(8)]),
                       jobs={9: (200, [("CI Gate", "failure"), ("Integration [integration image]", "success")]),
                             8: (200, GREEN), 5: (200, GREEN)})
    check(v == "proven" and p == "8", f"P2 the newest run with a green gate and full tier is taken: {v!r} {p!r}")

    v, p, out, _ = run(guard, runs=(200, [mg(7)]),
                       jobs={7: (200, [("CI Gate", "failure"), ("Integration [integration image]", "success")])})
    check(v == "run" and p == "", f"P3 CI Gate not success: no proof: {v!r} {p!r}")

    v, p, out, _ = run(guard, runs=(200, [mg(7)]), jobs={7: (200, [("CI Gate", "success")])})
    check(v == "run" and p == "", f"P4 no Integration job: no proof: {v!r} {p!r}")

    v, p, out, _ = run(guard, runs=(200, [mg(7)]),
                       jobs={7: (200, [("CI Gate", "success"), ("Integration [integration image]", "skipped")])})
    check(v == "run" and p == "", f"P5 a skipped Integration job: no proof: {v!r} {p!r}")

    v, p, out, _ = run(guard, runs=(200, []))
    check(v == "run" and p == "" and "no successful merge_group run" in out, f"P6 no merge_group run: {v!r} {p!r}")

    v, p, out, _ = run(guard, runs=(500, []))
    check(v == "run" and p == "" and "could not be read" in out, f"P7 a failed runs read runs the full tier: {v!r} {p!r}")

    v, p, out, _ = run(guard, runs=(200, [mg(7)]), jobs={7: (502, [])})
    check(v == "run" and p == "" and "could not be read" in out, f"P8 a failed jobs read runs the full tier: {v!r} {p!r}")

    v, p, out, urls = run(guard, runs=(200, [mg(7)]), jobs={7: (200, GREEN)}, token="")
    check(v == "run" and p == "" and urls == [], f"P9 no job token: full tier, no call: {v!r} {p!r} {urls}")

    for ev, ref in (("schedule", "refs/heads/main"), ("pull_request", "refs/pull/1/merge"),
                    ("merge_group", "refs/heads/gh-readonly-queue/main/pr-1-x")):
        v, p, out, urls = run(guard, runs=(200, [mg(7)]), jobs={7: (200, GREEN)}, event=ev, ref=ref)
        check(v == "run" and p == "" and urls == [], f"P10 a {ev} run is never proven: {v!r} {p!r} {urls}")

    v, p, out, _ = run(guard, runs=(200, [mg(7, sha="b" * 40), mg(6, event="pull_request")]),
                       jobs={7: (200, GREEN), 6: (200, GREEN)})
    check(v == "run" and p == "", f"P11 a listed run on another commit or event is ignored: {v!r} {p!r}")

    print(f"\n{len(failures)} failure(s)")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
