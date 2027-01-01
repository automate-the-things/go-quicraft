#!/usr/bin/env python3
"""code-review.yml v5.23.0: CODEX_REVIEW=off makes no `codex` job.

  P  the probe step's own script: `off` reads absent with no API call; unset
     or any other value goes on to the reads
  E  the outputs and the review job's condition, evaluated: with `off` the
     review job is skipped on every route and every scope, and the check
     named `Code Review (codex)` is the gate, which runs, never a skipped job
  V  version, changelog, README and Docs Gate name this suite

Run: python3 -I software/templates/github-actions/testdata/code-review-v5230-tests.py
"""
import itertools
import os
import pathlib
import re
import subprocess
import sys
import tempfile

import yaml

HERE = pathlib.Path(__file__).resolve()
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent.parent / "code-review.yml"
SRC = WORKFLOW.read_text()
JOBS = yaml.safe_load(SRC)["jobs"]
FAILS = []


def check(name, ok, detail=""):
    print(("PASS: " if ok else "FAIL: ") + name)
    if not ok:
        FAILS.append(name)
        print("  " + str(detail)[:600])


# ---- P ---------------------------------------------------------------------
STEP = next(s for s in JOBS["runner"]["steps"] if s.get("id") == "probe")


def probe(value):
    with tempfile.TemporaryDirectory() as d:
        b = pathlib.Path(d, "bin")
        b.mkdir()
        curl = b / "curl"
        curl.write_text(f"#!/bin/sh\necho call >> {d}/calls\nexit 22\n")
        curl.chmod(0o755)
        out = pathlib.Path(d, "out")
        out.touch()
        env = {"PATH": f"{b}:{os.environ['PATH']}", "GITHUB_OUTPUT": str(out), "GITHUB_RUN_ID": "500", "GH_API_TOKEN": "x",
               "REPO_API": "https://api.test/repos/o/r", "NO_RUNNER_AFTER": "600", "CODEX_ATTEMPT_JQ": ""}
        if value is not None:
            env["CODEX_REVIEW"] = value
        r = subprocess.run(["bash", "-c", STEP["run"]], cwd=d, env=env, capture_output=True, text=True, timeout=60)
        return r.returncode, out.read_text(), pathlib.Path(d, "calls").exists(), r.stdout + r.stderr


rc, out, called, log = probe("off")
check("P1 off: absent, no API call", rc == 0 and out == "codex_runner=absent\n" and not called, (rc, out, called, log))
for v in (None, "", "on", "OFF", "off "):
    rc, out, called, log = probe(v)
    check(f"P2 {v!r}: the reads go on, and an unread API is present", rc == 0 and out == "codex_runner=present\n" and called, (rc, out, called, log))
check("P3 the step reads the variable", STEP["env"]["CODEX_REVIEW"] == "${{ vars.CODEX_REVIEW }}")


# ---- E: a small evaluator of the expressions these jobs use -----------------
def strip(e):
    e = str(e).strip()
    return e[3:-2].strip() if e.startswith("${{") and e.endswith("}}") else e


FUNCS = {"startsWith": lambda s, x: str(s).lower().startswith(x.lower()), "contains": lambda s, x: x in s}


def ev(expr, ctx):
    toks = re.findall(r"'[^']*'|&&|\|\||==|!=|!|\(|\)|[A-Za-z_][\w.\-*]*|\S", strip(expr))
    py = []
    i = 0
    while i < len(toks):
        t = toks[i]
        if t in ("always", "cancelled") and toks[i + 1:i + 3] == ["(", ")"]:
            py.append("True" if t == "always" else "False")
            i += 3
            continue
        if t in FUNCS and toks[i + 1:i + 2] == ["("]:
            py.append(t)
        elif t in ("true", "false"):
            py.append(t.capitalize())
        elif re.match(r"[A-Za-z_]", t):
            if t not in ctx:
                raise KeyError(t)
            py.append(repr(ctx[t]))
        else:
            py.append({"&&": " and ", "||": " or ", "!": " not "}.get(t, t))
        i += 1
    return eval("".join(py), {"__builtins__": {}, **FUNCS})


EVENTS = [("ready_for_review", ""), ("synchronize", ""), ("labeled", "code-review"), ("labeled", "bug"),
          ("unlabeled", "needs-owner"), ("opened", ""), ("reopened", "")]


def heads(var):
    for (action, label), chosen, probed, code in itertools.product(EVENTS, ("codex", "claude"), ("present", "absent"), ("true", "false")):
        skipped = chosen == "claude"
        ctx = {"vars.CODEX_REVIEW": var, "steps.route.outputs.reviewer": chosen,
               "steps.probe.outputs.codex_runner": "" if skipped else ("absent" if var == "off" else probed),
               "github.server_url": "https://github.com", "github.event_name": "pull_request_target", "github.repository": "o/r",
               "github.event.action": action, "github.event.label.name": label, "github.event.pull_request.draft": False,
               "github.event.pull_request.labels.*.name": ["code-review", "task:ready"], "needs.scope.outputs.trusted": "true",
               "needs.scope.outputs.row": "true", "github.event.pull_request.state": "open", "github.event.pull_request.head.repo.full_name": "o/r",
               "needs.scope.outputs.code": code, "needs.scope.outputs.skip": "", "needs.scope.result": "success"}
        o = JOBS["runner"]["outputs"]
        ctx["needs.runner.outputs.codex_runner"] = ev(o["codex_runner"], ctx)
        ctx["needs.runner.outputs.route"] = ev(o["route"], ctx)
        yield (action, label, chosen, probed, code), ctx


ran = 0
bad = []
for key, ctx in heads("off"):
    if ctx["needs.runner.outputs.route"] != "claude" or ctx["needs.runner.outputs.codex_runner"] != "absent":
        bad.append((key, "route"))
    if ev(JOBS["review"]["if"], ctx):
        bad.append((key, "a codex job"))
    if ev(JOBS["review"]["name"], ctx) == "Code Review (codex)":
        bad.append((key, "a skipped job has the required name"))
    if ev(JOBS["gate"]["name"], ctx) != "Code Review (codex)" or not ev(JOBS["gate"]["if"], ctx):
        bad.append((key, "the gate does not hold the required name"))
    if not ev(JOBS["norunner"]["if"], ctx):
        bad.append((key, "Claude is not started"))
    ran += 1
check(f"E1 off: no codex job, the gate holds the required name and Claude's job runs, in all {ran} cases", ran == 56 and not bad, bad[:5])
on = {v: [bool(ev(JOBS["review"]["if"], c)) for _, c in heads(v)] for v in ("", "on")}
check("E2 unset or another value: a codex job is made where the route is codex", any(on[""]) and on[""] == on["on"], on)
check("E3 the review job alone runs on the codex runner", [n for n, j in JOBS.items() if strip(j.get("runs-on", "")) == "codex"] == ["review"])

# ---- V ---------------------------------------------------------------------
check("V1 the version", re.match(r"# code-review-template: v5\.(2[3-9]|[3-9]\d)\.\d+ ", SRC) is not None)
cl = WORKFLOW.parent / "CHANGELOG-code-review.md"
e = cl.read_text().split("\n# v5.23.0 ", 1) if cl.is_file() else []
check("V2 the changelog entry names this suite", len(e) == 2 and "code-review-v5230-tests.py" in e[1].split("\n# v5.22.0 ")[0])
if HERE.parents[1].name == "github-actions" and HERE.parents[2].name == "templates":
    check("V3 the README names this suite", "testdata/code-review-v5230-tests.py" in (WORKFLOW.parent / "README.md").read_text())
    docs = HERE.parents[4] / ".github" / "workflows" / "docs-ci.yml"
    check("V4 Docs Gate runs this suite", docs.is_file() and "testdata/code-review-v5230-tests.py" in docs.read_text())

print(f"{'ALL PASS' if not FAILS else f'{len(FAILS)} FAILED'} (code-review v5.23.0)")
sys.exit(1 if FAILS else 0)
