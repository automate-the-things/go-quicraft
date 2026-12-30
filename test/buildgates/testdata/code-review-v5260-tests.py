"""code-review-v5260-tests.py -- the regression tests for code-review.yml
v5.26.0, code-review-on-ci.yml v1.1.4 and code-review-claude.yml v1.3.13
(issue #339 of the shared templates).

The conditions, functions and steps are read out of the workflows. The
conditions are evaluated; the steps run under bash and jq against a curl stub.
Nothing reaches the network and no model runs.

  A. An open or a reopen runs the codex job as `Code Review (codex)` on
     GitHub, and neither the hosted scope nor the hosted gate; a draft runs
     neither the review nor the gate; the Claude route, a fork head and Gitea are as before.
  B. code-review-on-ci.yml re-runs a hosted gate that waited for CI Gate:
     its failed jobs, or the whole run under REVIEW_GATE=status; a codex job
     is decided by its guard, or by its gate when the guard passed; one job that is done hides no other.
  C. The guard's CI Gate read before a frontier review carries the job's
     token, from a 0600 header file that is removed after it.
  D. code-review-claude.yml: under REVIEW_GATE=status a run, green or
     red, whose commit status `Code Review` is not success is re-run whole; else
     v1.3.12's rule holds: the hosted gate of a green run, or the failed jobs.
  E. The hosted gate, which reads CI Gate, has `checks: read`.
  F. code-review-claude.yml's not-code filter takes out a not-code section
     only: a file with a quoted name after one stays in the diff.
  G. code-review-claude.yml's fetch step (issue #405 there): a binary
     file that is only deleted is reviewed and named in the prompt; an added,
     changed, renamed or unclassifiable one makes Claude unavailable, and the
     reason names it; a file's text never counts as an entry.
  W. Wiring: the versions, the changelog, the README rows, Docs Gate, and
     cr_split takes this suite as a template suite.

Run: python3 -I code-review-v5260-tests.py [workflow]
"""
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import textwrap

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
SRC = WORKFLOW.read_text()
OC = (WORKFLOW.parent / "code-review-on-ci.yml").read_text()
CL = (WORKFLOW.parent / "code-review-claude.yml").read_text()
FAILS = []
GH, GITEA = "https://github.com", "https://gitea.example.test"
REQUIRED = "Code Review (codex)"
GUARD = "Check the container, the request, the head and any standing verdict"
GATE = "Require a Codex approval of the head, or a no-review change"
H = "a" * 40


def check(ok, what, got=""):
    print(("ok   " + what) if ok else f"FAIL {what} {got}")
    if not ok:
        FAILS.append(what)


def once(pattern, text, what):
    found = re.findall(pattern, text, re.S)
    if len(found) != 1:
        print(f"FATAL: {what}: found {len(found)} times, want 1")
        sys.exit(9)
    return found[0]


def job(src, name):
    return once(r"\n  " + re.escape(name) + r":\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)", src, f"the job '{name}'") + "\n"


def step_run(text, name):
    st = once(r"\n      - name: " + re.escape(name) + r"\n(.*?)(?=\n      - (?:name|uses): |\Z)", text, f"the step '{name}'")
    return textwrap.dedent(once(r"\n        run: \|\n((?:          [^\n]*\n|\n)+)", "\n" + st + "\n", f"the run of '{name}'"))


def fn(run, name):
    return once(r"(?:^|\n)(" + name + r"\(\) \{[^\n]*\n.*?\n\}\n)", run, f"{name}()")


def bash(script, env, stub):
    e = {"PATH": f"{stub}:{os.environ['PATH']}", "HOME": os.environ.get("HOME", "/")}
    p = subprocess.run(["bash", "-c", script], capture_output=True, text=True, env={**e, **env}, timeout=120, check=False)
    return p.returncode, p.stdout + p.stderr


def curl_stub(d, routes):
    """curl on PATH: routes [[method, url regex, status, body]], first match. Logs method, url, and the header file's text and mode."""
    b = pathlib.Path(d, "bin")
    b.mkdir(exist_ok=True)
    pathlib.Path(d, "routes.json").write_text(json.dumps(routes))
    pathlib.Path(d, "calls.jsonl").write_text("")
    (b / "curl").write_text("#!/usr/bin/env python3\n" + r'''
import json, os, re, stat, sys
a, d = sys.argv[1:], os.environ["STUB_DIR"]
m, url, out, hdr, mode, i = "GET", "", None, "", "", 0
while i < len(a):
    x = a[i]
    if x == "-X": m = a[i + 1]; i += 1
    elif x == "-o": out = a[i + 1]; i += 1
    elif x == "-H":
        if a[i + 1].startswith("@"):
            try:
                hdr = open(a[i + 1][1:]).read(); mode = oct(stat.S_IMODE(os.stat(a[i + 1][1:]).st_mode))
            except OSError:
                hdr = "MISSING"
        i += 1
    elif x.startswith("https://"): url = x
    i += 1
with open(f"{d}/calls.jsonl", "a") as f:
    f.write(json.dumps({"m": m, "url": url, "hdr": hdr, "mode": mode, "args": a}) + "\n")
st, body = 404, "{}"
for rm, rx, s, b in json.load(open(f"{d}/routes.json")):
    if rm == m and re.search(rx, url):
        st, body = s, json.dumps(b); break
if out: open(out, "w").write(body)
else: sys.stdout.write(body)
if "-w" in a: sys.stdout.write(str(st))
elif "-fsS" in a and not 200 <= st < 300: sys.exit(22)
''')
    (b / "curl").chmod(0o755)
    (b / "sleep").write_text("#!/bin/sh\nexit 0\n")
    (b / "sleep").chmod(0o755)
    return str(b)


def calls(d):
    return [json.loads(l) for l in pathlib.Path(d, "calls.jsonl").read_text().splitlines()]


def posts(d):
    return [c["url"].split("/repos/o/r", 1)[1] for c in calls(d) if c["m"] == "POST"]


def gh_eval(text, ctx):
    """A GitHub expression of the forms these jobs use, evaluated against ctx."""
    def look(path):
        v = ctx
        for part in path.split("."):
            if part == "*":
                continue
            v = v.get(part, "") if isinstance(v, dict) else [x.get(part, "") for x in v] if isinstance(v, list) else ""
        return v
    toks = re.findall(r"'[^']*'|&&|\|\||==|!=|!|\(|\)|,|[A-Za-z_][A-Za-z0-9_.*:-]*", text)
    out = []
    for i, k in enumerate(toks):
        nxt = toks[i + 1] if i + 1 < len(toks) else ""
        if k == "&&": out.append(" and ")
        elif k == "||": out.append(" or ")
        elif k == "!": out.append(" not ")
        elif k in ("==", "!=", "(", ")", ","): out.append(f" {k} ")
        elif k.startswith("'"): out.append(repr(k[1:-1]))
        elif k in ("true", "false"): out.append(k.capitalize())
        elif nxt == "(" and k in ("always", "cancelled", "contains", "startsWith"): out.append(f"F_{k}")
        else: out.append(repr(look(k)))
    return eval("".join(out), {"F_always": lambda: True, "F_cancelled": lambda: False,
                               "F_contains": lambda a, b: b in a, "F_startsWith": lambda a, b: str(a).startswith(b)})


# ---- A: an open and a reopen run the codex job ---------------------------
def expr(name, key):
    j = "\n" + job(SRC, name)
    m = re.search(r"\n    " + key + r": >-\n((?:      [^\n]*\n)+)", j)
    if not m:
        m = re.search(r"\n    " + key + r": ([^\n]+)\n", j)
    text = " ".join(l.strip() for l in m.group(1).splitlines() if not l.strip().startswith("#")) if m else ""
    return re.sub(r"^\$\{\{|\}\}$", "", text.strip()).strip()


EX = {(j, k): expr(j, k) for j, k in (("scope", "if"), ("review", "if"), ("review", "name"), ("gate", "if"), ("gate", "name"))}
check(all(EX.values()), "A0 the five conditions are read", EX)


def ran(action, label="", server=GH, route="codex", same=True, draft=False, labels=()):
    """{job: the name it carries} of scope, review and gate for one event."""
    ctx = {"github": {"server_url": server, "event_name": "pull_request_target", "repository": "o/r",
                      "event": {"action": action, "label": {"name": label},
                                "pull_request": {"draft": draft, "state": "open", "labels": [{"name": n} for n in labels],
                                                 "head": {"repo": {"full_name": "o/r" if same else "x/r"}}}}},
           "needs": {"runner": {"outputs": {"route": route, "codex_runner": "present"}}, "review": {"result": "skipped"},
                     "scope": {"result": "success", "outputs": {"code": "true", "trusted": "true", "skip": "", "row": "true"}}}}
    out = {}
    for j in ("scope", "review", "gate"):
        if gh_eval(EX[j, "if"], ctx):
            out[j] = gh_eval(EX[j, "name"], ctx) if j != "scope" else "scope"
    return out


HOSTED = {"scope": "scope", "gate": REQUIRED}
for act in ("opened", "reopened", "synchronize", "ready_for_review"):
    for lbs in ((), ("code-review", "task:ready")):
        got = ran(act, labels=lbs)
        check(got == {"review": REQUIRED}, f"A1 {act}, labels {list(lbs)}: the codex job alone runs, as `{REQUIRED}`", got)
    for rt in ("codex", "claude"):
        got = ran(act, route=rt, draft=True)
        check(not {"review", "gate"} & set(got), f"A2 {act} on a draft, the {rt} route: neither the review nor the gate runs", got)
    check(ran(act, route="claude") == HOSTED, f"A3 {act} on the Claude route: the hosted scope and gate", ran(act, route="claude"))
    check(ran(act, same=False) == HOSTED, f"A4 {act} on a fork head: the hosted scope and gate, never the codex job", ran(act, same=False))
for act, lb in (("labeled", "effort:high"), ("labeled", "ci:full"), ("unlabeled", "code-review")):
    check(ran(act, lb) == HOSTED, f"A5 {act} {lb} still starts no codex job", ran(act, lb))
got = ran("opened", server=GITEA, labels=("code-review", "task:ready"))
check("review" in got and "gate" in got and got["gate"] == REQUIRED, "A6 Gitea: an open runs the review and the gate, as before", got)
guard = step_run(job(SRC, "review"), GUARD)
start = once(r"case \"\$\{EVENT_ACTION\}:\$\{EVENT_LABEL\}\" in\n( *ready_for_review:\*[^\n]*)\n", guard, "the guard's round events")
check('echo "skip=draft" >> "$GITHUB_OUTPUT"; exit 0;' in guard and f"\n      - name: {GATE}\n" in job(SRC, "review"),
      "A2 the guard ends a draft with skip=draft, and the job's own gate step decides the check")
check("|opened:*" in start and "|reopened:*" in start, "A7 the guard starts a round on an open and a reopen", start)

# ---- B: code-review-on-ci.yml re-runs a waiting hosted gate --------------
oj = job(OC, "rerun")
ORUN = step_run(oj, "Re-run the Code Review runs that waited for CI Gate")
genv = dict(re.findall(r"\n      ((?:GUARD|GATE)_STEP): ([^\n]+)", oj))
check(genv == {"GUARD_STEP": GUARD, "GATE_STEP": GATE}, "B0 on-ci names the guard step and the gate step", genv)
check(f"\n      - name: {GATE}\n" in "\n" + job(SRC, "gate") and f"\n      - name: {GUARD}\n" not in "\n" + job(SRC, "gate"),
      "B0 the hosted gate has the gate step and no guard step")
GATE_CI = once(r"fail \"(\[ci-gate\] all [^\n\"]*)\"\n", job(SRC, "gate"), "the hosted gate's CI Gate message")
GATE_ANN = "Code Review (codex): " + GATE_CI.replace("$n", "2").replace("$EVENT_SHA", H).replace("$ci", "pending")
PENDING = f"review-round outcome=gate-pending (exit 3): the commit status Code Review stays pending on {H}"
GUARD_ANN = f"[ci-gate] CI Gate on {H} is pending"


def jb(jid, conclusion, *steps, status="completed"):
    return {"id": jid, "status": status, "conclusion": conclusion,
            "steps": [{"name": n, "status": "completed" if c else "in_progress", "conclusion": c} for n, c in steps]}


def on_ci(jobs, anns, run_status="completed", attempt=1, wait="0"):
    """The whole step: PR 7, one run 12 on the head with these jobs; anns {job id: [messages]}."""
    with tempfile.TemporaryDirectory() as d:
        stub = curl_stub(d, [
            ["GET", r"/commits/[0-9a-f]+/check-runs\?", 200, {"check_runs": [
                {"id": 1, "name": "CI Gate", "status": "completed", "conclusion": "success", "app": {"slug": "github-actions"}}]}],
            ["GET", r"/commits/[0-9a-f]+/pulls", 200, [{"number": 7, "state": "open", "head": {"sha": H}}]],
            ["GET", r"/workflows/code-review\.yml/runs", 200, {"workflow_runs": [
                {"id": 12, "run_number": 2, "display_title": f"Code Review: PR #7 into main at {H}", "status": run_status, "run_attempt": attempt}]}],
            ["GET", r"/runs/12/jobs", 200, {"jobs": jobs}],
            *[["GET", rf"/check-runs/{k}/annotations", 200, [{"message": m} for m in v]] for k, v in anns.items()],
            ["GET", r"/annotations", 200, []],
            ["POST", r"/runs/12/rerun", 201, {}]])
        rc, out = bash(ORUN, {**genv, "HEAD_SHA": H, "API": "https://api.test/repos/o/r", "RERUN_WAIT": wait,
                              "RERUN_MAX_ATTEMPT": "5", "POLL": "1", "STUB_DIR": d,
                              "GH_TOKEN": "t"}, stub)
        return rc, posts(d), out


FAILED, WHOLE = "/actions/runs/12/rerun-failed-jobs", "/actions/runs/12/rerun"
SKIPPED = {"id": 80, "status": "completed", "conclusion": "skipped", "steps": []}
for what, jobs, anns, rc_want, want in (
        ("the hosted gate waited (a change with no code)", [SKIPPED, jb(81, "failure", (GATE, "failure"))], {81: [GATE_ANN]}, 0, [FAILED]),
        ("the same under REVIEW_GATE=status, green", [SKIPPED, jb(81, "success", (GATE, "success"))], {81: [GATE_ANN, PENDING]}, 0, [WHOLE]),
        ("the Claude route: its guard is done, the hosted gate waited", [jb(82, "success", (GUARD, "success")), jb(81, "failure", (GATE, "failure"))],
         {81: [GATE_ANN]}, 0, [FAILED]),
        ("the hosted gate failed for another reason", [jb(81, "failure", (GATE, "failure"))], {81: ["Code Review (codex): no approval"]}, 0, []),
        ("the hosted gate is green", [jb(81, "success", (GATE, "success"))], {}, 0, []),
        ("green under REVIEW_GATE=status for another reason", [jb(81, "success", (GATE, "success"))],
         {81: ["Code Review (codex): no approval", PENDING]}, 0, []),
        ("the codex job's guard waited, as before", [jb(83, "failure", (GUARD, "failure"), (GATE, "skipped"))], {83: [GUARD_ANN]}, 0, [FAILED]),
        ("the codex job's guard passed and its gate waited", [jb(83, "failure", (GUARD, "success"), (GATE, "failure"))], {83: [GATE_ANN]}, 0, [WHOLE]),
        ("the codex job's guard passed and its gate failed for another reason", [jb(83, "failure", (GUARD, "success"), (GATE, "failure"))],
         {83: ["Code Review (codex): no approval"]}, 0, []),
        ("the codex job is past its guard and still reviews", [jb(83, None, (GUARD, "success"), (GATE, None), status="in_progress")], {}, 0, [])):
    rc, got, out = on_ci(jobs, anns)
    check(rc == rc_want and got == want, f"B1 {what} -> {want or 'nothing re-run'}", f"({rc} {got} {out[-300:]!r})")
rc, got, out = on_ci([jb(81, "failure", (GATE, "failure"))], {81: [GATE_ANN]}, attempt=5)
check(rc == 1 and got == [] and "attempt 5" in out, "B2 the attempt cap holds for the hosted gate", f"({rc} {got})")
rc, got, out = on_ci([jb(81, "failure", (GATE, "failure"))], {81: [GATE_ANN]}, run_status="in_progress")
check(rc == 1 and got == [] and "still finishing" in out, "B3 a run that is still finishing is waited for, not re-run", f"({rc} {got})")

# ---- C: the guard's CI Gate read carries the token -----------------------
cib = once(r"\n(if \[ \"\$FORGE\" = github \]; then\n(?:  \( umask[^\n]*\n)?  gha \"/commits/\$EVENT_SHA/check-runs\?check_name=CI%20Gate.*?\nfi\n)", guard, "the guard's CI block")
gha = textwrap.dedent(once(r"\n( *gha\(\) \{ # GET path with the job's own token.*?\n *\}\n)", guard, "the guard's gha()"))
with tempfile.TemporaryDirectory() as d:
    stub = curl_stub(d, [["GET", r"/check-runs\?check_name=CI%20Gate", 200, {"check_runs": [
        {"id": 1, "name": "CI Gate", "status": "completed", "conclusion": "success", "completed_at": "2026-01-01T00:00:00Z", "app": {"slug": "github-actions"}}]}]])
    lib = 'die() { echo "::error::$*"; exit 1; }\ndesigned_exit() { echo "EXIT $*"; exit 1; }\nhandoff() { echo "HANDOFF $*"; exit 1; }\n'
    cgs = textwrap.dedent(once(r"\n( *ci_gate_state\(\) \{.*?\n *\}\n)", guard, "ci_gate_state()"))
    rc, out = bash("set -euo pipefail\numask 022\n" + lib + cgs + gha + cib + "echo ROUND-STARTS\n",
                   {"FORGE": "github", "WORK": d, "EVENT_SHA": H, "PR_NUM": "7", "GITHUB_OUTPUT": f"{d}/out",
                    "GITHUB_REPOSITORY": "o/r", "GITHUB_API_URL": "https://api.github.com", "REPO_API": "https://api.github.com/repos/o/r",
                    "CODEX_MASTER": f"{d}/m", "STUB_DIR": d,
                    "ACTIONS_TOKEN": "tok-c"}, stub)
    cs = calls(d)
    check(rc == 0 and "ROUND-STARTS" in out and len(cs) == 1 and cs[0]["hdr"] == "Authorization: Bearer tok-c\n",
          "C1 the read of CI Gate sends the job's token", f"({rc} {[(c['url'], c['hdr']) for c in cs]} {out[-300:]!r})")
    check(all(c["mode"] == "0o600" and "tok-c" not in " ".join(c["args"]) for c in cs) and not pathlib.Path(d, "gha.hdr").exists(),
          "C2 the token is in a 0600 header file, never an argument, and the file is removed", str([c["mode"] for c in cs]))

# ---- D: the commit status is refreshed after a Claude approval -----------
fj = job(CL, "finish")
FRUN = step_run(fj, "Re-run the required check, or report why Claude gave no verdict")
check("\n      REVIEW_GATE: ${{ vars.REVIEW_GATE }}\n" in fj and re.search(r"\n      statuses: read\b", fj) is not None,
      "D0 the finish job reads REVIEW_GATE and may read commit statuses")


GATE_JOB = "/actions/jobs/77/rerun"  # v1.3.12: the hosted gate of a green run


def finish(gate, statuses, code=200, conclusion="success", post=201):
    with tempfile.TemporaryDirectory() as d:
        run = {"id": 12, "run_number": 4, "status": "completed", "conclusion": conclusion, "display_title": "Code Review: PR #7 into main at x"}
        stub = curl_stub(d, [["GET", r"/workflows/code-review\.yml/runs", 200, {"workflow_runs": [run]}],
                             ["GET", r"/commits/" + H + r"/statuses", code, statuses], ["POST", r"/runs/12/rerun", post, {}],
                             ["GET", r"/runs/12/jobs", 200, {"jobs": [{"id": 77, "name": "Code Review (codex)", "conclusion": "success", "labels": ["ubuntu-latest"]}]}],
                             ["POST", r"/jobs/77/rerun", 201, {}],
                             ["GET", r"/issues/7/comments", 200, []], ["POST", r"/issues/7/comments", 201, {}]])
        rc, out = bash(FRUN, {"REPO_API": "https://api.github.com/repos/o/r", "PR_NUM": "7", "EVENT_SHA": H, "RUN_URL": "https://x/run",
                              "WAIT_RESULT": "success", "WAIT_STATE": "review", "WAIT_WHY": "", "CLAUDE_RESULT": "success", "CLAUDE_VERDICT": "APPROVE",
                              "CLAUDE_WHY": "", "CAUSE": "selected", "GITHUB_RUN_ID": "99", "GITHUB_REPOSITORY": "o/r", "DEFAULT_BRANCH": "main",
                              "ROUND_RUN": "11", "WAIT_NOTES": "", "RUN_WAIT": "0", "REVIEW_GATE": gate, "STUB_DIR": d,
                              "GH_TOKEN": "t"}, stub)
        return rc, posts(d), any("/statuses" in c["url"] for c in calls(d)), out


def cs_(i, state, context="Code Review"):
    return {"id": i, "context": context, "state": state}


for what, sts, code, want in (("pending", [cs_(5, "pending")], 200, [WHOLE]), ("absent", [cs_(5, "success", "other")], 200, [WHOLE]),
                              ("unreadable", {}, 403, [WHOLE]), ("success", [cs_(5, "success"), cs_(4, "pending")], 200, [GATE_JOB]),
                              ("pending after an older success", [cs_(4, "success"), cs_(6, "pending")], 200, [WHOLE])):
    rc, got, _, out = finish("status", sts, code)
    check(rc == 0 and got == want, f"D1 REVIEW_GATE=status, a green run, the status {what} -> {want or 'nothing re-run'}", f"({rc} {got} {out[-300:]!r})")
rc, got, read, out = finish("", [cs_(5, "pending")])
check(rc == 0 and got == [GATE_JOB] and not read, "D2 REVIEW_GATE unset: a green run has its hosted gate re-run (v1.3.12), no status read", f"({rc} {got} {out[-300:]!r})")
for gate, sts, want, what in (("", [cs_(5, "pending")], [FAILED], "REVIEW_GATE unset: a red run re-runs its failed jobs, as before"),
                              ("status", [cs_(5, "success")], [FAILED], "REVIEW_GATE=status, the status success: a red run re-runs its failed jobs"),
                              ("status", [cs_(5, "pending")], [WHOLE], "REVIEW_GATE=status, the status pending: a red run, whose gate may be green, is re-run whole")):
    rc, got, _, out = finish(gate, sts, conclusion="failure")
    check(rc == 0 and got == want, f"D3 {what}", f"({rc} {got})")
rc, got, _, out = finish("status", [cs_(5, "pending")], post=403)
check(rc == 1 and got == [WHOLE, "/issues/7/comments"], "D4 a re-run that is refused is reported on the pull request, red", f"({rc} {got} {out[-300:]!r})")

# ---- E: the hosted gate may read CI Gate ---------------------------------
gj = "\n" + job(SRC, "gate")
perms = once(r"\n    permissions:\n((?:      [^\n]*\n)+)", gj, "the gate's permissions")
check("/check-runs?check_name=CI%20Gate" in gj and re.search(r"^      checks: read\b", perms, re.M) is not None, "E1 the hosted gate reads CI Gate and has checks: read", perms)

# ---- F: the not-code filter keeps a quoted header's section --------------
AWK = once(r"\n( *awk -v list=\"\$CW/notcode\" 'BEGIN .*? 2> \"\$CW/nnot\")", CL, "the not-code filter")


def sect(a, b, mark):
    return f"diff --git {a} {b}\nindex 1..2 100644\n--- {a}\n+++ {b}\n@@ -1 +1 @@\n-old {mark}\n+new {mark}\n"


DOC, DOC2 = sect("a/README.md", "b/README.md", "doc"), sect("a/docs/x.md", "b/docs/x.md", "doc2")
QUOTED = sect('"a/caf\\303\\251.go"', '"b/caf\\303\\251.go"', "quoted")
QOLD, QNEW = sect('"a/caf\\303\\251.go"', "b/y.go", "qold"), sect("a/README.md", '"b/caf\\303\\251.go"', "qnew")
PLAIN = sect("a/main.go", "b/main.go", "plain")
for what, secs, want in (("a quoted code file after a not-code file", (DOC, QUOTED, PLAIN), (QUOTED, PLAIN)),
                         ("a quoted code file after two not-code files, last in the diff", (PLAIN, DOC, DOC2, QUOTED), (PLAIN, QUOTED)),
                         ("a rename from a quoted name after a not-code file", (DOC, QOLD), (QOLD,)),
                         ("a rename from a not-code name to a quoted one", (DOC2, QNEW), (QNEW,)),
                         ("a not-code file after a quoted code file", (QUOTED, DOC, PLAIN), (QUOTED, PLAIN)),
                         ("no quoted name, as before", (DOC, PLAIN, DOC2), (PLAIN,))):
    with tempfile.TemporaryDirectory() as d:
        pathlib.Path(d, "data").mkdir()
        pathlib.Path(d, "data/change.diff").write_text("".join(secs))
        pathlib.Path(d, "notcode").write_text("README.md\ndocs/x.md\n")
        rc, out = bash(AWK, {"CW": d}, d)
        got, n = pathlib.Path(d, "data/code.diff").read_text(), pathlib.Path(d, "nnot").read_text().strip()
        check(rc == 0 and got == "".join(want) and n == str(len(secs) - len(want)), f"F1 {what}: every code section stays, the not-code ones go",
              f"({rc} {n} {got!r} {out[-200:]!r})")

# ---- G: a deleted binary is no unread one ---------------------------------
FETCH = step_run(job(CL, "review-claude"), "Read the change")


def binary(a, b, old, new, *head):
    return f"diff --git {a} {b}\n" + "".join(h + "\n" for h in head) + f"index 1111111..0000000\nBinary files {old} and {new} differ\n"


def deleted(p):
    return binary(f"a/{p}", f"b/{p}", f"a/{p}", "/dev/null", "deleted file mode 100644")


def fetch(diff):
    """The whole step on this diff: (exit status, GITHUB_OUTPUT, the prompt or None, the log)."""
    with tempfile.TemporaryDirectory() as d:
        pr = {"state": "open", "draft": False, "head": {"sha": H, "repo": {"full_name": "o/r"}}, "title": "T", "body": "x"}
        stub = curl_stub(d, [["GET", r"/pulls/7/reviews", 200, []], ["GET", r"/pulls/7$", 200, pr], ["GET", r"/compare/", 200, {}]])
        # The stub answers JSON; the diff is text, so its route is a file.
        c = pathlib.Path(stub, "curl")
        c.write_text(c.read_text().replace("if out: open", 'if "/compare/" in url: body = open(f"{d}/the.diff").read()\nif out: open', 1))
        pathlib.Path(d, "the.diff").write_text(diff)
        pathlib.Path(d, "out").write_text("")
        rc, out = bash(FETCH, {"RUNNER_TEMP": d, "GITHUB_OUTPUT": f"{d}/out", "GITHUB_REPOSITORY": "o/r", "PR_NUM": "7", "EVENT_SHA": H,
                               "BASE_SHA": "b" * 40, "REPO_API": "https://api.github.com/repos/o/r", "GH_READ": "tok", "REVIEWER": "rev[bot]", "STUB_DIR": d}, stub)
        pm = pathlib.Path(d, "claude-review/prompt.md")
        return rc, pathlib.Path(d, "out").read_text(), pm.read_text() if pm.exists() else None, out


ADDED = binary("a/new.png", "b/new.png", "/dev/null", "b/new.png", "new file mode 100644")
CHANGED = binary("a/img/i@2x.png", "b/img/i@2x.png", "a/img/i@2x.png", "b/img/i@2x.png")
for what, diff, n, names in (
        ("one deleted binary", PLAIN + deleted("lib/x.jar"), 1, "lib/x.jar"),
        ("only deleted binaries", deleted("a.png") + deleted("b.png"), 2, "a.png, b.png"),
        ("a deleted binary with a quoted name", PLAIN + binary('"a/\\303\\251.png"', '"b/\\303\\251.png"', '"a/\\303\\251.png"', "/dev/null", "deleted file mode 100644"),
         1, "1 more, named in the diff"),
        ("a deleted binary with a space in its name", deleted("a.png") + deleted("obey me.png"), 2, "a.png, and 1 more, named in the diff"),
        ("25 deleted binaries", "".join(deleted(f"i{k}.png") for k in range(25)), 25, ", ".join(f"i{k}.png" for k in range(20)) + ", and 5 more, named in the diff")):
    rc, o, pm, out = fetch(diff)
    check(rc == 0 and "verdict=" not in o and f"deletes {n} binary files, whose content it does not show: {names}.\n" in (pm or "")
          and '"Deleted binary files: "' in pm, f"G1 {what}: reviewed, and the prompt names it", f"({rc} {o!r} {out[-300:]!r} {pm!r})")
for what, diff, n, names in (
        ("an added binary", PLAIN + ADDED, 1, "new.png"),
        ("a changed binary", CHANGED + PLAIN, 1, "img/i@2x.png"),
        ("a deletion and an addition", deleted("old.png") + ADDED, 1, "new.png"),
        ("an addition and a deletion", ADDED + deleted("old.png"), 1, "new.png"),
        ("a renamed and changed binary", binary("a/o.png", "b/dir/n.png", "a/o.png", "b/dir/n.png", "similarity index 90%", "rename from o.png", "rename to dir/n.png"), 1, "dir/n.png"),
        ("a changed binary whose name ends like a deletion", binary("a/x and /dev/null", "b/x and /dev/null", "a/x and /dev/null", "b/x and /dev/null"), 1, "1 more, named in the diff"),
        ("a /dev/null entry without `deleted file mode`", binary("a/x.png", "b/x.png", "a/x.png", "/dev/null"), 1, "x.png"),
        ("a deletion whose entry names another file", binary("a/x.png", "b/x.png", "a/y.png", "/dev/null", "deleted file mode 100644"), 1, "x.png"),
        ("a deletion as a binary patch", "diff --git a/x.png b/x.png\ndeleted file mode 100644\nGIT binary patch\nliteral 0\nHcmV?d00001\n\n", 1, "x.png"),
        ("an entry with no section", "Binary files a/x and /dev/null differ\n", 1, "1 more, named in the diff")):
    rc, o, pm, out = fetch(diff)
    check(rc == 0 and pm is None and o == f"verdict=unavailable\nwhy=the diff has {n} binary entries, which Claude cannot read: {names}\n",
          f"G2 {what}: refused, and the reason names it", f"({rc} {o!r} {out[-300:]!r})")
MARK = "Binary files a/x.png and /dev/null differ"
TEXTS = "diff --git a/t.txt b/t.txt\nindex 1..2 100644\n--- a/t.txt\n+++ b/t.txt\n@@ -1,3 +1,3 @@\n " + MARK + "\n-" + MARK + "\n+Binary files a/x.png and b/x.png differ\n+GIT binary patch\n"
rc, o, pm, out = fetch(TEXTS)
check(rc == 0 and "verdict=" not in o and pm and "binary files" not in pm, "G3 text that looks like the marker: reviewed as text, no binary named", f"({rc} {o!r} {out[-300:]!r})")
rc, o, pm, out = fetch(TEXTS + ADDED)
check(rc == 0 and pm is None and "has 1 binary entries" in o and o.endswith(": new.png\n"), "G3 the same text beside an added binary: refused for the binary alone", f"({rc} {o!r})")
check(CL.count("tr -c 'A-Za-z0-9 .,:;()/_=#`@+-' ' '") == 2 and CL.count(r'\($w | gsub("@"; "@\u200b"))') == 2 and r"\($w)" not in CL,
      "G4 a path with an @ stays whole in the comment and mentions nobody")

# ---- W -------------------------------------------------------------------
ver = lambda name, src: tuple(int(x) for x in once(r"^# " + name + r"-template: v(\d+)\.(\d+)\.(\d+) ", src, f"{name}'s version"))
check(ver("code-review", SRC) >= (5, 26, 0) and ver("code-review-on-ci", OC) >= (1, 1, 4) and ver("code-review-claude", CL) >= (1, 3, 13),
      "W1 the versions are v5.26.0, v1.1.4 and v1.3.13 or later")
check("\n# v5.26.0 " in (WORKFLOW.parent / "CHANGELOG-code-review.md").read_text(), "W2 the changelog has the v5.26.0 entry")
suites = once(r"\n      local suites='([^']*)'\n", SRC, "cr_split's template suites")
p = subprocess.run(["jq", "-n", "--arg", "re", suites, '"testdata/code-review-v5260-tests.py" | test($re)'], capture_output=True, text=True, check=False)
check(p.stdout.strip() == "true", "W3 this suite is a template suite, so not code")
# The README and Docs Gate stay with the shared templates; a copy has neither.
if HERE.parent.name == "github-actions" and HERE.parents[1].name == "templates":
    rows = {m.group(1): m.group(0) for m in re.finditer(r"^\| `([^`]+)` \|[^\n]*$", (HERE.parent / "README.md").read_text(), re.M)}
    check(all("testdata/code-review-v5260-tests.py" in rows.get(f, "") for f in ("code-review.yml", "code-review-on-ci.yml", "code-review-claude.yml")),
          "W4 the README rows name this suite")
    check("**Requires a `ci.yml` whose `run-name` is `CI: PR #<number> into ...`" in rows.get("pr-closed.yml", ""),
          "W5 the pr-closed.yml row states the run-name it needs")
    check("testdata/code-review-v5260-tests.py" in (HERE.parents[3] / ".github/workflows/docs-ci.yml").read_text(), "W6 Docs Gate runs this suite")

print()
if FAILS:
    print(f"FAILED: code-review v5.26.0 tests, {len(FAILS)} failures")
    sys.exit(1)
print("All code-review v5.26.0 tests pass.")
