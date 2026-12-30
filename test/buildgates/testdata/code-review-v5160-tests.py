"""code-review-v5160-tests.py -- the regression tests for code-review.yml
v5.16.0: one allowlisted approval of the head is enough (owner ruling 590,
software/conventions/sdlc.md; Tenant Agent order 2026-12-05 06:58Z).

The gates and the queue job read the verdict through approval_of: the
allowlist is REVIEW_APPROVERS plus $REVIEWER; each allowlisted login's latest
decisive review of the head stands; any REQUEST_CHANGES fails, else an
APPROVED by a login other than the PR's author passes. A lane App, an
approval of an older head and an author's own approval never count. A
Codex approval keeps every Codex check; another approver's approval fails
on a live review of the head only, never on a failed one.

  V. Version: line 1 is v5.16.0 or later, with its changelog entry; the file
     holds no IP address.
  H. Placement: approval_of, attempts, verdict_of and lineage are byte for
     byte the same in the hosted gate, the folded gate step and the queue
     job; the gates' decision block is the same in both gates.
  B. Unchanged: the config-only reader, the no-review exits, the
     CONFIG_ONLY_* env and the needs-owner holds are byte for byte the
     template's at aeaaa17 (read by `git show` when the commit is there,
     else by the digests below).
  X. The REVIEW_APPROVERS env expressions, evaluated (the v5.12.10
     evaluator): the default list on GitHub, vars.REVIEW_APPROVERS when set,
     empty on Gitea.
  P. approval_of alone (bash and jq), from each of its three copies.
  G. The hosted gate's step, run whole (bash, jq; curl a stub function over
     a route table).
  F. The folded gate step (the codex job), run whole the same way.
  Q. The queue job's step, run whole the same way.

Cases 1-5 of the order run in P, G, F and Q: (1) the Tenant Agent's
approval of the head passes; (2) an approval of an older head only fails;
(3) a lane App's approval fails; (4) the author's own approval fails;
(5) an allowlisted REQUEST_CHANGES beside another approval fails.

Nothing reaches the network.

Run: python3 -I code-review-v5160-tests.py [workflow]
"""
import hashlib
import importlib.util
import json
import pathlib
import re
import subprocess
import sys
import tempfile

# v5.21.0: cr_facts (the forge's trees and dependency blobs) and cr_gen_re (no generated file verified) are stubbed in this suite: every changed path is a
# regular file at both commits and every dependency change a version bump. code-review-v5210-tests.py runs the
# real one against a stub forge.
CR_FACTS_STUB = r"""cr_facts() { jq -c '[.[]? | objects | .filename, .previous_filename | strings] as $n
  | {modes: ($n | map({key: ., value: {base: {mode: "100644"}, head: {mode: "100644"}}}) | from_entries),
     deps: ($n | map({key: ., value: "pass"}) | from_entries)}' "$1" 2>/dev/null || echo null; }
cr_gen_re() { :; }
"""

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
# v5.20.0: the version history ships beside the workflow (CHANGELOG-code-review.md);
# the header checks read the header and it, in that order.
_CL = WORKFLOW.parent / "CHANGELOG-code-review.md"
CHANGELOG = _CL.read_text().split("```text\n", 1)[-1].rsplit("```", 1)[0] if _CL.is_file() else ""
SRC = WORKFLOW.read_text()
BASE_COMMIT = "aeaaa17"
REL = "software/templates/github-actions/code-review.yml"
TOKEN = "<fake-token-0123456789>"
REVIEWER = "automatethethings-codex-review[bot]"
DEFAULT = "jeremyhahn,automatethethings-codex-review[bot],automatethethings-agent[bot],dept-software-agent[bot]"
OWNER = "jeremyhahn"
TENANT = "automatethethings-agent[bot]"
SOFTWARE = "dept-software-agent[bot]"
LANE = "quicbaas-lane-app[bot]"
AUTHOR = "row-author[bot]"
GATE = "Require a Codex approval of the head, or a no-review change"
QSTEP = "Require an allowlisted approval of the queued PR's head"
# The queue step's name before round 11 (it is read under that name at aeaaa17).
QSTEP_OLD = "Require a Codex approval of the queued PR's head"
FOLDED = "Code Review (codex)"
GUARD = "Check the container, the request, the head and any standing verdict"
API = "https://api.github.test/repos/o/r"
H, OLD, BASE, QS = "a" * 40, "d" * 40, "b" * 40, "c" * 40
# LOCAL (go-quicraft): this repository binds a Codex approval to the patch id
# and hunk context of BASE...H; the fake compare serves this diff (asked for
# with Accept: application/vnd.github.diff) and a Codex approval carries its
# patch= and ctx= in the verdict marker.
DIFF = "diff --git a/pkg/x.go b/pkg/x.go\n--- a/pkg/x.go\n+++ b/pkg/x.go\n@@ -1 +1 @@ package x\n-var a = 1\n+var a = 2\n"
PATCH = subprocess.run(["git", "patch-id", "--verbatim"], input=DIFF, capture_output=True, text=True).stdout.split(" ")[0]
CTX = hashlib.sha1("b/pkg/x.go\t@@ -1 +1 @@ package x\n".encode()).hexdigest()
FAILS = 0


def check(ok, what, detail=""):
    global FAILS
    print(f"{'ok  ' if ok else 'FAIL'} {what}")
    if not ok:
        FAILS += 1
        if detail:
            print("    " + str(detail).replace("\n", "\n    ")[-1500:])


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def jobs_of(src):
    body = src.split("\njobs:\n", 1)[1]
    parts = re.split(r"\n  ([a-z][a-z-]*):\n", "\n" + body)
    return {parts[i]: parts[i + 1] for i in range(1, len(parts), 2)}


def step_script(job_text, name):
    """The run: body of the step `name` in a job, dedented; None if absent."""
    head = f"      - name: {name}\n"
    if job_text.count(head) != 1:
        return None
    rest = job_text.split(head, 1)[1]
    m = re.search(r"\n        run: \|\n", "\n" + rest)
    if m is None:
        return None
    lines = []
    for line in ("\n" + rest)[m.end():].split("\n"):
        if line.strip() and not line.startswith("          "):
            break
        lines.append(line[10:])
    return "\n".join(lines) + "\n"


def attempt_jq(src):
    m = re.search(r"\n  CODEX_ATTEMPT_JQ: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    return "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""


JOBS = jobs_of(SRC)
ATTEMPT_JQ = attempt_jq(SRC)


def head_env(src):
    """The workflow-level env the head approval reads (HEAD_APPROVAL_JQ and its inputs)."""
    out = {}
    m = re.search(r"\n  HEAD_APPROVAL_JQ: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["HEAD_APPROVAL_JQ"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    for k in ("TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # v5.19.0: no repository list here (code-review-v5190-tests.py tests the reader).
    out["SENSITIVE_REPO_PATHS"] = ""
    # v5.20.1: skip_cause, which both gates eval (CR_SKIP_SH in the workflow env).
    m = re.search(r"\n  CR_SKIP_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["CR_SKIP_SH"] = "".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else ""
    # v5.21.0: the not-code split (NOT_CODE_SH, eval'd by the code steps and both gates); the commit status
    # `Code Review` is stubbed here (code-review-v5210-tests.py runs the real one).
    m = re.search(r"\n  NOT_CODE_SH: \|\n((?:    [^\n]*\n|\n)+?)(?=  \S|\S)", src)
    out["NOT_CODE_SH"] = ("".join(l[4:] + "\n" for l in m.group(1).split("\n")) if m else "") + CR_FACTS_STUB
    out["CR_STATUS_SH"] = "cr_status() { :; }; cr_gate_trap() { :; }"
    out["SENSITIVE_REPO_SH"] = "cr_repo_paths() { SENSITIVE_REPO_PATHS=; export SENSITIVE_REPO_PATHS; }"
    # v5.21.0 (second review, A): cr_held, which every approval site runs, and cr_sensitive read these.
    for k in ("NON_CODE_PATHS", "REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", src)
        out[k] = m.group(1) if m else ""
    # A direct cr_head_approval reads no held dependency file; a step that runs cr_held sets its own.
    out["CR_HELD"] = "[]"
    return out


HEAD_ENV = head_env(SRC)


def scripts(src=SRC):
    j = jobs_of(src)
    return {"hosted gate": step_script(j.get("gate", ""), GATE),
            "folded gate step": step_script(j.get("review", ""), GATE),
            "queue job": step_script(j.get("queue", ""), QSTEP)
            or step_script(j.get("queue", ""), QSTEP_OLD)}


def block(text, start, end):
    """The lines of `text` from the first line holding `start` to the first
    line after it holding `end`, inclusive; None if absent."""
    if text is None:
        return None
    lines = text.split("\n")
    for i, l in enumerate(lines):
        if start in l:
            for k in range(i, len(lines)):
                if end in lines[k] and (k > i or end == start):
                    return "\n".join(lines[i:k + 1]) + "\n"
            return None
    return None


def func(text, name):
    """A shell function `name() {` ... its closing `}` at the same indent."""
    m = re.search(r"(?m)^( *)" + re.escape(name) + r"\(\) \{.*?\n\1\}\n", text or "", re.S)
    return None if m is None else m.group(0)


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), HERE / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# --- fixtures -------------------------------------------------------------

# Near misses of an allowlisted login: a suffix, a prefix, a user without [bot].
NEAR = ["automatethethings-agent[bot]-evil", "xautomatethethings-agent[bot]", "automatethethings-agent",
        "jeremyhahn2", "automatethethings-codex-review"]
# Page one: 100 reviews of the head by the Tenant Agent (comments, then its approval).
PAGE1 = None


def page1():
    return [{"id": i, "state": "COMMENTED", "user": {"login": "automatethethings-agent[bot]"}, "commit_id": "a" * 40,
             "body": "note", "submitted_at": f"2026-12-05T06:{i % 60:02d}:00Z"} for i in range(100, 199)] + [
        {"id": 199, "state": "APPROVED", "user": {"login": "automatethethings-agent[bot]"}, "commit_id": "a" * 40,
         "body": "LGTM", "submitted_at": "2026-12-05T07:00:01Z"}]


def rv(i, state, user, sha=H, body_="LGTM", at=None, dismissed=None):
    if user == REVIEWER and state == "APPROVED" and body_ == "LGTM":  # LOCAL (go-quicraft): patch binding
        body_ = f"<!-- codex-review:verdict head={sha} patch={PATCH} ctx={CTX} -->\nLGTM"
    r = {"id": i, "state": state, "user": {"login": user}, "commit_id": sha, "body": body_,
         "submitted_at": at or f"2026-12-05T07:00:{i:02d}Z"}
    if dismissed is not None:
        r["dismissed"] = dismissed
    return r


def step(name, number, status="completed", conclusion="success", at="2026-12-05T07:30:00Z"):
    return {"name": name, "number": number, "status": status, "conclusion": conclusion, "started_at": at}


def codex_job(stage, at="2026-12-05T07:30:00Z"):
    """The folded codex job in another run: reviewing (live) or failed."""
    steps = {
        "review": ("in_progress", None, [step(GUARD, 2, at=at),
                                         step("Review the head with codex", 3, "in_progress", None, at)]),
        "failed": ("completed", "failure", [step(GUARD, 2, at=at),
                                            step("Review the head with codex", 3, conclusion="failure", at=at),
                                            step(GATE, 4, conclusion="skipped", at=at)]),
    }[stage]
    return {"jobs": [{"id": 501, "name": FOLDED, "labels": ["self-hosted", "codex"], "status": steps[0],
                      "conclusion": steps[1], "started_at": at, "steps": steps[2]}]}


def title(sha, pr=7, base="main"):
    return f"Code Review: PR #{pr} into {base} at {sha}"


# --- the curl stub --------------------------------------------------------
# A shell FUNCTION named curl, defined before the step's own text: every
# `curl` the step runs (in $(...) too) calls it, never a binary. It hands
# its arguments to a route table (fnmatch globs over "METHOD /path?query",
# first match wins) and writes the body to -o, the code to -w.

ROUTER = r'''import fnmatch, json, os, sys
args = sys.argv[1:]
out = fmt = url = None
method = "GET"
auth = []
i = 0
while i < len(args):
    a = args[i]
    if a in ("-o", "-w", "-X", "-H", "--proto", "--max-time", "--retry", "--data-binary"):
        v = args[i + 1]
        if a == "-o": out = v
        elif a == "-w": fmt = v
        elif a == "-X": method = v
        elif a == "-H" and v.startswith("Authorization:"): auth.append(v)
        elif a == "-H" and v == "Accept: application/vnd.github.diff": method = "DIFF"  # LOCAL (go-quicraft)
        i += 2
        continue
    if not a.startswith("-"):
        url = a
    i += 1
if auth != ["Authorization: token " + os.environ["FAKE_TOKEN"]]:
    sys.exit(22)
base = os.environ["FAKE_BASE"]
path = url[len(base):] if url.startswith(base) else url
req = method + " " + path
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(req + "\n")
code, body = 404, '{"message":"no route"}'
for glob, c, b in json.load(open(os.environ["FAKE_ROUTES"])):
    if fnmatch.fnmatchcase(req, glob):
        code, body = c, b
        break
# v5.21.0: a change no model reviews passes on a green CI Gate; green unless a route says otherwise.
# v5.21.0: the commit status Code Review (CR_STATUS_SH) is accepted unless a route says otherwise.
if body == '{"message":"no route"}' and "/statuses/" in path:
    code, body = 201, "{}"
if body == '{"message":"no route"}' and "/check-runs?check_name=CI%20Gate" in path:
    code, body = 200, json.dumps({"check_runs": [{"id": 1, "name": "CI Gate", "app": {"slug": "github-actions"},
                                                  "status": "completed", "conclusion": "success"}]})
if out:
    open(out, "w").write(body)
else:
    sys.stdout.write(body)
if fmt:
    sys.stdout.write(str(code))
'''
STUB = 'curl() { python3 -I "$FAKE_ROUTER" "$@"; }\n'


def run_step(script, routes, env_extra):
    """Run a step's text whole with the curl stub; (exit code, output, requests)."""
    with tempfile.TemporaryDirectory() as d:
        d = pathlib.Path(d)
        (d / "router.py").write_text(ROUTER)
        (d / "routes.json").write_text(json.dumps(routes))
        (d / "log").write_text("")
        env = {"PATH": "/usr/local/bin:/usr/bin:/bin", "HOME": str(d), "FAKE_ROUTER": str(d / "router.py"),
               "FAKE_ROUTES": str(d / "routes.json"), "FAKE_LOG": str(d / "log"), "FAKE_BASE": API,
               "FAKE_TOKEN": TOKEN, "GH_API_TOKEN": TOKEN, "REPO_API": API, "REVIEWER": REVIEWER,
               "REVIEW_APPROVERS": DEFAULT, "CODEX_ATTEMPT_JQ": ATTEMPT_JQ, "FORGE": "github", **HEAD_ENV}
        env.update(env_extra)
        env = {k: v for k, v in env.items() if v is not None}
        p = subprocess.run(["bash", "--noprofile", "--norc", "-c", STUB + script], cwd=d, env=env,
                           capture_output=True, text=True, timeout=120)
        return p.returncode, p.stdout + p.stderr, (d / "log").read_text().splitlines()


def pr_body(author=AUTHOR, labels=("code-review", "task:ready")):
    b = {"number": 7, "state": "open", "draft": False, "changed_files": 1,
         "head": {"sha": H, "repo": {"full_name": "o/r"}},
         "base": {"ref": "main", "repo": {"full_name": "o/r"}}, "labels": [{"name": n} for n in labels]}
    if author is not None:
        b["user"] = {"login": author}
    return b


def routes_for(reviews, author=AUTHOR, attempts=(), twins=(), labels=("code-review", "task:ready"), page2=None):
    """attempts: [(run id, jobs body)] on the head (every status); twins: run ids in progress;
    page2: a second page of reviews (REVIEWS is then the first, of 100)."""
    listed = [{"id": i, "display_title": title(H)} for i, _ in attempts]
    r = [["DIFF /compare/*", 200, DIFF],  # LOCAL (go-quicraft): patch binding
         # LOCAL (go-quicraft): its failed-review history pages the run and job
         # lists until one is empty; every fixture fits on page 1.
         ["GET /actions/workflows/5/runs?*&page=[2-9]", 200, json.dumps({"total_count": 0, "workflow_runs": []})],
         ["GET /actions/workflows/5/runs?*&page=1[0-9]", 200, json.dumps({"total_count": 0, "workflow_runs": []})],
         ["GET /actions/runs/*/jobs?*&page=[2-9]", 200, json.dumps({"total_count": 0, "jobs": []})],
         ["GET /actions/runs/*/jobs?*&page=1[0-9]", 200, json.dumps({"total_count": 0, "jobs": []})],
         ["GET /compare/*", 200, json.dumps({"files": [{"filename": "pkg/x.go"}]})],
         ["GET /actions/runs/77", 200, json.dumps({"workflow_id": 5})],
         ["GET /actions/runs/99", 200, json.dumps({"workflow_id": 5})],
         ["GET /actions/workflows/5/runs?*status=in_progress*", 200,
          json.dumps({"workflow_runs": [{"id": i, "display_title": title(H)} for i in twins]})],
         ["GET /actions/workflows/5/runs?*status=*", 200, json.dumps({"workflow_runs": []})],
         # LOCAL (go-quicraft): its failed-review history pages the list (&page=N).
         [f"GET /actions/workflows/5/runs?head_sha={H}&per_page=100*", 200,
          json.dumps({"total_count": len(listed), "workflow_runs": listed})],
         ["GET /actions/workflows/5/runs?head_sha=*&per_page=100*", 200,
          json.dumps({"total_count": 0, "workflow_runs": []})]]
    r += [[f"GET /actions/runs/{i}/jobs?*", 200, json.dumps(jb)] for i, jb in attempts]
    # A twin: its folded job reviewing the head.
    r += [[f"GET /actions/runs/{i}/jobs?*", 200, json.dumps(codex_job("review"))] for i in twins]
    r += [["GET /pulls/7", 200, json.dumps(pr_body(author, labels))],
          ["GET /pulls/7/files?*page=1", 200, json.dumps([{"filename": "pkg/x.go"}])],
          ["GET /pulls/7/files?*", 200, "[]"],
          ["GET /pulls/7/reviews?*page=1", 200, json.dumps(reviews)]]
    if page2 is not None:
        r.append(["GET /pulls/7/reviews?*page=2", 200, json.dumps(page2)])
    r.append(["GET /pulls/7/reviews?*", 200, "[]"])
    return r


def gate_env(gitea=False):
    m = re.search(r"\n  NON_CODE_PATHS: '([^']*)'\n", SRC)
    env = {"PR_NUM": "7", "EVENT_SHA": H, "BASE_SHA": BASE, "BASE_REF": "main", "GITHUB_RUN_ID": "77",
           "HEAD_REF": "row/1-x", "SCOPE_SKIP": "false", "SCOPE_RESULT": "success", "REVIEW_RESULT": "skipped",
           "NON_CODE_PATHS": m.group(1) if m else ""}
    for k in ("REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE", "ROW_BRANCH", "TRUSTED_AUTHORS", "TRUSTED_PR"):
        m = re.search(r"\n  " + k + r": '([^']*)'\n", SRC)
        env[k] = m.group(1) if m else ""
    if gitea:
        env.update({"FORGE": "gitea", "REVIEWER": "codex", "REVIEW_APPROVERS": ""})
    return env


def queue_env():
    return {"GITHUB_RUN_ID": "99", "QUEUE_REF": f"refs/heads/gh-readonly-queue/main/pr-7-{QS}",
            "QUEUE_BASE": "refs/heads/main", "QUEUE_SHA": QS}


# The shared cases: (label, reviews, kwargs for routes_for, env overrides, pass?, words in the output).
FAILED_AFTER = [(61, codex_job("failed", "2026-12-05T07:30:00Z"))]
LIVE = [(62, codex_job("review", "2026-12-05T07:30:00Z"))]


def shared_cases():
    t = rv(1, "APPROVED", TENANT)
    return [
        ("1 the Tenant Agent's approval of the head passes", [t], {}, {}, True, [f"{TENANT} approved {H}"]),
        ("2 an approval of an older head only fails", [rv(1, "APPROVED", TENANT, sha=OLD)], {}, {}, False,
         [f"no {REVIEWER} approval of {H}"]),
        ("3 a lane App's approval fails", [rv(1, "APPROVED", LANE)], {}, {}, False, ["none by another allowlisted"]),
        ("4 the author's own approval fails", [rv(1, "APPROVED", TENANT)], {"author": TENANT}, {}, False,
         ["other than the author"]),
        ("5 an allowlisted REQUEST_CHANGES beside another approval fails",
         [t, rv(2, "CHANGES_REQUESTED", OWNER)], {}, {}, False, [f"{OWNER} requested changes on {H}"]),
        ("5b ... whichever came first", [rv(1, "REQUEST_CHANGES", SOFTWARE), rv(2, "APPROVED", OWNER)], {}, {},
         False, [f"{SOFTWARE} requested changes on {H}"]),
        ("6 a Codex approval passes", [rv(1, "APPROVED", REVIEWER)], {}, {}, True, [f"{REVIEWER} approved {H}"]),
        ("7 an APPROVED after the same login's REQUEST_CHANGES passes",
         [rv(1, "CHANGES_REQUESTED", OWNER), rv(2, "APPROVED", OWNER)], {}, {}, True, [f"{OWNER} approved {H}"]),
        ("7b a REQUEST_CHANGES after the same login's APPROVED fails",
         [rv(1, "APPROVED", OWNER), rv(2, "CHANGES_REQUESTED", OWNER)], {}, {}, False, [f"{OWNER} requested changes"]),
        ("8 a dismissed approval fails", [rv(1, "APPROVED", TENANT, dismissed=True)], {}, {}, False,
         [f"no {REVIEWER} approval"]),
        ("8b a COMMENTED review fails", [rv(1, "COMMENTED", OWNER)], {}, {}, False, [f"no {REVIEWER} approval"]),
        ("9 REVIEW_APPROVERS set: a login it leaves out no longer counts", [t], {},
         {"REVIEW_APPROVERS": "release-bot[bot]"}, False, [f"no {REVIEWER} approval"]),
        ("9b ... and a login it names counts", [rv(1, "APPROVED", "Release-Bot[bot]")], {},
         {"REVIEW_APPROVERS": " release-bot[bot] , other"}, True, [f"Release-Bot[bot] approved {H}"]),
        ("9c ... and $REVIEWER always counts", [rv(1, "APPROVED", REVIEWER)], {},
         {"REVIEW_APPROVERS": "release-bot[bot]"}, True, [f"{REVIEWER} approved {H}"]),
        ("10 a login's letter case is ignored", [rv(1, "APPROVED", "JeremyHahn")], {}, {}, True,
         [f"JeremyHahn approved {H}"]),
        ("11 a lane App's REQUEST_CHANGES does not veto an allowlisted approval",
         [t, rv(2, "CHANGES_REQUESTED", LANE)], {}, {}, True, [f"{TENANT} approved {H}"]),
        ("12 a Codex review failed after the Tenant's approval does not veto it", [t],
         {"attempts": FAILED_AFTER}, {}, True, [f"{TENANT} approved {H}"]),
        ("13 a Codex review live on the head holds the Tenant's approval", [t], {"attempts": LIVE}, {}, False,
         ["run 62", "waits for it"]),
        ("14 a Codex review failed after a Codex approval still voids it", [rv(1, "APPROVED", REVIEWER)],
         {"attempts": FAILED_AFTER}, {}, False, ["run 61", "failed or was cancelled"]),
        ("15 the Tenant's approval decides over a Codex approval with a failed review after it",
         [rv(1, "APPROVED", REVIEWER), rv(2, "APPROVED", TENANT)], {"attempts": FAILED_AFTER}, {}, True,
         [f"{TENANT} approved {H}"]),
        ("16 the author unread: fail closed", [t], {"author": None}, {}, False, ["author"]),
        ("17 a failed review, then a live one: live wins (fails)", [t],
         {"attempts": FAILED_AFTER + LIVE}, {}, False, ["run 62"]),
        # Round 11 (Tenant Agent 07:53Z): each allowlisted login's latest
        # decisive review across all heads stands.
        ("18 Codex REQUEST_CHANGES on an older head, then the Tenant's approval of the head, fails",
         [rv(1, "CHANGES_REQUESTED", REVIEWER, sha=OLD), rv(2, "APPROVED", TENANT)], {}, {}, False,
         [f"{REVIEWER} requested changes on {OLD}, standing on {H}"]),
        ("18b the owner's REQUEST_CHANGES on an older head holds a Codex approval of the head",
         [rv(1, "CHANGES_REQUESTED", OWNER, sha=OLD), rv(2, "APPROVED", REVIEWER)], {}, {}, False,
         [f"{OWNER} requested changes on {OLD}"]),
        ("19 the same login's REQUEST_CHANGES on an older head, then its approval of the head, passes",
         [rv(1, "CHANGES_REQUESTED", OWNER, sha=OLD), rv(2, "APPROVED", OWNER)], {}, {}, True,
         [f"{OWNER} approved {H}"]),
        ("20 a REQUEST_CHANGES on review page 2 fails", page1(), {"page2": [rv(300, "CHANGES_REQUESTED", OWNER)]},
         {}, False, [f"{OWNER} requested changes on {H}"]),
        ("20b ... and page 2 with only comments passes", page1(),
         {"page2": [rv(300, "COMMENTED", OWNER)]}, {}, True, [f"{TENANT} approved {H}"]),
    ] + [(f"21 a near-miss login's approval fails: {n}", [rv(1, "APPROVED", n)], {}, {}, False,
          [f"no {REVIEWER} approval"]) for n in NEAR] + [
        ("22 a dismissed REQUEST_CHANGES as GitHub returns it (state DISMISSED) does not revive the same "
         "login's earlier approval", [rv(1, "APPROVED", TENANT), rv(2, "DISMISSED", TENANT)], {}, {}, False,
         [f"no {REVIEWER} approval"]),
        ("22b a dismissed approval (state DISMISSED) fails", [rv(1, "DISMISSED", TENANT)], {}, {}, False,
         [f"no {REVIEWER} approval"]),
        ("22c a dismissed REQUEST_CHANGES (state DISMISSED) no longer blocks another login's approval",
         [rv(1, "DISMISSED", OWNER), rv(2, "APPROVED", TENANT)], {}, {}, True, [f"{TENANT} approved {H}"]),
        ("22d an approval after the same login's dismissed review passes",
         [rv(1, "DISMISSED", TENANT), rv(2, "APPROVED", TENANT)], {}, {}, True, [f"{TENANT} approved {H}"]),
    ]


def run_cases(prefix, script, env, extra=()):
    if script is None:
        check(False, f"{prefix}0 the step is there")
        return
    for label, reviews, kw, env_over, want, words in list(shared_cases()) + list(extra):
        # LOCAL (go-quicraft): both gates (not the queue job) run this
        # repository's P1 "Preserve failed re-reviews" check before the
        # verdict. It fails the gate on any Codex review that failed after a
        # Codex approval of the head, whoever else approved it: 14 fails with
        # its words, and 15 fails where the template's passes on the Tenant's
        # approval. Open for the owner (see the carrier's description).
        if prefix in ("G", "F") and label.startswith(("14 ", "15 ")):
            if label.startswith("15 "):
                label = "15 (go-quicraft) a Codex approval with a failed review after it fails beside the Tenant's approval"
            want, words = False, ["requested after its approval ended failure"]
        rc, out, reqs = run_step(script, routes_for(reviews, **kw), {**env, **env_over})
        ok = (rc == 0) == want and all(w in out for w in words) and TOKEN not in out
        check(ok, f"{prefix}{label} (rc {rc})", out)


# --- V --------------------------------------------------------------------

def section_v():
    m = re.match(r"# code-review-template: v5\.(1[6-9]|[2-9]\d)\.\d+ ", SRC)
    check(m is not None, "V1 line 1 is v5.16.0 or later")
    head = SRC.split("\njobs:\n", 1)[0] + "\n" + CHANGELOG
    entry = block(head, "# v5.16.0 (2026-12-05, Tenant Agent order 06:58Z", "# v5.15.2 (") or ""
    check(bool(entry), "V2 the header has the v5.16.0 changelog entry (2026-12-05, Tenant Agent order 06:58Z)")
    check("ruling 590" in entry and "sdlc.md" in entry and "code-review-v5160-tests.py" in entry,
          "V3 the entry names owner ruling 590, sdlc.md and these tests")
    ips = re.findall(r"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?![\w.])", SRC)
    check(not ips, f"V4 the template names no IPv4 address ({ips[:3]})")
    check(re.search(r"(?i)(?<![\w:])(?:[0-9a-f]{1,4}:){4,7}[0-9a-f]{1,4}(?![\w:])", SRC) is None,
          "V5 the template names no IPv6 address")
    readme = (HERE.parent / "README.md").read_text() if WORKFLOW == HERE.parent / "code-review.yml" else None
    if readme is not None:
        check("| `code-review.yml` | v5.16.0 |" in readme, "V6 the README's version row is v5.16.0")


# --- H --------------------------------------------------------------------

def section_h():
    s = scripts()
    for name, t in s.items():
        check(t is not None, f"H0 the {name} step is there")
    for fn in ("approval_of", "attempts", "verdict_of", "lineage"):
        got = [func(t, fn) for t in s.values()]
        check(all(got) and got[0] == got[1] == got[2],
              f"H1 {fn}() is the same in the hosted gate, the folded gate step and the queue job",
              [g is not None for g in got])
    note = [block(t, "# v5.16.0 (owner ruling 590, sdlc.md): THE APPROVAL READER", "approval_of() {")
            for t in s.values()]
    check(all(note) and note[0] == note[1] == note[2], "H2 the approval reader's comment is the same in all three")
    # The decision runs from the v5.16.0 comment to the verdict case's
    # esac at the step's own indent (none, once dedented).
    g = [re.search(r"(?ms)^# v5\.16\.0 \(owner ruling 590\): the allowlisted verdict.*?^esac\n", x or "")
         for x in (s["hosted gate"], s["folded gate step"])]
    check(all(g) and g[0].group(0) == g[1].group(0),
          "H3 the gates' decision (approval_of to the verdict case) is the same in both gates")
    for name, t in s.items():
        t = t or ""
        check('approval_of "$' in t and "REVIEW_APPROVERS" not in t.replace('"${REVIEW_APPROVERS:-}"', "")
              .replace("(REVIEW_APPROVERS, ruling 590)", "").replace("REVIEW_APPROVERS (comma-separated", ""),
              f"H4 the {name} reads the verdict through approval_of and the allowlist only from the env")
    for name, job in (("gate", "gate"), ("queue", "queue")):
        check(re.search(r"\n      REVIEW_APPROVERS: \$\{\{", JOBS.get(job, "")) is not None,
              f"H5 the {name} job's env sets REVIEW_APPROVERS")
    head = SRC.split("\njobs:\n", 1)[0] + "\n" + CHANGELOG
    check(re.search(r"\n  REVIEW_APPROVERS: \$\{\{", head) is not None,
          "H6 the workflow env sets REVIEW_APPROVERS (the codex job's gate step)")


# --- B --------------------------------------------------------------------

# sha256 of the joined unchanged parts at aeaaa17 (after v5210_undo), used when the commit is
# not in this checkout (a shallow clone). Recompute with `git show`.
DIGESTS = {
    # go-quicraft: this copy's local lines, as on main before v5.16.0 (the template's is aea45941...).
    "env CONFIG_ONLY_*": "3d3ff8b8209d476f4bec11a6072598ca123bd59f235405e3910a6373d71a7996",
    # go-quicraft: this copy's local lines, as on main before v5.16.0 (the template's is d0cdcb58...).
    "hosted gate: the config-only reader": "ad7bb16eb6a87303324b7e61e7a8208bc8a52013937e7f8ccc550368dbe6394e",
    # go-quicraft: this copy's local lines, as on main before v5.16.0 (the template's is d0cdcb58...).
    "folded gate step: the config-only reader": "ad7bb16eb6a87303324b7e61e7a8208bc8a52013937e7f8ccc550368dbe6394e",
    # go-quicraft: this copy's local lines, as on main before v5.16.0 (the template's is d0cdcb58...).
    "queue job: the config-only reader": "ad7bb16eb6a87303324b7e61e7a8208bc8a52013937e7f8ccc550368dbe6394e",
    "hosted gate: the no-review exits": "d960a9492a3c2bb63aa440d08a46fd6c7e1595b269f65d76def80bedaf4b3679",
    "hosted gate: holds()": "7c5fe76be8e03f462a46cdfe49f400a306371aa8d79f14531e1a8edaa24bd82d",
    "hosted gate: the failed-review, scope and hold reads before the verdict":
        "8ccba9f8a1d7adafd839de69806b5d2f401874679b1bb2e672cefd0dab34402c",
    "folded gate step: the no-review exits": "d960a9492a3c2bb63aa440d08a46fd6c7e1595b269f65d76def80bedaf4b3679",
    "folded gate step: holds()": "7c5fe76be8e03f462a46cdfe49f400a306371aa8d79f14531e1a8edaa24bd82d",
    "folded gate step: the failed-review, scope and hold reads before the verdict":
        "8ccba9f8a1d7adafd839de69806b5d2f401874679b1bb2e672cefd0dab34402c",
    "queue job: the hold": "8ddbfbfbef11e7ad0daa961f39a004e113a8c5dea4d477d35857c898e5d1a5c0",
    "queue job: the config-only exit": "5677135cc20eb03e1ff846cd44869be14ceba6a995487ea850b8e0b332580006",
}


def v5210_undo(k, v):
    """The named v5.21.0 changes taken out again, so B1 still pins everything else: Y-6 names `statuses`
    (decision 16), the comment-only lines (shortened for the size ceiling), and the no-review exits'
    green-CI Gate read and their message (ruling 2029 (b))."""
    if not v:
        return v
    if k == "env CONFIG_ONLY_*":
        return v.replace("|permissions|statuses|write-all|", "|permissions|write-all|", 1)
    v = "".join(l for l in v.splitlines(True) if not l.lstrip().startswith("#"))
    if k.endswith("the config-only reader"):  # v5.24.0: compressed answers, and 300 s with a stall limit for 60
        v = v.replace("curl -sS --compressed ", "curl -sS ").replace("-m 300 -Y 1000 -y 45 ", "--max-time 60 ")
    if k.endswith("reads before the verdict"):  # v5.25.0: the hosted gate keeps a cancelled review job's reason for outstanding()
        why = "this run's Codex review job was cancelled, so no earlier approval of $EVENT_SHA is reused (v5.12.12)"
        v = v.replace("  cancelled)\n    cancelled=\"" + why + "\"\n"
                      "    [ \"$FORGE\" = github ] && [ \"${GITHUB_JOB:-}\" = gate ] || fail \"$cancelled\" ;;\n",
                      "  cancelled) fail \"" + why + "\" ;;\n")
    if k.endswith("the no-review exits"):
        v = re.sub(r"(?ms)^  if \[ -z \"\$config\" \] && \[ \"\$FORGE\" = github \]; then\n    ci=\$\(get .*?\n  fi\n", "", v, count=1)
        v = v.replace("All $n changed files are not code (ruling 2029: CI and build files, generated files and documents): "
                      "no code review is required; CI Gate is green.",
                      "All $n changed files are documentation or configuration: no code changed, so no code review is required.")
    return v


def unchanged_parts(src):
    s = scripts(src)
    out = {}
    head = src.split("\njobs:\n", 1)[0] + "\n" + CHANGELOG
    out["env CONFIG_ONLY_*"] = "".join(l + "\n" for l in head.split("\n") if l.startswith("  CONFIG_ONLY_"))
    for name, t in s.items():
        r = block(t, "THE CONFIG-ONLY READER", "# End of the config-only reader.")
        # v5.19.0 (Tenant review B1): the reader's one added line, the Tenant's approval on a
        # sensitive path (code-review-v5190-tests.py), is the only change since aeaaa17.
        out[f"{name}: the config-only reader"] = r and "".join(
            l for l in r.splitlines(True) if not l.rstrip().endswith("# v5.19.0 B1"))
    for name in ("hosted gate", "folded gate step"):
        t = s[name]
        m = re.search(r"(?ms)^config=''\n.*?\n  exit 0\nfi\n", t or "")
        out[f"{name}: the no-review exits"] = m and m.group(0)
        out[f"{name}: holds()"] = func(t, "holds")
        m = re.search(r"(?ms)^case \"\$REVIEW_RESULT\" in\n.*?^holds\n", t or "")
        out[f"{name}: the failed-review, scope and hold reads before the verdict"] = m and m.group(0)
    q = s["queue job"]
    out["queue job: the hold"] = block(q, "`needs-owner` is the only hold", "on hold (needs-owner)")
    m = re.search(r"(?ms)^# End of the config-only reader\.\n.*?(?=^# v5\.14\.2 \(P1-a and P1-b\): THE ATTEMPT)", q or "")
    out["queue job: the config-only exit"] = m and m.group(0)
    return out


def section_b():
    new = unchanged_parts(SRC)
    old_src = None
    try:
        p = subprocess.run(["git", "-C", str(HERE), "show", f"{BASE_COMMIT}:{REL}"], capture_output=True, text=True,
                           timeout=60)
        if p.returncode == 0 and p.stdout:
            old_src = p.stdout
    except (OSError, subprocess.SubprocessError):
        old_src = None
    old = unchanged_parts(old_src) if old_src else None
    for k, v in new.items():
        if not v:
            check(False, f"B1 {k}: found")
            continue
        if old is not None:
            check(v5210_undo(k, old.get(k)) == v5210_undo(k, v),
                  f"B1 {k}: byte for byte as at {BASE_COMMIT}, but for v5.21.0's named changes")
        elif k in DIGESTS:
            check(hashlib.sha256(v5210_undo(k, v).encode()).hexdigest() == DIGESTS[k], f"B1 {k}: digest as at {BASE_COMMIT}")
        else:
            check(False, f"B1 {k}: {BASE_COMMIT} unreadable and no digest")
    if old is None:
        print(f"note: {BASE_COMMIT} not in this checkout; compared by digest")


# --- X --------------------------------------------------------------------

def section_x():
    v = load("code-review-v5130-tests")
    ev = v.load_ev(WORKFLOW)
    head = SRC.split("\njobs:\n", 1)[0] + "\n" + CHANGELOG
    exprs = {"workflow env": re.search(r"\n  REVIEW_APPROVERS: (\$\{\{.*\}\})\n", head),
             "gate job env": re.search(r"\n      REVIEW_APPROVERS: (\$\{\{.*\}\})\n", JOBS.get("gate", "")),
             "queue job env": re.search(r"\n      REVIEW_APPROVERS: (\$\{\{.*\}\})\n", JOBS.get("queue", ""))}
    gh, gt = "https://github.com", "https://gitea.example.test"
    for name, m in exprs.items():
        if m is None:
            check(False, f"X0 the {name} sets REVIEW_APPROVERS")
            continue
        e = m.group(1)

        def val(server, vars_):
            return ev["evaluate"](e, {"github": {"server_url": server}, "vars": vars_})[0]

        check(val(gh, {}) == DEFAULT, f"X1 {name}: the default list on GitHub ({val(gh, {})!r})")
        check(val(gh, {"REVIEW_APPROVERS": "a,b"}) == "a,b", f"X2 {name}: vars.REVIEW_APPROVERS when set")
        if name != "queue job env":
            check(val(gt, {"REVIEW_APPROVERS": "a,b"}) in ("", None), f"X3 {name}: empty on Gitea")
        else:
            # The queue job runs on GitHub's merge queue only.
            check("merge_group" in JOBS.get("queue", ""), f"X3 {name}: the queue job runs on merge_group only")


# --- P --------------------------------------------------------------------

def section_p():
    for name, t in scripts().items():
        fn = func(t, "approval_of")
        if fn is None:
            check(False, f"P0 the {name} defines approval_of")
            continue

        def decide(reviews, author=AUTHOR, approvers=DEFAULT, reviewer=REVIEWER):
            pre = 'set -euo pipefail\nfail() { echo "FAIL $*" >&2; exit 3; }\n'
            env = {"PATH": "/usr/local/bin:/usr/bin:/bin", "REVIEWER": reviewer, "REVIEW_APPROVERS": approvers,
                   "R": json.dumps(reviews), "A": author, **HEAD_ENV}
            p = subprocess.run(["bash", "--noprofile", "--norc", "-c",
                                pre + fn + 'approval_of "$R" "' + H + '" "$A" \'["cmd/app/main.go"]\''],
                               env=env, capture_output=True, text=True, timeout=60)
            if p.returncode != 0:
                return {"rc": p.returncode, "err": p.stderr.strip()}
            return json.loads(p.stdout)

        t_ = rv(1, "APPROVED", TENANT)
        cases = [
            ("1 Tenant approval on the head", decide([t_]), "APPROVED", TENANT),
            ("2 approval of an older head only", decide([rv(1, "APPROVED", TENANT, sha=OLD)]), "NONE", ""),
            ("3 lane App approval", decide([rv(1, "APPROVED", LANE)]), "NONE", ""),
            ("4 author self-approval", decide([t_], author=TENANT), "NONE", ""),
            ("5 allowlisted REQUEST_CHANGES beside an approval",
             decide([t_, rv(2, "CHANGES_REQUESTED", OWNER)]), "REQUEST_CHANGES", OWNER),
            ("6 Codex approval", decide([rv(1, "APPROVED", REVIEWER)]), "APPROVED", REVIEWER),
            ("7 APPROVED after the same login's REQUEST_CHANGES",
             decide([rv(1, "REQUEST_CHANGES", OWNER), rv(2, "APPROVED", OWNER)]), "APPROVED", OWNER),
            ("8 dismissed approval", decide([rv(1, "APPROVED", TENANT, dismissed=True)]), "NONE", ""),
            ("9 override leaves the Tenant out", decide([t_], approvers="x"), "NONE", ""),
            ("9b empty allowlist (Gitea): the reviewer alone",
             decide([t_, rv(2, "APPROVED", "codex")], approvers="", reviewer="codex"), "APPROVED", "codex"),
            ("9c empty allowlist (Gitea): no one else", decide([t_], approvers="", reviewer="codex"), "NONE", ""),
            ("10 the author's own REQUEST_CHANGES still counts",
             decide([rv(1, "APPROVED", OWNER), rv(2, "CHANGES_REQUESTED", TENANT)], author=TENANT),
             "REQUEST_CHANGES", TENANT),
            ("11 another approver before Codex",
             decide([rv(1, "APPROVED", REVIEWER, at="2026-12-05T09:00:00Z"), rv(2, "APPROVED", OWNER)]),
             "APPROVED", OWNER),
            ("12 the latest by time, not by list order",
             decide([rv(2, "APPROVED", OWNER, at="2026-12-05T09:00:00Z"),
                     rv(1, "CHANGES_REQUESTED", OWNER, at="2026-12-05T08:00:00Z")]), "APPROVED", OWNER),
            ("13 a PENDING review", decide([rv(1, "PENDING", OWNER)]), "NONE", ""),
            ("14 a review with no user", decide([{"id": 1, "state": "APPROVED", "commit_id": H}]), "NONE", ""),
            ("18 REQUEST_CHANGES on an older head beside another login's approval of the head",
             decide([rv(1, "CHANGES_REQUESTED", REVIEWER, sha=OLD), rv(2, "APPROVED", TENANT)]),
             "REQUEST_CHANGES", REVIEWER),
            ("19 the same login: REQUEST_CHANGES on an older head, then approval of the head",
             decide([rv(1, "CHANGES_REQUESTED", OWNER, sha=OLD), rv(2, "APPROVED", OWNER)]), "APPROVED", OWNER),
            ("19b the same login: approval of the head, then REQUEST_CHANGES on an older head (later)",
             decide([rv(1, "APPROVED", OWNER), rv(2, "CHANGES_REQUESTED", OWNER, sha=OLD)]),
             "REQUEST_CHANGES", OWNER),
            ("22 a DISMISSED review after an approval revives nothing",
             decide([rv(1, "APPROVED", TENANT), rv(2, "DISMISSED", TENANT)]), "NONE", ""),
            ("22b a dismissed flag after an approval revives nothing",
             decide([rv(1, "APPROVED", TENANT), rv(2, "CHANGES_REQUESTED", TENANT, dismissed=True)]), "NONE", ""),
        ] + [(f"21 near-miss login {n}", decide([rv(1, "APPROVED", n)]), "NONE", "") for n in NEAR]
        for label, got, state, who in cases:
            check(got.get("state") == state and got.get("who") == who,
                  f"P{label} ({name}): {state} {who}".rstrip(), got)
        got = decide([t_], author="")
        check(got.get("rc") == 3 and "author" in got.get("err", ""), f"P15 an author unread fails closed ({name})", got)
        got = decide({"message": "x"})
        check(got.get("rc") == 3, f"P16 reviews that are not a list fail closed ({name})", got)
        got = decide([t_, "x"])
        check(got.get("rc") == 3, f"P16b a review that is not an object fails closed ({name})", got)
        got = decide([rv(1, "CHANGES_REQUESTED", OWNER, sha=OLD), rv(2, "APPROVED", TENANT)])
        check(got.get("on") == OLD, f"P18b a change request names the head it is on ({name})", got)
        got = decide([t_])
        check(got.get("at") == "2026-12-05T07:00:01Z", f"P17 an approval carries its time for attempts ({name})", got)


# --- G, F, Q --------------------------------------------------------------

def section_g():
    script = scripts()["hosted gate"]
    twin = [("18 a twin reviewing the head holds the Tenant's approval (the twin check stays)",
             [rv(1, "APPROVED", TENANT)], {"twins": (63,)}, {}, False, ["run 63"]),
            ("19 needs-owner holds every approval", [rv(1, "APPROVED", TENANT)],
             {"labels": ("code-review", "task:ready", "needs-owner")}, {}, False, ["needs-owner"])]
    run_cases("G", script, gate_env(), twin)
    # Gitea: the allowlist is empty, so only the reviewer counts, as before.
    env = gate_env(gitea=True)
    files = [["GET /pulls/7/files?*page=1", 200, json.dumps([{"filename": "pkg/x.go"}])],
             ["GET /pulls/7/files?*", 200, "[]"]]
    gitea_routes = lambda reviews: files + routes_for(reviews)
    rc, out, _ = run_step(script, gitea_routes([rv(1, "APPROVED", TENANT)]), env)
    check(rc != 0 and "no codex approval" in out, f"G20 Gitea: the Tenant's approval does not count (rc {rc})", out)
    rc, out, _ = run_step(script, gitea_routes([rv(1, "APPROVED", "codex")]), env)
    check(rc == 0 and f"codex approved {H}" in out, f"G21 Gitea: the reviewer's approval passes (rc {rc})", out)


def section_f():
    script = scripts()["folded gate step"]
    env = {**gate_env(), "GITHUB_JOB": "review"}
    run_cases("F", script, env)


def section_q():
    script = scripts()["queue job"]
    extra = [("18 a Codex approval with an empty body fails", [rv(1, "APPROVED", REVIEWER, body_=" \n")], {}, {},
              False, ["empty body"]),
             ("19 the Tenant's approval with an empty body passes (no Codex body to check)",
              [rv(1, "APPROVED", TENANT, body_="")], {}, {}, True, [f"{TENANT} approved {H}"]),
             ("20 needs-owner holds every approval", [rv(1, "APPROVED", TENANT)],
              {"labels": ("task:ready", "needs-owner")}, {}, False, ["needs-owner"])]
    run_cases("Q", script, queue_env(), extra)


def main():
    for tool in ("jq", "bash"):
        if subprocess.run(["sh", "-c", f"command -v {tool}"], capture_output=True).returncode:
            fatal(f"{tool} is not on PATH")
    if not ATTEMPT_JQ:
        fatal("the workflow env has no CODEX_ATTEMPT_JQ")
    if not HEAD_ENV["HEAD_APPROVAL_JQ"]:
        fatal("the workflow env has no HEAD_APPROVAL_JQ")
    section_v()
    section_h()
    section_b()
    section_x()
    section_p()
    section_g()
    section_f()
    section_q()
    print(f"{'ALL PASS' if not FAILS else f'{FAILS} FAILED'} (code-review v5.16.0)")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
