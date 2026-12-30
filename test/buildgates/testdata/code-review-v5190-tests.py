"""Tests for code-review v5.19.0 (no codex runner; the review blockers B1-B4)
and code-review-claude.yml v1.2.0.

Behavioural: the `runner` probe, the `norunner` step, each job's approval_of
and code-review-claude.yml's wait step are extracted from the workflows and
run in bash against a stubbed curl that serves fixed answers and logs every
call; the head approval's jq library (HEAD_APPROVAL_JQ and its inputs) is read
from the workflow env. Text checks cover the wiring only.

  P  the probe reads absent only when a codex job has waited NO_RUNNER_AFTER s
     with no runner and none runs or ran on one in that time; a failed read,
     a short wait or a codex job on a runner reads present
  B1 one decision: the three approval_of copies (the folded gate, the hosted
     gate, the queue job) and norunner each call cr_head_approval and agree on
     one case table; on a sensitive path an approval passes only beside the
     second approver's approval of THAT head, matched by user id and type Bot, never by
     login; a file list not read in full is sensitive
  B2 cr_sensitive classes every line of code-review-v5190-paths.txt (real
     paths from the go-luks2, go-qrdb and go-quicbaas trees, the go-xkms
     DEEP_REVIEW_PATHS entries, letter case, camelCase and joined words)
  B3 code-review-claude.yml's wait step takes a github-actions[bot] marker only
     beside a pull_request_target run of .github/workflows/code-review.yml for
     this PR into the default branch, on the head and its branch, whose hosted
     `Code Review (codex)` job failed at the guard; any other run, or a
     base_ref_changed event on any page of the PR's timeline, stops it, and
     an unread timeline page fails
  B4 a GPU-marked $REVIEWER approval approves nothing, in approval_of and in
     norunner
  N  norunner: the base retarget, the needs-owner hold, a moved head and a
     standing allowlisted change request fail; with no approval, only a round
     event with the review requested and CI Gate green posts the marker once
     and dispatches code-review-claude.yml, then fails
  W  the review job yields `Code Review (codex)` to norunner only when the
     probe reads absent; merge_group and fork heads are unchanged; the two new
     jobs use github.token alone
  C  code-review-claude.yml v1.2.0 takes a github-actions[bot] marker only when
     a hosted `Code Review (codex)` job corroborates it

GitHub's review API returns each review's user as a simple user ({login, id,
type, ...}); it names no App. The second approver is an App's bot account, user id
TENANT_APPROVER_ID, type Bot.

Run: python3 -I software/templates/github-actions/testdata/code-review-v5190-tests.py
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
# v5.20.0: in a repository the suite runs from its testdata/ with the workflow's path as
# the argument (as the other suites); code-review-claude.yml is beside it.
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
WF = WORKFLOW.read_text()
CLL = (WORKFLOW.parent / "code-review-claude.yml").read_text()

failed = 0


def check(name, ok, detail=""):
    global failed
    print(f"{'ok  ' if ok else 'FAIL'} {name}{': ' + detail if detail and not ok else ''}")
    if not ok:
        failed += 1


def job(name, src=None):
    m = re.search(rf"^  {name}:\n(.*?)(?=^  [A-Za-z_-]+:\n|\Z)", WF if src is None else src, re.S | re.M)
    return m.group(0) if m else ""


def run_block(jobtext):
    m = re.search(r"^        run: \|\n((?:^ {10}.*\n|^\n)+)", jobtext, re.M)
    return "".join(line[10:] if line.strip() else "\n" for line in m.group(1).splitlines(True)) if m else ""


RUNNER, NORUNNER, REVIEW = job("runner"), job("norunner"), job("review")
check("W the runner and norunner jobs exist", bool(RUNNER) and bool(NORUNNER))
def step_run(jobtext, step_id):
    """The run block of the step with id step_id (v5.20.0: the runner job has the route step first)."""
    m = re.search(rf"^        id: {step_id}\n(?:^        (?!run:).*\n)*", jobtext, re.M)
    return run_block(jobtext[m.start():]) if m else ""


PROBE, GUARD = step_run(RUNNER, "probe"), run_block(NORUNNER)
m = re.search(r"^  CODEX_ATTEMPT_JQ: \|\n((?:^    .*\n|^\n)+)", WF, re.M)
ATTEMPT_JQ = "".join(line[4:] for line in m.group(1).splitlines(True)) if m else ""
# The head approval's library and inputs (workflow env, B1).
m = re.search(r"^  HEAD_APPROVAL_JQ: \|\n((?:^    .*\n|^\n)+)", WF, re.M)
HEAD = {"HEAD_APPROVAL_JQ": "".join(line[4:] for line in m.group(1).splitlines(True)) if m else ""}
for k in ("TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS",
          "NON_CODE_PATHS", "REVIEWED_PATHS", "CONFIG_ONLY_EXCLUDE"):
    m = re.search(rf"^  {k}: '([^']*)'$", WF, re.M)
    HEAD[k] = m.group(1) if m else ""
# v5.21.0 (second review, A): norunner runs cr_held (NOT_CODE_SH) before the head approval; the file facts are
# stubbed (every path a regular file, every dependency change a version bump; code-review-v5210-tests.py runs them).
m = re.search(r"^  NOT_CODE_SH: \|\n((?:^    .*\n|^\n)+)", WF, re.M)
HEAD["CR_HELD"] = "[]"  # a direct approval_of reads no held dependency file; a step running cr_held sets its own
HEAD["NOT_CODE_SH"] = ("".join(line[4:] for line in m.group(1).splitlines(True)) if m else "") + (
    "cr_facts() { jq -c '[.[]? | objects | .filename, .previous_filename | strings] as $n | {modes: ($n | map({key: ., value: "
    "{base: {mode: \"100644\"}, head: {mode: \"100644\"}}}) | from_entries), deps: ($n | map({key: ., value: \"pass\"}) "
    "| from_entries)}' \"$1\" 2>/dev/null || echo null; }\ncr_gen_re() { :; }\n")
m = re.search(r"^  SENSITIVE_REPO_SH: \|\n((?:^    .*\n|^\n)+)", WF, re.M)
REPO_SH = "".join(line[4:] for line in m.group(1).splitlines(True)) if m else ""
# v5.20.0: norunner reads the notice library, the tier, the floor and the scope job's outputs too.
V520 = {}
# v5.20.1: and the fallback marker reader.
for k in ("CR_NOTICE_SH", "DEEP_REVIEW_PATHS", "CLAUDE_FLOOR_JQ", "CR_FALLBACK_SH", "CR_STATUS_SH"):  # v5.21.0: and the status
    m = re.search(rf"^  {k}: \|\n((?:^    .*\n|^\n)+)", WF, re.M)
    if m:
        V520[k] = "".join(line[4:] for line in m.group(1).splitlines(True))
for k in ("REVIEW_TIER", "REVIEW_LARGE_FILES"):
    m = re.search(rf"^  {k}: '(.*)'$", WF, re.M)
    if m:
        V520[k] = m.group(1).replace("''", "'")
V520.update({"SCOPE_RESULT": "success", "GITHUB_REPOSITORY": "o/r", "CLAUDE_DEEP_MODEL": "claude-opus-5-6",
             "SCOPE": json.dumps({"skip": "false", "code": "true", "row": "true", "trusted": "true", "deps": "false", "config": "false"})})
check("W the probe, the guard, CODEX_ATTEMPT_JQ and the head approval's env are read",
      all([PROBE, GUARD, ATTEMPT_JQ, REPO_SH] + list(HEAD.values())))
check("B2 the repository list is read from the default branch only",
      "CR_DEFAULT_BRANCH: ${{ github.event.repository.default_branch }}" in WF and "?ref=" in REPO_SH)
check("B2 every step that decides a head approval reads the repository list first",
      WF.count('eval "$SENSITIVE_REPO_SH"; cr_repo_paths || fail') == 4)
# No repository list unless a test sets one.
HEAD["SENSITIVE_REPO_PATHS"] = ""
check("B1 the Tenant is user id 353751782", HEAD["TENANT_APPROVER_ID"] == "353751782", HEAD["TENANT_APPROVER_ID"])
check("B1 norunner carries no approver or path list of its own",
      not re.search(r"TENANT_APPROVER:|SENSITIVE_PATHS:|SENSITIVE_WORDS:", NORUNNER))

CURL = r'''#!/usr/bin/env python3
import json, os, sys
a = sys.argv[1:]; out = None; fmt = ""; method = "GET"; data = None; url = None
takes = {"-o", "-w", "-H", "-X", "--max-time", "--retry", "--proto", "--data-binary"}
i = 0
while i < len(a):
    x = a[i]
    if x in takes:
        v = a[i + 1]; i += 2
        if x == "-o": out = v
        elif x == "-w": fmt = v
        elif x == "-X": method = v
        elif x == "--data-binary": data = open(v[1:]).read()
        continue
    if not x.startswith("-"): url = x
    i += 1
path = url.split("/repos/o/r", 1)[1]
routes = json.load(open(os.environ["ROUTES"]))
key = max((k for k in routes if (method + " " + path).startswith(k)), key=len, default=None)
with open(os.environ["CALLS"], "a") as f:
    f.write(json.dumps({"m": method, "p": path, "d": data}) + "\n")
code, body = routes[key] if key else (404, {"message": "Not Found"})
open(out, "w").write(json.dumps(body))
sys.stdout.write(fmt.replace("%{http_code}", str(code)))
'''


def run(script, routes, env):
    with tempfile.TemporaryDirectory() as d:
        b = os.path.join(d, "bin")
        os.mkdir(b)
        with open(os.path.join(b, "curl"), "w") as f:
            f.write(CURL)
        os.chmod(os.path.join(b, "curl"), 0o755)
        rp, calls, out = os.path.join(d, "routes.json"), os.path.join(d, "calls"), os.path.join(d, "out")
        json.dump(routes, open(rp, "w"))
        open(calls, "w").close()
        open(out, "w").close()
        e = {"PATH": b + os.pathsep + os.environ["PATH"], "ROUTES": rp, "CALLS": calls, "GITHUB_OUTPUT": out,
             "REPO_API": "https://api.test/repos/o/r", "GITHUB_RUN_ID": "500", "GH_API_TOKEN": "t",
             "CODEX_ATTEMPT_JQ": ATTEMPT_JQ, "HOME": d, "TMPDIR": d, "SENSITIVE_REPO_SH": REPO_SH,
             "CR_DEFAULT_BRANCH": "main", **HEAD, **V520}
        e.update(env)
        r = subprocess.run(["bash", "-e", "-c", script], env=e, capture_output=True, text=True, cwd=d, timeout=120)
        return r.returncode, r.stdout + r.stderr, open(out).read(), [json.loads(x) for x in open(calls)]


def iso(t):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


NOW = time.time()


def probe(active_jobs, completed=None, run_status=200):
    routes = {"GET /actions/runs/500": [run_status, {"workflow_id": 7}],
              "GET /actions/workflows/7/runs?status=": [200, {"workflow_runs": []}],
              "GET /actions/workflows/7/runs?status=queued": [200, {"workflow_runs": [{"id": 501}]}],
              "GET /actions/runs/501/jobs": [200, {"jobs": active_jobs}]}
    if completed:
        routes["GET /actions/workflows/7/runs?status=completed"] = [200, {"workflow_runs": [
            {"id": 502, "updated_at": iso(NOW - 60)}]}]
        routes["GET /actions/runs/502/jobs"] = [200, {"jobs": completed}]
    return run(PROBE, routes, {"NO_RUNNER_AFTER": "600"})


waiting = {"name": "Code Review (codex)", "labels": ["codex"], "status": "queued", "runner_name": "",
           "created_at": iso(NOW - 900)}
rc, log, out, _ = probe([waiting])
check("P a codex job queued 15 min with no runner reads absent", rc == 0 and out == "codex_runner=absent\n", log + out)
rc, log, out, _ = probe([dict(waiting, created_at=iso(NOW - 100))])
check("P a codex job queued 100 s reads present", rc == 0 and out == "codex_runner=present\n", log + out)
rc, log, out, _ = probe([waiting, {"name": "Code Review (codex)", "labels": ["codex"], "status": "in_progress",
                                   "runner_name": "codex-1", "started_at": iso(NOW - 2000)}])
check("P a codex job on a runner reads present", rc == 0 and out == "codex_runner=present\n", log + out)
rc, log, out, _ = probe([waiting], completed=[{"name": "Code Review (codex)", "labels": ["codex"],
                                               "status": "completed", "runner_name": "codex-1",
                                               "started_at": iso(NOW - 400), "completed_at": iso(NOW - 120)}])
check("P a codex job that ended on a runner 2 min ago reads present", rc == 0 and out == "codex_runner=present\n",
      log + out)
rc, log, out, _ = probe([dict(waiting, labels=["ubuntu-latest"])])
check("P a waiting job without the codex label reads present", rc == 0 and out == "codex_runner=present\n", log + out)
rc, log, out, _ = probe([waiting], run_status=403)
check("P a failed read reads present", rc == 0 and out == "codex_runner=present\n", log + out)


def sensitive_of(paths, **env):
    """cr_sensitive over a list of paths -> the sensitive ones."""
    r = subprocess.run(["jq", "-c", HEAD["HEAD_APPROVAL_JQ"] + "cr_sensitive"], input=json.dumps(paths),
                       capture_output=True, text=True, env={**os.environ, **HEAD, **env})
    if r.returncode != 0:
        check("B2 cr_sensitive runs", False, r.stderr)
        return None
    return json.loads(r.stdout)


fixture = [l.split(" ", 1) for l in (HERE / "code-review-v5190-paths.txt").read_text().splitlines()
           if l.strip() and not l.startswith("#")]
check("B2 the fixture holds only S and N lines", all(len(x) == 2 and x[0] in ("S", "N") for x in fixture))
want_s = [p for k, p in fixture if k == "S"] + [
    "pkg/auth/login.go", "auth.go", "internal/authz/policy.go", "pkg/RBAC/x.go", "crypto/aes.go",
    "pkg/kms/kms_test.go", "tls/conf.go", "pkg/pki-roots/ca.go", ".github/workflows/ci.yml",
    "scripts/factory/pump.sh", "scripts/lane-run", "scripts/pump-tick.sh", "pkg/AuthN/x.go", "PKG/TPM2/A.GO",
    "internal/tpm2/a_test.go", "pkg/key_ring/k.go", "pkg/keyRing/k.go", ".GitHub/Workflows/CI.yml"]
want_n = [p for k, p in fixture if k == "N"] + [
    "README.md", "pkg/author/name.go", "docs/authoring.md", "cmd/server/main.go", "github/x.go",
    "scripts/build.sh"]
check(f"B2 the fixture is not trivial ({len(want_s)} S, {len(want_n)} N)", len(want_s) >= 100 and len(want_n) >= 40)
got = sensitive_of(want_s)
if got is not None:
    missed = [p for p in want_s if p not in got]
    check(f"B2 every S path is sensitive ({len(want_s) - len(missed)}/{len(want_s)})", not missed, ", ".join(missed[:10]))
got = sensitive_of(want_n)
if got is not None:
    check(f"B2 no N path is sensitive ({len(want_n) - len(got)}/{len(want_n)})", not got, ", ".join(got[:10]))
got = sensitive_of([None, 7])
check("B2 a path that is not a string is sensitive", got is not None and len(got) == 2, str(got))
# The repository's own list (.github/sensitive-paths on the default branch).
got = sensitive_of(["internal/af/af.go", "docs/x.md", "README.md"], SENSITIVE_REPO_PATHS="^internal/|^docs/x\\.md$")
check("B2 a path under the repository's list is sensitive", got == ["internal/af/af.go", "docs/x.md"], str(got))
r = subprocess.run(["jq", "-c", HEAD["HEAD_APPROVAL_JQ"] + "cr_sensitive"], input='["README.md"]',
                   capture_output=True, text=True,
                   env={k: v for k, v in {**os.environ, **HEAD}.items() if k != "SENSITIVE_REPO_PATHS"})
check("B2 an unread repository list fails", r.returncode != 0 and "unread" in r.stderr, r.stdout + r.stderr)

# The seed lists: each repository's listed paths are sensitive under its own list.
SEEDS = HERE.parent / "sensitive-paths"
seed_cases = {
    "go-luks2": ["internal/areacipher/xts.go", "internal/af/af.go", "internal/header/header.go", "internal/dm/dm.go"],
    "go-enclave": ["secretmem.go", "memlock.go", "constanttime.go", "harden.go", "allocator.go", "nocopy.go",
                   "backends/amdsev/sev.go", "backends/inteltdx/tdx.go", "backends/armtrustzone/tz.go"],
    "go-xkms": ["xkey/pkg/secretservice/s.go", "pkg/staticpw/p.go", "pkg/keypolicy/p.go", "pkg/keyversion/v.go",
                "xkey/pkg/oath/o.go", "xkey/pkg/ccid/c.go", "xkey/pkg/pwimport/i.go", "pkg/ssh/keys/k.go",
                "pkg/ssh/agent/a.go", "pkg/backend/azurekv/c.go"],
    "go-qrdb": ["pkg/tenant/t.go", "pkg/user/u.go"],
    "go-quicbaas": ["pkg/iam/iam.go", "api/proto/iam/iam.proto", "pkg/tenantctx/ctx.go"],
}
# v5.20.0: a repository's copy has no seed directory; it reads its own list,
# .github/sensitive-paths beside .github/workflows/, and checks its own case when the
# list above names the repository (GITHUB_REPOSITORY, else the checkout's directory name).
LOCAL_SEED = WORKFLOW.parent.parent / "sensitive-paths"
if not SEEDS.is_dir():
    _me = (os.environ.get("GITHUB_REPOSITORY") or "").rsplit("/", 1)[-1] or WORKFLOW.resolve().parents[2].name
    seed_cases = {_me: seed_cases[_me]} if _me in seed_cases else {}
    if not seed_cases:
        print(f"skip B2 seed lists: {_me} has no Tenant-named paths in this suite")
for repo, paths in seed_cases.items():
    f = SEEDS / repo if SEEDS.is_dir() else LOCAL_SEED
    lines = [l.split("#", 1)[0].strip() for l in f.read_text().splitlines()] if f.exists() else []
    rx = "|".join(l for l in lines if l)
    got = sensitive_of(paths, SENSITIVE_REPO_PATHS=rx) if rx else None
    check(f"B2 the {repo} seed list classes its Tenant-named paths", got == paths, str(got))
    # Under the seed alone (no stems), each named path still matches.
    check(f"B2 every {repo} named path matches its seed list itself",
          rx != "" and all(re.search(rx, p, re.I) for p in paths), rx)


def repo_paths(status, body=None):
    import base64
    routes = {"GET /contents/.github/sensitive-paths?ref=main": [status, body if body is not None else {}]}
    return run('eval "$SENSITIVE_REPO_SH"; hdr=(); cr_repo_paths || exit 9; printf "%s" "$SENSITIVE_REPO_PATHS"',
               routes, {})


import base64
rc, log, _, calls = repo_paths(200, {"content": base64.b64encode(
    b"# go-luks2\n^internal/   # every internal package\n\n^cmd/luks2/\n").decode()})
check("B2 the list file is read from the default branch, comments and blanks dropped",
      rc == 0 and log == "^internal/|^cmd/luks2/" and any("ref=main" in c.get("p", "") for c in calls), log)
rc, log, _, _ = repo_paths(404)
check("B2 no list file is no extra path", rc == 0 and log == "", log)
rc, log, _, _ = repo_paths(500)
check("B2 a list file that cannot be read fails", rc == 9, log)

SHA, OLD = "a" * 40, "b" * 40
REV, TEN = "codex-bot", "automatethethings-agent[bot]"
# The second approver as the review API names it: an App's bot account (B1).
TENANT = {"login": TEN, "id": int(HEAD["TENANT_APPROVER_ID"] or 0), "type": "Bot"}
GPU_BODY = f"<!-- codex-review:verdict head={SHA} round=1 -->\n<!-- opencode-review:verdict head={SHA} -->\nok"


def pr(**k):
    d = {"base": {"ref": "main"}, "head": {"sha": SHA}, "changed_files": 1, "user": {"login": "dev-agent"},
         "labels": [{"name": "code-review"}, {"name": "task:ready"}]}
    d.update(k)
    return d


def review(login, state, sha=SHA, i=1, user=None, body=""):
    return {"id": i, "user": user or {"login": login, "id": 1000 + i, "type": "Bot"}, "state": state, "commit_id": sha,
            "submitted_at": f"2026-12-09T00:00:{i:02d}Z", "body": body}


def tenant(state="APPROVED", sha=SHA, i=2, **u):
    return review(TEN, state, sha, i, user=dict(TENANT, **u))


def guard(reviews, files=("cmd/main.go",), action="synchronize", label="", ci="success", comments=(),
          twins=(), **prk):
    routes = {"GET /pulls/9?": [200, pr(**prk)], "GET /pulls/9/files?": [200, [{"filename": f} for f in files]],
              "GET /pulls/9/reviews?": [200, list(reviews)], "GET /issues/9/comments?": [200, list(comments)],
              "GET /commits/": [200, {"check_runs": [{"name": "CI Gate", "app": {"slug": "github-actions"},
                                                      "status": "completed", "conclusion": ci}]}],
              "GET /actions/runs/500": [200, {"workflow_id": 7}],
              "GET /actions/workflows/7/runs?head_sha=": [200, {"workflow_runs": [
                  {"id": t, "display_title": f"Code Review: PR #9 into main at {SHA}", "status": "queued"}
                  for t, _ in twins]}],
              "POST /": [201, {}], "DELETE /": [204, {}]}
    for t, st in twins:
        routes[f"GET /actions/runs/{t}/jobs"] = [200, {"jobs": [
            {"name": "Code Review (codex)", "labels": ["codex"], "status": "queued" if st == "waiting" else "in_progress",
             "runner_name": "codex-1" if st == "running" else ""}]}]
    # get() appends nothing to /pulls/9, so route it exactly
    routes["GET /pulls/9"] = routes.pop("GET /pulls/9?")
    env = {"REVIEWER": REV, "REVIEW_APPROVERS": "other-bot", "EVENT_SHA": SHA, "PR_NUM": "9", "BASE_REF": "main",
           "EVENT_ACTION": action, "EVENT_LABEL": label, "DEFAULT_BRANCH": "main"}
    return run(GUARD, routes, env)


def posts(calls):
    """POSTs, less v5.20.0's status notes (<!-- review-status:... -->), which code-review-v5200-tests.py checks."""
    def note(c):
        try:
            return json.loads(c.get("d") or "{}").get("body", "").startswith("<!-- review-status:")
        except ValueError:
            return False
    return [c for c in calls if c["m"] == "POST" and not note(c) and "/statuses/" not in c["p"]]  # v5.21.0: nor the Code Review status


# v5.26.2: norunner ends green once Claude's round is dispatched, and says that this is no approval.
WAITS = "WAITING FOR A REVIEW, this is not an approval"
# B1 (norunner): the head approval, as the gates and the queue job decide it.
SENS = ("pkg/auth/x.go",)
rc, log, _, calls = guard([review(REV, "APPROVED")])
check("B1 norunner: a Codex approval of the head passes", rc == 0 and not posts(calls), log)
# v5.21.0: a push is a round event, so an event that is not one (an edit) shows the approval alone.
rc, log, _, calls = guard([review(REV, "APPROVED", OLD)], action="edited")
check("B1 norunner: a Codex approval of another head does not pass", rc == 3 and not posts(calls), log)
rc, log, _, calls = guard([review("other-bot", "APPROVED")])
check("B1 norunner: an allowlisted approver's approval of the head passes", rc == 0 and not posts(calls), log)
rc, log, _, _ = guard([review(REV, "APPROVED")], files=SENS)
check("B1 norunner: a sensitive path fails without the Tenant approval, naming the Tenant by id",
      rc == 3 and "sensitive path" in log and f"user id {HEAD['TENANT_APPROVER_ID']}" in log, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), tenant()], files=SENS)
check("B1 norunner: a sensitive path passes with the Tenant approval of the head", rc == 0, log)
rc, log, _, _ = guard([review("other-bot", "APPROVED"), tenant()], files=SENS)
check("B1 norunner: a Claude (allowlisted) approval with the Tenant's passes", rc == 0, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), tenant(sha=OLD)], files=SENS)
check("B1 norunner: a Tenant approval of another head does not count", rc == 3, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), tenant(i=2), tenant("CHANGES_REQUESTED", i=3)], files=SENS)
check("B1 norunner: a Tenant approval its later change request replaced does not count", rc == 3, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), tenant(id=99)], files=SENS)
check("B1 norunner: the Tenant's login with another user id does not count", rc == 3, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), tenant(type="User")], files=SENS)
check("B1 norunner: the Tenant's id on a User account does not count", rc == 3, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), review("automatethethings-agent", "APPROVED", i=2)], files=SENS)
check("B1 norunner: a look-alike login does not count", rc == 3, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), review("other-bot", "APPROVED", i=2)], files=SENS)
check("B1 norunner: no other approver stands in for the Tenant", rc == 3, log)
rc, log, _, calls = guard([tenant()], files=SENS)
check("B1 norunner: the second approver's approval alone is no approval: it waits",
      rc == 0 and WAITS in log and bool(posts(calls)), log)
rc, log, _, _ = guard([review(REV, "APPROVED")], files=(".github/workflows/ci.yml",))
check("B1 norunner: a workflow file is sensitive", rc == 3 and "sensitive path" in log, log)
rc, log, _, _ = guard([review(REV, "APPROVED")], files=("a.go", "b.go"))
check("B1 norunner: a file list not read in full is sensitive",
      rc == 3 and "not read in full" in log and f"user id {HEAD['TENANT_APPROVER_ID']}" in log, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), tenant()], files=("a.go", "b.go"))
check("B1 norunner: a file list not read in full passes with the Tenant approval", rc == 0, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), review("other-bot", "CHANGES_REQUESTED", OLD, 2)])
check("N a standing allowlisted change request fails", rc == 3 and "requested changes" in log, log)
rc, log, _, _ = guard([review(REV, "APPROVED"), review("other-bot", "CHANGES_REQUESTED", OLD, 2) | {"dismissed": True}])
check("N a dismissed change request does not stand", rc == 0, log)
# B4 (norunner): a GPU-marked reviewer approval approves nothing.
rc, log, _, calls = guard([review(REV, "APPROVED", body=GPU_BODY)])
check("B4 norunner: a GPU-marked Codex approval does not pass: it waits",
      rc == 0 and WAITS in log and bool(posts(calls)), log)
rc, log, _, calls = guard([review(REV, "APPROVED", body=GPU_BODY), tenant()], files=SENS)
check("B4 norunner: a GPU-marked Codex approval does not pass beside the second approver's either: it waits",
      rc == 0 and WAITS in log and bool(posts(calls)), log)
rc, log, _, calls = guard([review(REV, "APPROVED", i=1), review(REV, "APPROVED", body=GPU_BODY, i=3)])
check("B4 norunner: a later GPU-marked approval stands as Codex's verdict, approving nothing: it waits",
      rc == 0 and WAITS in log and bool(posts(calls)), log)

# B1/B4 (the gates and the queue job): each job's approval_of, run as written.
COPIES = {}
for name in ("review", "gate", "queue"):
    m = re.search(r"^          approval_of\(\) \{.*?\n          \}\n", job(name), re.S | re.M)
    COPIES[name] = m.group(0) if m else ""
check("B1 the review, gate and queue jobs each define approval_of", all(COPIES.values()),
      ", ".join(k for k, v in COPIES.items() if not v))
check("B1 the three approval_of copies are identical", len(set(COPIES.values())) == 1)
check("B1 approval_of decides through cr_head_approval alone",
      all("cr_head_approval($u; $l; $s; $a)" in v and "APPROVED" not in v for v in COPIES.values()))
calls_of = len(re.findall(r"\| cr_head_approval\(\$u; \$l; \$s; \$a\)'", WF))
check("B1 cr_head_approval has four call sites: three approval_of and norunner",
      calls_of == 4 and NORUNNER.count("cr_head_approval($u; $l; $s; $a)") == 1, str(calls_of))
check("B1 the jq library defines the decision once",
      WF.count("def cr_head_approval(") == 1 and WF.count("def cr_sensitive:") == 1)


def approval(copy, reviews, paths=("cmd/main.go",), author="dev-agent"):
    script = 'fail() { echo "FAIL: $*"; exit 9; }\n' + "".join(l[10:] if l.strip() else "\n" for l in
                                                               copy.splitlines(True)) + \
             'approval_of "$R" "$S" "$A" "$P"\n'
    e = {**os.environ, **HEAD, "REVIEWER": REV, "REVIEW_APPROVERS": "other-bot", "R": json.dumps(reviews),
         "S": SHA, "A": author, "P": "" if paths is None else json.dumps(list(paths))}
    r = subprocess.run(["bash", "-e", "-c", script], env=e, capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        return {"rc": r.returncode, "err": r.stdout + r.stderr}
    return json.loads(r.stdout)


TABLE = [  # (name, reviews, paths, state wanted)
    ("a Codex approval of the head, plain path", [review(REV, "APPROVED")], ("cmd/main.go",), "APPROVED"),
    ("a Codex approval of another head", [review(REV, "APPROVED", OLD)], ("cmd/main.go",), "NONE"),
    ("an allowlisted approval, plain path", [review("other-bot", "APPROVED")], ("cmd/main.go",), "APPROVED"),
    ("a Codex approval, sensitive path", [review(REV, "APPROVED")], SENS, "NONE"),
    ("Codex and the Tenant on the head, sensitive path", [review(REV, "APPROVED"), tenant()], SENS, "APPROVED"),
    ("Codex and the Tenant on another head, sensitive path", [review(REV, "APPROVED"), tenant(sha=OLD)], SENS, "NONE"),
    ("Codex and a Tenant login with another id", [review(REV, "APPROVED"), tenant(id=99)], SENS, "NONE"),
    ("Codex and the Tenant id on a User", [review(REV, "APPROVED"), tenant(type="User")], SENS, "NONE"),
    ("the Tenant alone, sensitive path", [tenant()], SENS, "NONE"),
    ("Codex, paths not read in full", [review(REV, "APPROVED")], None, "NONE"),
    ("Codex and the Tenant, paths not read in full", [review(REV, "APPROVED"), tenant()], None, "APPROVED"),
    ("a GPU-marked Codex approval (B4)", [review(REV, "APPROVED", body=GPU_BODY)], ("cmd/main.go",), "NONE"),
    ("a GPU-marked Codex approval beside the Tenant (B4)", [review(REV, "APPROVED", body=GPU_BODY), tenant()], SENS,
     "NONE"),
    ("a GPU-marked Codex approval after a Codex approval (B4)",
     [review(REV, "APPROVED", i=1), review(REV, "APPROVED", body=GPU_BODY, i=3)], ("cmd/main.go",), "NONE"),
    ("a standing allowlisted change request", [review(REV, "APPROVED"), review("other-bot", "CHANGES_REQUESTED", OLD, 2)],
     ("cmd/main.go",), "REQUEST_CHANGES"),
]
for name, copy in COPIES.items():
    if not copy:
        continue
    bad = []
    for case, reviews, paths, want in TABLE:
        got = approval(copy, reviews, paths)
        if got.get("state") != want:
            bad.append(f"{case}: want {want}, got {got}")
    check(f"B1 {name} approval_of agrees with the case table ({len(TABLE)} cases)", not bad, "; ".join(bad[:3]))
got = approval(COPIES["gate"], [review(REV, "APPROVED")], SENS) if COPIES["gate"] else {}
check("B1 approval_of names the sensitive path and the Tenant by id",
      got.get("sensitive") is True and "pkg/auth/x.go" in json.dumps(got.get("paths"))
      and str(got.get("tenant")) and HEAD["TENANT_APPROVER_ID"] in json.dumps(got), json.dumps(got))
got = approval(COPIES["gate"], [review(REV, "APPROVED")], author="") if COPIES["gate"] else {}
check("B1 approval_of fails on an unread author", got.get("rc") == 9 and "author" in got.get("err", ""), str(got))

rc, log, _, _ = guard([review(REV, "APPROVED")], base={"ref": "release"})
check("N a retargeted base fails", rc == 3 and "retargeted" in log, log)
rc, log, _, _ = guard([review(REV, "APPROVED")], labels=[{"name": "needs-owner"}])
check("N the needs-owner hold fails", rc == 3 and "needs-owner" in log, log)
rc, log, _, _ = guard([review(REV, "APPROVED")], head={"sha": OLD})
check("N a moved head fails", rc == 3 and "moved off" in log, log)

# v5.26.2: a round that went to Claude ends green and waiting (only the gate is required); a
# round that did not start ends red.
# v5.21.0: a push starts the round, and no label is needed for one; an edit is no round event.
rc, log, _, calls = guard([])
check("N no approval on a push starts the round (v5.21.0) and waits", rc == 0 and "WAITING FOR A REVIEW, this is not an approval" in log and "::error::" not in log and [c["p"] for c in posts(calls)] ==
      ["/issues/9/comments", "/actions/workflows/code-review-claude.yml/dispatches"], log)
rc, log, _, calls = guard([], action="ready_for_review", labels=[{"name": "task:ready"}])
check("N no approval without code-review starts the round (v5.21.0: no label needed)", rc == 0 and [c["p"] for c in posts(calls)] ==
      ["/issues/9/comments", "/actions/workflows/code-review-claude.yml/dispatches"], log)
rc, log, _, calls = guard([], action="edited")
check("N no approval on an edit fails and starts nothing", rc == 3 and not posts(calls), log)
rc, log, _, calls = guard([], action="ready_for_review", ci="failure")
check("N CI Gate not green fails [ci-gate] and starts nothing", rc == 3 and "[ci-gate]" in log and not posts(calls), log)
rc, log, _, calls = guard([], action="labeled", label="code-review")
p = posts(calls)
check("N a round event posts the marker and dispatches the Claude review, then waits",
      rc == 0 and [c["p"] for c in p] == ["/issues/9/comments", "/actions/workflows/code-review-claude.yml/dispatches"],
      log + str(p))
if len(p) == 2:
    body = json.loads(p[0]["d"])["body"]
    check("N the marker names the head, round 1, tier deep",
          # v5.20.1 (N5): and, after the tier, the run that carried the round.
          re.match(rf"<!-- codex-review:unavailable head={SHA} round=1 tier=deep( run=[0-9]+)? -->\n", body) is not None, body)
    check("N the dispatch names the PR and head on the default branch",
          json.loads(p[1]["d"]) == {"ref": "main", "inputs": {"pr": "9", "head": SHA}}, p[1]["d"])
marker = {"id": 1, "user": {"login": "github-actions[bot]"},
          "body": f"<!-- codex-review:unavailable head={SHA} round=1 tier=deep -->\n"}
rc, log, _, calls = guard([], action="ready_for_review", comments=[marker])
check("N a posted marker is not posted again", rc == 0 and [c["p"] for c in posts(calls)] ==
      ["/actions/workflows/code-review-claude.yml/dispatches"], log)
rc, log, _, calls = guard([], action="ready_for_review", twins=[(601, "running")])
check("N a twin on a codex runner decides: nothing starts", rc == 3 and not posts(calls), log)
rc, log, _, calls = guard([], action="ready_for_review", twins=[(602, "waiting")])
check("N a twin waiting for the runner is cancelled",
      rc == 0 and "/actions/runs/602/cancel" in [c["p"] for c in posts(calls)], log)

# B3: code-review-claude.yml's wait step, run as written against stubbed reads.
WAIT_JOB = job("wait", CLL)
m = re.search(r"^      - name: [^\n]*\n(?:^        .*\n)*?^        run: \|\n((?:^ {10}.*\n|^\n)+)", WAIT_JOB, re.M)
WAIT = "".join(l[10:] if l.strip() else "\n" for l in m.group(1).splitlines(True)) if m else ""
check("B3 the wait step is read", "CLAUDE_REVIEW_SOCKET" in WAIT and "pull_request_target" in WAIT)
# The test runs no recursive delete: the step's cleanup trap is dropped (its
# directory is inside the test's TemporaryDirectory).
WAIT_T = re.sub(r"^\s*trap 'rm -rf \"\$W\"' EXIT\n", "", WAIT, flags=re.M)
check("B3 the step's cleanup trap is the only line dropped", WAIT_T.count("\n") == WAIT.count("\n") - 1)
TITLE = f"Code Review: PR #9 into main at {SHA}"
MARK = {"id": 1, "user": {"login": "github-actions[bot]"},
        "body": f"<!-- codex-review:unavailable head={SHA} round=1 tier=deep -->\n"}


def backing(**k):
    d = {"id": 700, "event": "pull_request_target", "path": ".github/workflows/code-review.yml", "head_sha": SHA,
         "head_branch": "feat", "head_repository": {"full_name": "o/r"}, "display_title": TITLE,
         "status": "completed", "conclusion": "failure"}
    d.update(k)
    return d


GUARD_JOB = {"name": "Code Review (codex)", "labels": ["ubuntu-latest"], "status": "completed", "conclusion": "failure",
             "steps": [{"name": "Check the container, the request, the head and any standing verdict",
                       "conclusion": "failure"}]}


def wait(runs, jobs=None, comments=(MARK,), siblings=None, timeline=None, **prk):
    prk.setdefault("base", {"ref": "main", "sha": OLD})
    sib = [{"number": 9, "base": {"ref": prk["base"]["ref"]}}] if siblings is None else siblings
    p = pr(head={"sha": SHA, "ref": "feat", "repo": {"full_name": "o/r"}}, state="open", draft=False, **prk)
    routes = {"GET /pulls/9": [200, p], "GET /pulls/9/reviews?": [200, []],
              "GET /issues/9/comments?": [200, []], "GET /issues/9/comments?per_page=100&page=1": [200, list(comments)],
              "GET /actions/workflows/code-review.yml/runs?": [200, {"total_count": len(runs), "workflow_runs": list(runs)}],
              "GET /commits/": [200, {"check_runs": [{"name": "CI Gate", "app": {"slug": "github-actions"},
                                                      "status": "completed", "conclusion": "success"}]}],
              "GET /actions/runs/": [200, {"jobs": [GUARD_JOB] if jobs is None else jobs}],
              # code-review-claude.yml v1.3.6: B5 reads the OPEN PRs from the head branch only.
              "GET /pulls?state=open&head=o%3Afeat&per_page=100&page=1": [200, [s for s in sib if s.get("state", "open") == "open"]],
              "GET /pulls?state=open&head=o%3Afeat&per_page=100&page=2": [200, []]}
    tl = [[200, [{"event": "labeled"}, {"event": "review_requested"}]], [200, []]] if timeline is None else timeline
    for i, t in enumerate(tl, 1):
        routes[f"GET /issues/9/timeline?per_page=100&page={i}"] = t
    env = {"REVIEWER": REV, "PR_NUM": "9", "EVENT_SHA": SHA, "GITHUB_REPOSITORY": "o/r", "DEFAULT_BRANCH": "main",
           "CLAUDE_WAIT": "5400", "POLL": "0", "GH_READ": "t", "CLAUDE_REVIEW_SOCKET": "", "CLAUDE_REVIEW_IMAGE": ""}
    rc, log, out, calls = run(WAIT_T, routes, env)
    st = re.search(r"^state=(\S*)$", out, re.M)
    return (st.group(1) if st else None), log, calls


st, log, calls = wait([backing()])
check("B3 a marker beside its pull_request_target code-review.yml run on the default branch is taken",
      st == "unavailable" and "CLAUDE_REVIEW_SOCKET" in log, f"{st} {log[-400:]}")
st, log, _ = wait([backing(path=".github/workflows/code-review.yml@refs/heads/main")])
check("B3 the run path pinned to the default branch is taken", st == "unavailable", f"{st} {log[-300:]}")
for concl in ("failure", "success"):
    st, log, _ = wait([backing(conclusion=concl)], jobs=[dict(GUARD_JOB, name="Code Review (claude route)", conclusion=concl)])
    check(f"B3 the Claude route's job is taken when it ended {concl} (code-review-claude.yml v1.3.15)", st == "unavailable", f"{st} {log[-300:]}")
for case, kw in (("a pull_request run", {"runs": [backing(event="pull_request")]}),
                 ("a workflow_dispatch run", {"runs": [backing(event="workflow_dispatch")]}),
                 ("another workflow path", {"runs": [backing(path=".github/workflows/x.yml")]}),
                 ("the path pinned to another branch", {"runs": [backing(path=".github/workflows/code-review.yml@refs/heads/dev")]}),
                 ("another title", {"runs": [backing(display_title=f"Code Review: PR #8 into main at {SHA}")]}),
                 ("another head branch", {"runs": [backing(head_branch="other")]}),
                 ("a fork's run", {"runs": [backing(head_repository={"full_name": "x/r"})]}),
                 ("a codex-labelled job", {"runs": [backing()], "jobs": [dict(GUARD_JOB, labels=["codex"])]}),
                 ("a job that succeeded", {"runs": [backing()], "jobs": [dict(GUARD_JOB, conclusion="success")]}),
                 ("a Claude route job that was skipped", {"runs": [backing()], "jobs": [dict(GUARD_JOB, name="Code Review (claude route)", conclusion="skipped")]}),
                 ("no run", {"runs": []})):
    st, log, _ = wait(**kw)
    check(f"B3 a github-actions[bot] marker beside {case} stops on the marker",
          st == "stop" and "is github-actions[bot]'s" in log, f"{st} {log[-300:]}")
# B5 (code-review-claude.yml v1.2.1): a
# retargeted PR, a PR into another base, or a PR that is not the only one from
# its head branch is REFUSED (state=refused, the reason in why), which the
# finish job posts on the PR; a sibling's timeline is never needed.
for case, kw in (("a PR into another base", {"runs": [backing(display_title=f"Code Review: PR #9 into dev at {SHA}")],
                                             "base": {"ref": "dev", "sha": OLD}}),
                 ("a second PR from the head branch into another base",
                  {"runs": [backing()], "siblings": [{"number": 9, "base": {"ref": "main"}},
                                                     {"number": 10, "base": {"ref": "dev"}}]}),
                 ("a second PR from the head branch into the same base (B5)",
                  {"runs": [backing()], "siblings": [{"number": 9, "base": {"ref": "main"}},
                                                     {"number": 10, "base": {"ref": "main"}}]}),
                 ("only another PR read from the head branch (B5)",
                  {"runs": [backing()], "siblings": [{"number": 10, "base": {"ref": "main"}}]}),
                 ("no PR read from the head branch", {"runs": [backing()], "siblings": []}),
                 ("a base change on the PR's timeline",
                  {"runs": [backing()], "timeline": [[200, [{"event": "base_ref_changed"}]], [200, []]]}),
                 ("a base change on the timeline's second page",
                  {"runs": [backing()], "timeline": [[200, [{"event": "labeled"}] * 100],
                                                     [200, [{"event": "base_ref_changed"}]], [200, []]]})):
    st, log, _ = wait(**kw)
    check(f"B5 a github-actions[bot] marker beside {case} is refused, said for the PR",
          st == "refused" and "is github-actions[bot]'s" in log, f"{st} {log[-300:]}")
# v1.3.6: B5 counts the OPEN PRs from the head branch; a closed one never blocks the open PR.
for case, sib in (("a closed PR from the head branch into another base",
                   [{"number": 8, "base": {"ref": "dev"}, "state": "closed"}, {"number": 9, "base": {"ref": "main"}}]),
                  ("a closed PR from the head branch into the same base",
                   [{"number": 8, "base": {"ref": "main"}, "state": "closed"}, {"number": 9, "base": {"ref": "main"}}])):
    st, log, _ = wait([backing()], siblings=sib)
    check(f"B5 a github-actions[bot] marker beside {case} is taken (v1.3.6: open PRs only)",
          st == "unavailable", f"{st} {log[-300:]}")
for case, tl in (("an unread first timeline page", [[502, {"message": "Bad Gateway"}]]),
                 ("an unread second timeline page", [[200, [{"event": "labeled"}]], [404, {"message": "Not Found"}]])):
    st, log, _ = wait([backing()], timeline=tl)
    check(f"B3 {case} fails closed", st is None and "cannot read the timeline of PR 9" in log, f"{st} {log[-300:]}")
own = {"id": 1, "user": {"login": REV}, "body": MARK["body"]}
st, log, calls = wait([], comments=(own,))
check("B3 the reviewer's own marker needs no backing run", st == "unavailable", f"{st} {log[-300:]}")

# v5.20.0: the route output (claude when the route chooses Claude or the probe reads absent).
absent = "needs.runner.outputs.route != 'claude'"
check("W the review job needs the probe", re.search(r"^    needs: \[scope, runner\]$", REVIEW, re.M) is not None)
check("W the review job yields its name and runs only when the probe does not read absent",
      REVIEW.count(absent) == 2, str(REVIEW.count(absent)))
# v5.20.0 (B2): on the Claude route the hosted gate carries the required name; norunner never does.
check("W norunner never carries the required name; the gate does on the Claude route",
      "Code Review (codex)'" not in NORUNNER and "\n    name: Code Review (claude route)\n" in NORUNNER
      and re.search(r"\|\| needs\.runner\.outputs\.route == 'claude'(\n      \|\| !\(github\.event\.action == 'ready_for_review'[^}]*?)?\)\n"
                    r"      && 'Code Review \(codex\)' \|\| 'Code Review \(not requested\)' }}", job("gate")) is not None)
for name, text in (("runner", RUNNER), ("norunner", NORUNNER)):
    check(f"W {name} skips merge_group and fork heads",
          "github.event_name != 'merge_group'" in text
          and "github.event.pull_request.head.repo.full_name == github.repository" in text)
    check(f"W {name} reads no secret", "secrets." not in text)
# v5.20.0: and the route reads the PR and writes its one notice comment (v5.20.2: a PR comment needs pull-requests: write).
check("W the probe reads actions; the route reads the pull request and writes its notice comment",
      re.search(r"permissions:\n      actions: read\n      pull-requests: write[^\n]*\n    outputs:", RUNNER) is not None)
check("W norunner writes no contents, and comments with pull-requests: write, not issues: write (v5.20.2)",
      "contents: write" not in NORUNNER and "\n      pull-requests: write" in NORUNNER and "issues: write" not in NORUNNER)
check("W the twin check needs the codex label", 'and ((.labels // []) | index("codex")) != null' in job("review"))
check("W the workflow is v5.19.0 or later", re.match(r"# code-review-template: v5\.(19|[2-9]\d)\.\d+ ", WF) is not None, WF[:40])

check("C code-review-claude.yml is v1.2.1 or later", re.match(r"# code-review-claude-template: v1\.(2\.[1-9]|[3-9]\.\d+) ", CLL) is not None, CLL[:40])
FIN = job("finish", CLL)
check("B5 the finish job posts a refused wait as the error comment",
      'success:refused) report "${WAIT_WHY:-' in FIN and 'gh_api POST "/issues/$PR_NUM/comments"' in FIN
      and "needs.wait.outputs.state != 'stop'" not in FIN and re.search(r"permissions:\n      actions: write\n(?:      statuses: read[^\n]*\n)?      pull-requests: write[^\n]*\n    timeout", FIN) is not None)
check("B5 the wait job stays read-only", "write" not in re.search(r"permissions:\n((?:      .*\n)+)", WAIT_JOB).group(1))
check("C the marker reader takes github-actions[bot]", 'github-actions[bot]' in CLL)
check("C a github-actions[bot] marker needs a hosted Code Review (codex) job on the head",
      re.search(r'Code Review \(codex\)".*?index\("codex"\)\) == null', CLL, re.S) is not None)

# B1 (the config-only class, v5.14.7): every .github path is sensitive, so a
# config-only change passes without a Codex round only on the second approver's
# approval of its head (cr_tenant_ok); an allow-listed approver alone no longer
# stands in for the second approver. Each job's config-only reader, run as written.
CO = {}
for name in ("review", "gate", "queue"):
    m = re.search(r"^ +co_get\(\) \{.*?\n +# End of the config-only reader\.\n", job(name), re.S | re.M)
    CO[name] = m.group(0) if m else ""
check("B1 the review, gate and queue jobs each carry the config-only reader", all(CO.values()),
      ", ".join(k for k, v in CO.items() if not v))
check("B1 the three config-only readers are identical", len(set(CO.values())) == 1)
check("B1 the config-only reader asks cr_tenant_ok on a sensitive change",
      all("cr_sensitive == []" in v and "cr_tenant_ok($h)" in v for v in CO.values()))
check("B1 the jq library defines cr_tenant_ok once and cr_head_approval uses it",
      WF.count("def cr_tenant_ok(") == 1 and "($all | cr_tenant_ok($s)) as $tok" in WF)
CFG = {k: v.replace("''", "'") for k, v in re.findall(r"^  (CONFIG_[A-Z_]+): '((?:[^']|'')*)'$", WF, re.M)}
check("B1 the config-only env is read", all(k in CFG for k in ("CONFIG_LABEL", "CONFIG_APPROVERS", "CONFIG_ONLY_PR",
                                                              "CONFIG_ONLY_APPROVER", "CONFIG_ONLY_PATHS")), str(sorted(CFG)))


def config_only(copy, files, reviews):
    live = {"state": "open", "number": 7, "head": {"sha": SHA, "repo": {"full_name": "o/r"}},
            "base": {"ref": "main", "sha": "b" * 40, "repo": {"full_name": "o/r"}}, "user": {"login": "dev-agent"},
            "labels": [{"name": CFG.get("CONFIG_LABEL", "ci")}]}
    events = [{"event": "labeled", "label": {"name": CFG.get("CONFIG_LABEL", "ci")}, "actor": {"login": "jeremyhahn"}}]
    routes = {"GET /pulls/7/files": [200, files], "GET /issues/7/timeline": [200, events],
              "GET /pulls/7/reviews": [200, reviews], "GET /pulls/7": [200, live]}
    script = "".join(l[10:] if l.strip() else "\n" for l in copy.splitlines(True)) + \
        'config_only 7 "$S" "$LIVE"\n'
    return run(script, routes, {**CFG, "FORGE": "github", "REVIEWER": REV, "S": SHA, "LIVE": json.dumps(live)})


GH = [{"filename": ".github/labels.yml", "status": "modified", "patch": "@@ -1 +1 @@\n-a: 1\n+a: 2"}]
CL = [{"filename": ".changelog/v1.md", "status": "added", "patch": "@@ -0,0 +1 @@\n+fixed"}]
OWNER = review("jeremyhahn", "APPROVED", user={"login": "jeremyhahn", "id": 7, "type": "User"})
CO_TABLE = [  # (name, files, reviews, passes)
    ("a .github change the owner approved, no Tenant", GH, [OWNER], False),
    ("a .github change the Software App approved, no Tenant", GH, [review("dept-software-agent[bot]", "APPROVED")], False),
    ("a .github change with the Tenant's approval of the head", GH, [OWNER, tenant(i=3)], True),
    ("a .github change with the Tenant's approval of another head", GH, [OWNER, tenant(sha=OLD, i=3)], False),
    ("a .github change whose Tenant approval a later change request replaced", GH,
     [OWNER, tenant(i=3), tenant("CHANGES_REQUESTED", i=4)], False),
    ("a .github change with the Tenant's id on a User", GH, [OWNER, tenant(type="User", i=3)], False),
    ("a .github change with the Tenant's login under another id", GH, [OWNER, tenant(id=99, i=3)], False),
    ("a changelog-only change the owner approved (not sensitive)", CL, [OWNER], True),
]
for name, copy in CO.items():
    if not copy:
        continue
    bad = []
    for case, files, reviews, want in CO_TABLE:
        rc, log, _, _ = config_only(copy, files, reviews)
        if (rc == 0 and log.strip() != "") != want:
            bad.append(f"{case}: rc {rc} {log.strip()[:120]}")
    check(f"B1 {name}: the config-only class needs the Tenant on a sensitive head ({len(CO_TABLE)} cases)",
          not bad, "; ".join(bad))

print(f"{failed} failed")
sys.exit(1 if failed else 0)
