"""automerge-local-tests.py -- runs the go-quicraft LOCAL parts of automerge.yml's
"Merge, hold, or wait" step as the workflow runs them, against a fake forge.

The step's script is read out of the workflow file, not copied. curl is a fake
that answers from a route table and logs every call; git is a fake that logs
and fails, so any git use shows in the log. /tmp/ is moved to a scratch
directory.

  A. A ready PR (CI green, no review label) carrying a HOLD_LABELS label is
     refused: "held (label ...)", and no POST /pulls/N/merge. The same PR
     without the label merges (the control).
  B. TRAINS is 'off' in the workflow, with a LOCAL comment. On a sweep with
     TRAINS off a PR on main's tip merges and a PR behind main is reported
     "behind main: merge main into the branch"; no git runs, no PR is opened
     and no branch is created.
  C. land() re-reads every train PR's live hold just before the merge: a held
     PR abandons the train and the train PR is not merged.

Run: python3 -I test/buildgates/testdata/automerge-local-tests.py
"""
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[3]
WF = (ROOT / ".github/workflows/automerge.yml").read_text()
API = "http://forge.invalid/api/v1/repos/o/r"
ME = "agent-test"

FAILS = []


def check(name, cond, detail=""):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond:
        FAILS.append(name)
        if detail:
            print(detail)


def step_script():
    lines = WF.splitlines()
    i = next(n for n, l in enumerate(lines) if l.strip() == "- name: Merge, hold, or wait")
    i = next(n for n in range(i, len(lines)) if lines[n].strip() == "run: |")
    out = []
    for l in lines[i + 1:]:
        if l.strip() and not l.startswith(" " * 10):
            break
        out.append(l[10:])
    return "\n".join(out).rstrip() + "\n"


def env_value(key):
    m = re.search(r"^ +%s: '([^']*)'$" % key, WF, re.M)
    return m.group(1) if m else None


FAKE_CURL = r'''import json, sys, urllib.parse
a = sys.argv[1:]
out = method = body = url = None
i = 0
while i < len(a):
    if a[i] in ("-o", "-w", "-X", "-H", "-d"):
        if a[i] == "-o": out = a[i + 1]
        if a[i] == "-X": method = a[i + 1]
        if a[i] == "-d": body = a[i + 1]
        i += 2
    elif a[i].startswith("-"):
        i += 1
    else:
        url = a[i]; i += 1
routes = json.load(open(ROUTES))
path = url[len(API):]
with open(LOG, "a") as f:
    f.write("%s %s\n" % (method, path))
bare, _, q = path.partition("?")
later = method == "GET" and urllib.parse.parse_qs(q).get("page", ["1"])[0] != "1"
key = method + " " + path
if key not in routes and not later:
    key = method + " " + bare
if key in routes and isinstance(routes[key], dict):
    # {"seq": [[code, resp], ...]}: the n-th call of this exact request gets
    # the n-th answer, the last one from then on.
    seq = routes[key]["seq"]
    n = sum(1 for l in open(LOG).read().splitlines() if l == "%s %s" % (method, path))
    code, resp = seq[min(n, len(seq)) - 1]
elif key in routes:
    code, resp = routes[key]
elif later:
    code, resp = 200, []
else:
    code, resp = 599, {"message": "no route"}
open(out, "w").write(json.dumps(resp))
sys.stdout.write(str(code))
'''


def run(routes, script, env_extra=None):
    with tempfile.TemporaryDirectory() as d:
        d = pathlib.Path(d)
        bindir = d / "bin"
        bindir.mkdir()
        tmp = d / "tmp"
        tmp.mkdir()
        (d / "routes.json").write_text(json.dumps(routes))
        log = d / "calls.log"
        log.write_text("")
        curl = bindir / "curl"
        curl.write_text("#!%s -I\nROUTES=%r\nLOG=%r\nAPI=%r\n%s" % (
            sys.executable, str(d / "routes.json"), str(log), API, FAKE_CURL))
        git = bindir / "git"
        git.write_text("#!/bin/sh\necho \"GIT $*\" >> %s\nexit 1\n" % log)
        for f in (curl, git):
            f.chmod(0o755)
        body = script.replace("/tmp/", str(tmp) + "/")
        env = {
            "PATH": "%s:%s" % (bindir, os.environ.get("PATH", "/usr/bin:/bin")),
            "BOT": "t", "REPO_API": API, "GIT_URL": "http://forge.invalid/o/r.git",
            "RUN_ID": "1", "REPOSITORY": "o/r", "AGENT_LOGIN": ME,
            "AGENT_DOMAIN": "example.invalid", "APPROVERS": '["rev"]',
            "TRAIN_BASE": "main", "TRAINS": env_value("TRAINS"),
            "HOLD_LABELS": env_value("HOLD_LABELS"),
            "TRAIN_TIMEOUT_MIN": "120", "RETRY_SLEEP": "0",
        }
        env.update(env_extra or {})
        p = subprocess.run(["bash", "-c", body], env=env, capture_output=True, text=True, timeout=60)
        return p.returncode, p.stdout + p.stderr, log.read_text().splitlines()


def pr(n, mbase, draft=False, ref=None, sha=None, user="dev"):
    return {"number": n, "state": "open", "draft": draft, "title": "PR %d" % n,
            "head": {"ref": ref or "feat-%d" % n, "sha": sha or "h%d" % n,
                     "repo": {"full_name": "o/r"}},
            "base": {"ref": "main", "repo": {"full_name": "o/r"}},
            "merge_base": mbase, "user": {"login": user}, "body": ""}


def ready_routes(n, mbase, labels):
    return {
        "GET /pulls/%d" % n: [200, pr(n, mbase)],
        "DELETE /pulls/%d/merge" % n: [404, {}],
        "GET /commits/h%d/status" % n: [200, {"total_count": 1, "statuses": [
            {"context": "CI Gate", "status": "success"}]}],
        "GET /issues/%d/labels" % n: [200, [{"name": l} for l in labels]],
        "GET /issues/%d/comments" % n: [200, []],
        "POST /pulls/%d/merge" % n: [200, {}],
    }


BASE = {
    "GET /branch_protections/main": [200, {"enable_status_check": True,
                                           "status_check_contexts": ["CI Gate"]}],
    "GET /branches/main": [200, {"name": "main", "commit": {"id": "m1"}}],
    "GET /branches": [200, [{"name": "main", "commit": {"id": "m1", "message": "x"}}]],
}

SCRIPT = step_script()
hold = env_value("HOLD_LABELS")
check("HOLD_LABELS is one list in automerge.yml's env", bool(hold) and "needs-owner" in hold.split(),
      "HOLD_LABELS=%r" % hold)
label = hold.split()[0] if hold else "needs-owner"

# A. a held ready PR is refused; without the label it merges.
for held in (True, False):
    routes = dict(BASE)
    routes.update(ready_routes(5, "m1", [label] if held else []))
    rc, out, calls = run(routes, SCRIPT, {"EVENT": "pull_request_target", "PR_FROM_EVENT": "5"})
    merged = "POST /pulls/5/merge" in calls
    if held:
        check("A1 a ready PR labelled %s is refused and not merged" % label,
              rc == 0 and "PR 5 is held (label %s)" % label in out and not merged,
              "rc=%d\n%s\n%s" % (rc, out, "\n".join(calls)))
    else:
        check("A2 the same PR without the label merges (control)",
              rc == 0 and merged and "merged PR 5" in out,
              "rc=%d\n%s\n%s" % (rc, out, "\n".join(calls)))

# B. TRAINS off: merge a PR on main's tip, report one behind; no train.
m = re.search(r"((?:^ +#.*\n)+)^ +TRAINS: 'off'$", WF, re.M)
check("B1 TRAINS: 'off' in automerge.yml, under a LOCAL comment",
      bool(m) and "# LOCAL (go-quicraft):" in m.group(1))
routes = dict(BASE)
routes.update(ready_routes(5, "m0", []))
routes.update(ready_routes(6, "m1", []))
routes["GET /pulls?state=open&limit=50&page=1"] = [200, [pr(5, "m0"), pr(6, "m1")]]
routes["GET /branches"] = [200, [{"name": "main", "commit": {"id": "m1", "message": "x"}},
                                 {"name": "merge-train/1-old", "commit": {"id": "t0", "message": "x"}}]]
rc, out, calls = run(routes, SCRIPT, {"EVENT": "schedule", "PR_FROM_EVENT": ""})
detail = "rc=%d\n%s\n%s" % (rc, out, "\n".join(calls))
check("B2 a PR behind main is reported 'behind main: merge main into the branch'",
      rc == 0 and "PR 5 is ready but behind main: merge main into the branch" in out
      and "POST /pulls/5/merge" not in calls, detail)
check("B3 a PR on main's tip merges", "POST /pulls/6/merge" in calls, detail)
check("B4 no git runs, no PR is opened, no branch is made or deleted",
      not any(c.startswith("GIT ") or c.split("?")[0] in ("POST /pulls", "POST /branches")
              or c.startswith("DELETE /branches") for c in calls), detail)
check("B5 the sweep never mentions a merge train", "train" not in out.replace("merge-train/", ""), detail)

# C. land() abandons a train whose PR is held now.
train9 = pr(9, "m1", ref="merge-train/1-a", sha="t1", user=ME)
driver = SCRIPT[:SCRIPT.index('case "$EVENT" in')] + """
base_tip=m1
printf '5 h5\\n' > /tmp/train_prs
: > /tmp/cands
echo %s > /tmp/open.json
train_tree_ok() { return 0; }
land merge-train/1-a t1 9
echo "LAND-RC $?"
""" % json.dumps(json.dumps([train9]))
routes = dict(BASE)
routes.update({
    "GET /pulls/9": [200, train9],
    "GET /pulls/5": [200, pr(5, "m1")],
    "GET /issues/5/labels": [200, [{"name": label}]],
    "POST /issues/9/comments": [201, {"user": {"login": ME}}],
    "PATCH /pulls/9": [200, {}],
    "DELETE /branches/merge-train/1-a": [204, {}],
    "POST /pulls/9/merge": [200, {}],
})
rc, out, calls = run(routes, driver, {"EVENT": "schedule", "PR_FROM_EVENT": ""})
check("C1 land() abandons the train when one of its PRs is held",
      rc == 0 and "LAND-RC 0" in out
      and "abandoning merge-train/1-a: PR 5 is held (label %s)" % label in out
      and "POST /pulls/9/merge" not in calls and "PATCH /pulls/9" in calls,
      "rc=%d\n%s\n%s" % (rc, out, "\n".join(calls)))

# D. the pre-squash re-check re-applies the review requirement: a
# code-review label added, or the approval dismissed, after the sweep
# collected the PR stops the squash; nothing changed merges as before.
def approval(dismissed=False):
    return {"id": 1, "user": {"login": "rev"}, "state": "APPROVED", "commit_id": "h5",
            "stale": False, "dismissed": dismissed}


CR = [{"name": "code-review"}]
REVIEWS = "GET /pulls/5/reviews?limit=50&page=1"
cases = [
    # name, labels route, reviews route, merges, expected line
    ("D1 code-review added after collection, no approval: not squashed",
     {"seq": [[200, []], [200, []], [200, CR]]}, [200, []], False,
     "PR 5 is not ready (code-review: no current approval on h5); not merging"),
    ("D2 approval dismissed after collection: not squashed",
     [200, CR], {"seq": [[200, [approval()]], [200, [approval(dismissed=True)]]]}, False,
     "PR 5 is not ready (code-review: no current approval on h5); not merging"),
    ("D3 label and approval unchanged: squashed as before",
     [200, CR], [200, [approval()]], True, "merged PR 5"),
    ("D4 the reviews cannot be read at the re-check: not squashed (fail closed)",
     [200, CR], {"seq": [[200, [approval()]], [500, {}]]}, False,
     "PR 5 is not ready (its reviews could not be read); not merging"),
]
for name, labels, reviews, merges, line in cases:
    routes = dict(BASE)
    routes.update(ready_routes(5, "m1", []))
    routes["GET /issues/5/labels"] = labels
    routes[REVIEWS] = reviews
    routes["GET /pulls?state=open&limit=50&page=1"] = [200, [pr(5, "m1")]]
    rc, out, calls = run(routes, SCRIPT, {"EVENT": "schedule", "PR_FROM_EVENT": ""})
    merged = "POST /pulls/5/merge" in calls
    check(name, rc == 0 and merged == merges and line in out,
          "rc=%d\n%s\n%s" % (rc, out, "\n".join(calls)))

if FAILS:
    print("FAILED: " + ", ".join(FAILS))
    sys.exit(1)
print("ALL PASS")
