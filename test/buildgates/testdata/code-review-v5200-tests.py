"""Tests for code-review v5.20.0 and code-review-claude.yml v1.3.0 (owner order
12-09: labels and variables choose the review, with no workflow change).

Behavioural: REVIEW_ROUTE_JQ is read from the workflow env and run with jq;
the runner job's route step, the codex guard's label filter, the norunner step
and code-review-claude.yml's wait step are extracted and run in bash against
code-review-v5190-tests.py's stubbed curl (read from that file, not copied).

  R  the route: each label selecting each reviewer; REVIEW_DEFAULT with no
     label; a value REVIEW_ROUTES does not allow, an unknown value, two
     reviewers, two models, a malformed variable: the default, and a note;
     a labeller outside CONFIG_APPROVERS (or the PR's own factory App on a
     head in this repository) is ignored, and only the latest `labeled`
     event counts; an unread timeline trusts no label
  S  the route step: outputs, the notice comment posted, edited, or not
     posted at all; an unread PR is the defaults and exit 0
  G  the codex guard keeps only the routing labels the route kept
  N  norunner on the route to Claude: the codex-review:selected marker and
     its review-route line (high effort on a sensitive path), the dispatch;
     a standing approval or change request of the head starts nothing (one
     counted review per head); codex with no runner keeps the
     Codex-unavailable marker (the fallback chain, said on the PR)
  C  code-review-claude.yml's wait step takes the selected marker and its
     route; #229: a dismissed verdict on the head, or a later Codex round,
     stops it; the executor request carries effort and account only when set
  W  wiring: the jobs' conditions, GPU advisory only, versions, changelog,
     README and conventions

Run: python3 -I software/templates/github-actions/testdata/code-review-v5200-tests.py [code-review.yml]
"""
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
WF = WORKFLOW.read_text()
CLL = (WORKFLOW.parent / "code-review-claude.yml").read_text()
_CL = WORKFLOW.parent / "CHANGELOG-code-review.md"
CHANGELOG = _CL.read_text() if _CL.is_file() else ""
HANDBOOK = HERE.parent.parts[-3:] == ("software", "templates", "github-actions") and len(sys.argv) == 1
failed = 0


def check(name, ok, detail=""):
    global failed
    print(f"{'ok  ' if ok else 'FAIL'} {name}{': ' + detail if detail and not ok else ''}")
    if not ok:
        failed += 1


def job(name, src=None):
    m = re.search(rf"^  {name}:\n(.*?)(?=^  [A-Za-z_-]+:\n|\Z)", WF if src is None else src, re.S | re.M)
    return m.group(0) if m else ""


def run_block(text):
    m = re.search(r"^        run: \|\n((?:^ {10}.*\n|^\n)+)", text, re.M)
    return "".join(line[10:] if line.strip() else "\n" for line in m.group(1).splitlines(True)) if m else ""


def step_run(jobtext, step_id):
    m = re.search(rf"^        id: {step_id}\n", jobtext, re.M)
    return run_block(jobtext[m.start():]) if m else ""


def env_block(name):
    m = re.search(rf"^  {name}: \|\n((?:^    .*\n|^\n)+)", WF, re.M)
    return "".join(line[4:] for line in m.group(1).splitlines(True)) if m else ""


def env_str(name):
    m = re.search(rf"^  {name}: '([^']*)'$", WF, re.M)
    return m.group(1) if m else ""


ROUTE_JQ = env_block("REVIEW_ROUTE_JQ")
ENV = {"REVIEW_ROUTE_JQ": ROUTE_JQ, "CONFIG_APPROVERS": env_str("CONFIG_APPROVERS"),
       "TRUSTED_AUTHORS": env_str("TRUSTED_AUTHORS"), "HEAD_APPROVAL_JQ": env_block("HEAD_APPROVAL_JQ"),
       "SENSITIVE_REPO_SH": env_block("SENSITIVE_REPO_SH"), "CR_DEFAULT_BRANCH": "main",
       "CR_NOTICE_SH": env_block("CR_NOTICE_SH"), "CLAUDE_FLOOR_JQ": env_block("CLAUDE_FLOOR_JQ"),
       "DEEP_REVIEW_PATHS": env_block("DEEP_REVIEW_PATHS"), "REVIEW_TIER": env_str("REVIEW_TIER").replace("''", "'"),
       **{k: env_str(k) for k in ("TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS",
                                  "REVIEW_LABELERS", "REVIEW_LARGE_FILES")}}
check("W the route, the head approval and the labeller lists are read from the workflow env",
      all(ENV.values()), ", ".join(k for k, v in ENV.items() if not v))
RUNNER, NORUNNER, REVIEW, OPENCODE = job("runner"), job("norunner"), job("review"), job("review-opencode")
ROUTE, GUARD = step_run(RUNNER, "route"), run_block(NORUNNER)
check("W the route step and the norunner step are read", bool(ROUTE) and bool(GUARD))

# The stubbed curl of the v5.19.0 suite.
_m = re.search(r"^CURL = r'''(.*?)'''$", (HERE / "code-review-v5190-tests.py").read_text(), re.S | re.M)
CURL = _m.group(1) if _m else ""
check("W the stubbed curl is read from code-review-v5190-tests.py", "routes" in CURL)


def run(script, routes, env):
    with tempfile.TemporaryDirectory() as d:
        b = os.path.join(d, "bin")
        os.mkdir(b)
        with open(os.path.join(b, "curl"), "w") as f:
            f.write(CURL)
        os.chmod(os.path.join(b, "curl"), 0o755)
        rp, calls, out = os.path.join(d, "routes.json"), os.path.join(d, "calls"), os.path.join(d, "out")
        json.dump(routes, open(rp, "w"))
        for p in (calls, out, os.path.join(d, "sum")):
            open(p, "w").close()
        e = {"PATH": b + os.pathsep + os.environ["PATH"], "ROUTES": rp, "CALLS": calls, "GITHUB_OUTPUT": out,
             "GITHUB_STEP_SUMMARY": os.path.join(d, "sum"), "REPO_API": "https://api.test/repos/o/r",
             "GITHUB_RUN_ID": "500", "HOME": d, "TMPDIR": d, **ENV,
             "GH_API_TOKEN": "t"}
        e.update(env)
        r = subprocess.run(["bash", "-e", "-c", script], env=e, capture_output=True, text=True, cwd=d, timeout=120)
        return r.returncode, r.stdout + r.stderr, open(out).read(), [json.loads(x) for x in open(calls)]


# ---- R: the route ---------------------------------------------------------------
OWNER, TENANT_APP, AUTHOR, MALLORY = "jeremyhahn", "automatethethings-agent[bot]", "go-x-agent[bot]", "mallory"
ROUTES = {"reviewers": ["codex", "claude", "gpu"],
          "codex": {"models": ["gpt-6.2-sol", "gpt-6.2-astra"], "efforts": ["medium", "high"]},
          "claude": {"model": "claude-opus-5-5", "models": ["claude-opus-5-5", "claude-sonnet-5-5"],
                     "efforts": ["high"], "accounts": ["token-2", "token-5"]}}


IDS = {OWNER: (287071, "User"), TENANT_APP: (353751782, "Bot"), "dept-software-agent[bot]": (353752029, "Bot"),
       AUTHOR: (4242, "Bot"), "other-agent[bot]": (4343, "Bot"), MALLORY: (6666, "User")}


def ev(label, who, uid=None, typ=None):
    i, ty = IDS.get(who, (1, "User"))
    return {"event": "labeled", "label": {"name": label}, "actor": {"login": who, "id": uid or i, "type": typ or ty}}


def route(labels=(), events=None, by=TENANT_APP, routes=ROUTES, default="", author=AUTHOR, same=True, repo=None, fallback=False,
          author_id=None):
    if events is None:
        events = [ev(l, by) for l in labels]
    inp = {"labels": ["code-review", "task:ready", *labels], "events": events, "author": author, "same": same,
           "author_id": IDS.get(author, (1, ""))[0] if author_id is None else author_id, "fallback": fallback,
           "default": default, "routes": routes if isinstance(routes, str) else json.dumps(routes),
           "routes_repo": "" if repo is None else json.dumps(repo)}
    r = subprocess.run(["jq", "-c", ROUTE_JQ], input=json.dumps(inp), capture_output=True, text=True,
                       env={**os.environ, **ENV})
    if r.returncode != 0:
        return {"error": r.stderr}
    return json.loads(r.stdout)


r = route()
check("R no label, no variable: codex, Claude's defaults, nothing kept, no note",
      r.get("reviewer") == "codex" and r.get("gpu") is False and r.get("keep") == [] and r.get("notes") == []
      and r.get("claude_model") == "claude-opus-5-5" and r.get("codex_model") == "", str(r))
r = route(routes="")
check("R unset REVIEW_ROUTES is v5.19.0's route: codex, no note", r.get("reviewer") == "codex" and r.get("notes") == [], str(r))
r = route(default="claude")
check("R REVIEW_DEFAULT=claude with no label: claude", r.get("reviewer") == "claude" and r.get("notes") == [], str(r))
r = route(["review:claude"])
check("R review:claude: claude", r.get("reviewer") == "claude" and r.get("notes") == [], str(r))
r = route(["review:codex"], default="claude")
check("R review:codex over REVIEW_DEFAULT=claude: codex", r.get("reviewer") == "codex" and r.get("notes") == [], str(r))
r = route(["review:gpu"])
check("R review:gpu: the default reviewer, and the advisory GPU review",
      r.get("reviewer") == "codex" and r.get("gpu") is True and r.get("notes") == [], str(r))
r = route(["review:claude", "review:gpu"])
check("R review:claude and review:gpu together: claude, and the GPU review", r.get("reviewer") == "claude" and r.get("gpu") is True, str(r))
r = route(["review:claude", "model:claude-sonnet-5-5", "effort:high", "account:token-5"])
check("R Claude's model, effort and account from allowed labels",
      (r.get("claude_model"), r.get("claude_effort"), r.get("account")) == ("claude-sonnet-5-5", "high", "token-5")
      and r.get("keep") == [] and r.get("notes") == [], str(r))
r = route(["model:gpt-6.2-astra", "effort:high", "agent:codex"])
check("R Codex's allowed model and effort labels are kept for the guard",
      r.get("reviewer") == "codex" and sorted(r.get("keep", [])) == ["agent:codex", "effort:high", "model:gpt-6.2-astra"], str(r))
r = route(routes=dict(ROUTES, codex={"model": "gpt-6.2-astra"}, claude={"model": "claude-sonnet-5-5", "effort": "high", "account": "token-2"}))
check("R the variable's per-reviewer defaults",
      (r.get("codex_model"), r.get("claude_model"), r.get("claude_effort"), r.get("account"))
      == ("gpt-6.2-astra", "claude-sonnet-5-5", "high", "token-2"), str(r))
# Refused values: the default, and a note.
r = route(["review:claude"], routes={"reviewers": ["codex"]})
check("R a reviewer REVIEW_ROUTES does not allow: the default, and a note",
      r.get("reviewer") == "codex" and any("not allowed" in n for n in r.get("notes", [])), str(r))
r = route(["review:gpu"], routes={})
check("R review:gpu not allowed: no GPU review, and a note", r.get("gpu") is False and r.get("notes"), str(r))
r = route(["review:qwen"])
check("R an unknown reviewer: the default, and a note",
      r.get("reviewer") == "codex" and any("not a reviewer" in n for n in r.get("notes", [])), str(r))
r = route(["review:codex", "review:claude"], default="claude")
check("R two counted reviewers: the default, and a note",
      r.get("reviewer") == "claude" and any("both" in n for n in r.get("notes", [])), str(r))
r = route(["review:claude", "model:claude-fable-5-2"])
check("R a Claude model off the allowlist: the default model, and a note",
      r.get("claude_model") == "claude-opus-5-5" and any("models" in n for n in r.get("notes", [])), str(r))
r = route(["model:gpt-6-luna"])
check("R a Codex model off the allowlist: not kept, and a note", r.get("keep") == [] and r.get("notes"), str(r))
r = route(["review:claude", "model:gpt-6.2-astra"])
check("R a Codex model under review:claude: Claude's default, and a note",
      r.get("claude_model") == "claude-opus-5-5" and r.get("notes"), str(r))
r = route(["effort:low"])
check("R an effort off the allowlist: not kept, and a note", r.get("keep") == [] and r.get("notes"), str(r))
r = route(["review:claude", "account:token-4"])
check("R an account off the allowlist: none, and a note", r.get("account") == "" and r.get("notes"), str(r))
r = route(["model:gpt-6.2-sol", "model:gpt-6.2-astra"])
check("R two model: labels: both ignored, and a note", r.get("keep") == [] and any("two" in n for n in r.get("notes", [])), str(r))
r = route(["review:claude"], routes="{not json")
check("R a malformed REVIEW_ROUTES: the default, and a note",
      r.get("reviewer") == "codex" and any("not a JSON object" in n for n in r.get("notes", [])), str(r))
r = route(default="gpu")
check("R REVIEW_DEFAULT not codex or claude: codex, and a note",
      r.get("reviewer") == "codex" and any("REVIEW_DEFAULT" in n for n in r.get("notes", [])), str(r))
# Who labelled it.
for who, same, want, case in ((OWNER, True, "claude", "the owner"), (TENANT_APP, True, "claude", "the Tenant App"),
                              ("dept-software-agent[bot]", True, "claude", "the Software App"),
                              (AUTHOR, True, "claude", "the PR's own factory App"),
                              (AUTHOR, False, "codex", "the author App on a fork head"),
                              ("other-agent[bot]", True, "codex", "another factory App"),
                              (MALLORY, True, "codex", "an outsider with triage")):
    r = route(["review:claude"], by=who, same=same)
    check(f"R review:claude added by {case}: {want}", r.get("reviewer") == want
          and (want == "claude" or any("may not route" in n for n in r.get("notes", []))), str(r))
r = route(["review:claude"], by=MALLORY, author=MALLORY)
check("R a human author outside TRUSTED_AUTHORS is not trusted on their own PR", r.get("reviewer") == "codex", str(r))
r = route(["review:claude"], events=[ev("review:claude", OWNER), ev("review:claude", MALLORY)])
check("R only the latest labeled event counts (re-added by an outsider)", r.get("reviewer") == "codex", str(r))
r = route(["review:claude"], events=[ev("review:claude", MALLORY), ev("review:claude", OWNER)])
check("R re-added by the owner counts", r.get("reviewer") == "claude", str(r))
r = route(["review:claude", "effort:high"], events=[ev("review:claude", OWNER)])
check("R a label with no labeled event is ignored", r.get("claude_effort") == "" and r.get("notes"), str(r))
inp = {"labels": ["review:claude"], "events": None, "author": AUTHOR, "author_id": 4242, "same": True, "default": "", "routes": json.dumps(ROUTES)}
r = json.loads(subprocess.run(["jq", "-c", ROUTE_JQ], input=json.dumps(inp), capture_output=True, text=True,
                              env={**os.environ, **ENV}).stdout or "{}")
check("R an unread timeline trusts no label", r.get("reviewer") == "codex" and any("unread" in n for n in r.get("notes", [])), str(r))
r = route(["review:claude`<script>"], by=OWNER)
check("R a note never carries a label's raw text", all("<" not in n and "`<" not in n for n in r.get("notes", [])), str(r))

# N1: the labeller is pinned by id and type as well as login.
r = route(["review:claude"], events=[ev("review:claude", TENANT_APP, uid=999)])
check("R N1 the Tenant App's login with another id is not trusted", r.get("reviewer") == "codex", str(r))
r = route(["review:claude"], events=[ev("review:claude", OWNER, typ="Bot")])
check("R N1 the owner's login as another account type is not trusted", r.get("reviewer") == "codex", str(r))
r = route(["review:claude"], by=AUTHOR, author_id=7)
check("R N1 the author App's login with another id is not trusted on its own PR", r.get("reviewer") == "codex", str(r))
# N3: a repository's REVIEW_ROUTES_REPO only narrows the organisation's REVIEW_ROUTES.
r = route(["review:claude", "model:claude-sonnet-5-5"], repo={"claude": {"models": ["claude-opus-5-5"]}})
check("R N3 a repository may narrow Claude's models", r.get("claude_model") == "claude-opus-5-5" and r.get("notes"), str(r))
r = route(["review:claude", "model:claude-fable-5-2"], repo={"claude": {"models": ["claude-fable-5-2", "claude-opus-5-5"]}})
check("R N3 a repository may not add a model the organisation does not allow", r.get("claude_model") == "claude-opus-5-5", str(r))
r = route(["review:claude"], repo={"reviewers": ["codex"]})
check("R N3 a repository may narrow the reviewers", r.get("reviewer") == "codex", str(r))
r = route(["review:gpu"], repo={"reviewers": ["codex", "claude", "gpu", "opencode"]}, routes={"reviewers": ["codex"]})
check("R N3 a repository may not add the GPU route", r.get("gpu") is False, str(r))
r = route(["review:claude"], repo={"claude": {"account": "token-9"}})
check("R N3 a repository's default account must be on the organisation's list", r.get("account") == "", str(r))
# N4: token-4 is never chosen.
r = route(["review:claude", "account:token-4"], routes=dict(ROUTES, claude=dict(ROUTES["claude"], accounts=["token-2", "token-4"])))
check("R N4 account:token-4 is refused even when a variable lists it", r.get("account") == "" and r.get("notes"), str(r))
r = route(routes=dict(ROUTES, claude=dict(ROUTES["claude"], account="token-4", accounts=["token-4"])))
check("R N4 a default account of token-4 is dropped", r.get("account") == "", str(r))
# N5: no `@` reaches a note.
r = route(["model:@octocat"], by=MALLORY)
check("R N5 a label's @ is defused in the notes", all("@" not in n for n in r.get("notes", [])), str(r))
# Ruling 1900: opencode and the GPU route, only when allowed; the fallback marker routes to Codex.
r = route(["review:opencode"], routes={"reviewers": ["codex", "claude"]})
check("R opencode off the allowlist: no GPU job (ruling 1900)", r.get("gpu") is False and r.get("notes"), str(r))
r = route(["review:opencode"], routes={"reviewers": ["codex", "opencode"]})
check("R review:opencode allowed: the advisory opencode job runs, Codex still counts", r.get("gpu") is True and r.get("reviewer") == "codex", str(r))
r = route(["review:claude"], fallback=True)
check("R Claude's fallback marker routes this head to Codex, and says so",
      r.get("reviewer") == "codex" and any("fallback" in n for n in r.get("notes", [])), str(r))

# ---- S: the route step under bash -------------------------------------------------
SHA = "a" * 40


def pr(labels, **k):
    d = {"number": 9, "user": {"login": AUTHOR, "id": 4242}, "head": {"sha": SHA, "repo": {"full_name": "o/r"}},
         "base": {"ref": "main", "repo": {"full_name": "o/r"}}, "labels": [{"name": n} for n in labels]}
    d.update(k)
    return d


def route_step(labels, events, comments=(), pr_status=200, routes=ROUTES, default="", env=None):
    rt = {"GET /pulls/9": [pr_status, pr(["code-review", *labels])],
          "GET /issues/9/timeline?per_page=100&page=1": [200, events], "GET /issues/9/timeline?": [200, []],
          "GET /issues/9/comments?": [200, []],
          "GET /issues/9/comments?per_page=100&page=1": [200, list(comments)],
          "POST /issues/9/comments": [201, {}], "PATCH /issues/comments/": [200, {}]}
    rc, log, out, calls = run(ROUTE, rt, {"PR_NUM": "9", "EVENT_SHA": SHA, "REVIEW_ROUTES": json.dumps(routes),
                                          "REVIEW_DEFAULT": default, "REVIEW_ROUTES_REPO": "", **(env or {})})
    o = dict(l.split("=", 1) for l in out.splitlines() if "=" in l)
    return rc, log, o, [c for c in calls if c["m"] in ("POST", "PATCH")]


NOTE = "<!-- review-status:route -->"
rc, log, o, w = route_step(["review:claude", "effort:high"], [ev("review:claude", OWNER), ev("effort:high", OWNER)])
check("S review:claude by the owner: the outputs, no comment",
      rc == 0 and o.get("reviewer") == "claude" and o.get("claude_effort") == "high" and o.get("keep") == "[]" and not w,
      log + str(o) + str(w))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", MALLORY)])
b = json.loads(w[0]["d"])["body"] if w else ""
check("S an outsider's review:claude: codex, one status comment naming the label and the labeller",
      rc == 0 and o.get("reviewer") == "codex" and len(w) == 1 and w[0]["p"] == "/issues/9/comments"
      and b.startswith(NOTE + "\n") and "review:claude" in b and "mallory" in b, log + str(w))
old = {"id": 77, "user": {"login": "github-actions[bot]"}, "body": NOTE + "\nold"}
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", MALLORY)], comments=[old])
check("S an existing status comment is edited in place", rc == 0 and [x["p"] for x in w] == ["/issues/comments/77"]
      and [x["m"] for x in w] == ["PATCH"], log + str(w))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", MALLORY)], comments=[old | {"body": json.loads(json.dumps(b))}])
check("S an unchanged status comment is not posted again", rc == 0 and not w, log + str(w))
rc, log, o, w = route_step([], [], comments=[old])
check("S a status comment whose labels are fixed says nothing is ignored now",
      rc == 0 and len(w) == 1 and "No routing label is ignored" in json.loads(w[0]["d"])["body"], log + str(w))
rc, log, o, w = route_step([], [])
check("S no note and no earlier comment: no comment at all", rc == 0 and not w, log + str(w))
rc, log, o, w = route_step([], [], pr_status=500)
check("S an unread PR: the defaults, a warning, exit 0", rc == 0 and o.get("reviewer") == "codex" and "unread" in log, log + str(o))
rc, log, o, w = route_step(["review:gpu"], [ev("review:gpu", OWNER)])
check("S review:gpu: gpu=true", rc == 0 and o.get("gpu") == "true" and o.get("reviewer") == "codex", log)
# B4: a timeline far over the 128 KiB argument limit is read, cut to its labeled events, and the labels count.
big = [{"event": "commented", "body": "x" * 2500, "actor": {"login": "someone"}} for _ in range(99)] + [ev("review:claude", OWNER)]
check("B4 the fixture timeline is over 200 KB", len(json.dumps(big)) > 200_000, str(len(json.dumps(big))))
rc, log, o, w = route_step(["review:claude"], big)
check("B4 a 200 KB timeline: the trusted label still counts (no argument-list overflow)",
      rc == 0 and o.get("reviewer") == "claude" and "Argument list too long" not in log, log[-400:] + str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], default="claude",
                           env={"REVIEW_ROUTE_JQ": "error(\"broken\")"})
check("B4 when the route cannot be decided, the fallback honours REVIEW_DEFAULT=claude, and says so",
      rc == 0 and o.get("reviewer") == "claude" and "could not be decided" in log, log[-300:] + str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], env={"REVIEW_ROUTE_JQ": "error(\"broken\")"})
check("B4 ... and REVIEW_DEFAULT unset is codex", rc == 0 and o.get("reviewer") == "codex", str(o))
# Ruling 1900: Claude's unedited fallback marker on this head routes it to Codex; an edited one does not.
FB = {"id": 5, "user": {"login": "github-actions[bot]"}, "created_at": "2026-12-09T00:00:00Z", "updated_at": "2026-12-09T00:00:00Z",
      "body": f"<!-- review-fallback head={SHA} to=codex -->\nClaude could not review it"}
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB])
check("S Claude's fallback marker routes the head to Codex", o.get("reviewer") == "codex" and "fallback" in log, log[-300:] + str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB | {"updated_at": "2026-12-09T01:00:00Z"}])
check("S an edited fallback marker is not read", o.get("reviewer") == "claude", str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB | {"body": FB["body"].replace(SHA, "b" * 40)}])
check("S a fallback marker of another head is not read", o.get("reviewer") == "claude", str(o))

# ---- G: the codex guard keeps only the kept routing labels ------------------------------
m = re.search(r'(          if \[ "\$FORGE" = github \]; then\n            keep=\$\{ROUTE_KEEP:-\[\]\}\n.*?\n          fi\n)', REVIEW, re.S)
FILTER = "".join(l[10:] if l.strip() else "\n" for l in m.group(1).splitlines(True)) if m else ""
check("G the guard filters the routing labels on GitHub", bool(FILTER) and "route-labels" in REVIEW)


def guard_filter(labels, keep, forge="github"):
    script = 'die() { echo "DIE $*"; exit 9; }\nlabels=$L\n' + FILTER + 'printf "%s" "$labels"\n'
    env = {"L": json.dumps(labels), "FORGE": forge, "PR_NUM": "9"}
    if keep is not None:
        env["ROUTE_KEEP"] = keep
    r = subprocess.run(["bash", "-e", "-c", script], env={**os.environ, **env}, capture_output=True, text=True)
    return json.loads(r.stdout) if r.returncode == 0 else r.stdout + r.stderr


L = ["code-review", "task:ready", "model:gpt-6.2-astra", "effort:low", "review:claude", "agent:codex"]
check("G kept labels stay, other routing labels go, the rest stay",
      guard_filter(L, '["effort:low"]') == ["code-review", "task:ready", "effort:low"], str(guard_filter(L, '["effort:low"]')))
check("G no route output keeps no routing label (fails closed to the defaults)",
      guard_filter(L, None) == ["code-review", "task:ready"] and guard_filter(L, "garbage") == ["code-review", "task:ready"])
check("G Gitea (no runner job) is unchanged", guard_filter(L, None, forge="gitea") == L)
check("G the security tier no longer waits on the labels (#232): the file list is always read",
      "changed=$(changed_files 2>/dev/null) || changed=null\n" in REVIEW
      and "if ! jq -e 'any(.[]; startswith(\"model:\") or startswith(\"effort:\"))' <<<\"$codex_labels\"" not in REVIEW)
check("G REVIEW_ROUTES.codex.model is checked as an OpenAI model before it replaces the default",
      'die "REVIEW_ROUTES.codex.model' in REVIEW and "ROUTE_CODEX_MODEL: ${{ needs.runner.outputs.codex_model }}" in REVIEW)

# ---- N: norunner on the route -----------------------------------------------------------
REV, TEN = "codex-bot", "automatethethings-agent[bot]"
SCOPE_ROW = {"skip": "false", "code": "true", "row": "true", "trusted": "true", "deps": "false", "config": "false"}


def review(login, state, i=1, body=""):
    return {"id": i, "user": {"login": login, "id": 1000 + i, "type": "Bot"}, "state": state, "commit_id": SHA,
            "submitted_at": f"2026-12-09T00:00:{i:02d}Z", "body": body}


def norunner(reviews=(), files=("cmd/main.go",), reviewer="claude", effort="", model="claude-sonnet-5-5", account="token-2",
             action="labeled", label="code-review", scope=None, scope_result="success", repo="o/go-luks2", comments=()):
    p = {"base": {"ref": "main"}, "head": {"sha": SHA}, "changed_files": len(files), "user": {"login": "dev-agent"},
         "labels": [{"name": "code-review"}, {"name": "task:ready"}]}
    rt = {"GET /pulls/9": [200, p], "GET /pulls/9/files?": [200, [{"filename": f, "patch": "@@"} for f in files]],
          "GET /pulls/9/reviews?": [200, list(reviews)], "GET /issues/9/comments?": [200, list(comments)],
          "GET /contents/.github/sensitive-paths": [404, {}],
          "GET /commits/": [200, {"check_runs": [{"name": "CI Gate", "app": {"slug": "github-actions"},
                                                  "status": "completed", "conclusion": "success"}]}],
          "GET /actions/runs/500": [200, {"workflow_id": 7}],
          "GET /actions/workflows/7/runs?head_sha=": [200, {"workflow_runs": []}],
          "POST /": [201, {}], "PATCH /": [200, {}], "DELETE /": [204, {}]}
    env = {"REVIEWER": REV, "REVIEW_APPROVERS": "other-bot", "EVENT_SHA": SHA, "PR_NUM": "9", "BASE_REF": "main",
           "EVENT_ACTION": action, "EVENT_LABEL": label, "DEFAULT_BRANCH": "main", "ROUTE_REVIEWER": reviewer,
           "ROUTE_CLAUDE_MODEL": model, "ROUTE_CLAUDE_EFFORT": effort, "ROUTE_ACCOUNT": account,
           "SCOPE_RESULT": scope_result, "SCOPE": json.dumps(scope or SCOPE_ROW), "GITHUB_REPOSITORY": repo,
           "CLAUDE_DEEP_MODEL": "claude-opus-5-5"}
    rc, log, _, calls = run(GUARD, rt, env)
    posts = [c for c in calls if c["m"] in ("POST", "PATCH")]
    notes = [json.loads(c["d"])["body"] for c in posts if c["d"] and json.loads(c["d"]).get("body", "").startswith("<!-- review-status:claude -->")]
    other = [c for c in posts if not (c["d"] and json.loads(c["d"]).get("body", "").startswith("<!-- review-status:"))]
    return rc, log, other, notes


def marker(p):
    return json.loads(p[0]["d"])["body"] if p and p[0]["d"] else ""


rc, log, p, notes = norunner(files=("cmd/main.go",))
check("N the route to Claude: the selected marker, the dispatch, and the status comment",
      rc == 3 and [c["p"] for c in p] == ["/issues/9/comments", "/actions/workflows/code-review-claude.yml/dispatches"]
      and notes and "Claude reviews" in notes[-1], log + str(p))
body = marker(p)
check("N the marker and its route line (off a security path, the labels' choice stands)",
      body.startswith(f"<!-- codex-review:selected head={SHA} round=1 reviewer=claude -->\n"
                      "<!-- review-route model=claude-sonnet-5-5 effort=- account=token-2 tier=default -->\n"), body)
# B1: a deep path is reviewed deep on the Claude route: the deep model at high effort, whatever the labels say.
for case, files, repo in (("go.mod", ("go.mod",), "o/go-luks2"), ("a Makefile", ("Makefile",), "o/go-luks2"),
                          ("a ci/ file", ("ci/run.sh",), "o/go-luks2"),
                          ("a repository with no DEEP_REVIEW_PATHS entry", ("cmd/main.go",), "o/no-such-repo")):
    rc, log, p, _ = norunner(files=files, repo=repo, effort="low", model="claude-sonnet-5-5")
    body = marker(p)
    check(f"B1 {case} with effort:low and a cheaper model: the deep model at high effort",
          "model=claude-opus-5-5 effort=high account=token-2 tier=deep" in body, body or log[-300:])
rc, log, p, _ = norunner(files=tuple(f"cmd/f{i}.go" for i in range(300)), effort="low")
check("B1 a complex change (300 files): high effort", "effort=high" in marker(p) and "tier=complex" in marker(p), marker(p) or log[-300:])
rc, log, p, _ = norunner(files=("pkg/auth/login.go",), effort="medium")
check("N a sensitive path: high effort, and the Tenant must approve too",
      "effort=high" in marker(p) and "the Tenant must approve" in marker(p), marker(p) or log[-300:])
# B2: the scope job's decision.
rc, log, p, notes = norunner(scope=dict(SCOPE_ROW, row="false"))
check("B2 a code change off a SPEC row branch: no Claude review, red, said on the PR",
      rc == 3 and not p and notes and "not a SPEC row PR" in notes[-1], log)
for case, sc in (("a docs-only change by a factory App", dict(SCOPE_ROW, code="false")), ("a config-only change", dict(SCOPE_ROW, config="true")),
                 ("a dependency update", dict(SCOPE_ROW, deps="true")), ("an InfoSec-cleared CI change", dict(SCOPE_ROW, skip="true"))):
    rc, log, p, notes = norunner(scope=sc)
    check(f"B2 {case}: no Claude review; the gate decides it", rc == 0 and not p and not notes, log)
rc, log, p, notes = norunner(scope=dict(SCOPE_ROW, code="false", trusted="false"))
check("B2 a docs-only change by an untrusted author still needs a review", [c["p"] for c in p][-1:] == ["/actions/workflows/code-review-claude.yml/dispatches"], log)
rc, log, p, notes = norunner(scope_result="failure")
check("B2 a failed scope job: no Claude review, said on the PR", rc == 3 and not p and notes and "scope job ended failure" in notes[-1], log)
rc, log, p, notes = norunner(reviews=[review(REV, "APPROVED")])
check("N one counted review per head: an approval of the head passes, nothing starts", rc == 0 and not p, log)
rc, log, p, notes = norunner(reviews=[review(REV, "CHANGES_REQUESTED")])
check("N a standing change request: red, no Claude review, said on the PR", rc == 3 and not p and notes and "requested changes" in notes[-1], log)
rc, log, p, notes = norunner(action="synchronize", label="")
check("N a push starts no round (v5.18.0), said on the PR", rc == 3 and not p and notes and "starts no review round" in notes[-1], log)
rc, log, p, _ = norunner(reviewer="codex")
check("N codex with no runner: the fallback chain, said on the PR (the unavailable marker)",
      marker(p).startswith(f"<!-- codex-review:unavailable head={SHA} round=1 tier=deep -->\n<!-- review-route model=")
      and "no codex runner" in marker(p), marker(p) or log)
FBC = {"id": 3, "user": {"login": "github-actions[bot]"}, "body": f"<!-- review-fallback head={SHA} to=codex -->\nx"}
rc, log, p, notes = norunner(reviewer="codex", comments=[FBC])
check("N ruling 1900: Claude already failed on the head and Codex has no runner: both out, said, nothing dispatched",
      rc == 3 and not p and notes and "both reviewers are out" in notes[-1], log)

# ---- C: code-review-claude.yml ------------------------------------------------------------
WJ = job("wait", CLL)
m = re.search(r"^        run: \|\n((?:^ {10}.*\n|^\n)+)", WJ, re.M)
WAIT = re.sub(r"^\s*trap 'rm -rf \"\$W\"' EXIT\n", "", "".join(l[10:] if l.strip() else "\n" for l in m.group(1).splitlines(True)) if m else "", flags=re.M)
IMG = "ghcr.io/o/claude-review@sha256:" + "c" * 64
CRB64 = __import__("base64").b64encode(WF.encode()).decode()


def wait(comments, reviews=(), files=("cmd/main.go",), labels=(), events=(), routes=None, repo="o/go-luks2"):
    p = {"number": 9, "head": {"sha": SHA, "ref": "feat", "repo": {"full_name": repo}}, "state": "open", "draft": False,
         "base": {"ref": "main", "sha": "b" * 40, "repo": {"full_name": repo}}, "user": {"login": AUTHOR, "id": 4242},
         "changed_files": len(files), "labels": [{"name": n} for n in ("code-review", "task:ready", *labels)]}
    rt = {"GET /pulls/9": [200, p], "GET /pulls/9/reviews?per_page=100&page=1": [200, list(reviews)],
          "GET /pulls/9/reviews?": [200, []],
          "GET /pulls/9/files?per_page=100&page=1": [200, [{"filename": f, "patch": "@@"} for f in files]], "GET /pulls/9/files?": [200, []],
          "GET /issues/9/timeline?per_page=100&page=1": [200, list(events)], "GET /issues/9/timeline?": [200, []],
          "GET /issues/9/comments?per_page=100&page=1": [200, list(comments)], "GET /issues/9/comments?": [200, []],
          "GET /contents/.github/workflows/code-review.yml": [200, {"content": CRB64}],
          "GET /contents/.github/sensitive-paths": [404, {}],
          "GET /actions/workflows/code-review.yml/runs?": [200, {"workflow_runs": []}],
          "GET /commits/": [200, {"check_runs": [{"name": "CI Gate", "app": {"slug": "github-actions"},
                                                  "status": "completed", "conclusion": "success"}]}]}
    env = {"REVIEWER": REV, "PR_NUM": "9", "EVENT_SHA": SHA, "GITHUB_REPOSITORY": repo, "DEFAULT_BRANCH": "main",
           "CLAUDE_WAIT": "60", "POLL": "0", "GH_READ": "t", "CLAUDE_REVIEW_SOCKET": "/run/x.sock",
           "CLAUDE_REVIEW_IMAGE": IMG, "CLAUDE_MODEL": "claude-opus-5-5", "CLAUDE_DEEP_MODEL": "claude-opus-5-5",
           "REVIEW_DEFAULT": "", "REVIEW_ROUTES": json.dumps(ROUTES if routes is None else routes), "REVIEW_ROUTES_REPO": ""}
    rc, log, out, _ = run(WAIT, rt, env)
    return dict(l.split("=", 1) for l in out.splitlines() if "=" in l), log


def mk(cause="selected", edited=False, extra="", who=REV):
    tail = "reviewer=claude" if cause == "selected" else "tier=deep"
    return {"id": 1, "user": {"login": who}, "created_at": "2026-12-09T00:00:00Z",
            "updated_at": "2026-12-09T01:00:00Z" if edited else "2026-12-09T00:00:00Z",
            "body": f"<!-- codex-review:{cause} head={SHA} round=2 {tail} -->\n{extra}x"}


LABS = ("review:claude", "model:claude-sonnet-5-5", "effort:high", "account:token-5")
EVS = [ev(l, OWNER) for l in LABS]
o, log = wait([mk()], labels=LABS, events=EVS)
check("C B3: the route is recomputed from the labels' timeline and REVIEW_ROUTES",
      (o.get("state"), o.get("cause"), o.get("model"), o.get("effort"), o.get("account"), o.get("round"))
      == ("review", "selected", "claude-sonnet-5-5", "high", "token-5", "2"), str(o) + log[-400:])
o, log = wait([mk(extra="<!-- review-route model=claude-fable-5-2 effort=low account=token-4 -->\n")], labels=LABS, events=EVS)
check("C B3: the marker's route line is never read (an edit to it changes nothing)",
      (o.get("model"), o.get("effort"), o.get("account")) == ("claude-sonnet-5-5", "high", "token-5"), str(o))
o, log = wait([mk(edited=True)], labels=LABS, events=EVS)
check("C B3: an edited marker is refused, and said on the PR", o.get("state") == "refused" and "edited" in o.get("why", ""), str(o))
o, log = wait([mk()], labels=("review:claude", "account:token-4"), events=[ev("review:claude", OWNER), ev("account:token-4", OWNER)],
              routes=dict(ROUTES, claude=dict(ROUTES["claude"], accounts=["token-4", "token-5"])))
check("C N4: token-4 is never sent to the executor", o.get("state") == "review" and o.get("account") == "-", str(o) + log[-300:])
o, log = wait([mk()], labels=("review:claude", "account:token-9"), events=[ev("review:claude", OWNER), ev("account:token-9", OWNER)])
check("C B3: an account off the allowlist is not sent", o.get("account") == "-", str(o))
o, log = wait([mk()], files=("go.mod",), labels=("review:claude", "effort:low", "model:claude-sonnet-5-5"),
              events=[ev("review:claude", OWNER), ev("effort:low", OWNER), ev("model:claude-sonnet-5-5", OWNER)],
              routes=dict(ROUTES, claude=dict(ROUTES["claude"], efforts=["low", "high"])))
check("C B1/B3: a deep path: the deep model at high effort, whatever the labels say",
      (o.get("model"), o.get("effort")) == ("claude-opus-5-5", "high"), str(o) + log[-300:])
o, log = wait([mk(cause="unavailable")])
check("C the reviewer account's unavailable marker: the defaults", (o.get("state"), o.get("cause"), o.get("model")) ==
      ("review", "unavailable", "claude-opus-5-5"), str(o) + log[-300:])
o, log = wait([mk(), {"id": 2, "user": {"login": "github-actions[bot]"}, "body": f"<!-- review-fallback head={SHA} to=codex -->\nx"}])
check("C ruling 1900: Claude is not tried twice on a head (both out, refused and said)",
      o.get("state") == "refused" and "both reviewers are out" in o.get("why", ""), str(o))
o, log = wait([mk(who=MALLORY)])
check("C a marker by another login is not taken (a stop, said on the PR by the finish job)", o.get("state") == "stop" and o.get("why"), str(o))
VERD = f"<!-- codex-review:verdict head={SHA} round=1 -->\nx"
for case, rv in (("a dismissed Codex change request", {"user": {"login": REV}, "commit_id": SHA, "state": "DISMISSED", "body": VERD}),
                 ("a dismissed approval", {"user": {"login": REV}, "commit_id": SHA, "state": "DISMISSED", "body": "x"}),
                 ("a standing approval", {"user": {"login": REV}, "commit_id": SHA, "state": "APPROVED", "body": VERD})):
    o, log = wait([mk()], reviews=[rv])
    check(f"C #229: {case} on the head stops Claude", o.get("state") == "stop", str(o) + log[-200:])
LATER = {"user": {"login": REV}, "commit_id": "c" * 40, "state": "COMMENTED", "body": f"<!-- codex-review:verdict head={SHA} round=3 -->\nx"}
o, log = wait([mk()], reviews=[LATER])
check("C #229: a Codex verdict of a later round than the marker's stops Claude", o.get("state") == "stop", str(o) + log[-200:])

RJ = job("review-claude", CLL)
m = re.search(r"(          jq -n --arg r \"\$GITHUB_REPOSITORY\".*?> \"\$CW/request\.json\"\n)", RJ, re.S)
REQ = "".join(l[10:] for l in m.group(1).splitlines(True)) if m else ""


def request(effort, account):
    with tempfile.TemporaryDirectory() as d:
        env = {**os.environ, "CW": d, "GITHUB_REPOSITORY": "o/r", "PR_NUM": "9", "EVENT_SHA": SHA, "GITHUB_RUN_ID": "1",
               "GITHUB_RUN_ATTEMPT": "1", "CLAUDE_MODEL": "claude-sonnet-5-5", "CLAUDE_REVIEW_IMAGE": IMG,
               "CLAUDE_EFFORT": effort, "CLAUDE_ACCOUNT": account, "REVIEWER": REV, "ROUND": "2", "BASE_REF": "main",
               "CAUSE": "selected", "RUN_URL": "u"}
        subprocess.run(["bash", "-e", "-c", "nonce=abc\n" + REQ], env=env, check=True)
        return json.load(open(os.path.join(d, "request.json")))


q = request("-", "-")
check("C the request is v1, with no effort or account when the route sets none, and the filing order",
      q.get("v") == 1 and "effort" not in q and "account" not in q and q.get("model") == "claude-sonnet-5-5"
      and q.get("file") == {"reviewer": REV, "round": 2, "base_ref": "main", "cause": "selected", "run_url": "u"}, str(q))
q = request("high", "token-5")
check("C the request names the effort and the account when the route sets them",
      q.get("effort") == "high" and q.get("account") == "token-5", str(q))
check("C ruling 1900: no job posts with the reviewer token; the executor files and the job checks what it filed",
      "review-claude-post:" not in CLL and "load_token" not in CLL and "filed no review" in CLL)

# ---- X: no silent failure (ruling 1900) -------------------------------------------------
# Every way the Claude route ends without a review leaves the one status comment: norunner's fail() posts
# <!-- review-status:claude -->, the wait job's stop/refuse/unavailable reach the finish job's note, report or
# fallback comment, and the route's notes post <!-- review-status:route -->.
nr_fails = re.findall(r'\bfail "', GUARD)
check(f"X norunner: every refusal ({len(nr_fails)}) goes through fail(), which posts the status comment",
      len(nr_fails) >= 15 and re.search(r'fail\(\) \{ cr_notice claude ', GUARD) is not None and "exit 3" in GUARD.split("fail() {", 1)[1].split("}", 1)[0])
check("X norunner: the dispatch itself is said on the PR", 'cr_notice claude "Claude reviews' in GUARD)
FIN = run_block(job("finish", CLL))
for st in ("stop", "unavailable", "refused"):
    check(f"X the finish job answers the wait job's {st} on the PR", f"success:{st})" in FIN)
check("X the finish job answers every Claude verdict and failure",
      all(x in FIN for x in ("success:unavailable)", "success:APPROVE)", "success:REQUEST_CHANGES)", "success:none)", "*) fallback")))
check("X the finish job runs on a stop too", "needs.wait.outputs.state != 'stop'" not in job("finish", CLL))
check("X the route's ignored labels are said on the PR (B4 included: an unread timeline is a note)",
      "cr_notice route" in ROUTE and "the timeline is unread, so no label is trusted" in ROUTE_JQ)

# ---- W: wiring and documentation ----------------------------------------------------------
check("W code-review.yml is v5.20.0", WF.startswith("# code-review-template: v5.20.0 "), WF[:40])
check("W code-review-claude.yml is v1.3.0", CLL.startswith("# code-review-claude-template: v1.3.0 "), CLL[:40])
check("W the route step runs first and the probe is skipped on the route to Claude",
      RUNNER.index("id: route") < RUNNER.index("id: probe") and "        if: steps.route.outputs.reviewer != 'claude'\n" in RUNNER)
check("W route is claude when chosen or when the runner is absent",
      "route: ${{ steps.route.outputs.reviewer == 'claude' && 'claude' || steps.probe.outputs.codex_runner == 'absent' && 'claude' || 'codex' }}" in RUNNER)
check("W the route reads the variables, never a secret",
      "REVIEW_DEFAULT: ${{ vars.REVIEW_DEFAULT }}" in RUNNER and "REVIEW_ROUTES: ${{ vars.REVIEW_ROUTES }}" in RUNNER
      and "secrets." not in RUNNER)
check("W the codex job runs only off the Claude route; there the hosted gate carries the check and norunner starts Claude",
      REVIEW.count("needs.runner.outputs.route != 'claude'") == 2 and NORUNNER.count("needs.runner.outputs.route == 'claude'") == 1
      and job("gate").count("needs.runner.outputs.route == 'claude'") == 2 and job("scope").count("needs.runner.outputs.route == 'claude'") == 1)
check("W the GPU review stays advisory: its job needs the route, and nothing reads its comment as a verdict",
      "needs: [scope, runner]" in OPENCODE and "needs.runner.outputs.gpu == 'true'" in OPENCODE
      and "cr_gpu" in ENV["HEAD_APPROVAL_JQ"])
check("W no job but the route step holds issues: write in the runner job",
      RUNNER.count("issues: write") == 1)
size = len(WF.encode())
check(f"W the workflow leaves room for a repository's local lines: {size} bytes, at most 450,000 (480,000 is GitHub's ceiling here)",
      size <= 450_000)
check("W the changelog beside the workflow has the v5.20.0 entry first",
      CHANGELOG.split("```text\n", 1)[-1].startswith("# v5.20.0 "))
if HANDBOOK:
    root = HERE.parents[3]
    rd = (HERE.parent / "README.md").read_text()
    check("W the README rows are v5.20.0 and v1.3.0 and it has the routing section",
          "| `code-review.yml` | v5.20.0 |" in rd and "| `code-review-claude.yml` | v1.3.0 |" in rd
          and "\n## Review routing\n" in rd and "CHANGELOG-code-review.md" in rd, "")
    labels = (root / "software/conventions/labels.md").read_text()
    check("W labels.md documents review:, account: and the variables",
          "`review:codex`" in labels and "`account:" in labels and "REVIEW_ROUTES" in labels and "REVIEW_DEFAULT" in labels)
    check("W labels.md no longer deletes review:codex or review:claude",
          not re.search(r"^\| `review:(codex|qwen|claude)` \|", labels, re.M))
    for doc in ("model-usage.md", "local-software-factory.md"):
        t = (root / "software/conventions" / doc).read_text()
        check(f"W {doc} names the review route", "review:claude" in t and "REVIEW_ROUTES" in t)
    check("W docs-ci runs this suite and the shellcheck suite",
          "code-review-v5200-tests.py" in (root / ".github/workflows/docs-ci.yml").read_text()
          and "workflow-shellcheck-tests.py" in (root / ".github/workflows/docs-ci.yml").read_text())

# ---- L: a repository's layout ----------------------------------------------------------
# The suites run in a repository from testdata/ at its root, the workflow's path as the argument,
# the changelog beside the workflow and the repository's own .github/sensitive-paths.
if HANDBOOK:
    import shutil
    with tempfile.TemporaryDirectory() as d:
        repo = pathlib.Path(d, "go-enclave")
        wfd = repo / ".github/workflows"
        wfd.mkdir(parents=True)
        for f in ("code-review.yml", "code-review-claude.yml", "CHANGELOG-code-review.md"):
            shutil.copy(HERE.parent / f, wfd / f)
        shutil.copy(HERE.parent / "sensitive-paths/go-enclave", repo / ".github/sensitive-paths")
        shutil.copytree(HERE, repo / "testdata", ignore=shutil.ignore_patterns("__pycache__"))
        for suite in ("code-review-v5141-tests.py", "code-review-v5147-tests.py", "code-review-v5190-tests.py"):
            r = subprocess.run([sys.executable, "-I", f"testdata/{suite}", ".github/workflows/code-review.yml"], cwd=repo,
                               capture_output=True, text=True, timeout=900, env={k: v for k, v in os.environ.items() if k != "GITHUB_REPOSITORY"})
            check(f"L {suite} passes in a repository's layout (changelog beside the workflow, its own sensitive-paths)",
                  r.returncode == 0, "\n".join(l for l in (r.stdout + r.stderr).splitlines() if not l.startswith("ok"))[-600:])
        (wfd / "CHANGELOG-code-review.md").unlink()
        r = subprocess.run([sys.executable, "-I", "testdata/code-review-v5141-tests.py", ".github/workflows/code-review.yml"],
                           cwd=repo, capture_output=True, text=True, timeout=900)
        check("L without the changelog the version-entry check fails (the file a repository must copy)",
              r.returncode != 0 and "V2 the header has the v5.14.1 entry" in r.stdout, r.stdout[-300:])

print(f"\n{failed} failed")
sys.exit(1 if failed else 0)
