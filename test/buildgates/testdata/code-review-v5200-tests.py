"""Tests for code-review v5.20.0 and code-review-claude.yml v1.3.0 (labels and variables choose the review, with no workflow change), and
v5.20.1 / v1.3.1 (the security re-review of #253, N1-N5), v5.20.2 / v1.3.2
(a pull request comment needs pull-requests: write), v5.20.5
(the codex job only on a round or carry event), and v1.3.3 (the two trust
lists may come from repository variables; carried from #254).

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
  V  v5.20.1 / v1.3.1: N1 the deep model is a literal no variable lowers;
     N2 an edited fallback marker is ignored and said by the route, norunner
     and the wait job alike; N3 a fallback marker counts only bound to its
     default-branch Claude run; N4 the filed review is read from every page,
     once more if it lags; N5 the fallback re-runs the run that carried the
     round, and a chosen Claude unavailable before the review falls back
  X  no silent failure: norunner, the wait and finish jobs, the route, and
     (v5.20.1) every codex guard skip= path leave the status comment
  P  v5.20.2 / v1.3.2: the jobs that comment on the pull request hold
     pull-requests: write, not issues: write (GitHub answers HTTP 403), and
     check out nothing; a failed marker post fails with the HTTP status and
     what the token lacks, on the summary too; cr_notice says a comment it
     cannot write; a review:claude label on an event that starts no round
     says how to start one
  T  v1.3.3: TRUSTED_AUTHORS and REVIEW_LABELERS may come from the variables
     of the same names, only when the default branch's code-review.yml env
     names exactly `KEY: ${{ vars.KEY }}`; an empty variable fails closed; any
     other expression, and any other key from a variable (CLAUDE_DEEP_MODEL,
     N1), is still refused
  E  v5.20.5: the review and gate jobs' if: and name:, evaluated per event:
     the codex job only on ready_for_review, synchronize, labeled
     code-review and unlabeled needs-owner; every other event the hosted
     gate alone as `Code Review (codex)`; the Claude route, forks and Gitea
     as before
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


def env_plain(name):
    m = re.search(rf"^  {name}: ([A-Za-z0-9][A-Za-z0-9._-]*)$", WF, re.M)
    return m.group(1) if m else ""


ROUTE_JQ = env_block("REVIEW_ROUTE_JQ")
ENV = {"REVIEW_ROUTE_JQ": ROUTE_JQ, "CONFIG_APPROVERS": env_str("CONFIG_APPROVERS"),
       "TRUSTED_AUTHORS": env_str("TRUSTED_AUTHORS"), "HEAD_APPROVAL_JQ": env_block("HEAD_APPROVAL_JQ"),
       "SENSITIVE_REPO_SH": env_block("SENSITIVE_REPO_SH"), "CR_DEFAULT_BRANCH": "main",
       "CR_NOTICE_SH": env_block("CR_NOTICE_SH"), "CLAUDE_FLOOR_JQ": env_block("CLAUDE_FLOOR_JQ"),
       "DEEP_REVIEW_PATHS": env_block("DEEP_REVIEW_PATHS"), "REVIEW_TIER": env_str("REVIEW_TIER").replace("''", "'"),
       "CR_FALLBACK_SH": env_block("CR_FALLBACK_SH"), "CR_SKIP_SH": env_block("CR_SKIP_SH"),
       "CR_STATUS_SH": env_block("CR_STATUS_SH"), "NOT_CODE_SH": env_block("NOT_CODE_SH") + CR_FACTS_STUB, "CLAUDE_DEEP_MODEL": env_plain("CLAUDE_DEEP_MODEL"),
       **{k: env_str(k) for k in ("TENANT_APPROVER_ID", "SENSITIVE_PATHS", "SENSITIVE_WORDS", "SENSITIVE_PARTS",
                                  "REVIEW_LABELERS", "REVIEW_LARGE_FILES", "NON_CODE_PATHS", "REVIEWED_PATHS",
                                  "CONFIG_ONLY_EXCLUDE")}}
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
          "claude": {"model": "claude-opus-5-6", "models": ["claude-opus-5-6", "claude-sonnet-5-6"],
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
      and r.get("claude_model") == "claude-opus-5-6" and r.get("codex_model") == "", str(r))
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
r = route(["review:claude", "model:claude-sonnet-5-6", "effort:high", "account:token-5"])
check("R Claude's model, effort and account from allowed labels",
      (r.get("claude_model"), r.get("claude_effort"), r.get("account")) == ("claude-sonnet-5-6", "high", "token-5")
      and r.get("keep") == [] and r.get("notes") == [], str(r))
r = route(["model:gpt-6.2-astra", "effort:high", "agent:codex"])
check("R Codex's allowed model and effort labels are kept for the guard",
      r.get("reviewer") == "codex" and sorted(r.get("keep", [])) == ["agent:codex", "effort:high", "model:gpt-6.2-astra"], str(r))
r = route(routes=dict(ROUTES, codex={"model": "gpt-6.2-astra"}, claude={"model": "claude-sonnet-5-6", "effort": "high", "account": "token-2"}))
check("R the variable's per-reviewer defaults",
      (r.get("codex_model"), r.get("claude_model"), r.get("claude_effort"), r.get("account"))
      == ("gpt-6.2-astra", "claude-sonnet-5-6", "high", "token-2"), str(r))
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
      r.get("claude_model") == "claude-opus-5-6" and any("models" in n for n in r.get("notes", [])), str(r))
r = route(["model:gpt-6-luna"])
check("R a Codex model off the allowlist: not kept, and a note", r.get("keep") == [] and r.get("notes"), str(r))
r = route(["review:claude", "model:gpt-6.2-astra"])
check("R a Codex model under review:claude: Claude's default, and a note",
      r.get("claude_model") == "claude-opus-5-6" and r.get("notes"), str(r))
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
r = route(["review:claude", "model:claude-sonnet-5-6"], repo={"claude": {"models": ["claude-opus-5-6"]}})
check("R N3 a repository may narrow Claude's models", r.get("claude_model") == "claude-opus-5-6" and r.get("notes"), str(r))
r = route(["review:claude", "model:claude-fable-5-2"], repo={"claude": {"models": ["claude-fable-5-2", "claude-opus-5-6"]}})
check("R N3 a repository may not add a model the organisation does not allow", r.get("claude_model") == "claude-opus-5-6", str(r))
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
# opencode and the GPU route, only when allowed; the fallback marker routes to Codex.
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


def route_step(labels, events, comments=(), pr_status=200, routes=ROUTES, default="", env=None, extra=None):
    rt = {"GET /pulls/9": [pr_status, pr(["code-review", *labels])], **(extra or {}),
          "GET /issues/9/timeline?per_page=100&page=1": [200, events], "GET /issues/9/timeline?": [200, []],
          "GET /issues/9/comments?": [200, []],
          "GET /issues/9/comments?per_page=100&page=1": [200, list(comments)],
          "POST /issues/9/comments": [201, {}], "PATCH /issues/comments/": [200, {}]}
    rc, log, out, calls = run(ROUTE, rt, {"PR_NUM": "9", "EVENT_SHA": SHA, "REVIEW_ROUTES": json.dumps(routes),
                                          "REVIEW_DEFAULT": default, "REVIEW_ROUTES_REPO": "", "GITHUB_REPOSITORY": "o/r",
                                          "DEFAULT_BRANCH": "main", **(env or {})})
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
# Claude's unedited fallback marker on this head, bound to its Claude run (v5.20.1, N3), routes it to Codex.


def crun(repo="o/r", **k):
    """The default branch's code-review-claude.yml run that posted a fallback marker (run 77)."""
    d = {"id": 77, "event": "workflow_dispatch", "path": ".github/workflows/code-review-claude.yml", "head_branch": "main",
         "repository": {"full_name": repo}, "display_title": f"Code Review (Claude): PR #9 at {SHA}",
         "created_at": "2026-12-08T23:59:00Z", "status": "completed", "updated_at": "2026-12-09T00:05:00Z"}
    d.update(k)
    return {"GET /actions/runs/77": [200, d]}


FB = {"id": 5, "user": {"login": "github-actions[bot]"}, "created_at": "2026-12-09T00:00:00Z", "updated_at": "2026-12-09T00:00:00Z",
      "body": f"<!-- review-fallback head={SHA} to=codex run=77 -->\nClaude could not review it"}
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB], extra=crun())
check("S Claude's fallback marker routes the head to Codex", o.get("reviewer") == "codex" and "fallback" in log, log[-300:] + str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB | {"updated_at": "2026-12-09T01:00:00Z"}], extra=crun())
check("S an edited fallback marker is not read", o.get("reviewer") == "claude", str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB | {"body": FB["body"].replace(SHA, "b" * 40)}], extra=crun())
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


def norunner(reviews=(), files=("cmd/main.go",), reviewer="claude", effort="", model="claude-sonnet-5-6", account="token-2",
             action="labeled", label="code-review", scope=None, scope_result="success", repo="o/go-luks2", comments=(), extra=None,
             env_extra=None):
    p = {"base": {"ref": "main"}, "head": {"sha": SHA}, "changed_files": len(files), "user": {"login": "dev-agent"},
         "labels": [{"name": "code-review"}, {"name": "task:ready"}]}
    rt = {"GET /pulls/9": [200, p], "GET /pulls/9/files?": [200, [{"filename": f, "patch": "@@"} for f in files]],
          "GET /pulls/9/reviews?": [200, list(reviews)], "GET /issues/9/comments?": [200, list(comments)],
          "GET /contents/.github/sensitive-paths": [404, {}],
          "GET /commits/": [200, {"check_runs": [{"name": "CI Gate", "app": {"slug": "github-actions"},
                                                  "status": "completed", "conclusion": "success"}]}],
          "GET /actions/runs/500": [200, {"workflow_id": 7}],
          "GET /actions/workflows/7/runs?head_sha=": [200, {"workflow_runs": []}],
          "POST /": [201, {}], "PATCH /": [200, {}], "DELETE /": [204, {}], **(extra or {})}
    env = {"REVIEWER": REV, "REVIEW_APPROVERS": "other-bot", "EVENT_SHA": SHA, "PR_NUM": "9", "BASE_REF": "main",
           "EVENT_ACTION": action, "EVENT_LABEL": label, "DEFAULT_BRANCH": "main", "ROUTE_REVIEWER": reviewer,
           "ROUTE_CLAUDE_MODEL": model, "ROUTE_CLAUDE_EFFORT": effort, "ROUTE_ACCOUNT": account,
           "SCOPE_RESULT": scope_result, "SCOPE": json.dumps(scope or SCOPE_ROW), "GITHUB_REPOSITORY": repo,
           **(env_extra or {})}
    rc, log, _, calls = run(GUARD, rt, env)
    posts = [c for c in calls if c["m"] in ("POST", "PATCH") and "/statuses/" not in c["p"]]  # the Code Review status: the S checks
    notes = [json.loads(c["d"])["body"] for c in posts if c["d"] and json.loads(c["d"]).get("body", "").startswith("<!-- review-status:claude -->")]
    other = [c for c in posts if not (c["d"] and json.loads(c["d"]).get("body", "").startswith("<!-- review-status:"))]
    return rc, log, other, notes


def marker(p):
    return json.loads(p[0]["d"])["body"] if p and p[0]["d"] else ""


rc, log, p, notes = norunner(files=("cmd/main.go",))
check("N the route to Claude: the selected marker, the dispatch, and the status comment",
      rc == 0 and "WAITING FOR A REVIEW, this is not an approval" in log and [c["p"] for c in p] == ["/issues/9/comments", "/actions/workflows/code-review-claude.yml/dispatches"]
      and notes and "Claude reviews" in notes[-1], log + str(p))
body = marker(p)
check("N the marker and its route line (off a security path, the labels' choice stands)",
      body.startswith(f"<!-- codex-review:selected head={SHA} round=1 reviewer=claude run=500 -->\n"
                      "<!-- review-route model=claude-sonnet-5-6 effort=- account=token-2 tier=default -->\n"), body)
# B1: a deep path is reviewed deep on the Claude route: the deep model at high effort, whatever the labels say.
for case, files, repo in (("a code file under pkg/luks2/", ("pkg/luks2/x.go",), "o/go-luks2"),
                          ("a code file under internal/kdf/", ("internal/kdf/k.go",), "o/go-luks2")):
    rc, log, p, _ = norunner(files=files, repo=repo, effort="low", model="claude-sonnet-5-6")
    body = marker(p)
    check(f"B1 {case} with effort:low and a cheaper model: the deep model at high effort",
          "model=claude-opus-5-6 effort=high account=token-2 tier=deep" in body, body or log[-300:])
rc, log, p, _ = norunner(files=("cmd/main.go",), repo="o/no-such-repo", effort="low", model="claude-sonnet-5-6")
check("B1 ruling 2029 (d): a repository with no DEEP_REVIEW_PATHS entry is not deep", marker(p) and "tier=deep" not in marker(p),
      marker(p) or log[-300:])
rc, log, p, _ = norunner(files=tuple(f"cmd/f{i}.go" for i in range(300)), effort="low")
check("B1 a complex change (300 files): high effort", "effort=high" in marker(p) and "tier=complex" in marker(p), marker(p) or log[-300:])
rc, log, p, _ = norunner(files=("pkg/auth/login.go",), effort="medium")
check("N a sensitive path: high effort, and the Tenant must approve too",
      "effort=high" in marker(p) and "the Tenant must approve" in marker(p), marker(p) or log[-300:])
# B2: the scope job's decision.
rc, log, p, notes = norunner(scope=dict(SCOPE_ROW, row="false"))
check("B2 a code change off a SPEC row branch: reviewed all the same (v5.21.0: a head that changes code is always reviewed)",
      [c["p"] for c in p][-1:] == ["/actions/workflows/code-review-claude.yml/dispatches"], log)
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
# v5.20.4: the reviewer's change request on an older head does not bar a round on the moved head.
OLD = "b" * 40


def on(r, sha=OLD):
    return dict(r, commit_id=sha)


rc, log, p, notes = norunner(reviews=[on(review(REV, "CHANGES_REQUESTED"))])
check("N v5.20.4 the reviewer's change request on an older head: a new Claude round starts on the moved head",
      [c["p"] for c in p][-1:] == ["/actions/workflows/code-review-claude.yml/dispatches"], log[-400:] + str(notes))
rc, log, p, notes = norunner(reviews=[on(review(REV.upper(), "CHANGES_REQUESTED"))])
check("N v5.20.4 the reviewer's login matches whatever its case", [c["p"] for c in p][-1:] == ["/actions/workflows/code-review-claude.yml/dispatches"], log[-400:])
rc, log, p, notes = norunner(reviews=[on(review(REV, "APPROVED", i=1)), on(review(REV, "CHANGES_REQUESTED", i=2), sha=SHA)])
check("N v5.20.4 the reviewer's change request on this head still stands", rc == 3 and not p and notes and "requested changes" in notes[-1], log)
rc, log, p, notes = norunner(reviews=[on(review("other-bot", "CHANGES_REQUESTED"))])
check("N v5.20.4 another approver's change request on an older head still stands",
      rc == 3 and not p and notes and "other-bot requested changes on " + OLD in notes[-1], log + str(notes))
rc, log, p, notes = norunner(reviews=[on(review(REV, "CHANGES_REQUESTED", i=1)), on(review("other-bot", "CHANGES_REQUESTED", i=2))])
check("N v5.20.4 with both on older heads, the other approver's change request still refuses the round",
      rc == 3 and not p and notes and "other-bot requested changes" in notes[-1], log + str(notes))
rc, log, p, notes = norunner(reviews=[on(review(REV, "CHANGES_REQUESTED", i=1)), review(REV, "APPROVED", i=2)])
check("N v5.20.4 the reviewer's approval of the moved head passes, nothing starts", rc == 0 and not p, log)
check("N v5.20.4 the gates and the queue job keep the unfiltered reader",
      WF.count("# $REVIEWER's change request on an older head is no bar here") == 1)
rc, log, p, notes = norunner(action="synchronize", label="")
check("N a push starts the round (v5.21.0: no label is required)", [c["p"] for c in p][-1:] == ["/actions/workflows/code-review-claude.yml/dispatches"], log)
rc, log, p, _ = norunner(reviewer="codex")
check("N codex with no runner: the fallback chain, said on the PR (the unavailable marker)",
      marker(p).startswith(f"<!-- codex-review:unavailable head={SHA} round=1 tier=deep run=500 -->\n<!-- review-route model=")
      and "no codex runner" in marker(p), marker(p) or log)
FBC = FB | {"id": 3}
rc, log, p, notes = norunner(reviewer="codex", comments=[FBC], extra=crun("o/go-luks2"))
check("N ruling 1900: Claude already failed on the head and Codex has no runner: both out, said, nothing dispatched",
      rc == 3 and not p and notes and "both reviewers are out" in notes[-1], log)

# ---- C: code-review-claude.yml ------------------------------------------------------------
WJ = job("wait", CLL)
m = re.search(r"^        run: \|\n((?:^ {10}.*\n|^\n)+)", WJ, re.M)
WAIT = re.sub(r"^\s*trap 'rm -rf \"\$W\"' EXIT\n", "", "".join(l[10:] if l.strip() else "\n" for l in m.group(1).splitlines(True)) if m else "", flags=re.M)
IMG = "ghcr.io/o/claude-review@sha256:" + "c" * 64
CRB64 = __import__("base64").b64encode(WF.encode()).decode()


def wait(comments, reviews=(), files=("cmd/main.go",), labels=(), events=(), routes=None, repo="o/go-luks2", extra=None, env=None):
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
                                                  "status": "completed", "conclusion": "success"}]}], **(extra or {})}
    e = {"REVIEWER": REV, "PR_NUM": "9", "EVENT_SHA": SHA, "GITHUB_REPOSITORY": repo, "DEFAULT_BRANCH": "main",
           "CLAUDE_WAIT": "60", "POLL": "0", "GH_READ": "t", "CLAUDE_REVIEW_SOCKET": "/run/x.sock",
           "CLAUDE_REVIEW_IMAGE": IMG, "CLAUDE_MODEL": "claude-opus-5-6",
           "REVIEW_DEFAULT": "", "REVIEW_ROUTES": json.dumps(ROUTES if routes is None else routes), "REVIEW_ROUTES_REPO": "", **(env or {})}
    rc, log, out, _ = run(WAIT, rt, e)
    return dict(l.split("=", 1) for l in out.splitlines() if "=" in l), log


def mk(cause="selected", edited=False, extra="", who=REV, run=""):
    tail = ("reviewer=claude" if cause == "selected" else "tier=deep") + (f" run={run}" if run else "")
    return {"id": 1, "user": {"login": who}, "created_at": "2026-12-09T00:00:00Z",
            "updated_at": "2026-12-09T01:00:00Z" if edited else "2026-12-09T00:00:00Z",
            "body": f"<!-- codex-review:{cause} head={SHA} round=2 {tail} -->\n{extra}x"}


LABS = ("review:claude", "model:claude-sonnet-5-6", "effort:high", "account:token-5")
EVS = [ev(l, OWNER) for l in LABS]
o, log = wait([mk()], labels=LABS, events=EVS)
check("C B3: the route is recomputed from the labels' timeline and REVIEW_ROUTES",
      (o.get("state"), o.get("cause"), o.get("model"), o.get("effort"), o.get("account"), o.get("round"))
      == ("review", "selected", "claude-sonnet-5-6", "high", "token-5", "2"), str(o) + log[-400:])
o, log = wait([mk(extra="<!-- review-route model=claude-fable-5-2 effort=low account=token-4 -->\n")], labels=LABS, events=EVS)
check("C B3: the marker's route line is never read (an edit to it changes nothing)",
      (o.get("model"), o.get("effort"), o.get("account")) == ("claude-sonnet-5-6", "high", "token-5"), str(o))
o, log = wait([mk(edited=True)], labels=LABS, events=EVS)
check("C B3: an edited marker is refused, and said on the PR", o.get("state") == "refused" and "edited" in o.get("why", ""), str(o))
o, log = wait([mk(cause="unavailable", edited=True)], labels=LABS, events=EVS)
check("C B3: an edited unavailable marker (the fallback) is refused, and said on the PR", o.get("state") == "refused" and "edited" in o.get("why", ""), str(o))
o, log = wait([mk()], labels=("review:claude", "account:token-4"), events=[ev("review:claude", OWNER), ev("account:token-4", OWNER)],
              routes=dict(ROUTES, claude=dict(ROUTES["claude"], accounts=["token-4", "token-5"])))
check("C N4: token-4 is never sent to the executor", o.get("state") == "review" and o.get("account") == "-", str(o) + log[-300:])
o, log = wait([mk()], labels=("review:claude", "account:token-9"), events=[ev("review:claude", OWNER), ev("account:token-9", OWNER)])
check("C B3: an account off the allowlist is not sent", o.get("account") == "-", str(o))
o, log = wait([mk()], files=("pkg/luks2/x.go",), labels=("review:claude", "effort:low", "model:claude-sonnet-5-6"),
              events=[ev("review:claude", OWNER), ev("effort:low", OWNER), ev("model:claude-sonnet-5-6", OWNER)],
              routes=dict(ROUTES, claude=dict(ROUTES["claude"], efforts=["low", "high"])))
check("C B1/B3: a deep path: the deep model at high effort, whatever the labels say",
      (o.get("model"), o.get("effort")) == ("claude-opus-5-6", "high"), str(o) + log[-300:])
o, log = wait([mk(cause="unavailable")])
check("C the reviewer account's unavailable marker: the defaults", (o.get("state"), o.get("cause"), o.get("model")) ==
      ("review", "unavailable", "claude-opus-5-6"), str(o) + log[-300:])
o, log = wait([mk(), FB | {"id": 2}], extra=crun("o/go-luks2"))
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
               "GITHUB_RUN_ATTEMPT": "1", "CLAUDE_MODEL": "claude-sonnet-5-6", "CLAUDE_REVIEW_IMAGE": IMG,
               "CLAUDE_EFFORT": effort, "CLAUDE_ACCOUNT": account, "REVIEWER": REV, "ROUND": "2", "BASE_REF": "main",
               "CAUSE": "selected", "RUN_URL": "u"}
        subprocess.run(["bash", "-e", "-c", "nonce=abc\n" + REQ], env=env, check=True)
        return json.load(open(os.path.join(d, "request.json")))


q = request("-", "-")
check("C the request is v1, with no effort or account when the route sets none, and the filing order",
      q.get("v") == 1 and "effort" not in q and "account" not in q and q.get("model") == "claude-sonnet-5-6"
      and q.get("file") == {"reviewer": REV, "round": 2, "base_ref": "main", "cause": "selected", "run_url": "u"}, str(q))
q = request("high", "token-5")
check("C the request names the effort and the account when the route sets them",
      q.get("effort") == "high" and q.get("account") == "token-5", str(q))
check("C ruling 1900: no job posts with the reviewer token; the executor files and the job checks what it filed",
      "review-claude-post:" not in CLL and "load_token" not in CLL and "filed no review" in CLL)

# ---- V: v5.20.1 / v1.3.1, the security re-review of #253 (N1-N5) ---------------------------
# N1: no variable or label lowers the deep floor. CLAUDE_DEEP_MODEL is a literal; the wait job takes it from the
# default branch's code-review.yml, so a variable set to a cheaper model reaches no review.
check("V N1 CLAUDE_DEEP_MODEL is a literal in code-review.yml, as CODEX_DEEP_MODEL is",
      env_plain("CLAUDE_DEEP_MODEL") == "claude-opus-5-6" and env_plain("CODEX_DEEP_MODEL") != "")
check("V N1 neither workflow reads a CLAUDE_DEEP_MODEL variable", "vars.CLAUDE_DEEP_MODEL" not in WF + CLL)
check("V N1 the wait job reads CLAUDE_DEEP_MODEL from the default branch's code-review.yml",
      re.search(r"for k in [^;]*\bCLAUDE_DEEP_MODEL\b[^;]*; do", WAIT) is not None)
DEEPL = ("review:claude", "model:claude-sonnet-5-6")
o, log = wait([mk()], files=("pkg/luks2/x.go",), labels=DEEPL, events=[ev(l, OWNER) for l in DEEPL],
              env={"CLAUDE_DEEP_MODEL": "claude-haiku-4-5"})
check("V N1 a deep path with CLAUDE_DEEP_MODEL set to a cheaper model in the environment: still claude-opus-5-6 at high",
      (o.get("state"), o.get("model"), o.get("effort")) == ("review", "claude-opus-5-6", "high"), str(o) + log[-300:])

# N2: an edited fallback marker is ignored, and said, by all three readers.
FBE = FB | {"updated_at": "2026-12-09T01:00:00Z"}
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FBE], extra=crun())
b = json.loads(w[-1]["d"])["body"] if w else ""
check("V N2 the route ignores an edited fallback marker and says so in review-status:route",
      o.get("reviewer") == "claude" and b.startswith(NOTE) and "fallback comment 5 was edited" in b, log[-300:] + str(w))
rc, log, p, notes = norunner(reviewer="codex", comments=[FBE | {"id": 3}], extra=crun("o/go-luks2"))
check("V N2 norunner ignores an edited fallback marker (no wedge: Claude is dispatched) and says so",
      rc == 0 and "WAITING FOR A REVIEW, this is not an approval" in log and [c["p"] for c in p][-1:] == ["/actions/workflows/code-review-claude.yml/dispatches"]
      and notes and "fallback comment 3 was edited" in notes[-1], log[-400:] + str(notes))
o, log = wait([mk(), FBE | {"id": 2}], labels=("review:claude",), events=[ev("review:claude", OWNER)], extra=crun("o/go-luks2"))
check("V N2 the wait job ignores an edited fallback marker (Claude reviews) and hands the note to the finish job",
      o.get("state") == "review" and "fallback comment 2 was edited" in o.get("notes", ""), str(o) + log[-300:])

# N3: a fallback marker counts only when bound to a default-branch code-review-claude.yml run for this PR and head
# that was running when it was posted.
UNBOUND = (("no run named", FB | {"body": f"<!-- review-fallback head={SHA} to=codex -->\nx"}, crun(), "names no Claude run"),
           ("a run on the PR's own branch", FB, crun(head_branch="feat", path=".github/workflows/code-review-claude.yml@refs/heads/feat"), "is not the default branch"),
           ("a run of another workflow", FB, crun(path=".github/workflows/forge.yml"), "is not the default branch"),
           ("a pull_request run", FB, crun(event="pull_request"), "is not the default branch"),
           ("a run for another head", FB, crun(display_title=f"Code Review (Claude): PR #9 at {'b' * 40}"), "is not the default branch"),
           ("a run for another PR", FB, crun(display_title=f"Code Review (Claude): PR #8 at {SHA}"), "is not the default branch"),
           ("a run created after the comment", FB, crun(created_at="2026-12-09T00:01:00Z"), "is not the default branch"),
           ("a run that ended before the comment", FB, crun(updated_at="2026-12-08T23:59:30Z"), "is not the default branch"),
           ("a run that does not exist", FB, {"GET /actions/runs/77": [404, {}]}, "does not exist"))
for case, c, ex, why in UNBOUND:
    rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[c], extra=ex)
    b = json.loads(w[-1]["d"])["body"] if w else ""
    check(f"V N3 the route ignores a fallback marker bound to {case}, and says so",
          o.get("reviewer") == "claude" and why in b, log[-300:] + str(o) + b[-300:])
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB], extra=crun(status="in_progress", updated_at="2026-12-08T23:59:10Z"))
check("V N3 a marker posted while its Claude run is still in progress counts", o.get("reviewer") == "codex", log[-300:] + str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB], extra=crun(path=".github/workflows/code-review-claude.yml@refs/heads/main"))
check("V N3 the run's path may carry @refs/heads/<default branch>", o.get("reviewer") == "codex", log[-300:] + str(o))
rc, log, o, w = route_step(["review:claude"], [ev("review:claude", OWNER)], comments=[FB], extra={"GET /actions/runs/77": [500, {}]})
check("V N3 an unread run: no fallback is read, and the note says the comments are unread",
      o.get("reviewer") == "claude" and "unread" in (json.loads(w[-1]["d"])["body"] if w else ""), log[-300:] + str(w))
rc, log, p, notes = norunner(reviewer="codex", comments=[FB | {"id": 3, "body": f"<!-- review-fallback head={SHA} to=codex -->\nx"}])
check("V N3 norunner ignores an unbound fallback marker and says so", rc == 0 and "WAITING FOR A REVIEW, this is not an approval" in log and notes and "names no Claude run" in notes[-1]
      and [c["p"] for c in p][-1:] == ["/actions/workflows/code-review-claude.yml/dispatches"], log[-300:])
o, log = wait([mk(), FB | {"id": 2}], labels=("review:claude",), events=[ev("review:claude", OWNER)], extra=crun("o/go-luks2", head_branch="feat"))
check("V N3 the wait job ignores an unbound fallback marker", o.get("state") == "review" and "fallback comment 2" in o.get("notes", ""), str(o))
check("V N3 the fallback comment names its own run", 'to=codex run=\\($i) -->' in CLL and '--arg i "$GITHUB_RUN_ID"' in CLL)
check("V N3 one reader of the fallback marker: cr_fallback in the route, norunner and the wait job",
      "cr_fallback" in ROUTE and "cr_fallback" in GUARD and "cr_fallback" in WAIT
      and not any("review-fallback head=" in t for t in (ROUTE, GUARD, WAIT)))

# N4: the filed review is read from every page of reviews, once more if it lags.
CLJ = job("review-claude", CLL)
CLAUDE_STEP = step_run(CLJ, "claude")
CURL_EX = CURL.replace('path = url.split("/repos/o/r", 1)[1]',
                       'path = url.split("/repos/o/r", 1)[1] if "/repos/o/r" in url else url.split("review-executor", 1)[1]')


def claude_step(rt, lag_rt=None):
    import socket
    with tempfile.TemporaryDirectory() as d:
        cw = os.path.join(d, "claude-review")
        os.makedirs(os.path.join(cw, "data"))
        for f, t in (("nonce", "abc\n"), ("prompt.md", "p\n"), ("data/change.diff", "d\n"), ("data/pr.md", "t\n")):
            open(os.path.join(cw, f), "w").write(t)
        sp = os.path.join(d, "s.sock")
        so = socket.socket(socket.AF_UNIX)
        so.bind(sp)
        lag = os.path.join(d, "lag.json")
        json.dump(lag_rt or {}, open(lag, "w"))
        script = ('sleep() { if [ -s "$LAG" ] && [ "$(cat "$LAG")" != "{}" ]; then cp "$LAG" "$ROUTES.next" && mv "$ROUTES.next" "$ROUTES"; fi; }\n' + CLAUDE_STEP)
        global CURL
        keep, CURL = CURL, CURL_EX
        try:
            rc, log, out, calls = run(script, {"POST /v1/review": [200, {"exit": 0, "stdout": "{}"}], **rt},
                                      {"RUNNER_TEMP": d, "CLAUDE_REVIEW_SOCKET": sp, "CLAUDE_REVIEW_IMAGE": IMG, "LAG": lag,
                                       "REVIEWER": REV, "PR_NUM": "9", "EVENT_SHA": SHA, "GH_READ": "t", "GITHUB_REPOSITORY": "o/r",
                                       "GITHUB_RUN_ID": "1", "GITHUB_RUN_ATTEMPT": "1", "CLAUDE_MODEL": "claude-opus-5-6",
                                       "CLAUDE_EFFORT": "high", "CLAUDE_ACCOUNT": "-", "ROUND": "2", "BASE_REF": "main",
                                       "CAUSE": "selected", "RUN_URL": "u", "CLAUDE_EXEC_TIMEOUT": "60"})
        finally:
            CURL = keep
            so.close()
        return dict(l.split("=", 1) for l in out.splitlines() if "=" in l), log


def rv(i, login="someone", body="x", sha=SHA):
    return {"id": i, "user": {"login": login}, "commit_id": sha, "state": "COMMENTED", "submitted_at": "2099-01-01T00:00:00Z", "body": body}


FILED = rv(1000, REV, f"<!-- claude-review:verdict head={SHA} model=claude-opus-5-6 -->\nVERDICT: APPROVE") | {"state": "APPROVED"}
OTHERS = [rv(i) for i in range(100)]
o, log = claude_step({"GET /pulls/9/reviews?per_page=100": [200, OTHERS], "GET /pulls/9/reviews?per_page=100&page=2": [200, [FILED]]})
check("V N4 the filed review on the second page of reviews is found (more than 100 reviews)", o.get("verdict") == "APPROVE", str(o) + log[-400:])
lagged = {"POST /v1/review": [200, {"exit": 0, "stdout": "{}"}], "GET /pulls/9/reviews?per_page=100": [200, [FILED]]}
o, log = claude_step({"GET /pulls/9/reviews?per_page=100": [200, []]}, lag_rt=lagged)
check("V N4 a filed review that the list shows only after a pause is found on the second read", o.get("verdict") == "APPROVE", str(o) + log[-400:])
o, log = claude_step({"GET /pulls/9/reviews?per_page=100": [200, []]})
check("V N4 no filed review after the second read: unavailable (the fallback)", o.get("verdict") == "unavailable" and "filed no review" in o.get("why", ""), str(o))

# N5: the fallback re-runs the Code Review run that carried the round (norunner's marker names it), not the head's newest.
FIN = run_block(job("finish", CLL))


def rround(i=300, **k):
    d = {"id": i, "event": "pull_request_target", "path": ".github/workflows/code-review.yml", "head_sha": SHA,
         "repository": {"full_name": "o/r"}, "display_title": f"Code Review: PR #9 into main at {SHA}", "status": "completed",
         "conclusion": "failure", "run_number": 3}
    d.update(k)
    return d


def finish(env, extra=None):
    rt = {"GET /actions/runs/300": [200, rround()],
          "GET /actions/workflows/code-review.yml/runs?": [200, {"workflow_runs": [rround(400, run_number=9), rround()]}],
          "GET /issues/9/comments?": [200, []], "POST /": [201, {}], "PATCH /": [200, {}], **(extra or {})}
    e = {"WAIT_RESULT": "success", "WAIT_STATE": "review", "WAIT_WHY": "", "CAUSE": "selected", "ROUND_RUN": "300", "WAIT_NOTES": "",
         "DEFAULT_BRANCH": "main", "CLAUDE_RESULT": "success", "CLAUDE_VERDICT": "unavailable", "CLAUDE_WHY": "the executor answered HTTP 503",
         "RUN_URL": "u", "PR_NUM": "9", "EVENT_SHA": SHA, "GITHUB_REPOSITORY": "o/r",
         "GH_TOKEN": "t", **env}
    rc, log, _, calls = run(FIN, rt, e)
    return rc, log, [c for c in calls if c["m"] != "GET"]


rc, log, w = finish({})
fbw = [json.loads(c["d"])["body"] for c in w if c["p"] == "/issues/9/comments" and c["d"]]
check("V N5 Claude chosen and unavailable: the round's run (300) re-runs, not the newest (400), and the comment says so",
      rc == 0 and [c["p"] for c in w if "/actions/runs/" in c["p"]] == ["/actions/runs/300/rerun"]
      and fbw and fbw[0].startswith(f"<!-- review-fallback head={SHA} to=codex run=500 -->") and "Code Review run 300" in fbw[0], log[-400:] + str(w))
rc, log, w = finish({"ROUND_RUN": ""})
bodies = [json.loads(c["d"])["body"] for c in w if c["d"]]
check("V N5 no round run named: nothing is re-run, and the error comment says to add code-review again (red)",
      rc == 1 and not any("/rerun" in c["p"] for c in w) and any("claude-review:error" in b and "add code-review again" in b for b in bodies), log[-400:] + str(bodies))
rc, log, w = finish({}, extra={"GET /actions/runs/300": [200, rround(head_sha="b" * 40)]})
check("V N5 a named run for another head is not re-run", rc == 1 and not any("/rerun" in c["p"] for c in w), log[-300:])
rc, log, w = finish({"WAIT_STATE": "unavailable", "WAIT_WHY": "vars.CLAUDE_REVIEW_SOCKET is not set", "CLAUDE_RESULT": "skipped", "CLAUDE_VERDICT": ""})
check("V N5 a chosen Claude unavailable before the review falls back to Codex (not both out)",
      rc == 0 and [c["p"] for c in w if "/actions/runs/" in c["p"]] == ["/actions/runs/300/rerun"], log[-300:] + str(w))
rc, log, w = finish({"WAIT_NOTES": "fallback comment 2 was edited after it was posted: ignored", "CLAUDE_VERDICT": "REQUEST_CHANGES"},
                    extra={"GET /actions/runs/400/jobs": [200, {"jobs": [{"id": 41, "name": "Code Review (codex)", "conclusion": "success", "labels": ["ubuntu-latest"]}]}]})
st = [json.loads(c["d"])["body"] for c in w if c["d"] and json.loads(c["d"])["body"].startswith("<!-- review-status:claude -->")]
check("V N2 a change request re-runs the gate that waited (#437), nothing else",
      [c["p"] for c in w if "/actions/" in c["p"]] == ["/actions/jobs/41/rerun"], log[-300:] + str(w))
check("V N2 the finish job says the ignored fallback markers in review-status:claude", rc == 0 and st and "was edited" in st[0], log[-300:] + str(w))
o, log = wait([mk(run="300")], env={"CLAUDE_REVIEW_SOCKET": ""})
check("V N5 the wait job hands the finish job the cause and the round's run on every state",
      (o.get("state"), o.get("cause"), o.get("rrun")) == ("unavailable", "selected", "300"), str(o))
rc, log, p, _ = norunner(files=("cmd/main.go",))
check("V N5 norunner's marker names the run that carried the round", f"reviewer=claude run=500 -->" in marker(p), marker(p))

# ---- X: no silent failure -------------------------------------------------
# Every way the Claude route ends without a review leaves the one status comment: norunner's fail() posts
# <!-- review-status:claude -->, the wait job's stop/refuse/unavailable reach the finish job's note, report or
# fallback comment, and the route's notes post <!-- review-status:route -->.
nr_fails = re.findall(r'\bfail "', GUARD)
check(f"X norunner: every refusal ({len(nr_fails)}) goes through fail(), which posts the status comment",
      len(nr_fails) >= 15 and re.search(r'fail\(\) \{\s+cr_notice claude ', GUARD) is not None
      and "exit 3" in GUARD.split("fail() {", 1)[1].split("\n          }", 1)[0])
check("X norunner: the dispatch itself is said on the PR", 'cr_notice claude "Claude reviews' in GUARD)
for st in ("stop", "unavailable", "refused"):
    check(f"X the finish job answers the wait job's {st} on the PR", f"success:{st})" in FIN)
check("X the finish job answers every Claude verdict and failure",
      all(x in FIN for x in ("success:unavailable)", "success:APPROVE)", "success:REQUEST_CHANGES)", "success:none)", "*) fallback")))
check("X the finish job runs on a stop too", "needs.wait.outputs.state != 'stop'" not in job("finish", CLL))
check("X the route's ignored labels are said on the PR (B4 included: an unread timeline is a note)",
      "cr_notice route" in ROUTE and "the timeline is unread, so no label is trusted" in ROUTE_JQ)
# v5.20.1: every skip= path of the codex job's guard leaves the one review-status:codex comment, deduplicated per head.
GSTEP = REVIEW[REVIEW.index("      - name: Check the container, the request, the head and any standing verdict\n"):]
GSTEP = GSTEP[:GSTEP.index("\n      - ", 10)]
SKIPS = sorted(set(re.findall(r'skip=([a-z-]+)" >> "\$GITHUB_OUTPUT"', GSTEP)))
check(f"X the codex guard's skip= paths are enumerated ({', '.join(SKIPS)})",
      {"not-ready", "stale", "reviewed", "draft", "unrequested", "label", "closed", "claimed"} <= set(SKIPS))
for x in SKIPS:
    r = subprocess.run(["bash", "-c", ENV["CR_SKIP_SH"] + f'\nskip_cause {x}'], capture_output=True, text=True, env={**os.environ, "REVIEWER": REV})
    check(f"X skip={x}: skip_cause says what happened and what unblocks it",
          r.returncode == 0 and f"(skip={x}):" in r.stdout and "without a review" not in r.stdout, r.stdout + r.stderr)
# v5.20.3: the status comment is the API-only review-status job's, never the review job's (which checks out the head).
STATUS = job("review-status")
STATUS_RUN = run_block(STATUS)
check("X the status job runs on any result of the review job with a skip=, or a failed or cancelled review before Codex ran",
      bool(STATUS_RUN) and "    needs: review\n" in STATUS and "      always()\n" in STATUS
      and "needs.review.outputs.skip != ''" in STATUS and "needs.review.result == 'cancelled'" in STATUS
      and "needs.review.result == 'failure'" in STATUS and "needs.review.outputs.codex_ran != 'true'" in STATUS
      and "GUARD_SKIP: ${{ needs.review.outputs.skip }}" in STATUS and "GUARD_OUTCOME: ${{ needs.review.outputs.guard }}" in STATUS
      and "guard: ${{ steps.guard.outcome }}" in REVIEW and "cr_notice codex " in STATUS_RUN and 'eval "$CR_SKIP_SH"' in STATUS_RUN)
check("X the review job writes no status comment, and both gates and the status job take skip_cause from CR_SKIP_SH",
      "cr_notice codex" not in REVIEW and WF.count('eval "$CR_SKIP_SH"') == 3 and WF.count("skip_cause() {") == 1)
CN = "<!-- review-status:codex -->"


def status(skip, outcome="success", comments=(), result="success"):
    rt = {"GET /issues/9/comments?per_page=100&page=1": [200, list(comments)], "POST /": [201, {}], "PATCH /": [200, {}]}
    rc, log, _, calls = run(STATUS_RUN, rt, {"GUARD_SKIP": skip, "GUARD_OUTCOME": outcome, "PR_NUM": "9", "EVENT_SHA": SHA, "REVIEWER": REV,
                                             "REVIEW_RESULT": result, "RUN_URL": "u", "RUNNER_TEMP": tempfile.gettempdir()})
    return rc, log, [c for c in calls if c["m"] != "GET"]


for x in SKIPS:
    rc, log, w = status(x, "failure" if x in ("needs-owner", "retargeted", "round-limit", "ci-pending", "ci-not-green") else "success")
    b = json.loads(w[0]["d"])["body"] if w and w[0]["d"] else ""
    check(f"X skip={x}: one status comment on the PR names the head and the cause",
          rc == 0 and len(w) == 1 and w[0]["m"] == "POST" and b.startswith(CN + "\n") and SHA in b and f"skip={x}" in b, log[-300:] + str(w))
rc, log, w = status("not-ready")
b = json.loads(w[0]["d"])["body"] if w else ""
rc, log, w2 = status("not-ready", comments=[{"id": 41, "user": {"login": "github-actions[bot]"}, "body": b}])
check("X the same skip on the same head is not written again (deduplicated per head)", rc == 0 and len(w) == 1 and w2 == [], str(w) + str(w2))
rc, log, w3 = status("stale", comments=[{"id": 41, "user": {"login": "github-actions[bot]"}, "body": b}])
check("X another skip edits the one status comment in place", [(c["m"], c["p"]) for c in w3] == [("PATCH", "/issues/comments/41")], str(w3))
rc, log, w4 = status("same-patch", "success")
check("X a carried approval of the same patch is said as an approval, not a rejection",
      w4 and "carried its approval" in json.loads(w4[0]["d"])["body"], str(w4))

# ---- P: v5.20.2 / v1.3.2, a pull request comment needs pull-requests: write ---------------
# trusted-imx95 #748 run 48452252574: the norunner token (Issues: write, PullRequests: read) got HTTP 403 on
# POST /issues/748/comments; the marker failed, nothing was dispatched, and no status comment reached the PR.


def perms(text):
    m = re.search(r"\n    permissions:\n((?:      [a-z-]+: [a-z]+.*\n)+)", text)
    return {l.split(":")[0].strip(): l.split(":")[1].split()[0] for l in m.group(1).splitlines()} if m else {}


for name, text in (("runner", RUNNER), ("norunner", NORUNNER), ("code-review-claude.yml finish", job("finish", CLL))):
    pm = perms(text)
    check(f"P the {name} job comments on the pull request with pull-requests: write, and holds no issues: write",
          pm.get("pull-requests") == "write" and "issues" not in pm and pm.get("contents", "read") == "read", str(pm))
    check(f"P the {name} job checks out nothing (a write token never meets PR code)", "actions/checkout" not in text and "git " not in run_block(text).replace("github", ""))
pm = perms(STATUS)
check("P the codex status comment is posted by a job that never checks out code, with pull-requests: write alone",
      pm == {"pull-requests": "write"} and "actions/checkout" not in STATUS and "uses:" not in STATUS, str(pm))
pm = perms(REVIEW)
check("P the review job, which checks out the head, holds no scope that can comment (no issues: or pull-requests: write)",
      "uses: actions/checkout@" in REVIEW and pm.get("issues") is None and pm.get("pull-requests") == "read"
      and all(v != "write" for k, v in pm.items() if k not in ("actions", "statuses")), str(pm))  # statuses: the Code Review status
for res in ("failure", "cancelled"):
    rc, log, w = status("", "", result=res)
    b = json.loads(w[0]["d"])["body"] if w and w[0]["d"] else ""
    check(f"P a {res} review job with no skip= still leaves the status comment, naming the result and the run",
          rc == 0 and len(w) == 1 and b.startswith("<!-- review-status:codex -->\n") and f"ended {res} before Codex ran" in b and "(u)" in b, log[-300:] + str(w))
rc, log, w = status("needs-owner", "failure", result="failure")
check("P a failed review job with a skip= says the skip's cause", w and "skip=needs-owner" in json.loads(w[0]["d"])["body"], log[-300:])
DENIED = {"POST /issues/9/comments": [403, {"message": "Resource not accessible by integration"}]}
with tempfile.TemporaryDirectory() as _d:
    _sum = os.path.join(_d, "summary")
    open(_sum, "w").close()
    rc, log, p, notes = norunner(extra=DENIED, env_extra={"GITHUB_STEP_SUMMARY": _sum})
    summary = open(_sum).read()
check("P a marker the token may not post: red, nothing dispatched, the HTTP status and what the token lacks",
      rc == 3 and not any(c["p"].endswith("/dispatches") for c in p)
      and "cannot post the Claude-route marker on PR 9: HTTP 403 (Resource not accessible by integration)" in log
      and "needs pull-requests: write" in log, log[-600:])
check("P the same reason is the check run's summary line, with the status comment's own failure",
      "cannot post the Claude-route marker on PR 9: HTTP 403" in summary
      and "Not written on the pull request: HTTP 403: the job's token needs pull-requests: write" in summary, summary)
check("P cr_notice says, as a warning, a status comment it could not write", "::warning::the review status comment on PR 9 was not written" in log
      and "answered HTTP 403" in log, log[-400:])
rc, log, p, notes = norunner(extra={"POST /issues/9/comments": [502, {"message": "Bad Gateway"}]})
check("P a marker post that fails otherwise names its status and says to add code-review again",
      rc == 3 and "HTTP 502 (Bad Gateway)" in log and "add code-review again" in log and not any(c["p"].endswith("/dispatches") for c in p), log[-400:])
rc, log, p, notes = norunner(action="labeled", label="review:claude")
check("P a review:claude label on an event that starts no round: said on the PR, nothing dispatched",
      rc == 3 and not p and notes and "reviewer set to Claude; add code-review or mark ready to start a round" in notes[-1], log[-400:] + str(notes))
rc, log, p, notes = norunner(action="labeled", label="effort:high")
check("P another label starts no round, and says so as before", rc == 3 and not p and notes and "starts no review round" in notes[-1], log[-300:])
check("P code-review-claude.yml's finish job still answers a comment it cannot post", 'could not post the comment $1 on PR $PR_NUM' in FIN)

# ---- T: v1.3.3, the two trust lists may come from variables ----------------------------
# A repository whose public-text gate keeps logins out of tracked files sets the two lists from its variables;
# the wait step read literals only and refused it ("has no TRUSTED_AUTHORS"). Carried from #254.
LIT = {k: env_str(k) for k in ("TRUSTED_AUTHORS", "REVIEW_LABELERS")}


def from_vars(keys, expr="${{{{ vars.{k} }}}}"):
    t = WF
    for k in keys:
        t, n = re.subn(rf"^  {k}: .*$", lambda _m, k=k: f"  {k}: " + expr.format(k=k), t, count=1, flags=re.M)
        check(f"T the fixture sets {k} in the workflow env", n == 1)
    return {"GET /contents/.github/workflows/code-review.yml": [200, {"content": __import__("base64").b64encode(t.encode()).decode()}]}


VARS = {"VARS_TRUSTED_AUTHORS": LIT["TRUSTED_AUTHORS"], "VARS_REVIEW_LABELERS": LIT["REVIEW_LABELERS"]}
o, log = wait([mk()], labels=LABS, events=EVS, extra=from_vars(LIT), env=VARS)
check("T both lists from their variables: the route is recomputed as from the literals",
      (o.get("state"), o.get("model"), o.get("effort"), o.get("account")) == ("review", "claude-sonnet-5-6", "high", "token-5"),
      str(o) + log[-400:])
o, log = wait([mk()], labels=LABS, events=EVS, extra=from_vars(["REVIEW_LABELERS"]),
              env={"VARS_REVIEW_LABELERS": f"{MALLORY}:1:User", "REVIEW_DEFAULT": "claude"})
check("T the variable is the list the route reads: a labeller only the literal named is not trusted",
      o.get("state") == "review" and o.get("model") == "claude-opus-5-6" and o.get("account") == "-", str(o) + log[-400:])
o, log = wait([mk()], labels=LABS, events=EVS, extra=from_vars(["REVIEW_LABELERS"]),
              env={"VARS_REVIEW_LABELERS": f"{MALLORY}:1:User"})
check("T ... and with REVIEW_DEFAULT unset the untrusted review:claude label starts no Claude round",
      o.get("state") == "stop" and "the review route chooses codex" in o.get("why", ""), str(o) + log[-400:])
for k in LIT:
    o, log = wait([mk()], labels=LABS, events=EVS, extra=from_vars(LIT), env=dict(VARS, **{"VARS_" + k: ""}))
    check(f"T {k} from an empty variable fails closed (the step's own env literal is never read)",
          o.get("state") == "unavailable" and f"takes {k} from vars.{k}, which is empty" in o.get("why", ""), str(o))
o, log = wait([mk()], extra=from_vars(["TRUSTED_AUTHORS"], "${{{{ vars.{k} || '.*' }}}}"), env=VARS)
check("T any other expression is refused as before", o.get("state") == "unavailable"
      and "has no TRUSTED_AUTHORS" in o.get("why", ""), str(o))
for k, val in (("CLAUDE_DEEP_MODEL", "claude-haiku-4-5"), ("TENANT_APPROVER_ID", "1")):
    o, log = wait([mk()], extra=from_vars([k]), env=dict(VARS, **{"VARS_" + k: val}))
    check(f"T {k} from a variable is still refused (only the two trust lists; N1)",
          o.get("state") == "unavailable" and f"has no {k}" in o.get("why", ""), str(o))
check("T the wait step passes exactly the two trust-list variables, and no CLAUDE_DEEP_MODEL variable",
      WJ.count("          VARS_TRUSTED_AUTHORS: ${{ vars.TRUSTED_AUTHORS }}\n") == 1
      and WJ.count("          VARS_REVIEW_LABELERS: ${{ vars.REVIEW_LABELERS }}\n") == 1
      and len(re.findall(r"\bVARS_[A-Z_]+:", CLL)) == 2 and "vars.CLAUDE_DEEP_MODEL" not in CLL)
check("T the key list keeps CLAUDE_DEEP_MODEL and CR_FALLBACK_SH",
      re.search(r"for k in [^;]*\bCLAUDE_DEEP_MODEL\b[^;]*\bCR_FALLBACK_SH\b[^;]*; do", WAIT) is not None)

# ---- E: v5.20.5, the codex job only on a round or carry event ------------------------------
def expr(jobtext, key):
    m = re.search(rf"^    {key}: >-\n((?:^      .*\n)+)", jobtext, re.M)
    t = " ".join(l.strip() for l in m.group(1).splitlines()) if m else ""
    return t[3:-2].strip() if t.startswith("${{") else t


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
        elif nxt == "(" and k in ("always", "cancelled", "contains", "startsWith"): out.append(f"F_{k}")
        else: out.append(repr(look(k)))
    return eval("".join(out), {"F_always": lambda: True, "F_cancelled": lambda: False,
                               "F_contains": lambda a, b: b in a, "F_startsWith": lambda a, b: str(a).startswith(b)})


GATE = job("gate")
E_EXPR = {k: expr(j, f) for k, j, f in (("review_if", REVIEW, "if"), ("review_name", REVIEW, "name"), ("scope_if", job("scope"), "if"),
                                        ("gate_if", GATE, "if"), ("gate_name", GATE, "name"))}
check("E the review and gate conditions and names are read", all(E_EXPR.values()), str(E_EXPR))


def e_ctx(action, label="", server="https://github.com", route="codex", same=True, labels=("code-review", "task:ready")):
    return {"github": {"server_url": server, "event_name": "pull_request_target", "repository": "o/r",
                       "event": {"action": action, "label": {"name": label},
                                 "pull_request": {"draft": False, "state": "open", "labels": [{"name": n} for n in labels],
                                                  "head": {"repo": {"full_name": "o/r" if same else "x/r"}}}}},
            "needs": {"runner": {"outputs": {"route": route}}, "review": {"result": "skipped"},
                      "scope": {"result": "success", "outputs": {"code": "true", "trusted": "true", "skip": "", "row": "true"}}}}


def e_jobs(ctx):
    """The jobs the event runs and the check name each carries."""
    ran = {}
    if gh_eval(E_EXPR["review_if"], ctx):
        ran["review"] = gh_eval(E_EXPR["review_name"], ctx)
    if gh_eval(E_EXPR["gate_if"], ctx):
        ran["gate"] = gh_eval(E_EXPR["gate_name"], ctx)
    if gh_eval(E_EXPR["scope_if"], ctx) != ("gate" in ran):
        ran["scope runs apart from the gate"] = True
    return ran


# v5.26.0: an open and a reopen too.
ROUND = [("opened", ""), ("reopened", ""), ("ready_for_review", ""), ("synchronize", ""), ("labeled", "code-review"), ("unlabeled", "needs-owner")]
OTHER = [("labeled", "task:ready"), ("labeled", "effort:high"), ("labeled", "model:x"),
         ("labeled", "agent:opencode"), ("labeled", "ci:full"), ("labeled", "needs-owner"), ("unlabeled", "code-review"),
         ("unlabeled", "task:in-progress"), ("unlabeled", "ci:full")]
for a, l in ROUND:
    got = e_jobs(e_ctx(a, l))
    check(f"E {a} {l or '-'}: the codex job runs as `Code Review (codex)`, the hosted gate does not",
          got == {"review": "Code Review (codex)"}, str(got))
for a, l in OTHER:
    got = e_jobs(e_ctx(a, l))
    check(f"E {a} {l or '-'}: only the hosted scope job and gate run, the gate as `Code Review (codex)`; no codex job",
          got == {"gate": "Code Review (codex)"}, str(got))
for a, l in ROUND + OTHER:
    got = e_jobs(e_ctx(a, l, route="claude"))
    check(f"E claude route, {a} {l or '-'}: the gate alone, as before", got == {"gate": "Code Review (codex)"}, str(got))
    got = e_jobs(e_ctx(a, l, same=False))
    check(f"E a fork's head, {a} {l or '-'}: the gate alone, as before", got == {"gate": "Code Review (codex)"}, str(got))
# LOCAL (go-quicraft): this repo names the hosted runner; the template's server-conditional expression is refused by ci_runners_test.go.
check("E the gate runs on GitHub's hosted runner", "runs-on: ubuntu-latest" in GATE)
check("E Gitea: the gate still runs on every event", all("gate" in e_jobs(e_ctx(a, l, server="https://gitea.example")) for a, l in ROUND + OTHER))
check("E Gitea: a labeled ci:full still runs no codex job, a labeled task:ready still may",
      "review" not in e_jobs(e_ctx("labeled", "ci:full", server="https://gitea.example"))
      and "review" in e_jobs(e_ctx("labeled", "task:ready", server="https://gitea.example")))
_rr = re.search(r'case "\$REVIEW_RESULT" in\n((?:            [^\n]*\n)+?)          esac', GATE)
check("E the gate's step is unchanged: a skipped review job still reads the standing verdict (only failure and cancelled refuse)",
      _rr is not None and re.findall(r"^            ([a-z|]+)\)", _rr.group(1), re.M) == ["failure", "cancelled"], _rr and _rr.group(1))

# ---- W: wiring and documentation ----------------------------------------------------------
check("W code-review.yml is v5.21.0 or later", re.match(r"# code-review-template: v5\.(21\.[0-9]+|(2[2-9]|[3-9][0-9])\.[0-9]+) ", WF) is not None, WF[:40])
CV = r"v1\.(3\.([6-9]|[1-9][0-9])|([4-9]|[1-9][0-9])\.[0-9]+)"  # v1.3.6 or later
check("W code-review-claude.yml is v1.3.6 or later", re.match(r"# code-review-claude-template: " + CV + " ", CLL) is not None, CLL[:40])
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
check("W the runner job's one write scope is pull-requests: write, for the route step's notice (v5.20.2)",
      RUNNER.split("outputs:", 1)[0].count(": write") == 1 and "issues: write" not in RUNNER)
size = len(WF.encode())
# The central template is held to 450,000 bytes so that a repository's local
# lines fit under the 480,000-byte ceiling (workflow-size-tests.py). A
# repository's copy already carries those lines, so it is held to the ceiling.
if HANDBOOK:
    check(f"W the template leaves room for a repository's local lines: {size} bytes, at most 450,000 (480,000 is the ceiling)",
          size <= 450_000)
else:
    check(f"W the repository's copy, with its local lines, is under the ceiling: {size} bytes, at most 480,000",
          size <= 480_000)
check("W the changelog beside the workflow has the v5.21.0 entry, after any later ones, then v5.20.8, v5.20.7, v5.20.6, v5.20.5, v5.20.4, v5.20.3, v5.20.2, v5.20.1 and v5.20.0",
      re.match(r"# v5\.(21\.[0-9]+|(2[2-9]|[3-9][0-9])\.[0-9]+) ", CHANGELOG.split("```text\n", 1)[-1]) is not None and "\n# v5.21.0 " in "\n" + CHANGELOG.split("```text\n", 1)[-1]
      and "\n# v5.20.8 " in CHANGELOG and CHANGELOG.index("# v5.21.0 ") < CHANGELOG.index("\n# v5.20.8 ") and "\n# v5.20.7 " in CHANGELOG and "\n# v5.20.6 " in CHANGELOG and "\n# v5.20.5 " in CHANGELOG and "\n# v5.20.4 " in CHANGELOG and "\n# v5.20.3 " in CHANGELOG and "\n# v5.20.2 " in CHANGELOG and "\n# v5.20.1 " in CHANGELOG and "\n# v5.20.0 " in CHANGELOG)
if HANDBOOK:
    root = HERE.parents[3]
    rd = (HERE.parent / "README.md").read_text()
    check("W the README rows are v5.21.0 or later and v1.3.6 or later and it has the routing section",
          re.search(r"\| `code-review\.yml` \| v5\.(21\.[0-9]+|(2[2-9]|[3-9][0-9])\.[0-9]+) \|", rd) is not None and re.search(r"\| `code-review-claude\.yml` \| " + CV + r" \|", rd) is not None
          and "\n## Review routing\n" in rd and "CHANGELOG-code-review.md" in rd, "")
    check("V N6 the README's executor section requires runs of code-review-claude.yml on the default branch only",
          "(N6) the executor accepts a request only when its `run_id` is a run of" in rd)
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
