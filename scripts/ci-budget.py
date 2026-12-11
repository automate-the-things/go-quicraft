#!/usr/bin/env python3
"""ci-budget.py v1.3: the CI time budget of one repository (ci-budget-template v1.3).
v1.3 (ci-template v1.86.0): a run that selected affected packages reports
both numbers, the selection (tests N of M packages) beside the critical path,
and says that the merge queue runs every package. Read from the `ci-scope`
annotations of the Lint and Devcontainer image jobs (checks: read); a reply
it cannot read leaves the line out and never changes the verdict.

A pull request's CI completes in under 30 minutes. What a repository controls,
and what this check enforces, is the run's critical path without waits: the
longest chain through the workflow's `needs:` graph, summing each job's run
time only (started_at to completed_at), as if every job started the moment
the jobs it needs finished. Runner wait is the fleet's, not the repository's:
the wall time and every job's wait are measured and reported beside it, and
never fail the budget. Software convention: handbook
software/conventions/ci-standard.md §13 and ci-strategy.md §1.

For one run, or for the newest N successful runs of the workflow per event,
it reads the Actions API (the run, its jobs and their steps), rebuilds the
`needs:` graph from the workflow file at the run's own commit, and reports:

  - the critical path without waits, job by job, against the budget (hard);
  - the wall time (start to the last job's end) and each job's runner wait
    (created_at to started_at), against the targets Infrastructure owns;
  - the three longest jobs and each one's slowest steps;
  - every job over the job limit, the next things to split, and the one job
    on the critical path to split first.

Exit status: 0 within the budget (or an event the budget does not cover:
schedule, dispatch), 1 over the hard limit, 2 could not measure. A run it
cannot describe (an API error, a job with no times, a job name that maps to
no workflow job, a `needs:` it cannot read) is never a pass: it is exit 2,
and the reason is printed. Any unexpected error is exit 2 as well.

The workflow file and the job names are data from the run's commit, which
may be a fork's pull request: they are parsed here (a YAML subset: job ids,
`name:`, `needs:` and `uses:`), never executed, and nothing here checks out
or runs the repository's code.

Usage:
  ci-budget.py --repo OWNER/NAME --run RUN_ID [options]
  ci-budget.py --repo OWNER/NAME --last N [--event pull_request --event merge_group] [options]

Options:
  --minutes M        the hard limit on the critical path (default 30;
                     the workflow passes CI_BUDGET_MINUTES)
  --job-minutes M    a job over this is named as the next thing to split (20)
  --wait-minutes M   a job waiting longer is reported for Infrastructure (10)
  --wall-minutes M   a wall over this is reported for Infrastructure (the
                     budget, by default)
  --mode MODE        report (default) or enforce: the check conclusion over
                     the limit, neutral or failure (CI_BUDGET_MODE)
  --workflow FILE    the workflow file for --last (default ci.yml)
  --format F         stdout as a markdown table (default) or json
  --json FILE        also write the JSON there
  --markdown FILE    also write the table there
  --fixtures FILE    answer API paths from a JSON map (tests); no network

The API token is GITHUB_TOKEN or GH_TOKEN (actions: read and contents: read
suffice), the API root GITHUB_API_URL (default https://api.github.com).
"""
import argparse
import datetime
import json
import os
import re
import statistics
import sys
import urllib.error
import urllib.parse
import urllib.request

VERSION = 1
EXIT_WITHIN, EXIT_OVER, EXIT_UNMEASURABLE = 0, 1, 2
# The events the budget covers: the pull request run, the merge queue run and
# the push to the default branch. Others (schedule, dispatch) are reported.
BUDGETED = ("pull_request", "merge_group", "push")
CHECK_NAME = "CI Budget"
TEXT_CAP = 20000


class Unmeasurable(Exception):
    """The run cannot be described; the reason is the message."""


# ---- the API -----------------------------------------------------------------

class Api:
    """GET against the GitHub REST API with the job's token; no writes."""

    def __init__(self, root, token):
        self.root = root.rstrip("/")
        self.token = token

    def _get(self, url, accept):
        req = urllib.request.Request(url, headers={
            "Accept": accept,
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "ci-budget",
            **({"Authorization": "Bearer " + self.token} if self.token else {}),
        })
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.read().decode("utf-8"), resp.headers.get("Link", "")
        except urllib.error.HTTPError as e:
            raise Unmeasurable(f"API {e.code} on {url.split('?')[0]}") from None
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            raise Unmeasurable(f"API unreachable: {e}") from None

    def json(self, path):
        url = f"{self.root}/{path}"
        body, link = self._get(url, "application/vnd.github+json")
        data = json.loads(body)
        # The jobs list pages: follow rel="next" and join the pages' jobs.
        while isinstance(data, dict) and "jobs" in data:
            m = re.search(r'<([^>]+)>;\s*rel="next"', link)
            if not m:
                break
            body, link = self._get(m.group(1), "application/vnd.github+json")
            data["jobs"].extend(json.loads(body).get("jobs", []))
        return data

    def raw(self, path):
        return self._get(f"{self.root}/{path}", "application/vnd.github.raw")[0]


class FixtureApi:
    """The API answered from a JSON map of path to response; a path the map
    lacks is an API error, as a 404 would be. A string answer to json() is
    parsed; raw() returns its string."""

    def __init__(self, path):
        with open(path, encoding="utf-8") as f:
            self.answers = json.load(f)

    def _answer(self, path):
        if path not in self.answers:
            raise Unmeasurable(f"API 404 on {path.split('?')[0]}")
        return self.answers[path]

    def json(self, path):
        a = self._answer(path)
        return json.loads(a) if isinstance(a, str) else a

    def raw(self, path):
        a = self._answer(path)
        if not isinstance(a, str):
            raise Unmeasurable(f"API answered {path.split('?')[0]} with no file")
        return a


def jobs_path(repo, run_id):
    return f"repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100"


def run_path(repo, run_id):
    return f"repos/{repo}/actions/runs/{run_id}"


def contents_path(repo, path, ref):
    return f"repos/{repo}/contents/{urllib.parse.quote(path)}?ref={ref}"


def runs_path(repo, workflow, event, n):
    return f"repos/{repo}/actions/workflows/{workflow}/runs?event={event}&status=success&per_page={n}"


# ---- the workflow file: job ids, names, needs ---------------------------------

_KEY = re.compile(r"""^(?:"([^"]*)"|'([^']*)'|([^\s"'#:][^:#]*?)):(?:\s+(.*))?$""")


def _indent(line):
    return len(line) - len(line.lstrip(" "))


def _scalar(text, where):
    """One YAML scalar from a value text, its trailing comment dropped."""
    t = text.strip()
    if not t:
        return ""
    if t[0] in "&*!":
        raise Unmeasurable(f"workflow: {where} uses an anchor, alias or tag, which this check does not read")
    if t[0] == '"':
        out, i = [], 1
        while i < len(t):
            c = t[i]
            if c == "\\" and i + 1 < len(t):
                out.append({"n": "\n", "t": "\t", '"': '"', "\\": "\\"}.get(t[i + 1], t[i + 1]))
                i += 2
                continue
            if c == '"':
                rest = t[i + 1:].strip()
                if rest and not rest.startswith("#"):
                    raise Unmeasurable(f"workflow: {where} has text after a quoted value")
                return "".join(out)
            out.append(c)
            i += 1
        raise Unmeasurable(f"workflow: {where} has an unterminated quote")
    if t[0] == "'":
        out, i = [], 1
        while i < len(t):
            if t[i] == "'":
                if t[i + 1:i + 2] == "'":
                    out.append("'")
                    i += 2
                    continue
                rest = t[i + 1:].strip()
                if rest and not rest.startswith("#"):
                    raise Unmeasurable(f"workflow: {where} has text after a quoted value")
                return "".join(out)
            out.append(t[i])
            i += 1
        raise Unmeasurable(f"workflow: {where} has an unterminated quote")
    m = re.search(r"\s#", t)
    return (t[:m.start()] if m else t).strip()


def _flow_list(text, where):
    """The items of a flow sequence `[a, "b", 'c']`."""
    inner = text.strip()
    if not (inner.startswith("[") and inner.endswith("]")):
        raise Unmeasurable(f"workflow: {where} is not a list")
    inner = inner[1:-1]
    items, cur, q = [], "", None
    for c in inner:
        if q:
            cur += c
            if c == q:
                q = None
        elif c in "\"'" and not cur.strip():
            q = c
            cur += c
        elif c == ",":
            items.append(cur)
            cur = ""
        elif c in "[]{}":
            raise Unmeasurable(f"workflow: {where} nests a collection")
        else:
            cur += c
    items.append(cur)
    return [s for s in (_scalar(i, where) for i in items) if s]


def _strip_flow_comment(line):
    """A continuation line of a flow list, its comment dropped."""
    m = re.search(r"(^|\s)#", line)
    return line[:m.start()] if m else line


def parse_workflow(text):
    """{job id: {"name": str or None, "needs": [ids], "call": bool}} from a
    workflow file. Reads the top-level `jobs:` mapping and, in each job, the
    keys at the job's own indent; everything deeper (steps, run blocks) is
    skipped. Raises Unmeasurable on a shape it cannot read."""
    lines = [ln.rstrip() for ln in text.replace("\t", "    ").splitlines()]
    n = len(lines)

    def blank(i):
        s = lines[i].strip()
        return not s or s.startswith("#") or s in ("---", "...")

    start = None
    for i in range(n):
        if not blank(i) and _indent(lines[i]) == 0:
            m = _KEY.match(lines[i])
            if m and (m.group(1) or m.group(2) or m.group(3) or "").strip() == "jobs":
                if m.group(4) and not m.group(4).strip().startswith("#"):
                    raise Unmeasurable("workflow: `jobs:` is not a block mapping")
                start = i + 1
                break
    if start is None:
        raise Unmeasurable("workflow: no top-level `jobs:`")
    jobs, job_indent, cur, prop_indent = {}, None, None, None
    i = start
    while i < n:
        if blank(i):
            i += 1
            continue
        line = lines[i]
        ind = _indent(line)
        if ind == 0:
            break
        if job_indent is None:
            job_indent = ind
        if ind < job_indent:
            raise Unmeasurable(f"workflow: line {i + 1} is outdented inside `jobs:`")
        if ind == job_indent:
            m = _KEY.match(line.strip())
            if not m or (m.group(4) and not m.group(4).strip().startswith("#")):
                raise Unmeasurable(f"workflow: line {i + 1} is not a job id with a block mapping")
            cur = (m.group(1) or m.group(2) or m.group(3)).strip()
            jobs[cur] = {"name": None, "needs": [], "call": False}
            prop_indent = None
            i += 1
            continue
        if prop_indent is None:
            prop_indent = ind
        if ind != prop_indent:
            i += 1
            continue
        m = _KEY.match(line.strip())
        if not m:
            i += 1
            continue
        key = (m.group(1) or m.group(2) or m.group(3)).strip()
        value = m.group(4) or ""
        where = f"`{cur}.{key}` (line {i + 1})"
        if key == "uses":
            jobs[cur]["call"] = True
        elif key == "name":
            v = value.strip()
            if v[:1] in ("|", ">"):
                parts, i = [], i + 1
                while i < n and (blank(i) or _indent(lines[i]) > prop_indent):
                    if lines[i].strip():
                        parts.append(lines[i].strip())
                    i += 1
                jobs[cur]["name"] = " ".join(parts)
                continue
            jobs[cur]["name"] = _scalar(v, where)
        elif key == "needs":
            v = _scalar(value, where) if not value.strip().startswith("[") else value.strip()
            if v.startswith("["):
                buf = _strip_flow_comment(v).strip()
                while buf.count("[") > buf.count("]"):
                    i += 1
                    if i >= n:
                        raise Unmeasurable(f"workflow: {where} never closes its list")
                    buf += " " + _strip_flow_comment(lines[i]).strip()
                jobs[cur]["needs"] = _flow_list(buf, where)
            elif v:
                jobs[cur]["needs"] = [v]
            else:
                items, j = [], i + 1
                while j < n:
                    if blank(j):
                        j += 1
                        continue
                    s = lines[j].strip()
                    if _indent(lines[j]) >= prop_indent and (s == "-" or s.startswith("- ")):
                        items.append(_scalar(s[1:], where))
                        j += 1
                        continue
                    break
                if not items:
                    raise Unmeasurable(f"workflow: {where} is empty")
                jobs[cur]["needs"] = items
                i = j
                continue
        i += 1
    if not jobs:
        raise Unmeasurable("workflow: `jobs:` holds no job")
    for k, j in jobs.items():
        for d in j["needs"]:
            if d not in jobs:
                raise Unmeasurable(f"workflow: `{k}` needs `{d}`, which is not a job")
    return jobs


# ---- mapping the API's job names to workflow job ids --------------------------

def _matchers(jobs):
    out = []
    for jid, j in jobs.items():
        tmpl = j["name"] if j["name"] else jid
        parts = re.split(r"\$\{\{.*?\}\}", tmpl, flags=re.S)
        body = ".*".join(re.escape(p) for p in parts)
        literal = sum(len(p) for p in parts)
        # A matrix leg is "<name> (<values>)" when the name has no matrix
        # expression; a job of a reusable workflow is "<caller> / <job>".
        own = re.compile("^" + body + r"(?: \(.*\))?$", re.S)
        called = re.compile("^" + body + r"(?: \(.*\))? / .+$", re.S) if j["call"] else None
        out.append((jid, own, called, literal))
    return out


def map_jobs(api_jobs, jobs):
    """{api job index: workflow job id}; Unmeasurable when a name maps to no
    job, or to two jobs equally well."""
    ms = _matchers(jobs)
    mapped, unmapped = {}, []
    for idx, aj in enumerate(api_jobs):
        name = aj.get("name") or ""
        hits = []
        for jid, own, called, literal in ms:
            if own.match(name) or (called is not None and called.match(name)):
                hits.append((literal, jid))
        if not hits:
            unmapped.append(name)
            continue
        hits.sort(reverse=True)
        if len(hits) > 1 and hits[0][0] == hits[1][0]:
            raise Unmeasurable(f"job `{name}` matches workflow jobs `{hits[0][1]}` and `{hits[1][1]}` equally")
        mapped[idx] = hits[0][1]
    if unmapped:
        raise Unmeasurable("jobs that match no workflow job: " + ", ".join(f"`{u}`" for u in unmapped[:5]))
    return mapped


# ---- measuring one run ----------------------------------------------------------

def _t(s):
    if not s:
        return None
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))


def _min(a, b):
    return max(0.0, (b - a).total_seconds() / 60.0)


def _r(x):
    return None if x is None else round(x, 1)


def measure_run(api, repo, run_id, limits):
    """The budget record of one run; raises Unmeasurable."""
    run = api.json(run_path(repo, run_id))
    if not isinstance(run, dict) or "id" not in run:
        raise Unmeasurable(f"run {run_id}: the API returned no run")
    if run.get("status") != "completed":
        raise Unmeasurable(f"run {run_id} is {run.get('status')}, not completed")
    path = (run.get("path") or "").split("@", 1)[0]
    sha = run.get("head_sha")
    if not path or not sha:
        raise Unmeasurable(f"run {run_id}: the API gives no workflow path or head commit")
    jobs = parse_workflow(api.raw(contents_path(repo, path, sha)))
    data = api.json(jobs_path(repo, run_id))
    api_jobs = data.get("jobs") if isinstance(data, dict) else None
    if not api_jobs:
        raise Unmeasurable(f"run {run_id}: the API lists no job")
    if isinstance(data.get("total_count"), int) and data["total_count"] > len(api_jobs):
        raise Unmeasurable(f"run {run_id}: {len(api_jobs)} of {data['total_count']} jobs read")
    attempt = run.get("run_attempt") or 1

    recs = []
    for aj in api_jobs:
        name = aj.get("name") or ""
        if aj.get("status") != "completed":
            raise Unmeasurable(f"job `{name}` is {aj.get('status')}, not completed")
        created, started, done = _t(aj.get("created_at")), _t(aj.get("started_at")), _t(aj.get("completed_at"))
        skipped = aj.get("conclusion") == "skipped"
        if not skipped and (started is None or done is None):
            raise Unmeasurable(f"job `{name}` ran but the API gives no start or end time")
        recs.append({
            "name": name,
            "skipped": skipped,
            "attempt": aj.get("run_attempt") or attempt,
            "run": 0.0 if skipped or started is None or done is None else _min(started, done),
            "wait": 0.0 if skipped or created is None or started is None else _min(created, started),
            "done": done if not skipped else None,
            "steps": aj.get("steps") or [],
        })
    mapping = map_jobs(api_jobs, jobs)
    for idx, jid in mapping.items():
        recs[idx]["job"] = jid

    # The critical path without waits: each job id weighs its longest
    # instance (a matrix leg, a reusable workflow's job); a skipped or
    # absent job weighs nothing but still links its needs.
    weight, leg = {}, {}
    for r in recs:
        if r["run"] > weight.get(r["job"], -1.0):
            weight[r["job"]], leg[r["job"]] = r["run"], r
    memo, onstack = {}, set()

    def finish(jid):
        if jid in memo:
            return memo[jid]
        if jid in onstack:
            raise Unmeasurable(f"workflow: `needs:` has a cycle through `{jid}`")
        onstack.add(jid)
        best = (0.0, [])
        for d in jobs[jid]["needs"]:
            f = finish(d)
            if f[0] > best[0]:
                best = f
        onstack.discard(jid)
        w = weight.get(jid, 0.0)
        memo[jid] = (best[0] + w, best[1] + ([jid] if w > 0 else []))
        return memo[jid]

    cp, chain = max((finish(j) for j in jobs), key=lambda x: x[0])
    path_out = [{"job": j, "name": leg[j]["name"], "minutes": _r(weight[j])} for j in chain]

    ran = [r for r in recs if not r["skipped"]]
    current = all(r["attempt"] == attempt for r in recs)
    wall, wall_note = None, None
    t0 = _t(run.get("run_started_at"))
    ends = [r["done"] for r in ran if r["done"] is not None]
    if not current:
        wall_note = "re-run of failed jobs: the wall spans attempts and is not measured"
    elif t0 is None or not ends:
        wall_note = "the API gives no run start or no job end"
    else:
        wall = _min(t0, max(ends))

    waits = sorted(ran, key=lambda r: -r["wait"])
    over_wait = [{"name": r["name"], "minutes": _r(r["wait"])} for r in waits if r["wait"] > limits["wait"]]
    longest = sorted(ran, key=lambda r: -r["run"])
    top = []
    for r in longest[:3]:
        steps = []
        for s in r["steps"]:
            a, b = _t(s.get("started_at")), _t(s.get("completed_at"))
            if a and b:
                steps.append({"name": s.get("name") or "", "minutes": _r(_min(a, b))})
        steps.sort(key=lambda s: -s["minutes"])
        top.append({"name": r["name"], "job": r["job"], "minutes": _r(r["run"]),
                    "wait_minutes": _r(r["wait"]), "steps": steps[:3]})
    split = [{"name": r["name"], "job": r["job"], "minutes": _r(r["run"])}
             for r in longest if r["run"] > limits["job"]]
    on_path = sorted(path_out, key=lambda p: -(p["minutes"] or 0))
    split_next = on_path[0] if on_path else None

    event = run.get("event") or ""
    budgeted = event in BUDGETED
    over = budgeted and cp > limits["budget"]
    wall_over = wall is not None and wall > limits["wall"]
    return {
        "repository": repo,
        "run_id": run.get("id"),
        "run_attempt": attempt,
        "event": event,
        "head_sha": sha,
        "workflow_path": path,
        "html_url": run.get("html_url"),
        "verdict": "over" if over else ("within" if budgeted else "not budgeted"),
        "exit": EXIT_OVER if over else EXIT_WITHIN,
        "reason": None,
        "critical_path_minutes": _r(cp),
        "critical_path": path_out,
        "wall_minutes": _r(wall),
        "wall_note": wall_note,
        "waits_minutes": _r(wall - cp) if wall is not None else None,
        "wait": {
            "total_minutes": _r(sum(r["wait"] for r in ran)),
            "max_minutes": _r(waits[0]["wait"]) if waits else 0.0,
            "median_minutes": _r(statistics.median(r["wait"] for r in ran)) if ran else 0.0,
            "jobs_over": over_wait,
        },
        "jobs": len(recs),
        "jobs_ran": len(ran),
        "longest_jobs": top,
        "split": split,
        "split_next": split_next,
        "infra": {"wall_over_target": wall_over, "jobs_waiting_over": len(over_wait),
                  "report": bool(wall_over or over_wait)},
        "selection": selection(api, repo, api_jobs),
    }


# The jobs that annotate ci-scope: the template's, or the name prefixes in
# CI_BUDGET_SCOPE_JOBS (comma separated) for a repository with its own.
SCOPE_JOBS = tuple(p.strip() for p in os.environ.get("CI_BUDGET_SCOPE_JOBS", "").split(",") if p.strip()) or ("Lint [", "Devcontainer image [")


def selection(api, repo, api_jobs):
    """{job name: ci-scope message} for the jobs that select (v1.3)."""
    out = {}
    for aj in api_jobs:
        name = aj.get("name") or ""
        if not name.startswith(SCOPE_JOBS) or aj.get("conclusion") == "skipped" or not aj.get("id"):
            continue
        try:
            anns = api.json(f"/repos/{repo}/check-runs/{aj['id']}/annotations?per_page=100")
        except Exception:  # the selection line is information, never the verdict
            continue
        for a in anns if isinstance(anns, list) else []:
            if a.get("title") == "ci-scope":
                out[name] = (a.get("message") or "")[:300]
    return out


def unmeasurable_record(repo, run_id, reason):
    return {"repository": repo, "run_id": run_id, "verdict": "unmeasurable",
            "exit": EXIT_UNMEASURABLE, "reason": reason}


def with_limits(rec, limits, mode):
    rec["budget_minutes"] = limits["budget"]
    rec["job_limit_minutes"] = limits["job"]
    rec["wait_limit_minutes"] = limits["wait"]
    rec["wall_target_minutes"] = limits["wall"]
    rec["mode"] = mode
    check = check_output(rec, mode)
    # The record itself, for Infrastructure's reading of the check across
    # repositories. GitHub caps summary and text at 65,535 bytes each, and
    # the check reaches the reporting job in one environment variable, which
    # Linux caps at 128 KiB: each is held to TEXT_CAP.
    text = json.dumps(rec, sort_keys=True)
    if len(text) > TEXT_CAP:
        text = json.dumps({k: rec[k] for k in rec if k not in ("longest_jobs", "split", "wait")}, sort_keys=True)
    check["summary"] = check["summary"][:TEXT_CAP]
    check["text"] = "```json\n" + text[:TEXT_CAP] + "\n```\n"
    check["name"] = CHECK_NAME
    rec["check"] = check
    return rec


# ---- the check, the table ---------------------------------------------------------

def _md(s):
    return str(s).replace("\r", " ").replace("\n", " ").replace("|", "\\|").replace("`", "'")


def _m(x):
    return "n/a" if x is None else f"{x:.1f}"


def check_output(rec, mode):
    """The `CI Budget` check run: conclusion, title and summary. Over the
    limit or unmeasurable, report mode is neutral and enforce mode fails."""
    enforce = mode == "enforce"
    v = rec["verdict"]
    if v == "unmeasurable":
        return {"conclusion": "failure" if enforce else "neutral",
                "title": "CI Budget: could not measure the run",
                "summary": f"{_md(rec['reason'])}\n\nAn unmeasurable run is not a pass ({mode} mode)."}
    b = rec["budget_minutes"]
    cp = rec["critical_path_minutes"]
    nxt = rec["split_next"]
    split = f"; split {_md(nxt['name'])} ({_m(nxt['minutes'])} min)" if nxt and v == "over" else ""
    if v == "over":
        title = f"Critical path {_m(cp)} min, over the {b:g}-min budget{split}"
        conclusion = "failure" if enforce else "neutral"
    elif v == "within":
        title = f"Critical path {_m(cp)} of {b:g} min"
        conclusion = "success"
    else:
        title = f"Critical path {_m(cp)} min ({_md(rec['event'])}: not budgeted)"
        conclusion = "neutral"
    return {"conclusion": conclusion, "title": title, "summary": markdown(rec)}


def markdown(rec):
    head = f"### CI Budget: run {rec.get('run_id')}"
    if rec["verdict"] == "unmeasurable":
        return f"{head}\n\n**Could not measure** (exit 2): {_md(rec['reason'])}\n"
    out = [f"{head} ({_md(rec['event'])}, attempt {rec['run_attempt']}, {rec.get('mode', 'report')} mode)", ""]
    out += ["| Measure | Minutes | Limit | Result |", "|---|---|---|---|"]
    v = rec["verdict"]
    out.append(f"| Critical path, no waits | {_m(rec['critical_path_minutes'])} | {rec['budget_minutes']:g} (hard) | {v} |")
    wall = rec["wall_minutes"]
    wres = "Infrastructure" if rec["infra"]["wall_over_target"] else ("n/a" if wall is None else "ok")
    out.append(f"| Wall time | {_m(wall)} | {rec['wall_target_minutes']:g} (target) | {wres} |")
    out.append(f"| Waits in the wall | {_m(rec['waits_minutes'])} | | |")
    wmax = rec["wait"]["max_minutes"]
    out.append(f"| Longest runner wait | {_m(wmax)} | {rec['wait_limit_minutes']:g} (target) | "
               f"{'Infrastructure' if rec['wait']['jobs_over'] else 'ok'} |")
    if rec["wall_note"]:
        out += ["", f"Wall: {_md(rec['wall_note'])}."]
    sel = rec.get("selection") or {}
    if sel:
        parts = []
        for name, msg in sorted(sel.items()):
            m = re.match(r"scoped tests=(\d+)/(\d+)", msg)
            parts.append(f"{_md(name)}: {m.group(1)} of {m.group(2)} packages" if m else f"{_md(name)}: every package")
        out += ["", "Affected-package selection: " + "; ".join(parts)
                + ". The merge queue runs every package with the full tag set."]
    out += ["", "Critical path: " + (" > ".join(f"{_md(p['name'])} ({_m(p['minutes'])})" for p in rec["critical_path"]) or "no job ran")]
    if rec["longest_jobs"]:
        out += ["", "| Longest jobs | Run | Wait | Slowest steps |", "|---|---|---|---|"]
        for j in rec["longest_jobs"]:
            steps = "; ".join(f"{_md(s['name'])} {_m(s['minutes'])}" for s in j["steps"])
            out.append(f"| {_md(j['name'])} | {_m(j['minutes'])} | {_m(j['wait_minutes'])} | {steps} |")
    if rec["split"]:
        out += ["", f"Over the {rec['job_limit_minutes']:g}-min job limit, the next to split: "
                + ", ".join(f"{_md(s['name'])} ({_m(s['minutes'])})" for s in rec["split"])]
    if rec["split_next"] and v == "over":
        out += ["", f"Split first: {_md(rec['split_next']['name'])} ({_m(rec['split_next']['minutes'])} min on the critical path)."]
    if rec["wait"]["jobs_over"]:
        out += ["", f"Jobs that waited over {rec['wait_limit_minutes']:g} min for a runner (Infrastructure): "
                + ", ".join(f"{_md(w['name'])} ({_m(w['minutes'])})" for w in rec["wait"]["jobs_over"][:10])]
    return "\n".join(out) + "\n"


def summary_markdown(result):
    out = [f"### CI Budget: {_md(result['repository'])}, newest {result['last']} successful runs per event", ""]
    out += ["| Event | Measured | Within | Over | Unmeasurable | Median critical path | Median wall | Consecutive within | Ready to enforce |",
            "|---|---|---|---|---|---|---|---|---|"]
    for ev, s in result["events"].items():
        out.append(f"| {ev} | {s['measured']} | {s['within']} | {s['over']} | {s['unmeasurable']} | "
                   f"{_m(s['median_critical_path'])} | {_m(s['median_wall'])} | {s['consecutive_within']} | "
                   f"{'yes' if s['ready'] else 'no'} |")
    out += ["", "| Run | Event | Critical path | Wall | Verdict |", "|---|---|---|---|---|"]
    for r in result["runs"]:
        out.append(f"| {r.get('run_id')} | {_md(r.get('event', ''))} | {_m(r.get('critical_path_minutes'))} | "
                   f"{_m(r.get('wall_minutes'))} | {r['verdict']}{' (' + _md(r['reason']) + ')' if r.get('reason') else ''} |")
    return "\n".join(out) + "\n"


# ---- the command --------------------------------------------------------------

def one(api, repo, run_id, limits, mode):
    try:
        rec = measure_run(api, repo, run_id, limits)
    except Unmeasurable as e:
        rec = unmeasurable_record(repo, run_id, str(e))
    return with_limits(rec, limits, mode)


def last(api, repo, workflow, events, n, limits, mode):
    runs, stats = [], {}
    for ev in events:
        listing = api.json(runs_path(repo, workflow, ev, n))
        ids = [r["id"] for r in (listing.get("workflow_runs") or [])][:n]
        recs = []
        for rid in ids:
            rec = one(api, repo, rid, limits, mode)
            rec.setdefault("event", ev)
            recs.append(rec)
        cps = [r["critical_path_minutes"] for r in recs if r["verdict"] in ("within", "over")]
        walls = [r["wall_minutes"] for r in recs if r.get("wall_minutes") is not None]
        consecutive = 0
        for r in recs:  # newest first
            if r["verdict"] != "within":
                break
            consecutive += 1
        stats[ev] = {
            "measured": len(recs),
            "within": sum(r["verdict"] == "within" for r in recs),
            "over": sum(r["verdict"] == "over" for r in recs),
            "unmeasurable": sum(r["verdict"] == "unmeasurable" for r in recs),
            "median_critical_path": _r(statistics.median(cps)) if cps else None,
            "median_wall": _r(statistics.median(walls)) if walls else None,
            "consecutive_within": consecutive,
            "ready": len(recs) == n and consecutive == n,
        }
        runs += recs
    result = {"repository": repo, "last": n, "budget_minutes": limits["budget"], "events": stats, "runs": runs}
    if any(r["verdict"] == "over" for r in runs):
        code = EXIT_OVER
    elif not runs or any(r["verdict"] == "unmeasurable" for r in runs):
        code = EXIT_UNMEASURABLE
    else:
        code = EXIT_WITHIN
    result["exit"] = code
    return result, code


def _positive(s):
    v = float(s)
    if not v > 0:
        raise ValueError(s)
    return v


def main(argv):
    p = argparse.ArgumentParser(prog="ci-budget.py", description="The CI time budget of one repository.")
    p.add_argument("--repo", required=True)
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--run", type=int)
    g.add_argument("--last", type=int)
    p.add_argument("--event", action="append")
    p.add_argument("--workflow", default="ci.yml")
    p.add_argument("--minutes", default="30")
    p.add_argument("--job-minutes", default="20")
    p.add_argument("--wait-minutes", default="10")
    p.add_argument("--wall-minutes")
    p.add_argument("--mode", default="report")
    p.add_argument("--format", choices=("table", "json"), default="table")
    p.add_argument("--json")
    p.add_argument("--markdown")
    p.add_argument("--fixtures")
    a = p.parse_args(argv)  # a usage error exits 2: not measured
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", a.repo):
        raise Unmeasurable(f"--repo {a.repo!r} is not OWNER/NAME")
    if a.mode not in ("report", "enforce"):
        raise Unmeasurable(f"the mode {a.mode!r} is neither report nor enforce (CI_BUDGET_MODE)")
    try:
        limits = {"budget": _positive(a.minutes), "job": _positive(a.job_minutes),
                  "wait": _positive(a.wait_minutes)}
        limits["wall"] = _positive(a.wall_minutes) if a.wall_minutes else limits["budget"]
    except ValueError:
        raise Unmeasurable("a limit is not a positive number of minutes (CI_BUDGET_MINUTES)") from None
    if a.last is not None and a.last < 1:
        raise Unmeasurable("--last must be 1 or more")
    if a.fixtures:
        api = FixtureApi(a.fixtures)
    else:
        api = Api(os.environ.get("GITHUB_API_URL") or "https://api.github.com",
                  os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or "")
    if a.run is not None:
        result = one(api, a.repo, a.run, limits, a.mode)
        code, table = result["exit"], markdown(result)
    else:
        result, code = last(api, a.repo, a.workflow, a.event or ["pull_request", "merge_group"],
                            a.last, limits, a.mode)
        table = summary_markdown(result)
    blob = json.dumps(result, indent=2, sort_keys=True)
    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            f.write(blob + "\n")
    if a.markdown:
        with open(a.markdown, "w", encoding="utf-8") as f:
            f.write(table)
    print(blob if a.format == "json" else table, end="" if a.format == "table" else "\n")
    return code


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except Unmeasurable as e:
        print(f"ci-budget: could not measure: {e}", file=sys.stderr)
        sys.exit(EXIT_UNMEASURABLE)
    except Exception as e:  # never exit 1 (over budget) on a crash
        print(f"ci-budget: could not measure: {type(e).__name__}: {e}", file=sys.stderr)
        sys.exit(EXIT_UNMEASURABLE)
