"""code-review-v5240-tests.py -- the regression tests for code-review.yml
v5.24.0 and code-review-claude.yml v1.3.9: a scoped round needs the base the
earlier verdict was reviewed against, a P0 blocks wherever it is, a file the
pull request does not change is not its change, and the API reads survive a slow
path.

The scope filter, the review step's scope decision, the post step's marker and
verdict, and the Claude workflow's scope lines and `Read the change` step are
read out of the workflows and run under bash, jq, awk and git (a throwaway
repository, a curl stub). No codex and no Claude runs; nothing reaches the
network.

  A. The marker: written with base=<sha> base_ref=<branch>, left out when they
     are malformed, and read back by REVIEW_SCOPE_JQ.
  B. The Codex round: the same base -> scoped; a base that moved ahead ->
     scoped; no base in the marker, a retarget, a base that is no ancestor ->
     a full round and a notice.
  C. The Claude round: the same five answers.
  D. A P0 outside the fix diff blocks in a scoped round; a P1 to P3 does not.
  E. The Claude round's change: paths the pull request does not change against
     its base are dropped (an old binary that a merge brought in), its own stay,
     and its own binary still makes Claude unavailable.
  F. Both routes block on the same set (vars.REVIEW_BLOCKING).
  G. The API reads: every curl that reads an API answer is compressed; the tree listing's and
     the diff's reads and their steps have the raised limits.
  S. cr_split: this suite is a template suite.
  W. Wiring: the versions, the changelog, the README rows, Docs Gate.

Run: python3 -I code-review-v5240-tests.py [workflow]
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
CLAUDE = WORKFLOW.parent / "code-review-claude.yml"
FAILS = []
V = r"v5\.(2[4-9]|[3-9][0-9])\.[0-9]+"
CV = r"v1\.(3\.([89]|[1-9][0-9])|([4-9]|[1-9][0-9])\.[0-9]+)"
U = "reviewer-app[bot]"
B40 = "b" * 40
H1, H2, GONE = "1" * 40, "2" * 40, "9" * 40


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def check(ok, what):
    print(("ok   " + what.split("\n", 1)[0]) if ok else ("FAIL " + what))
    if not ok:
        FAILS.append(what)


def once(pattern, text, what):
    found = re.findall(pattern, text, re.S)
    if len(found) != 1:
        fatal(f"{what}: found {len(found)} times, want 1")
    return found[0]


def job(src, name):
    return once(r"\n  " + re.escape(name) + r":\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)", src, f"the job '{name}'")


def step(text, name):
    return once(r"\n      - name: " + re.escape(name) + r"\n(.*?)(?=\n      - (?:name|uses): |\n      # |\Z)", text, f"the step '{name}'")


def dedent(block, n=10):
    return "\n".join(l[n:] if l.startswith(" " * n) else l.strip() for l in block.split("\n"))


def bash(script, args=(), env=None, cwd=None, path_dir=None):
    e = dict(os.environ)
    if path_dir:
        e["PATH"] = f"{path_dir}:{e['PATH']}"
    e.update(env or {})
    p = subprocess.run(["bash", "-c", script, "bash", *map(str, args)], capture_output=True, text=True, env=e, cwd=cwd, timeout=120)
    return p.returncode, p.stdout + p.stderr


def git(repo, *a):
    p = subprocess.run(["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", *a],
                       capture_output=True, text=True)
    if p.returncode:
        fatal(f"git {' '.join(a)}: {p.stderr}")
    return p.stdout.strip()


def item(priority, title, where="a.go:1", body="the body"):
    return f"- **{priority}** {title} (`{where}`)\n\n  {body}\n"


def codex_body(head, rnd, items, extra="", unread=False):
    return (f"<!-- codex-review:verdict head={head} patch={'a' * 40} ctx={'b' * 40} round={rnd}{extra} -->\n## Codex review: X\n\n"
            f"Head `{head}`, model `m`, effort `high`, round {rnd}, [run](u).\n\nThe summary.\n\n"
            + ("No findings.\n" if not items else "### Findings\n\n" + "\n".join(items))
            + ("\n### Not read in full\n\nThe next round reads these changed files: `z.go`.\n" if unread else "")
            + "\nP0 and P1 request changes; P2 and P3 are advisory.\n")


def review(rid, state, body, user=U, commit=None):
    return {"id": rid, "user": {"login": user}, "state": state, "body": body, "commit_id": commit or H1, "submitted_at": f"2026-01-01T00:00:{rid:02d}Z"}


def finding(priority, title="t", file="a.go", line=1, body="b"):
    return {"priority": priority, "title": title, "body": body, "file": file, "line": line}


def doc(summary, findings=(), unread=()):
    return {"summary": summary, "findings": list(findings), "unread": list(unread)}


CURL = r'''#!/usr/bin/env python3
import json, os, sys
a = sys.argv[1:]
out, url, i = None, "", 0
while i < len(a):
    if a[i] == "-o": out = a[i + 1]; i += 1
    elif a[i].startswith("http"): url = a[i]
    i += 1
open(os.environ["STUB_DIR"] + "/calls", "a").write(url + "\n")
st, body = 404, "{}"
for sub, s, b in json.load(open(os.environ["STUB_DIR"] + "/routes.json")):
    if sub in url:
        st, body = s, (b if isinstance(b, str) else json.dumps(b)); break
if out: open(out, "w").write(body)
else: sys.stdout.write(body)
if "-w" in a: sys.stdout.write(str(st))
'''


def main():
    src = WORKFLOW.read_text()
    rev = job(src, "review")
    lib = dedent(once(r"cat > \"\$WORK/lib\.sh\" <<'LIB'\n(.*?)\n          LIB\n", rev, "lib.sh"))
    fok = once(r"\n(findings_ok\(\) \{\n.*?\n\})\n", lib, "findings_ok")
    scope_jq = dedent(once(r"\n  REVIEW_SCOPE_JQ: \|\n(.*?)\n  # ", src, "REVIEW_SCOPE_JQ"), 4)
    codex = step(rev, "Review the head with codex as uid 1000")
    r_scope = dedent(once(r"\n(          scoped=''\n          if \[ -s \"\$WORK/scope\.json\" \]; then\n.*?\} > \"\$WORK/prompt\.md\"\n)", codex,
                          "the review step's scope decision and prompt"))
    r_apply = dedent(once(r"\n(          if \[ -n \"\$scoped\" \]; then\n            jq --slurpfile sc .*?\n          fi\n)", codex, "the scope filter"))
    post = step(rev, "Post the verdict")
    p_body = dedent(once(r"\n(            findings_ok \"\$WORK/findings\.json\" \|\|\n.*?mv \"\$WORK/body\.scoped\" \"\$WORK/body\.md\"\n            fi\n)", post,
                         "the verdict and the review body"), 12)

    def scope(reviews, head=H2):
        p = subprocess.run(["jq", "-c", "--arg", "u", U, "--arg", "s", head, scope_jq], input=json.dumps(reviews), capture_output=True, text=True)
        if p.returncode:
            fatal(f"REVIEW_SCOPE_JQ failed: {p.stderr}")
        return json.loads(p.stdout)

    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        one = item("P1", "a blocker", "a.go:7", "line one\n  line two")
        two = item("P2", "a nit", "b.go:3")

        repo = root / "src"
        repo.mkdir()
        git(repo, "init", "-q", "-b", "main")
        (repo / "a.go").write_text("package a\n")
        git(repo, "add", "."), git(repo, "commit", "-qm", "base")
        base = git(repo, "rev-parse", "HEAD")
        for n in ("a.go", "b.go", "c.go"):
            (repo / n).write_text(f"package a // {n} round one\n")
        (repo / "NOTES.md").write_text("one\n")
        git(repo, "add", "."), git(repo, "commit", "-qm", "round one")
        prev = git(repo, "rev-parse", "HEAD")
        (repo / "a.go").write_text("package a // fixed\n")
        (repo / "NOTES.md").write_text("two\n")
        git(repo, "add", "."), git(repo, "commit", "-qm", "fix")
        head = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "-q", "--orphan", "other"), git(repo, "commit", "-qm", "elsewhere")
        aside = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "-q", "--detach", head)
        prompt_file = root / "review-prompt.md"
        prompt_file.write_text("THE REVIEW PROMPT\n")
        work = root / "work"

        def review_step(scope_head, findings=(one.rstrip(), two.rstrip()), nfiles_large=300, sbase="", sref="main", at=None, ref="main"):
            subprocess.run(["rm", "-rf", str(work)], check=True)
            work.mkdir()
            (work / "deps.ok").write_text(""), (work / "deps.missing").write_text("")
            if scope_head:
                (work / "scope.json").write_text(json.dumps({"head": scope_head, "round": 1, "base": sbase or base if sbase is not None else None, "base_ref": sref, "findings": list(findings)}))
            h = f"""set -euo pipefail
WORK=$1; EVENT_SHA=$2; base=$3; base_ref=main; PR_NUM=7; GITHUB_REPOSITORY=o/r; DEPS=/deps; notcode=''
REVIEW_LARGE_FILES={nfiles_large}; EFFORT=medium; REVIEW_PROMPT=$4; pr='{{"title": "T", "body": "B"}}'
files=$'a.go\\nb.go\\nc.go'
die() {{ echo "DIE: $*"; exit 7; }}
as_codex() {{ "$@"; }}
{r_scope}
printf '%s' "$files" > "$WORK/files.out"; printf '%s' "$scoped" > "$WORK/scoped.var"; printf '%s' "$mark" > "$WORK/mark"
"""
            rc, o = bash(h, [work, head, at or base, prompt_file], {"BASE_SHA": at or base, "BASE_REF": ref}, cwd=repo)
            rd = lambda f: (work / f).read_text() if (work / f).exists() else None
            return {"rc": rc, "log": o, "files": rd("files.out"), "scoped": rd("scoped.var"), "prompt": rd("prompt.md") or "", "mark": rd("mark")}

        def decide(answer, scoped=prev, fix="a.go", findings=(one.rstrip(), two.rstrip()), unread="", blocking="", resume=False, env_more=None):
            subprocess.run(["rm", "-rf", str(work)], check=True)
            work.mkdir()
            (work / "findings.json").write_text(json.dumps(answer))
            (work / "unread").write_text(unread), (work / "passes").write_text("1")
            if scoped:
                (work / "scope.json").write_text(json.dumps({"head": scoped, "round": 1, "findings": list(findings)}))
            h = f"""set -euo pipefail
WORK=$1; scoped=$2; files=$3
die() {{ echo "DIE: $*"; exit 7; }}
{fok}
{r_apply}
echo APPLIED
{p_body}
echo "EVENT=$event"
"""
            env = {"EVENT_SHA": head, "BASE_SHA": base, "BASE_REF": "main", "MODEL": "gpt-test", "EFFORT": "high", "RUN_URL": "https://example.invalid/run", "PATCH_ID": "c" * 40, "HUNK_CTX": "d" * 40,
                   "ROUND": "2", "LIMIT": "5", "OWNER_RESUME": "label" if resume else "", "OWNER_RESUME_ID": "44", "TIER": "default", "TIER_RULE": "a rule",
                   "REVIEW_BLOCKING": blocking}
            env.update(env_more or {})
            rc, o = bash(h, [work, scoped or "", fix], env)
            rd = lambda f: (work / f).read_text() if (work / f).exists() else None
            ev = re.search(r"EVENT=(\S+)", o)
            return {"rc": rc, "log": o, "event": ev.group(1) if ev else None, "body": rd("body.md") or "", "kept": json.loads(rd("findings.json") or "null")}

        # ---- A: the marker ------------------------------------------------------
        fixed = "EARLIER 1: FIXED\nEARLIER 2: FIXED\nAll good."
        r = decide(doc("ok", [finding("P1")]), scoped=None, blocking="P0 P1")
        m = r["body"].split("\n", 1)[0]
        check(r["event"] == "REQUEST_CHANGES" and f" round=2 base={base} base_ref=main -->" in m, f"A1 a full round's marker names the base commit and branch ({m!r} {r['log'][-200:]})")
        s = scope([review(1, "CHANGES_REQUESTED", r["body"])], head=H2)
        check(s is not None and s["base"] == base and s["base_ref"] == "main" and s["head"] == head, f"A2 ... and the next round reads them back ({s})")
        r = decide(doc(fixed))
        check(f" base={base} base_ref=main scoped={prev} -->" in r["body"], f"A3 a scoped round's marker has them before scoped= ({r['body'][:240]!r})")
        r = decide(doc("ok", [finding("P1")]), scoped=None, env_more={"BASE_REF": "release/1.x"})
        s = scope([review(1, "CHANGES_REQUESTED", r["body"])], head=H2)
        check(s is not None and s["base_ref"] == "release/1.x", f"A4 a branch name with a slash is read back whole ({s})")
        for name, more in (("an empty base", {"BASE_SHA": "", "BASE_REF": ""}), ("a branch name that would end the comment", {"BASE_REF": "x-->y"})):
            r = decide(doc("ok", [finding("P1")]), scoped=None, env_more=more)
            m = r["body"].split("\n", 1)[0]
            check(r["rc"] == 0 and "base" not in m and m.endswith("round=2 -->"), f"A5 {name}: no base in the marker, so the next round is full ({m!r})")
        s = scope([review(1, "CHANGES_REQUESTED", codex_body(H1, 1, [one]))])
        check(s is not None and s["base"] is None and s["base_ref"] is None, f"A6 a marker from before v5.24.0 has no base ({s})")
        check('base=\\($b) base_ref=\\($br)" else "" end) carried=' in src and src.count('(env.BASE_SHA // "") as $b | (env.BASE_REF // "") as $br') == 2,
              "A7 the verdict carried to a new head (the same patch) names them too")

        # ---- B: the Codex round --------------------------------------------------
        def full(r, why):
            return r["rc"] == 0 and r["scoped"] == "" and r["files"] == "a.go\nb.go\nc.go" and "## A scoped round" not in r["prompt"] \
                and f"::notice::review-round scope=full: {why}, so this is a full review, not a scoped one." in r["log"]
        r = review_step(prev)
        check(r["rc"] == 0 and r["scoped"] == prev and r["files"] == "a.go" and "scope=full" not in r["log"], f"B1 the same base: scoped ({r['log'][-300:]})")
        git(repo, "checkout", "-q", "main"), git(repo, "checkout", "-q", "--detach", base), git(repo, "commit", "-q", "--allow-empty", "-m", "main moved")
        ahead = git(repo, "rev-parse", "HEAD")
        git(repo, "checkout", "-q", "--detach", head)
        r = review_step(prev, at=ahead)
        check(r["rc"] == 0 and r["scoped"] == prev and "scope=full" not in r["log"], f"B2 the same branch moved ahead: scoped ({r['log'][-300:]})")
        r = review_step(prev, sbase=None, sref=None)
        check(full(r, "the earlier verdict's marker names no base"), f"B3 a marker with no base: a full round and a notice ({r['log'][-300:]})")
        r = review_step(prev, ref="release")
        check(full(r, "the earlier verdict was against base main and the pull request now targets release"),
              f"B4 the pull request was retargeted: a full round and a notice ({r['log'][-300:]})")
        for name, sha in (("is no ancestor of today's", aside), ("is not in the checkout", GONE)):
            r = review_step(prev, sbase=sha)
            check(full(r, f"the earlier verdict's base commit {sha} is no ancestor of {base}"), f"B5 the earlier base {name}: a full round and a notice ({r['log'][-300:]})")

        # ---- C: the Claude round -------------------------------------------------
        cls = CLAUDE.read_text()
        wait = step(job(cls, "wait"), "Wait for the Codex verdict or its unavailable marker")
        k_scope = dedent(once(r"\n(          scope=null\n          scope_base\(\) \{.*?\n          if sj=\$\(jq -er '\.REVIEW_SCOPE_JQ'.*?\n          echo \"scope=\$scope\" >> \"\$GITHUB_OUTPUT\"\n)", wait,
                              "the wait job's scope lines"))

        def wait_scope(reviews, compare, basecmp=None, now="b" * 40, ref="main"):
            w = root / "w"
            subprocess.run(["rm", "-rf", str(w)], check=True)
            w.mkdir()
            (w / "env.json").write_text(json.dumps({"REVIEW_SCOPE_JQ": scope_jq}))
            (w / "rv.json").write_text(json.dumps(reviews))
            (w / "cmp.json").write_text(json.dumps(compare) if compare is not None else "")
            (w / "basecmp.json").write_text(json.dumps(basecmp) if basecmp is not None else "")
            (w / "out").write_text("")
            h = f"""set -euo pipefail
W=$1; rv=$(cat "$W/rv.json"); round=2 base_sha={now} base_ref={ref}
gha() {{ echo "$1" >> "$W/calls"; local f="$W/cmp.json"; case $1 in "/compare/{B40}..."*) f="$W/basecmp.json" ;; esac; [ -s "$f" ] || return 1; cat "$f"; }}
unavailable() {{ echo "UNAVAILABLE: $1"; exit 7; }}
{k_scope}"""
            rc, o = bash(h, [w], {"REVIEWER": U, "EVENT_SHA": H2, "GITHUB_OUTPUT": str(w / "out")})
            m = re.search(r"^scope=(.*)$", (w / "out").read_text(), re.M)
            return rc, o, json.loads(m.group(1)) if m else "none", (w / "calls").read_text() if (w / "calls").exists() else ""
        ok = {"status": "ahead", "behind_by": 0}
        based = review(1, "CHANGES_REQUESTED", codex_body(H1, 1, [one, two], extra=f" base={B40} base_ref=main"))
        plain = review(1, "CHANGES_REQUESTED", codex_body(H1, 1, [one, two]))
        rc, o, sc, calls = wait_scope([based], ok)
        check(rc == 0 and sc not in (None, "none") and sc["head"] == H1 and f"/compare/{B40}" not in calls, f"C1 the same base: scoped, no compare of the base ({rc} {o})")
        rc, o, sc, calls = wait_scope([based], ok, basecmp=ok, now="c" * 40)
        check(rc == 0 and sc not in (None, "none") and f"/compare/{B40}...{'c' * 40}" in calls, f"C2 the same branch moved ahead: scoped ({rc} {o})")
        for n, name, args, why in (
                ("C3", "a marker with no base", ([plain], ok), "the earlier verdict's marker names no base"),
                ("C4", "a retarget", ([based], ok, ok, B40, "release"), "the earlier verdict was against base main and the pull request now targets release"),
                ("C5", "a base that is no ancestor", ([based], ok, {"status": "diverged", "behind_by": 3}, "c" * 40), f"the earlier verdict's base commit {B40} is no ancestor of {'c' * 40}"),
                ("C6", "a base that cannot be compared", ([based], ok, None, "c" * 40), f"the earlier verdict's base commit {B40} is no ancestor of {'c' * 40}")):
            rc, o, sc, _ = wait_scope(*args)
            check(rc == 0 and sc is None and f"::notice::review-round scope=full: {why}, so round 2 is a full review, not a scoped one" in o, f"{n} {name}: a full round and a notice ({rc} {o})")

        # ---- D: a P0 anywhere ----------------------------------------------------
        r = decide(doc(fixed, [finding("P0", "a hole", "z.go", 9)]))
        check(r["event"] == "REQUEST_CHANGES" and "**P0** a hole" in r["body"] and "## Follow-up" not in r["body"],
              f"D1 a P0 outside the fix diff: changes requested, listed as a finding ({r['event']} {r['log'][-200:]})")
        for p in ("P1", "P2", "P3"):
            r = decide(doc(fixed, [finding(p, "an old one", "z.go", 9)]))
            check(r["event"] == "APPROVED" and "## Follow-up" in r["body"] and f"**{p}** an old one" not in r["body"], f"D2 a {p} outside it: follow-up, approved ({r['event']})")
        r = decide(doc(fixed, [finding("P1", "new", "a.go", 1)]), blocking="P0 P1")
        check(r["event"] == "REQUEST_CHANGES", f"D3 a P1 in the fix diff blocks when the set names P1 ({r['event']})")

        # ---- E: the Claude round's change ----------------------------------------
        fetch = once(r"\n        run: \|\n(.*?)(?=\n\S|\n        [a-z-]+:|\Z)", "\n" + step(job(cls, "review-claude"), "Read the change") + "\n", "the fetch step's run block")
        pr = {"state": "open", "draft": False, "head": {"sha": H2, "repo": {"full_name": "o/r"}}, "title": "T", "body": "x"}
        B = "b" * 40

        def fetch_run(scope_value, fixdiff, whole, blocking=None):
            d = root / "fetch"
            subprocess.run(["rm", "-rf", str(d)], check=True)
            (d / "bin").mkdir(parents=True)
            (d / "bin/curl").write_text(CURL)
            (d / "bin/curl").chmod(0o755)
            (d / "routes.json").write_text(json.dumps([["/pulls/7/reviews", 200, []], ["/pulls/7", 200, pr],
                                                        [f"/compare/{H1}...{H2}", 200, fixdiff], [f"/compare/{B}...{H2}", 200, whole]]))
            (d / "out").write_text("")
            env = {"RUNNER_TEMP": str(d), "GITHUB_OUTPUT": str(d / "out"), "GITHUB_REPOSITORY": "o/r", "PR_NUM": "7", "EVENT_SHA": H2, "BASE_SHA": B,
                   "REPO_API": "https://api.github.com/repos/o/r", "GH_READ": "tok-read", "REVIEWER": U, "STUB_DIR": str(d), "NOTCODE": "[]"}
            if blocking is not None:
                env["REVIEW_BLOCKING"] = blocking
            if scope_value is not None:
                env["SCOPE"] = scope_value
            rc, o = bash(fetch, env=env, path_dir=d / "bin")
            rd = lambda f: (d / "claude-review" / f).read_text() if (d / "claude-review" / f).exists() else ""
            return rc, o, (d / "out").read_text(), rd("prompt.md"), rd("data/change.diff"), rd("nonce").strip()
        def text(f, new):
            return f"diff --git a/{f} b/{f}\n--- a/{f}\n+++ b/{f}\n@@ -1 +1 @@\n-x\n+{new}\n"
        def binary(f):
            return f"diff --git a/{f} b/{f}\nindex 1111111..2222222 100644\nBinary files a/{f} and b/{f} differ\n"
        def sc_of(*items):
            return json.dumps({"head": H1, "round": 1, "findings": [i.rstrip() for i in items]})
        merged = text("a.go", "FIX") + binary("tools/old.pyc") + text("docs/n.md", "MAIN")
        rc, o, out, p, diff, _ = fetch_run(sc_of(one), merged, text("a.go", "WHOLE") + text("c.go", "WHOLE"))
        check(rc == 0 and "verdict=" not in out and diff == text("a.go", "FIX"), f"E1 what a merge of the base brought in is dropped, a binary too; the fix stays ({rc} {out!r} {diff!r})")
        check("no longer changes" not in p, "E2 ... and the prompt does not name files no finding is in")
        rc, o, out, p, diff, _ = fetch_run(sc_of(one), text("a.go", "FIX") + binary("own.bin"), text("a.go", "WHOLE") + binary("own.bin"))
        check(rc == 0 and "verdict=unavailable" in out and p == "", f"E3 a binary the pull request itself changes: Claude is unavailable ({rc} {out!r})")
        rc, o, out, p, diff, _ = fetch_run(sc_of(one, item("P1", "gone", "sub/b.go:3")), text("a.go", "FIX") + text("sub/b.go", "BASE"), text("a.go", "WHOLE"))
        check(rc == 0 and diff == text("a.go", "FIX") and "The pull request no longer changes sub/b.go: a finding in it is fixed." in p,
              f"E4 a file with a finding that is back at the base's: dropped, and the prompt says so ({diff!r})")
        rc, o, out, p, diff, _ = fetch_run(sc_of(one), text("b.go", "FIX"), text("sub/b.go", "WHOLE"))
        check("b.go" not in diff, f"E5 a path is matched whole, not by its end ({diff!r})")
        ren = "diff --git a/old.go b/new.go\nsimilarity index 90%\nrename from old.go\nrename to new.go\n"
        rc, o, out, p, diff, _ = fetch_run(sc_of(one), ren, text("a.go", "WHOLE"))
        check(rc == 0 and diff == ren, f"E6 a rename stays in, so it is read ({diff!r})")
        rc, o, out, p, diff, _ = fetch_run(None, merged, text("a.go", "WHOLE") + text("c.go", "WHOLE"))
        check(rc == 0 and diff == text("a.go", "WHOLE") + text("c.go", "WHOLE"), "E7 a full round reads the whole change, unfiltered")

        # ---- F: one blocking set -------------------------------------------------
        for val, want in ((None, "P0"), ("", "P0"), ("P0", "P0"), ("P1 P0 P2", "P0 or P1 or P2"), ("P2\nP0", "P0 or P2"), ("P1 P2", "P0 or P1"), ("bogus", "P0 or P1")):
            rc, o, out, p, diff, _ = fetch_run(sc_of(one), merged, text("a.go", "WHOLE"), blocking=val)
            rf, of, outf, pf, _, _ = fetch_run(None, merged, text("a.go", "WHOLE"), blocking=val)
            check(rc == 0 and f"VERDICT: APPROVE   (every earlier {want} is fixed, the fix diff has no {want}, and you saw no P0)" in p
                  and f"VERDICT: APPROVE   (you read the whole change and found no {want})" in pf, f"F1 REVIEW_BLOCKING={val!r}: Claude blocks on {want} ({o[-200:]})")
            for pr_ in ("P0", "P1", "P2", "P3"):
                r = decide(doc("ok", [finding(pr_)]), scoped=None, blocking=val or "")
                if (r["event"] == "REQUEST_CHANGES") != (pr_ in want):
                    check(False, f"F2 REVIEW_BLOCKING={val!r}: Codex and Claude differ on a {pr_} ({r['event']} {r['log'][-200:]})")
        check(True, "F2 ... and Codex on the same priorities")

        # ---- G: a slow path ------------------------------------------------------
        def curls(t):
            t = re.sub(r"\\\n\s*", " ", t)
            return [l.strip() for l in t.split("\n") if re.search(r"(^|[\s(])curl -[a-zA-Z]*s", l) and not l.lstrip().startswith("#")]
        api = [c for c in curls(src) + curls(cls) if re.search(r"REPO_API|\$API|api\.github|hdr", c) and "-o /dev/null" not in c]
        bad = [c[:160] for c in api if "--compressed" not in c]
        check(len(api) >= 20 and not bad, f"G1 every API read is compressed ({len(api)} reads; not: {bad})")
        slow = [c for c in curls(src) if " -m 300 " in c]
        check(len(slow) >= 1 and all("-m 300 -Y 1000 -y 45" in c for c in slow), f"G2 the long reads may take 300 s, and stop when they stall for 45 s ({len(slow)})")
        for j in ("scope", "gate"):
            check(re.search(r"\n    timeout-minutes: 25\n", job(src, j)) is not None, f"G3 the job '{j}' has 25 min")
        check(src.count("\n        timeout-minutes: 15\n") >= 2, "G4 the steps that read the tree listing have 15 min")

        # ---- S -------------------------------------------------------------------
        suites = once(r"\n      local suites='([^']*)'\n", src, "cr_split's template suites")
        def suite(path):
            return subprocess.run(["jq", "-n", "--arg", "re", suites, "--arg", "f", path, "$f | test($re)"], capture_output=True, text=True).stdout.strip()
        check(suite("software/templates/github-actions/testdata/code-review-v5240-tests.py") == "true"
              and suite(".github/workflows/testdata/code-review-v5240-tests.py") == "true", "S1 this suite is a template suite, so not code")
        check(suite("testdata/code-review-v5241-tests.py") == "false", "S2 a suite name the template does not ship is still code")

        # ---- W -------------------------------------------------------------------
        check(re.match(r"# code-review-template: " + V + " ", src) is not None, "W1 code-review.yml is v5.24.0 or later")
        check(re.match(r"# code-review-claude-template: " + CV + " ", cls) is not None, "W2 code-review-claude.yml is v1.3.9 or later")
        cl = WORKFLOW.parent / "CHANGELOG-code-review.md"
        body = cl.read_text().split("```text\n", 1)[-1] if cl.is_file() else ""
        e = ("\n" + body).split("\n# v5.24.0 ", 1)
        check(re.match(r"# " + V + " ", body) is not None and len(e) == 2 and "\n# v5.23.1 " in e[1]
              and "code-review-v5240-tests.py" in e[1].split("\n# v5.23.1 ")[0],
              "W3 the changelog has the v5.24.0 entry, after any later ones, naming this suite, then v5.23.1")
        rd = WORKFLOW.parent / "README.md"
        if rd.is_file():
            t = rd.read_text()
            check(re.search(r"\| `code-review\.yml` \| " + V + r" \|", t) is not None and re.search(r"\| `code-review-claude\.yml` \| " + CV + r" \|", t) is not None
                  and "testdata/code-review-v5240-tests.py" in t, "W4 the README rows are v5.24.0 and v1.3.9 or later and name this suite")
        # Docs Gate belongs to the template's repository; a repository's copy (.github/workflows/testdata/) has none.
        shared = len(HERE.parents) > 3 and HERE.parent.name == "github-actions" and HERE.parents[1].name == "templates"
        docs = HERE.parents[3] / ".github" / "workflows" / "docs-ci.yml" if shared else None
        if docs is not None and docs.is_file():
            check("testdata/code-review-v5240-tests.py" in docs.read_text(), "W5 Docs Gate runs this suite")

    print(f"{'ALL PASS' if not FAILS else f'{len(FAILS)} FAILED'} (code-review v5.24.0)")
    sys.exit(1 if FAILS else 0)


main()
