"""code-review-v5212-tests.py -- the regression tests for code-review.yml
v5.21.2: a failed continuation pass keeps the passes before it.

The review step's own pass_fail, codex_pass and continuation loop, lib.sh's
findings_ok and lock_wait, and the post step's verdict block are read out of
the workflow and run under bash and jq. Only the codex binary is a fake on
PATH (it answers, exits or writes garbage per pass); flock, timeout and
setpriv are pass-through fakes, and as_codex never runs the kill of every
uid 1000 process. Nothing reaches the network.

  F. A continuation pass that times out, exits non-zero, waits out the lock,
     writes no final message or one that is not findings ends the loop: the
     step succeeds, the merged findings of the passes before it stand, the
     failure and the pass count are recorded.
  V. The verdict on those findings: a blocking finding is posted
     (REQUEST_CHANGES); with none, no verdict and a failure naming the last
     pass and the failed one, never an approval.
  H. The first pass still fails the job; the security check on uid 1000's
     files dies on a continuation pass too.
  P. The first continuation runs whatever the first pass read (as v5.21.0
     did); from the third pass on, the last pass must have read some file.
  D. findings_ok takes one JSON document only: two objects, a value before
     the object, an object then garbage, an array or nothing is a failed pass
     (a continuation's: the passes before it stand; the first's: the job).
  S. cr_split: the v5.21.1 and v5.21.2 suites are template suites (not code);
     an unlisted suite name is still code.
  W. Wiring: the version, the changelog, the README row, Docs Gate.

Run: python3 -I code-review-v5212-tests.py [workflow]
"""
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

# v5.24.1: a P1 blocks only when the set names it; this suite tests that set.
os.environ["REVIEW_BLOCKING"] = "P0 P1"

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
FAILS = []
JOB_BUDGET = 4500
RESERVE = 30 + 440
V = r"v5\.(21\.([2-9]|[1-9][0-9])|(2[2-9]|[3-9][0-9])\.[0-9]+)"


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


def dedent(block):
    return "\n".join(l[10:] if l.startswith(" " * 10) else l.strip() for l in block.split("\n"))


def doc(findings=(), unread=None, summary="s"):
    d = {"summary": summary, "findings": list(findings)}
    if unread is not None:
        d["unread"] = list(unread)
    return d


def finding(priority, title="t", file="a.go", line=1):
    return {"priority": priority, "title": title, "body": "b", "file": file, "line": line}


# The fake codex, per pass N: answerN (JSON, or text when answerN.txt), none
# when neither exists; exit code rcN (default 0); with fileN, it creates the
# runner directory fileN names, owned by this uid (the uid 1000 check finds it;
# the directory does not exist until then).
FAKE_CODEX = r"""#!/bin/bash
set -euo pipefail
d=$CODEX_HOME
n=$(( $(cat "$d/n" 2>/dev/null || echo 0) + 1 ))
echo "$n" > "$d/n"
out=''
while [ $# -gt 0 ]; do
  case $1 in -o) out=$2; shift ;; esac
  shift
done
cat > "$d/prompt$n"
if [ -e "$d/answer$n.json" ]; then cp "$d/answer$n.json" "$out"; fi
if [ -e "$d/answer$n.txt" ]; then cp "$d/answer$n.txt" "$out"; fi
if [ -e "$d/file$n" ]; then mkdir -p "$(cat "$d/file$n")"; fi
echo "tokens used"
echo "1,00$n"
exit "$(cat "$d/rc$n" 2>/dev/null || echo 0)"
"""
FAKE_FLOCK = '#!/bin/bash\nshift 5\nexec "$@"\n'
FAKE_TIMEOUT = '#!/bin/bash\nshift 3\nexec "$@"\n'
FAKE_SETPRIV = '#!/bin/bash\nshift 4\nexec "$@"\n'
# find: the workflow's `-uid 1000` (codex's uid) is the uid running this suite,
# whatever it is, so the planted directory is uid 1000's; every other argument
# goes to the real find unchanged.
FAKE_FIND = '''#!/bin/bash
a=()
while [ $# -gt 0 ]; do
  if [ "$1" = -uid ] && [ "${2:-}" = 1000 ]; then a+=(-uid "$(id -u)"); shift 2; continue; fi
  a+=("$1"); shift
done
exec "$REAL_FIND" "${a[@]}"
'''


def main():
    src = WORKFLOW.read_text()
    review = job(src, "review")
    lib = dedent(once(r"cat > \"\$WORK/lib\.sh\" <<'LIB'\n(.*?)\n          LIB\n", review, "lib.sh"))
    fok = once(r"\n(findings_ok\(\) \{\n.*?\n\})\n", lib, "findings_ok")
    lockw = once(r"\n(lock_wait\(\) \{\n.*?\n\})(?:\n|\Z)", lib, "lock_wait")
    codex = step(review, "Review the head with codex as uid 1000")
    post = step(review, "Post the verdict")
    loop = dedent(once(r"\n(          pass_fail\(\) \{ # SOFT MESSAGE\n.*?printf '%s' \"\$passes\" > \"\$WORK/passes\"\n)",
                       codex, "pass_fail, codex_pass, the first pass and the continuation loop"))
    verdict = dedent(once(r"\n(            findings_ok \"\$WORK/findings\.json\" \|\|\n.*?\n            fi\n)", post, "the verdict block"))

    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        bindir = root / "bin"
        bindir.mkdir()
        real_find = shutil.which("find") or fatal("no find on PATH")
        for name, text in (("codex", FAKE_CODEX), ("flock", FAKE_FLOCK), ("timeout", FAKE_TIMEOUT), ("setpriv", FAKE_SETPRIV),
                           ("find", FAKE_FIND)):
            (bindir / name).write_text(text)
            (bindir / name).chmod(0o755)
        work, fake, out, master, rdir = root / "work", root / "fake", root / "out", root / "master", root / "runner"
        files = "a.go\nb.go\nc.go\nd.go"

        def run(answers, rcs=None, texts=None, plant=None, left=4000, limit=1500, code=None, fokv=None):
            for d in (work, fake, out, master, rdir):
                subprocess.run(["rm", "-rf", str(d)], check=True)
            for d in (work, fake, out, master):
                d.mkdir()
            (master / "review-pending").mkdir()
            for i, a in enumerate(answers, 1):
                if a is not None:
                    (fake / f"answer{i}.json").write_text(json.dumps(a))
            for i, t in (texts or {}).items():
                (fake / f"answer{i}.txt").write_text(t)
            for i, c in (rcs or {}).items():
                (fake / f"rc{i}").write_text(str(c))
            for i in plant or ():
                (fake / f"file{i}").write_text(str(rdir))
            (work / "prompt.md").write_text("PROMPT\n")
            (work / "job-start").write_text(str(int(time.time()) - JOB_BUDGET + left + RESERVE))
            harness = f"""set -euo pipefail
WORK=$1; OUT=$2; CODEX_JOB_HOME=$3; CODEX_MASTER=$4
JOB_BUDGET={JOB_BUDGET}; limit={limit}; mark=m4rk; base=b4se; scoped=''; EVENT_SHA=h3ad; MODEL=gpt-test; EFFORT=high; REVIEW_SCHEMA=/dev/null
FORGE=github; GITHUB_RUN_ID=77; GITHUB_RUN_ATTEMPT=1; GITHUB_REPOSITORY=o/r; TIER=default
files=$'{files.replace(chr(10), "\\n")}'
runner_dirs=("$5")
die() {{ echo "::error::$*" >&2; printf '%s\\n' "$*" >> "$WORK/error"; exit 1; }}
leaks() {{ return 1; }}
codex_probe() {{ return 1; }}
codex_unavailable() {{ die "unavailable: $*"; }}
as_codex() {{ case "$1" in head) "$@" ;; *) return 0 ;; esac; }}  # never the real kill of every uid 1000 process
{lockw}
{fok if fokv is None else fokv}
{loop if code is None else code}
"""
            env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}", REAL_FIND=real_find)
            p = subprocess.run(["bash", "-c", harness, "bash", str(work), str(out), str(fake), str(master), str(rdir)],
                               capture_output=True, text=True, env=env, timeout=120)
            rd = lambda f: (work / f).read_text() if (work / f).exists() else None

            def merged():
                try:
                    return json.loads(rd("findings.json") or "null")
                except ValueError:
                    return None  # the first pass's answer, which the shape check refused
            return {
                "rc": p.returncode, "log": p.stdout + p.stderr,
                "calls": int((fake / "n").read_text()) if (fake / "n").exists() else 0,
                "unread": rd("unread"), "passes": rd("passes"), "failed": rd("pass-failed"), "error": rd("error"),
                "merged": merged(),
                "seconds": (rd("codex-seconds") or "").splitlines(),
                "ledger": "".join(f.read_text() for f in (master / "review-pending").iterdir()).splitlines(),
            }

        def decide(r):
            """The post step's verdict on what the review step left."""
            harness = f"""set -euo pipefail
WORK=$1
die() {{ echo "DIE: $*"; exit 7; }}
{fok}
{verdict}
echo "EVENT=$event"
"""
            p = subprocess.run(["bash", "-c", harness, "bash", str(work)], capture_output=True, text=True, timeout=60)
            return p.returncode, p.stdout + p.stderr

        # ---- F and V: pass 3 fails after passes 1 and 2 -----------------------
        two = [doc([finding("P2", "one")], ["a.go", "b.go", "c.go"], "first"),
               doc([finding("P1", "blocker", "b.go", 7)], ["b.go", "c.go"], "second")]
        r = run(two + [doc([], [])], rcs={3: 124})
        check(r["rc"] == 0 and r["calls"] == 3 and r["error"] is None,
              f"F1 pass 3 runs past its limit: the step goes on to the verdict (rc={r['rc']} calls={r['calls']} {r['log'][-300:]})")
        check(r["passes"] == "2" and r["failed"] is not None and r["failed"].startswith("codex pass 3 failed: codex did not finish within "),
              f"F2 ... the pass count is the passes that stand, and the failure names the pass and the reason ({r['passes']!r} {r['failed']!r})")
        check(sorted(f["title"] for f in r["merged"]["findings"]) == ["blocker", "one"] and r["unread"] == "b.go\nc.go",
              f"F3 ... the merged findings of passes 1 and 2 stand, the files pass 3 was given stay unread ({r['merged']} {r['unread']!r})")
        check("::warning::codex pass 3 failed: codex did not finish within" in r["log"] and "the findings of codex passes 1 to 2 stand" in r["log"],
              "F4 ... and the log says which pass failed and why")
        check(len(r["seconds"]) == 3 and len(r["ledger"]) == 3, f"F5 ... the failed pass's seconds and tokens are still counted ({r['seconds']} {r['ledger']})")
        rc, o = decide(r)
        check(rc == 0 and "EVENT=REQUEST_CHANGES" in o, f"V1 the P1 of pass 2 is posted: REQUEST_CHANGES ({o})")

        nob = [doc([finding("P2", "one")], ["a.go", "b.go", "c.go"]), doc([finding("P3", "two")], ["b.go"])]
        r = run(nob + [doc([], [])], rcs={3: 1})
        check(r["rc"] == 0 and r["passes"] == "2" and r["failed"] == "codex pass 3 failed: codex exited 1\n",
              f"F6 pass 3 exits non-zero: recorded, the step goes on ({r['rc']} {r['failed']!r})")
        rc, o = decide(r)
        check(rc == 7 and "EVENT=" not in o
              and "review incomplete: 1 changed files still unread after codex pass 2 (codex pass 3 failed: codex exited 1), so no verdict: b.go" in o,
              f"V2 ... with no blocking finding: no verdict, never an approval; the failure names both passes ({o})")

        r = run(nob, texts={3: "The change looks good."})
        check(r["rc"] == 0 and r["passes"] == "2" and r["failed"] is not None and "not findings in the shape" in r["failed"]
              and r["merged"]["unread"] == ["b.go"],
              f"F7 pass 3 answers prose, not findings: recorded as failed, its answer is not merged ({r['failed']!r})")
        rc, o = decide(r)
        check(rc == 7 and "EVENT=" not in o and "(codex pass 3 failed: codex's final message is not findings" in o,
              f"V3 ... no verdict, no approval ({o})")

        r = run(nob + [None])
        check(r["rc"] == 0 and r["failed"] is not None and "codex wrote no final message" in r["failed"],
              f"F8 pass 3 writes no final message: recorded as failed ({r['failed']!r})")
        r = run(nob + [doc([], [])], rcs={3: 75})
        check(r["rc"] == 0 and r["failed"] is not None and "waiting for /root/.codex/.review.lock" in r["failed"],
              f"F9 pass 3 waits out the review lock: recorded as failed ({r['failed']!r})")
        r = run(nob, texts={3: "x" * (1024 * 1024 + 10)})
        check(r["rc"] == 0 and r["failed"] is not None and "over 1 MiB" in r["failed"],
              f"F10 pass 3 writes over 1 MiB: recorded as failed ({r['failed']!r})")

        # Pass 2 is a continuation pass too: its failure keeps pass 1's findings.
        r = run([doc([finding("P0", "zero")], ["a.go", "b.go"]), doc([], [])], rcs={2: 124})
        check(r["rc"] == 0 and r["passes"] == "1" and r["failed"] is not None and r["failed"].startswith("codex pass 2 failed:")
              and [f["title"] for f in r["merged"]["findings"]] == ["zero"] and r["unread"] == "a.go\nb.go",
              f"F11 pass 2 fails: pass 1's findings stand ({r['rc']} {r['passes']!r} {r['failed']!r})")
        rc, o = decide(r)
        check(rc == 0 and "EVENT=REQUEST_CHANGES" in o, f"V4 ... and pass 1's P0 is posted ({o})")

        r = run([doc([], ["a.go"]), doc([], [])])
        check(r["rc"] == 0 and r["failed"] is None and r["passes"] == "2" and r["unread"] == "",
              f"F12 every pass succeeds: no failure recorded ({r['failed']!r})")
        rc, o = decide(r)
        check(rc == 0 and "EVENT=APPROVED" in o, f"V5 ... and a complete review with no blocking finding is approved ({o})")

        # ---- H ---------------------------------------------------------------
        r = run([doc([finding("P1")], ["a.go"])], rcs={1: 124})
        check(r["rc"] == 1 and r["calls"] == 1 and r["error"] == f"codex did not finish within 1500 s\n" and r["passes"] is None,
              f"H1 the first pass still fails the job ({r['rc']} {r['error']!r})")
        r = run([doc([finding("P1")], ["a.go"])], texts={1: "prose"})
        check(r["rc"] == 1 and r["error"] is not None and "not findings" in r["error"], f"H2 ... as does its unparsable answer ({r['error']!r})")
        r = run(nob + [doc([], [])], plant={3})
        check(r["rc"] == 1 and r["error"] is not None and "uid 1000 left files in the runner's directory" in r["error"] and r["passes"] is None,
              f"H3 uid 1000's files in a runner directory after a continuation pass: the job dies, as on the first ({r['rc']} {r['error']!r})")
        r = run(nob + [doc([], [])])
        check(r["rc"] == 0 and r["error"] is None and r["passes"] == "3",
              f"H4 ... and with no such file the same passes run to the verdict ({r['rc']} {r['error']!r} {r['passes']!r})")
        check_block = ('          for d in "${runner_dirs[@]}"; do\n'
                       '            [ -z "$(find "$d" -xdev -uid 1000 -print -quit)" ] ||\n'
                       '              die "uid 1000 left files in the runner\'s directory $d; not trusting this job"\n'
                       '          done\n')
        dropped = loop.replace(check_block.replace("\n          ", "\n").removeprefix("          "), "")
        check(loop.count(check_block.replace("\n          ", "\n").removeprefix("          ")) == 1 and dropped != loop,
              "H5 the uid 1000 check is in codex_pass once")
        r = run(nob + [doc([], [])], plant={3}, code=dropped)
        check(r["rc"] == 0 and r["error"] is None,
              f"H6 without that check the planted file goes unnoticed, so H3 tests the check ({r['rc']} {r['error']!r})")

        # ---- P ---------------------------------------------------------------
        r = run([doc([], ["a.go", "b.go", "c.go", "d.go"]), doc([], ["a.go", "b.go", "c.go", "d.go"]), doc([], [])])
        check(r["calls"] == 2 and r["passes"] == "2" and "Codex pass 2 read none of the 4 changed files it was given" in r["log"],
              f"P1 the first pass read none of the files: the first continuation runs, as in v5.21.0; pass 3 needs pass 2 to read one ({r['calls']})")
        check("the first continuation runs whatever the first pass read" in re.sub(r"\s*\n\s*# ", " ", codex),
              "P2 the exception is stated beside the loop")

        # ---- D ---------------------------------------------------------------
        ok1 = json.dumps(doc([], [], "late"))
        forms = {
            "two objects": ok1 + ok1,
            "a value, then the object": "null " + ok1,
            "a bad object, then a good one": json.dumps({"summary": "x", "findings": "zz"}) + "\n" + ok1,
            "the object, then garbage": ok1 + " trailing",
            "an array of two objects": "[" + ok1 + "," + ok1 + "]",
            "nothing": "",
        }
        for name, text in forms.items():
            r = run(two, texts={3: text})
            rc, o = decide(r)
            check(r["rc"] == 0 and r["passes"] == "2" and r["failed"] is not None and "not findings" in r["failed"]
                  and sorted(f["title"] for f in r["merged"]["findings"]) == ["blocker", "one"]
                  and rc == 0 and "EVENT=REQUEST_CHANGES" in o,
                  f"D1 pass 3 answers {name}: a failed pass; the P1 of pass 2 is posted ({r['rc']} {r['failed']!r} {o} {r['log'][-200:]})")
            r = run([None], texts={1: text})
            check(r["rc"] == 1 and r["error"] is not None and "not findings" in r["error"] and r["passes"] is None,
                  f"D2 the first pass answers {name}: the job fails ({r['rc']} {r['error']!r})")
        old = fok.replace("jq -e -s 'length == 1 and (.[0] |", "jq -e '").replace("type == \"string\")))' \\", "type == \"string\"))' \\")
        check(old != fok and "-s" not in old.split("'", 1)[0], "D3 the single-document rule is in findings_ok")
        r = run(two, texts={3: forms["a bad object, then a good one"]}, fokv=old)
        check(r["rc"] != 0 and r["passes"] is None,
              f"D4 without it, a bad object before a good one passes the check and the merge aborts the review, so D1 tests the rule ({r['rc']})")

        # ---- S ---------------------------------------------------------------
        suites = once(r"\n      local suites='([^']*)'\n", src, "cr_split's template suites")
        def suite(path):
            p = subprocess.run(["jq", "-n", "--arg", "re", suites, "--arg", "f", path, "$f | test($re)"], capture_output=True, text=True)
            return p.stdout.strip()
        for f in ("software/templates/github-actions/testdata/code-review-v5211-tests.py",
                  "software/templates/github-actions/testdata/code-review-v5212-tests.py",
                  ".github/workflows/testdata/code-review-v5211-tests.py", ".github/workflows/testdata/code-review-v5212-tests.py"):
            check(suite(f) == "true", f"S1 {f} is a template suite, so not code")
        check(suite("testdata/code-review-v9999-tests.py") == "false" and suite("testdata/code-review-v5213-tests.py") == "false",
              "S2 a suite name the template does not ship is still code (the list stays explicit)")

        # ---- W ---------------------------------------------------------------
        check(re.match(r"# code-review-template: " + V + " ", src) is not None, "W1 code-review.yml is v5.21.2 or later")
        check(codex.count(' soft\n') == 1 and 'codex_pass "$WORK/prompt$passes.md" "$more" "$WORK/findings$passes.json" soft' in codex
              and '\n          codex_pass "$WORK/prompt.md" "$limit" "$WORK/findings.json"\n' in codex,
              "W2 only the continuation pass is soft; codex_pass is not duplicated")
        cl = WORKFLOW.parent / "CHANGELOG-code-review.md"
        body = cl.read_text().split("```text\n", 1)[-1] if cl.is_file() else ""
        e = ("\n" + body).split("\n# v5.21.2 ", 1)
        check(re.match(r"# " + V + " ", body) is not None and len(e) == 2 and "\n# v5.21.1 " in e[1]
              and "code-review-v5212-tests.py" in e[1].split("\n# v5.21.1 ")[0],
              "W3 the changelog has the v5.21.2 entry, after any later ones, naming this suite, then v5.21.1")
        # The template table and Docs Gate are the handbook's; a repository's copy (.github/workflows/testdata/) has neither.
        handbook = len(HERE.parents) > 3 and HERE.parent.name == "github-actions" and HERE.parents[1].name == "templates"
        rd = WORKFLOW.parent / "README.md"
        if handbook and rd.is_file():  # a repository README is not the template table
            t = rd.read_text()
            check(re.search(r"\| `code-review\.yml` \| " + V + r" \|", t) is not None and "testdata/code-review-v5212-tests.py" in t,
                  "W4 the README row is v5.21.2 or later and names this suite")
        docs = HERE.parents[3] / ".github" / "workflows" / "docs-ci.yml" if handbook else None
        if docs is not None and docs.is_file():
            check("testdata/code-review-v5212-tests.py" in docs.read_text(), "W5 Docs Gate runs this suite")

    print(f"{'ALL PASS' if not FAILS else f'{len(FAILS)} FAILED'} (code-review v5.21.2)")
    sys.exit(1 if FAILS else 0)


main()
