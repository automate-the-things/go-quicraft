"""code-review-v5211-tests.py -- the regression tests for code-review.yml
v5.21.1: continuation passes repeat.

The review step's own codex_pass and continuation loop are read out of the
workflow and run under bash and jq. codex is a fake on PATH that answers each
pass from a script of findings; flock, timeout and setpriv are pass-through
fakes, and as_codex never runs the kill of every uid 1000 process. lock_wait
is the workflow's own. Nothing reaches the network.

  L. The loop: changed files still unread get another pass while the job has
     time for one (each at most the first pass's limit, none under 600 s) and
     the last pass read at least one of the files it was given; the findings
     of every pass are merged without duplicates; each pass is given only the
     files still unread, each once.
  S. It stops when a pass reads none of its files, and when under 600 s are
     left, with the reason in the log.
  M. A continuation pass leaves 60 s (lock_margin) for the lock: one that
     takes the rest of the job takes the lock and reaches the verdict, which
     without the margin dies in lock_wait; less the margin, under 600 s left
     starts no pass.
  U. Only paths of the change count as unread, and only files a pass was
     given: a path codex invents, or a changed file an earlier pass read,
     never does.
  A. Each pass appends one seconds line, one tokens line and, on GitHub, one
     line of the day's review-pending ledger.
  V. The post step: files still unread with no blocking finding post nothing
     and fail, naming the last pass; with no pass count it fails too.
  W. Wiring: the version, the changelog, the README row, Docs Gate.

Run: python3 -I code-review-v5211-tests.py [workflow]
"""
import json
import os
import pathlib
import re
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


# The fake codex: answer N of $CODEX_HOME/answerN.json, record the prompt, and
# move the job's start back by $CODEX_HOME/consumeN seconds (time the pass took).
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
cp "$d/answer$n.json" "$out"
if [ -e "$d/consume$n" ]; then
  s=$(cat "$(cat "$d/work")/job-start")
  echo $(( s - $(cat "$d/consume$n") )) > "$(cat "$d/work")/job-start"
fi
echo "tokens used"
echo "1,00$n"
"""
# flock -w N -E 75 LOCK CMD..., timeout -k 30 LIMIT CMD..., setpriv 4 options CMD...
FAKE_FLOCK = '#!/bin/bash\nshift 5\nexec "$@"\n'
FAKE_TIMEOUT = '#!/bin/bash\necho "$3" >> "$TIMEOUT_LOG"\nshift 3\nexec "$@"\n'
FAKE_SETPRIV = '#!/bin/bash\nshift 4\nexec "$@"\n'


def main():
    src = WORKFLOW.read_text()
    review = job(src, "review")
    lib = dedent(once(r"cat > \"\$WORK/lib\.sh\" <<'LIB'\n(.*?)\n          LIB\n", review, "lib.sh"))
    fok = once(r"\n(findings_ok\(\) \{\n.*?\n\})\n", lib, "findings_ok")
    # The real lock_wait: a pass whose lock wait has no time left dies before codex starts.
    lockw = once(r"\n(lock_wait\(\) \{\n.*?\n\})(?:\n|\Z)", lib, "lock_wait")
    codex = step(review, "Review the head with codex as uid 1000")
    post = step(review, "Post the verdict")
    # v5.21.2: from pass_fail, which codex_pass's soft mode calls, defined just before it.
    passes = dedent(once(r"\n(          pass_fail\(\) \{ # SOFT MESSAGE\n.*?printf '%s' \"\$passes\" > \"\$WORK/passes\"\n)",
                         codex, "codex_pass, the first pass and the continuation loop"))
    verdict = dedent(once(r"\n(            findings_ok \"\$WORK/findings\.json\" \|\|\n.*?\n            fi\n)", post, "the verdict block"))

    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        bindir = root / "bin"
        bindir.mkdir()
        for name, text in (("codex", FAKE_CODEX), ("flock", FAKE_FLOCK), ("timeout", FAKE_TIMEOUT), ("setpriv", FAKE_SETPRIV)):
            (bindir / name).write_text(text)
            (bindir / name).chmod(0o755)
        work, fake, out, master = root / "work", root / "fake", root / "out", root / "master"
        files = "a.go\nb.go\nc.go\nd.go\ndocs/x.md"

        def run(answers, left=4000, limit=1500, consume=None, forge="gitea", loop=None):
            for d in (work, fake, out, master):
                subprocess.run(["rm", "-rf", str(d)], check=True)
                d.mkdir()
            (master / "review-pending").mkdir()
            (fake / "work").write_text(str(work))
            for i, a in enumerate(answers, 1):
                (fake / f"answer{i}.json").write_text(json.dumps(a))
            for i, s in (consume or {}).items():
                (fake / f"consume{i}").write_text(str(s))
            (work / "prompt.md").write_text("PROMPT\n")
            (work / "job-start").write_text(str(int(time.time()) - JOB_BUDGET + left + RESERVE))
            harness = f"""set -euo pipefail
WORK=$1; OUT=$2; CODEX_JOB_HOME=$3; CODEX_MASTER=$4
JOB_BUDGET={JOB_BUDGET}; limit={limit}; mark=m4rk; MODEL=gpt-test; EFFORT=high; REVIEW_SCHEMA=/dev/null
FORGE={forge}; GITHUB_RUN_ID=77; GITHUB_RUN_ATTEMPT=1; GITHUB_REPOSITORY=o/r; TIER=default
files=$'{files.replace(chr(10), "\\n")}'
runner_dirs=()
die() {{ echo "DIE: $*"; exit 7; }}
{lockw}
leaks() {{ return 1; }}
codex_probe() {{ return 1; }}
codex_unavailable() {{ die "unavailable: $*"; }}
as_codex() {{ case "$1" in head) "$@" ;; *) return 0 ;; esac; }}  # never the real kill of every uid 1000 process
{fok}
{passes if loop is None else loop}
"""
            env = dict(os.environ, PATH=f"{bindir}:{os.environ['PATH']}", TIMEOUT_LOG=str(root / "timeouts"))
            (root / "timeouts").unlink(missing_ok=True)
            p = subprocess.run(["bash", "-c", harness, "bash", str(work), str(out), str(fake), str(master)],
                               capture_output=True, text=True, env=env, timeout=120)
            calls = int((fake / "n").read_text()) if (fake / "n").exists() else 0
            prompts = [(fake / f"prompt{i}").read_text() for i in range(1, calls + 1)]
            res = {
                "rc": p.returncode, "log": p.stdout + p.stderr, "calls": calls, "prompts": prompts,
                "unread": (work / "unread").read_text() if (work / "unread").exists() else None,
                "passes": (work / "passes").read_text() if (work / "passes").exists() else None,
                "merged": json.loads((work / "findings.json").read_text()) if (work / "findings.json").exists() else None,
                "seconds": (work / "codex-seconds").read_text().splitlines() if (work / "codex-seconds").exists() else [],
                "tokens": (work / "codex-tokens").read_text().splitlines() if (work / "codex-tokens").exists() else [],
                "limits": (root / "timeouts").read_text().split() if (root / "timeouts").exists() else [],
                "ledger": "".join(f.read_text() for f in (master / "review-pending").iterdir()).splitlines(),
            }
            return res

        def given(prompt):
            m = re.search(r"BEGIN-UNREAD-m4rk\n(.*?)\nEND-UNREAD-m4rk", prompt, re.S)
            return m.group(1).split("\n") if m else None

        # ---- L ---------------------------------------------------------------
        r = run([doc([finding("P2", "one")], ["a.go", "b.go", "c.go"], "first"),
                 doc([finding("P2", "two", "a.go", 4), finding("P2", "one")], ["b.go", "c.go"], "second"),
                 doc([finding("P3", "three", "c.go", 9), finding("P2", "two", "a.go", 4)], [], "third")], forge="github")
        check(r["rc"] == 0 and r["calls"] == 3 and r["passes"] == "3",
              f"L1 each pass reads some of its files: three passes run (rc={r['rc']} calls={r['calls']} passes={r['passes']!r} {r['log'][-300:]})")
        check(r["unread"] == "" and r["merged"]["unread"] == [], f"L2 the third reads the rest: nothing unread, so a verdict ({r['unread']!r})")
        titles = sorted(f["title"] for f in r["merged"]["findings"])
        check(titles == ["one", "three", "two"], f"L3 the findings of all three passes are merged, none twice ({titles})")
        check(r["merged"]["summary"] == "first\n\nsecond\n\nthird", f"L4 the summaries of every pass are kept, in order ({r['merged']['summary']!r})")
        check(given(r["prompts"][0]) is None and given(r["prompts"][1]) == ["a.go", "b.go", "c.go"]
              and given(r["prompts"][2]) == ["b.go", "c.go"],
              f"L5 each continuation pass is given only the files still unread, fenced as data ({[given(p) for p in r['prompts']]})")
        check(all(p.startswith("PROMPT\n") for p in r["prompts"]) and r["prompts"][1].split("## Continuation")[1].split("BEGIN-UNREAD")[0]
              == r["prompts"][2].split("## Continuation")[1].split("BEGIN-UNREAD")[0],
              "L6 every pass runs the same prompt; the continuation text is the same on every continuation pass")
        check(r["limits"] == ["1500", "1500", "1500"], f"L7 each pass is limited as the first (at most its limit) ({r['limits']})")
        r = run([doc([], ["a.go"]), doc([], [])], left=4000, limit=1500, consume={1: 3100})
        check(r["calls"] == 2 and len(r["limits"]) == 2 and 820 <= int(r["limits"][1]) <= 840,
              f"L8 ... and no more than the job has left after the reserve and the 60 s lock margin ({r['limits']})")
        r = run([doc([finding("P2")], [])])
        check(r["rc"] == 0 and r["calls"] == 1 and r["passes"] == "1" and r["unread"] == "",
              f"L9 nothing unread after the first pass: no continuation, one pass ({r['calls']} {r['passes']!r})")
        r = run([doc([finding("P2")])])
        check(r["rc"] == 0 and r["calls"] == 1 and r["unread"] == "", "L10 the image before `unread` (no key): nothing unread")

        # ---- S ---------------------------------------------------------------
        r = run([doc([], ["a.go", "b.go"]), doc([finding("P2", "x")], ["b.go", "a.go"]), doc([], [])])
        check(r["rc"] == 0 and r["calls"] == 2 and r["passes"] == "2" and r["unread"] == "b.go\na.go"
              and "Codex pass 2 read none of the 2 changed files it was given" in r["log"],
              f"S1 a pass that reads none of its files ends the loop, the files stay unread ({r['calls']} {r['unread']!r} {r['log'][-300:]})")
        check([f["title"] for f in r["merged"]["findings"]] == ["x"], "S2 ... and that pass's findings are kept")
        r = run([doc([], ["a.go", "b.go", "c.go"]), doc([], ["b.go", "c.go"]), doc([], [])], left=1700, consume={2: 1200})
        check(r["rc"] == 0 and r["calls"] == 2 and r["passes"] == "2" and r["unread"] == "b.go\nc.go"
              and re.search(r"No time left for a continuation pass \(-?[0-9]+ s\); 2 changed files stay unread after codex pass 2\.", r["log"]),
              f"S3 under 600 s left after a pass that made progress: the loop stops ({r['calls']} {r['unread']!r} {r['log'][-300:]})")
        r = run([doc([], ["a.go"])], left=4000, consume={1: 3401})
        check(r["rc"] == 0 and r["calls"] == 1 and r["passes"] == "1" and r["unread"] == "a.go"
              and "stay unread after codex pass 1." in r["log"],
              f"S4 under 600 s left after the first pass: no continuation ({r['calls']} {r['log'][-300:]})")
        r = run([doc([], ["a.go", "b.go", "c.go", "d.go"]), doc([], ["b.go", "c.go", "d.go"]), doc([], ["c.go", "d.go"]),
                 doc([], ["d.go"]), doc([], [])], left=4000, consume={1: 900, 2: 900, 3: 900, 4: 900})
        check(r["calls"] == 4 and r["unread"] == "d.go" and r["limits"][:1] == ["1500"],
              f"S5 passes repeat until the time runs out, never past it ({r['calls']} {r['limits']} {r['unread']!r})")
        check(len(r["limits"]) == 4 and all(600 <= int(x) <= 1500 for x in r["limits"][1:]),
              f"S6 no continuation pass starts with under 600 s or over the first pass's limit ({r['limits']})")

        # ---- M: the lock margin ----------------------------------------------
        # Pass 3 takes the rest of the job (1300 s left, under the 1500 s limit).
        margin = [doc([finding("P2", "one")], ["a.go", "b.go", "c.go"]), doc([finding("P2", "two")], ["b.go"]),
                  doc([finding("P2", "three")], [])]
        r = run(margin, left=2500, consume={2: 1200})
        check(r["rc"] == 0 and r["calls"] == 3 and r["unread"] == "" and len(r["limits"]) == 3 and 1220 <= int(r["limits"][2]) <= 1240
              and sorted(f["title"] for f in r["merged"]["findings"]) == ["one", "three", "two"],
              f"M1 a pass that takes the rest of the job takes the lock under the real lock_wait and reaches the verdict "
              f"(rc={r['rc']} calls={r['calls']} {r['limits']} {r['log'][-300:]})")
        old = passes.replace(" - 30 - 440 - lock_margin ))", " - 30 - 440 ))")
        check(old != passes, "M2 the margin is in the continuation's time")
        r = run(margin, left=2500, consume={2: 1200}, loop=old)
        check(r["rc"] == 7 and r["calls"] == 2 and r["unread"] is None and r["passes"] is None,
              f"M3 without the margin the same pass dies in lock_wait before codex starts, and no verdict is reached (rc={r['rc']} calls={r['calls']})")
        r = run([doc([], ["a.go"]), doc([], [])], left=4000, consume={1: 3345})
        check(r["rc"] == 0 and r["calls"] == 1 and r["unread"] == "a.go"
              and re.search(r"No time left for a continuation pass \(59[0-5] s\)", r["log"]),
              f"M4 the rest of the job less the margin under 600 s: no pass ({r['calls']} {r['log'][-200:]})")
        check("lock_margin=60\n" in codex and codex.count("lock_margin") == 3,
              "M5 the margin is one named constant, used once in the continuation's time")

        # ---- U ---------------------------------------------------------------
        r = run([doc([], ["/etc/passwd", "not/in/change.go"])])
        check(r["calls"] == 1 and r["unread"] == "", f"U1 paths outside the change are ignored ({r['calls']} {r['unread']!r})")
        r = run([doc([], ["a.go", "invented.go", "../a.go"]), doc([], ["a.go", "zzz.go", "c.go"])])
        check(given(r["prompts"][1]) == ["a.go"], f"U2 only changed paths are given to the next pass ({given(r['prompts'][1])})")
        check(r["calls"] == 2 and r["unread"] == "a.go" and r["merged"]["unread"] == ["a.go"],
              f"U3 a pass's invented path, or a changed file it was not given, is not unread ({r['unread']!r} {r['merged']['unread']})")
        r = run([doc([], ["a.go", "a.go", "b.go"]), doc([], ["a.go", "a.go"]), doc([], ["a.go"])])
        check(given(r["prompts"][1]) == ["a.go", "b.go"] and r["calls"] == 3 and r["unread"] == "a.go",
              f"U4 a path listed twice counts once: progress is the set of files ({[given(p) for p in r['prompts']]} {r['calls']})")

        # ---- A ---------------------------------------------------------------
        r = run([doc([], ["a.go", "b.go"]), doc([], ["b.go"]), doc([], [])], forge="github")
        check(r["calls"] == 3 and len(r["seconds"]) == 3 and all(re.fullmatch(r"[0-9]+", s) for s in r["seconds"]),
              f"A1 one seconds line per pass ({r['seconds']})")
        check(r["tokens"] == ["1001", "1002", "1003"], f"A2 one tokens line per pass ({r['tokens']})")
        check(r["ledger"] == ["77-1 default 1001", "77-1 default 1002", "77-1 default 1003"],
              f"A3 one review-pending ledger line per pass on GitHub ({r['ledger']})")
        r = run([doc([], ["a.go"]), doc([], [])], forge="gitea")
        check(len(r["seconds"]) == 2 and len(r["tokens"]) == 2 and r["ledger"] == [],
              f"A4 on Gitea: the seconds and tokens per pass, no ledger ({r['seconds']} {r['ledger']})")

        # ---- V ---------------------------------------------------------------
        def decide(d, unread, npasses):
            (work / "findings.json").write_text(json.dumps(d))
            (work / "unread").write_text(unread)
            (work / "passes").unlink(missing_ok=True)
            if npasses is not None:
                (work / "passes").write_text(npasses)
            harness = f"""set -euo pipefail
WORK=$1
die() {{ echo "DIE: $*"; exit 7; }}
{fok}
{verdict}
echo "EVENT=$event"
"""
            p = subprocess.run(["bash", "-c", harness, "bash", str(work)], capture_output=True, text=True, timeout=60)
            return p.returncode, p.stdout + p.stderr

        rc, o = decide(doc([finding("P2")], ["a.go", "b.go"]), "a.go\nb.go", "3")
        check(rc == 7 and "review incomplete: 2 changed files still unread after codex pass 3, so no verdict: a.go b.go" in o
              and "EVENT=" not in o, f"V1 files unread, no blocking finding: no verdict; the failure names the last pass ({o})")
        rc, o = decide(doc([finding("P1")], ["a.go"]), "a.go", "2")
        check(rc == 0 and "EVENT=REQUEST_CHANGES" in o, f"V2 a blocking finding with a file unread: REQUEST_CHANGES ({o})")
        rc, o = decide(doc([finding("P2")], []), "", "2")
        check(rc == 0 and "EVENT=APPROVED" in o, f"V3 every file read after the passes: APPROVED ({o})")
        rc, o = decide(doc([finding("P2")], ["a.go"]), "a.go", None)
        check(rc == 7 and "left no count of its codex passes" in o and "EVENT=" not in o,
              f"V4 files unread and no pass count: fails, no verdict ({o})")
        rc, o = decide(doc([finding("P2")], ["a.go"]), "a.go", "2; rm")
        check(rc == 7 and "left no count of its codex passes" in o, f"V5 a pass count that is not a number: fails ({o})")

        # ---- W ---------------------------------------------------------------
        check(re.match(r"# code-review-template: v5\.(21\.([1-9]|[1-9][0-9])|(2[2-9]|[3-9][0-9])\.[0-9]+) ", src) is not None, "W1 code-review.yml is v5.21.1 or later")
        check("INCOMPLETE IS NOT A FINDING (v5.12.15, v5.21.1" in codex and "while [ -n \"$unread\" ]; do" in codex,
              "W2 the continuation pass is a loop")
        check("after the continuation pass" not in src, "W3 no text says there is one continuation pass")
        cl = WORKFLOW.parent / "CHANGELOG-code-review.md"
        body = cl.read_text().split("```text\n", 1)[-1] if cl.is_file() else ""
        e = ("\n" + body).split("\n# v5.21.1 ", 1)
        check(re.match(r"# v5\.(21\.([1-9]|[1-9][0-9])|(2[2-9]|[3-9][0-9])\.[0-9]+) ", body) is not None and len(e) == 2 and "\n# v5.21.0 " in e[1]
              and "code-review-v5211-tests.py" in e[1].split("\n# v5.21.0 ")[0],
              "W4 the changelog has the v5.21.1 entry, after any later ones, naming this suite, then v5.21.0")
        # The template table and Docs Gate are the handbook's; a repository's copy (.github/workflows/testdata/) has neither.
        handbook = len(HERE.parents) > 3 and HERE.parent.name == "github-actions" and HERE.parents[1].name == "templates"
        rd = WORKFLOW.parent / "README.md"
        if handbook and rd.is_file():  # a repository README is not the template table
            check(re.search(r"\| `code-review\.yml` \| v5\.(21\.([1-9]|[1-9][0-9])|(2[2-9]|[3-9][0-9])\.[0-9]+) \\|", rd.read_text()) is not None
                  and "testdata/code-review-v5211-tests.py" in rd.read_text(),
                  "W5 the README row is v5.21.1 or later and names this suite")
        docs = HERE.parents[3] / ".github" / "workflows" / "docs-ci.yml" if handbook else None
        if docs is not None and docs.is_file():
            check("testdata/code-review-v5211-tests.py" in docs.read_text(), "W6 Docs Gate runs this suite")

    print(f"{'ALL PASS' if not FAILS else f'{len(FAILS)} FAILED'} (code-review v5.21.1)")
    sys.exit(1 if FAILS else 0)


main()
