#!/usr/bin/env python3
"""code-review.yml v5.20.6 tests: the blocking set is a repository variable.

REVIEW_BLOCKING (vars) names the priorities whose findings make the Codex verdict
REQUEST_CHANGES, space-separated. Unset, it is "P0 P1". Any token outside P0..P3, or a
set without P0, fails closed to "P0 P1". The verdict body's last line states the set in
force. An APPROVED verdict that carries P1 findings lists them in full and adds one line
<!-- codex-review:tracked p1=<n> -->.

Behavioural: the post step's blocking_set function runs under bash, and its decision and
body jq programs run under jq, on findings for each case.

  B  the set in force: unset, blank, 'P0', 'P0 P1', reordered and repeated, bad values
  D  the verdict: which findings request changes under each set
  M  the body: the last line, the findings listed in full, the tracked line
  W  wiring and documentation

Run: python3 -I software/templates/github-actions/testdata/code-review-v5206-tests.py [code-review.yml]
"""
import json
import pathlib
import re
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
WF = WORKFLOW.read_text()
_CL = WORKFLOW.parent / "CHANGELOG-code-review.md"
CHANGELOG = _CL.read_text() if _CL.is_file() else ""
HANDBOOK = HERE.parent.parts[-3:] == ("software", "templates", "github-actions") and len(sys.argv) == 1
failed = 0


def check(name, ok, detail=""):
    global failed
    print(f"{'ok  ' if ok else 'FAIL'} {name}{': ' + detail if detail and not ok else ''}")
    if not ok:
        failed += 1


def job(name):
    m = re.search(rf"^  {name}:\n(.*?)(?=^  [A-Za-z_-]+:\n|\Z)", WF, re.S | re.M)
    return m.group(0) if m else ""


def step(jobtext, step_id):
    """The step with this id: its env and its run block, dedented."""
    m = re.search(rf"^        id: {step_id}\n(.*?)(?=^      - |\Z)", jobtext, re.S | re.M)
    if not m:
        return "", ""
    text = m.group(1)
    r = re.search(r"^        run: \|\n((?:^ {10}.*\n|^\n)+)", text, re.M)
    run = "".join(line[10:] if line.strip() else "\n" for line in r.group(1).splitlines(True)) if r else ""
    return text.split("        run: |", 1)[0], run


ENV, POST = step(job("review"), "post")
m = re.search(r"^( *)blocking_set\(\) \{[^\n]*\n.*?^\1\}\n", POST, re.S | re.M)
FUNC = m.group(0) if m else ""
m = re.search(r"""jq -e --arg b "\$BLOCKING" '([^']*)' "\$WORK/findings.json\"""", POST)
DECIDE = m.group(1) if m else ""
m = re.search(r"""--arg n "\$unread" '\n(.*?)' \\\n *"\$WORK/findings\.json" > "\$WORK/body\.md\"""", POST, re.S)
BODY = m.group(1) if m else ""
check("X the post step has blocking_set, the decision and the body programs", bool(FUNC and DECIDE and BODY),
      f"func={bool(FUNC)} decide={bool(DECIDE)} body={bool(BODY)}")


def blocking(value):
    """The set blocking_set gives for REVIEW_BLOCKING=value (None: unset), and its stderr."""
    script = FUNC + 'blocking_set "${REVIEW_BLOCKING:-}"\n'
    env = {"PATH": "/usr/bin:/bin"}
    if value is not None:
        env["REVIEW_BLOCKING"] = value
    r = subprocess.run(["bash", "-c", script], capture_output=True, text=True, env=env, timeout=30)
    return r.stdout.strip(), r.stderr


def decide(bset, findings):
    """REQUEST_CHANGES when the decision program finds a blocking finding, else APPROVED."""
    r = subprocess.run(["jq", "-e", "--arg", "b", bset, DECIDE], input=json.dumps({"summary": "s", "findings": findings}),
                       capture_output=True, text=True, timeout=30)
    return "REQUEST_CHANGES" if r.returncode == 0 else "APPROVED"


def body(bset, findings, event=None):
    event = event or decide(bset, findings)
    args = {"e": event, "s": "a" * 40, "m": "gpt", "f": "high", "u": "https://example.invalid/run", "p": "",
            "x": "", "r": "1", "o": "", "n": ""}
    cmd = ["jq", "-r"] + [a for k, v in args.items() for a in ("--arg", k, v)] + [BODY]
    r = subprocess.run(cmd, input=json.dumps({"summary": "The summary.", "findings": findings}),
                       capture_output=True, text=True, timeout=30, env={"PATH": "/usr/bin:/bin", "BLOCKING": bset})
    check(f"M jq runs on the body program (set {bset!r})", r.returncode == 0, r.stderr[-300:])
    return r.stdout


def f(p, title="t", body="b"):
    return {"priority": p, "title": f"{p} {title}", "body": body, "file": "x.go", "line": 3}


# ---- B: the set in force -----------------------------------------------------------------------
for value, want, warn in [
    (None, "P0", False),             # unset: only a P0 blocks (v5.24.1)
    ("", "P0", False),               # blank, as GitHub gives an unset variable
    ("   ", "P0", False),
    ("P0", "P0", False),
    ("P0 P1", "P0 P1", False),
    ("P1  P0\tP1", "P0 P1", False),  # reordered, repeated, tabs
    ("P0 P1 P2", "P0 P1 P2", False),
    ("P0 P4", "P0 P1", True),        # a token outside P0..P3
    ("p0", "P0 P1", True),
    ("P0,P1", "P0 P1", True),
    ("none", "P0 P1", True),
    ("P1", "P0 P1", True),           # a set without P0
    ("P2 P3", "P0 P1", True),
    ("P0 $(id)", "P0 P1", True),
]:
    got, err = blocking(value)
    check(f"B REVIEW_BLOCKING={value!r} -> {want!r}{' with a warning' if warn else ''}",
          got == want and (("::warning::" in err) == warn), f"got {got!r}, stderr {err.strip()[:200]!r}")

# ---- D: the verdict ----------------------------------------------------------------------------
P0, P1, P2, P3 = f("P0"), f("P1"), f("P2"), f("P3")
for bset, findings, want in [
    ("P0 P1", [P0], "REQUEST_CHANGES"),
    ("P0 P1", [P1, P2], "REQUEST_CHANGES"),
    ("P0 P1", [P2, P3], "APPROVED"),
    ("P0 P1", [], "APPROVED"),
    ("P0", [P0, P1], "REQUEST_CHANGES"),
    ("P0", [P1, P1, P2], "APPROVED"),
    ("P0", [P3], "APPROVED"),
    ("P0 P1 P2", [P2], "REQUEST_CHANGES"),
]:
    check(f"D set {bset!r}, findings {[x['priority'] for x in findings]} -> {want}", decide(bset, findings) == want)
bad, _ = blocking("P7")
check("D a bad value: a P1 still requests changes (fail closed)", decide(bad, [P1]) == "REQUEST_CHANGES")
unset, _ = blocking(None)
check("D unset: a P1 is approved, a P0 requests changes (v5.24.1)",
      decide(unset, [P1]) == "APPROVED" and decide(unset, [P0, P1]) == "REQUEST_CHANGES")

# ---- M: the body -------------------------------------------------------------------------------
def last(text):
    return [l for l in text.splitlines() if l.strip()][-1]


b = body("P0 P1", [P1, P2])
check("M 'P0 P1': the last line is unchanged", last(b) == "P0 and P1 request changes; P2 and P3 are advisory.", last(b))
check("M 'P0 P1', a P1: Request changes, no tracked line", "## Codex review: Request changes" in b and "codex-review:tracked" not in b)
b = body("P0", [P1, f("P1", "second", "line one\nline two"), P2])
check("M 'P0': the last line", last(b) == "P0 requests changes; P1 is tracked as an issue and gates the row; P2 and P3 are advisory.", last(b))
check("M 'P0', two P1s: Approve, both listed in full", "## Codex review: Approve" in b and "**P1** P1 t" in b
      and "**P1** P1 second" in b and "  line one\n  line two" in b and "**P2** P2 t" in b, b)
check("M 'P0', two P1s: one tracked line, p1=2", b.count("<!-- codex-review:tracked") == 1 and "\n<!-- codex-review:tracked p1=2 -->\n" in b, b)
check("M the tracked line is not the last line; the set is", last(b).startswith("P0 requests changes"))
check("M the verdict marker stays the first line", b.startswith("<!-- codex-review:verdict head=" + "a" * 40 + " round=1 -->\n"), b[:120])
b = body("P0", [P2])
check("M 'P0', no P1: no tracked line", "codex-review:tracked" not in b and "## Codex review: Approve" in b)
b = body("P0", [P0, P1])
check("M 'P0', a P0 and a P1: Request changes, no tracked line (the P1 stays listed)",
      "## Codex review: Request changes" in b and "codex-review:tracked" not in b and "**P1** P1 t" in b)
b = body("P0 P1 P2", [P3])
check("M 'P0 P1 P2': the last line", last(b) == "P0, P1 and P2 request changes; P3 is advisory.", last(b))
b = body(bad, [P2])
check("M a bad value: the last line states P0 P1, the set in force", last(b) == "P0 and P1 request changes; P2 and P3 are advisory.", last(b))

# ---- W: wiring and documentation ---------------------------------------------------------------
check("W code-review.yml is v5.20.6 or later", re.match(r"# code-review-template: v5\.(20\.([6-9]|[1-9][0-9])|(2[1-9]|[3-9][0-9])\.[0-9]+) ", WF) is not None, WF[:40])
check("W the post step reads REVIEW_BLOCKING from the repository variables, never a secret",
      "          REVIEW_BLOCKING: ${{ vars.REVIEW_BLOCKING }}\n" in ENV and "secrets.REVIEW_BLOCKING" not in WF)
check("W blocking_set is called with the variable; the decision and the body use its set",
      'BLOCKING=$(blocking_set "${REVIEW_BLOCKING:-}"); export BLOCKING\n' in POST
      and POST.index("BLOCKING=$(") < POST.index('jq -e --arg b "$BLOCKING"') < POST.index('jq -r --arg e "$event"')
      and "env.BLOCKING" in BODY)
check("W the fixed P0-or-P1 test is gone from the verdict", '.priority == "P0" or .priority == "P1"' not in WF)
check("W the header documents vars.REVIEW_BLOCKING", re.search(r"(?m)^#   vars\.REVIEW_BLOCKING(?: +v5\.20\.6)?: the priorities that request changes", WF) is not None)
check("W the changelog has the v5.20.6 entry, before v5.20.5",
      "# v5.20.6 (2026-12-13)" in CHANGELOG and CHANGELOG.index("# v5.20.6 (2026-12-13)") < CHANGELOG.index("\n# v5.20.5 "))
if HANDBOOK:
    root = HERE.parents[3]
    rd = (HERE.parent / "README.md").read_text()
    check("W the README row is v5.20.6 or later and names REVIEW_BLOCKING",
          re.search(r"\| `code-review\.yml` \| v5\.(20\.([6-9]|[1-9][0-9])|(2[1-9]|[3-9][0-9])\.[0-9]+) \|", rd) is not None and "REVIEW_BLOCKING" in rd)
    check("W docs-ci runs this suite", "code-review-v5206-tests.py" in (root / ".github/workflows/docs-ci.yml").read_text())

print(f"\n{failed} failed")
sys.exit(1 if failed else 0)
