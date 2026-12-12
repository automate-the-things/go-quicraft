"""Tests for code-review v5.16.2 (Tenant Agent order 20:52Z, 2026-12-05).

The GPU host went down. The owner's order: no local-model review; Codex, with
a Claude or Tenant review as the fallback. v5.16.2 puts the review-opencode
job (pre-review and fallback) behind one switch, the repository or
organisation variable REVIEW_GPU, off by default.

  V  line 1 and the header entry
  E  the workflow env reads the switch: `on` or `true` is on, else off
  J  the review-opencode job's `if:` requires the switch on
  U  codex_unavailable, run in bash: off -> the needs-a-Claude-or-Tenant-review
     error and no skip; on -> the v5.15.0 warning
  C  the unavailable comment: off -> names the Claude or Tenant review; the
     step files no review (comments only)

From v5.17.0 (owner ruling 1856) Codex-unavailable always hands the head to
code-review-claude.yml, whatever REVIEW_GPU says, and the local model never
stands in; U and C then check that replacement (V, E and J stand unchanged).
The v5.17.0 behaviour itself is tested in code-review-v5170p1-tests.py.

Run: python3 -I software/templates/github-actions/testdata/code-review-v5162-tests.py [code-review.yml]
"""
import os
import pathlib
import re
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
# v5.20.0: the version history ships beside the workflow (CHANGELOG-code-review.md);
# the header checks read the header and it, in that order.
_CL = WORKFLOW.parent / "CHANGELOG-code-review.md"
CHANGELOG = _CL.read_text().split("```text\n", 1)[-1].rsplit("```", 1)[0] if _CL.is_file() else ""
FAILS = []
NEEDS = "needs a Claude or Tenant review"


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(2)


def check(ok, what):
    print(f"{'ok  ' if ok else 'FAIL'} {what}")
    if not ok:
        FAILS.append(what)


def once(pattern, text, what):
    m = re.findall(pattern, text, re.S)
    if len(m) != 1:
        fatal(f"{what}: {len(m)} matches")
    return m[0]


def job(src, name):
    return once(r"\n  " + re.escape(name) + r":\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)", src, f"the job '{name}'")


def fn(text, name):
    body = once(r"\n(          " + re.escape(name) + r"\(\) \{.*?\n          \}\n)", "\n" + text, f"the function {name}")
    return "\n".join(l[10:] if l.startswith(" " * 10) else l for l in body.split("\n"))


def section_v(src):
    check(re.match(r"# code-review-template: v5\.(16\.([2-9]|\d\d+)|(1[7-9]|[2-9]\d)\.\d+) --", src) is not None,
          "V1 line 1 is v5.16.2 or later")
    head = src.split("\njobs:\n", 1)[0] + "\n" + CHANGELOG
    check("\n# v5.16.2 (2026-12-05, Tenant Agent order 20:52Z" in head and "code-review-v5162-tests.py" in head,
          "V2 the header has the v5.16.2 entry and names this suite")


def section_e(src):
    env = once(r"\nenv:\n(.*?)\n(?:jobs|concurrency|permissions):", src, "the workflow env")
    # v5.20.0 (ruling 1900): the switch is the route; REVIEW_GPU is gone.
    check("\n  REVIEW_GPU:" not in "\n" + env, "E1 v5.20.0: no REVIEW_GPU switch; only the route starts the GPU job")


def section_j(oc):
    cond = once(r"\n    if: >-\n(.*?)\n    runs-on:", "\n" + oc, "review-opencode's if")
    lines = [l.strip() for l in cond.split("\n")]
    # v5.20.0: the switch, or a trusted, allowed `review:gpu` label on this PR (the runner job's gpu output).
    sw = "&& needs.runner.outputs.gpu == 'true'"
    check(sw in lines, "J1 review-opencode's if: ANDs the switch at the top level")
    # The switch line must sit between top-level && clauses, never inside an || group.
    i = lines.index(sw) if sw in lines else -1
    before = " ".join(lines[:i])
    check(i > 0 and before.count("(") == before.count(")"), "J2 the switch is not nested in an || group")
    check("vars.REVIEW_GPU" not in oc, "J3 nothing in the job reads a REVIEW_GPU switch")


def run_unavailable(cu, gpu, approved):
    with tempfile.TemporaryDirectory() as d:
        out = pathlib.Path(d, "out")
        out.write_text("")
        if approved:
            pathlib.Path(d, "fallback-approved").write_text("")
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "WORK": d, "GITHUB_OUTPUT": str(out),
               "EVENT_SHA": "abc123", "REVIEW_GPU": gpu}
        r = subprocess.run(["bash", "-c", "set -euo pipefail\n" + cu + "\ncodex_unavailable 'usage limit'\necho RETURNED\n"],
                           capture_output=True, text=True, timeout=30, env=env)
        return r.returncode, r.stdout + r.stderr, out.read_text(), pathlib.Path(d, "codex-unavailable").read_text()


def v517(src):
    return re.match(r"# code-review-template: v5\.(1[7-9]|[2-9]\d)\.\d+ --", src) is not None


def section_u17(review):
    cu = fn(review, "codex_unavailable")
    for gpu in ("off", "on"):
        rc, o, gho, why = run_unavailable(cu, gpu, True)
        check(rc == 0 and "RETURNED" in o and "code-review-claude.yml" in o,
              f"U1 v5.17.0 {gpu}: the annotation names the Claude review (code-review-claude.yml)")
        check("review-opencode job reviews this head" not in o and "fallback approval" not in o,
              f"U2 v5.17.0 {gpu}: no local-model review or GPU approval stands in")
        check("unavailable=true" in gho and "skip=" not in gho and "usage limit" in why,
              f"U3 v5.17.0 {gpu}: unavailable=true is set, no skip, the reason is kept (the job stays red)")


def section_c17(review):
    step = once(r"\n(          marker=\"<!-- codex-review:error head=\$EVENT_SHA -->\".*?> \"\$WORK/comment\.json\"\n)",
                "\n" + review, "the unavailable comment step")
    check("REVIEW_GPU" not in step, "C1 v5.17.0: the comment does not depend on the switch")
    check("code-review-claude.yml" in step and "local model reviews this head" not in step,
          "C2 v5.17.0: the comment names the Claude review, no local-model claim")
    tail = review.split('marker="<!-- codex-review:error head=$EVENT_SHA -->"', 1)[1]
    tail = re.split(r"\n      - name: ", tail, maxsplit=1)[0]
    check("/reviews" not in tail and "APPROVE" not in tail.replace("APPROVE or REQUEST_CHANGES", ""),
          "C4 the unavailable step files no review")


def section_u(review):
    cu = fn(review, "codex_unavailable")
    rc, o, gho, why = run_unavailable(cu, "off", False)
    check(rc == 0 and "RETURNED" in o and f"::error::" in o and NEEDS in o and "abc123" in o,
          "U1 off: the error annotation names the head and the Claude or Tenant review")
    check("review-opencode job reviews this head" not in o, "U2 off: no claim that the local model reviews it")
    check("unavailable=true" in gho and "skip=" not in gho and "usage limit" in why,
          "U3 off: unavailable=true is set, no skip, the reason is kept (the job stays red)")
    rc, o, gho, _ = run_unavailable(cu, "on", False)
    check(rc == 0 and "The review-opencode job reviews this head in its place" in o and NEEDS not in o,
          "U4 on: the v5.15.0 warning, unchanged")


def section_c(review):
    step = once(r"\n(          marker=\"<!-- codex-review:error head=\$EVENT_SHA -->\".*?> \"\$WORK/comment\.json\"\n)",
                "\n" + review, "the unavailable comment step")
    off = once(r'if \[ -s "\$WORK/codex-unavailable" \] && \[ "\${REVIEW_GPU:-off}" != on \]; then\n(.*?)\n          elif', step,
               "the off branch")
    check(NEEDS in off and "no approval is filed" in off, "C1 off: the comment names the Claude or Tenant review, no approval")
    check("local model reviews this head" not in off, "C2 off: no local-model claim")
    check(re.search(r'elif \[ -s "\$WORK/codex-unavailable" \] && \[ "\$FORGE" = github \]; then\n\s+fallback="Codex is unavailable[^\n]*The local model reviews', step) is not None,
          "C3 on: the v5.15.0 GitHub text is kept")
    tail = review.split('marker="<!-- codex-review:error head=$EVENT_SHA -->"', 1)[1]
    tail = re.split(r"\n      - name: ", tail, maxsplit=1)[0]
    check("/reviews" not in tail and "APPROVE" not in tail.replace("APPROVE or REQUEST_CHANGES", ""),
          "C4 the unavailable step files no review")


def main():
    if not WORKFLOW.is_file():
        fatal(f"no workflow at {WORKFLOW}")
    src = WORKFLOW.read_text()
    section_v(src)
    section_e(src)
    section_j(job(src, "review-opencode"))
    review = job(src, "review")
    if v517(src):
        section_u17(review)
        section_c17(review)
    else:
        section_u(review)
        section_c(review)
    print(f"{'ALL PASS (code-review v5.16.2)' if not FAILS else f'{len(FAILS)} FAILED'}")
    sys.exit(1 if FAILS else 0)


if __name__ == "__main__":
    main()
