"""Tests for ci-template v1.53 (Tenant Agent on trusted-firmware #821): CI Gate
posts no result for a cancelled run off pull_request (main push, schedule,
dispatch), and on a pull request a cancelled run always leaves a FAILED gate,
never a passing or skipped one (G3, G7-G9: the step itself is run with each
need cancelled).

main's concurrency group is main-{event}, so a newer push cancels the older
main run. An always() gate read the cancelled needs and failed, and every
superseded main commit showed a red gate. The gate's `if:` is evaluated here
for each event and run state:

v1.67 (the Tenant Agent's order 2026-12-01 18:17Z): with the repository
variable CI_MERGE_QUEUE `true`, a pull request's gate takes !cancelled() and
the merge_group gate keeps always() (G10-G12); a held pull request run
(preflight's verdict `held`) passes as HELD, and nothing else does (G13-G15).
v1.70 (the Codex review of go-xkms #2518): the held branch is CI Gate's own
step, `Report a held run (v1.70)`, which passes only under CI_MERGE_QUEUE
`true` (G13) and fails otherwise (G16); `Fail closed on any non-success`
runs only when it skipped and fails a held verdict that reaches it (G14,
G15, G17).
v1.73: under the merge queue a draft pull request's run skips CI Gate (G18);
with no merge queue it still runs it, and so fails (G19); a held run that is
not a draft still runs it (G20); a draft verdict from a failed preflight, a
merge_group run or a run that is not held still runs it (G21).

  python3 -I software/templates/github-actions/testdata/ci-gate-cancel-tests.py
"""
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL: this copy lives in test/buildgates/testdata and reads the
# repository's own workflows in .github/workflows.
CI = os.path.join(HERE, "..", "..", "..", ".github", "workflows", "ci.yml")
failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)


def gate_if(text):
    m = re.search(r"\n  ci-gate:\n(?:    .*\n|\s*\n)*?    if: \$\{\{ (.*) \}\}\n", text)
    return m.group(1) if m else None


def evaluate(expr, event, cancelled, verdict="run", queue=False, hold="", preflight="success"):
    """A small evaluator for the gate's expression: status functions, event
    tests, the preflight verdict, hold reason and result, with GitHub's
    && / || / ! precedence."""
    py = expr
    py = py.replace("startsWith(needs.preflight.outputs.hold, 'draft')", repr(hold.startswith("draft")))
    py = re.sub(r"needs\.preflight\.result (==|!=) '([a-z]+)'", lambda m: repr((preflight == m.group(2)) == (m.group(1) == "==")), py)
    py = py.replace("startsWith(github.event_name, 'pull_request')", repr(event.startswith("pull_request")))
    py = py.replace("always()", "True").replace("!cancelled()", repr(not cancelled)).replace("cancelled()", repr(cancelled))
    py = py.replace("success()", repr(not cancelled)).replace("failure()", "False")
    py = re.sub(r"github\.event_name (==|!=) '([a-z_]+)'", lambda m: repr((event == m.group(2)) == (m.group(1) == "==")), py)
    py = re.sub(r"vars\.CI_MERGE_QUEUE (==|!=) '([a-z]+)'", lambda m: repr(((("true" if queue else "") == m.group(2)) == (m.group(1) == "=="))), py)
    py = re.sub(r"needs\.preflight\.outputs\.verdict (==|!=) '([a-z]+)'", lambda m: repr((verdict == m.group(2)) == (m.group(1) == "==")), py)
    py = py.replace("&&", " and ").replace("||", " or ").replace("!(", " not (")
    check(re.fullmatch(r"[\sTrueFalsandort()]*", py) is not None, f"the gate's if: has a term the evaluator does not know: {py}")
    return eval(py, {"__builtins__": {}})


def gate_step(text):
    """The run script of CI Gate's `Fail closed on any non-success` step."""
    m = re.search(r"\n  ci-gate:\n(.*?)\n  [a-z][a-z0-9-]*:\n", text + "\n  end:\n", re.S)
    if not m:
        return None
    s = re.search(r"- name: Fail closed on any non-success\n.*?\n        run: \|\n((?:          .*\n|\s*\n)+)", m.group(1) + "\n", re.S)
    if not s:
        return None
    return "\n".join(line[10:] for line in s.group(1).splitlines())


def run_gate(script, results, guard="run", proof="", pull="true"):
    """Runs the step as a pull request's gate would, each needs.<job>.result
    set from results. Returns (exit code, output)."""
    body = re.sub(r"\$\{\{ needs\.([a-z-]+)\.result \}\}", lambda m: results.get(m.group(1), "success"), script)
    check("${{" not in body, "the gate step has an expression the test does not set")
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "DRAFT": "false", "FULL_TIER": "true",
           "NIGHTLY": "false", "SCHEDULE": "false", "SCHEDULE_GUARD": guard, "PROOF": proof,
           "DOCS_ONLY": "false", "LINT_GATES_SEL": "true", "PULL": pull,
           "HOLD_REASON": "label needs-owner"}
    r = subprocess.run(["bash", "-e", "-c", body], env=env, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


def pr_cancel_cases(text):
    """G7-G9: on a pull request a cancelled run never leaves a passing gate."""
    script = gate_step(text)
    check(script is not None, "no `Fail closed on any non-success` step in CI Gate")
    if script is None:
        return
    jobs = re.findall(r"\$\{\{ needs\.([a-z-]+)\.result \}\}", script)
    check(len(jobs) >= 2, "the gate step reads fewer than two needs results")
    rc, out = run_gate(script, {"soak": "skipped"})
    check(rc == 0, f"G7 control: a PR run with every pr job green fails the gate: {out}")
    for job in jobs:
        for guard, proof in (("run", ""), ("proven", "12345")):
            rc, out = run_gate(script, {"soak": "skipped", job: "cancelled"}, guard, proof)
            check(rc != 0 and f"FAIL {job} (cancelled)" in out,
                  f"G8 a PR run with {job} cancelled (verdict {guard}) leaves a passing CI Gate")
    rc, out = run_gate(script, {j: "cancelled" for j in jobs})
    check(rc != 0, "G9 a PR run with every job cancelled leaves a passing CI Gate")
    # v1.70: the held step passes a held run only under the merge queue; the
    # fail-closed step runs only when it skipped and has no held branch.
    held = {j: "skipped" for j in jobs if j != "preflight"}
    m = re.search(r"\n  ci-gate:\n(.*?)\n  [a-z][a-z0-9-]*:\n", text + "\n  end:\n", re.S)
    hs = re.search(r"- name: Report a held run \(v1\.70\)\n(?:        [^\n]*\n)*?        run: \|\n((?:          [^\n]*\n|\n)*)      - name: Fail closed on any non-success\n", m.group(1)) if m else None
    check(hs is not None, "no `Report a held run (v1.70)` step before `Fail closed on any non-success` in CI Gate")
    if hs is not None:
        hscript = "\n".join(line[10:] for line in hs.group(1).splitlines())
        for queue, want in (("true", 0), ("", 1)):
            r = subprocess.run(["bash", "-e", "-c", hscript], capture_output=True, text=True,
                               env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOLD_REASON": "label needs-owner", "MERGE_QUEUE": queue})
            out = r.stdout + r.stderr
            if want == 0:
                check(r.returncode == 0 and "HELD label needs-owner" in out, f"G13 under the merge queue a held PR run fails CI Gate or does not say HELD: {out}")
            else:
                check(r.returncode != 0 and "HELD label needs-owner" in out, f"G16 with no merge queue a held PR run passes CI Gate or does not name the hold: {out}")
    check("        if: ${{ steps.held.outcome == 'skipped' }}" in (m.group(1) if m else ""),
          "the fail-closed step does not run only when the held step skipped")
    rc, out = run_gate(script, dict(held, preflight="success"), "held", pull="false")
    check(rc != 0, "G14 a held verdict off pull_request (merge_group, push) passes CI Gate")
    rc, out = run_gate(script, dict(held, preflight="failure"), "held")
    check(rc != 0, "G15 a held verdict from a failed preflight passes CI Gate")
    rc, out = run_gate(script, dict(held, preflight="success"), "held")
    check(rc != 0 and "HELD" not in out, f"G17 the fail-closed step passes a held verdict: {out}")

def cases(text, quiet=False):
    expr = gate_if(text)
    check(expr is not None, "no `if:` on the ci-gate job")
    if expr is None:
        return
    # A cancelled run off pull_request posts no gate result.
    for ev in ("push", "schedule", "workflow_dispatch"):
        check(not evaluate(expr, ev, cancelled=True), f"G1 a cancelled {ev} run still runs CI Gate, which reads the cancelled needs and fails")
        check(evaluate(expr, ev, cancelled=False), f"G2 a {ev} run that is not cancelled skips CI Gate: a failed need would pass unseen")
    # A pull request always runs the gate: a skipped required check passes.
    for ev in ("pull_request", "pull_request_target"):
        check(evaluate(expr, ev, cancelled=True), f"G3 a cancelled {ev} run skips CI Gate; a skipped required check counts as passed")
        check(evaluate(expr, ev, cancelled=False), f"G4 a {ev} run skips CI Gate")
    # The schedule guard's busy verdict still skips the gate.
    check(not evaluate(expr, "schedule", cancelled=False, verdict="busy"), "G5 a busy schedule run runs CI Gate")
    check(evaluate(expr, "schedule", cancelled=False, verdict="proven"), "G6 a proven schedule run skips CI Gate")
    # v1.67: under the merge queue a cancelled PR run posts no gate; the queue run keeps always().
    for ev in ("pull_request", "pull_request_target"):
        check(not evaluate(expr, ev, cancelled=True, queue=True), f"G10 with CI_MERGE_QUEUE a cancelled {ev} run still runs CI Gate")
        check(evaluate(expr, ev, cancelled=False, queue=True), f"G11 with CI_MERGE_QUEUE a {ev} run skips CI Gate")
    for q in (False, True):
        check(evaluate(expr, "merge_group", cancelled=True, queue=q), f"G12 a cancelled merge_group run skips CI Gate (queue={q})")
    # v1.73: under the merge queue a draft's held run skips CI Gate; nothing else does.
    for c in (False, True):
        check(not evaluate(expr, "pull_request", cancelled=c, verdict="held", queue=True, hold="draft"),
              f"G18 under the merge queue a draft pull request run (cancelled={c}) still runs CI Gate")
        check(not evaluate(expr, "pull_request", cancelled=c, verdict="held", queue=True, hold="draft, label needs-owner"),
              f"G18 under the merge queue a draft with a hold label (cancelled={c}) still runs CI Gate")
        check(evaluate(expr, "pull_request", cancelled=c, verdict="held", queue=False, hold="draft"),
              f"G19 with no merge queue a draft pull request run (cancelled={c}) skips CI Gate, which a required check reads as passed")
    for h in ("label needs-owner", "conflicts with the base (mergeable_state dirty)"):
        check(evaluate(expr, "pull_request", cancelled=False, verdict="held", queue=True, hold=h),
              f"G20 a held run that is not a draft ({h}) skips CI Gate")
    check(evaluate(expr, "pull_request", cancelled=False, verdict="held", queue=True, hold="draft", preflight="failure"),
          "G21 a draft verdict from a failed preflight skips CI Gate")
    check(evaluate(expr, "pull_request", cancelled=False, verdict="run", queue=True, hold="draft"),
          "G21 a run that preflight did not hold skips CI Gate")
    check(evaluate(expr, "merge_group", cancelled=False, verdict="held", queue=True, hold="draft"),
          "G21 a merge_group run skips CI Gate on a draft reason")


ci = open(CI).read()
cases(ci)
pr_cancel_cases(ci)
# Mutation: a gate step that reads a cancelled need as OK must fail G8.
before = len(failures)
pr_cancel_cases(ci.replace('*) echo "FAIL $1 ($2)"; BAD=1;;', 'cancelled) echo "OK   $1";;\n              *) echo "FAIL $1 ($2)"; BAD=1;;', 1))
caught = len(failures) > before
del failures[before:]
check(caught, "the mutation 'cancelled reads as OK' passes the PR gate checks")
# Mutations: the v1.52 gate (always() on every event) and a gate on
# !cancelled() everywhere must each fail.
for name, mut in (("always() on every event", "always() && (github.event_name != 'schedule' || needs.preflight.outputs.verdict != 'busy')"),
                  ("!cancelled() on every event", "!cancelled() && (github.event_name != 'schedule' || needs.preflight.outputs.verdict != 'busy')"),
                  ("v1.70 gate (no draft skip)", "((github.event_name == 'merge_group' || (startsWith(github.event_name, 'pull_request') && vars.CI_MERGE_QUEUE != 'true')) && always() || !cancelled()) && (github.event_name != 'schedule' || needs.preflight.outputs.verdict != 'busy')"),
                  ("draft skip without the queue", "((github.event_name == 'merge_group' || (startsWith(github.event_name, 'pull_request') && vars.CI_MERGE_QUEUE != 'true')) && always() || !cancelled()) && (github.event_name != 'schedule' || needs.preflight.outputs.verdict != 'busy') && !(github.event_name == 'pull_request' && needs.preflight.result == 'success' && needs.preflight.outputs.verdict == 'held' && startsWith(needs.preflight.outputs.hold, 'draft'))")):
    before = len(failures)
    expr = gate_if(ci)
    cases(ci.replace("if: ${{ " + expr + " }}", "if: ${{ " + mut + " }}", 1) if expr else ci)
    caught = len(failures) > before
    del failures[before:]
    check(caught, f"the mutation {name} passes the gate checks")
if failures:
    for f in failures:
        print("FAIL", f)
    sys.exit(1)
print("ci-gate-cancel: all checks pass")
