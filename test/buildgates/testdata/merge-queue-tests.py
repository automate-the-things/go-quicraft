"""Tests for ci-template v1.64 and later (2026-12-01): the merge queue and
GitHub-hosted runners by default. ci.yml takes the merge_group trigger; a
queue run is the full pull request gate set, CI Gate reports on the queue
ref under always(), each queue entry has its own concurrency group (no
ejection by a later entry), and every job runs hosted unless the repository
sets CI_RUNNER_POOL=balanced:

  python3 -I test/buildgates/testdata/merge-queue-tests.py

LOCAL: this copy lives in test/buildgates/testdata and reads the repository's
.github/workflows/ci.yml. M15 adds this repository's own case: a queue run
is not docs-only and selects the clusterproof job (#1302), because the
changed-files narrowing runs on pull_request alone.
"""
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL: the repository's workflow, three levels up from this directory.
CI = os.path.join(HERE, "..", "..", "..", ".github", "workflows", "ci.yml")
failures = []
QREF = "refs/heads/gh-readonly-queue/main/pr-{n}-{sha}"


def check(cond, msg):
    print(f"{'PASS' if cond else 'FAIL'}: {msg}")
    if not cond:
        failures.append(msg)


def evaluate(expr, ctx):
    """&& / || select a value as Python's and / or do; == compares."""
    py = re.sub(r"format\('([^']*)', github\.([a-z_]+)\)",
                lambda m: repr(m.group(1).replace("{0}", ctx[m.group(2)])), expr)
    py = re.sub(r"startsWith\(github\.([a-z_]+), '([^']*)'\)",
                lambda m: repr(ctx[m.group(1)].startswith(m.group(2))), py)
    py = re.sub(r"(github|vars)\.([A-Za-z_]+) (==|!=) '([^']*)'",
                lambda m: repr((ctx.get(m.group(2), "") == m.group(4)) == (m.group(3) == "==")), py)
    py = re.sub(r"(github|vars)\.([A-Za-z_]+)", lambda m: repr(ctx.get(m.group(2), "")), py)
    py = py.replace("&&", " and ").replace("||", " or ").replace("!", " not ")
    return eval(py, {"__builtins__": {}})


def main():
    text = open(CI).read()
    hv = re.match(r"# ci-template: v1\.(\d+) ", text)
    check(hv is not None and int(hv.group(1)) >= 64, "M0 the header names v1.64 or later")

    on = re.search(r"\non:\n(.*?)\n(?=\S)", text, re.S)
    check(on is not None and "\n  merge_group:\n    types: [checks_requested]" in on.group(1),
          "M1 on: takes merge_group, types [checks_requested]")
    check(on is not None and not re.search(r"\n  merge_group:\n    types: \[checks_requested\]\n    branches", on.group(1)),
          "M2 merge_group carries no branch filter (the ruleset scopes the queue)")

    m = re.search(r"\nconcurrency:\n  group: \$\{\{ github\.workflow \}\}-\$\{\{ (.*) \}\}\n", text)
    check(m is not None, "M3 the concurrency group is found")
    if m:
        g = lambda **kw: evaluate(m.group(1), dict({"repository": "o/r", "sha": "s"}, **kw))
        a = g(event_name="merge_group", ref=QREF.format(n=1, sha="a" * 40), sha="q1")
        b = g(event_name="merge_group", ref=QREF.format(n=2, sha="b" * 40), sha="q2")
        pr = g(event_name="pull_request", ref="refs/pull/1/merge")
        main = g(event_name="push", ref="refs/heads/main", sha="m1")
        check(a == QREF.format(n=1, sha="a" * 40), f"M4 a queue run groups by its queue ref, got {a!r}")
        check(len({a, b, pr, main}) == 4, "M5 two queue entries, the PR and main share no group: no ejection")

    tier = re.search(r"\n  CI_FULL_TIER: \$\{\{ (.*) \}\}\n", text)
    check(tier is not None and evaluate(tier.group(1), {"event_name": "merge_group", "ref": QREF.format(n=1, sha="a" * 40)}) is True,
          "M6 CI_FULL_TIER is true on merge_group: the full gate set")

    pre = re.search(r"\n  preflight:\n(.*?)\n  [a-z]", text, re.S)
    # v1.65: ubuntu-latest unless CI_RUNNER_POOL is balanced; balanced, the v1.63
    # expression, which names no merge_group, so a queue run stays hosted
    # (runner-labels-tests.py part L evaluates it event by event). v1.66: the
    # same, with ubuntu-latest for a push to main with the main-only labels set,
    # and merge_group named once, beside the same-repository
    # pull request, so a balanced queue run is placed as that pull request is.
    ro = pre and re.search(r"\n    runs-on: \$\{\{ vars\.CI_RUNNER_POOL == 'balanced' && \((.*)\) \|\| 'ubuntu-latest' \}\}   # v1\.66\n",
                           pre.group(1))
    check(ro is not None and ro.group(1).count("merge_group") == 1
          and "github.event.pull_request.head.repo.full_name == github.repository) || github.event_name == 'merge_group')" in ro.group(1)
          and ro.group(1).endswith("|| 'ubuntu-latest'"),
          "M7 preflight runs on ubuntu-latest on every event without CI_RUNNER_POOL=balanced; balanced, merge_group is placed as a same-repository pull request")
    code = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    check(code.count("vars.CI_PREFLIGHT_RUNS_ON") == 1 and ro is not None and "vars.CI_PREFLIGHT_RUNS_ON" in ro.group(1),
          "M8 CI_PREFLIGHT_RUNS_ON is read again, only in preflight's balanced branch")

    gate = re.search(r"\n  ci-gate:\n(?:.*\n)*?    if: \$\{\{ (.*) \}\}\n", text)
    check(gate is not None, "M9 the ci-gate if: is found")
    if gate:
        expr = gate.group(1).replace("needs.preflight.outputs.verdict", "github.verdict")
        for ev in ("merge_group", "pull_request"):
            for cancelled in (False, True):
                e = expr.replace("always()", "True").replace("cancelled()", repr(cancelled))
                got = evaluate(e, {"event_name": ev, "verdict": "run"})
                check(bool(got), f"M10 CI Gate runs on {ev}, cancelled={cancelled}, so it never reads as a skip")
        e = expr.replace("always()", "True").replace("cancelled()", "True")
        check(not evaluate(e, {"event_name": "push", "verdict": "run"}), "M11 a cancelled push run keeps !cancelled()")

    sel = re.search(r'if \[ "\$\{POOL:-\}" != balanced \]; then\n(.*?)\n *fi\n', text, re.S)
    check(sel is not None and 'emit "$HOSTED" "$HOSTED"' in sel.group(1) and "exit 0" in sel.group(1),
          "M12 the selection emits hosted and exits unless CI_RUNNER_POOL is balanced")
    check("POOL: ${{ vars.CI_RUNNER_POOL }}" in text, "M13 the selection reads vars.CI_RUNNER_POOL")
    i_pool, i_fork = text.find('"${POOL:-}" != balanced'), text.find("v1.52", text.find('"${POOL:-}" != balanced'))
    check(0 < i_pool < i_fork, "M14 the hosted default comes before the v1.52 fork case")

    # LOCAL (#1302, #1250): the diff step starts every run docs_only=false and
    # clusterproof=true and narrows them only inside the pull_request branch, so
    # a merge_group run keeps both: the full gate set, clusterproof included.
    diff = re.search(r"\n          docs_only=false lint_gates=true\n"
                     r"          clusterproof=true[^\n]*\n"
                     r"          if \[ \"\$EVENT\" = pull_request \] && \[ \"\$CI_FULL_LABEL\" != true \]; then\n", text)
    check(diff is not None, "M15 LOCAL: a queue run keeps docs_only=false and clusterproof=true (narrowed on pull_request only)")

    print(f"{'ALL PASS' if not failures else f'{len(failures)} FAILED'}")
    sys.exit(1 if failures else 0)


main()
