"""Tests for ci-template v1.64 and later (2026-12-01): the merge queue and
GitHub-hosted runners by default. ci.yml takes the merge_group trigger; a
queue run is the full pull request gate set, CI Gate reports on the queue
ref under always(), each queue entry has its own concurrency group (no
ejection by a later entry), and every job runs hosted unless the repository
sets CI_RUNNER_POOL=balanced:

v1.67 (the Tenant Agent's order 2026-12-01 18:17Z): a pull_request run is the
fast tier and the merge_group run the full tier (M15-M17), a pull_request run
is held by preflight (M18-M20), and automerge re-runs a held run when a hold
label comes off (M22). automerge v13.6 also restarts a held run on its CI run's
completion, each such run in its own concurrency group (M22c), and v13.7
re-runs only the newest CI run on the head (M22d), with no schedule and no
job that merges (M23).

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
AUTOMERGE = os.path.join(HERE, "..", "..", "..", ".github", "workflows", "automerge.yml")
failures = []
# v1.90.0: the exact text before a light job's hosted runner.
LIGHT = ("github.server_url == 'https://github.com' && vars.CI_RUNNER_POOL == 'balanced' && "
         "(github.event_name == 'merge_group' || github.event_name == 'push' && github.ref == 'refs/heads/main' || "
         "github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository) && "
         "contains(fromJSON('[\"light\",\"bigdisk\",\"bigdisk-docker\"]'), vars.CI_LIGHT_RUNNER) && "
         "fromJSON(format('[\"self-hosted\",\"linux\",\"x64\",\"{0}\",\"pr-tier\"]', vars.CI_LIGHT_RUNNER)) || ")
QREF = "refs/heads/gh-readonly-queue/main/pr-{n}-{sha}"


def check(cond, msg):
    print(f"{'PASS' if cond else 'FAIL'}: {msg}")
    if not cond:
        failures.append(msg)


def evaluate(expr, ctx):
    """&& / || select a value as Python's and / or do; == compares."""
    py = re.sub(r"contains\(github\.event\.pull_request\.labels\.\*\.name, '([^']*)'\)",
                lambda m: repr(m.group(1) in ctx.get("labels", ())), expr)
    py = re.sub(r"format\('([^']*)', github\.([a-z_]+)\)",
                lambda m: repr(m.group(1).replace("{0}", ctx[m.group(2)])), py)
    py = re.sub(r"startsWith\(github\.([a-z_]+), '([^']*)'\)",
                lambda m: repr(ctx[m.group(1)].startswith(m.group(2))), py)
    py = re.sub(r"(github|vars)\.([A-Za-z_]+) (==|!=) '([^']*)'",
                lambda m: repr((ctx.get(m.group(2), "") == m.group(4)) == (m.group(3) == "==")), py)
    py = re.sub(r"(github|vars)\.([A-Za-z_]+)", lambda m: repr(ctx.get(m.group(2), "")), py)
    py = py.replace("&&", " and ").replace("||", " or ").replace("!", " not ")
    return eval(py, {"__builtins__": {}})


def automerge_checks():
    """M22-M23c: automerge.yml's restart-held job (v13.7: its only job)."""
    am = open(AUTOMERGE).read()
    # M21 (v13.4's update_branch under CI_MERGE_QUEUE) went with the merge job in v13.7.
    rj = re.search(r"\n  restart-held:\n(.*)", am, re.S)
    check(rj is not None and "github.server_url == 'https://github.com'" in rj.group(1)
          and "github.event.action == 'unlabeled'" in rj.group(1)
          and "github.event.label.name == 'needs-owner'\n" in rj.group(1)
          and "actions/runs/$id/rerun" in rj.group(1),
          "M22 automerge re-runs a held run when needs-owner is removed, on github.com only")
    check(rj is not None and "needs-coordinator" not in rj.group(1) and "do-not-finish" not in rj.group(1),
          "M22a v13.5: no abolished label restarts a held run")
    check(rj is not None and "github.event_name == 'workflow_run' && github.event.workflow_run.name == 'CI'" in rj.group(1)
          and "github.event.workflow_run.event == 'pull_request'" in rj.group(1)
          and "format('ci-run-{0}', github.event.workflow_run.id)" in am,
          "M22c v13.6: a completed pull_request CI run reaches the restart, in a concurrency group of its own")
    check(re.match(r"# automerge v13\.[7-9]\b", am) is not None and rj is not None
          and "HEAD_BRANCH: ${{ github.event.workflow_run.head_branch }}" in rj.group(1)
          and rj.group(1).index('newest=$(latest)') < rj.group(1).index("actions/runs/$id/rerun"),
          "M22d v13.7: the restart lists the head's CI runs before any re-run and reads the run's branch through env")
    # M23 v13.7: event-only, one job, and nothing in it merges.
    on = re.search(r"\non:\n((?:  [^\n]*\n|\s*\n)*)", am)
    triggers = re.findall(r"^  ([a-z_]+):", on.group(1), re.M) if on else None
    check(triggers == ["pull_request_target", "workflow_run"],
          f"M23 automerge's triggers are pull_request_target and workflow_run only: {triggers}")
    check(not re.search(r"^\s*(schedule|cron)\s*:", am, re.M) and "'*/" not in am,
          "M23a automerge has no schedule trigger and no cron")
    jobs_block = am[am.index("\njobs:\n"):] if "\njobs:\n" in am else ""
    job_ids = re.findall(r"^  ([a-z][a-z0-9_-]*):\s*$", jobs_block, re.M)
    check(job_ids == ["restart-held"], f"M23b automerge has one job, restart-held: {job_ids}")
    merges = [m for m in (r"/merge\b", r"\bgh pr merge\b", r"enablePullRequestAutoMerge", r"\bgit (?:push|merge)\b",
                          r"/update\?style=", r"secrets\.", r"contents: write", r"pull-requests: write")
              if re.search(m, am)]
    check(not merges, f"M23c no job in automerge merges, pushes, arms auto-merge, writes contents or PRs, or reads a secret: {merges}")


def main():
    text = open(CI).read()
    hv = re.match(r"# ci-template: v1\.(\d+)(?:\.\d+)? ", text)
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
    # v1.76: preflight runs on
    # ubuntu-latest on every event; the v1.65/v1.66 balanced placement is
    # withdrawn, so no form of it and no CI_PREFLIGHT_RUNS_ON read is left.
    # v1.89.1 (2026-12-26): so again in a merge_group run, after v1.89.0.
    ro = pre and re.findall(r"\n    runs-on: (.*)\n", pre.group(1))
    # v1.90.0: a light job's self-hosted
    # unit comes first, under balanced with CI_LIGHT_RUNNER set; else hosted.
    want = "${{ " + LIGHT + "'ubuntu-latest' }}   # v1.90.0: a light job"
    check(ro == [want],
          f"M7 preflight runs on ubuntu-latest on every event unless balanced and CI_LIGHT_RUNNER name a light unit: {ro}")
    code = "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))
    check("vars.CI_PREFLIGHT_RUNS_ON" not in code,
          "M8 CI_PREFLIGHT_RUNS_ON is read nowhere (CI_RUNNER_POOL stays in the selection step for the later jobs)")

    # v1.76: a ci:full PR runs Integration only when a changed
    # file matches INTEGRATION_PATTERN; the output is false on no other event.
    # LOCAL (go-quicraft): INTEGRATION_PATTERN is narrowed to the paths the
    # integration suites cover (ci.yml's CUSTOMIZE), so M24 checks that it is
    # set, matches a Go source, go.mod and the harness, and misses docs.
    integ = re.search(r"\n  integration:\n(?:.*\n)*?    if: \$\{\{ (.*) \}\}\n", text)
    out = pre and "integration_paths: ${{ steps.diff.outputs.integration_paths }}" in pre.group(1)
    ip = re.findall(r"\n  INTEGRATION_PATTERN: '([^']*)'\n", text)
    ip_ok = len(ip) == 1 and all(re.search(ip[0], f) for f in (
        "pkg/raft.go", "go.mod", "contrib/dragonboat/go.sum", "test/integration/e2e/testdata/x.json",
        "Makefile", "build/docker/devcontainer/compose.yaml", ".github/workflows/ci.yml")) \
        and not any(re.search(ip[0], f) for f in ("README.md", "docs/guide.md", "CHANGELOG.md"))
    check(integ is not None and integ.group(1).endswith("&& needs.preflight.outputs.integration_paths != 'false'") and out
          and ip_ok,
          f"M24 integration needs preflight's integration_paths, and INTEGRATION_PATTERN covers the integration inputs, not docs: {ip}")
    diff = pre and re.search(r"integration_paths=true\n(.*?)\n          fi\n          if \[", pre.group(1), re.S)
    check(diff is not None and diff.group(1).lstrip().startswith('if [ "$EVENT" = pull_request ] && [ "$CI_FULL_LABEL" = true ]; then')
          and diff.group(1).count("integration_paths=false") == 1,
          "M24a integration_paths turns false only on a ci:full pull_request whose read, non-empty diff misses the pattern")
    check('elif [ "$3" = full ] && [ "${PULL}" = true ] && [ "${INTEGRATION_SEL}" != true ]; then' in text,
          "M24b CI Gate passes a skipped full job only on a pull request without integration paths")

    gate = re.search(r"\n  ci-gate:\n(?:.*\n)*?    if: \$\{\{ (.*) \}\}\n", text)
    check(gate is not None, "M9 the ci-gate if: is found")
    if gate:
        expr = (gate.group(1).replace("needs.preflight.outputs.verdict", "github.verdict")
                .replace("needs.preflight.outputs.hold", "github.hold").replace("needs.preflight.result", "github.presult"))
        for ev in ("merge_group", "pull_request"):
            for cancelled in (False, True):
                e = expr.replace("always()", "True").replace("cancelled()", repr(cancelled))
                got = evaluate(e, {"event_name": ev, "verdict": "run", "hold": "", "presult": "success"})
                check(bool(got), f"M10 CI Gate runs on {ev}, cancelled={cancelled}, so it never reads as a skip")
        e = expr.replace("always()", "True").replace("cancelled()", "True")
        check(not evaluate(e, {"event_name": "push", "verdict": "run", "hold": "", "presult": "success"}), "M11 a cancelled push run keeps !cancelled()")

    # v1.86.1 (owner order 12-11): CI_RUNNER_POOL is hosted, self-hosted or
    # balanced; any other value fails preflight; hosted emits hosted and exits.
    val = re.search(r'case "\$\{POOL:-\}" in\n *hosted \| self-hosted \| balanced\) ;;\n *\*\)\n(.*?);;\n *esac\n', text, re.S)
    check(val is not None and "::error::" in val.group(1) and "exit 1" in val.group(1),
          "M12a the selection fails on a CI_RUNNER_POOL that is not hosted, self-hosted or balanced")
    sel = re.search(r'if \[ "\$POOL" = hosted \]; then\n(.*?)\n *fi\n', text, re.S)
    check(sel is not None and 'emit "$HOSTED" "$HOSTED"' in sel.group(1) and "exit 0" in sel.group(1),
          "M12 the selection emits hosted and exits when CI_RUNNER_POOL is hosted")
    check("POOL: ${{ vars.CI_RUNNER_POOL }}" in text, "M13 the selection reads vars.CI_RUNNER_POOL")
    i_pool, i_fork = text.find('"$POOL" = hosted'), text.find("v1.52", text.find('"$POOL" = hosted'))
    check(0 < i_pool < i_fork, "M14 the hosted default comes before the v1.52 fork case")

    # LOCAL (#1302, #1250): the diff step starts every run docs_only=false and
    # clusterproof=true and narrows them only inside the pull_request branch, so
    # a merge_group run keeps both: the full gate set, clusterproof included.
    # v1.76: clusterproof=true now precedes the template's v1.76 comment and
    # its `docs_only=false lint_gates=true integration_paths=true` line, and
    # the ci:full-only integration_paths branch sets neither output.
    diff = re.search(r"\n          clusterproof=true[^\n]*\n"
                     r"(?:          #[^\n]*\n)*"
                     r"          docs_only=false lint_gates=true integration_paths=true\n"
                     r"          if \[ \"\$EVENT\" = pull_request \] && \[ \"\$CI_FULL_LABEL\" = true \]; then\n"
                     r"(?:            [^\n]*\n)*?"
                     r"          fi\n"
                     r"          if \[ \"\$EVENT\" = pull_request \] && \[ \"\$CI_FULL_LABEL\" != true \]; then\n", text)
    check(diff is not None and "docs_only=true" not in diff.group(0) and "clusterproof=false" not in diff.group(0),
          "M15 LOCAL: the ci:full integration_paths branch narrows neither docs_only nor clusterproof")
    check(diff is not None, "M15 LOCAL: a queue run keeps docs_only=false and clusterproof=true (narrowed on pull_request only)")

    # v1.67: the tier split.
    if tier:
        t = lambda **kw: evaluate(tier.group(1), kw)
        check(t(event_name="pull_request", ref="refs/pull/1/merge") is False,
              "M15 CI_FULL_TIER is false on a pull_request: the fast tier")
        check(t(event_name="pull_request", ref="refs/pull/1/merge", labels=("ci:full",)) is True,
              "M16 CI_FULL_TIER is true on a pull_request labelled ci:full")
        full = [t(event_name="merge_group", ref=QREF.format(n=1, sha="a" * 40)),
                t(event_name="push", ref="refs/heads/main"), t(event_name="schedule", ref="refs/heads/main"),
                t(event_name="workflow_dispatch", ref="refs/heads/main")]
        check(all(x is True for x in full) and t(event_name="workflow_dispatch", ref="refs/heads/x") is False,
              "M17 CI_FULL_TIER is true on merge_group, a push to main, a schedule run and a dispatch on main; false on a dispatch off main")
    integ = re.search(r"\n  integration:\n(?:.*\n)*?    if: \$\{\{ (.*) \}\}\n", text)
    check(tier is not None and integ is not None and integ.group(1).startswith(tier.group(1) + " && "),
          "M15a the integration job's if: begins with CI_FULL_TIER's expression")
    check('check integration "${{ needs.integration.result }}" full' in text, "M15b CI Gate reads integration as full")
    # v1.67: held runs.
    check(pre is not None and not re.search(r"\n    if: ", pre.group(1).split("    steps:\n")[0]),
          "M18 preflight has no job-level if:, so a draft reaches the hold step")
    steps = re.findall(r"\n      - (?:name: ([^\n]*)|uses: [^\n]*)\n((?:        [^\n]*\n)*)", pre.group(1) + "\n") if pre else []
    check(bool(steps) and steps[0][0] == "Hold a pull request run (v1.67)"
          and "        if: ${{ github.event_name == 'pull_request' }}\n" in steps[0][1],
          "M19 preflight's first step is the hold step, on pull_request only")
    later = steps[2:]
    # v1.75: a step may add a condition after the held check (`&& ...`).
    check(len(later) >= 4 and all(re.search(r"if: \$\{\{ steps\.guard\.outputs\.verdict != 'held'(?: && [^\n]*?)? \}\}", s[1]) for s in later),
          "M20 every preflight step after the guard skips on a held run")
    # LOCAL (go-quicraft): the step is named `Runner labels` here.
    names = [s[0] for s in steps]
    rl = [s[1] for s in steps if s[0] == "Runner labels"]
    check("Is every changed file docs or markdown?" in names and "Runner labels" in names
          and names.index("Is every changed file docs or markdown?") < names.index("Runner labels")
          and len(rl) == 1 and "steps.diff.outputs.workflows != 'false'" in rl[0]
          and 'echo "workflows=$workflows"\n          } >> "$GITHUB_OUTPUT"' in text,
          "M20b v1.75: the runner-label lint follows the diff step and skips only when no workflow file changed")
    check('elif [ "$EVENT" = pull_request ] && [ -n "$HOLD" ]; then' in text and text.count("verdict=held") == 1,
          "M20a the guard sets held on a pull_request only")
    # automerge.yml is published, but a checkout without it (a fork that
    # dropped it) still runs the rest: its checks (M21-M22c) run only where the file is present.
    if os.path.exists(AUTOMERGE):
        automerge_checks()
    else:
        print("skip M22-M23c: .github/workflows/automerge.yml is absent (a published export)")
    hl = re.findall(r"\n          HOLD_LABELS: '([^']*)'", text)
    check(hl == ["needs-owner"], f"M22b v1.69: the hold step's HOLD_LABELS is needs-owner only: {hl}")

    print(f"{'ALL PASS' if not failures else f'{len(failures)} FAILED'}")
    sys.exit(1 if failures else 0)


main()
