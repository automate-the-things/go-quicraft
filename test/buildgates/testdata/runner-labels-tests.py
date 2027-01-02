"""runner-labels-tests.py -- runs ci.yml's `Runner labels` step as the
workflow runs it and asserts what it passes and fails.

The code under test is read out of .github/workflows/ci.yml, not copied: the
python heredoc of the step named `Runner labels`. The step name and the
heredoc must each be found exactly once, or the test stops with FATAL (exit
9) and measures nothing. Each case writes a repository's .github/workflows/
into a temporary directory and runs the script there with `python3 -I -`, as
the step does; nothing reaches the network.

  A. Passes: this repository's own workflows; a tag-push release.yml on the
     release label; a dispatch on main; the push-or-dispatch guard folded
     over lines (`if: >-`); the runs-on mapping form; a guard written in
     another case; a label that only starts with `release`; a PR workflow
     with no release job.
  B. Fails (a), a pull request can run a release job: no `if:`; an
     expression runs-on that picks `release` on main and another label on a
     PR; a block-list runs-on; pull_request_target with a ref-only guard;
     triggers in a flow mapping.
  C. Fails (b), the `if:` does not restrict the job to the allow-list: a ref
     check with no event check (schedule runs on main); an event check with no
     ref check; a tag-prefix check alone (a dispatch on a tag, a release
     event); RELEASE_RUNNER alone; success(); text around the expression; an
     `if:` that cannot be lexed; a .yaml file is read too. A (b) finding in a
     workflow with no pull request trigger is not also an (a) finding.
  D. GitHub-hosted is the default: on github.com every job that does not
     name `release` runs on a standard GitHub-hosted image (ubuntu-latest,
     ubuntu-24.04, ubuntu-22.04, their -arm forms, ubuntu-slim) on every
     event (c), unless its runs-on line carries `# self-hosted: <reason>`; a
     larger runner (cores, large, xlarge, gpu) is refused even with a waiver
     (d), since it bills on a public repository. A routing expression that
     picks self-hosted for a push to main and a same-repository PR fails
     (c), the server-conditional form passes. Self-hosted is only for
     hardware-specific or oversize jobs: the reason names its category,
     `# self-hosted: hardware: <reason>` or `# self-hosted: oversize:
     <reason>` (`credential:` for the one review job); a waiver with no
     category, or an unknown one, is (e). Label and category are checked
     together: the review-only labels run only in code-review.yml, each with
     its own category; `credential:` belongs to one label alone; any other
     pairing is (f), whatever the waiver says.
  E. In ci.yml a runs-on that reads the preflight's runner selection,
     fromJSON(needs.preflight.outputs.runner) or runner_docker, passes when
     its default gives a standard image and its overflow gives exactly
     [self-hosted, linux, x64, bigdisk] or [..., bigdisk-docker]. The same
     text outside ci.yml, the output without fromJSON, the list written out,
     a self-hosted value on some event, an overflow to another label, and
     another job's output all stay (c).
  F. ci.yml's preflight job runs on the self-hosted bigdisk pool on
     github.com unless the repository variable CI_PREFLIGHT_RUNS_ON overrides
     it. Its runs-on passes unset (exactly [self-hosted, linux, x64,
     bigdisk]) and set to the fallback `"ubuntu-latest"` (a standard image).
     This repository's ci.yml preflight passes (A1 too). The same text in
     another job, outside ci.yml, a default to any other label, a value that
     stays self-hosted with the variable set, and the variable read without
     fromJSON all stay (c). A pull request from a fork never reaches the
     pool: unset, the runs-on must give a standard image for a fork head,
     so the default without the head-repository guard stays (c).
  G. ci-template v1.51: every runs-on is also read under
     pull_request_target, same-repository and fork, the event
     code-review.yml runs on. This repository's code-review.yml passes; a
     label picked only under pull_request_target, or written out, is (c) on
     that event (every event is read in every workflow); in a workflow with
     that trigger a fork's head gets neither the selection's overflow nor
     the unset-variable exemption, and the finding says a fork never reaches
     a self-hosted runner. Under pull_request alone the same text keeps its
     meaning for a same-repository head.
  H. A workflow whose jobs block the validator cannot read fails closed
     (g) and never gets the final OK: a quoted `jobs` key, a flow-style
     jobs mapping, job or workflow, an explicit-key or merge key in a job,
     an aliased runs-on, no jobs key and two jobs keys. The block-style
     form of the same workflow is read as before.
  J. ci-template v1.52: a fork's pull request under pull_request never
     reaches a self-hosted runner. ci.yml's preflight runs-on carries the
     fork clause for every pull_request event, and the lint gives a fork's
     head under pull_request, as under pull_request_target, no
     unset-variable exemption and no overflow; the selection outputs read
     for it are the hosted default. The v1.49 preflight form is (c) for a
     fork's head only; every job of this repository's ci.yml, evaluated with
     the lint's own reader, runs on ubuntu-latest for a fork's pull request
     on github.com, while a same-repository pull request keeps the selection
     pool default (v1.64: preflight is hosted; v1.65: preflight is bigdisk
     when CI_RUNNER_POOL is balanced; the other jobs the selection's).
  K. ci-template v1.53: code-review.yml's guard jobs may take the
     self-hosted pool for a same-repository head only; a fork's head, another
     label and another workflow stay (c).
  L. With the variable unset, preflight takes the pool only for a push to
     main and a same-repository pull request; every other event is hosted.
  M. ci-template v1.63: ci.yml's preflight runs-on may take [self-hosted,
     linux, x64, <CI_MAIN_RUNNER_LABEL>] on a push to refs/heads/main when
     CI_MAIN_RUNNER_LABEL and CI_MAIN_RUNNER_LABEL_DOCKER are both non-empty.
     The lint checks it in two more states, both set, with
     CI_PREFLIGHT_RUNS_ON unset and set, where the main label passes on a
     push to main alone. The v1.63 form passes; a form that reaches the main
     label without the push-to-main condition (no condition, the event
     alone, the ref alone, a pull request only) is (c); the docker label,
     the form on another job and the form outside ci.yml are (c). M0 reads
     the v1.63 form on every event. Since v1.64 this repository's preflight
     runs on ubuntu-latest, and since v1.65 it takes the v1.63 form only
     under CI_RUNNER_POOL=balanced, so these cases use synthetic workflows.
  N. ci-template v1.65 (the template's part L): preflight's runs-on is the
     v1.63 form under CI_RUNNER_POOL == 'balanced' and ubuntu-latest
     otherwise. The lint checks it with the pool unset and balanced; the
     v1.63 placement with the pool unset, a balanced placement that reaches
     a fork, the form on another job and a pool read without
     CI_PREFLIGHT_RUNS_ON are (c). N6 evaluates this repository's preflight
     in all eight states for each event.
     v1.66 (handbook issue 172): the template's preflight never takes the
     main-only label; with both main-only labels set, a push to main is
     ubuntu-latest and the label's value is never read, so a hostile value
     (a quote, a backslash, upper case) reaches no label. N1b passes the
     v1.66 form; L6 pins the template's table, L7 the hostile values.

Run: python3 -I test/buildgates/testdata/runner-labels-tests.py
"""
import pathlib
import re
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
# LOCAL: this copy lives in test/buildgates/testdata; the workflows it reads are
# the repository's own, in .github/workflows.
WORKFLOWS = HERE.parents[2] / ".github" / "workflows"
WORKFLOW = WORKFLOWS / "ci.yml"
FAILS = 0


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def script():
    text = WORKFLOW.read_text()
    if text.count("- name: Runner labels\n") != 1:
        fatal("the step `Runner labels` is not in ci.yml exactly once")
    found = re.findall(
        r"- name: Runner labels\n(?:        if: [^\n]*\n)?        run: \|\n          python3 -I - <<'PY'\n(.*?)\n          PY\n",
        text, re.S)
    if len(found) != 1:
        fatal("the step's python heredoc is not found exactly once")
    return "\n".join(l[10:] if l.startswith(" " * 10) else l for l in found[0].split("\n")) + "\n"


SCRIPT = script()


def run(files):
    with tempfile.TemporaryDirectory() as d:
        wf = pathlib.Path(d, ".github", "workflows")
        wf.mkdir(parents=True)
        for name, body in files.items():
            (wf / name).write_text(body)
        p = subprocess.run([sys.executable, "-I", "-"], input=SCRIPT, cwd=d,
                           capture_output=True, text=True, timeout=60)
        return p.returncode, p.stdout + p.stderr


def case(label, files, rc, want=(), not_want=()):
    global FAILS
    got, out = run(files)
    ok = got == rc and all(w in out for w in want) and not any(w in out for w in not_want)
    print(f"{'PASS' if ok else 'FAIL'}: {label}")
    if not ok:
        FAILS += 1
        print(f"  exit {got}, wanted {rc}; wanted {list(want)}, not {list(not_want)}")
        print("  " + out.replace("\n", "\n  "))


PR_ON = "on:\n  pull_request:\n    branches: [main]\n  push:\n    branches: [main]\n"
GUARD = "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}"


def job(runs_on, cond=None, name="pub"):
    s = f"  {name}:\n    runs-on: {runs_on}\n"
    if cond is not None:
        s += f"    if: {cond}\n"
    return s + "    steps:\n      - run: echo hi   # if: not a key\n"


def wf(on, *jobs):
    return on + "jobs:\n" + "".join(jobs)


REL = "[self-hosted, linux, x64, release]"

# A. passes
case("A1 this repository's own workflows",
     {p.name: p.read_text() for p in WORKFLOW.parent.glob("*.yml")}, 0, ["OK:"])
case("A2 release.yml: tag push on the release label",
     {"release.yml": wf("on:\n  push:\n    tags: ['v*']\n",
                        job(REL, "startsWith(github.ref, 'refs/tags/') && github.event_name == 'push'"))}, 0)
case("A3 workflow_dispatch on main",
     {"r.yml": wf("on: [workflow_dispatch]\n",
                  job(REL, "github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main'"))}, 0)
case("A4 push-or-dispatch guard folded over lines, beside a PR trigger",
     {"ci.yml": wf(PR_ON, job(REL, ">-\n      ${{ (github.event_name == 'push' &&\n"
                                   "      (github.ref == 'refs/heads/main' || startsWith(github.ref, 'refs/tags/')))\n"
                                   "      || (github.event_name == 'workflow_dispatch' && github.ref == 'refs/heads/main') }}"),
                   job("ubuntu-latest", name="test"))}, 0)
case("A5 runs-on mapping form, guarded, with RELEASE_RUNNER",
     {"ci.yml": wf(PR_ON, "  pub:\n    runs-on:\n      group: rel\n      labels: [self-hosted, release]\n"
                          "    if: ${{ github.event_name == 'push' && github.ref == 'refs/heads/main' && vars.RELEASE_RUNNER == 'true' }}\n"
                          "    steps:\n      - run: true\n")}, 0)
case("A6 comparison is case-insensitive, as on the forge",
     {"ci.yml": wf(PR_ON, job(REL, "\"${{ github.event_name == 'PUSH' && github.ref == 'refs/heads/main' }}\""))}, 0)
case("A7 a label that only starts with release is not release",
     {"ci.yml": wf(PR_ON, job("[self-hosted, release-notes]  # self-hosted: hardware: the notes host"))}, 0)
case("A8 a PR workflow with no release job",
     {"ci.yml": wf(PR_ON, job("${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'bigdisk' }}"))}, 0)

# B. fails (a)
case("B1 PR workflow, release job, no if",
     {"ci.yml": wf(PR_ON, job(REL))}, 1,
     [".github/workflows/ci.yml:pub: (a)", ".github/workflows/ci.yml:pub: (b)"])
case("B2 expression runs-on: release on main, bigdisk on a PR (go-xkms ci-images)",
     {"ci.yml": wf(PR_ON, job("${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || "
                              "(github.event_name == 'push' && github.ref == 'refs/heads/main') && 'release' || 'bigdisk' }}",
                              "${{ !github.event.pull_request.draft }}", name="ci-images"))}, 1,
     ["ci.yml:ci-images: (a) names `release` and a pull_request event can run it"])
case("B3 block-list runs-on",
     {"ci.yml": wf(PR_ON, "  pub:\n    runs-on:\n      - self-hosted\n      - release   # the release pool\n"
                          "    steps:\n      - run: true\n")}, 1, ["ci.yml:pub: (a)"])
case("B4 pull_request_target with a ref-only guard (its ref is the base branch)",
     {"t.yml": wf("on:\n  pull_request_target:\n", job(REL, "github.ref == 'refs/heads/main'"))}, 1,
     ["t.yml:pub: (a) names `release` and a pull_request_target event can run it"])
case("B5 triggers in a flow mapping",
     {"ci.yml": wf("on: {push: {branches: [main]}, pull_request: {}}\n", job(REL, "github.ref == 'refs/heads/main'"))}, 1,
     ["ci.yml:pub: (b)"], ["(a)"])  # pull_request's ref is refs/pull/N/merge: only (b)

# C. fails (b)
case("C1 ref check with no event check: schedule on main runs it; no PR trigger, so no (a)",
     {"r.yml": wf("on:\n  push:\n  schedule:\n    - cron: '0 4 * * *'\n", job(REL, "github.ref == 'refs/heads/main'"))}, 1,
     ["r.yml:pub: (b)", "schedule"], ["(a)"])
case("C2 event check with no ref check",
     {"r.yml": wf("on: push\n", job(REL, "${{ github.event_name == 'push' }}"))}, 1,
     ["r.yml:pub: (b)", "push (refs/heads/feature)"])
case("C3 tag-prefix check alone: a dispatch on a tag and a release event",
     {"r.yml": wf("on: [push, workflow_dispatch]\n", job(REL, "startsWith(github.ref, 'refs/tags/')"))}, 1,
     ["workflow_dispatch (refs/tags/v1.0.0)", "release (refs/tags/v1.0.0)"])
case("C4 RELEASE_RUNNER alone",
     {"ci.yml": wf(PR_ON, job(REL, "vars.RELEASE_RUNNER == 'true'"))}, 1, ["ci.yml:pub: (a)", "ci.yml:pub: (b)"])
case("C5 success() alone",
     {"r.yml": wf("on: push\n", job(REL, "success()"))}, 1, ["r.yml:pub: (b)"])
case("C6 text around the expression is a string, always true",
     {"r.yml": wf("on: push\n", job(REL, "\"push: " + GUARD + "\""))}, 1, ["r.yml:pub: (b)", "cannot be read"])
case("C7 an if that cannot be lexed",
     {"r.yml": wf("on: push\n", job(REL, "github.ref == \"refs/heads/main\""))}, 1, ["r.yml:pub: (b)", "cannot be read"])
case("C8 a .yaml file is read too",
     {"ok.yml": wf("on: push\n", job("ubuntu-latest")), "rel.yaml": wf("on: push\n", job(REL))}, 1,
     ["rel.yaml:pub: (b)"], ["ok.yml"])
case("C9 two parsed arrays are never the same instance, so != is true on a pull request",
     {"ci.yml": wf(PR_ON, job(REL, "${{ fromJSON('[]') != fromJSON('[]') }}"))}, 1, ["ci.yml:pub: (a)"])
case("C10 two parsed objects are never the same instance, so != is true on a pull request",
     {"ci.yml": wf(PR_ON, job(REL, "${{ fromJSON('{}') != fromJSON('{}') }}"))}, 1, ["ci.yml:pub: (a)"])
case("C11 relational binds tighter than equality: !(0 == (1 < 2)) is true on a pull request",
     {"ci.yml": wf(PR_ON, job(REL, "${{ !(0 == 1 < 2) }}"))}, 1, ["ci.yml:pub: (a)"])
case("C12 a whole number converts to its digits: contains(1, '1.0') is false, so its negation is true",
     {"ci.yml": wf(PR_ON, job(REL, "${{ !contains(1, '1.0') }}"))}, 1, ["ci.yml:pub: (a)"])
case("C13 a relational guard is still evaluated: false == (1 < 2) and 1 < 2 == false are false, never runnable",
     {"ci.yml": wf(PR_ON, job(REL, "${{ false == 1 < 2 }}"), job(REL, "${{ 1 < 2 == false }}", name="pub2"))}, 0, ["OK:"])
case("C14 format's doubled braces are literal: format('{{0}}', 'x') is '{0}', so == '{0}' is true",
     {"ci.yml": wf(PR_ON, job(REL, "${{ format('{{0}}', 'x') == '{0}' }}"))}, 1, ["ci.yml:pub: (a)"])
case("C15 a format placeholder past the arguments is an error, never provably false",
     {"ci.yml": wf(PR_ON, job(REL, "${{ format('{1}', 'x') == 'y' }}"))}, 1, ["ci.yml:pub: (a)"])
case("C16 a stray format brace is an error, never provably false",
     {"ci.yml": wf(PR_ON, job(REL, "${{ format('{0', 'x') == 'y' }}"))}, 1, ["ci.yml:pub: (a)"])
case("C17 a push to a branch the samples do not name still runs it",
     {"r.yml": wf("on: push\n", job(REL, "github.event_name == 'push' && github.ref == 'refs/heads/develop'"))}, 1,
     ["r.yml:pub: (b)", "push (refs/heads/feature)"])
case("C18 a ref prefix the samples do not hit still runs it",
     {"r.yml": wf("on: push\n", job(REL, "github.event_name == 'push' && startsWith(github.ref, 'refs/heads/rel')"))}, 1,
     ["r.yml:pub: (b)"])
case("C19 an event the samples do not list still runs it",
     {"r.yml": wf("on: [push, deployment]\n", job(REL, "github.event_name == 'deployment'"))}, 1,
     ["r.yml:pub: (b)", "another event"])
case("C20 GitHub reads '1_0' as NaN, so '1_0' != 10 is true on a pull request",
     {"ci.yml": wf(PR_ON, job(REL, "${{ '1_0' != 10 }}"))}, 1, ["ci.yml:pub: (a)"])
case("C21 pull_request_target's ref is its base branch, which need not be main",
     {"t.yml": wf("on:\n  pull_request_target:\n",
                  job(REL, "github.event_name == 'pull_request_target' && github.ref != 'refs/heads/main'"))}, 1,
     ["t.yml:pub: (a)"])
case("C22 a pull request's base branch is not known",
     {"ci.yml": wf(PR_ON, job(REL, "github.event_name == 'pull_request' && github.base_ref == 'develop'"))}, 1,
     ["ci.yml:pub: (a)"])
case("C23 a release on a branch named by its ref name only",
     {"r.yml": wf("on: push\n", job(REL, "github.event_name == 'push' && github.ref_name == 'develop'"))}, 1,
     ["r.yml:pub: (b)"])
case("C24 a guard that names every sampled event but one still runs on an unlisted event",
     {"r.yml": wf("on: push\n", job(REL, "${{ !contains(fromJSON('[\"push\", \"pull_request\", \"pull_request_target\", "
                                         "\"workflow_dispatch\", \"schedule\", \"workflow_run\", \"merge_group\", \"release\", "
                                         "\"create\", \"issue_comment\", \"repository_dispatch\"]'), github.event_name) }}"))}, 1,
     ["r.yml:pub: (b)", "another event"])
case("C25 contains over a parsed array still runs on a branch the samples do not name",
     {"r.yml": wf("on: push\n", job(REL, "${{ contains(fromJSON('[\"develop\"]'), github.ref_name) }}"))}, 1,
     ["r.yml:pub: (b)"])
case("C26 a create event's github.event.ref is the short name, so it may be develop",
     {"r.yml": wf("on: [push, create]\n",
                  job(REL, "github.event_name == 'create' && github.event.ref == 'develop'"))}, 1,
     ["r.yml:pub: (b)"])
case("C27 runner labels are case-insensitive: a waived RELEASE scalar in a PR workflow is still release",
     {"aux.yml": wf(PR_ON, job("RELEASE  # self-hosted: hardware: dedicated host"))}, 1,
     ["aux.yml:pub: (a)"])
case("C28 a mixed-case release label in a list is still release",
     {"aux.yml": wf(PR_ON, job("[self-hosted, linux, x64, Release]  # self-hosted: hardware: dedicated host"))}, 1,
     ["aux.yml:pub: (a)"])
case("C29 a tag may be named main, so ref_name == 'main' on a dispatch does not prove the main branch",
     {"r.yml": wf("on: [workflow_dispatch]\n",
                  job(REL, "github.event_name == 'workflow_dispatch' && github.ref_name == 'main'"))}, 1,
     ["r.yml:pub: (b)"])
case("A9 a main-only push guard passes, with unlisted events in the triggers",
     {"r.yml": wf("on: [push, workflow_dispatch, deployment]\n",
                  job(REL, "github.ref == 'refs/heads/main' && github.event_name == 'push'"))}, 0, ["OK:"])

# D. hosted first (v1.43)
ROUTE = ("${{ ((github.event_name == 'push' && github.ref == 'refs/heads/main') || "
         "(github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository)) "
         "&& fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk-docker\"]') || 'ubuntu-latest' }}")
case("D1 ubuntu-24.04, ubuntu-latest-arm-free forms and ubuntu-slim pass",
     {"ci.yml": wf(PR_ON, job("ubuntu-24.04"), job("ubuntu-24.04-arm", name="arm"), job("ubuntu-slim", name="slim"))}, 0)
case("D2 the server-conditional form passes",
     {"ci.yml": wf(PR_ON, job("${{ github.server_url == 'https://github.com' && 'ubuntu-latest' || 'ci-gate' }}"))}, 0)
case("D3 the P1 routing expression fails (c): self-hosted on a push to main and a same-repository PR",
     {"ci.yml": wf(PR_ON, job(ROUTE, name="lint"))}, 1,
     ["ci.yml:lint: (c)", "push (refs/heads/main)"])
case("D4 the same expression with an oversize reason passes",
     {"ci.yml": wf(PR_ON, job(ROUTE + "  # self-hosted: oversize: 24 GB stage memory (#2063)", name="image"))}, 0)
case("D5 a plain self-hosted list fails (c)",
     {"ci.yml": wf(PR_ON, job("[self-hosted, linux, x64, bigdisk]", name="unit"))}, 1, ["ci.yml:unit: (c)"])
case("D6 a bare waiver with no reason fails (e)",
     {"ci.yml": wf(PR_ON, job("[self-hosted, bigdisk]  # self-hosted:", name="unit"))}, 1, ["ci.yml:unit: (e)"])
case("D7 a larger runner fails (d), even with a waiver",
     {"ci.yml": wf(PR_ON, job("ubuntu-latest-8-cores  # self-hosted: faster", name="big"))}, 1, ["ci.yml:big: (d)"])
case("D8 a runs-on read from a job output fails (c) unless waived",
     {"ci.yml": wf(PR_ON, job("${{ needs.route.outputs.label }}", name="dyn"))}, 1, ["ci.yml:dyn: (c)"])
case("D9 a block-list self-hosted runs-on with the waiver on its key line passes",
     {"ci.yml": wf(PR_ON, "  hw:\n    runs-on:  # self-hosted: hardware: the TPM bench\n      - self-hosted\n      - tpm\n"
                          "    steps:\n      - run: true\n")}, 0)
case("D11 a v1.43 reason with no category fails (e)",
     {"ci.yml": wf(PR_ON, job("[self-hosted, bigdisk]  # self-hosted: 24 GB stage memory", name="image"))}, 1,
     ["ci.yml:image: (e)"], ["(c)"])
case("D12 an unknown category fails (e)",
     {"ci.yml": wf(PR_ON, job("[self-hosted, bigdisk]  # self-hosted: faster: the hosted runner is slow", name="unit"))}, 1,
     ["ci.yml:unit: (e)"])
case("D13 codex with the credential category passes in code-review.yml",
     {"code-review.yml": wf(PR_ON, job("codex  # self-hosted: credential: the reviewer token is on this runner alone", name="codex"))}, 0)
case("D15 codex with a hardware waiver outside code-review.yml fails (f) (go-qrdb #1642)",
     {"ci.yml": wf(PR_ON, job("codex  # self-hosted: hardware: the review host", name="unit"))}, 1,
     ["ci.yml:unit: (f)", "codex"])
case("D16 codex with the credential category outside code-review.yml fails (f)",
     {"ci.yml": wf(PR_ON, job("codex  # self-hosted: credential: the reviewer token is on this runner alone", name="codex"))}, 1,
     ["ci.yml:codex: (f)"])
case("D17 qwen in a list, with an oversize waiver, outside code-review.yml fails (f)",
     {"batch.yml": wf(PR_ON, job("[self-hosted, qwen]  # self-hosted: oversize: big model", name="bench"))}, 1,
     ["batch.yml:bench: (f)", "qwen"])
case("D18 codex picked by an expression outside code-review.yml fails (f)",
     {"ci.yml": wf(PR_ON, job("${{ github.server_url == 'https://github.com' && 'codex' || 'ci-gate' }}  # self-hosted: hardware: x", name="dyn"))}, 1,
     ["ci.yml:dyn: (f)"])
case("D19 codex with hardware: in code-review.yml fails (f): the wrong category",
     {"code-review.yml": wf(PR_ON, job("codex  # self-hosted: hardware: the review host", name="codex"))}, 1,
     ["code-review.yml:codex: (f)", "hardware"])
case("D20 qwen with credential: in code-review.yml fails (f)",
     {"code-review.yml": wf(PR_ON, job("qwen  # self-hosted: credential: a key", name="oc"))}, 1,
     ["code-review.yml:oc: (f)"])
case("D21 qwen with hardware: in code-review.yml passes",
     {"code-review.yml": wf(PR_ON, job("qwen  # self-hosted: hardware: the GPU host that serves the model", name="oc"))}, 0)
case("D22 credential: on a non-review label fails (f), in any file",
     {"code-review.yml": wf(PR_ON, job("[self-hosted, bigdisk]  # self-hosted: credential: a token", name="x"))}, 1,
     ["code-review.yml:x: (f)", "credential"])
case("D23 a label that only contains codex is not the review label",
     {"ci.yml": wf(PR_ON, job("[self-hosted, codex-cache]  # self-hosted: hardware: the cache disk", name="c"))}, 0, [], ["(f)"])
case("D24 codex named in the reason text only is not the label",
     {"ci.yml": wf(PR_ON, job("[self-hosted, bigdisk]  # self-hosted: oversize: shares the codex host disk", name="c"))}, 0, [], ["(f)"])
case("D14 a space before the category colon passes",
     {"ci.yml": wf(PR_ON, job("[self-hosted, gpu-pool]  # self-hosted: hardware : the GPU", name="gpu"))}, 0)  # LOCAL: a pool label, not a host name
case("D10 a release job is the release rule's, not (c)'s",
     {"release.yml": wf("on:\n  push:\n    tags: ['v*']\n",
                        job(REL, "startsWith(github.ref, 'refs/tags/') && github.event_name == 'push'"))}, 0, [], ["(c)"])

# E. the runner selection's overflow
SEL = "${{ github.server_url == 'https://github.com' && fromJSON(needs.preflight.outputs.runner_docker) || 'bigdisk' }}"
SEL_PLAIN = "${{ github.server_url == 'https://github.com' && fromJSON(needs.preflight.outputs.runner) || 'bigdisk' }}"
SEL_GATE = ("${{ github.server_url == 'https://github.com' && fromJSON(needs.preflight.outputs.runner || "
            "'\"ubuntu-latest\"') || 'ci-gate' }}")
case("E1 ci.yml: the selection outputs, both classes and CI Gate's guarded form, pass",
     {"ci.yml": wf(PR_ON, job(SEL, name="image"), job(SEL_PLAIN, name="plain"), job(SEL_GATE, name="gate"))}, 0)
case("E2 the selection output outside ci.yml fails (c)",
     {"batch.yml": wf(PR_ON, job(SEL, name="image"))}, 1, ["batch.yml:image: (c)"])
case("E3 the output without fromJSON fails (c): its default is not an image name",
     {"ci.yml": wf(PR_ON, job("${{ needs.preflight.outputs.runner }}", name="raw"))}, 1, ["ci.yml:raw: (c)"])
case("E4 the overflow list written out, with no waiver, still fails (c)",
     {"ci.yml": wf(PR_ON, job("[self-hosted, linux, x64, bigdisk-docker]", name="unit"))}, 1, ["ci.yml:unit: (c)"])
case("E5 self-hosted on some event beside the selection fails (c)",
     {"ci.yml": wf(PR_ON, job("${{ github.event_name == 'push' && fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') "
                              "|| fromJSON(needs.preflight.outputs.runner) }}", name="mix"))}, 1,
     ["ci.yml:mix: (c)", "push (refs/heads/main)"])
case("E6 an overflow to any other label fails (c)",
     {"ci.yml": wf(PR_ON, job("${{ needs.preflight.outputs.runner_docker == '\"ubuntu-latest\"' && 'ubuntu-latest' || 'other-pool' }}",
                              name="other"))}, 1, ["ci.yml:other: (c)", "runner selection overflow"])
case("E7 another job's output is not the selection: (c)",
     {"ci.yml": wf(PR_ON, job("${{ fromJSON(needs.route.outputs.runner) }}", name="dyn"))}, 1, ["ci.yml:dyn: (c)"])

# F. preflight on the self-hosted bigdisk pool by default, the variable its fallback
PRE_UNGUARDED = ("${{ github.server_url == 'https://github.com' && fromJSON(vars.CI_PREFLIGHT_RUNS_ON || "
                 "'[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') || 'ubuntu-latest' }}")
# v1.52, as v1.59 writes it: the pool only for a push to main and a
# same-repository pull_request, before the variable.
PRE = PRE_UNGUARDED.replace("&& fromJSON(vars.", "&& ((github.event_name == 'push' && github.ref == 'refs/heads/main') || "
                            "(github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository)) "
                            "&& fromJSON(vars.")
# v1.63: the main-only clause before the v1.52 form.
MAIN_COND = "github.event_name == 'push' && github.ref == 'refs/heads/main' && "
MAIN_CLAUSE = ("github.server_url == 'https://github.com' && " + MAIN_COND
               + "vars.CI_MAIN_RUNNER_LABEL && vars.CI_MAIN_RUNNER_LABEL_DOCKER && "
               "fromJSON(format('[\"self-hosted\",\"linux\",\"x64\",\"{0}\"]', vars.CI_MAIN_RUNNER_LABEL)) || ")
PRE63 = "${{ " + MAIN_CLAUSE + PRE[len("${{ "):]
PRE_TEXT = (WORKFLOWS / "ci.yml").read_text()
# v1.64: preflight's runs-on was the literal ubuntu-latest. v1.65: it is the
# v1.63 expression, exactly, under CI_RUNNER_POOL == 'balanced', and
# ubuntu-latest otherwise; parts F and M keep testing the v1.49-v1.63
# expressions against synthetic workflows, part N the v1.65 one.
PRE65 = "${{ vars.CI_RUNNER_POOL == 'balanced' && (" + PRE63[len("${{ "):-len(" }}")] + ") || 'ubuntu-latest' }}"
# v1.66 (handbook issue 172, the v1.65 defect): the main-only clause yields
# ubuntu-latest instead of the label it read; the template carries this form,
# and parts F, K and the v1.65 rows of L keep testing the older ones.
MAIN_FMT = "fromJSON(format('[\"self-hosted\",\"linux\",\"x64\",\"{0}\"]', vars.CI_MAIN_RUNNER_LABEL)) || "
if PRE65.count(MAIN_FMT) != 1:
    fatal("the v1.65 form's main-only clause was not found")
SAME_PR = "(github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository))"
# v1.66: merge_group beside the same-repository pull request.
PRE66 = PRE65.replace(MAIN_FMT, "'ubuntu-latest' || ").replace(
    SAME_PR, SAME_PR[:-1] + " || github.event_name == 'merge_group')")
PRE66_LINE = f"    runs-on: {PRE66}   # v1.66\n"
# v1.76: the template's preflight runs on ubuntu-latest; PRE66 stays as a
# synthetic case for parts F, K and L.
# v1.90.0: a light job's runs-on is
# LIGHT, read from the linter itself, before the runs-on it had. Parts H, L6,
# L7 and L8 test what follows LIGHT; part L9 tests LIGHT.
_ns = {}
exec(SCRIPT.split("\nfiles = sorted(", 1)[0], _ns)
LIGHT = _ns["LIGHT"]
OPEN = "${" + "{"
LIGHT_JOBS = ("preflight",)   # v1.95.0: the other five are hosted again


def rest(ro):
    """The runs-on that follows LIGHT: what the job has with CI_LIGHT_RUNNER unset."""
    return ro.replace(OPEN + " " + LIGHT, OPEN + " ", 1)


PRE90_LINE = f"    runs-on: {OPEN} {LIGHT}'ubuntu-latest' }}}}   # v1.90.0: a light job\n"
_pre = PRE_TEXT[PRE_TEXT.index("\n  preflight:"):]
if not re.search(r"^    runs-on: .*$", _pre, re.M) or re.search(r"^    runs-on: .*\n", _pre, re.M).group(0) != PRE90_LINE:
    fatal("ci.yml's preflight runs-on is not the v1.90.0 form (LIGHT, then ubuntu-latest on every event)")
if "vars.CI_MAIN_RUNNER_LABEL)" in PRE66 or "format(" in PRE66:
    fatal("the v1.66 form still reads CI_MAIN_RUNNER_LABEL's value")
case("F1 ci.yml: preflight's runs-on passes, unset and set to the fallback",
     {"ci.yml": wf(PR_ON, job(PRE, name="preflight"))}, 0, ["OK:"])
case("F2 the same runs-on on another ci.yml job fails (c): the variable is preflight's alone",
     {"ci.yml": wf(PR_ON, job(PRE, name="lint"))}, 1, ["ci.yml:lint: (c)", "an unknown label"], ["CI_PREFLIGHT_RUNS_ON"])
case("F3 the same runs-on outside ci.yml fails (c)",
     {"batch.yml": wf(PR_ON, job(PRE, name="preflight"))}, 1, ["batch.yml:preflight: (c)"])
case("F4 a default to any other self-hosted label fails (c)",
     {"ci.yml": wf(PR_ON, job(PRE.replace('\\"bigdisk\\"', '\\"bigdisk-docker\\"').replace('"bigdisk"]', '"bigdisk-docker"]'),
                              name="preflight"))}, 1, ["ci.yml:preflight: (c)", "bigdisk-docker", "CI_PREFLIGHT_RUNS_ON unset"])
case("F5 self-hosted on some event whatever the variable holds fails (c), set",
     {"ci.yml": wf(PR_ON, job("${{ github.event_name == 'push' && fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') "
                              "|| fromJSON(vars.CI_PREFLIGHT_RUNS_ON || '\"ubuntu-latest\"') }}", name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", 'CI_PREFLIGHT_RUNS_ON set to "ubuntu-latest"', "push (refs/heads/main"])
case("F6 the variable without fromJSON fails (c): set, it is not an image name",
     {"ci.yml": wf(PR_ON, job("${{ vars.CI_PREFLIGHT_RUNS_ON || 'ubuntu-latest' }}", name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", 'CI_PREFLIGHT_RUNS_ON set to "ubuntu-latest"'])
case("F7 another variable is not the switch: (c)",
     {"ci.yml": wf(PR_ON, job(PRE.replace("CI_PREFLIGHT_RUNS_ON", "CI_PREFLIGHT_RUNS_ON_X"), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)"])
case("F8 the fallback also serves a fork pull request on github.com: a self-hosted fallback fails (c)",
     {"ci.yml": wf(PR_ON, job(PRE.replace("|| 'ubuntu-latest'", "|| 'bigdisk'"), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", "pull_request (refs/pull/1/merge, fork, CI_PREFLIGHT_RUNS_ON unset, "
      "pull_request: a fork never reaches a self-hosted runner): bigdisk"],
     ["push (refs/heads/main"])
case("F9 the default without the head-repository guard fails (c): a fork pull request would reach the pool",
     {"ci.yml": wf(PR_ON, job(PRE_UNGUARDED, name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", "pull_request (refs/pull/1/merge, fork, CI_PREFLIGHT_RUNS_ON unset, "
      "pull_request: a fork never reaches a self-hosted runner): self-hosted"],
     ["push (refs/heads/main"])
case("F10 a guard that keeps every pull request off the pool passes",
     {"ci.yml": wf(PR_ON, job(PRE.replace(" || github.event.pull_request.head.repo.full_name == github.repository", ""),
                              name="preflight"))}, 0, ["OK:"])

# G. pull_request_target, same-repository and fork (ci-template v1.51)
PRT_ON = ("on:\n  pull_request_target:\n    branches: [main]\n    types: [opened, synchronize]\n"
          "  push:\n    branches: [main]\n")
PRT_ONLY = "${{ github.event_name == 'pull_request_target' && 'bigdisk' || 'ubuntu-latest' }}"
FORK_NOTE = "pull_request_target: a fork never reaches a self-hosted runner"
case("G1 code-review.yml: this repository's workflow passes alone",
     {"code-review.yml": (WORKFLOW.parent / "code-review.yml").read_text()}, 0, ["OK:"])
case("G2 a label picked only under pull_request_target fails (c) on that event, both heads",
     {"signatures.yml": wf(PRT_ON, job(PRT_ONLY, name="signatures"))}, 1,
     ["signatures.yml:signatures: (c)", "pull_request_target (refs/heads/main): bigdisk",
      f"pull_request_target (refs/heads/main, fork, {FORK_NOTE}): bigdisk"])
case("G3 the same text fails without the trigger too, as every event is read in every workflow; no fork note",
     {"signatures.yml": wf(PR_ON, job(PRT_ONLY, name="signatures"))}, 1,
     ["signatures.yml:signatures: (c)", "pull_request_target (refs/heads/main, fork): bigdisk"], [FORK_NOTE])
case("F11 the off-github.com label is not checked: the forge keeps ubuntu-latest",
     {"ci.yml": wf(PR_ON, job(PRE.replace("|| 'ubuntu-latest' }}",  # v1.52: that tail is also a fork's
                                          "|| github.server_url != 'https://github.com' && 'bigdisk' || 'ubuntu-latest' }}"),
                              name="preflight"))}, 0, ["OK:"])
case("G4 a hard-coded self-hosted label under pull_request_target fails (c) on both heads",
     {"signatures.yml": wf(PRT_ON, job("[self-hosted, linux, x64, bigdisk]", name="signatures"))}, 1,
     ["signatures.yml:signatures: (c)", "pull_request_target (refs/heads/main):",
      "pull_request_target (refs/heads/main, fork"])
case("G5 ci.yml with pull_request_target: the unguarded selection gets no overflow for a fork's head",
     {"ci.yml": wf(PRT_ON, job(SEL_PLAIN, name="lint"))}, 1,
     ["ci.yml:lint: (c)", f"pull_request_target (refs/heads/main, fork, runner selection overflow, {FORK_NOTE})"])
case("G6 ci.yml under pull_request: the same selection keeps its overflow (same-repository head)",
     {"ci.yml": wf(PR_ON, job(SEL_PLAIN, name="lint"))}, 0, ["OK:"])
case("G7 ci.yml with pull_request_target: preflight's unset default is no exemption for a fork's head",
     {"ci.yml": wf(PRT_ON, job(PRE_UNGUARDED, name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", f"fork, CI_PREFLIGHT_RUNS_ON unset, {FORK_NOTE}"])
case("G8 a waived self-hosted job under pull_request_target is still the waiver's",
     {"signatures.yml": wf(PRT_ON, job("[self-hosted, linux, x64, bigdisk]  # self-hosted: oversize: test",
                                       name="signatures"))}, 0, ["OK:"])

# H. A jobs block the validator cannot read fails closed (g), never OK.
QWEN = "qwen  # self-hosted: hardware: GPU"
AUX = ("on:\n  pull_request:\n    branches: [main]\n"
       "jobs:\n  aux:\n    runs-on: " + QWEN + "\n    steps:\n      - run: echo hi\n")
for label, text in (
        ("H1 a double-quoted \"jobs\": key", AUX.replace("jobs:\n", '"jobs":\n')),
        ("H2 a single-quoted 'jobs': key", AUX.replace("jobs:\n", "'jobs':\n")),
        ("H3 a flow-style jobs mapping",
         "on:\n  pull_request:\n    branches: [main]\n"
         "jobs: {aux: {runs-on: qwen, steps: [{run: echo hi}]}}  # self-hosted: hardware: GPU\n"),
        ("H4 a job written as a flow mapping",
         "on:\n  pull_request:\n    branches: [main]\n"
         "jobs:\n  aux: {runs-on: qwen, steps: [{run: echo hi}]}  # self-hosted: hardware: GPU\n"),
        ("H5 a whole flow-style workflow",
         "{on: {pull_request: {branches: [main]}}, jobs: {aux: {runs-on: qwen, steps: [{run: echo hi}]}}}\n"),
        ("H6 a job key in an explicit-key form",
         AUX.replace("    runs-on: " + QWEN, "    ? runs-on\n    : " + QWEN)),
        ("H7 a merge key in a job",
         "on:\n  pull_request:\n    branches: [main]\n"
         "x-base: &base\n  runs-on: qwen\n"
         "jobs:\n  aux:\n    <<: *base  # self-hosted: hardware: GPU\n    steps:\n      - run: echo hi\n"),
        ("H8 an aliased runs-on",
         "on:\n  pull_request:\n    branches: [main]\n"
         "env:\n  R: &r qwen\n"
         "jobs:\n  aux:\n    runs-on: *r  # self-hosted: hardware: GPU\n    steps:\n      - run: echo hi\n"),
        ("H9 no jobs key at all", "on:\n  pull_request:\n    branches: [main]\n"),
        ("H10 two jobs keys", AUX + "jobs:\n  other:\n    runs-on: ubuntu-latest\n"),
):
    case(f"{label}: (g), not OK", {"aux.yml": text}, 1, ["aux.yml", "(g)"], ["OK:"])
case("H11 the block-style form of the same workflow is read: (f) for qwen outside code-review.yml",
     {"aux.yml": AUX}, 1, ["aux.yml:aux: (f)"], ["(g)", "OK:"])

# I. `a || b` and `a && b` with an unknown left operand stay unknown: the left
# operand's value, not the right one, is the result whenever it is truthy (||)
# or falsy (&&).
case("I1 an unknown variable before a hosted fallback is not the fallback",
     {"ci.yml": wf(PR_ON, job("${{ vars.RUNNER || 'ubuntu-latest' }}"))}, 1, ["ci.yml:pub:"], ["OK:"])
case("I2 an unknown variable before a hosted fallback is not the fallback, under &&",
     {"ci.yml": wf(PR_ON, job("${{ vars.RUNNER && 'ubuntu-latest' }}"))}, 1, ["ci.yml:pub:"], ["OK:"])
case("I3 a release job guarded by an unknown variable's fallback can run on a pull request",
     {"ci.yml": wf(PR_ON, job(REL, "${{ (vars.ALLOW_RELEASE || 'no') == 'yes' }}"))}, 1, ["ci.yml:pub:"], ["OK:"])
case("I4 a release job guarded by an unknown variable under && can run on a pull request",
     {"ci.yml": wf(PR_ON, job(REL, "${{ (vars.ALLOW_RELEASE && 'no') == 'no' }}"))}, 1, ["ci.yml:pub:"], ["OK:"])
case("I5 literal operands still evaluate exactly: 'ubuntu-latest' || 'bigdisk'",
     {"ci.yml": wf(PR_ON, job("${{ 'ubuntu-latest' || 'bigdisk' }}"))}, 0, ["OK:"])
case("I6 literal operands still evaluate exactly: '' || 'ubuntu-latest'",
     {"ci.yml": wf(PR_ON, job("${{ '' || 'ubuntu-latest' }}"))}, 0, ["OK:"])
case("I7 literal operands still evaluate exactly: 'bigdisk' && 'ubuntu-latest'",
     {"ci.yml": wf(PR_ON, job("${{ 'bigdisk' && 'ubuntu-latest' }}"))}, 0, ["OK:"])
case("I8 an unknown variable cannot open a release guard that is false on its own",
     {"ci.yml": wf(PR_ON, job(REL, GUARD.replace(" }}", " && (vars.ALLOW_RELEASE || 'no') == 'yes' }}")))}, 0, ["OK:"])

# J. a fork's pull request under pull_request (ci-template v1.52)
FORK_PR_NOTE = ("pull_request (refs/pull/1/merge, fork, CI_PREFLIGHT_RUNS_ON unset, "
                "pull_request: a fork never reaches a self-hosted runner)")
case("J1 ci.yml: the v1.49 preflight runs-on fails (c) for a fork's head under pull_request",
     {"ci.yml": wf(PR_ON, job(PRE_UNGUARDED, name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", FORK_PR_NOTE + ": self-hosted, linux, x64, bigdisk"],
     ["pull_request (refs/pull/1/merge, CI_PREFLIGHT_RUNS_ON unset", "push (refs/heads/main"])
case("J2 ci.yml: the v1.52 preflight runs-on passes under pull_request and pull_request_target",
     {"ci.yml": wf(PR_ON.replace("on:\n", "on:\n  pull_request_target:\n    branches: [main]\n"),
                   job(PRE, name="preflight"))}, 0, ["OK:"])
CI_TEXT = WORKFLOW.read_text()
case("J3 this repository's ci.yml with preflight's v1.49 runs-on fails (c), for the fork alone",
     {"ci.yml": CI_TEXT.replace(PRE90_LINE, f"    runs-on: {PRE_UNGUARDED}   # v1.49\n", 1)}, 1,
     ["ci.yml:preflight: (c)", FORK_PR_NOTE], ["ci.yml:lint:", "ci.yml:image:", "ci.yml:ci-gate:"])
case("J4 a selection job that routes a fork's head to the pool itself fails (c) under pull_request",
     {"ci.yml": wf(PR_ON, job("${{ github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name != github.repository && "
                              "fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') || "
                              "fromJSON(needs.preflight.outputs.runner) }}", name="lint"))}, 1,
     ["ci.yml:lint: (c)", "pull_request (refs/pull/1/merge, fork, runner selection overflow, pull_request: a fork never reaches"],
     ["push (refs/heads/main", "pull_request (refs/pull/1/merge):"])


def every_job(head):
    # Each job's runs-on in this repository's ci.yml, read by the lint's own
    # reader on github.com under pull_request, in every state of its inputs
    # it is checked in.
    ns = {}
    exec(SCRIPT.split("\nfiles = sorted(", 1)[0], ns)
    lines = CI_TEXT.splitlines()
    got = {}
    for i, s in enumerate(lines):
        if re.match(r"jobs\s*:\s*(#.*)?$", s):
            for j, name, _ in ns["keys_under"](lines, i):
                for k, key, inline in ns["keys_under"](lines, j):
                    if key == "runs-on":
                        ro = rest(ns["body"](lines, k, inline))
                        if ns["names_release"](ro):
                            continue
                        sels = ns["PRE_SELS"] if name == "preflight" else ("default", "overflow")
                        got[name] = {sel: ns["runs_on_labels"](ro, "pull_request", "refs/pull/1/merge", head, sel)
                                     for sel in sels}
    return got


# LOCAL: the jobs the template gives the selection (preflight its own default),
# and this repository's toolchain-image legs that take it as integration does.
# Its other ci.yml jobs stay on ubuntu-latest on every event.
SELECTION_JOBS = {"preflight", "row", "lint", "image", "lint-gates", "integration", "soak", "ci-gate",
                  "integration-image",  # ci-template v1.85.0: wherever the image jobs run
                  "unit", "coverage", "netfault", "cross-arch",
                  "contrib-dragonboat", "fips",
                  "toolchain-suites"}  # LOCAL (CI wave 1): errfs, modules and clusterproof (#1302)


def selection_case(label, head, want):
    global FAILS
    got = every_job(head)
    bad = {n: v for n, v in got.items() if any(want(n, sel, l) is False for sel, l in v.items())}
    ok = len(got) >= 6 and SELECTION_JOBS <= set(got) and not bad
    print(f"{'PASS' if ok else 'FAIL'}: {label}")
    if not ok:
        FAILS += 1
        print(f"  {len(got)} job(s) read; off: {bad or got}")


selection_case("J5 this repository's ci.yml: every job runs on ubuntu-latest for a fork's pull request on github.com",
               "fork/r", lambda n, sel, l: l == ["ubuntu-latest"])
# v1.64: the other jobs read the selection's outputs, self-hosted only under
# CI_RUNNER_POOL=balanced. v1.65: preflight is bigdisk for a same-repository
# pull request only with the pool balanced and CI_PREFLIGHT_RUNS_ON unset
# (v1.66 unchanged: the main-only labels change a push to main alone).
# v1.78 (DS-11247): template-harness is hosted in every state, as preflight
# (the template's H6).
selection_case("J6 this repository's ci.yml: a same-repository pull request: preflight and template-harness ubuntu-latest (v1.76, v1.78), the rest the selection's default and overflow",
               "o/r", lambda n, sel, l: l == (["ubuntu-latest"] if n in ("preflight", "template-harness")   # v1.76, v1.78: ubuntu-latest in every state
                                             or sel in ("set", "main-set", "default") or n not in SELECTION_JOBS else
                                             ["self-hosted", "linux", "x64", "bigdisk"] if n in ("preflight", "ci-gate", "row")
                                             else ["self-hosted", "linux", "x64", "bigdisk-docker"]))

# K. code-review.yml's guard jobs on the self-hosted pool for a same-repository head (v1.53)
CR_ON = "on:\n  pull_request_target:\n    branches: [main]\n    types: [opened, synchronize]\n"
SAME = ("${{ github.server_url == 'https://github.com' && (github.event.pull_request.head.repo.full_name == github.repository "
        "&& fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') || 'ubuntu-latest') || 'bigdisk' }}")
ANYHEAD = ("${{ github.server_url == 'https://github.com' && (github.event_name == 'pull_request_target' "
           "&& fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') || 'ubuntu-latest') || 'bigdisk' }}")
case("K1 code-review.yml: a guard job on bigdisk for a same-repository head passes",
     {"code-review.yml": wf(CR_ON, job(SAME, name="scope"))}, 0, ["OK:"])
case("K2 code-review.yml: the same pool for a fork's head fails (c)",
     {"code-review.yml": wf(CR_ON, job(ANYHEAD, name="scope"))}, 1,
     ["code-review.yml:scope: (c)", "fork, pull_request_target: a fork never reaches a self-hosted runner"],
     ["pull_request_target (refs/heads/main): self-hosted"])
case("K3 signatures.yml: the same-repository exemption is code-review.yml's alone",
     {"signatures.yml": wf(CR_ON, job(SAME, name="signatures"))}, 1, ["signatures.yml:signatures: (c)"])
case("K4 code-review.yml: another self-hosted label for a same-repository head fails (c)",
     {"code-review.yml": wf(CR_ON, job(SAME.replace('"bigdisk"]', '"bigdisk-docker"]'), name="scope"))}, 1,
     ["code-review.yml:scope: (c)"])

# L. preflight takes the self-hosted pool only for a push to main
# and a same-repository pull request; with the variable unset every other event is hosted.
def preflight_labels(event, ref, head, sel="unset"):
    ns = {}
    exec(SCRIPT.split("\nfiles = sorted(", 1)[0], ns)
    return ns["runs_on_labels"](PRE63, event, ref, head, sel)


for label, event, ref, head, want in (
        ("a push to main", "push", "refs/heads/main", "", ["self-hosted", "linux", "x64", "bigdisk"]),
        ("a same-repository pull request", "pull_request", "refs/pull/1/merge", "o/r", ["self-hosted", "linux", "x64", "bigdisk"]),
        ("a schedule", "schedule", "refs/heads/main", "", ["ubuntu-latest"]),
        ("a workflow_dispatch on main", "workflow_dispatch", "refs/heads/main", "", ["ubuntu-latest"]),
        ("a push of another branch", "push", "refs/heads/feature", "", ["ubuntu-latest"])):
    got = preflight_labels(event, ref, head)
    ok = got == want
    print(f"{'PASS' if ok else 'FAIL'}: L1 preflight, CI_PREFLIGHT_RUNS_ON unset, {label}: {want}")
    if not ok:
        FAILS += 1
        print(f"  got {got}")

# M0 (v1.63): the v1.63 form with both main-only labels set reaches the
# main label on a push to main alone; every other event keeps its v1.52 result.
MAINL = ["self-hosted", "linux", "x64", "main-label"]
for label, event, ref, head, unset, fallback in (
        ("a push to main", "push", "refs/heads/main", "", MAINL, MAINL),
        ("a same-repository pull request", "pull_request", "refs/pull/1/merge", "o/r",
         ["self-hosted", "linux", "x64", "bigdisk"], ["ubuntu-latest"]),
        ("a same-repository pull request on refs/heads/main", "pull_request", "refs/heads/main", "o/r",
         ["self-hosted", "linux", "x64", "bigdisk"], ["ubuntu-latest"]),
        ("a fork's pull request", "pull_request", "refs/pull/1/merge", "fork/r", ["ubuntu-latest"], ["ubuntu-latest"]),
        ("a same-repository pull_request_target", "pull_request_target", "refs/heads/main", "o/r", ["ubuntu-latest"], ["ubuntu-latest"]),
        ("a schedule", "schedule", "refs/heads/main", "", ["ubuntu-latest"], ["ubuntu-latest"]),
        ("a workflow_dispatch on main", "workflow_dispatch", "refs/heads/main", "", ["ubuntu-latest"], ["ubuntu-latest"]),
        ("a push of another branch", "push", "refs/heads/feature", "", ["ubuntu-latest"], ["ubuntu-latest"])):
    for sel, want in (("main", unset), ("main-set", fallback)):
        got = preflight_labels(event, ref, head, sel)
        ok = got == want
        print(f"{'PASS' if ok else 'FAIL'}: M0 preflight, main-only labels set ({sel}), {label}: {want}")
        if not ok:
            FAILS += 1
            print(f"  got {got}")

# M. main-only runner labels on a push to main (v1.63)
PRT_PR_ON = PR_ON.replace("on:\n", "on:\n  pull_request_target:\n    branches: [main]\n")
case("M1 ci.yml: the v1.63 preflight runs-on passes in all four states, pull_request and pull_request_target",
     {"ci.yml": wf(PRT_PR_ON, job(PRE63, name="preflight"))}, 0, ["OK:"])
case("M2 this repository's ci.yml passes with the v1.66 preflight",
     {"ci.yml": CI_TEXT}, 0, ["OK:"])
MAIN_SET_NOTE = "CI_MAIN_RUNNER_LABEL and CI_MAIN_RUNNER_LABEL_DOCKER set, CI_PREFLIGHT_RUNS_ON unset"
case("M3 the main label without the push-to-main condition fails (c): a pull request reaches it",
     {"ci.yml": wf(PR_ON, job(PRE63.replace(MAIN_COND, ""), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", f"pull_request (refs/pull/1/merge, {MAIN_SET_NOTE}): self-hosted, linux, x64, main-label"])
case("M4 the event check without the ref check fails (c): a push of another branch reaches it",
     {"ci.yml": wf(PR_ON, job(PRE63.replace(" && github.ref == 'refs/heads/main' && vars.", " && vars.", 1), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", f"push (refs/heads/feature, {MAIN_SET_NOTE}): self-hosted, linux, x64, main-label"],
     ["pull_request (refs/pull/1/merge, CI_MAIN"])
case("M5 the ref check without the event check fails (c): a schedule or dispatch on main reaches it",
     {"ci.yml": wf(PR_ON, job(PRE63.replace("github.event_name == 'push' && github.ref == 'refs/heads/main' && vars.",
                                            "github.ref == 'refs/heads/main' && vars.", 1), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", f"schedule (refs/heads/main, {MAIN_SET_NOTE}): self-hosted, linux, x64, main-label"])
case("M6 the main label under a pull request only fails (c)",
     {"ci.yml": wf(PR_ON, job(PRE63.replace(MAIN_COND, "github.event_name == 'pull_request' && "), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", f"pull_request (refs/pull/1/merge, {MAIN_SET_NOTE}): self-hosted, linux, x64, main-label"])
case("M7 the docker label on preflight's main path fails (c)",
     {"ci.yml": wf(PR_ON, job(PRE63.replace("vars.CI_MAIN_RUNNER_LABEL)) ||", "vars.CI_MAIN_RUNNER_LABEL_DOCKER)) ||"),
                              name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", f"push (refs/heads/main, {MAIN_SET_NOTE}): self-hosted, linux, x64, main-label-docker"])
case("M8 the same runs-on on another ci.yml job fails (c): the main-only labels are preflight's alone",
     {"ci.yml": wf(PR_ON, job(PRE63, name="lint"))}, 1, ["ci.yml:lint: (c)"])
case("M9 the same runs-on outside ci.yml fails (c)",
     {"batch.yml": wf(PR_ON, job(PRE63, name="preflight"))}, 1, ["batch.yml:preflight: (c)"])

# N. preflight under CI_RUNNER_POOL (v1.65; the template's part L): the v1.63
# placement when the pool is balanced, ubuntu-latest otherwise. v1.66: the
# template's form (PRE66) takes ubuntu-latest where v1.65 took the main label;
# N1 keeps the v1.65 form, which the lint still accepts.
POOL_UNSET_NOTE = "CI_RUNNER_POOL unset, CI_PREFLIGHT_RUNS_ON unset"
case("N1 ci.yml: the v1.65 preflight runs-on passes in all eight states, pull_request and pull_request_target",
     {"ci.yml": wf(PRT_PR_ON, job(PRE65, name="preflight"))}, 0, ["OK:"])
case("N1b ci.yml: the v1.66 preflight runs-on passes in all eight states, pull_request and pull_request_target",
     {"ci.yml": wf(PRT_PR_ON, job(PRE66, name="preflight"))}, 0, ["OK:"])
case("N2 the v1.63 placement under the pool unset fails (c): without balanced, preflight is hosted",
     {"ci.yml": wf(PR_ON, job(PRE66.replace("vars.CI_RUNNER_POOL == 'balanced'", "vars.CI_RUNNER_POOL != 'balanced'"),
                              name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", f"push (refs/heads/main, {POOL_UNSET_NOTE}): self-hosted, linux, x64, bigdisk"])
case("N3 a balanced placement that reaches a fork's pull request fails (c)",
     {"ci.yml": wf(PR_ON, job(PRE66.replace("(github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository)",
                                            "github.event_name == 'pull_request'"), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)", "a fork never reaches a self-hosted runner"])
case("N4 the same runs-on on another ci.yml job fails (c): CI_RUNNER_POOL in a runs-on is preflight's alone",
     {"ci.yml": wf(PR_ON, job(PRE66, name="lint"))}, 1, ["ci.yml:lint: (c) reads CI_RUNNER_POOL"])
case("N5 a preflight that reads CI_RUNNER_POOL without CI_PREFLIGHT_RUNS_ON fails (c): the pool is read in preflight's states only",
     {"ci.yml": wf(PR_ON, job("${{ vars.CI_RUNNER_POOL == 'balanced' && fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]') || 'ubuntu-latest' }}",
                              name="preflight"))}, 1, ["ci.yml:preflight: (c) reads CI_RUNNER_POOL"])


# N6: this repository's preflight, evaluated in each state for each event: with
# the pool unset ubuntu-latest everywhere (v1.64); balanced, v1.63's table
# but ubuntu-latest for a push to main with the main-only labels set (v1.66);
# merge_group placed like a same-repository pull request (v1.66), and
# hosted in every state without `balanced`.
def pre_table():
    ns = {}
    exec(SCRIPT.split("\nfiles = sorted(", 1)[0], ns)
    lines = CI_TEXT.splitlines()
    ro = None
    for i, s in enumerate(lines):
        if re.match(r"jobs\s*:\s*(#.*)?$", s):
            for j, name, _ in ns["keys_under"](lines, i):
                if name == "preflight":
                    for k, key, inline in ns["keys_under"](lines, j):
                        if key == "runs-on":
                            ro = rest(ns["body"](lines, k, inline))
    return ns, ro


NS, PRE_RO = pre_table()
BIG = ["self-hosted", "linux", "x64", "bigdisk"]
MAINL = ["self-hosted", "linux", "x64", "main-label"]
HOSTED = ["ubuntu-latest"]
L_EVENTS = (("push to main", "push", "refs/heads/main", None),
            ("same-repository pull_request", "pull_request", "refs/pull/1/merge", "o/r"),
            ("fork pull_request", "pull_request", "refs/pull/1/merge", "fork/r"),
            ("merge_group", "merge_group", "refs/heads/gh-readonly-queue/main/pr-1-abc", None),
            ("schedule", "schedule", "refs/heads/main", None),
            ("workflow_dispatch on main", "workflow_dispatch", "refs/heads/main", None),
            ("push of another branch", "push", "refs/heads/feature", None),
            ("same-repository pull_request_target", "pull_request_target", "refs/heads/main", "o/r"))
# v1.76: the template's preflight is
# ubuntu-latest in every state for every event; the v1.66 balanced table
# (bigdisk for bal-unset/bal-main pushes, same-repository PRs and merge_group)
# is withdrawn.
L_WANT = {}
L_BAD = []
for sel in NS["PRE_SELS"]:
    for label, ev, ref, head in L_EVENTS:
        got = NS["runs_on_labels"](PRE_RO, ev, ref, head, sel) if PRE_RO else None
        want = L_WANT.get((sel, label), HOSTED)
        if got != want:
            L_BAD.append(f"{sel}, {label}: {got}, wanted {want}")
L_OK = PRE_RO is not None and len(NS["PRE_SELS"]) == 8 and not L_BAD
print(f"{'PASS' if L_OK else 'FAIL'}: N6 this repository's preflight (v1.76): ubuntu-latest on every event in every CI_RUNNER_POOL and CI_PREFLIGHT_RUNS_ON state")
if not L_OK:
    FAILS += 1
    print("  " + "; ".join(L_BAD or ["preflight's runs-on not read"]))


# L8 (v1.89.1): preflight, gitleaks and queue-sweep name their runner
# themselves, so they have no overflow: they are ubuntu-latest on every event,
# merge_group included, and none of them reads CI_QUEUE_RUNNER_LABEL.
L8_BAD, L8_JOBS = [], 0
_lines = PRE_TEXT.splitlines()
for i, s in enumerate(_lines):
    if not re.match(r"jobs\s*:\s*(#.*)?$", s):
        continue
    for j, name, _ in NS["keys_under"](_lines, i):
        if name not in ("preflight", "gitleaks", "queue-sweep"):
            continue
        for k, key, inline in NS["keys_under"](_lines, j):
            if key != "runs-on":
                continue
            L8_JOBS += 1
            ro = rest(NS["body"](_lines, k, inline))
            if "CI_QUEUE_RUNNER_LABEL" in ro:
                L8_BAD.append(f"{name}: reads the queue label")
                continue
            for label, ev, ref, head in L_EVENTS:
                got = NS["runs_on_labels"](ro, ev, ref, head, "unset" if name == "preflight" else "default")
                if got != HOSTED:
                    L8_BAD.append(f"{name}, {label}: {got}, wanted {HOSTED}")
L8_OK = L8_JOBS == 3 and not L8_BAD
print(f"{'PASS' if L8_OK else 'FAIL'}: L8 preflight, gitleaks and queue-sweep: ubuntu-latest on every event, merge_group included (v1.89.1)")
if not L8_OK:
    FAILS += 1
    print(f"  {L8_JOBS} job(s) read; " + "; ".join(L8_BAD))


# L7 (v1.66, the v1.65 defect): CI_MAIN_RUNNER_LABEL is never spliced into
# preflight's labels. With a hostile value (CI_MAIN_RUNNER_LABEL_DOCKER valid),
# balanced, the template's preflight on a push to main is ubuntu-latest, or
# bigdisk when the value is empty (unset); no state or event yields a label
# that carries the value. The v1.65 form, read the same way, does splice it:
# the check sees the defect.
HOSTILE = ('x","gpu', 'a\\b', 'UPPER', '')
L7_BAD = []
SAVED = dict(NS["MAIN_SET"])
try:
    for val in HOSTILE:
        NS["MAIN_SET"]["vars.ci_main_runner_label"] = val
        for sel in NS["PRE_SELS"]:
            for label, ev, ref, head in L_EVENTS:
                try:
                    got = NS["runs_on_labels"](PRE_RO, ev, ref, head, sel) if PRE_RO else None
                except ValueError as e:
                    L7_BAD.append(f"{val!r}, {sel}, {label}: cannot be read ({e})")
                    continue
                if got is None or (val and any(val in g for g in got)):
                    L7_BAD.append(f"{val!r}, {sel}, {label}: {got}")
                if sel in ("bal-main", "bal-main-set") and label == "push to main":
                    want = HOSTED   # v1.76: ubuntu-latest in every state
                    if got != want:
                        L7_BAD.append(f"{val!r}, {sel}, push to main: {got}, wanted {want}")
                if label != "push to main" and got != L_WANT.get((sel, label), HOSTED):
                    L7_BAD.append(f"{val!r}, {sel}, {label}: {got}, wanted {L_WANT.get((sel, label), HOSTED)} (unchanged)")
    NS["MAIN_SET"]["vars.ci_main_runner_label"] = 'x","gpu'
    try:
        old = NS["runs_on_labels"](PRE65, "push", "refs/heads/main", None, "bal-main")
    except ValueError:
        old = None
    seen = old is None or old != HOSTED
finally:
    NS["MAIN_SET"].clear()
    NS["MAIN_SET"].update(SAVED)
L7_OK = PRE_RO is not None and not L7_BAD and seen
print(f"{'PASS' if L7_OK else 'FAIL'}: L7 a hostile CI_MAIN_RUNNER_LABEL ({', '.join(repr(v) for v in HOSTILE)}) never reaches "
      f"preflight's labels; a push to main is ubuntu-latest (v1.76), and the v1.65 form would have spliced it")
if not L7_OK:
    FAILS += 1
    print("  " + "; ".join(L7_BAD or [f"the v1.65 form gave {old} for 'x\",\"gpu': the check does not see the defect"]))

# L9 (v1.90.0): LIGHT. The linter takes off LIGHT, and nothing that differs
# from it, in ci.yml alone, and checks what follows.
def light_table():
    got = {}
    for i, s in enumerate(_lines):
        if re.match(r"jobs\s*:\s*(#.*)?$", s):
            for j, name, _ in NS["keys_under"](_lines, i):
                for k, key, inline in NS["keys_under"](_lines, j):
                    if key == "runs-on":
                        got[name] = NS["body"](_lines, k, inline)
    return got


def check9(label, ok, note=""):
    global FAILS
    print(f"{'PASS' if ok else 'FAIL'}: {label}")
    if not ok:
        FAILS += 1
        print(f"  {note}")


RO9 = light_table()
WITH = sorted(n for n, ro in RO9.items() if ro.count("vars.CI_LIGHT_RUNNER"))
check9("L9 the light jobs, and no other job, read CI_LIGHT_RUNNER", WITH == sorted(LIGHT_JOBS), WITH)
OFF9 = [n for n in LIGHT_JOBS if not RO9.get(n, "").startswith(OPEN + " " + LIGHT) or "CI_LIGHT_RUNNER" in rest(RO9[n])]
check9("L9 each light job's runs-on begins with LIGHT, exactly, once", not OFF9, OFF9)


def light_ro(prefix, tail="'ubuntu-latest'"):
    return f"{OPEN} {prefix}{tail} }}}}"


case("L9 LIGHT before ubuntu-latest passes in ci.yml",
     {"ci.yml": wf(PR_ON, job(light_ro(LIGHT), name="preflight"))}, 0, ["OK:"])
case("L9 LIGHT in another job of ci.yml fails",
     {"ci.yml": wf(PR_ON, job(light_ro(LIGHT), name="lint"))}, 1, ["ci.yml:lint: (c) reads CI_LIGHT_RUNNER"])
case("L9 LIGHT in another workflow fails",
     {"other.yml": wf(PR_ON, job(light_ro(LIGHT), name="preflight"))}, 1, ["other.yml:preflight: (c) reads CI_LIGHT_RUNNER"])
SAME9 = " && github.event.pull_request.head.repo.full_name == github.repository"
for what, a, b in (("without the fork check", SAME9, ""),
                   ("without the balanced pool", "vars.CI_RUNNER_POOL == 'balanced' && ", ""),
                   ("without the list of labels", "contains(", "!contains("),
                   ("with another label in the list", '"light",', '"light","gpu",'),
                   ("on every attempt", "github.run_attempt == 1 && ", ""),
                   ("on every event", "github.event_name == 'pull_request' && ", ""),
                   ("without the pr-tier label", ',"pr-tier"]', "]")):
    if LIGHT.count(a) != 1:
        fatal(f"L9: LIGHT holds {a!r} {LIGHT.count(a)} times")
    case(f"L9 LIGHT {what} fails", {"ci.yml": wf(PR_ON, job(light_ro(LIGHT.replace(a, b)), name="preflight"))}, 1,
         ["ci.yml:preflight: (c) reads CI_LIGHT_RUNNER"])
case("L9 LIGHT twice fails", {"ci.yml": wf(PR_ON, job(light_ro(LIGHT + LIGHT), name="preflight"))}, 1, ["ci.yml:preflight:"])
case("L9 LIGHT before a runs-on that sends a fork to a self-hosted unit fails (c) for that runs-on",
     {"ci.yml": wf(PR_ON, job(light_ro(LIGHT, "fromJSON('[\"self-hosted\",\"linux\",\"x64\",\"bigdisk\"]')"), name="preflight"))}, 1,
     ["ci.yml:preflight: (c)"])


# The value of LIGHT itself, by plain evaluation: the expression's operators
# and the three functions it calls, over each event and each variable value.
def light_value(ev, ref, head, pool, runner, server="https://github.com", attempt=1):
    import json
    env = {"github.server_url": server, "vars.CI_RUNNER_POOL": pool, "vars.CI_LIGHT_RUNNER": runner, "github.event_name": ev,
           "github.ref": ref, "github.event.pull_request.head.repo.full_name": head or "", "github.repository": "o/r",
           "github.run_attempt": attempt}
    e = LIGHT[:-len(" || ")]
    parts = re.split(r"('[^']*')", e)
    for i, s in enumerate(parts):
        if i % 2 == 0:
            for name in sorted(env, key=len, reverse=True):
                s = re.sub(r"(?<![\w.])" + re.escape(name) + r"(?![\w.])", lambda m: f"E[{name!r}]", s)
            parts[i] = s.replace("&&", " and ").replace("||", " or ")
    return eval("".join(parts), {"__builtins__": {}}, {
        "E": env, "contains": lambda a, b: b in a, "fromJSON": json.loads,
        "format": lambda f, *a: re.sub(r"\{(\d)\}", lambda m: a[int(m.group(1))], f)})


OWN = {"same-repository pull_request"}   # merge_group is hosted (v1.94.0), a push too (v1.95.0)
BAD9 = []
for label, ev, ref, head in L_EVENTS + (("a deleted fork's pull_request", "pull_request", "refs/pull/1/merge", None),
                                        ("workflow_run", "workflow_run", "refs/heads/main", None),
                                        ("a tag", "push", "refs/tags/v1", None)):
    for pool9 in ("", "hosted", "self-hosted", "balanced"):
        for runner in ("", "light", "bigdisk", "bigdisk-docker", "gpu", "ubuntu-latest", 'light","gpu', "LIGHT", "big"):
            for server in ("https://github.com", "https://forge.invalid"):
                for attempt in (1, 2, 3):
                    got = light_value(ev, ref, head, pool9, runner, server, attempt)
                    want = (["self-hosted", "linux", "x64", runner, "pr-tier"] if label in OWN and pool9 == "balanced" and attempt == 1
                            and runner in ("light", "bigdisk", "bigdisk-docker") and server == "https://github.com" else False)
                    if (got or False) != want:
                        BAD9.append(f"{label}, {pool9!r}, {runner!r}, {server}, attempt {attempt}: {got}, wanted {want}")
check9("L9 LIGHT names an own unit for the first attempt of a same-repository pull request alone, "
       "with the pool balanced and one of three labels, and is false otherwise", not BAD9, "; ".join(BAD9[:6]))

print(f"{'ALL PASS' if not FAILS else f'{FAILS} FAILED'}")
sys.exit(1 if FAILS else 0)
