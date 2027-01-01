"""Tests of the documentation-only push to main (ci-template
v1.87.0, 2026-12-26): it runs only the docs checks, and any doubt runs
everything.

  D  the diff step of ci.yml, under bash in real git repositories
  G  the CI Gate step on such a push, and without one
  I  the job and step conditions of ci.yml
  P  the push filters of signatures, codeql and toolchain-image, and the
     pattern in release-publish.sh, against DOCS_PUSH_PATTERN

  python3 -I test/buildgates/testdata/ci-docs-push-tests.py
"""
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL (go-quicraft): the workflows live under .github/workflows/ and the
# script under scripts/, three levels above this directory.
TOP = os.path.join(HERE, "..", "..", "..")
failures = []


def read(name):
    where = (".github", "workflows") if name.endswith(".yml") else ("scripts",)
    with open(os.path.join(TOP, *where, name)) as f:
        return f.read()


def check(cond, msg):
    print(("PASS: " if cond else "FAIL: ") + msg)
    if not cond:
        failures.append(msg)


def step(text, name):
    m = re.search(r"\n      - name: " + re.escape(name) + r"\n((?:        [^\n]*\n)*?)        run: \|\n((?:          [^\n]*\n|\n)*)", text)
    return m.group(1), "\n".join(line[10:] for line in m.group(2).splitlines())


CI = read("ci.yml")
PATTERN = re.search(r"^  DOCS_PUSH_PATTERN: '(.*)'$", CI, re.M).group(1)
# LOCAL: the documents a test reads are code to this step.
TESTED = re.search(r"^  DOCS_TESTED_PATTERN: '(.*)'$", CI, re.M).group(1)
HEAD_ENV, DIFF = step(CI, "Is every changed file docs or markdown?")

# git_fixture_test.go's gitFixtureSettings: a push can start a detached
# maintenance run on the receiving side, which goes on writing below the
# directory while it is removed. The environment does not reach that side, so
# they go into the bare repository's own configuration file.
GIT_FIXTURE_SETTINGS = (("gc.auto", "0"), ("gc.autoDetach", "false"),
                        ("maintenance.auto", "false"), ("receive.autogc", "false"))

# ---- D: the diff step ----------------------------------------------------------
with tempfile.TemporaryDirectory() as root:
    env = {"PATH": os.environ["PATH"], "HOME": root, "GIT_CONFIG_NOSYSTEM": "1",
           "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
           "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
    bare, work = os.path.join(root, "remote.git"), os.path.join(root, "work")

    def git(*a, cwd=work):
        return subprocess.run(["git", *a], cwd=cwd, env=env, check=True, capture_output=True, text=True).stdout.strip()

    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", bare], check=True, env=env)
    for key, value in GIT_FIXTURE_SETTINGS:
        subprocess.run(["git", "config", "--file", os.path.join(bare, "config"), key, value], check=True, env=env)
    subprocess.run(["git", "init", "-q", "-b", "main", work], check=True, env=env)
    git("remote", "add", "origin", bare)
    git("config", "uploadpack.allowAnySHA1InWant", "true", cwd=bare)

    def commit(*paths):
        for p in paths:
            full = os.path.join(work, p)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "a") as f:
                f.write("x\n")
            git("add", p)
        git("commit", "-q", "--allow-empty", "-m", " ".join(paths) or "empty")
        git("push", "-q", "origin", "main")
        return git("rev-parse", "HEAD")

    n = 0

    def run(before, sha, event="push", ref="refs/heads/main", **extra):
        """The step in a fresh one-commit checkout of sha, as on a push."""
        global n
        n += 1
        repo, out = os.path.join(root, f"c{n}"), os.path.join(root, f"out{n}")
        subprocess.run(["git", "init", "-q", repo], check=True, env=env)
        git("remote", "add", "origin", "file://" + bare, cwd=repo)
        git("fetch", "-q", "--depth=1", "origin", sha, cwd=repo)
        git("checkout", "-q", sha, cwd=repo)
        open(out, "w").close()
        p = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", DIFF], cwd=repo, capture_output=True, text=True,
                           env={**env, "EVENT": event, "REF": ref, "BEFORE": before, "PUSH_SHA": sha, "READ_TOKEN": "tok",
                                "GITHUB_SERVER_URL": "https://github.com", "GITHUB_OUTPUT": out, "BASE": "", "HEAD": "",
                                "CI_FULL_LABEL": "false", "MERGE_QUEUE": "true", "DOCS_PUSH_PATTERN": PATTERN, "DOCS_TESTED_PATTERN": TESTED,
                                "INTEGRATION_PATTERN": ".", "CODE_PATTERN": ".", "LINT_GATES_PATTERN": ".",
                                "CI_COMPONENTS": "", "CI_AFFECTED_ALL_PATTERN": "", **extra})
        return p.returncode, dict(x.split("=", 1) for x in open(out).read().splitlines()), p.stdout + p.stderr

    def docs(r):
        rc, o, _ = r
        return rc == 0 and (o["docs_push"], o["docs_only"], o["lint_gates"], o["integration_paths"]) == ("true", "true", "false", "false")

    def everything(r):
        rc, o, _ = r
        return rc == 0 and (o["docs_push"], o["docs_only"], o["lint_gates"], o["integration_paths"],
                            o["code_paths"], o["go_paths"], o["components"]) == ("false", "false", "true", "true", "true", "true", ",all,")

    a = commit("main.go", "README.md")
    b = commit("README.md", "docs/SPEC.md", "docs/a.png", "sdk/go/NOTES.md")
    c = commit("docs/b.md")
    d = commit("main.go", "docs/b.md")
    e = commit("docs/c.md")
    f = commit()
    git("mv", "main.go", "docs/main.go")
    g = commit()
    r = run(a, b)
    check(docs(r), f"D1 a docs-only push runs the docs checks: {r[1]}")
    check("tok" not in r[2].replace("x-access-token", ""), "D1 the token is not printed")
    check(docs(run(a, c)), "D2 a push of two docs-only commits")
    check(everything(run(b, d)), "D3 a push with one code file runs everything")
    check(everything(run(b, e)), "D4 a push whose last commit is docs and an earlier one is code runs everything")
    check(everything(run(f, g)), "D5 a code file moved into docs/ is a code change (--no-renames)")
    check(everything(run(e, f)), "D6 an empty diff runs everything")
    check(everything(run("0" * 40, b)), "D7 no previous commit runs everything")
    check(everything(run("", b)), "D8 an empty event.before runs everything")
    check(everything(run("1" * 40, b)), "D9 a previous commit that cannot be fetched runs everything")
    check(everything(run("--upload-pack=x", b)), "D10 a value that is no commit id runs everything")
    for event in ("merge_group", "schedule", "workflow_dispatch"):
        check(everything(run(a, b, event=event)), f"D11 {event} runs everything")
    check(everything(run(a, b, ref="refs/heads/x")), "D12 a push to another branch runs everything")
    # LOCAL: a tested document is no docs-only change.
    h = commit("docs/threat-model.md")
    check(everything(run(g, h)), "D16 a document a test reads runs everything")
    for bad in ("", "("):
        check(everything(run(a, b, DOCS_PUSH_PATTERN=bad)), f"D14 the pattern {bad!r} runs everything")
    i = commit("notes.txt", "logo.png")
    check(everything(run(h, i)), "D15 .txt and image files outside docs/ are docs on a pull request only")
for line in ("REF: ${{ github.ref }}", "BEFORE: ${{ github.event.before }}", "PUSH_SHA: ${{ github.sha }}"):
    check(line in HEAD_ENV, f"D13 the step reads {line}")

# ---- G: CI Gate ----------------------------------------------------------------
gate = CI[CI.index("\n  ci-gate:\n"):]
body = gate[gate.index("          BAD=0\n"):gate.index("          exit $BAD\n")] + "          exit $BAD\n"
body = "\n".join(line[10:] for line in body.splitlines())
JOBS = re.findall(r"^ *check (\S+) +\"\$\{\{ needs\.\S+\.result \}\}\" (\w+)", body, re.M)
check(len(JOBS) >= 11 and "DOCS_PUSH: ${{ needs.preflight.outputs.docs_push == 'true' }}" in gate, f"G0 {len(JOBS)} jobs in CI Gate")


def ci_gate(results, docs_push="true"):
    script = re.sub(r"\$\{\{ needs\.(\S+)\.result \}\}", lambda m: results.get(m.group(1), "skipped"), body)
    env = {"PATH": os.environ["PATH"], "FULL_TIER": "true", "NIGHTLY": "false", "SCHEDULE": "false", "SCHEDULE_GUARD": "run",
           "PROOF": "", "DOCS_ONLY": docs_push, "DOCS_PUSH": docs_push, "LINT_GATES_SEL": "false" if docs_push == "true" else "true",
           "INTEGRATION_SEL": "true", "CODE_SEL": "true", "GO_SEL": "true", "IT_NONE": "false", "PULL": "false", "DIFF_EVENT": "false",
           "QUEUE": "false", "MQ_SKIP": "", "MQ_PROOF": "", "TOOLCHAIN_HIT": "false", "RUNNER_DOCKER": '"ubuntu-latest"',
           "SERVER_URL": "https://github.com"}
    p = subprocess.run(["bash", "-eo", "pipefail", "-c", script], env=env, capture_output=True, text=True)
    return p.returncode, p.stdout + p.stderr


# LOCAL: ci.yml has a Signatures job here, which runs on every push.
ran = {"preflight": "success", "lint": "success", "signatures": "success"}
rc, out = ci_gate(ran)
check(rc == 0, f"G1 a docs-only push passes with preflight, Lint and Signatures alone:\n{out}")
for job in ("preflight", "lint", "signatures"):
    for result in ("skipped", "failure", "cancelled"):
        check(ci_gate({**ran, job: result})[0] != 0, f"G2 {job} {result} fails a docs-only push")
for job, _ in JOBS:
    check(ci_gate({**ran, job: "failure"})[0] != 0, f"G3 a failed {job} fails a docs-only push")
allrun = {job: "success" for job, _ in JOBS}
for job, kind in JOBS:
    if kind in ("pr", "code", "scoped", "full", "once"):
        check(ci_gate({**allrun, job: "skipped"}, "false")[0] != 0, f"G4 a skipped {job} fails any other push")

# ---- I: the conditions of ci.yml -----------------------------------------------
jobs = dict(re.findall(r"^  ([a-z-]+):\n((?:    .*\n|  *#.*\n|\n)+)", CI.split("\njobs:\n")[1], re.M))


def cond(job):
    m = re.search(r"^    if: (.*)$", jobs[job], re.M)
    return m.group(1) if m else ""


check("docs_push: ${{ steps.diff.outputs.docs_push }}" in jobs["preflight"], "I1 preflight hands docs_push on")
check("needs.preflight.outputs.docs_push != 'true'" in cond("toolchain"), "I2 no toolchain image is built")
for job in ("image", "integration-image", "template-harness"):
    check("needs.preflight.outputs.docs_only != 'true'" in cond(job), f"I3 {job} skips")
check("needs.preflight.outputs.lint_gates != 'false'" in cond("lint-gates"), "I3 lint-gates skips")
check("needs.integration-image.result == 'success'" in cond("integration"), "I3 integration skips with its image job")
lint = jobs["lint"]
check("docs_only" not in cond("lint") and "docs_push" not in cond("lint"), "I4 Lint runs")
steps = {re.match(r".*", s).group(0): s for s in re.split(r"^      - (?:name: )?", lint, flags=re.M)[1:]}
for name, s in steps.items():
    s = re.sub(r"^\s*#.*\n", "", s, flags=re.M)  # the last step carries the next job's comments
    sets = 'TOOLCHAIN_IMAGE=' in s and "GITHUB_ENV" in s
    if sets:
        check("needs.preflight.outputs.docs_push != 'true'" in s, f"I5 Lint gets no image on a docs-only push: {name}")
    elif re.search(r"in-toolchain-image\.sh|^ *(?:run: )?make (?!-s)", s, re.M):
        m = re.search(r"^        if: (.*)$", s, re.M)
        check(bool(m) and "env.TOOLCHAIN_IMAGE != ''" in m.group(1), f"I6 a step that needs the image skips without it: {name}")
# LOCAL: this repository's Lint has no step for the SPEC and ROADMAP agreement
# or for the pattern file, so the template's I7 has nothing to read here.

# ---- P: one rule everywhere ----------------------------------------------------
check(PATTERN == r"(\.md$|^docs/)", f"P1 the pinned pattern: {PATTERN}")
for name in ("signatures.yml", "codeql.yml", "toolchain-image.yml"):
    on = read(name).split("\non:\n")[1].split("\nconcurrency:")[0]
    check(re.findall(r"paths-ignore: (.*)", on) == ["['**.md', 'docs/**']"], f"P2 {name} ignores the same paths, once")
    push = re.search(r"^  push:\n((?:    .*\n)+)", on, re.M).group(1)
    check("paths-ignore" in push and "branches: [main]" in push, f"P2 {name}: on its push only")
# release-publish.sh keeps the push rule under its own name, DOCS_ONLY_PATTERN.
check(f"\nDOCS_ONLY_PATTERN='{PATTERN}'" in read("release-publish.sh"), "P3 release-publish.sh has the same pattern")

print(f"{len(failures)} failure(s)")
sys.exit(1 if failures else 0)
