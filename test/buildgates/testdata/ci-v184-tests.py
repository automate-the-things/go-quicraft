"""ci.yml v1.84.0: the CODE_PATTERN scope, and ci:full keeping the path scopes
under the merge queue.

Tenant Agent order, ruling 1894. The preflight step `Is every changed file
docs or markdown?` is read out of ci.yml and run under bash -e against a
temporary git repository; CI Gate's `Fail closed on any non-success` is run
with its needs' results substituted.

  S0  the shape: CODE_PATTERN defaults to `.`; preflight exports code_paths;
      the diff step reads CI_MERGE_QUEUE; image, template-harness and
      Integration skip on code_paths false; the build-tag assertion skips and
      the releasability test runs on it; CI Gate reads it as CODE_SEL.
  C1  queue, a diff that misses CODE_PATTERN: code_paths=false and
      integration_paths=false.
  C2  queue, a diff with one file matching CODE_PATTERN: code_paths=true.
  C3  no queue (CI_MERGE_QUEUE unset or not `true`): code_paths=true whatever
      the diff.
  C4  queue, the default `.`: code_paths=true.
  C5  queue, an empty CODE_PATTERN: code_paths=true (matches every file).
  C6  queue, a CODE_PATTERN grep refuses: code_paths=true (an error runs).
  C7  queue, an unreadable diff: code_paths=true, docs_only=false.
  C8  push and merge_group: code_paths=true, integration_paths=true.
  F1  queue, ci:full, docs-only diff: docs_only=true, integration_paths=false.
  F2  queue, ci:full, a code diff that misses LINT_GATES_PATTERN:
      lint_gates=false, docs_only=false, integration_paths by its pattern.
  F3  no queue, ci:full, docs-only diff: docs_only=false, lint_gates=true,
      code_paths=true (v1.41, unchanged).
  F4  no queue, no label, docs-only diff: docs_only=true (v1.24, unchanged).
  G1  CI Gate, PR, CODE_SEL false: skipped code jobs pass.
  G2  CI Gate, PR, CODE_SEL false: a skipped `pr` job still fails.
  G3  CI Gate, merge_group: CODE_SEL false (never set there) proves nothing:
      a skipped code job fails.
  G4  CI Gate, ci:full PR under the queue, docs-only: a skipped Integration
      passes as `full` on integration_paths false.

go-quicraft: S0 accepts any CODE_PATTERN (this repository narrows it), checks
the unit and coverage jobs beside image and template-harness, and checks
Integration through integration_paths: test/buildgates pins the integration
job's `if:` to the full-tier condition, and code_paths false sets
integration_paths false (C1). The scenarios also set DOCS_TESTED_PATTERN
(#1250), which the diff step reads beside DOCS_ONLY_PATTERN.

Run: python3 -I test/buildgates/testdata/ci-v184-tests.py .github/workflows/ci.yml
"""
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
YML = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(HERE), "ci.yml")
FAILS = []


def check(cond, msg):
    print(("ok   " if cond else "FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


TEXT = open(YML).read()


def job_block(name):
    i = TEXT.find("\n  " + name + ":\n")
    if i < 0:
        sys.exit("FAIL: no job " + name)
    m = re.compile(r"\n  [a-z][\w-]*:\n").search(TEXT, i + 1)
    return TEXT[i:m.start() if m else len(TEXT)]


def step_script(text, name):
    m = re.search(r"\n      - name: " + re.escape(name) + r"\n(?:        [^\n]*\n|          [^\n]*\n)*?        run: \|\n((?:          [^\n]*\n|\n)*)", text)
    if not m:
        sys.exit("FAIL: no step " + name)
    return "\n".join(line[10:] for line in m.group(1).splitlines()) + "\n"


def job_if(name):
    m = re.search(r"\n    if: \$\{\{(.*)\}\}", job_block(name))
    return m.group(1) if m else ""


# S0: shape.
check(re.search(r"\n  CODE_PATTERN: '[^'\n]+'\n", TEXT) is not None, "S0 CODE_PATTERN is set")
pre = job_block("preflight")
check("      code_paths: ${{ steps.diff.outputs.code_paths }}" in pre, "S0 preflight exports code_paths")
check("MERGE_QUEUE: ${{ vars.CI_MERGE_QUEUE }}" in pre, "S0 the diff step reads CI_MERGE_QUEUE")
for job in ("image", "unit", "coverage", "template-harness"):
    check("needs.preflight.outputs.code_paths != 'false'" in job_if(job), f"S0 {job} skips on code_paths false")
check("needs.preflight.outputs.integration_paths != 'false'" in job_if("integration"),
      "S0 integration skips on integration_paths false, which code_paths false sets")
lint = job_block("lint")
m = re.search(r"- name: Releasability test \(docs-only PR\)\n        if: \$\{\{(.*)\}\}", lint)
check(m is not None and "needs.preflight.outputs.code_paths == 'false'" in m.group(1),
      "S0 the releasability test runs on code_paths false")
m = re.search(r"- name: Assert every build tag selects code\n        if: \$\{\{(.*)\}\}", lint)
check(m is not None and "needs.preflight.outputs.code_paths != 'false'" in m.group(1),
      "S0 the build-tag assertion skips on code_paths false")
gate = job_block("ci-gate")
check("CODE_SEL: ${{ needs.preflight.outputs.code_paths != 'false' }}" in gate, "S0 CI Gate reads CODE_SEL")

DIFF = step_script(pre, "Is every changed file docs or markdown?")


def git(d, *a):
    subprocess.run(["git", "-C", d, *a], check=True, capture_output=True)


def scenario(files, event="pull_request", full="false", queue="true", code=r"\.go$|(^|/)go\.(mod|sum)$|^Makefile$",
             integ=r"^pkg/", bad_base=False):
    with tempfile.TemporaryDirectory() as d:
        git(d, "init", "-q", "-b", "main")
        git(d, "config", "user.email", "t@example.invalid")
        git(d, "config", "user.name", "t")
        git(d, "config", "commit.gpgsign", "false")
        for f in ("go.mod", "main.go", "README.md", "Makefile"):
            open(os.path.join(d, f), "w").write("base\n")
        git(d, "add", "-A")
        git(d, "commit", "-qm", "base")
        base = subprocess.run(["git", "-C", d, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        for f in files:
            p = os.path.join(d, f)
            os.makedirs(os.path.dirname(p) or d, exist_ok=True)
            open(p, "a").write("change\n")
        git(d, "add", "-A")
        git(d, "commit", "-qm", "head")
        head = subprocess.run(["git", "-C", d, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        out = os.path.join(d, "out")
        env = dict(os.environ, BASE=("0" * 40 if bad_base else base), HEAD=head, EVENT=event,
                   CI_FULL_LABEL=full, MERGE_QUEUE=queue, GITHUB_OUTPUT=out, CODE_PATTERN=code,
                   DOCS_ONLY_PATTERN=r"\.(md|txt|png|jpe?g|gif|webp|avif|bmp|ico|tiff?)$",
                   DOCS_ONLY_EXCLUDE=r"^\.github/|(^|/)\.claude/|(^|/)testdata/|(^|/)(CLAUDE|CLAUDE\.local|AGENTS|SKILL)\.md$|(^|/)(CMakeLists|requirements)\.txt$",
                   DOCS_TESTED_PATTERN=r"^docs/tested/", LINT_GATES_PATTERN=r"^scripts/",
                   INTEGRATION_PATTERN=integ)
        r = subprocess.run(["bash", "-e", "-c", DIFF], cwd=d, env=env, capture_output=True, text=True)
        o = dict(l.split("=", 1) for l in open(out).read().split()) if os.path.exists(out) else {}
        return r.returncode, o


JS = ["sdk/javascript/package-lock.json"]
rc, o = scenario(JS)
check(rc == 0 and o.get("code_paths") == "false" and o.get("integration_paths") == "false" and o.get("docs_only") == "false",
      "C1 queue, lock file only: code_paths=false, integration_paths=false")
rc, o = scenario(JS + ["pkg/a.go"])
check(rc == 0 and o.get("code_paths") == "true", "C2 queue, one Go file: code_paths=true")
for q in ("", "false", "TRUE"):
    rc, o = scenario(JS, queue=q)
    check(rc == 0 and o.get("code_paths") == "true", f"C3 CI_MERGE_QUEUE={q!r}: code_paths=true")
rc, o = scenario(JS, code=".")
check(rc == 0 and o.get("code_paths") == "true", "C4 the default '.': code_paths=true")
rc, o = scenario(JS, code="")
check(rc == 0 and o.get("code_paths") == "true", "C5 an empty CODE_PATTERN: code_paths=true")
rc, o = scenario(JS, code="(")
check(rc == 0 and o.get("code_paths") == "true", "C6 a CODE_PATTERN grep refuses: code_paths=true")
rc, o = scenario(JS, bad_base=True)
check(rc == 0 and o.get("code_paths") == "true" and o.get("docs_only") == "false", "C7 an unreadable diff: code_paths=true")
for ev in ("push", "merge_group"):
    rc, o = scenario(JS, event=ev)
    check(rc == 0 and o.get("code_paths") == "true" and o.get("integration_paths") == "true",
          f"C8 {ev}: code_paths=true, integration_paths=true")

rc, o = scenario(["docs/plan.md"], full="true")
check(rc == 0 and o.get("docs_only") == "true" and o.get("integration_paths") == "false",
      "F1 queue, ci:full, docs-only: docs_only=true, integration_paths=false")
rc, o = scenario(["pkg/a.go"], full="true")
check(rc == 0 and o.get("docs_only") == "false" and o.get("lint_gates") == "false" and o.get("integration_paths") == "true"
      and o.get("code_paths") == "true", "F2 queue, ci:full, pkg Go file: lint_gates=false, integration_paths=true")
rc, o = scenario(["cmd/a.go"], full="true")
check(rc == 0 and o.get("integration_paths") == "false", "F2 queue, ci:full, a file outside INTEGRATION_PATTERN: integration_paths=false")
rc, o = scenario(["docs/plan.md"], full="true", queue="")
check(rc == 0 and o.get("docs_only") == "false" and o.get("lint_gates") == "true" and o.get("code_paths") == "true",
      "F3 no queue, ci:full, docs-only: every scope off (v1.41)")
rc, o = scenario(["docs/plan.md"], queue="")
check(rc == 0 and o.get("docs_only") == "true", "F4 no queue, no label, docs-only: docs_only=true (v1.24)")

GATE = step_script(gate, "Fail closed on any non-success")


def run_gate(results, event, **kw):
    s = re.sub(r"\$\{\{ needs\.([\w-]+)\.result \}\}", lambda m: results.get(m.group(1), "success"), GATE)
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "FULL_TIER": "false", "NIGHTLY": "false",
           "DRAFT": "false", "SCHEDULE": "false", "SCHEDULE_GUARD": "run", "PROOF": "", "DOCS_ONLY": "false",
           "LINT_GATES_SEL": "true", "INTEGRATION_SEL": "true", "CODE_SEL": "true",
           "PULL": "true" if event == "pull_request" else "false",
           "DIFF_EVENT": "true" if event in ("pull_request", "merge_group") else "false",
           "QUEUE": "true" if event == "merge_group" else "false", "MQ_SKIP": "", "MQ_PROOF": ""}
    env.update(kw)
    r = subprocess.run(["bash", "-e", "-c", s], env=env, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


base = {"soak": "skipped", "integration": "skipped"}
rc, log = run_gate(dict(base, image="skipped", **{"template-harness": "skipped"}), "pull_request", CODE_SEL="false")
check(rc == 0 and "SKIP image (no changed file matches CODE_PATTERN" in log, "G1 PR, CODE_SEL false: skipped code jobs pass")
rc, log = run_gate(dict(base, image="skipped", lint="skipped"), "pull_request", CODE_SEL="false")
check(rc != 0 and "FAIL lint (skipped)" in log, "G2 PR, CODE_SEL false: a skipped pr job fails")
rc, log = run_gate(dict(base, row="skipped", image="skipped"), "merge_group", FULL_TIER="true", CODE_SEL="false")
check(rc != 0 and "FAIL image (skipped)" in log, "G3 merge_group: CODE_SEL proves nothing")
rc, log = run_gate(dict(base, image="skipped", **{"template-harness": "skipped", "lint-gates": "skipped"}), "pull_request",
                   FULL_TIER="true", DOCS_ONLY="true", LINT_GATES_SEL="false", INTEGRATION_SEL="false")
check(rc == 0 and "SKIP integration (no changed file matches INTEGRATION_PATTERN" in log,
      "G4 ci:full PR under the queue, docs-only: a skipped Integration passes")

print(f"ci-v184-tests: {len(FAILS)} failure(s)")
sys.exit(1 if FAILS else 0)
