"""ci.yml v1.78 (DS-11247): the template-harness job.

The Tenant Agent's order (2026-12-03 04:47Z): the template's harness scripts
(testdata/*-tests.py) run through the repository's Go wrappers in a hosted
ubuntu-latest job with python3, and an env flag (CI_REQUIRE_PYTHON3=1) turns
the wrappers' python3-missing skip into a failure. No python3 goes into the
toolchain image. The step's script is read out of ci.yml and run with bash -e
(as Actions runs it) against a stub `go`:

  H0  the job's shape: hosted on github.com, needs preflight only, runs where
      the image job runs, the flag set, the masks first, Go from go.mod
      through a pinned setup-go, no toolchain image, a read-only token; in CI Gate's needs
      with a `code` check line; TEMPLATE_HARNESS_TEST in the workflow env.
  H1  TEMPLATE_HARNESS_TEST empty: red, and the ::error names it.
  H2  TEMPLATE_HARNESS_TEST none: green, and go is never run.
  H3  no python3 on the runner: red, and go is never run.
  H4  the wrappers pass: green; go saw -count=1 -v, the arguments with
      their quoting, and CI_REQUIRE_PYTHON3=1.
  H5  a wrapper still skips for want of python3: red.
  H6  the -run pattern matches no test: red.
  H7  go test fails: red.
  H8  go test prints no top-level PASS line: red.

Run: python3 -I software/templates/github-actions/testdata/template-harness-tests.py [ci.yml]
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
YML = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(HERE), "ci.yml")
FAILS = []
STEP = "- name: Template harness (python3 required)"


def check(cond, msg):
    print(("ok   " if cond else "FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


def job_text(text):
    i = text.find("\n  template-harness:\n")
    if i < 0:
        sys.exit("FAIL: no template-harness job in " + YML)
    m = re.compile(r"\n  [a-z][\w-]*:\n").search(text, i + 1)
    return text[i:m.start() if m else len(text)]


def script(job):
    i = job.find(STEP)
    if i < 0:
        sys.exit("FAIL: no '" + STEP + "' step")
    j = job.find("        run: |\n", i)
    if j < 0:
        sys.exit("FAIL: the step has no run block")
    out = []
    for line in job[j + len("        run: |\n"):].splitlines():
        if line.strip() and not line.startswith(" " * 10):
            break
        out.append(line[10:])
    return "\n".join(out) + "\n"


# v1.90.0: the exact text before a light job's hosted runner.
LIGHT = ("github.server_url == 'https://github.com' && vars.CI_RUNNER_POOL == 'balanced' && "
         "(github.event_name == 'merge_group' || github.event_name == 'push' && github.ref == 'refs/heads/main' || "
         "github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository) && "
         "contains(fromJSON('[\"light\",\"bigdisk\",\"bigdisk-docker\"]'), vars.CI_LIGHT_RUNNER) && "
         "fromJSON(format('[\"self-hosted\",\"linux\",\"x64\",\"{0}\",\"pr-tier\"]', vars.CI_LIGHT_RUNNER)) || ")


def shape(text, job):
    # v1.90.0: a light job's self-hosted
    # unit comes first, under balanced with CI_LIGHT_RUNNER set; else hosted.
    check("runs-on: ${{ " + LIGHT + "github.server_url == 'https://github.com' && 'ubuntu-latest' || 'batch' }}" in job,
          "H0 the job runs on a hosted ubuntu-latest runner on github.com unless balanced and CI_LIGHT_RUNNER name a light unit")
    check("needs: [preflight]\n" in job, "H0 the job needs preflight only")
    # v1.80: a merge_group run also skips it when a green pull_request run of
    # the same tree proved it (the merge queue proof).
    # v1.84.0: and not on a pull request under the queue whose diff misses CODE_PATTERN.
    check("if: ${{ needs.preflight.outputs.verdict == 'run' && needs.preflight.outputs.docs_only != 'true'"
          " && needs.preflight.outputs.code_paths != 'false'"
          " && !contains(needs.preflight.outputs.mq_skip, ',template-harness,') }}" in job,
          "H0 the job runs where the image job runs (verdict run, not docs-only, code_paths not false, not proven by the merge queue)")
    check(re.search(r"\n    env:\n      CI_REQUIRE_PYTHON3: '1'\n", job) is not None,
          "H0 CI_REQUIRE_PYTHON3=1 is set for the whole job")
    check(re.search(r"actions/setup-go@[0-9a-f]{40} # v[\d.]+\n\s+with:\n\s+go-version-file: go.mod\n", job) is not None,
          "H0 Go comes from go.mod through a pinned setup-go")
    check("persist-credentials: false" in job, "H0 the checkout keeps no credentials")
    m, g = job.find("run: scripts/ci-mask-lan.sh"), job.find("actions/setup-go@")
    check(0 <= m < g and job.find("- name: Mask the forge credentials") < m,
          "H0 the credentials and the LAN addresses are masked before Go is set up")
    check("in-toolchain-image.sh" not in job and "TOOLCHAIN_IMAGE" not in job,
          "H0 the job does not run in the toolchain image")
    check(re.search(r"\n    permissions:\n      contents: read\n    [a-z]", job) is not None,
          "H0 the job token is read-only")
    check("timeout-minutes:" in job, "H0 the job carries timeout-minutes")
    gate = text[text.find("\n  ci-gate:\n"):]
    needs = re.search(r"needs: \[([^\]]*)\]", gate)
    check(needs is not None and "template-harness" in [s.strip() for s in needs[1].split(",")],
          "H0 template-harness is in CI Gate's needs")
    check(re.search(r'check template-harness +"\$\{\{ needs\.template-harness\.result \}\}" code\b', gate) is not None,
          "H0 CI Gate checks template-harness as code")
    env = text[text.find("\nenv:\n"):text.find("\njobs:\n")]
    # LOCAL (go-quicraft): the template's default is empty; this repository
    # sets its wrappers' package and -run pattern (CUSTOMIZE).
    check("\n  TEMPLATE_HARNESS_TEST: \"./test/buildgates -run 'TemplateScripts|RunnerLabels|RunnerSelect|RowJob'\"" in env,
          "H0 TEMPLATE_HARNESS_TEST is a workflow env value, set to go-quicraft's wrappers")


GO_STUB = """#!/bin/bash
printf '%s\\n' "$@" > "$STUB_DIR/args"
printf '%s\\n' "${CI_REQUIRE_PYTHON3-unset}" > "$STUB_DIR/flag"
cat "$STUB_DIR/out"
exit "$(cat "$STUB_DIR/rc")"
"""

PASS_OUT = """=== RUN   TestRunnerTemplateScripts
=== RUN   TestRunnerTemplateScripts/testdata/hold-tests.py
--- PASS: TestRunnerTemplateScripts (1.20s)
    --- PASS: TestRunnerTemplateScripts/testdata/hold-tests.py (1.20s)
=== RUN   TestRunnerLabelsStepRejects
--- PASS: TestRunnerLabelsStepRejects (0.40s)
PASS
ok  	example.com/m/test/buildgates	1.700s
"""

SKIP_OUT = """=== RUN   TestRunnerTemplateScripts
    runner_labels_test.go:106: python3 not found; the template test scripts need it
--- SKIP: TestRunnerTemplateScripts (0.00s)
=== RUN   TestRunnerLabelsStepRejects
--- PASS: TestRunnerLabelsStepRejects (0.40s)
PASS
ok  	example.com/m/test/buildgates	0.500s
"""

NONE_OUT = """testing: warning: no tests to run
PASS
ok  	example.com/m/test/buildgates	0.010s [no tests to run]
"""

FAIL_OUT = """=== RUN   TestRunnerLabelsStepRejects
    runner_labels_test.go:44: testdata/runner-labels-tests.py: err exit status 1, want exit 0 and ALL PASS
--- FAIL: TestRunnerLabelsStepRejects (0.40s)
FAIL
FAIL	example.com/m/test/buildgates	0.500s
"""

NOPASS_OUT = """ok  	example.com/m/test/buildgates	(cached)
"""


def run(body, arg, out="", rc=0, python=True):
    with tempfile.TemporaryDirectory() as d:
        stub = os.path.join(d, "stub")
        binp = os.path.join(d, "bin")
        os.mkdir(stub)
        os.mkdir(binp)
        for tool in ("grep", "tee", "cat"):
            os.symlink(shutil.which(tool), os.path.join(binp, tool))
        if python:
            os.symlink(shutil.which("python3"), os.path.join(binp, "python3"))
        with open(os.path.join(binp, "go"), "w") as f:
            f.write(GO_STUB.replace("#!/bin/bash", "#!" + shutil.which("bash")))
        os.chmod(os.path.join(binp, "go"), 0o755)
        with open(os.path.join(stub, "out"), "w") as f:
            f.write(out)
        with open(os.path.join(stub, "rc"), "w") as f:
            f.write(str(rc))
        env = {"PATH": binp, "STUB_DIR": stub, "RUNNER_TEMP": d,
               "TEMPLATE_HARNESS_TEST": arg, "CI_REQUIRE_PYTHON3": "1"}
        p = subprocess.run([shutil.which("bash"), "-e", "-c", body], env=env,
                           capture_output=True, text=True, timeout=60)
        args = flag = None
        if os.path.exists(os.path.join(stub, "args")):
            args = open(os.path.join(stub, "args")).read().splitlines()
            flag = open(os.path.join(stub, "flag")).read().strip()
        return p.returncode, p.stdout + p.stderr, args, flag


def cases(body):
    arg = "./test/buildgates -run 'TemplateScripts|RunnerLabels'"
    rc, out, args, _ = run(body, "", PASS_OUT)
    check(rc != 0 and "::error::TEMPLATE_HARNESS_TEST is empty" in out and args is None,
          "H1 an empty TEMPLATE_HARNESS_TEST is red and runs no go")
    rc, out, args, _ = run(body, "none", PASS_OUT)
    check(rc == 0 and args is None, "H2 TEMPLATE_HARNESS_TEST=none is green and runs no go")
    rc, out, args, _ = run(body, arg, PASS_OUT, python=False)
    check(rc != 0 and "::error::python3 is not on this runner" in out and args is None,
          "H3 no python3 on the runner is red and runs no go")
    rc, out, args, flag = run(body, arg, PASS_OUT)
    check(rc == 0 and "2 wrapper test(s) passed" in out, "H4 passing wrappers are green")
    check(args == ["test", "-count=1", "-v", "./test/buildgates", "-run", "TemplateScripts|RunnerLabels"],
          "H4 go test gets -count=1 -v and the arguments with their quoting (got %r)" % (args,))
    check(flag == "1", "H4 go test sees CI_REQUIRE_PYTHON3=1")
    rc, out, _, _ = run(body, arg, SKIP_OUT)
    check(rc != 0 and "skipped for want of python3" in out, "H5 a wrapper's python3 skip is red")
    rc, out, _, _ = run(body, arg, NONE_OUT)
    check(rc != 0 and "ran no test" in out, "H6 a pattern that matches no test is red")
    rc, out, _, _ = run(body, arg, FAIL_OUT, rc=1)
    check(rc != 0 and "the template harness failed (go test exit 1)" in out, "H7 a failing wrapper is red")
    rc, out, _, _ = run(body, arg, NOPASS_OUT)
    check(rc != 0 and "ran no test" in out, "H8 no top-level PASS line is red")


def main():
    text = open(YML).read()
    job = job_text(text)
    shape(text, job)
    cases(script(job))
    if FAILS:
        print("%d FAILED" % len(FAILS))
        return 1
    print("ALL PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
