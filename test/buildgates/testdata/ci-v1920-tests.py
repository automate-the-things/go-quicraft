"""ci-template v1.92.0: the docs-only tier, the prune check and the version
bookkeeping. (The Row job's CI-only exemption is in row-job-tests.py C1 to
C7.)

The workflow is read as text from .github/workflows; each step under
test is read out of ci.yml and run under bash, against a fake `git` or in a
fixture repository. Nothing reaches the network.

  V  LOCAL: ci.yml has a v1.92.0 header entry. (This repository has no
     template README, and its Makefile creates and removes the pinned
     per-job builder, so there is no buildx-ci-builder.sh here.)
  E  DOCS_ONLY_PATTERN is .md, .txt and image files; DOCS_ONLY_EXCLUDE keeps
     .github/, .claude/, testdata/ and the instruction and build files.
  D  preflight's `Is every changed file docs or markdown?` step, with a fake
     git diff: docs_only is true only when every file is in the pattern and
     none in the exclude; an empty or unreadable exclude, an empty diff and
     a ci:full label off the merge queue are never docs-only; the component
     scope reads a file as docs on the same rule.
  J  the job and step conditions: lint runs on a docs-only PR, and so do
     its SPEC/ROADMAP check; its toolchain image is
     pulled or built only for RELEASABILITY_TEST; every other Go step of
     lint skips; lint-gates and row skip; gitleaks never does.
  G  CI Gate, run with DOCS_ONLY=true: the code, scoped and pull skips pass
     as `SKIP (docs-only pull request)`; a skipped lint or gitleaks fails.
  P  this repository's own job-path files carry no Docker prune line, and
     the header names the check.
  N  the preflight step `No Docker image cleanup in job paths`, run in fixture repositories: each prune form fails with
     file:line; removal by name, other prunes, Go files, *.md, comment lines
     and `# prune-ok: <reason>` pass.

Run: python3 -I test/buildgates/testdata/ci-v1920-tests.py [ci.yml]
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
# LOCAL: the workflows live under .github/workflows/, the scripts under scripts/.
TOP = HERE.parents[2]
CI = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else TOP / ".github" / "workflows" / "ci.yml").read_text()
FAILS = []
PATH = os.environ.get("PATH", "/usr/bin:/bin")


def check(ok, label, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}: {label}")
    if not ok:
        FAILS.append(label)
        if detail:
            print("  " + str(detail).replace("\n", "\n  "))


def job_block(name):
    m = re.search(rf"\n  {re.escape(name)}:\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)", CI, re.S)
    return m.group(1) if m else ""


def job_if(name):
    m = re.search(r"^    if: \$\{\{ (.*) \}\}", job_block(name), re.M)
    return m.group(1) if m else ""


def step_block(job, name):
    blk = job_block(job)
    i = blk.find(f"      - name: {name}\n")
    if i < 0:
        return ""
    rest = blk[i:].split("\n")
    out = [rest[0]]
    for line in rest[1:]:
        if line.startswith("      - ") or (line.strip() and not line.startswith("        ") and not line.startswith("      #")):
            break
        out.append(line)
    return "\n".join(out)


def step_if(job, name):
    m = re.search(r"^        if: \$\{\{ (.*) \}\}", step_block(job, name), re.M)
    return m.group(1) if m else ""


def step_script(job, name):
    blk = step_block(job, name)
    m = re.search(r"\n        run: \|\n((?:          .*\n|\s*\n)+)", blk + "\n")
    return "\n".join(line[10:] for line in m.group(1).splitlines()) + "\n" if m else "exit 9\n"


def env_value(key):
    m = re.search(rf"^  {key}: '(.*)'$", CI, re.M)
    return m.group(1) if m else None


# V. the version
i2 = CI.find("\n# v1.92.0 (")
i1 = CI.find("\n# v", i2 + 1)
check(0 < i2 < i1, "V2 ci.yml has a v1.92.0 header entry")

# E. the env patterns
PAT = env_value("DOCS_ONLY_PATTERN")
EXC = env_value("DOCS_ONLY_EXCLUDE")
# LOCAL: the Go tests read files under scripts/ and test/, so both are code.
LOCAL_EXC = r"|^scripts/|^test/"
TESTED = env_value("DOCS_TESTED_PATTERN")
check(PAT == r"\.(md|txt|png|jpe?g|gif|webp|avif|bmp|ico|tiff?)$", "E1 DOCS_ONLY_PATTERN is .md, .txt and images", PAT)
check(EXC == r"^\.github/|(^|/)\.claude/|(^|/)testdata/|(^|/)(CLAUDE|CLAUDE\.local|AGENTS|SKILL)\.md$|(^|/)(CMakeLists|requirements)\.txt$" + LOCAL_EXC,
      "E2 DOCS_ONLY_EXCLUDE names .github/, .claude/, testdata/ and the instruction and build files", EXC)

# D. the diff step under a fake git
DSTEP = "Is every changed file docs or markdown?"
DSCRIPT = step_script("preflight", DSTEP)
check(DSCRIPT != "exit 9\n", "D0 preflight has the diff step")


def diff_run(files, pattern=PAT, exclude=EXC, full="false", queue="false", comps="", fail=False):
    d = tempfile.mkdtemp(prefix="v1862d")
    try:
        with open(os.path.join(d, "files"), "w") as f:
            f.write("".join(x + "\n" for x in files))
        g = os.path.join(d, "git")
        with open(g, "w") as f:
            f.write(f"#!/bin/bash\n{'exit 128' if fail else 'cat ' + d + '/files'}\n")
        os.chmod(g, 0o755)
        with open(os.path.join(d, "go.mod"), "w") as f:
            f.write("module m\n")
        out = os.path.join(d, "out")
        env = {"PATH": d + ":" + PATH, "BASE": "b", "HEAD": "h", "EVENT": "pull_request", "MERGE_QUEUE": queue,
               "CI_FULL_LABEL": full, "INTEGRATION_PATTERN": ".", "DOCS_ONLY_PATTERN": pattern, "DOCS_TESTED_PATTERN": TESTED,
               "CODE_PATTERN": ".", "LINT_GATES_PATTERN": ".", "CI_COMPONENTS": comps,
               "CI_AFFECTED_ALL_PATTERN": "", "GITHUB_OUTPUT": out}
        if exclude is not None:
            env["DOCS_ONLY_EXCLUDE"] = exclude
        r = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", DSCRIPT], env=env, cwd=d,
                           capture_output=True, text=True, timeout=60)
        o = {}
        if os.path.exists(out):
            o = dict(l.split("=", 1) for l in open(out).read().split("\n") if "=" in l)
        return r.returncode, o, r.stdout + r.stderr
    finally:
        shutil.rmtree(d, True)


def dcase(label, files, want, **kw):
    rc, o, out = diff_run(files, **kw)
    check(rc == 0 and o.get("docs_only") == want, label, f"exit {rc} docs_only={o.get('docs_only')}\n{out[-1500:]}")


dcase("D1 markdown, text and images anywhere are docs-only",
      ["README.md", "docs/guide.md", "docs/img/a.png", "notes.txt", "site/b.jpeg", "c.tiff", "d.webp"], "true")
dcase("D2 docs/x.go is code", ["docs/guide.md", "docs/x.go"], "false")
dcase("D3 a non-docs file under docs/ is code", ["docs/api.yaml"], "false")
for f in ("CLAUDE.md", "CLAUDE.local.md", "sub/AGENTS.md", "skills/x/SKILL.md", ".claude/agents/a.md",
          "pkg/testdata/golden.txt", "testdata/x.md", "requirements.txt", "native/CMakeLists.txt", ".github/README.md",
          "scripts/api-approved.txt", "test/notes.md", "docs/threat-model.md"):
    dcase(f"D4 {f} is code (DOCS_ONLY_EXCLUDE, or a document a test reads)", ["README.md", f], "false")
dcase("D5 README.md and a CLAUDE.md lookalike (MYCLAUDE.md) are docs-only", ["README.md", "x/MYCLAUDE.md"], "true")
dcase("D6 an empty DOCS_ONLY_EXCLUDE makes nothing docs-only", ["README.md"], "false", exclude="")
dcase("D7 an unset DOCS_ONLY_EXCLUDE makes nothing docs-only", ["README.md"], "false", exclude=None)
dcase("D8 an exclude grep refuses makes nothing docs-only", ["README.md"], "false", exclude="(")
dcase("D9 an unreadable diff is not docs-only", ["README.md"], "false", fail=True)
dcase("D10 an empty diff is not docs-only", [], "false")
dcase("D11 ci:full off the merge queue is not docs-only", ["README.md"], "false", full="true")
dcase("D12 under the merge queue a docs-only diff is docs-only", ["README.md"], "true", queue="true")
rc, o, out = diff_run(["README.md"])
check(o.get("integration_paths") == "false", "D13 a docs-only PR has integration_paths false", o)

C = "web=^web/"
for files, want, label in (
        (["web/a.ts", "docs/x.md"], "false", "C1 a web change plus markdown names no `go`"),
        (["web/a.ts", "notes.txt", "img/a.png"], "false", "C2 a web change plus text and images names no `go`"),
        (["web/a.ts", "CLAUDE.md"], "true", "C3 CLAUDE.md beside a component file is Go scope (exclude)"),
        (["web/a.ts", "pkg/testdata/x.txt"], "true", "C4 a testdata .txt is Go scope (exclude)"),
        (["web/a.ts", "docs/x.go"], "true", "C5 docs/x.go is Go scope")):
    rc, o, out = diff_run(files, queue="true", comps=C)
    check(rc == 0 and o.get("go_paths") == want, label, f"exit {rc} {o}\n{out[-800:]}")
rc, o, out = diff_run(["web/a.ts", "docs/x.md"], queue="true", comps=C, exclude=None)
check(o.get("go_paths") == "true", "C6 with no DOCS_ONLY_EXCLUDE no file counts as docs in the component scope", o)

# J. the job and step conditions
DO = "needs.preflight.outputs.docs_only != 'true'"
RT = "(needs.preflight.outputs.docs_only != 'true' || env.RELEASABILITY_TEST != '')"
check("docs_only" not in job_if("lint"), "J1 the lint job runs on a docs-only PR")
for s in ("SPEC and ROADMAP agree (roadmap.md §2a)",):  # LOCAL: no private-pattern step here
    blk = step_block("lint", s)
    check(blk != "" and "docs_only" not in step_if("lint", s), f"J2 lint's `{s}` runs on a docs-only PR")
check(step_if("lint", "Releasability test (docs-only PR)").find("docs_only == 'true'") > 0,
      "J3 the releasability test runs on a docs-only PR")
for s in ("Download the run's toolchain image (v1.85.0)", "Build the toolchain image"):
    check(RT in step_if("lint", s), f"J4 lint's `{s}` runs on a docs-only PR only for RELEASABILITY_TEST", step_if("lint", s))
check(step_if("lint", "Pull the toolchain image from the registry cache")
      == "needs.preflight.outputs.docs_push != 'true' && " + RT,
      "J4 lint's registry pull runs on a docs-only PR only for RELEASABILITY_TEST, and never on a docs-only push")
for s in ("Affected packages (v1.86.0)", "make lint", "make lint (affected packages, v1.86.0)",
          "Component contract (v1.86.0)", "Assert every build tag selects code",
          "govulncheck (go.mod or go.sum changed, v1.81)"):
    check(DO in step_if("lint", s), f"J5 lint's `{s}` skips on a docs-only PR", step_if("lint", s))
for j in ("lint-gates", "row", "image", "integration-image", "integration", "template-harness"):
    check(DO in job_if(j), f"J6 the {j} job skips on a docs-only PR")
check(job_if("gitleaks") != "" and "docs_only" not in job_if("gitleaks"), "J7 gitleaks never skips on a docs-only PR")

# G. CI Gate under DOCS_ONLY=true
gm = re.search(r"\n  ci-gate:\n(.*?)\n  [a-z][a-z0-9-]*:\n", CI + "\n  end:\n", re.S)
gs = re.search(r"- name: Fail closed on any non-success\n.*?\n        run: \|\n((?:          .*\n|\s*\n)+)",
               (gm.group(1) + "\n") if gm else "", re.S)
GATE = "\n".join(l[10:] for l in gs.group(1).splitlines()) if gs else "exit 9"
check(gs is not None, "G0 CI Gate has its `Fail closed on any non-success` step")


def gate(results):
    body = re.sub(r"\$\{\{ needs\.([a-z-]+)\.result \}\}", lambda m: results.get(m.group(1), "success"), GATE)
    env = {"PATH": PATH, "DRAFT": "false", "FULL_TIER": "true", "NIGHTLY": "false", "SCHEDULE": "false",
           "SCHEDULE_GUARD": "run", "PROOF": "", "DOCS_ONLY": "true", "LINT_GATES_SEL": "true",
           "INTEGRATION_SEL": "false", "CODE_SEL": "true", "GO_SEL": "true", "IT_NONE": "false", "PULL": "true",
           "DIFF_EVENT": "true", "QUEUE": "false", "MQ_SKIP": "", "MQ_PROOF": "", "TOOLCHAIN_HIT": "true",
           "RUNNER_DOCKER": '"ubuntu-latest"', "SERVER_URL": "https://github.com", "MERGE_QUEUE": "true"}
    r = subprocess.run(["bash", "-e", "-c", body], env=env, capture_output=True, text=True, timeout=60)
    return r.returncode, r.stdout + r.stderr


SKIPPED = {j: "skipped" for j in ("toolchain", "image", "integration-image", "lint-gates", "integration", "soak",
                                  "template-harness", "row")}
rc, out = gate(SKIPPED)
check(rc == 0 and "SKIP row (docs-only pull request)" in out and "SKIP lint-gates (docs-only pull request)" in out
      and "SKIP image (docs-only pull request)" in out, "G1 a docs-only PR's skips of row, lint-gates and image pass", out)
for j in ("lint", "gitleaks"):
    rc, out = gate(dict(SKIPPED, **{j: "skipped"}))
    check(rc != 0 and f"FAIL {j}" in out, f"G2 a skipped {j} fails CI Gate on a docs-only PR", out)
rc, out = gate(dict(SKIPPED, row="failure"))
check(rc != 0, "G3 a failed row still fails CI Gate", out)

# P. this repository's own files
PRUNE = re.compile(r"\bdocker\s+(?:(?:image|system|builder|buildx|container|volume|network)\s+)?prune\b", re.I)
OK_MARK = re.compile(r"#\s*prune-ok:\s*\S")
own = sorted([*(TOP / ".github" / "workflows").glob("*.yml"), *(TOP / "scripts").glob("*.sh"), TOP / "Makefile"])  # LOCAL
own_hits = [f"{p.name}:{i}" for p in own for i, l in enumerate(p.read_text().splitlines(), 1)
            if not l.lstrip().startswith("#") and not OK_MARK.search(l) and PRUNE.search(l)]
check(len(own) > 10 and not own_hits, "P1 this repository's job-path files carry no docker prune line", own_hits)
hdr = CI[i2:i1] if 0 < i2 < i1 else ""
check("No Docker image cleanup in" in hdr and "prune-ok" in hdr, "P2 the v1.92.0 header names the prune check")

# N. the prune step, run in fixture repositories
PSTEP = "No Docker image cleanup in job paths"
check(CI.count(f"      - name: {PSTEP}\n") == 1, "N0 the step exists exactly once")
check(step_block("preflight", PSTEP) != "", "N0 the step is in the preflight job")
check(step_if("preflight", PSTEP) == "steps.guard.outputs.verdict != 'held'", "N0 the step runs on every run but a held one")
PSCRIPT = step_script("preflight", PSTEP)


def prune_run(files):
    with tempfile.TemporaryDirectory() as d:
        d = pathlib.Path(d)
        for rel, text in files.items():
            (d / rel).parent.mkdir(parents=True, exist_ok=True)
            (d / rel).write_text(text)
        (d / ".step.sh").write_text(PSCRIPT)
        p = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", ".step.sh"], cwd=d,
                           env={"PATH": PATH}, capture_output=True, text=True, timeout=60)
        return p.returncode, p.stdout + p.stderr


def wf(cmd):
    return f"name: x\non: push\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - run: {cmd}\n"


def ncase(label, files, want_rc, want=()):
    rc, out = prune_run(files)
    check(rc == want_rc and all(w in out for w in want), label, f"exit {rc}\n{out}")


WF = ".github/workflows/"
ncase("N1 a workflow with `docker image prune --all --force` fails, file:line",
      {WF + "ci.yml": wf("docker image prune --all --force")}, 1, [WF + "ci.yml:7:"])
ncase("N2 `docker image prune -f` (dangling only) fails",
      {WF + "it.yaml": wf("docker image prune -f")}, 1, [WF + "it.yaml:7:"])
ncase("N3 `docker builder prune -af` fails",
      {"scripts/clean.sh": "#!/bin/sh\nset -e\ndocker builder prune -af\n"}, 1, ["scripts/clean.sh:3:"])
ncase("N4 `docker buildx prune --builder x --force` fails",
      {"ci/b.sh": "docker buildx prune --builder x --force\n"}, 1, ["ci/b.sh:1:"])
ncase("N5 a Makefile `ITEST_PRUNE := docker image prune --force --all` fails",
      {"Makefile": "ITEST_PRUNE := docker image prune --force --all\n\nitest:\n\t$(ITEST_PRUNE)\n"}, 1, ["Makefile:1:"])
ncase("N6 `docker system prune`, any case, in a *.mk fails",
      {"mk/docker.mk": "clean:\n\tDocker System Prune -f\n"}, 1, ["mk/docker.mk:2:"])
ncase("N7 `docker volume prune` in test/*.sh and a bare `docker prune` in GNUmakefile both fail",
      {"test/it.sh": "docker volume prune -f\n", "GNUmakefile": "x:\n\tdocker prune\n"}, 1,
      ["test/it.sh:1:", "GNUmakefile:2:"])
ncase("N8 `docker rmi \"$REF\"` passes: removing a named image is allowed",
      {WF + "ci.yml": wf('docker rmi "$REF"'), "Makefile": "clean:\n\tdocker rmi \"$(IMG)\"\n"}, 0, ["OK:"])
ncase("N9 `git prune` and a Go file mentioning docker prune pass",
      {"scripts/gc.sh": "git prune\ngit remote prune origin\n",
       "main.go": "package main\n\n// x\nvar s = \"docker image prune -f\"\n"}, 0, ["OK:"])
ncase("N10 a comment line and *.md pass",
      {"Makefile": "# never: docker image prune -f\nall:\n\t@true\n",
       "scripts/a.sh": "  # docker system prune -af is banned\n",
       "README.md": "Do not run docker image prune -f.\n"}, 0, ["OK:"])
ncase("N11 a `# prune-ok: local clean target` line passes",
      {"Makefile": "clean:\n\tdocker image prune -f   # prune-ok: local clean target\n"}, 0, ["OK:"])
ncase("N12 an empty `# prune-ok:` reason does not exempt",
      {"Makefile": "clean:\n\tdocker image prune -f   # prune-ok:\n"}, 1, ["Makefile:2:"])
ncase("N13 *.sh outside scripts/, build/, ci/ and test/ is not a job path",
      {"tools/dev.sh": "docker image prune -f\n"}, 0, ["OK:"])
ncase("N14 this repository's ci.yml passes its own check",
      {WF + "ci.yml": CI}, 0, ["OK:"])
ncase("N15 vendor/ and node_modules/ are not scanned",
      {"vendor/x/Makefile": "a:\n\tdocker image prune -f\n", "node_modules/y/scripts/a.sh": "docker system prune\n"},
      0, ["OK:"])

print()
print(f"ci-v1920-tests: {len(FAILS)} failed")
sys.exit(1 if FAILS else 0)
