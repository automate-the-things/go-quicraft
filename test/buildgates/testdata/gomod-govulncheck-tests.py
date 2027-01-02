"""ci.yml v1.74, v1.80: the preflight output `gomod`; no scan on the PR.

Owner decision ruling 1744, Tenant Agent order 17:34Z item 409. The
preflight step `Is every changed file docs or markdown?` sets the output
`gomod`; the lint job's step `govulncheck (go.mod or go.sum changed, v1.74)`
runs only when it is true on a pull_request run. The step's script is read
out of ci.yml and run under bash against a temporary git repository.
v1.80 (Tenant Agent order 2026-12-03 15:33Z): the govulncheck step and
`make gosec` left the pull request pipeline for the nightly scans.yml;
preflight still exports `gomod`.

  G0  the shape: preflight exports `gomod`; no job of ci.yml runs
      govulncheck, gosec, `make security` or a trivy scan (v1.80), and
      scans.yml runs `make security` and trivy image.
  G1  a PR that changes go.mod: gomod=true.
  G2  a PR that changes go.sum only: gomod=true.
  G3  a PR that changes a nested module's go.mod (sdk/go/go.mod): gomod=true.
  G4  a PR that changes only Go code: gomod=false.
  G5  a file named go.mod.bak or notgo.mod: gomod=false.
  G6  a ci:full PR that changes go.mod: gomod=true (the label does not skip it).
  G7  a push event: gomod=false (the nightly scans cover main).
  G8  a base commit the diff cannot read: gomod=true (doubt runs the check).
  G9  docs_only and lint_gates are unchanged by v1.74 (docs-only PR).

Run: python3 -I software/templates/github-actions/testdata/gomod-govulncheck-tests.py [ci.yml]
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


def step_block(name):
    i = TEXT.find("- name: " + name + "\n")
    if i < 0:
        sys.exit("FAIL: no step named " + name)
    m = re.compile(r"\n      - (name|uses): ").search(TEXT, i + 1)
    n = re.compile(r"\n  [a-z][\w-]*:\n").search(TEXT, i + 1)
    ends = [x.start() for x in (m, n) if x]
    return TEXT[i:min(ends) if ends else len(TEXT)]


def run_script(block):
    lines = block.split("\n")
    k = next(i for i, l in enumerate(lines) if l.strip() == "run: |")
    body = []
    for l in lines[k + 1:]:
        if l.strip() and not l.startswith(" " * 10):
            break
        body.append(l[10:])
    return "\n".join(body) + "\n"


DIFF = step_block("Is every changed file docs or markdown?")
SCRIPT = run_script(DIFF)

# G0: shape.
check("gomod: ${{ steps.diff.outputs.gomod }}" in TEXT, "G0 preflight exports gomod")
# Executable text only: comments may still name the scans. publish-images
# (a push to main off github.com, outside CI Gate) keeps the image publish's
# trivy gate, so its block is left out; so does publish-integration-image
# (v1.85.0: a push or dispatch on main only, outside CI Gate).
body = TEXT
for name in ("publish-images", "publish-integration-image"):
    pub = body.find(f"\n  {name}:\n")
    if pub >= 0:
        end = re.compile(r"\n  [a-z][\w-]*:\n").search(body, pub + 1)
        body = body[:pub] + (body[end.start():] if end else "")
# v1.81 (Tenant Agent order 2026-12-04 12:40Z): the v1.74 govulncheck step
# is back in the lint job; ci-v181-tests.py part V checks it. It is left out
# here, so G0 still finds no other govulncheck run.
V181 = "      - name: govulncheck (go.mod or go.sum changed, v1.81)\n"
v = body.find(V181)
if v >= 0:
    end = re.compile(r"\n\n|\n      - (name|uses): ").search(body, v + 1)
    body = body[:v] + (body[end.start():] if end else "")
CODE = "\n".join(re.sub(r"\s#\s.*$", "", l) for l in body.splitlines() if not l.lstrip().startswith("#"))
check("govulncheck" not in CODE, "G0 v1.81: no ci.yml step but the lint job's v1.81 step runs govulncheck")
check("gosec" not in CODE, "G0 v1.80: no ci.yml step runs gosec")
check("make security" not in CODE and "trivy" not in CODE, "G0 v1.80: no ci.yml step runs make security or trivy")
SCANS = os.path.join(os.path.dirname(os.path.abspath(YML)), "scans.yml")
if os.path.exists(SCANS):
    s = open(SCANS).read()
    check("make security" in s and "trivy image" in s, "G0 scans.yml runs make security and trivy image")
else:
    check(False, "G0 scans.yml is beside ci.yml")


def git(d, *a):
    subprocess.run(["git", "-C", d, *a], check=True, capture_output=True)


def scenario(files, event="pull_request", full="false", bad_base=False):
    with tempfile.TemporaryDirectory() as d:
        git(d, "init", "-q", "-b", "main")
        git(d, "config", "user.email", "t@example.invalid")
        git(d, "config", "user.name", "t")
        os.makedirs(os.path.join(d, "sdk/go"), exist_ok=True)
        for f in ("go.mod", "go.sum", "main.go", "README.md", "sdk/go/go.mod"):
            open(os.path.join(d, f), "w").write("base\n")
        git(d, "add", "-A")
        git(d, "commit", "-qm", "base")
        base = subprocess.run(["git", "-C", d, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        for f in files:
            p = os.path.join(d, f)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            open(p, "a").write("change\n")
        git(d, "add", "-A")
        git(d, "commit", "-qm", "head")
        head = subprocess.run(["git", "-C", d, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        out = os.path.join(d, "out")
        env = dict(os.environ, BASE=("0" * 40 if bad_base else base), HEAD=head, EVENT=event,
                   CI_FULL_LABEL=full, GITHUB_OUTPUT=out,
                   DOCS_ONLY_PATTERN=r"\.(md|txt|png|jpe?g|gif|webp|avif|bmp|ico|tiff?)$",
                   DOCS_ONLY_EXCLUDE=r"^\.github/|(^|/)\.claude/|(^|/)testdata/|(^|/)(CLAUDE|CLAUDE\.local|AGENTS|SKILL)\.md$|(^|/)(CMakeLists|requirements)\.txt$",
                   LINT_GATES_PATTERN=r"^scripts/",
                   # LOCAL (#1250): the diff step also reads DOCS_TESTED_PATTERN; unset, it matches every file.
                   DOCS_TESTED_PATTERN=r"^docs/observability/")
        r = subprocess.run(["bash", "-c", SCRIPT], cwd=d, env=env, capture_output=True, text=True)
        o = dict(l.split("=", 1) for l in open(out).read().split()) if os.path.exists(out) else {}
        return r.returncode, o


rc, o = scenario(["go.mod"])
check(rc == 0 and o.get("gomod") == "true", "G1 go.mod changed: gomod=true")
rc, o = scenario(["go.sum"])
check(rc == 0 and o.get("gomod") == "true", "G2 go.sum only: gomod=true")
rc, o = scenario(["sdk/go/go.mod"])
check(rc == 0 and o.get("gomod") == "true", "G3 nested go.mod: gomod=true")
rc, o = scenario(["main.go"])
check(rc == 0 and o.get("gomod") == "false", "G4 Go code only: gomod=false")
rc, o = scenario(["go.mod.bak", "notgo.mod"])
check(rc == 0 and o.get("gomod") == "false", "G5 go.mod.bak and notgo.mod: gomod=false")
rc, o = scenario(["go.mod"], full="true")
check(rc == 0 and o.get("gomod") == "true", "G6 ci:full PR with go.mod: gomod=true")
rc, o = scenario(["go.mod"], event="push")
check(rc == 0 and o.get("gomod") == "false", "G7 push: gomod=false")
rc, o = scenario(["main.go"], bad_base=True)
check(rc == 0 and o.get("gomod") == "true", "G8 unreadable diff: gomod=true")
rc, o = scenario(["README.md"])
check(rc == 0 and o.get("docs_only") == "true" and o.get("lint_gates") == "false" and o.get("gomod") == "false",
      "G9 docs-only PR: docs_only=true, lint_gates=false, gomod=false")

print(f"gomod-govulncheck-tests: {len(FAILS)} failure(s)")
sys.exit(1 if FAILS else 0)
