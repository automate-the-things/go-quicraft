"""ci.yml v1.74 `gomod` output; v1.80 govulncheck placement (nightly scans).

Owner decision ruling 1744, Tenant Agent order 17:34Z item 409. The
preflight step `Is every changed file docs or markdown?` sets the output
`gomod`. v1.74 ran govulncheck in the lint job when it was true on a
pull_request run; v1.80 (Tenant Agent order 2026-12-03 15:33Z) moved
govulncheck, with gosec, out of the pull request pipeline to scans.yml,
which nightly.yml calls on main, and which runs `make security` (gosec,
govulncheck, go mod verify, trivy fs). preflight still exports `gomod`.
The diff step's script is read out of ci.yml and run under bash against a
temporary git repository:

  G0  the shape: preflight exports `gomod`; no ci.yml step runs govulncheck
      or `make gosec` (v1.80); scans.yml runs `make security`, the Makefile's
      security target runs govulncheck and gosec, and nightly.yml calls
      scans.yml.
  G1  a PR that changes go.mod: gomod=true.
  G2  a PR that changes go.sum only: gomod=true.
  G3  a PR that changes a nested module's go.mod (sdk/go/go.mod): gomod=true.
  G4  a PR that changes only Go code: gomod=false.
  G5  a file named go.mod.bak or notgo.mod: gomod=false.
  G6  a ci:full PR that changes go.mod: gomod=true (the label does not skip it).
  G7  a push event: gomod=false (the nightly scans cover main).
  G8  a base commit the diff cannot read: gomod=true (doubt runs the check).
  G9  docs_only and lint_gates are unchanged by v1.74 (docs-only PR).

Run: python3 -I test/buildgates/testdata/gomod-govulncheck-tests.py [ci.yml]
"""
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL (go-quicraft): this repository keeps the script under
# test/buildgates/testdata, three levels below .github/workflows/ci.yml.
YML = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "..", "..", ".github", "workflows", "ci.yml")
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
WF = os.path.dirname(os.path.abspath(YML))


def read(p):
    try:
        return open(p).read()
    except OSError:
        return ""


SCANS = read(os.path.join(WF, "scans.yml"))
NIGHTLY = read(os.path.join(WF, "nightly.yml"))
MAKEFILE = read(os.path.join(WF, "..", "..", "Makefile"))

# G0: shape.
check("gomod: ${{ steps.diff.outputs.gomod }}" in TEXT, "G0 preflight exports gomod")
check(re.search(r"\n\s+- name: govulncheck", TEXT) is None and "govulncheck -tags" not in TEXT,
      "G0 no ci.yml step runs govulncheck (v1.80: nightly scans.yml)")
check(re.search(r"\n\s+- name: make gosec\n", TEXT) is None, "G0 no ci.yml step runs make gosec (v1.80)")
check("\"make security GO_BUILD_TAGS=" in SCANS, "G0 scans.yml runs make security")
_deps = re.search(r"(?m)^security:([^\n#]*)", MAKEFILE)
_vuln = re.search(r"(?m)^vuln:[^\n]*\n((?:\t[^\n]*\n)*)", MAKEFILE)
check(_deps is not None and {"gosec", "vuln"} <= set(_deps.group(1).split())
      and _vuln is not None and "GOVULNCHECK" in _vuln.group(1).upper(),
      "G0 make security runs gosec and vuln, and vuln runs govulncheck")
check(re.search(r"\n\s+uses: \./\.github/workflows/scans\.yml", NIGHTLY) is not None, "G0 nightly.yml calls scans.yml")


# LOCAL (go-quicraft): the diff step also reads DOCS_TESTED_PATTERN (#1250),
# CLUSTERPROOF_PATTERN (#1302) and the v1.76 INTEGRATION_PATTERN from the
# workflow env; the scenarios take this repository's values from ci.yml.
LOCAL_PATTERNS = {}
for _name in ("DOCS_TESTED_PATTERN", "CLUSTERPROOF_PATTERN", "INTEGRATION_PATTERN"):
    _m = re.search(r"\n  " + _name + r": '([^'\n]*)'\n", TEXT)
    check(_m is not None, "G0 ci.yml sets " + _name + " in the workflow env")
    if _m:
        LOCAL_PATTERNS[_name] = _m.group(1)


def git(d, *a):
    subprocess.run(["git", "-C", d, *a], check=True, capture_output=True)


def scenario(files, event="pull_request", full="false", bad_base=False):
    with tempfile.TemporaryDirectory() as d:
        git(d, "init", "-q", "-b", "main")
        git(d, "config", "user.email", "t@example.invalid")
        git(d, "config", "user.name", "t")
        # LOCAL (go-quicraft): a temporary repository's commits are unsigned
        # whatever the caller's git configuration says.
        git(d, "config", "commit.gpgsign", "false")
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
                   DOCS_ONLY_PATTERN=r"(\.md$|^docs/)", LINT_GATES_PATTERN=r"^scripts/",
                   **LOCAL_PATTERNS)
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
