"""Tests for ci-template v1.86.0: scoped pull-request CI.

Selector (ci-affected.py select, a stub in place of `go list` in the
toolchain image; the stub answers per tag set from a fixture):
  A1  a changed leaf package selects itself and every package that imports
      it, transitively, and nothing else
  A2  a changed go.sum (or go.mod, go.work) selects everything
  A3  a file the graph cannot place (a config file outside any package, a
      non-Go file beside a package, a Go file in no package) selects everything
  A4  a merge_group, push or schedule run never selects: everything runs
  A5  a change to _test.go files only selects that package alone
  A6  testdata, generated Go, cgo (a C file, import "C", a cgo package) and
      the Makefile, Dockerfile, .github and scripts/ select everything
  A7  an embedded file selects the embedding package and its importers
  A8  a package whose external test imports the closure is selected
  A9  build-tag scope: a PR builds with CI_CORE_TAGS plus each tag a
      //go:build line of a selected package names; the tag set reaches a
      fixpoint, and the listing under it adds its edges
  A10 docs are ignored; a declared non-Go component's files leave the Go
      selection, unless the component is a local `replace` target
  A11 CI_AFFECTED_SELECTION=off, a Makefile without the package variable, an
      unreadable diff and a failing go list each run everything
  A12 integration shards: the shards whose regex matches a selected package
  A13 the component contract fails when a package embeds a component file
  A14 the nightly audit: a package that failed in a merge_group run and that
      no PR run of the group selected is a miss; a selected one, or one a
      full PR run covered, is not; failed-package parsing of go test logs
Workflow wiring (ci.yml):
  W1  lint, image and integration-image run the selector on a pull request,
      and only through scripts/ci-affected.py select
  W2  the image job runs `make coverage` with no package list whenever the
      scope is full, and `make test` with GO_TEST_PKGS only when scoped
  W3  the merge queue proof never skips a job whose PR run was scoped
  W4  preflight's components output and the go_paths scope; the always-all
      paths are not narrowable by CI_COMPONENTS
  W5  every job that reads a selection output names its producer in needs
  W6  the selection audit runs on schedule only and never in CI Gate's needs

  python3 -I software/templates/github-actions/testdata/ci-v186-tests.py
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
TOP = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import ci_data  # noqa: E402
_P = ci_data.paths(__file__)
_D = ci_data.load(__file__, {
    # W1: the jobs that run the selector (a repository adds its own).
    "selector_jobs": ["lint", "image", "integration-image"],
    # W4: the jobs that skip when only docs or component files changed.
    "go_scoped_jobs": ["image", "integration-image"],
    # W2: the job that runs make coverage (the template's `image`; a repository
    # with its own coverage job names it) and its job name prefix (the nightly
    # audit and ci-budget read that job's ci-scope).
    "unit_job": "image",
    # W2: false while the repository's unit job reads no selection (its
    # Makefile takes no GO_TEST_PKGS yet): W2 then checks that no job runs
    # a scoped make test, so the PR runs every package (fail-safe).
    "unit_selection": True,
    # W4: the repository reads CI_IT_SHARDS (an integration job); W6: it has
    # a schedule trigger (the nightly selection audit runs only there).
    "it_shards": True,
    "schedule": True,
    # W2: the job that runs the full `make coverage` when it is not the unit
    # job (go-xkms, go-quicbaas: a coverage job beside the job that runs the
    # scoped `make test`); null means the unit job.
    "coverage_job": None,
    # W4: the repository has the template's lint-gates job.
    "lint_gates": True,
    # Q2: jobs of the repository's own that hold actions: write besides the
    # queue sweep (trusted-imx95's cancel-on-red, go-qrdb's dispatch).
    "actions_write_jobs": [],
})
SCRIPT = ci_data.script(__file__, "ci-affected.py")   # data script_paths
CI = _P.ci
MOD = "example.com/m"

failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)
        print("FAIL " + msg)
    else:
        print("ok   " + msg)


def pkg(d, imports=(), testimports=(), xtestimports=(), gofiles=("a.go",),
        testfiles=(), cgo=(), embed=(), testembed=(), ignored=()):
    return {
        "ImportPath": MOD if d == "." else f"{MOD}/{d}",
        "Dir": "/src" if d == "." else f"/src/{d}",
        "Module": {"Path": MOD, "Dir": "/src", "Main": True},
        "GoFiles": list(gofiles), "CgoFiles": list(cgo),
        "TestGoFiles": list(testfiles), "IgnoredGoFiles": list(ignored),
        "Imports": [f"{MOD}/{i}" for i in imports] + ["fmt"],
        "TestImports": [f"{MOD}/{i}" for i in testimports],
        "XTestImports": [f"{MOD}/{i}" for i in xtestimports],
        "EmbedFiles": list(embed), "TestEmbedFiles": list(testembed),
    }


# The module: core <- store <- api <- cmd/server; util is a leaf nobody
# imports; web/ is a component; ui embeds ui/static/index.html; sqlx is
# tag-gated (sql) and imports store; audit's external test imports store.
BASE = [
    pkg("core"),
    pkg("store", imports=["core"]),
    pkg("api", imports=["store"]),
    pkg("cmd/server", imports=["api"]),
    pkg("util"),
    pkg("ui", embed=["static/index.html"]),
    pkg("uiuser", imports=["ui"]),
    pkg("audit", xtestimports=["store"]),
    pkg("cg", cgo=["c.go"]),
]
SQL = BASE + [pkg("sqlx", imports=["store"], gofiles=("sql.go",))]
# Under sql,extra the listing shows one more edge: extra.go in util imports core.
EXTRA = SQL + [pkg("util", imports=["core"], gofiles=("a.go", "extra.go"))]

FILES = {
    "core/a.go": "package core\n",
    "store/a.go": "package store\n",
    "api/a.go": "package api\n",
    "cmd/server/a.go": "package main\n",
    "util/a.go": "package util\n",
    "util/extra.go": "//go:build extra\n\npackage util\n",
    "ui/a.go": "package ui\n",
    "ui/static/index.html": "<html></html>\n",
    "uiuser/a.go": "package uiuser\n",
    "audit/a.go": "package audit\n",
    "cg/a.go": "package cg\n",
    "cg/c.go": "package cg\n\nimport \"C\"\n",
    "sqlx/sql.go": "//go:build sql\n\npackage sqlx\n",
    "store/sqlhook.go": "//go:build sql || extra\n\npackage store\n",
    "gen/z.go": "// Code generated by protoc-gen-go. DO NOT EDIT.\n\npackage gen\n",
    "Makefile": "GO_TEST_PKGS ?= ./...\nGO_LINT_PKGS ?= ./...\n",
    "go.mod": "module example.com/m\n\ngo 1.25\n",
    "web/src/app.ts": "export {}\n",
    "README.md": "# m\n",
}


def make_repo(extra_files=None, gomod=None, makefile=None):
    d = tempfile.mkdtemp(prefix="ci-v186-")
    files = dict(FILES)
    files.update(extra_files or {})
    if gomod is not None:
        files["go.mod"] = gomod
    if makefile is not None:
        files["Makefile"] = makefile
    for p, t in files.items():
        os.makedirs(os.path.join(d, os.path.dirname(p)), exist_ok=True)
        with open(os.path.join(d, p), "w") as fh:
            fh.write(t)
    return d


def stub(d, listings, fail=False):
    """A go list stand-in: prints the listing for its tag argument."""
    fx = os.path.join(d, ".stub.json")
    log = os.path.join(d, ".stub.log")
    with open(fx, "w") as fh:
        json.dump(listings, fh)
    p = os.path.join(d, ".golist-stub")
    with open(p, "w") as fh:
        fh.write(f"#!{sys.executable}\nimport json, sys\n"
                 f"open({log!r}, 'a').write(' '.join(sys.argv[1:]) + '\\n')\n"
                 + ("sys.exit(3)\n" if fail else "")
                 + f"L = json.load(open({fx!r}))\n"
                 "for t in sys.argv[1:]:\n"
                 "    print('@@ci-affected tags=' + t)\n"
                 "    print(''.join(json.dumps(o, indent=1) for o in L.get(t, L['default'])))\n")
    os.chmod(p, 0o755)
    return p, log


def run_select(changed, event="pull_request", env=None, listings=None, fail=False,
               extra_files=None, gomod=None, makefile=None, makefile_var="GO_TEST_PKGS"):
    d = make_repo(extra_files, gomod, makefile)
    try:
        cmd, log = stub(d, listings or {"default": BASE}, fail)
        cf = os.path.join(d, ".changed")
        with open(cf, "w") as fh:
            fh.write("\n".join(changed) + "\n")
        out = os.path.join(d, ".out")
        e = {k: v for k, v in os.environ.items() if not k.startswith(("CI_", "GO_BUILD", "DOCS_"))}
        e.update({"GO_BUILD_TAGS": "", "DOCS_ONLY_PATTERN": r"\.(md|txt|png|jpe?g|gif|webp|avif|bmp|ico|tiff?)$", "CI_MERGE_QUEUE": "true"})
        e.update(env or {})
        r = subprocess.run([sys.executable, "-I", SCRIPT, "select", "--event", event,
                            "--workdir", d, "--golist-cmd", cmd, "--changed-file", cf,
                            "--makefile-var", makefile_var, "--output", out],
                           capture_output=True, text=True, env=e)
        res = {}
        if os.path.exists(out):
            text = open(out).read()
            for m in re.finditer(r"(?s)(\w+)<<CI_AFFECTED_EOF\n(.*?)\nCI_AFFECTED_EOF\n", text):
                res[m.group(1)] = m.group(2)
        res["_rc"] = r.returncode
        res["_stdout"] = r.stdout + r.stderr
        res["_golist"] = open(log).read().split() if os.path.exists(log) else []
        res["_calls"] = len(open(log).read().splitlines()) if os.path.exists(log) else 0
        return res
    finally:
        shutil.rmtree(d)


def pk(res):
    return set(res.get("pkgs", "").split())


# ---------------------------------------------------------------- A1-A14 ----

r = run_select(["store/a.go"])
check(r["scope"] == "scoped" and pk(r) == {"./store", "./api", "./cmd/server", "./audit"},
      f"A1 store's change selects store, its importers api and cmd/server (transitively) and audit's external test: {r.get('pkgs')}")
check("./util" not in pk(r) and "./core" not in pk(r), "A1 a package store imports, and an unrelated leaf, are not selected")
check(r["_calls"] == 1, f"A1 one call into the toolchain image lists every tag set: {r['_calls']}")
check(r["count"] == "4" and r["total"] == "9", f"A1 the counts: {r.get('count')} of {r.get('total')}")
check("::notice title=ci-scope::scoped tests=4/9" in r["_stdout"], "A1 the ci-scope annotation names the selection")
r = run_select(["util/a.go"])
check(pk(r) == {"./util"}, f"A1 a leaf nobody imports selects itself only: {r.get('pkgs')}")

for f in ("go.sum", "go.mod", "sub/go.mod", "go.work"):
    r = run_select(["util/a.go", f])
    check(r["scope"] == "full" and r["pkgs"] == "./...", f"A2 {f} selects everything")
check(r["_golist"] == [], "A2 a module-file change never calls go list")

for f, why in (("config/defaults.yaml", "not Go"), ("store/schema.json", "not Go"),
               ("orphan/x.go", "no package")):
    r = run_select(["store/a.go", f])
    check(r["scope"] == "full", f"A3 {f} selects everything ({why}): {r.get('reason')}")

for ev in ("merge_group", "push", "schedule", "workflow_dispatch"):
    r = run_select(["util/a.go"], event=ev)
    check(r["scope"] == "full" and r["_golist"] == [], f"A4 a {ev} run tests everything and lists nothing")

r = run_select(["store/a_test.go"])
check(pk(r) == {"./store"}, f"A5 a _test.go change selects its package only: {r.get('pkgs')}")

for f in ("store/testdata/x.json", "testdata/y", "gen/z.go", "cg/a.go", "cg/x.c", "cg/y.h",
          "Makefile", "build/x.mk", "Dockerfile", "deploy/Dockerfile.it", "test/docker-compose.yml",
          ".github/workflows/ci.yml", "scripts/x.sh", ".golangci.yml", ".devcontainer/devcontainer.json"):
    extra = {"cg/a.go": "package cg\n"} if f == "cg/a.go" else None
    r = run_select(["util/a.go", f], extra_files=extra)
    check(r["scope"] == "full", f"A6 {f} selects everything: {r.get('reason')}")
r = run_select(["util/new.go"], extra_files={"util/new.go": 'package util\n\nimport "C"\n'})
check(r["scope"] == "full", "A6 a Go file importing \"C\" selects everything")

r = run_select(["ui/static/index.html"])
check(pk(r) == {"./ui", "./uiuser"}, f"A7 an embedded file selects the embedding package and its importers: {r.get('pkgs')}")
L = {"default": BASE[:-1] + [pkg("cg", cgo=["c.go"]), pkg("tpl", testembed=["golden.txt"])]}
r = run_select(["tpl/golden.txt"], listings=L, extra_files={"tpl/a.go": "package tpl\n", "tpl/golden.txt": "x"})
check(pk(r) == {"./tpl"}, f"A7 a test-embedded file selects its package's tests only: {r.get('pkgs')}")

r = run_select(["core/a.go"])
check({"./audit", "./cmd/server"} <= pk(r) and "./util" not in pk(r), f"A8 external-test importers of the closure are selected: {r.get('pkgs')}")

env = {"GO_BUILD_TAGS": "sql extra", "CI_CORE_TAGS": ""}
L = {"default": BASE, "extra,sql": EXTRA, "sql": SQL}
r = run_select(["store/a.go"], env=env, listings=L)
check(r["tags"] == "extra sql" and r["scope"] == "scoped", f"A9 no CI_CORE_TAGS: the full tag set: {r.get('tags')}")
check("./sqlx" in pk(r), "A9 under the full tags the tag-gated importer is selected")
env = {"GO_BUILD_TAGS": "sql extra", "CI_CORE_TAGS": ""}
env["CI_CORE_TAGS"] = " "
r = run_select(["api/a.go"], env={"GO_BUILD_TAGS": "sql extra", "CI_CORE_TAGS": "nonetag"}, listings=L)
check(r["scope"] == "full", f"A9 a core tag outside GO_BUILD_TAGS runs everything: {r.get('reason')}")
# core = sql; api changed: api's files name no scoped tag -> tags stay core.
L2 = {"default": BASE, "sql": SQL, "extra,sql": EXTRA}
r = run_select(["api/a.go"], env={"GO_BUILD_TAGS": "sql extra", "CI_CORE_TAGS": "sql"}, listings=L2)
check(r["tags"] == "sql" and pk(r) == {"./api", "./cmd/server"}, f"A9 api's change keeps the core tags: {r.get('tags')} {r.get('pkgs')}")
# store changed: store/sqlhook.go names extra -> extra joins; the extra listing adds util -> core? no: util imports core,
# not store, so util stays out; the set settles at sql,extra.
r = run_select(["store/a.go"], env={"GO_BUILD_TAGS": "sql extra", "CI_CORE_TAGS": "sql"}, listings=L2)
check(r["tags"] == "extra sql", f"A9 a selected package's //go:build line adds its tag: {r.get('tags')}")
check("extra,sql" in r["_golist"] and r["_calls"] == 1, f"A9 the tag set the run tests is listed (here it equals the full set: one call): {r['_golist']} {r['_calls']}")
r = run_select(["core/a.go"], env={"GO_BUILD_TAGS": "sql extra", "CI_CORE_TAGS": "sql"}, listings=L2)
check("./util" in pk(r) and r["tags"] == "extra sql",
      f"A9 the fixpoint: extra (from store) lists util -> core, so util joins: {r.get('pkgs')} [{r.get('tags')}]")

r = run_select(["README.md", "docs/x.md", "store/README.md", "util/a.go"])
check(pk(r) == {"./util"}, f"A10 docs are ignored: {r.get('pkgs')}")
comps = {"CI_COMPONENTS": "web=^web/\nsdkts=^sdk/ts/"}
r = run_select(["web/src/app.ts", "util/a.go"], env=comps)
check(pk(r) == {"./util"}, f"A10 a component file leaves the Go selection: {r.get('pkgs')}")
r = run_select(["web/src/app.ts", "util/a.go"])
check(r["scope"] == "full", "A10 without the component declared, the same file runs everything")
r = run_select(["web/src/app.ts", "util/a.go"], env=comps,
               gomod="module example.com/m\n\nreplace example.com/w => ./web\n")
check(r["scope"] == "full", f"A10 a component that go.mod replaces is Go: {r.get('reason')}")

r = run_select(["util/a.go"], env={"CI_MERGE_QUEUE": ""})
check(r["scope"] == "full" and "merge queue" in r["reason"], "A11 without a merge queue the pull request runs everything")
r = run_select(["util/a.go"], env={"CI_AFFECTED_SELECTION": "off"})
check(r["scope"] == "full" and "CI_AFFECTED_SELECTION" in r["reason"], "A11 CI_AFFECTED_SELECTION=off runs everything")
r = run_select(["util/a.go"], makefile="test:\n\tgo test ./...\n")
check(r["scope"] == "full" and "GO_TEST_PKGS" in r["reason"], "A11 a Makefile without GO_TEST_PKGS runs everything")
r = run_select(["util/a.go"], fail=True)
check(r["scope"] == "full" and "go list exited 3" in r["reason"] and r["_rc"] == 0,
      f"A11 a failing go list runs everything and the step stays green: {r.get('reason')}")
d = make_repo()
try:
    rr = subprocess.run([sys.executable, "-I", SCRIPT, "select", "--event", "pull_request", "--workdir", d,
                         "--golist-cmd", "/bin/false", "--makefile-var", "GO_TEST_PKGS", "--output", os.path.join(d, ".o")],
                        capture_output=True, text=True)
    check(rr.returncode == 0 and "scope<<CI_AFFECTED_EOF\nfull" in open(os.path.join(d, ".o")).read(),
          "A11 an unreadable diff (no git history) runs everything")
finally:
    shutil.rmtree(d)

sh = {"CI_IT_SHARDS": "kms=^(store|api)$\nweb=^ui$\nall-cmd=^cmd/"}
r = run_select(["ui/static/index.html"], env=sh)
check(json.loads(r["shards"]) == ["web"], f"A12 only the shard of the selected service: {r.get('shards')}")
r = run_select(["store/a.go"], env=sh)
check(json.loads(r["shards"]) == ["kms", "all-cmd"], f"A12 store selects kms and the cmd shard: {r.get('shards')}")
r = run_select(["go.sum"], env=sh)
check(json.loads(r["shards"]) == ["kms", "web", "all-cmd"], f"A12 a full run runs every shard: {r.get('shards')}")
r = run_select(["util/a.go"], env=sh)
check(json.loads(r["shards"]) == [], "A12 a change no shard exercises runs no shard")
r = run_select(["store/a.go"], env={"CI_IT_SHARDS": "bad line"})
check(r["_rc"] == 1, "A12 a malformed shard line fails the step")


def run_contract(listing, env):
    d = make_repo()
    try:
        cmd, _ = stub(d, {"default": listing})
        e = dict(os.environ)
        e.update(env)
        return subprocess.run([sys.executable, "-I", SCRIPT, "contract", "--workdir", d, "--golist-cmd", cmd],
                              capture_output=True, text=True, env=e)
    finally:
        shutil.rmtree(d)


bad = BASE + [pkg("webembed", embed=["../web/dist/index.html"])]
bad[-1]["EmbedFiles"] = []
bad[-1]["Dir"] = "/src/web"
bad[-1]["ImportPath"] = MOD + "/web"
bad[-1]["EmbedFiles"] = ["dist/index.html"]
rr = run_contract(bad, {"CI_COMPONENTS": "web=^web/"})
check(rr.returncode == 1 and "embeds web/dist/index.html" in rr.stdout, "A13 a package embedding a component file fails the contract")
rr = run_contract(BASE, {"CI_COMPONENTS": "web=^web/"})
check(rr.returncode == 0, "A13 no embedding: the contract holds")

# A14: the audit against fixtures.
sys.path.insert(0, TOP)
import importlib.util  # noqa: E402
spec = importlib.util.spec_from_file_location("ci_affected", SCRIPT)
ca = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ca)
log = ("2026-12-10T01:02:03.1234567Z ok  \texample.com/m/core\t1.2s\n"
       "2026-12-10T01:02:03.1234567Z FAIL\texample.com/m/util\t0.4s\n"
       "2026-12-10T01:02:03.1234567Z FAIL example.com/m/api (3.1s)\n"
       "2026-12-10T01:02:03.1234567Z FAIL\texample.com/m/gen [build failed]\n"
       "--- FAIL: TestX (0.00s)\nFAIL\n")
check(ca.failed_packages(log) == {MOD + "/util", MOD + "/api", MOD + "/gen"}, "A14 go test and gotestsum failure lines parse")
check(ca.selection_of("scoped tests=2/9 tags=- pkgs=./util ./api") == (True, {"util", "api"}), "A14 a ci-scope annotation parses")
check(ca.selection_of("full reason=x") == (False, None), "A14 a full annotation covers everything")
R = "o/m"
fx = {
    f"/repos/{R}/actions/workflows/ci.yml/runs?event=merge_group&status=failure&created=%3E%3D2026-12-09T04:00:00Z&per_page=100":
        {"workflow_runs": [{"id": 10, "head_sha": "g1", "created_at": "2026-12-10T01:00:00Z"}]},
    f"/repos/{R}/actions/runs/10/jobs?per_page=100": {"jobs": [{"id": 100, "name": "Devcontainer image [build, test]", "conclusion": "failure"}]},
    f"/repos/{R}/actions/jobs/100/logs": log,
    f"/repos/{R}/compare/main...g1": {"commits": [{"commit": {"message": "feat: a (#5)\n\nbody"}}, {"commit": {"message": "fix: b (#6)"}}]},
    f"/repos/{R}/pulls/5": {"head": {"sha": "h5"}},
    f"/repos/{R}/pulls/6": {"head": {"sha": "h6"}},
    f"/repos/{R}/actions/workflows/ci.yml/runs?event=pull_request&head_sha=h5&status=success&per_page=20":
        {"workflow_runs": [{"id": 50, "created_at": "2026-12-10T00:10:00Z"}]},
    f"/repos/{R}/actions/workflows/ci.yml/runs?event=pull_request&head_sha=h6&status=success&per_page=20":
        {"workflow_runs": [{"id": 60, "created_at": "2026-12-10T00:20:00Z"}]},
    f"/repos/{R}/actions/runs/50/jobs?per_page=100": {"jobs": [{"id": 500, "name": "Devcontainer image [build, test]"}]},
    f"/repos/{R}/actions/runs/60/jobs?per_page=100": {"jobs": [{"id": 600, "name": "Devcontainer image [build, test]"}]},
    f"/repos/{R}/check-runs/500/annotations?per_page=100": [{"title": "ci-scope", "message": "scoped tests=1/9 tags=- pkgs=./api"}],
    f"/repos/{R}/check-runs/600/annotations?per_page=100": [{"title": "ci-scope", "message": "scoped tests=1/9 tags=- pkgs=./store"}],
}
found = ca.audit(ca.Api("x", "", dict(fx)), R, MOD, "2026-12-09T04:00:00Z")
check(sorted(ip for _, ip, _ in found) == [MOD + "/gen", MOD + "/util"],
      f"A14 util and gen failed and no PR of the group selected them; api was selected: {found}")
fx2 = dict(fx)
fx2[f"/repos/{R}/check-runs/600/annotations?per_page=100"] = [{"title": "ci-scope", "message": "full reason=go.sum"}]
check(ca.audit(ca.Api("x", "", fx2), R, MOD, "2026-12-09T04:00:00Z") == [], "A14 a full PR run in the group covers everything")
fx3 = dict(fx)
fx3[f"/repos/{R}/check-runs/600/annotations?per_page=100"] = []
check(ca.audit(ca.Api("x", "", fx3), R, MOD, "2026-12-09T04:00:00Z") == [], "A14 a PR run before v1.86.0 (no annotation) tested everything")
d = tempfile.mkdtemp()
try:
    fxp = os.path.join(d, "fx.json")
    json.dump(fx, open(fxp, "w"))
    rr = subprocess.run([sys.executable, "-I", SCRIPT, "audit", "--repo", R, "--module", MOD, "--since",
                         "2026-12-09T04:00:00Z", "--fixtures", fxp, "--dry-run"], capture_output=True, text=True)
    check(rr.returncode == 0 and MOD + "/util" in rr.stdout, "A14 the audit command reports the misses")
    api = ca.Api("x", "", dict(fx, **{f"/repos/{R}/issues?state=open&labels=ci&per_page=100": []}))
    found = ca.audit(api, R, MOD, "2026-12-09T04:00:00Z")
    fx4 = dict(fx, **{f"/repos/{R}/issues?state=open&labels=ci&per_page=100": [{"number": 9, "title": ca.ISSUE_TITLE}]})
    json.dump(fx4, open(fxp, "w"))
    rr = subprocess.run([sys.executable, "-I", SCRIPT, "audit", "--repo", R, "--module", MOD, "--since",
                         "2026-12-09T04:00:00Z", "--fixtures", fxp], capture_output=True, text=True)
    check(rr.returncode == 0, "A14 an open audit issue gets a comment, not a second issue")
    json.dump({}, open(fxp, "w"))
    rr = subprocess.run([sys.executable, "-I", SCRIPT, "audit", "--repo", R, "--module", MOD, "--since",
                         "2026-12-09T04:00:00Z", "--fixtures", fxp], capture_output=True, text=True)
    check(rr.returncode == 2, "A14 an audit that cannot read the API fails its job")
finally:
    shutil.rmtree(d)


# A15: the CI Budget report names the selection beside the critical path.
spec = importlib.util.spec_from_file_location("ci_budget", ci_data.script(__file__, "ci-budget.py"))
cb = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cb)


class FakeApi:
    def json(self, path):
        if path.endswith("/check-runs/1/annotations?per_page=100"):
            return [{"title": "ci-scope", "message": "scoped tests=12/354 tags=- pkgs=./a"}]
        if path.endswith("/check-runs/2/annotations?per_page=100"):
            return [{"title": "ci-scope", "message": "full reason=go.sum: a module, build or CI file"}]
        raise RuntimeError("unreadable")


sel = cb.selection(FakeApi(), "o/m", [{"id": 1, "name": "Devcontainer image [build, test]", "conclusion": "success"},
                                      {"id": 2, "name": "Lint [lint, build tags]", "conclusion": "success"},
                                      {"id": 3, "name": "Integration [x]", "conclusion": "success"}])
check(set(sel) == {"Devcontainer image [build, test]", "Lint [lint, build tags]"}, "A15 the budget reads the ci-scope of Lint and Devcontainer image only")
check(cb.selection(FakeApi(), "o/m", [{"id": 9, "name": "Lint [x]", "conclusion": "success"}]) == {},
      "A15 an unreadable annotation leaves the selection out")
_bt = os.path.join(TOP, "ci-budget.yml") if _P.template else os.path.join(_P.root, ".github", "workflows", "ci-budget.yml")
if os.path.isfile(_bt):
    bt = open(_bt).read()
    check("checks: read" in bt and re.match(r"# ci-budget-template: v1\.([3-9]|[1-9][0-9])[ .]", bt), "A15 ci-budget.yml v1.3 may read annotations")


# A16: ci_data finds a repository's layout and reads its data file.
d = tempfile.mkdtemp()
try:
    os.makedirs(os.path.join(d, ".github", "workflows"))
    os.makedirs(os.path.join(d, "test", "ci"))
    open(os.path.join(d, ".github", "workflows", "ci.yml"), "w").write("name: CI\n")
    shutil.copy(os.path.join(HERE, "ci_data.py"), os.path.join(d, "test", "ci", "ci_data.py"))
    tf = os.path.join(d, "test", "ci", "x-tests.py")
    open(tf, "w").write("")
    json.dump({"version": 1, "consumers": ["lint"]}, open(os.path.join(d, ".github", "ci-template-data.json"), "w"))
    spec = importlib.util.spec_from_file_location("ci_data_copy", os.path.join(d, "test", "ci", "ci_data.py"))
    cd = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cd)
    pp = cd.paths(tf)
    check(not pp.template and pp.ci.endswith(".github/workflows/ci.yml") and pp.script("x.sh") == os.path.join(d, "scripts", "x.sh"),
          "A16 a repository layout: .github/workflows/ci.yml and scripts/")
    check(cd.load(tf, {"consumers": ["a"], "go_cache_saves": 2}) == {"consumers": ["lint"], "go_cache_saves": 2},
          "A16 the data file replaces a default; an absent key keeps it")
    json.dump({"consumer": ["lint"]}, open(os.path.join(d, ".github", "ci-template-data.json"), "w"))
    try:
        cd.load(tf, {"consumers": []})
        check(False, "A16 an unknown data key fails the load")
    except SystemExit:
        check(True, "A16 an unknown data key fails the load")
finally:
    shutil.rmtree(d)


# ------------------------------------------------------------------ W1-W6 ----

def load_ci():
    """ci.yml, parsed. LOCAL (go-quicraft #1512): with no PyYAML on the host
    the workflow is read from CI_WORKFLOW_JSON, the same file parsed by the Go
    caller (test/buildgates TestRunnerTemplateScripts); with neither, the
    ImportError still fails the run.

    json and os are this file's module-level imports. The two parsers differ:
    PyYAML reads YAML 1.1 (the top-level `on:` key becomes True, yes/no and
    off are booleans, 0755 is octal) while gopkg.in/yaml.v3 decoding into an
    untyped value follows YAML 1.2's core schema (`on` stays the string
    "on"). The callers read only jobs, steps, names and run text, which both
    parse alike; a check of `on:` or of such scalars must not use this."""
    try:
        import yaml  # the runner's PyYAML, as the other wiring tests
    except ImportError:
        path = os.environ.get("CI_WORKFLOW_JSON")
        if not path:
            raise
        with open(path) as f:
            return json.load(f)
    with open(CI) as f:
        return yaml.safe_load(f)


def wiring():
    wf = load_ci()
    jobs = wf["jobs"]
    text = open(CI).read()
    for j in _D["selector_jobs"]:
        steps = jobs[j]["steps"]
        sel = [s for s in steps if "ci-affected.py select" in str(s.get("run", ""))]
        check(len(sel) == 1, f"W1 {j} runs the selector once")
        if sel:
            check("pull_request" in str(sel[0].get("if", "")) or "--event \"$EVENT\"" in sel[0]["run"] or "--event" in sel[0]["run"],
                  f"W1 {j}'s selector is told the event")
    uj = _D["unit_job"]
    cj = _D["coverage_job"] or uj
    if not _D["unit_selection"]:
        scoped = [n for n, jb in jobs.items() for st in jb.get("steps", []) if "GO_TEST_PKGS=" in str(st.get("run", ""))]
        check(scoped == [], f"W2 no unit job reads a selection while unit_selection is false: {scoped}")
    else:
        # A sharded unit job (go-quicbaas, go-xkms, go-qrdb) runs each shard's
        # part of the selection; the shape checked is the same: the full run's
        # make coverage steps and the threshold never run on a scoped
        # selection, and a scoped make test reads GO_TEST_PKGS.
        def gate(job, st):
            return str(st.get("if", "")) + " " + str(jobs[job].get("if", ""))
        sel = [st for st in jobs[uj]["steps"] if "ci-affected.py select" in str(st.get("run", ""))
               and "GO_TEST_PKGS" in str(st.get("run", ""))]
        check(len(sel) == 1, f"W2 {uj} runs the GO_TEST_PKGS selector once")
        full = [(j, st) for j in {uj, cj} for st in jobs[j]["steps"] if "make coverage" in str(st.get("run", ""))]
        check(full and all("scope != 'scoped'" in gate(j, st) for j, st in full),
              f"W2 make coverage runs unless the scope is scoped ({sorted({j for j, _ in full})})")
        thr = [st for st in jobs[cj]["steps"] if "COVERAGE_THRESHOLD" in str(st.get("run", ""))]
        check(thr and all("scope != 'scoped'" in gate(cj, st) for st in thr),
              f"W2 the full scope runs make coverage over every package with the threshold ({cj})")
        tst = [st for st in jobs[uj]["steps"] if "make test" in str(st.get("run", "")) and "GO_TEST_PKGS=" in str(st.get("run", ""))]
        check(tst and all("scope == 'scoped'" in str(st.get("if", "")) for st in tst),
              "W2 make test with GO_TEST_PKGS runs only on a scoped selection")
    pre = jobs["preflight"]["steps"]
    tree = [s for s in pre if s.get("id") == "tree"][0]
    check("ci-scope" in tree["run"] and "scoped" in tree["run"], "W3 the merge queue proof reads each job's ci-scope annotation")
    check("components" in jobs["preflight"]["outputs"] and "go_paths" in jobs["preflight"]["outputs"], "W4 preflight outputs components and go_paths")
    for j in _D["go_scoped_jobs"]:
        check("needs.preflight.outputs.go_paths != 'false'" in str(jobs[j]["if"]), f"W4 {j} skips when no Go file changed")
    for j in ("lint", "lint-gates") if _D["lint_gates"] else ("lint",):
        check("go_paths" not in str(jobs[j]["if"]), f"W4 {j} runs on a component-only change (releasability, workflows, gates)")
    gate = "\n".join(str(x.get("run", "")) for x in jobs["ci-gate"]["steps"])
    # A repository with no Go job that skips on go_paths has no GO_SEL skip.
    check(("GO_SEL" in gate or not _D["go_scoped_jobs"]) and ("IT_NONE" in gate or not _D["it_shards"]),
          "W4 CI Gate reads the go_paths and shard skips")
    diff = [s for s in pre if s.get("id") == "diff"][0]["run"]
    check("ALWAYS_ALL" in diff and "go\\.(mod|sum|work" in text, "W4 the always-all paths keep the Go jobs on")
    for name, job in jobs.items():
        s = json.dumps(job)
        for m in set(re.findall(r"needs\.([a-z0-9-]+)\.outputs", s)):
            nd = job.get("needs", [])
            nd = [nd] if isinstance(nd, str) else nd
            if m != name:
                check(m in nd, f"W5 {name} reads needs.{m}.outputs and needs {m}")
    aud = jobs.get("affected-audit")
    # The audit reads the selections the selector jobs recorded: a repository
    # with no selector job (no root Go module: trusted-firmware, trusted-imx95,
    # xkey-android) has nothing to audit and no audit job.
    if _D["schedule"] and _D["selector_jobs"]:
        check(aud is not None and "schedule" in str(aud.get("if", "")), "W6 the selection audit runs on schedule")
    else:
        check(aud is None, "W6 no schedule trigger or no selector job: no audit job (it could never find a miss)")
    check("affected-audit" not in jobs["ci-gate"]["needs"], "W6 the audit is not in CI Gate's needs")
    qs = jobs.get("queue-sweep")
    check(qs is not None and "merge_group" in str(qs.get("if")) and qs["permissions"].get("actions") == "write",
          "Q2 the queue sweep runs on merge_group only and alone holds actions: write")
    check("queue-sweep" not in jobs["ci-gate"]["needs"], "Q2 the queue sweep is not in CI Gate's needs")
    others = [n for n, j in jobs.items() if n != "queue-sweep" and isinstance(j.get("permissions"), dict) and j["permissions"].get("actions") == "write"]
    check(sorted(others) == sorted(_D["actions_write_jobs"]), f"Q2 no other job may cancel runs: {others} (data actions_write_jobs {_D['actions_write_jobs']})")


def step_run(job, name):
    wf = load_ci()
    for st in wf["jobs"][job]["steps"]:
        if st.get("name") == name:
            return st["run"]
    return ""


def sweep_case():
    """Q1: the queue sweep cancels a run whose ref is gone and an older entry
    of the same PR; keeps a live group, a newer run and a run whose CI Gate
    passed (its group merged)."""
    script = step_run("queue-sweep", "Cancel this queue's superseded group runs")
    d = tempfile.mkdtemp()
    try:
        runs = {"workflow_runs": [
            {"id": 10, "head_branch": "gh-readonly-queue/main/pr-5-aaa"},   # same PR, older: rebuilt
            {"id": 11, "head_branch": "gh-readonly-queue/main/pr-6-bbb"},   # ref gone
            {"id": 12, "head_branch": "gh-readonly-queue/main/pr-7-ccc"},   # live
            {"id": 13, "head_branch": "gh-readonly-queue/main/pr-8-ddd"},   # ref gone, CI Gate passed
            {"id": 99, "head_branch": "gh-readonly-queue/main/pr-9-eee"},   # newer than this run
        ]}
        json.dump(runs, open(os.path.join(d, "fixture-runs.json"), "w"))
        curl = os.path.join(d, "curl")
        open(curl, "w").write(f"""#!/bin/bash
out=; meth=GET; url=
while [ $# -gt 0 ]; do case $1 in -o) out=$2; shift 2;; -X) meth=$2; shift 2;; -H|-w|--max-time) shift 2;; -sS) shift;; *) url=$1; shift;; esac; done
echo "$meth $url" >> {d}/calls
case $url in
  */actions/workflows/ci.yml/runs*status=queued*) echo '{{"workflow_runs":[]}}' > "$out"; printf 200;;
  */actions/workflows/ci.yml/runs*) cp {d}/fixture-runs.json "$out"; printf 200;;
  */git/ref/heads/*pr-6-*|*/git/ref/heads/*pr-8-*) echo '{{}}' > "$out"; printf 404;;
  */git/ref/heads/*) echo '{{}}' > "$out"; printf 200;;
  */runs/13/jobs*) echo '{{"jobs":[{{"name":"CI Gate","conclusion":"success"}}]}}' > "$out"; printf 200;;
  */jobs*) echo '{{"jobs":[{{"name":"CI Gate","conclusion":null}}]}}' > "$out"; printf 200;;
  */cancel) echo '{{}}' > "$out"; printf 202;;
esac
""")
        os.chmod(curl, 0o755)
        env = dict(os.environ, PATH=d + ":" + os.environ["PATH"], RUNNER_TEMP=d, API="https://api/repos/o/m",
                   MQ_REF="refs/heads/gh-readonly-queue/main/pr-5-fff", RUN_ID="50", JOB_TOKEN="t")
        r = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True)
        calls = open(os.path.join(d, "calls")).read()
        cancelled = sorted(int(m) for m in re.findall(r"POST \S+/runs/(\d+)/cancel", calls))
        check(r.returncode == 0 and cancelled == [10, 11], f"Q1 the sweep cancels the rebuilt and the removed group runs only: {cancelled} {r.stderr[-200:]}")
    finally:
        shutil.rmtree(d)


def components_case():
    """P1: preflight's component scope."""
    script = step_run("preflight", "Is every changed file docs or markdown?")
    def run(files, comps, gomod="module m\n", queue="true", event="pull_request", extra_all=""):
        d = tempfile.mkdtemp()
        try:
            git = os.path.join(d, "git")
            open(os.path.join(d, "files"), "w").write("\n".join(files) + "\n")
            open(git, "w").write(f"#!/bin/bash\ncat {d}/files\n")
            os.chmod(git, 0o755)
            open(os.path.join(d, "go.mod"), "w").write(gomod)
            out = os.path.join(d, "out")
            env = dict(os.environ, PATH=d + ":" + os.environ["PATH"], BASE="b", HEAD="h", EVENT=event, MERGE_QUEUE=queue,
                       CI_FULL_LABEL="false", INTEGRATION_PATTERN=".", DOCS_ONLY_PATTERN=r"\.(md|txt|png|jpe?g|gif|webp|avif|bmp|ico|tiff?)$",
                       DOCS_ONLY_EXCLUDE=r"^\.github/|(^|/)\.claude/|(^|/)testdata/|(^|/)(CLAUDE|CLAUDE\.local|AGENTS|SKILL)\.md$|(^|/)(CMakeLists|requirements)\.txt$", CODE_PATTERN=".",
                       LINT_GATES_PATTERN=".", CI_COMPONENTS=comps, CI_AFFECTED_ALL_PATTERN=extra_all, GITHUB_OUTPUT=out)
            subprocess.run(["bash", "-c", script], env=env, cwd=d, capture_output=True, text=True)
            return dict(l.split("=", 1) for l in open(out).read().split())
        finally:
            shutil.rmtree(d)
    c = "web=^web/\nsdkts=^sdk/ts/"
    o = run(["web/a.ts", "docs/x.md"], c)
    check(o["components"] == ",web," and o["go_paths"] == "false" and o["integration_paths"] == "false",
          f"P1 a web-only PR selects web and skips the Go jobs: {o}")
    o = run(["web/a.ts", "pkg/x.go"], c)
    check(o["components"] == ",web,go," and o["go_paths"] == "true", f"P1 a Go file selects go: {o}")
    o = run(["web/a.ts", "go.sum"], c)
    check(o["components"] == ",all," and o["go_paths"] == "true", f"P1 go.sum selects every component: {o}")
    o = run(["web/a.ts", ".github/workflows/ci.yml"], c)
    check(o["components"] == ",all,", "P1 a workflow change selects every component")
    o = run(["web/desktop/x.go"], "desktop=^web/desktop/", gomod="module m\nreplace x => ./web/desktop\n")
    check(o["go_paths"] == "true", f"P1 a component go.mod replaces is Go: {o}")
    o = run(["web/a.ts"], c, queue="false")
    check(o["components"] == ",all," and o["go_paths"] == "true", "P1 without the merge queue nothing is scoped")
    o = run(["web/a.ts"], c, event="merge_group")
    check(o["components"] == ",all,", "P1 a merge_group run runs every component")
    o = run(["web/a.ts"], "web=([")
    check(o["components"] == ",all," and o["go_paths"] == "true", "P1 a regex grep refuses runs everything")
    o = run(["web/fixtures/x.json"], c, extra_all="^web/fixtures/")
    check(o["components"] == ",all,", "P1 CI_AFFECTED_ALL_PATTERN selects everything")


def free_disk_case():
    """F1: ci-free-disk.sh deletes only on a short hosted runner, in the
    background, and wait returns once it is done."""
    sh = ci_data.script(__file__, "ci-free-disk.sh")
    if sh is None:   # a Makefile recipe (data script_paths): the repository's own tests hold it
        print("n/a  F1 ci-free-disk.sh is a Makefile recipe here")
        return
    d = tempfile.mkdtemp()
    try:
        open(os.path.join(d, "df"), "w").write("#!/bin/bash\necho 'Filesystem 1G-blocks Used Available Capacity Mounted'\necho \"/dev/root 150 100 $FREE 70% /\"\n")
        open(os.path.join(d, "sudo"), "w").write(f"#!/bin/bash\necho \"$*\" >> {d}/sudo.log\nsleep 1\n")
        for f in ("df", "sudo"):
            os.chmod(os.path.join(d, f), 0o755)
        base = dict(os.environ, PATH=d + ":" + os.environ["PATH"], RUNNER_TEMP=d, DOCKER_ROOT=d)
        r = subprocess.run(["bash", sh, "start"], env=dict(base, RUNNER_ENVIRONMENT="self-hosted", FREE="5"), capture_output=True, text=True)
        check(r.returncode == 0 and not os.path.exists(os.path.join(d, "ci-free-disk.pid")), "F1 a pool runner deletes nothing")
        r = subprocess.run(["bash", sh, "start"], env=dict(base, RUNNER_ENVIRONMENT="github-hosted", FREE="60"), capture_output=True, text=True)
        check(r.returncode == 0 and not os.path.exists(os.path.join(d, "ci-free-disk.pid")), "F1 a hosted runner with enough space deletes nothing")
        r = subprocess.run(["bash", sh, "start"], env=dict(base, RUNNER_ENVIRONMENT="github-hosted", FREE="12"), capture_output=True, text=True)
        check(r.returncode == 0 and os.path.exists(os.path.join(d, "ci-free-disk.pid")), "F1 a short hosted runner starts the deletion in the background")
        r = subprocess.run(["bash", sh, "wait"], env=dict(base, FREE="40"), capture_output=True, text=True)
        log = open(os.path.join(d, "sudo.log")).read() if os.path.exists(os.path.join(d, "sudo.log")) else ""
        check(r.returncode == 0 and "rm -rf" in log and "/usr/share/dotnet" in log and "docker" not in log,
              f"F1 wait returns once the toolsets are deleted; Docker's data is never named: {log.strip()[:80]}")
    finally:
        shutil.rmtree(d)


try:
    free_disk_case()
    sweep_case()
    components_case()
    wiring()
except ImportError:
    failures.append("wiring: PyYAML missing")
    print("FAIL wiring: PyYAML missing on this host")

print(f"\n{len(failures)} failure(s)")
sys.exit(1 if failures else 0)
