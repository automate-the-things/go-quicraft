#!/usr/bin/env python3
"""ci-affected.py v1 (ci-template v1.86.0): affected-package selection for a
pull request's Go jobs, and its nightly audit.

A pull request runs the tests (and the lint) of the packages its change can
reach and nothing else; the merge queue, a push to main and a schedule run
always run the whole suite, and never call `select` with a pull_request
event. Ships beside ci.yml; copy it to scripts/ with the workflow.

  select   the packages, build tags and integration shards for this run
  contract fail when a Go package embeds a file of a declared non-Go component
  audit    nightly: a test that failed in a full run (the merge queue, the
           nightly) in a package that the pull request runs of the changes
           under test did not select; one issue lists them

Soundness (select). The graph is `go list -e -json -tags T ./...`, run INSIDE
the toolchain image (scripts/in-toolchain-image.sh; the image has no python3,
the runner has), for the repository's full tag set, its core tag set and the
tag set this run tests, repeated until that set is stable, and the edges are
the union of every listing: an import that exists under any listed tag set is
an edge. A changed package is one that holds a changed non-test Go file, or
whose resolved embed list (EmbedFiles, TestEmbedFiles, XTestEmbedFiles: go
list resolves the patterns) holds a changed file. The selection is the
reverse closure of the changed packages over Imports, plus every package
whose test or external-test imports reach that closure, plus each package
whose only change is its own _test.go files. A package outside the selection
compiles from no changed byte under any listed tag set, so its test binary
is the one main tested. Everything the graph cannot see selects EVERYTHING:
go.mod, go.sum or go.work anywhere; a path matching CI_AFFECTED_ALL_PATTERN
(the Makefile, Dockerfiles, compose files, the linters' configuration, CI
files, scripts/); any file under a testdata/ directory (another package's
tests may read it); generated Go (`// Code generated ... DO NOT EDIT.`);
cgo (a file importing "C", a package with cgo files, C, assembly or syso
files); a Go file in no listed package; any other file that is not docs, not
embedded and not in a declared non-Go component (a test may read it at run
time); a diff that cannot be read; a go list that fails; a Makefile that does
not take the package list. Build tags: a pull request builds with
CI_CORE_TAGS plus every tag of GO_BUILD_TAGS that a //go:build line of any
file of a selected package names, so every tag-dependent file of the
selection is compiled as the full build compiles it.

Exit status: select 0 always once it has written its outputs (an error makes
the run full, never red); contract 1 on a violation; audit 0, or 2 when it
could not read the API (the job fails, so a broken audit is never silent).
Pure standard library; run it with python3 -I.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request

VERSION = "v1"
# Paths whose change the import graph cannot place. CUSTOMIZE through
# CI_AFFECTED_ALL_PATTERN (a Python regular expression, the ERE subset);
# this default always applies as well.
ALWAYS_ALL = (
    r"(^|/)go\.(mod|sum|work|work\.sum)$"
    r"|(^|/)(GNUmakefile|Makefile|[^/]*\.mk)$"
    r"|(^|/)(Dockerfile|Containerfile)[^/]*$|(^|/)[^/]*\.[Dd]ockerfile$"
    r"|(^|/)[^/]*compose[^/]*\.ya?ml$"
    r"|(^|/)\.golangci[^/]*$"
    r"|^\.github/|^\.devcontainer/|^scripts/"
)
CGO_EXT = (".c", ".h", ".s", ".S", ".cc", ".cpp", ".cxx", ".hh", ".hpp",
           ".hxx", ".m", ".f", ".F", ".for", ".f90", ".syso", ".swig",
           ".swigcxx")
GENERATED = re.compile(r"^// Code generated .* DO NOT EDIT\.$")
TAGS_OK = re.compile(r"^[A-Za-z0-9_.]*$")
BUILD_LINE = re.compile(r"^//go:build\s+(.*)$")
IDENT = re.compile(r"[A-Za-z0-9_.]+")
MAX_ROUNDS = 8
ANNOTATION_MAX = 60000


class All(Exception):
    """The change cannot be placed in the graph: run everything."""


def parse_lines(text):
    """`name=regex` lines (blank and # lines skipped) as a list of pairs."""
    out = []
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, rx = line.partition("=")
        if not sep or not name.strip() or not rx.strip():
            raise ValueError(f"malformed data line: {line!r}")
        out.append((name.strip(), re.compile(rx.strip())))
    return out


def split_tags(s):
    return [t for t in re.split(r"[\s,]+", s or "") if t]


def tagstr(tags):
    return ",".join(sorted(set(tags)))


def decode_stream(text):
    """go list -json prints concatenated JSON objects."""
    dec = json.JSONDecoder()
    i, n, out = 0, len(text), []
    while True:
        while i < n and text[i].isspace():
            i += 1
        if i >= n:
            return out
        obj, i = dec.raw_decode(text, i)
        out.append(obj)


def rel(path, root):
    if path == root:
        return "."
    if path.startswith(root.rstrip("/") + "/"):
        return path[len(root.rstrip("/")) + 1:]
    return None


class Graph:
    """The union of the module's package listings under several tag sets."""

    def __init__(self):
        self.pkgs = {}      # import path -> dict
        self.by_dir = {}    # module-relative dir -> import path
        self.listed = set()

    def add_listing(self, objs, tags):
        self.listed.add(tagstr(tags))
        for o in objs:
            ip = o.get("ImportPath")
            root = (o.get("Module") or {}).get("Dir") or o.get("Root")
            if not ip or not root or not o.get("Dir"):
                continue
            d = rel(o["Dir"], root)
            if d is None:
                continue
            p = self.pkgs.setdefault(ip, {
                "dir": d, "imports": set(), "testimports": set(),
                "cgo": False,
                "embed": set(), "testembed": set(),
            })
            self.by_dir[d] = ip
            p["imports"].update(o.get("Imports") or [])
            p["testimports"].update(o.get("TestImports") or [])
            p["testimports"].update(o.get("XTestImports") or [])
            if o.get("CgoFiles"):
                p["cgo"] = True
            for k in ("CFiles", "CXXFiles", "MFiles", "HFiles", "FFiles", "SFiles", "SwigFiles", "SwigCXXFiles", "SysoFiles"):
                if o.get(k):
                    p["cgo"] = True
            p["embed"].update(_join(d, f) for f in o.get("EmbedFiles") or [])
            p["testembed"].update(_join(d, f) for f in o.get("TestEmbedFiles") or [])
            p["testembed"].update(_join(d, f) for f in o.get("XTestEmbedFiles") or [])

    def embed_index(self):
        idx = {}
        for ip, p in self.pkgs.items():
            for f in p["embed"]:
                idx.setdefault(f, set()).add((ip, False))
            for f in p["testembed"]:
                idx.setdefault(f, set()).add((ip, True))
        return idx


def _join(d, f):
    return f if d == "." else f"{d}/{f}"


def read_head(path, n=40):
    """The first lines of a file in the checkout, or None when it is gone."""
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return [next(fh, "") for _ in range(n)]
    except FileNotFoundError:
        return None


def go_header(lines):
    """(generated, build-tag identifiers, imports C) from a Go file's head."""
    gen, tags = False, set()
    for line in lines:
        s = line.rstrip("\n")
        if GENERATED.match(s):
            gen = True
        m = BUILD_LINE.match(s)
        if m:
            tags.update(IDENT.findall(m.group(1)))
        if s.startswith("package "):
            break
    return gen, tags


def imports_c(path):
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            text = fh.read()
    except FileNotFoundError:
        return False
    return re.search(r'(?m)^\s*(import\s+)?"C"\s*$', text) is not None


class Selector:
    def __init__(self, workdir, full_tags, core_tags, components, all_rx,
                 docs_rx, replace_dirs, golist):
        self.workdir = workdir
        self.full = split_tags(full_tags)
        self.core = split_tags(core_tags) if core_tags.strip() else list(self.full)
        unknown = set(self.core) - set(self.full)
        if unknown:
            raise All(f"CI_CORE_TAGS names tags outside GO_BUILD_TAGS: {' '.join(sorted(unknown))}")
        self.components = [(n, rx) for n, rx in components if n != "go"]
        self.all_rx = all_rx
        self.docs_rx = docs_rx
        self.replace_dirs = replace_dirs
        self.golist = golist
        self.graph = Graph()

    def ensure(self, *tagsets):
        """List the module under every tag set not yet listed, in ONE call
        into the toolchain image (each call copies the checkout in)."""
        want = []
        for t in tagsets:
            k = tagstr(t)
            if k not in self.graph.listed and k not in want:
                want.append(k)
        if not want:
            return
        listings = self.golist(want)
        for k in want:
            if k not in listings:
                raise All(f"go list printed no listing for tags {k!r}")
            self.graph.add_listing(listings[k], split_tags(k))

    def in_component(self, f):
        if any(f == d or f.startswith(d + "/") for d in self.replace_dirs):
            return None
        for name, rx in self.components:
            if rx.search(f):
                return name
        return None

    def prefilter(self, changed):
        """Paths the Go jobs must place; raises All on what no graph places."""
        keep = []
        for f in changed:
            if ALWAYS_ALL and re.search(ALWAYS_ALL, f):
                raise All(f"{f}: a module, build or CI file")
            if self.all_rx and self.all_rx.search(f):
                raise All(f"{f}: matches CI_AFFECTED_ALL_PATTERN")
            if self.in_component(f):
                continue
            if "/testdata/" in "/" + f:
                raise All(f"{f}: testdata may be read by any package's tests")
            if f.endswith(CGO_EXT):
                raise All(f"{f}: cgo, assembly or object input")
            keep.append(f)
        return keep

    def classify(self, files):
        """(changed packages, test-only packages)."""
        g = self.graph
        emb = g.embed_index()
        changed, testonly = set(), set()
        for f in files:
            placed = False
            for ip, is_test in emb.get(f, ()):
                (testonly if is_test else changed).add(ip)
                placed = True
            if f.endswith(".go"):
                d = os.path.dirname(f) or "."
                ip = g.by_dir.get(d)
                if ip is None:
                    raise All(f"{f}: a Go file in no package of the module")
                path = os.path.join(self.workdir, f)
                head = read_head(path)
                if head is not None:
                    gen, _ = go_header(head)
                    if gen:
                        raise All(f"{f}: generated code")
                    if imports_c(path):
                        raise All(f"{f}: cgo")
                if g.pkgs[ip]["cgo"]:
                    raise All(f"{f}: a package with cgo or assembly files")
                if f.endswith("_test.go"):
                    testonly.add(ip)
                else:
                    changed.add(ip)
                continue
            if placed:
                continue
            if self.docs_rx and self.docs_rx.search(f):
                continue
            raise All(f"{f}: not Go, not embedded, not docs and in no declared component")
        return changed, testonly

    def closure(self, changed, testonly):
        g = self.graph
        rdeps = {}
        for ip, p in g.pkgs.items():
            for imp in p["imports"]:
                rdeps.setdefault(imp, set()).add(ip)
        build = set(changed)
        todo = list(changed)
        while todo:
            for up in rdeps.get(todo.pop(), ()):
                if up not in build:
                    build.add(up)
                    todo.append(up)
        sel = set(build) | set(testonly)
        for ip, p in g.pkgs.items():
            if p["testimports"] & build:
                sel.add(ip)
        return sel

    def tags_for(self, sel):
        scoped = set(self.full) - set(self.core)
        if not scoped:
            return sorted(self.full)
        need = set()
        for ip in sel:
            # Every Go file in the package's directory, whatever the listed
            # tag sets excluded: a file no listing compiled still names its tags.
            d = os.path.join(self.workdir, self.graph.pkgs[ip]["dir"])
            try:
                names = sorted(n for n in os.listdir(d) if n.endswith(".go"))
            except OSError:
                names = []
            for f in names:
                head = read_head(os.path.join(d, f))
                if head is None:
                    continue
                need |= go_header(head)[1] & scoped
        return sorted(set(self.core) | need)

    def select(self, changed_files):
        files = self.prefilter(changed_files)
        self.ensure(self.full, self.core)
        tags = list(self.core)
        for _ in range(MAX_ROUNDS):
            ch, to = self.classify(files)
            sel = self.closure(ch, to)
            new = self.tags_for(sel)
            if tagstr(new) in self.graph.listed and tagstr(new) == tagstr(tags):
                return sel, new
            self.ensure(new)
            tags = new
        raise All("the build-tag set did not settle")

    def shards(self, sel, shard_lines):
        dirs = [self.graph.pkgs[ip]["dir"] for ip in sel]
        return [n for n, rx in shard_lines if any(rx.search(d) for d in dirs)]

    def contract(self):
        bad = []
        for ip, p in self.graph.pkgs.items():
            for f in sorted(p["embed"] | p["testembed"]):
                c = self.in_component(f)
                if c:
                    bad.append(f"{ip} embeds {f}, a file of component {c}")
        return bad


def replace_dirs(workdir):
    """Directories the root go.mod or go.work points at with a local path."""
    out = set()
    for name in ("go.mod", "go.work"):
        try:
            with open(os.path.join(workdir, name), encoding="utf-8") as fh:
                text = fh.read()
        except FileNotFoundError:
            continue
        for m in re.finditer(r"=>\s*(\.{1,2}/[^\s]*)", text):
            out.add(os.path.normpath(m.group(1)))
        if name == "go.work":
            for m in re.finditer(r"(?m)^\s*(?:use\s+)?(\./[^\s)]*)\s*$", text):
                out.add(os.path.normpath(m.group(1)))
    return sorted(d for d in out if not d.startswith(".."))


MARK = "@@ci-affected tags="


def golist_runner(args):
    """run([tagstr, ...]) -> {tagstr: [package objects]}."""
    def run(tagsets):
        for t in tagsets:
            if not TAGS_OK.match(t.replace(",", "")):
                raise All(f"build tags with unexpected characters: {t!r}")
        if args.golist_cmd:
            cmd = [args.golist_cmd] + tagsets
        else:
            loop = "; ".join(f"echo '{MARK}{t}' && go list -e -json -tags '{t}' ./..." for t in tagsets)
            cmd = ["scripts/in-toolchain-image.sh", args.image, f"set -e; {loop}"]
        try:
            r = subprocess.run(cmd, cwd=args.workdir, capture_output=True, text=True, timeout=args.golist_timeout)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise All(f"go list did not run: {e}")
        if r.returncode != 0:
            tail = (r.stderr or "").strip().splitlines()[-3:]
            raise All(f"go list exited {r.returncode}: {' | '.join(tail)}")
        out, cur, buf = {}, None, []
        try:
            for line in r.stdout.splitlines(keepends=True):
                if line.startswith(MARK):
                    if cur is not None:
                        out[cur] = decode_stream("".join(buf))
                    cur, buf = line[len(MARK):].strip(), []
                else:
                    buf.append(line)
            if cur is not None:
                out[cur] = decode_stream("".join(buf))
        except ValueError as e:
            raise All(f"go list output unreadable: {e}")
        return out
    return run


def changed_files(args):
    if args.changed_file:
        with open(args.changed_file, encoding="utf-8") as fh:
            return [l.strip() for l in fh if l.strip()]
    r = subprocess.run(["git", "diff", "--name-only", "--no-renames", "HEAD^1", "HEAD"],
                       cwd=args.workdir, capture_output=True, text=True)
    if r.returncode != 0:
        raise All("the pull request diff could not be read (HEAD^1..HEAD)")
    files = [l for l in r.stdout.splitlines() if l]
    if not files:
        raise All("the pull request diff is empty")
    return files


def makefile_takes(workdir, var):
    if not var:
        return True
    for name in ("GNUmakefile", "makefile", "Makefile"):
        try:
            with open(os.path.join(workdir, name), encoding="utf-8") as fh:
                return re.search(rf"(?m)^\s*(override\s+)?{re.escape(var)}\s*(\?|:|::)?=", fh.read()) is not None
        except FileNotFoundError:
            continue
    return False


def write_outputs(out, values):
    if not out:
        return
    with open(out, "a", encoding="utf-8") as fh:
        for k, v in values.items():
            fh.write(f"{k}<<CI_AFFECTED_EOF\n{v}\n" "CI_AFFECTED_EOF\n")


def cmd_select(args):
    env = os.environ
    full_tags = env.get("GO_BUILD_TAGS", "")
    shard_lines = []
    try:
        shard_lines = parse_lines(env.get("CI_IT_SHARDS", ""))
    except (ValueError, re.error) as e:
        print(f"::error::CI_IT_SHARDS: {e}")
        return 1
    all_shards = [n for n, _ in shard_lines]
    res = {"scope": "full", "pkgs": "./...", "tags": " ".join(split_tags(full_tags)),
           "count": "", "total": "", "shards": json.dumps(all_shards or ["all"]), "reason": ""}
    try:
        if args.event != "pull_request":
            raise All(f"a {args.event} run tests everything")
        if env.get("CI_MERGE_QUEUE", "") != "true":
            raise All("no merge queue (CI_MERGE_QUEUE): the pull request run is the last proof before main")
        if env.get("CI_AFFECTED_SELECTION", "").strip().lower() == "off":
            raise All("the repository variable CI_AFFECTED_SELECTION is off")
        if not makefile_takes(args.workdir, args.makefile_var):
            raise All(f"the Makefile takes no {args.makefile_var}")
        try:
            comps = parse_lines(env.get("CI_COMPONENTS", ""))
            all_rx = re.compile(env["CI_AFFECTED_ALL_PATTERN"]) if env.get("CI_AFFECTED_ALL_PATTERN") else None
            docs_rx = re.compile(env["DOCS_ONLY_PATTERN"]) if env.get("DOCS_ONLY_PATTERN") else None
        except (ValueError, re.error) as e:
            raise All(f"selection data unreadable: {e}")
        sel = Selector(args.workdir, full_tags, env.get("CI_CORE_TAGS", ""), comps,
                       all_rx, docs_rx, replace_dirs(args.workdir), golist_runner(args))
        files = changed_files(args)
        pkgs, tags = sel.select(files)
        dirs = sorted(sel.graph.pkgs[ip]["dir"] for ip in pkgs)
        odd = [d for d in dirs if not re.fullmatch(r"[A-Za-z0-9_.@+/-]+", d)]
        if odd:
            raise All(f"a package directory the make command line cannot carry: {odd[0]!r}")
        res.update({
            "scope": "scoped",
            "pkgs": " ".join("./" + d if d != "." else "." for d in dirs),
            "tags": " ".join(tags),
            "count": str(len(pkgs)),
            "total": str(len(sel.graph.pkgs)),
            "shards": json.dumps(sel.shards(pkgs, shard_lines) if shard_lines else (["all"] if pkgs else [])),
            "reason": f"{len(files)} changed file(s)",
        })
    except All as e:
        res["reason"] = str(e)
    except Exception as e:  # any defect of the selector runs everything
        res["reason"] = f"selector error, everything runs: {type(e).__name__}: {e}"
    if res["scope"] == "scoped":
        msg = f"scoped tests={res['count']}/{res['total']} tags={res['tags'] or '-'} pkgs={res['pkgs'] or '-'}"
        if len(msg) > ANNOTATION_MAX:
            msg = msg[:ANNOTATION_MAX - 12] + " @truncated"
    else:
        msg = f"full reason={res['reason']}"
    print(f"::notice title=ci-scope::{msg}")
    print(f"affected-package selection ({VERSION}): {res['scope']}; {res['reason']}")
    write_outputs(args.output or env.get("GITHUB_OUTPUT"), res)
    return 0


def cmd_contract(args):
    env = os.environ
    comps = parse_lines(env.get("CI_COMPONENTS", ""))
    if not [c for c in comps if c[0] != "go"]:
        print("no non-Go component is declared: nothing to check")
        return 0
    sel = Selector(args.workdir, env.get("GO_BUILD_TAGS", ""), "", comps, None, None,
                   replace_dirs(args.workdir), golist_runner(args))
    try:
        sel.ensure(sel.full, [])
    except All as e:
        print(f"::error::the component contract could not be checked: {e}")
        return 1
    bad = sel.contract()
    for b in bad:
        print(f"::error::{b}: a Go package that embeds a component's files makes that component Go; drop it from CI_COMPONENTS")
    print(f"component contract: {len(bad)} violation(s)")
    return 1 if bad else 0


# ---------------------------------------------------------------- audit ----

# `go test` (and gotestsum) package failure lines, after an Actions log
# timestamp: FAIL<TAB>pkg<TAB>1.2s, FAIL pkg (1.2s), FAIL pkg [build failed].
PKG_FAIL = re.compile(r"^(?:\d{4}-\d\d-\d\dT\S+Z\s+)?FAIL\s+(\S+)\s+(?:\(?[\d.]+s\)?|\[(?:build|setup) failed\])\s*$")
PR_IN_MSG = re.compile(r"\(#(\d+)\)\s*$")


def failed_packages(log):
    """Packages `go test` reported as failed in a job log."""
    out = set()
    for line in log.splitlines():
        m = PKG_FAIL.match(line.rstrip())
        if m:
            out.add(m.group(1))
    return out


def selection_of(annotation):
    """(scoped?, set of module-relative dirs) from a ci-scope annotation."""
    if not annotation.startswith("scoped "):
        return False, None
    if annotation.endswith("@truncated"):
        return True, None
    m = re.search(r"\bpkgs=(.*)$", annotation)
    if not m or m.group(1) == "-":
        return True, set()
    return True, {p[2:] if p.startswith("./") else p for p in m.group(1).split()}


def misses(failed, selections, module):
    """Failed packages (import paths) that no selection covered.

    selections: list of (pr, scoped, dirs); an unscoped or unreadable
    selection covers everything."""
    out = []
    for ip in sorted(failed):
        d = "." if ip == module else (ip[len(module) + 1:] if ip.startswith(module + "/") else None)
        if d is None:
            continue
        if any((not scoped) or dirs is None or d in dirs for _, scoped, dirs in selections):
            continue
        out.append(ip)
    return out


class Api:
    def __init__(self, root, token, fixtures=None):
        self.root, self.token, self.fixtures = root.rstrip("/"), token, fixtures

    def get(self, path, raw=False):
        if self.fixtures is not None:
            if path not in self.fixtures:
                raise RuntimeError(f"no fixture for {path}")
            return self.fixtures[path]
        req = urllib.request.Request(self.root + path, headers={
            "Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json"})
        opener = urllib.request.build_opener(_NoRedirect)
        try:
            with opener.open(req, timeout=60) as r:
                body = r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            if e.code in (301, 302, 307, 308) and e.headers.get("Location"):
                # A log's blob URL is signed: it gets no token.
                with urllib.request.urlopen(e.headers["Location"], timeout=120) as r:
                    body = r.read().decode("utf-8", "replace")
            else:
                raise
        return body if raw else json.loads(body)

    def post(self, path, payload):
        if self.fixtures is not None:
            self.fixtures.setdefault("__posted__", []).append([path, payload])
            return {}
        req = urllib.request.Request(self.root + path, data=json.dumps(payload).encode(), method="POST",
                                     headers={"Authorization": f"Bearer {self.token}", "Accept": "application/vnd.github+json"})
        with urllib.request.urlopen(req, timeout=60) as r:
            return json.loads(r.read() or b"{}")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None


ISSUE_TITLE = "ci: affected-package selection missed a failing test"


# The job that runs the unit suite (its name prefix). CUSTOMIZE through
# --unit-job when a repository runs make coverage in a job of its own.
UNIT_JOB = "Devcontainer image ["


def pr_selection(api, repo, pr, before):
    """The newest green pull_request run of a PR before `before`: its scope."""
    p = api.get(f"/repos/{repo}/pulls/{pr}")
    head = p["head"]["sha"]
    runs = api.get(f"/repos/{repo}/actions/workflows/ci.yml/runs?event=pull_request&head_sha={head}&status=success&per_page=20")
    for run in sorted(runs.get("workflow_runs", []), key=lambda r: r["created_at"], reverse=True):
        if run["created_at"] > before:
            continue
        jobs = api.get(f"/repos/{repo}/actions/runs/{run['id']}/jobs?per_page=100")["jobs"]
        img = [j for j in jobs if j["name"].startswith(UNIT_JOB)]
        if not img:
            continue
        anns = api.get(f"/repos/{repo}/check-runs/{img[0]['id']}/annotations?per_page=100")
        for a in anns:
            if a.get("title") == "ci-scope":
                s, d = selection_of(a.get("message", ""))
                return (pr, s, d)
        return (pr, False, None)   # a run before v1.86.0: it tested everything
    return (pr, False, None)       # no run found: never blame the selection


def run_failures(api, repo, run_id):
    """Packages the Devcontainer image job of one run reported failed."""
    failed = set()
    jobs = api.get(f"/repos/{repo}/actions/runs/{run_id}/jobs?per_page=100")["jobs"]
    for j in jobs:
        if j["name"].startswith(UNIT_JOB) and j.get("conclusion") == "failure":
            failed |= failed_packages(api.get(f"/repos/{repo}/actions/jobs/{j['id']}/logs", raw=True))
    return failed


def audit(api, repo, module, since, nightly_log=None, run_id=None):
    """[(source, failed import path, PRs)] for every miss."""
    found = []
    runs = api.get(f"/repos/{repo}/actions/workflows/ci.yml/runs?event=merge_group&status=failure&created=%3E%3D{since}&per_page=100")
    for run in runs.get("workflow_runs", []):
        failed = run_failures(api, repo, run["id"])
        if not failed:
            continue
        cmp = api.get(f"/repos/{repo}/compare/main...{run['head_sha']}")
        prs = sorted({int(m.group(1)) for c in cmp.get("commits", [])
                      for m in [PR_IN_MSG.search(c["commit"]["message"].splitlines()[0])] if m})
        sels = [pr_selection(api, repo, pr, run["created_at"]) for pr in prs]
        if not sels:
            continue
        for ip in misses(failed, sels, module):
            found.append((f"merge_group run {run['id']}", ip, prs))
    if nightly_log is not None or run_id:
        failed = failed_packages(nightly_log) if nightly_log is not None else run_failures(api, repo, run_id)
        if failed:
            merged = api.get(f"/repos/{repo}/pulls?state=closed&sort=updated&direction=desc&per_page=100")
            prs = [p["number"] for p in merged if p.get("merged_at") and p["merged_at"] >= since]
            sels = [pr_selection(api, repo, pr, "9999") for pr in prs]
            for ip in misses(failed, sels, module) if sels else []:
                found.append(("the nightly full run", ip, prs))
    return found


def cmd_audit(args):
    global UNIT_JOB
    if args.unit_job:
        UNIT_JOB = args.unit_job
    fixtures = None
    if args.fixtures:
        with open(args.fixtures, encoding="utf-8") as fh:
            fixtures = json.load(fh)
    api = Api(os.environ.get("GITHUB_API_URL", "https://api.github.com"),
              os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN", ""), fixtures)
    log = None
    if args.nightly_log:
        with open(args.nightly_log, encoding="utf-8", errors="replace") as fh:
            log = fh.read()
    try:
        found = audit(api, args.repo, args.module, args.since, log, args.run_id)
    except Exception as e:
        print(f"::error::the selection audit could not read the API: {type(e).__name__}: {e}")
        return 2
    if not found:
        print("selection audit: no failed test outside a pull request's selection")
        return 0
    lines = [f"- `{ip}` failed in {src}; not selected by the pull request run(s) of " +
             ", ".join(f"#{p}" for p in prs) for src, ip, prs in found]
    body = ("The full suite failed in a package that the affected-package selection of the "
            "changes under test did not select (ci-template v1.86.0, ci-affected.py audit). "
            "Each line is a selection miss or a flaky test: rerun the package at the pull "
            "request's head; a miss is a selector defect (template) or an undeclared "
            "dependency (a file read at run time: add it to CI_AFFECTED_ALL_PATTERN).\n\n" + "\n".join(lines))
    for l in lines:
        print(l)
    if args.dry_run:
        return 0
    try:
        q = api.get(f"/repos/{args.repo}/issues?state=open&labels=ci&per_page=100")
        same = [i for i in q if i.get("title") == ISSUE_TITLE and "pull_request" not in i]
        if same:
            api.post(f"/repos/{args.repo}/issues/{same[0]['number']}/comments", {"body": body})
        else:
            api.post(f"/repos/{args.repo}/issues", {"title": ISSUE_TITLE, "body": body, "labels": ["ci", "main-fix"]})
    except Exception as e:
        print(f"::error::the selection audit could not file its issue: {type(e).__name__}: {e}")
        return 2
    return 0


def main(argv):
    ap = argparse.ArgumentParser(prog="ci-affected.py")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("select", "contract"):
        s = sub.add_parser(name)
        s.add_argument("--image", default="")
        s.add_argument("--workdir", default=".")
        s.add_argument("--golist-cmd", default="")
        s.add_argument("--golist-timeout", type=int, default=900)
        if name == "select":
            s.add_argument("--event", required=True)
            s.add_argument("--changed-file", default="")
            s.add_argument("--makefile-var", default="")
            s.add_argument("--output", default="")
    a = sub.add_parser("audit")
    a.add_argument("--repo", required=True)
    a.add_argument("--module", required=True)
    a.add_argument("--since", required=True)
    a.add_argument("--nightly-log", default="")
    a.add_argument("--run-id", default="", help="this nightly run: its full suite's failures")
    a.add_argument("--unit-job", default="", help="the unit job's name prefix (default: Devcontainer image [)")
    a.add_argument("--fixtures", default="")
    a.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)
    return {"select": cmd_select, "contract": cmd_contract, "audit": cmd_audit}[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
