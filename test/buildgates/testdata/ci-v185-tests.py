"""ci.yml v1.85.0 and ci-image-cache.sh v6: an image is built at most once per
run, and normally not at all.

Tenant Agent order, rulings 1894 and 1901. Pure Python and bash with stub
make, docker and curl: no daemon, no network. Steps are read out of ci.yml
and run under bash with their inputs set.

  T1  preflight resolves the toolchain image once, read-only (packages: read),
      and exports toolchain_ref and toolchain_hit.
  T2  a hit builds nothing: the toolchain job runs only on toolchain_hit
      false, and every consumer's build step runs only when its pull step
      missed; the pull with the resolved IMAGE_REF pulls by digest, with no
      lookup and no build.
  T3  a miss builds exactly once: the toolchain job builds once and hands
      the image over as an artifact with its id; every consumer (lint, image,
      lint-gates, integration-image, publish-integration-image) needs the
      toolchain job and takes IMAGE_REF, IMAGE_TAR and IMAGE_ID; a consumer
      that cannot take a handed-over image fails and never builds (its build
      step run against a stub make); a loaded image with another id fails.
  T4  the read path tries main's tag for the content hash: `<hash>-main`,
      with <hash> from `make -s toolchain-hash` when the Makefile defines it
      (trusted-firmware's `<hash>-pr` local tag reads `<hash>-main`, never
      `<hash>-pr-main`), else the local tag's tag.
  T5  no fork pull request, pull request or merge_group run pushes: publish
      refuses every event but a push or dispatch on main; packages: write is
      on publish-integration-image alone in ci.yml, and its if: admits a push
      or dispatch on main only; the toolchain job has no packages permission.
  T6  the integration family follows the same rules: resolve `ci-it:<hash>-
      main` read-only, build once in integration-image, hand it to
      integration and soak (with the package index sum the build hashed),
      which need it; the image job no longer builds or leases it.
  T7  CI Gate still requires every job: its needs are every job but itself,
      failure-issue and the two publish jobs, each with a check line; a
      skipped toolchain job passes (`once`), a failed one fails, and a
      skipped integration-image job fails on a code run.
  C1  the hosted Go cache (ruling 1906): restored in every event class with
      actions/cache/restore, saved with actions/cache/save only on main (a
      push or a schedule), keyed on the job class, the toolchain hash, go.sum
      and the build tags, with fallbacks; a pull request run never writes
      main's key; the directory is bound into the toolchain container
      (GOCACHE, GOLANGCI_LINT_CACHE, GOMODCACHE on a bridge stage).
  C2  trust classes: CI_CACHE_CLASS is `main` (push, schedule), `mq`
      (merge_group) or `pr`; in-toolchain-image.sh v7 mounts only its own
      class writable, and seeds an empty pr or mq volume from main's
      read-only; a merge_group run never mounts a pr volume, so it never
      restores what a pull request wrote.
  C3  a held local tag: a pr job may use it; a main or mq job uses it only
      when main's published digest is that image, and otherwise untags it
      and pulls or builds.
  C4  pool runners: each docker job scopes GOCACHE, GOMODCACHE and
      CI_HOST_CACHE to $CI_HOST_CACHE/<class>/. v1.85.3, the host contract:
      a class directory the runner mounts read-only (main/ and mq/ on a pr
      pool) is never written and never fails the job: the job writes a
      job-local directory and says so in one ::notice:: line; a pr job never
      sees main/, and no job changes GOPROXY (an image build inherits it); only
      a class outside pr, mq and main fails.

Run: python3 -I testdata/ci-v185-tests.py [ci.yml]  (from test/buildgates)
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
TOP = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))   # LOCAL (go-quicraft): test/buildgates/testdata
CI_PATH = sys.argv[1] if len(sys.argv) > 1 else os.path.join(TOP, ".github", "workflows", "ci.yml")
CACHE = os.path.join(TOP, "scripts", "ci-image-cache.sh")
TEXT = open(CI_PATH).read()
FAILS = []
DIGEST = "sha256:" + "a" * 64


def check(cond, msg):
    print(("ok   " if cond else "FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


def job_block(name):
    i = TEXT.find("\n  " + name + ":\n")
    if i < 0:
        return ""
    m = re.compile(r"\n  [a-z][\w-]*:\n").search(TEXT, i + 1)
    return TEXT[i:m.start() if m else len(TEXT)]


def job_if(name):
    m = re.search(r"\n    if: \$\{\{(.*)\}\}", job_block(name))
    return m.group(1) if m else ""


def step(block, name):
    """The step's text, from its `- name:` to the next step."""
    i = block.find("\n      - name: " + name + "\n")
    if i < 0:
        return ""
    m = re.compile(r"\n      - (?:name|uses|if): ").search(block, i + 1)
    return block[i:m.start() if m else len(block)]


def step_script(block, name):
    m = re.search(r"\n      - name: " + re.escape(name) + r"\n(?:        [^\n]*\n)*?        run: \|\n((?:          [^\n]*\n|\n)*)", block)
    if not m:
        return ""
    return "\n".join(line[10:] for line in m.group(1).splitlines()) + "\n"


def jobs():
    j = TEXT.index("\njobs:\n")
    return re.findall(r"\n  ([a-z][\w-]*):\n", TEXT[j:])


# ---- stubs ------------------------------------------------------------------
MAKE = r"""#!/bin/bash
echo "make $*" >> "$STUB_DIR/log"
case "$*" in
"-s toolchain-image") echo "$TC_LOCAL"; exit 0 ;;
"-s toolchain-hash") echo "$TC_HASH"; exit 0 ;;
"-s it-image") echo "$IT_LOCAL"; exit 0 ;;
esac
case "$1" in docker-build*) echo "BUILD $*" >> "$STUB_DIR/log" ;; esac
exit 0
"""
DOCKER = r"""#!/bin/bash
echo "docker $*" >> "$STUB_DIR/log"
st=$STUB_DIR/daemon; mkdir -p "$st"
key() { printf '%s' "$1" | tr '/:@' '___'; }
case "$1" in
image)
  if [ "$2" = inspect ]; then
    t=${@: -1}; [ -f "$st/$(key "$t")" ] || exit 1
    cat "$st/$(key "$t")"; exit 0
  fi
  exit 0 ;;
load) f=${@: -1}; read -r t id < "$f"; echo "$id" > "$st/$(key "$t")"; exit 0 ;;
save) o=$3; t=$4; printf '%s %s\n' "$t" "$(cat "$st/$(key "$t")")" > "$o"; exit 0 ;;
pull) t=${@: -1}; echo "sha256:pulled" > "$st/$(key "$t")"; exit 0 ;;
tag) cp "$st/$(key "$2")" "$st/$(key "$3")"; exit 0 ;;
login) cat >/dev/null; exit 0 ;;
manifest) exit 1 ;;
esac
exit 0
"""
CURL = r"""#!/bin/bash
cat >/dev/null
echo "curl $*" >> "$STUB_DIR/log"
case "$*" in
*ghcr.io/token*) echo '{"token":"T"}'; exit 0 ;;
*/manifests/*)
  for a in "$@"; do case $a in https://*) u=$a ;; esac; done
  if [ -n "${STUB_HAVE:-}" ] && [ "${u##*/manifests/}" = "$STUB_HAVE" ]; then
    printf 'HTTP/2 200\r\ndocker-content-digest: %s\r\n\r\n' "$STUB_DIGEST"; exit 0
  fi
  exit 22 ;;
esac
exit 0
"""


def sandbox(d, toolchain_hash_target=False):
    repo = os.path.join(d, "repo")
    os.makedirs(os.path.join(repo, "scripts"))
    os.makedirs(os.path.join(d, "bin"))
    shutil.copy(CACHE, os.path.join(repo, "scripts", "ci-image-cache.sh"))
    for name, body in (("make", MAKE), ("docker", DOCKER), ("curl", CURL)):
        p = os.path.join(d, "bin", name)
        with open(p, "w") as f:
            f.write(body)
        os.chmod(p, 0o755)
    for name in ("in-toolchain-image.sh", "ci-image-history.sh"):
        p = os.path.join(repo, "scripts", name)
        with open(p, "w") as f:
            f.write('#!/bin/sh\necho "%s $*" >> "$STUB_DIR/log"\n' % name)
        os.chmod(p, 0o755)
    with open(os.path.join(repo, "Makefile"), "w") as f:
        f.write("toolchain-image:\n\t@echo x\n" + ("toolchain-hash:\n\t@echo h\n" if toolchain_hash_target else ""))
    env = {"PATH": os.path.join(d, "bin") + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
           "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "HOME": d}
    subprocess.run(["git", "init", "-q", repo], check=True, env=env)
    subprocess.run(["git", "-C", repo, "add", "-A"], check=True, env=env)
    return repo


def run_cache(args, toolchain_hash_target=False, held=(), **kw):
    with tempfile.TemporaryDirectory() as d:
        repo = sandbox(d, toolchain_hash_target)
        os.makedirs(os.path.join(d, "daemon"))
        for tag, iid in held:
            with open(os.path.join(d, "daemon", tag.replace("/", "_").replace(":", "_").replace("@", "_")), "w") as f:
                f.write(iid + "\n")
        env = {"PATH": os.path.join(d, "bin") + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
               "STUB_DIR": d, "GITHUB_SERVER_URL": "https://github.com", "GITHUB_REPOSITORY": "Org/Repo",
               "TC_LOCAL": "repo-toolchain:abc", "TC_HASH": "abc",
               "GHCR_TOKEN": "<stub>",
               "IT_LOCAL": "repo-ci-it:def", "STUB_DIGEST": DIGEST,
               "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", "HOME": d}
        tar = kw.pop("TAR_CONTENT", None)
        if tar is not None:
            with open(os.path.join(d, "img.tar"), "w") as f:
                f.write(tar)
            env["IMAGE_TAR"] = os.path.join(d, "img.tar")
        env.update(kw)
        r = subprocess.run(["bash", "scripts/ci-image-cache.sh", *args], cwd=repo, env=env, capture_output=True, text=True)
        log = open(os.path.join(d, "log")).read().splitlines() if os.path.exists(os.path.join(d, "log")) else []
        return r.returncode, r.stdout, r.stderr, log


def builds(log):
    return [l for l in log if l.startswith("BUILD ")]


# ---- T1 preflight resolves once ---------------------------------------------
pre = job_block("preflight")
res = step(pre, "Resolve the toolchain image once (v1.85.0)")
check("packages: read" in re.search(r"    permissions:\n((?:      .*\n)+)", pre).group(1),
      "T1 preflight reads packages (read-only)")
check("toolchain_ref: ${{ steps.toolchain.outputs.ref }}" in pre and "toolchain_hit: ${{ steps.toolchain.outputs.hit }}" in pre,
      "T1 preflight exports toolchain_ref and toolchain_hit")
check("scripts/ci-image-cache.sh resolve toolchain" in res and "steps.guard.outputs.verdict == 'run'" in res
      and "GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}" in res, "T1 the resolve step runs once, on a run verdict, with the job token")
rc, out, err, log = run_cache(["resolve", "toolchain"], STUB_HAVE="abc-main")
check(rc == 0 and out.strip() == f"ghcr.io/org/repo/toolchain@{DIGEST}" and not [l for l in log if l.startswith("docker")],
      f"T1 resolve prints main's digest reference and needs no daemon ({rc}, {out!r}, {log})")
rc, out, err, log = run_cache(["resolve", "toolchain"])
check(rc == 1 and out == "", f"T1 resolve exits 1 on a miss ({rc}, {out!r})")

# ---- T2 a hit builds nothing ------------------------------------------------
tc_if = job_if("toolchain")
check("needs.preflight.outputs.toolchain_hit == 'false'" in tc_if, "T2 the toolchain job runs only on a miss")
for name in ("lint", "image", "lint-gates"):
    b = job_block(name)
    m = re.search(r"\n      - name: Build the toolchain image\n        if: \$\{\{ (.*?) \}\}", b)
    check(m is not None and "steps.tcache.outputs.hit != 'true'" in m.group(1), f"T2 {name} builds no toolchain image on a hit")
rc, out, err, log = run_cache(["pull"], IMAGE_REF=f"ghcr.io/org/repo/toolchain@{DIGEST}")
check(rc == 0 and f"docker pull -q ghcr.io/org/repo/toolchain@{DIGEST}" in log
      and not [l for l in log if l.startswith("curl")] and not builds(log),
      f"T2 pull with the resolved reference pulls by digest, looks nothing up and builds nothing ({rc}, {log})")
rc, out, err, log = run_cache(["pull"], IMAGE_REF="ghcr.io/other/repo/toolchain@" + DIGEST)
check(rc != 0 and not [l for l in log if l.startswith("docker pull")], "T2 a reference to another repository's image is refused")

# ---- T3 a miss builds exactly once ------------------------------------------
tc = job_block("toolchain")
check(tc.count("make docker-build-toolchain") == 1 and "scripts/ci-image-cache.sh save toolchain" in tc
      and "actions/upload-artifact@" in tc and "retention-days: 1" in tc and "if-no-files-found: error" in tc,
      "T3 the toolchain job builds once and uploads the image with its id")
check("runs-on: ubuntu-latest" in tc and "!contains(needs.preflight.outputs.runner_docker, 'self-hosted')" in tc_if,
      "T3 the toolchain job is GitHub-hosted and skips when the image jobs run on a pool (ruling 862)")
for name in ("lint", "image", "lint-gates", "integration-image", "publish-integration-image"):
    b = job_block(name)
    needs = re.search(r"\n    needs: \[([^\]]*)\]", b)
    check(needs is not None and "toolchain" in [n.strip() for n in needs.group(1).split(",")], f"T3 {name} needs the toolchain job")
    check("IMAGE_REF: ${{ needs.preflight.outputs.toolchain_ref }}" in b and "IMAGE_ID: ${{ needs.toolchain.outputs.id }}" in b
          and "handoff-toolchain/toolchain.tar" in b and "name: ${{ needs.toolchain.outputs.artifact }}" in b,
          f"T3 {name} takes the resolved digest or the run's one build")
for name in ("lint", "image", "lint-gates"):
    i = job_if(name)
    check("!cancelled()" in i and "needs.preflight.result == 'success'" in i and "needs.toolchain.result" in i,
          f"T3 {name} waits for the toolchain job and still runs when it skipped on a hit")
# Each consumer's build step, against a stub make: a handed-over image it
# could not take fails the step before any build.
for name, sname in (("lint", "Build the toolchain image"), ("image", "Build the toolchain image"),
                    ("lint-gates", "Build the toolchain image")):
    script = step_script(job_block(name), sname)
    with tempfile.TemporaryDirectory() as d:
        sandbox(d)
        env = {"PATH": os.path.join(d, "bin") + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"), "STUB_DIR": d,
               "RUNNER_TEMP": d, "GITHUB_ENV": os.path.join(d, "env"), "HANDED_OVER": "toolchain-image-1",
               "RUNNER_ENVIRONMENT": "github-hosted", "TC_LOCAL": "repo-toolchain:abc"}
        r = subprocess.run(["bash", "-e", "-c", script], env=env, capture_output=True, text=True)
        log = open(os.path.join(d, "log")).read() if os.path.exists(os.path.join(d, "log")) else ""
        check(r.returncode != 0 and "BUILD" not in log and "no job builds a second copy" in r.stdout,
              f"T3 {name}: a hosted job that could not take the handed-over image fails and builds nothing")
        env["RUNNER_ENVIRONMENT"] = "self-hosted"
        r = subprocess.run(["bash", "-e", "-c", script], env=env, capture_output=True, text=True)
        log = open(os.path.join(d, "log")).read()
        check(r.returncode == 0 and log.count("BUILD docker-build-toolchain") == 1,
              f"T3 {name}: a pool job builds from its host's cache (ruling 862), once")
rc, out, err, log = run_cache(["pull"], TAR_CONTENT="repo-toolchain:abc sha256:built\n", IMAGE_ID="sha256:built")
check(rc == 0 and not builds(log) and not [l for l in log if l.startswith("curl")],
      f"T3 a consumer loads the run's one build and builds nothing ({rc}, {err})")
rc, out, err, log = run_cache(["pull"], TAR_CONTENT="repo-toolchain:abc sha256:other\n", IMAGE_ID="sha256:built")
check(rc != 0 and "not the builder's" in err, f"T3 an image with another id is refused ({rc}, {err})")
rc, out, err, log = run_cache(["pull"], IMAGE_TAR="/nonexistent/img.tar", IMAGE_ID="sha256:built")
check(rc != 0 and not builds(log), "T3 a missing handover fails and never builds")
rc, out, err, log = run_cache(["save", "toolchain", "/dev/null"], held=[("repo-toolchain:abc", "sha256:built")])
check(rc == 0 and out.strip() == "sha256:built", f"T3 save prints the image id ({rc}, {out!r}, {err})")

# ---- T4 the read path tries main's tag for the content hash -----------------
rc, out, err, log = run_cache(["resolve", "toolchain"], toolchain_hash_target=True, TC_LOCAL="repo-toolchain:abc-pr",
                              STUB_HAVE="abc-main")
urls = [l for l in log if "/manifests/" in l]
check(rc == 0 and urls and all("/manifests/abc-main" in u for u in urls) and not any("abc-pr-main" in u for u in urls),
      f"T4 with a toolchain-hash target, a class-suffixed local tag reads <hash>-main ({rc}, {urls})")
rc, out, err, log = run_cache(["pull"], toolchain_hash_target=True, TC_LOCAL="repo-toolchain:abc-pr", STUB_HAVE="abc-main")
check(rc == 0 and any(l.startswith("docker tag ghcr.io/org/repo/toolchain@") and l.endswith(" repo-toolchain:abc-pr") for l in log),
      f"T4 the pulled image takes the job's own local tag ({rc}, {log})")
rc, out, err, log = run_cache(["resolve", "toolchain"], STUB_HAVE="abc-main")
check(rc == 0 and any("/manifests/abc-main" in l for l in log), "T4 without the target, the local tag's tag plus -main")
for event in ("pull_request", "merge_group", "push", "schedule"):
    rc, out, err, log = run_cache(["resolve", "toolchain"], STUB_HAVE="abc-main", GITHUB_EVENT_NAME=event)
    check(rc == 0, f"T4 a {event} run reads main's tag")

# ---- T5 no pull request or merge_group run pushes ---------------------------
for event, ref in (("pull_request", "refs/pull/7/merge"), ("pull_request_target", "refs/heads/main"),
                   ("merge_group", "refs/heads/gh-readonly-queue/main/pr-7"), ("schedule", "refs/heads/main"),
                   ("push", "refs/heads/feature")):
    for fam in ("toolchain", "it"):
        rc, out, err, log = run_cache(["publish", fam], GITHUB_EVENT_NAME=event, GITHUB_REF=ref,
                                      held=[("repo-ci-it:def", "sha256:it")])
        check(rc != 0 and not [l for l in log if l.startswith("docker push") or l.startswith("docker login")],
              f"T5 publish {fam} refuses a {event} on {ref}")
rc, out, err, log = run_cache(["publish", "it"], GITHUB_EVENT_NAME="push", GITHUB_REF="refs/heads/main",
                              held=[("repo-ci-it:def", "sha256:it"), ("repo-toolchain:abc", "sha256:tc")])
pushes = [l for l in log if l.startswith("docker push")]
check(rc == 0 and pushes == ["docker push -q ghcr.io/org/repo/ci-it:def-main"] and not builds(log)
      and any(l.startswith("in-toolchain-image.sh repo-toolchain:abc trivy image") for l in log)
      and log.index(next(l for l in log if l.startswith("ci-image-history.sh"))) < log.index(pushes[0]),
      f"T5 a push to main publishes the run's integration build once, scanned and checked first, never rebuilt ({rc}, {err})")
code = "\n".join(l for l in TEXT.splitlines() if not l.lstrip().startswith("#"))
check(code.count("packages: write") == 1 and "packages: write" in job_block("publish-integration-image"),
      "T5 packages: write is on publish-integration-image alone")
pi = job_if("publish-integration-image")
check("github.ref == 'refs/heads/main'" in pi and "(github.event_name == 'push' || github.event_name == 'workflow_dispatch')" in pi
      and "pull_request" not in pi and "merge_group" not in pi, "T5 publish-integration-image runs on a push or dispatch on main only")
check("packages" not in re.search(r"    permissions:\n((?:      .*\n)+)", tc).group(1), "T5 the toolchain job has no packages permission")

# ---- T6 the integration family ----------------------------------------------
ii = job_block("integration-image")
check("scripts/ci-image-cache.sh resolve it" in ii and ii.count("make docker-build ") == 1
      and "scripts/ci-image-cache.sh save it" in ii and "apk_index_sum: ${{ steps.index.outputs.apk_index_sum }}" in ii,
      "T6 integration-image resolves main's tag, builds once on a miss and hands the image and its index sum over")
rc, out, err, log = run_cache(["resolve", "it"], STUB_HAVE="def-main")
check(rc == 0 and out.strip() == f"ghcr.io/org/repo/ci-it@{DIGEST}", f"T6 resolve it reads ci-it:<hash>-main ({out!r})")
for name in ("integration", "soak"):
    b = job_block(name)
    # LOCAL (go-quicraft): soak also needs integration, whose legs it follows.
    m = re.search(r"\n    needs: \[([^\]\n]*)\]", b)
    needs = [n.strip() for n in m.group(1).split(",")] if m else []
    check("preflight" in needs and "integration-image" in needs, f"T6 {name} needs preflight and integration-image: {needs}")
    take = step_script(b, "Take the run's integration image (v1.85.0)")
    check("scripts/ci-image-cache.sh pull it" in take and "exit 1" in take, f"T6 {name} takes the run's image and fails if it cannot")
    check("SUM: ${{ needs.integration-image.outputs.apk_index_sum }}" in b and "scripts/apk-index-sum.sh" not in b,
          f"T6 {name} names the image with the producer's package index sum")
img = job_block("image")
check("it-image" not in img and "IT_LEASE" not in img and "make docker-build " not in img and "apk-index-sum.sh" not in img,
      "T6 the image job no longer builds, names or leases the integration image")
iif = job_if("integration-image")
# LOCAL (go-quicraft): only the full tier reads the integration image
# (integration, soak), so integration-image runs on the full tier, under
# integration's terms; a PR-tier run builds none, as the image job did not.
for cond in ("needs.preflight.outputs.verdict == 'run'", "needs.preflight.outputs.docs_only != 'true'",
             "contains(github.event.pull_request.labels.*.name, 'ci:full')", "!github.event.pull_request.draft"):
    check(cond in iif, f"T6 integration-image runs wherever integration runs: {cond}")
check("contains(needs.preflight.outputs.mq_skip, ',integration-image,') && contains(needs.preflight.outputs.mq_skip, ',integration,')" in iif,
      "T6 a queue run skips integration-image only when both it and integration were proven")
check("integration-image=Integration image [" in pre, "T6 integration-image is in MQ_PROOF_JOBS")
rc, out, err, log = run_cache(["pull", "it"], TAR_CONTENT="repo-ci-it:def sha256:itb\n", IMAGE_ID="sha256:itb")
check(rc == 0 and not builds(log), "T6 integration loads the run's one integration build")

# ---- T7 CI Gate requires every job ------------------------------------------
gate = job_block("ci-gate")
gneeds = [n.strip() for n in re.search(r"\n    needs: \[([^\]]*)\]", gate).group(1).split(",")]
want = [j for j in jobs() if j not in ("ci-gate", "failure-issue", "publish-images", "publish-integration-image")]
check(sorted(gneeds) == sorted(want), f"T7 CI Gate needs every job: {sorted(set(want) ^ set(gneeds))}")
for n in gneeds:
    check(re.search(r'\n          check ' + re.escape(n) + r' +"\$\{\{ needs\.' + re.escape(n) + r'\.result \}\}"', gate) is not None,
          f"T7 CI Gate checks {n}")
fneeds = re.search(r"\n  failure-issue:\n(?:    .*\n)*?    needs: \[([^\]]*)\]", TEXT)
check(fneeds is not None and sorted(n.strip() for n in fneeds.group(1).split(",")) == sorted(j for j in jobs() if j != "failure-issue"),
      "T7 failure-issue needs every job")
GATE = step_script(gate, "Fail closed on any non-success")


def run_gate(results, event="pull_request", **kw):
    s = re.sub(r"\$\{\{ needs\.([\w-]+)\.result \}\}", lambda m: results.get(m.group(1), "success"), GATE)
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "FULL_TIER": "true", "NIGHTLY": "false",
           "DRAFT": "false", "SCHEDULE": "false", "SCHEDULE_GUARD": "run", "PROOF": "", "DOCS_ONLY": "false",
           "LINT_GATES_SEL": "true", "INTEGRATION_SEL": "true", "CODE_SEL": "true",
           "PULL": "true" if event == "pull_request" else "false",
           "DIFF_EVENT": "true" if event in ("pull_request", "merge_group") else "false",
           "QUEUE": "true" if event == "merge_group" else "false", "MQ_SKIP": "", "MQ_PROOF": ""}
    env.update(kw)
    r = subprocess.run(["bash", "-e", "-c", s], env=env, capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


base = {"soak": "skipped"}
rc, log = run_gate(dict(base, toolchain="skipped"), "merge_group")
check(rc == 0 and "SKIP toolchain" in log, "T7 a skipped toolchain job (a hit) passes")
rc, log = run_gate(dict(base, toolchain="failure"), "merge_group")
check(rc != 0 and "FAIL toolchain (failure)" in log, "T7 a failed toolchain job fails the gate")
rc, log = run_gate(dict(base, **{"integration-image": "skipped"}), "merge_group")
check(rc != 0 and "FAIL integration-image (skipped)" in log, "T7 a skipped integration-image job fails a code run")
rc, log = run_gate(dict(base, **{"integration-image": "skipped"}), "merge_group", MQ_SKIP=",integration-image,integration,", MQ_PROOF="42")
check(rc == 0 and "SKIP integration-image (tree tested by pull_request run 42)" in log, "T7 a proven integration-image job passes in the queue")

# ---- C1 the hosted Go cache -------------------------------------------------
check("uses: actions/cache@" not in TEXT, "C1 no combined actions/cache step (it would save on every event)")
saves = [m for m in re.finditer(r"\n      - name: Save the hosted Go cache \(v1\.85\.0\)\n        if: \$\{\{ (.*?) \}\}\n        uses: actions/cache/save@", TEXT)]
# LOCAL (go-quicraft): one save step per Go job class: lint, unit (image),
# race (the unit shards), netfault, suites (toolchain-suites), fuzz
# (fuzz-seeds), cross (cross-arch), dragonboat (contrib-dragonboat) and fips.
check(len(saves) == TEXT.count("actions/cache/save@") == 9, f"C1 nine save steps (lint, unit, race, netfault, suites, fuzz, cross, dragonboat, fips): {len(saves)}")
for m in saves:
    c = m.group(1)
    check("github.ref == 'refs/heads/main' && (github.event_name == 'push' || github.event_name == 'schedule')" in c
          and "pull_request" not in c and "merge_group" not in c, "C1 a save runs on main only (push or schedule)")
for name, klass in (("lint", "lint"), ("image", "unit"), ("lint-gates", "lint")):
    b = job_block(name)
    check(f"GO_CACHE_JOB: {klass}" in b and "actions/cache/restore@" in b
          and "key: ${{ steps.gocache.outputs.prefix }}${{ hashFiles('**/go.sum') }}-${{ steps.gocache.outputs.tags }}" in b
          and "${{ steps.gocache.outputs.class }}" in b and "runner.environment == 'github-hosted'" in b,
          f"C1 {name} restores class {klass} keyed on the toolchain hash, go.sum and tags, with fallbacks, hosted only")
check("Save the hosted Go cache" not in job_block("lint-gates"), "C1 lint-gates restores the lint entry and never saves")
check("CI_GO_CACHE_MAX_MB" in job_block("image") and "-newermt" in job_block("image"), "C1 the entry is bounded before the save")
INTC = os.path.join(TOP, "scripts", "in-toolchain-image.sh")
DOCKER_RUN = r"""#!/bin/bash
echo "docker $*" >> "$STUB_DIR/log"
case "$1" in cp) cat >/dev/null ;; esac
exit 0
"""


def run_intc(network="none", **kw):
    with tempfile.TemporaryDirectory() as d:
        os.makedirs(os.path.join(d, "bin"))
        os.makedirs(os.path.join(d, "src"))
        with open(os.path.join(d, "bin", "docker"), "w") as f:
            f.write(DOCKER_RUN)
        os.chmod(os.path.join(d, "bin", "docker"), 0o755)
        env = {"PATH": os.path.join(d, "bin") + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"), "STUB_DIR": d,
               "CI_STACK_PREFIX": "r-ci-", "IN_IMAGE_NETWORK": network, "IN_IMAGE_CPUS": "2", "IN_IMAGE_MEMORY": "4g"}
        env.update({k: v.replace("@TMP@", d) for k, v in kw.items()})
        r = subprocess.run(["bash", INTC, "img:1", "true"], cwd=os.path.join(d, "src"), env=env, capture_output=True, text=True)
        log = open(os.path.join(d, "log")).read().splitlines() if os.path.exists(os.path.join(d, "log")) else []
        return r.returncode, log, r.stderr, d


rc, log, err, d = run_intc("bridge", CI_GO_CACHE_DIR="@TMP@/go-cache", CI_CACHE_CLASS="pr")
create = next((l for l in log if l.startswith("docker create")), "")
check(rc == 0 and f"-v {d}/go-cache/gobuild:/cache/gobuild --env GOCACHE=/cache/gobuild" in create
      and f"-v {d}/go-cache/golangci:/cache/golangci" in create and f"-v {d}/go-cache/gomod:/cache/gomod" in create
      and "GOMODCACHE=/cache/gomod" in create and "cache-pr-" not in create,
      f"C1 the hosted cache directory is bound into the toolchain container ({rc}, {err})")
rc, log, err, d = run_intc("none", CI_GO_CACHE_DIR="@TMP@/go-cache")
create = next((l for l in log if l.startswith("docker create")), "")
check(rc == 0 and "/cache/gomod" not in create, "C1 a no-network stage keeps the image's own module cache")

# ---- C2 trust classes -------------------------------------------------------
CLASS = "CI_CACHE_CLASS: ${{ (github.event_name == 'push' || github.event_name == 'schedule') && 'main' || github.event_name == 'merge_group' && 'mq' || 'pr' }}"
for name in ("lint", "image", "lint-gates", "integration-image", "integration", "soak"):
    check(CLASS in job_block(name), f"C2 {name} takes the three-class CI_CACHE_CLASS")
check(code.count("CI_CACHE_CLASS: ") == code.count(CLASS), "C2 no job keeps the two-class expression")
for klass in ("main", "mq", "pr"):
    rc, log, err, d = run_intc("bridge", CI_CACHE_CLASS=klass)
    mounts = " ".join(l for l in log if l.startswith("docker run") or l.startswith("docker create"))
    vols = re.findall(r"-v (r-ci-cache-[a-z]+-[a-z]+):(\S+)", mounts)
    writable = {v for v, t in vols if not t.endswith(":ro")}
    readonly = {v for v, t in vols if t.endswith(":ro")}
    check(rc == 0 and writable and all(v.startswith(f"r-ci-cache-{klass}-") for v in writable),
          f"C2 a {klass} stage writes only its own class's volumes: {sorted(writable)}")
    if klass == "main":
        check(not readonly, "C2 a main stage mounts no other class")
    else:
        check(readonly and all(v.startswith("r-ci-cache-main-") for v in readonly),
              f"C2 a {klass} stage reads main's volumes read-only, never another class: {sorted(readonly)}")
    check(not any("r-ci-cache-pr-" in v for v, _ in vols) or klass == "pr", f"C2 a {klass} stage never mounts a pr volume")
rc, log, err, d = run_intc(CI_CACHE_CLASS="other")
check(rc != 0, "C2 an unknown class is refused")
check(CLASS.index("'main'") < CLASS.index("merge_group") < CLASS.index("'mq'") < CLASS.index("'pr'"),
      "C2 push and schedule are main, merge_group is mq, every other event pr")

# ---- C3 the local-tag shortcut ----------------------------------------------
HELD = [("repo-toolchain:abc", "sha256:pr-built")]
rc, out, err, log = run_cache(["pull"], held=HELD, CI_CACHE_CLASS="pr")
check(rc == 0 and not [l for l in log if l.startswith("docker pull") or l.startswith("curl")], "C3 a pr job uses a held tag")
for klass in ("mq", "main"):
    rc, out, err, log = run_cache(["pull"], held=HELD, CI_CACHE_CLASS=klass)
    check(rc == 1 and "docker image rm repo-toolchain:abc" in log, f"C3 a {klass} job untags a held tag main did not publish, and builds ({rc}, {log})")
    rc, out, err, log = run_cache(["pull"], held=HELD, CI_CACHE_CLASS=klass, STUB_HAVE="abc-main")
    check(rc == 0 and f"docker pull -q ghcr.io/org/repo/toolchain@{DIGEST}" in log and "not main's build" in out,
          f"C3 a {klass} job replaces a held tag with main's digest ({rc}, {out})")
rc, out, err, log = run_cache(["pull"], held=HELD, GITHUB_EVENT_NAME="merge_group")
check(rc == 1 and "docker image rm repo-toolchain:abc" in log, "C3 with no class set, a merge_group run is mq")
rc, out, err, log = run_cache(["pull", "it"], held=[("repo-ci-it:def", "sha256:pr-built")], CI_CACHE_CLASS="mq")
check(rc == 1 and "docker image rm repo-ci-it:def" in log, "C3 the integration family follows the same rule")

# ---- C4 pool runners ---------------------------------------------------------
for name in ("lint", "image", "lint-gates", "integration-image", "integration", "soak"):
    sc = step_script(job_block(name), "Scope the host caches by trust class (v1.85.0)")
    check(bool(sc), f"C4 {name} scopes the host caches")
    if not sc:
        continue
    with tempfile.TemporaryDirectory() as d:
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "CI_HOST_CACHE": os.path.join(d, "hc"),
               "CI_CACHE_CLASS": "mq", "GITHUB_ENV": os.path.join(d, "env")}
        r = subprocess.run(["bash", "-e", "-c", sc], env=env, capture_output=True, text=True)
        got = open(os.path.join(d, "env")).read() if os.path.exists(os.path.join(d, "env")) else ""
        check(r.returncode == 0 and f"GOCACHE={d}/hc/mq/gocache" in got and f"GOMODCACHE={d}/hc/mq/gomod" in got
              and f"CI_HOST_CACHE={d}/hc/mq/host" in got, f"C4 {name}: an mq job's host caches are under <root>/mq/")
    # v1.85.3: the host contract. A read-only class directory (a pr pool's
    # main/ or mq/) gives a job-local write directory.
    for klass in ("main", "mq"):
        with tempfile.TemporaryDirectory() as d:
            root = os.path.join(d, "hc")
            for c in ("main", "mq", "pr"):
                os.makedirs(os.path.join(root, c, "gomod", "cache", "download"))
                for k in ("gocache", "host"):
                    os.makedirs(os.path.join(root, c, k))
            ro = [os.path.join(dp, x) for dp, dn, _ in os.walk(os.path.join(root, klass)) for x in dn] + [os.path.join(root, klass)]
            for p in ro:
                os.chmod(p, 0o555)
            before = sorted(os.walk(os.path.join(root, klass)))
            tmp = os.path.join(d, "rt")
            os.makedirs(tmp)
            env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "CI_HOST_CACHE": root, "CI_CACHE_CLASS": klass,
                   "GITHUB_ENV": os.path.join(d, "env"), "RUNNER_TEMP": tmp, "GOPROXY": "https://proxy.golang.org,direct"}
            r = subprocess.run(["bash", "-e", "-c", sc], env=env, capture_output=True, text=True)
            got = open(os.path.join(d, "env")).read() if os.path.exists(os.path.join(d, "env")) else ""
            after = sorted(os.walk(os.path.join(root, klass)))
            for p in ro:
                os.chmod(p, 0o755)
            if os.geteuid() == 0:
                check(True, f"C4 {name}: a read-only {klass}/ (skipped: root ignores directory modes)")
                continue
            l = os.path.join(tmp, f"ci-cache-{klass}")
            check(r.returncode == 0 and "::error::" not in r.stdout + r.stderr, f"C4 {name}: a {klass} job on a runner whose {klass}/ is read-only succeeds (rc {r.returncode})")
            check(f"GOCACHE={l}/gocache" in got and f"GOMODCACHE={l}/gomod" in got and f"CI_HOST_CACHE={l}/host" in got
                  and os.path.isdir(os.path.join(l, "gocache")), f"C4 {name}: a read-only {klass}/ gives job-local write directories")
            check("GOPROXY" not in got, f"C4 {name}: the {klass} job leaves GOPROXY alone (an image build inherits it)")
            check(before == after, f"C4 {name}: nothing is written under the read-only {klass}/")
            check(r.stdout.count("::notice::") == 1 and "read-only on this runner; the job runs with a job-local cache" in r.stdout,
                  f"C4 {name}: one ::notice:: line names the read-only class directory")
            others = [c for c in ("main", "mq", "pr") if c != klass]
            check(not any(f"/hc/{c}" in got for c in others), f"C4 {name}: a {klass} job names no other class's directory")
    with tempfile.TemporaryDirectory() as d:
        root = os.path.join(d, "hc")
        os.makedirs(os.path.join(root, "main", "gomod", "cache", "download"))
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "CI_HOST_CACHE": root, "CI_CACHE_CLASS": "pr",
               "GITHUB_ENV": os.path.join(d, "env"), "RUNNER_TEMP": os.path.join(d, "rt")}
        r = subprocess.run(["bash", "-e", "-c", sc], env=env, capture_output=True, text=True)
        got = open(os.path.join(d, "env")).read() if os.path.exists(os.path.join(d, "env")) else ""
        check(r.returncode == 0 and f"GOCACHE={root}/pr/gocache" in got and "/hc/main" not in got
              and os.listdir(os.path.join(root, "main")) == ["gomod"], f"C4 {name}: a pr job never reads or writes main/")
    for bad in ("", "release", "../main"):
        with tempfile.TemporaryDirectory() as d:
            env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "CI_HOST_CACHE": os.path.join(d, "hc"), "CI_CACHE_CLASS": bad,
                   "GITHUB_ENV": os.path.join(d, "env"), "RUNNER_TEMP": os.path.join(d, "rt")}
            r = subprocess.run(["bash", "-e", "-c", sc], env=env, capture_output=True, text=True)
            check(r.returncode == 1 and "::error::CI_CACHE_CLASS must be pr, mq or main" in r.stdout
                  and not os.path.exists(os.path.join(d, "env")), f"C4 {name}: class {bad!r} fails before any write")
check("is not writable; the host must provide" not in TEXT, "C4 no job fails because a class directory is read-only")

print(f"ci-v185-tests: {len(FAILS)} failure(s)")
sys.exit(1 if FAILS else 0)
