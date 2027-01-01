"""Tests for ci-template v1.77: the toolchain image cache on github.com.
toolchain-image.yml builds the toolchain image on main only and pushes it to
ghcr.io with the workflow GITHUB_TOKEN; ci.yml's pull request, merge queue and
push jobs pull it by digest and build no toolchain image on a hit;
ci-image-cache.sh v5 keeps the token off every command line.

  python3 -I test/buildgates/testdata/toolchain-image-tests.py
"""
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL (go-quicraft): the workflows live under .github/workflows/ and the
# script under scripts/, three levels above this directory.
TOP = os.path.join(HERE, "..", "..", "..")
WF = open(os.path.join(TOP, ".github", "workflows", "toolchain-image.yml")).read()
CI = open(os.path.join(TOP, ".github", "workflows", "ci.yml")).read()
CACHE = open(os.path.join(TOP, "scripts", "ci-image-cache.sh")).read()
failures = []


def code(text):
    """The lines that are not comments."""
    return "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))


def check(cond, msg):
    print(f"{'PASS' if cond else 'FAIL'}: {msg}")
    if not cond:
        failures.append(msg)


def job(text, name):
    m = re.search(rf"\n  {re.escape(name)}:\n((?:    .*\n|\s*\n)*)", text)
    return m.group(1) if m else ""


# ---- toolchain-image.yml ----------------------------------------------------
on = re.search(r"\non:\n((?:  .*\n)+)", WF)
triggers = re.findall(r"^  ([a-z_]+):", on.group(1), re.M) if on else []
# v3: the schedule runs the third-party mirror alone (ci-third-party-tests.py).
check(triggers == ["push", "workflow_dispatch", "schedule"], f"T1 the triggers are push, workflow_dispatch and the mirror's schedule: {triggers}")
check(re.search(r"\n  push:\n    branches: \[main\]\n", WF) is not None, "T2 push is on main only")
pub = job(WF, "publish")
check("github.ref == 'refs/heads/main'" in pub, "T3 the job runs on refs/heads/main only (a dispatch elsewhere skips)")
check(re.search(r"\npermissions:\n  contents: read\n\n", WF) is not None, "T4 the workflow-level permissions are contents: read alone")
check(re.search(r"    permissions:\n      contents: read\n      packages: write ", pub) is not None, "T5 packages: write is on the publish job")
check(code(WF).count("packages: write") == 2 and "packages: write" in job(WF, "mirror"),
      "T6 packages: write appears on publish and, v3, on mirror only")
secrets = sorted(set(re.findall(r"secrets\.([A-Za-z_]+)", WF)))
check(secrets == ["GITHUB_TOKEN"], f"T7 the only secret is GITHUB_TOKEN: {secrets}")
check("release" not in re.findall(r"runs-on: (.*)", WF)[0], "T8 the job never takes the release label")
check("scripts/ci-image-cache.sh publish" in WF, "T9 the job publishes through ci-image-cache.sh")

uses = re.findall(r"uses: (\S+)", WF + CI)
unpinned = [u for u in uses if not re.search(r"@[0-9a-f]{40}$", u) and not u.startswith("./")]
check(not unpinned, f"T10 every action in ci.yml and toolchain-image.yml is pinned by a full SHA: {unpinned}")

# ---- ci.yml -----------------------------------------------------------------
check(re.match(r"# ci-template: v1\.(\d+)(?:\.\d+)? ", CI) is not None and int(re.match(r"# ci-template: v1\.(\d+)(?:\.\d+)? ", CI)[1]) >= 77, "C1 line 1 is v1.77 or later")
# v1.85.0: the one ci.yml job with packages: write is
# publish-integration-image, and only a push or dispatch on main runs it.
check(code(CI).count("packages: write") == 1 and "packages: write" in job(CI, "publish-integration-image")
      and "github.ref == 'refs/heads/main' && (github.event_name == 'push' || github.event_name == 'workflow_dispatch')"
      in re.search(r"\n    if: (.*)", job(CI, "publish-integration-image")).group(1),
      "C2 ci.yml writes a package only in publish-integration-image, on main only")
for name in ("lint", "image", "lint-gates"):
    body = job(CI, name)
    check(re.search(r"    permissions:.*\n      contents: read\n      packages: read\n", body) is not None,
          f"C3 {name} takes contents: read and packages: read")
    pull = re.search(r"- name: Pull the toolchain image from the registry cache\n        id: tcache\n(.*?)\n\n", body, re.S)
    check(pull is not None and "GHCR_TOKEN: ${{ github.server_url == 'https://github.com' && secrets.GITHUB_TOKEN || '' }}" in pull.group(1)
          and 'echo "hit=true" >> "$GITHUB_OUTPUT"' in pull.group(1) and "::notice" in pull.group(1)
          and "|| true" not in pull.group(1),
          f"C4 {name}'s pull step reports a hit, notices a miss, and passes GITHUB_TOKEN on github.com only")
for name in ("lint", "lint-gates"):
    body = job(CI, name)
    b = re.search(r"- name: Build the toolchain image\n        if: \$\{\{ (.*?) \}\}", body)
    check(b is not None and "steps.tcache.outputs.hit != 'true'" in b.group(1), f"C5 {name} builds no toolchain image on a hit")
check("ci-image-cache.sh pull || true" not in CI, "C6 no pull step swallows its own result")
pi = job(CI, "publish-images")
check("github.server_url != 'https://github.com'" in pi and "RELEASE_RUNNER" not in re.search(r"    if: (.*)", pi).group(1),
      "C7 publish-images runs off github.com only")

# ---- ci-image-cache.sh v5 ---------------------------------------------------
check(CACHE.startswith("#!/usr/bin/env bash\n# ci-image-cache.sh v18 "), "S1 the script is v18")
check('https://github.com) ghcr "$@" ;;' in CACHE, "S2 github.com takes the ghcr.io path")
# v6: the github.com path is content_hash, ghcr_digest and ghcr.
g = CACHE[CACHE.index("content_hash() {"):CACHE.index("\n}\n", CACHE.index("ghcr() {"))]
check('pull_image "ghcr.io/$path@$digest"' in g, "S3 pull pulls by digest")
check("make docker-build" not in g.split("publish)")[0], "S4 pull never builds")
check("--password-stdin" in g and "-K -" in g, "S5 the token reaches docker and curl on stdin")
check(not re.search(r"(-u|--user|-p|--password)\s+\"?\$\{?GHCR_TOKEN", g) and "Bearer $tok\"" not in g.replace("Bearer %s", ""),
      "S6 no command line carries the token")
check('[ "${GITHUB_REF:-}" = refs/heads/main ] || die' in g, "S7 publish refuses off main")
check(g.index("trivy image") < g.index("docker push") and g.index("ci-image-history.sh") < g.index("docker push"),
      "S8 the scan and the history check come before the push")

if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("all passed")
