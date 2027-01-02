"""Tests for ci-image-cache.sh v15 and toolchain-image.yml v3: third-party
images come from ghcr.io/<owner>/third-party/, by the digest pinned in
scripts/tool-pins.sh, and never from an upstream registry at run time.

  python3 -I test/buildgates/testdata/ci-third-party-tests.py [ci.yml]

The script runs against stub docker and curl. The stub registry is a
directory: a file named <path with / as _>@<tag or digest> holds the digest
ghcr.io answers for that manifest.
"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
# LOCAL (go-quicraft): the workflows live under .github/workflows/ and the
# script under scripts/, three levels above this directory.
TOP = os.path.join(HERE, "..", "..", "..")
CACHE = os.path.join(TOP, "scripts", "ci-image-cache.sh")
WF = open(os.path.join(TOP, ".github", "workflows", "toolchain-image.yml")).read()
CI = open(sys.argv[1] if len(sys.argv) > 1 else os.path.join(TOP, ".github", "workflows", "ci.yml")).read()
failures = []


def check(cond, msg):
    print(f"{'PASS' if cond else 'FAIL'}: {msg}")
    if not cond:
        failures.append(msg)


D1 = "sha256:" + "1" * 64
D2 = "sha256:" + "2" * 64
D3 = "sha256:" + "3" * 64
PINS = f"""# tool pins
GO_IMAGE=golang:1.27.5-bookworm@{D1}
BUILDKIT_IMAGE=moby/buildkit:v0.35.1@{D2}
SWTPM_IMAGE="ghcr.io/stefanberger/swtpm:v0.10.0@{D3}"
OWN_IMAGE=ghcr.io/org/repo/thing:1
THIRD_PARTY_IMAGES=GO_IMAGE,BUILDKIT_IMAGE,SWTPM_IMAGE
"""
COPIES = {
    "golang": ("org/third-party/golang", "1.27.5-bookworm", D1),
    "buildkit": ("org/third-party/moby/buildkit", "v0.35.1", D2),
    "swtpm": ("org/third-party/stefanberger/swtpm", "v0.10.0", D3),
}

CURL = r"""#!/bin/bash
cat >/dev/null
echo "curl $*" >> "$STUB_DIR/log"
case "$*" in
*ghcr.io/token*) echo '{"token":"T"}'; exit 0 ;;
*/manifests/*)
  for a in "$@"; do case $a in https://ghcr.io/v2/*) u=${a#https://ghcr.io/v2/} ;; esac; done
  [ -n "${u:-}" ] || exit 22
  p=${u%%/manifests/*}; t=${u##*/manifests/}
  f="$STUB_DIR/reg/$(printf '%s' "$p" | tr / _)@$t"
  [ -f "$f" ] || exit 22
  printf 'HTTP/2 200\r\ndocker-content-digest: %s\r\n\r\n' "$(cat "$f")"; exit 0 ;;
esac
exit 22
"""
# imagetools create copies the source's digest unless STUB_BAD_COPY is set.
DOCKER = r"""#!/bin/bash
echo "docker $*" >> "$STUB_DIR/log"
case "$1 ${2:-} ${3:-}" in
"buildx imagetools create")
  shift 3; tags=(); src=
  while [ $# -gt 0 ]; do
    case $1 in --tag) tags+=("$2"); shift 2 ;; *) src=$1; shift ;; esac
  done
  d=${src##*@}; [ -n "${STUB_BAD_COPY:-}" ] && d=$STUB_BAD_COPY
  for t in "${tags[@]}"; do
    r=${t#ghcr.io/}; p=${r%:*}; tg=${r##*:}
    k=$(printf '%s' "$p" | tr / _)
    echo "$d" > "$STUB_DIR/reg/$k@$tg"; echo "$d" > "$STUB_DIR/reg/$k@$d"
  done
  exit 0 ;;
esac
case "$1" in
login) cat >/dev/null; exit 0 ;;
pull)
  # Fails the first STUB_PULL_FAILS calls; the configuration must hold no login.
  [ -n "${DOCKER_CONFIG:-}" ] && [ ! -e "$DOCKER_CONFIG/config.json" ] || { echo "a login was used" >&2; exit 1; }
  n=$(grep -c '^docker pull' "$STUB_DIR/log")
  [ "$n" -gt "${STUB_PULL_FAILS:-0}" ] || { echo "connection reset by peer" >&2; exit 1; }
  exit 0 ;;
esac
exit 0
"""
MAKE = r"""#!/bin/bash
echo "make $*" >> "$STUB_DIR/log"
exit 1
"""


def run(args, pins=PINS, held=(), **env_extra):
    with tempfile.TemporaryDirectory() as d:
        repo = os.path.join(d, "repo")
        os.makedirs(os.path.join(repo, "scripts"))
        os.makedirs(os.path.join(d, "bin"))
        os.makedirs(os.path.join(d, "reg"))
        shutil.copy(CACHE, os.path.join(repo, "scripts", "ci-image-cache.sh"))
        if pins is not None:
            with open(os.path.join(repo, "scripts", "tool-pins.sh"), "w") as f:
                f.write(pins)
        for name, body in (("curl", CURL), ("docker", DOCKER), ("make", MAKE)):
            p = os.path.join(d, "bin", name)
            with open(p, "w") as f:
                f.write(body)
            os.chmod(p, 0o755)
        for key in held:
            path, tag, dig = COPIES[key]
            for t in (tag, dig):
                with open(os.path.join(d, "reg", path.replace("/", "_") + "@" + t), "w") as f:
                    f.write(dig + "\n")
        env = {"PATH": os.path.join(d, "bin") + os.pathsep + os.environ.get("PATH", "/usr/bin:/bin"),
               "STUB_DIR": d, "HOME": d, "GITHUB_SERVER_URL": "https://github.com", "GITHUB_REPOSITORY": "Org/Repo",
               "CI_PUBLISH_WAIT": "0"}
        env.update(env_extra)
        r = subprocess.run(["bash", "scripts/ci-image-cache.sh", *args], cwd=repo, env=env, stdin=subprocess.DEVNULL,
                           capture_output=True, text=True)
        lp = os.path.join(d, "log")
        log = open(lp).read().splitlines() if os.path.exists(lp) else []
        return r.returncode, r.stdout, r.stderr, log


def upstream(log):
    """Any request to a registry other than ghcr.io."""
    return [l for l in log if l.startswith("curl") and "ghcr.io" not in l] + \
           [l for l in log if l.startswith("docker pull") and " ghcr.io/" not in l]


ALL = ("golang", "buildkit", "swtpm")
MAIN = dict(GITHUB_EVENT_NAME="push", GITHUB_REF="refs/heads/main", GHCR_TOKEN="<stub>")
WANT = (f"GO_IMAGE=ghcr.io/org/third-party/golang:1.27.5-bookworm@{D1} "
        f"BUILDKIT_IMAGE=ghcr.io/org/third-party/moby/buildkit:v0.35.1@{D2} "
        f"SWTPM_IMAGE=ghcr.io/org/third-party/stefanberger/swtpm:v0.10.0@{D3}")

# ---- R: resolve third-party -------------------------------------------------
rc, out, err, log = run(["resolve", "third-party"], held=ALL)
check(rc == 0 and out.strip() == WANT, f"R1 resolve prints NAME=<copy>@<digest> for every pin, one line ({rc}, {out!r}, {err})")
check(not [l for l in log if l.startswith(("make", "docker"))], "R2 resolve needs no Makefile and no Docker daemon")
check(not upstream(log), f"R3 resolve reads ghcr.io only: {upstream(log)}")
check(any("ghcr.io/token" in l for l in log) and not [l for l in log if "-K -" in l and "ghcr.io/token" in l],
      "R4 resolve reads the copies with an anonymous token")
rc, out, err, log = run(["resolve", "third-party"], held=ALL, GHCR_TOKEN="<stub>")
check(rc == 0 and not [l for l in log if "-K -" in l and "ghcr.io/token" in l],
      "R4 resolve reads anonymously even with a GHCR_TOKEN, so a copy that is not public fails here and not in a build")
rc, out, err, log = run(["resolve", "third-party"], held=("golang", "swtpm"))
check(rc != 0 and out == "" and f"moby/buildkit:v0.35.1@{D2} has no public ghcr.io copy: run the mirror job on main" in err
      and not upstream(log), f"R5 a missing copy fails naming the image and digest, with no upstream fallback ({rc}, {err.strip()})")
rc, out, err, log = run(["resolve", "third-party"], held=ALL, pins=PINS.replace(f"bookworm@{D1}", "bookworm"))
check(rc != 0 and "GO_IMAGE in scripts/tool-pins.sh is 'golang:1.27.5-bookworm', not <name>:<tag>@sha256:<64 hex>" in err
      and not [l for l in log if l.startswith("curl")], f"R6 a pin with no digest fails before any registry is read ({err.strip()})")
rc, out, err, log = run(["resolve", "third-party"], held=ALL, pins=PINS + "THIRD_PARTY_IMAGES=GO_IMAGE,MISSING_IMAGE\n")
check(rc != 0 and "MISSING_IMAGE in scripts/tool-pins.sh is ''" in err, f"R7 a listed name with no pin fails ({err.strip()})")
own = PINS + f"OWN2_IMAGE=ghcr.io/org/repo/thing:1@{D1}\nTHIRD_PARTY_IMAGES=GO_IMAGE,OWN2_IMAGE\n"
rc, out, err, log = run(["resolve", "third-party"], held=ALL, pins=own)
check(rc != 0 and "OWN2_IMAGE is this organization's own image" in err, f"R8 the organization's own image is not a third-party pin ({err.strip()})")
for path in ("docker.io//golang", "docker.io/./golang", "docker.io/../golang", "docker.io/moby/..", "../golang"):
    bad = PINS + f"BAD_IMAGE={path}:1@{D1}\nTHIRD_PARTY_IMAGES=GO_IMAGE,BAD_IMAGE\n"
    rc, out, err, log = run(["resolve", "third-party"], held=ALL, pins=bad)
    check(rc != 0 and "BAD_IMAGE in scripts/tool-pins.sh is" in err and "a part of its path is empty, '.' or '..'" in err
          and not [l for l in log if l.startswith("curl")], f"R8b {path} is no pin ({rc}, {err.strip()})")
rc, out, err, log = run(["resolve", "third-party"], pins=None)
check(rc != 0 and "scripts/tool-pins.sh does not exist" in err, "R9 no pin file fails")
rc, out, err, log = run(["resolve", "third-party"], pins="GO_IMAGE=golang:1@" + D1 + "\n")
check(rc != 0 and "no THIRD_PARTY_IMAGES" in err, "R10 a pin file with no THIRD_PARTY_IMAGES line fails")

# ---- P: pull third-party ----------------------------------------------------
rc, out, err, log = run(["pull", "third-party", "BUILDKIT_IMAGE"], held=ALL)
check(rc == 0 and f"docker pull -q ghcr.io/org/third-party/moby/buildkit@{D2}" in log and not upstream(log),
      f"P1 pull third-party pulls the copy by digest ({rc}, {err})")
rc, out, err, log = run(["pull", "third-party", "BUILDKIT_IMAGE"], held=("golang",))
check(rc != 0 and "has no public ghcr.io copy" in err and not [l for l in log if l.startswith("docker pull")],
      f"P2 a missing copy fails and pulls nothing ({err.strip()})")
rc, out, err, log = run(["pull", "third-party", "NOPE_IMAGE"], held=ALL)
check(rc != 0 and "NOPE_IMAGE is not in THIRD_PARTY_IMAGES" in err, "P3 an unlisted name fails")
for fails, ok in ((2, True), (3, False)):
    rc, out, err, log = run(["pull", "third-party", "BUILDKIT_IMAGE"], held=ALL, CI_PULL_RETRY_WAIT="0",
                            STUB_PULL_FAILS=str(fails))
    n = len([l for l in log if l.startswith("docker pull")])
    check((rc == 0) == ok and n == 3 and (ok or "connection reset by peer" in out),
          f"P4 a failed pull is tried 3 times, with no login, and the last reason is shown ({fails} failures: {rc}, {n}, {err.strip()})")

# ---- M: mirror ----------------------------------------------------------------
rc, out, err, log = run(["mirror"], **MAIN)
creates = [l for l in log if l.startswith("docker buildx imagetools create")]
check(rc == 0 and len(creates) == 3, f"M1 mirror copies every pin ghcr.io lacks ({rc}, {err.strip()[-300:]})")
check(f"docker buildx imagetools create --tag ghcr.io/org/third-party/golang:1.27.5-bookworm "
      f"--tag ghcr.io/org/third-party/golang:sha256-{'1' * 64} golang:1.27.5-bookworm@{D1}" in creates,
      f"M2 a copy is the whole index by digest, tagged <tag> and sha256-<hex>: {creates[:1]}")
check(any(c.endswith(f" ghcr.io/stefanberger/swtpm:v0.10.0@{D3}") and "ghcr.io/org/third-party/stefanberger/swtpm:v0.10.0" in c
          for c in creates), "M3 a pin from another registry keeps its path under third-party/")
check(log.index(next(l for l in log if l.startswith("docker login"))) < log.index(creates[0])
      and not [l for l in log if "--password " in l or " -p " in l], "M4 mirror logs in first, the token on stdin")
rc, out, err, log = run(["mirror"], held=("golang", "swtpm"), **MAIN)
creates = [l for l in log if l.startswith("docker buildx imagetools create")]
check(rc == 0 and len(creates) == 1 and "moby/buildkit" in creates[0], f"M5 a copy ghcr.io holds is skipped ({creates})")
rc, out, err, log = run(["mirror"], STUB_BAD_COPY=D3, **MAIN)
check(rc != 0 and f"not the pinned {D1}" in err, f"M6 a copy whose digest is not the pin fails ({err.strip()[-200:]})")
for event, ref in (("pull_request", "refs/pull/7/merge"), ("merge_group", "refs/heads/gh-readonly-queue/main/pr-7"),
                   ("pull_request_target", "refs/heads/main"), ("push", "refs/heads/feature")):
    rc, out, err, log = run(["mirror"], GITHUB_EVENT_NAME=event, GITHUB_REF=ref, GHCR_TOKEN="<stub>")
    check(rc != 0 and not [l for l in log if l.startswith("docker")], f"M7 mirror refuses a {event} on {ref}")
for event in ("push", "workflow_dispatch", "schedule"):
    rc, out, err, log = run(["mirror"], held=ALL, GITHUB_EVENT_NAME=event, GITHUB_REF="refs/heads/main", GHCR_TOKEN="<stub>")
    check(rc == 0, f"M8 mirror runs on a {event} on main ({err.strip()[-160:]})")
rc, out, err, log = run(["mirror"], GITHUB_EVENT_NAME="push", GITHUB_REF="refs/heads/main")
check(rc != 0 and "GHCR_TOKEN is not set" in err and "unbound" not in err, "M9 mirror with no token fails with its own message")

# ---- W: toolchain-image.yml v3 ------------------------------------------------
def job(text, name):
    m = re.search(rf"\n  {re.escape(name)}:\n((?:    .*\n|\s*\n)*)", text)
    return m.group(1) if m else ""


check(WF.startswith("# toolchain-image: v3.1 "), "W1 toolchain-image.yml is v3.1")
on = re.search(r"\non:\n((?:  .*\n)+)", WF)
triggers = re.findall(r"^  ([a-z_]+):", on.group(1), re.M) if on else []
check(triggers == ["push", "workflow_dispatch", "schedule"], f"W2 the triggers are push, workflow_dispatch and schedule: {triggers}")
mj, pj = job(WF, "mirror"), job(WF, "publish")
check("hashFiles('scripts/tool-pins.sh')" not in mj and "scripts/ci-image-cache.sh mirror" in mj
      and "github.ref == 'refs/heads/main'" in mj and "packages: write" in mj, "W3 the mirror job copies the pins on main")
check(re.search(r"\n    needs: \[?mirror\]?\n", "\n" + pj) is not None
      and "(github.event_name == 'push' || github.event_name == 'workflow_dispatch')" in pj and "schedule" not in pj,
      "W4 publish waits for the mirror and never runs on the schedule")
check("needs.mirror.result == 'success'" in pj, "W5 publish does not run past a failed mirror")
check("scripts/ci-image-cache.sh resolve third-party" in pj and "MAKEFLAGS" in pj,
      "W6 publish builds with the third-party copies (MAKEFLAGS)")

# ---- C: ci.yml ------------------------------------------------------------------
check(re.match(r"# ci-template: v1\.(\d+)", CI) is not None and int(re.match(r"# ci-template: v1\.(\d+)", CI)[1]) >= 93,
      "C1 ci.yml is v1.93 or later")
pre = job(CI, "preflight")
check("scripts/ci-image-cache.sh resolve third-party" in pre and "third_party: ${{ steps.third_party.outputs.makeflags }}" in pre,
      "C2 preflight resolves the third-party copies once and exports them")
for name in ("toolchain", "lint", "image", "lint-gates", "integration-image", "integration", "soak"):
    check("MAKEFLAGS: ${{ needs.preflight.outputs.third_party }}" in job(CI, name), f"C3 {name} builds and runs with the copies")

if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("all passed")
