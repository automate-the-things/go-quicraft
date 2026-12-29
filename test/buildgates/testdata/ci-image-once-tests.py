"""Tests for ci-image-once.sh v2 (ci-template v1.91.1): a pool host builds an
image once per run. A stub docker keeps its state in a directory; no daemon,
no network.

  O1  eight jobs of one run ask for one image at the same time: one build,
      and every job ends with the image.
  O2  another run (or attempt) builds again, also when the tag is held.
  O3  two images build side by side; one tag never does, whatever the run.
  O4  a failed build is tried IMAGE_ONCE_TRIES times per run, then the jobs
      still waiting fail and name the image; the builder keeps its status.
  O5  a lock whose holder died is removed; a live holder's lock is not,
      however long its build takes.
  O6  --own takes the tag off another run's image in a main or merge_group
      run before the build, and leaves it in a pull request run.
  O7  a build that leaves no image fails; no lock is left behind by any path.
  O8  a GitHub-hosted runner runs the command and touches no docker.
  O9  ci-image-cache.sh `pull` takes this run's build in a merge_group run and
      refuses another run's, also while a container uses it.
  O10 ci.yml: every pool build of the toolchain or integration image goes
      through the helper.
  O11 eight pulls of main's image at the same time, over a foreign image and
      with a docker whose concurrent `tag` calls fail as the real one's do:
      every job ends with main's image and none is told to build.
  O12 a pulled image is this run's: `build --own` neither drops nor builds it;
      another run's `build --own` does. A pull that cannot set the tag in 5
      tries exits 1. A failed pull takes the image another job of the run has
      by then, and leaves no foreign image under the tag.
  O13 eight `built` and eight `drop` calls at the same time all succeed.
  O14 the image lock of the reaper (LOCAL: ci.yml has no copy here): a stale
      lock that cannot be removed is tried once a second, and the reason is
      printed once; one that can be removed is taken at once.

  python3 -I test/buildgates/testdata/ci-image-once-tests.py
"""
import hashlib
import os
import re
import subprocess
import tempfile
import time

TOP = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
ONCE = os.path.join(TOP, "scripts", "ci-image-once.sh")
CACHE = os.path.join(TOP, "scripts", "ci-image-cache.sh")
CI = os.path.join(TOP, ".github", "workflows", "ci.yml")
failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)


# State: img/<tag> holds an image id; ctr/<name> is a directory (mkdir is
# atomic, as a container name is) holding id, image and created.
DOCKER = r"""#!/bin/bash
S=$STUB_DIR; enc() { printf '%s' "$1" | tr '/:' '__'; }
find_ctr() { local c; for c in "$S"/ctr/*; do
  if [ "$c" = "$S/ctr/$1" ] || [ "$(cat "$c/id" 2>/dev/null)" = "$1" ]; then echo "$c"; return 0; fi; done; return 1; }
echo "$*" >> "$S/log"
case "$1 $2" in
  "image inspect")
    ref=${!#}; [ -f "$S/img/$(enc "$ref")" ] && cat "$S/img/$(enc "$ref")" && exit 0
    grep -qxF -- "$ref" "$S"/img/* 2>/dev/null && echo "$ref" && exit 0; exit 1 ;;
  "image rm")
    f=$S/img/$(enc "$3"); [ -f "$f" ] || exit 1; id=$(cat "$f")
    if [ "$(grep -lxF -- "$id" "$S"/img/* | wc -l)" -le 1 ] && grep -qxF -- "$id" "$S"/ctr/*/image 2>/dev/null; then
      echo conflict >&2; exit 1; fi
    rm -f "$f"; exit 0 ;;
esac
case $1 in
  login) cat >/dev/null ;;
  pull) if [ -n "${STUB_PULL_LATE:-}" ]; then   # fails after another job of the run has the image
      env -u STUB_PULL_LATE scripts/ci-image-once.sh record repo-toolchain:abc sha256:main; exit 1
    fi
    [ -z "${STUB_PULL_FAILS:-}" ] || exit 1
    echo sha256:main > "$S/tmp.$BASHPID"; mv "$S/tmp.$BASHPID" "$S/img/$(enc "$3")" ;;
  import) cat >/dev/null; echo sha256:empty > "$S/img/$(enc "$3")" ;;
  tag)
    [ -z "${STUB_TAG_FAILS:-}" ] || exit 1
    if [ -n "${STUB_TAG_RACE:-}" ]; then   # deletes the tag, then creates it; the second at it fails
      rm -f "$S/img/$(enc "$3")"
      mkdir "$S/tagging" 2>/dev/null || { echo "AlreadyExists" >&2; exit 1; }
      sleep 0.2; rmdir "$S/tagging"
    fi
    id=$2; [ -f "$S/img/$(enc "$2")" ] && id=$(cat "$S/img/$(enc "$2")")
    t=$(mktemp "$S/tmp.XXXXXX"); echo "$id" > "$t"; mv "$t" "$S/img/$(enc "$3")" ;;
  create)
    shift; while :; do case $1 in --pull) shift 2 ;; --name) n=$2; shift 2 ;; *) break ;; esac; done
    img=$1; [ -f "$S/img/$(enc "$1")" ] && img=$(cat "$S/img/$(enc "$1")")
    case $n in *build-lock*-beat) ;; *build-lock*) sleep "${STUB_LOCK_DELAY:-0}" ;; esac
    mkdir "$S/ctr/$n" 2>/dev/null || exit 1
    date -u +%Y-%m-%dT%H:%M:%SZ > "$S/ctr/$n/created"; echo "$img" > "$S/ctr/$n/image"
    echo "c-$n-$BASHPID" | tee "$S/ctr/$n/id" ;;
  rm) [ -z "${STUB_RM_FAILS:-}" ] || { echo "removal is already in progress" >&2; exit 1; }
    c=$(find_ctr "$2") || exit 1; rm -f "$c/id" "$c/image" "$c/created"; rmdir "$c" ;;
  inspect)
    c=$(find_ctr "$4") || exit 1
    case $3 in *Id*Created*) echo "$(cat "$c/id") $(cat "$c/created")" ;; *Image*) cat "$c/image" ;; *Created*) cat "$c/created" ;; *) cat "$c/id" ;; esac ;;
esac
"""
# build <tag> <id> [seconds] [exit status]: records its start and end.
BUILD = r"""#!/bin/bash
echo "start $1" >> "$STUB_DIR/builds"; sleep "${3:-0}"; echo "end $1" >> "$STUB_DIR/builds"
[ "${4:-0}" = 0 ] || exit "$4"
[ "$2" = none ] || echo "$2" > "$STUB_DIR/img/$(printf '%s' "$1" | tr '/:' '__')"
"""


class Host:
    def __init__(self, d):
        self.d = d
        for s in ("img", "ctr", "bin", "repo/scripts"):
            os.makedirs(os.path.join(d, s))
        self.write("bin/docker", DOCKER)
        self.write("bin/build", BUILD)

    def write(self, name, text, mode=0o755):
        p = os.path.join(self.d, name)
        with open(p, "w") as f:
            f.write(text)
        os.chmod(p, mode)

    def env(self, run="1", **kw):
        e = {"PATH": os.path.join(self.d, "bin") + ":" + os.environ.get("PATH", "/usr/bin:/bin"),
             "STUB_DIR": self.d, "TMPDIR": self.d, "CI_STACK_PREFIX": "repo-ci-", "GITHUB_RUN_ID": run,
             "GITHUB_RUN_ATTEMPT": "1", "RUNNER_ENVIRONMENT": "self-hosted", "GITHUB_EVENT_NAME": "merge_group",
             "IMAGE_ONCE_POLL": "0.1", "IMAGE_ONCE_BEAT": "1", "IMAGE_ONCE_STALE": "3"}
        e.update(kw)
        return e

    def start(self, *args, run="1", **kw):
        return subprocess.Popen(["bash", ONCE, *args], env=self.env(run, **kw), stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True)

    def run(self, *args, **kw):
        p = self.start(*args, **kw)
        out = p.communicate(timeout=60)[0]
        return p.returncode, out

    def builds(self):
        p = os.path.join(self.d, "builds")
        return open(p).read().split("\n")[:-1] if os.path.exists(p) else []

    def image(self, tag):
        p = os.path.join(self.d, "img", re.sub("[/:]", "_", tag))
        return open(p).read().strip() if os.path.exists(p) else None

    def locks(self):
        # Not the heartbeat: a `docker create` under way when the holder ends
        # can leave one. Without its lock it holds up nobody.
        return [c for c in os.listdir(os.path.join(self.d, "ctr")) if "build-lock" in c and not c.endswith("-beat")]


def host(fn):
    with tempfile.TemporaryDirectory() as d:
        fn(Host(d))


def finish(ps):
    return [(p.communicate(timeout=60)[0], p.returncode) for p in ps]


def o1(h):
    res = finish([h.start("build", "r:1", "--", "build", "r:1", "sha256:a", "1") for _ in range(8)])
    check(all(rc == 0 for _, rc in res), f"O1 a job failed: {res}")
    check(h.builds() == ["start r:1", "end r:1"], f"O1 not one build: {h.builds()}")
    check(h.image("r:1") == "sha256:a" and not h.locks(), f"O1 image {h.image('r:1')}, locks {h.locks()}")


def o2(h):
    h.run("build", "r:1", "build", "r:1", "sha256:a")
    h.run("build", "r:1", "build", "r:1", "sha256:b", run="2")
    h.run("build", "r:1", "build", "r:1", "sha256:c", run="2", GITHUB_RUN_ATTEMPT="2")
    check(len(h.builds()) == 6, f"O2 another run or attempt took a foreign build: {h.builds()}")
    rc, _ = h.run("built", "r:1", run="1")
    check(rc == 0 and h.image("r:1") == "sha256:a" or rc == 1, f"O2 built points the tag at {h.image('r:1')}")
    check(h.run("built", "r:1", run="3")[0] == 1, "O2 a run with no build of its own found one")


def o3(h):
    finish([h.start("build", t, "build", t, "sha256:" + t, "1", run=r) for t in ("r:1", "r:2") for r in ("1", "2")])
    b = h.builds()
    for t in ("r:1", "r:2"):
        mine = [x.split()[0] for x in b if x.endswith(t)]
        check(mine == ["start", "end"] * 2, f"O3 builds of {t} overlap: {b}")
    check(b[0].startswith("start") and b[1].startswith("start"), f"O3 two images did not build side by side: {b}")


def o4(h):
    res = finish([h.start("build", "r:1", "build", "r:1", "none", "0.5", "7") for _ in range(5)])
    codes = sorted(rc for _, rc in res)
    check(codes == [1, 1, 1, 7, 7], f"O4 exit codes {codes}")
    check(len(h.builds()) == 4, f"O4 not two tries: {h.builds()}")
    check(all("r:1" in out for out, _ in res), "O4 a failure does not name the image")
    check(not h.locks(), f"O4 a lock is left: {h.locks()}")


def o4b(h):
    # The last try fails after this job counted and before it gets the lock.
    p = h.start("build", "r:1", "build", "r:1", "sha256:a", STUB_LOCK_DELAY="3")
    log = os.path.join(h.d, "log")
    for _ in range(200):
        if os.path.exists(log) and "build-lock" in open(log).read():
            break
        time.sleep(0.05)
    key = hashlib.sha256(b"r:1").hexdigest()[:16]
    for n in (1, 2):
        os.mkdir(os.path.join(h.d, "ctr", f"repo-ci-buildfailed-1-1-{key}-{n}"))
        h.write(f"ctr/repo-ci-buildfailed-1-1-{key}-{n}/id", f"c-failed-{n}\n", 0o644)
    out = p.communicate(timeout=60)[0]
    check(p.returncode == 1 and "failed 2 times" in out, f"O4b {p.returncode} {out}")
    check(h.builds() == [] and not h.locks(), f"O4b a third try: {h.builds()} {h.locks()}")


def o5(h):
    p = h.start("build", "r:1", "build", "r:1", "sha256:a", "60")
    for _ in range(100):
        if h.builds():
            break
        time.sleep(0.1)
    p.kill()
    subprocess.run(["pkill", "-P", str(p.pid)], check=False)
    p.stdout.close()
    p.wait()
    rc, out = h.run("build", "r:1", "build", "r:1", "sha256:b")
    check(rc == 0 and "removing the build lock" in out, f"O5 a dead holder's lock stays: {rc} {out}")
    res = finish([h.start("build", "r:2", "build", "r:2", "sha256:c", "9") for _ in range(2)])
    check(all(rc == 0 and "removing" not in out for out, rc in res), f"O5 a live holder lost its lock: {res}")
    check(h.builds().count("start r:2") == 1, f"O5 the slow build ran twice: {h.builds()}")


def o6(h):
    keep = 'docker image inspect r:1 >/dev/null 2>&1 && echo held > "$STUB_DIR/held"; build r:1 sha256:new'
    for event, want in (("merge_group", False), ("push", False), ("pull_request", True)):
        for f in ("held",):
            if os.path.exists(os.path.join(h.d, f)):
                os.remove(os.path.join(h.d, f))
        h.write("img/r_1", "sha256:other\n", 0o644)
        os.makedirs(os.path.join(h.d, "ctr", "user-" + event))
        for n, v in (("id", "u"), ("image", "sha256:other"), ("created", "2026-01-01T00:00:00Z")):
            h.write(f"ctr/user-{event}/{n}", v + "\n", 0o644)
        rc, out = h.run("build", "--own", "r:1", "--", "bash", "-c", keep, run=event, GITHUB_EVENT_NAME=event)
        check(rc == 0 and os.path.exists(os.path.join(h.d, "held")) == want, f"O6 {event}: {rc} {out}")


def o7(h):
    rc, out = h.run("build", "r:1", "build", "r:1", "none")
    check(rc == 1 and "holds no r:1" in out and not h.locks(), f"O7 {rc} {out} {h.locks()}")
    check(h.run("build", "r:1")[0] == 1 and h.run("other", "r:1")[0] == 1, "O7 a bad call passes")


def o8(h):
    rc, _ = h.run("build", "--own", "r:1", "--", "build", "r:1", "sha256:a", RUNNER_ENVIRONMENT="github-hosted")
    check(rc == 0 and len(h.builds()) == 2, "O8 the hosted build did not run")
    check(h.run("built", "r:1", RUNNER_ENVIRONMENT="github-hosted")[0] == 1, "O8 built is true on a hosted runner")
    check(not os.path.exists(os.path.join(h.d, "log")), "O8 the helper called docker on a hosted runner")


def o9(h):
    h.write("bin/make", "#!/bin/sh\necho repo-toolchain:abc\n")
    os.symlink(ONCE, os.path.join(h.d, "repo/scripts/ci-image-once.sh"))
    tag = "repo-toolchain:abc"

    def pull(run):
        r = subprocess.run(["bash", CACHE, "pull"], cwd=os.path.join(h.d, "repo"), capture_output=True, text=True,
                           env=h.env(run, GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="o/repo"))
        return r.returncode, r.stdout + r.stderr
    h.run("build", "--own", tag, "--", "build", tag, "sha256:a")
    rc, out = pull("1")
    check(rc == 0 and h.image(tag) == "sha256:a", f"O9 this run's build is not used: {rc} {out}")
    rc, out = pull("2")   # run 1's record still uses the image
    check(rc == 1 and h.image(tag) is None, f"O9 another run's image stays under the tag: {rc} {out}")
    rc, out = pull("1")
    check(rc == 0 and h.image(tag) == "sha256:a", f"O9 the run lost its own build: {rc} {out}")


TAG = "repo-toolchain:abc"
MAIN = "ghcr.io/o/repo/toolchain@sha256:" + "a" * 64


def pull_main(h, run="1", **kw):
    if not os.path.exists(os.path.join(h.d, "bin/make")):
        h.write("bin/make", "#!/bin/sh\necho repo-toolchain:abc\n")
        os.symlink(ONCE, os.path.join(h.d, "repo/scripts/ci-image-once.sh"))
    return subprocess.Popen(["bash", CACHE, "pull"], cwd=os.path.join(h.d, "repo"), text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            env=h.env(run, GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="o/repo",
                                      IMAGE_REF=MAIN, CI_PULL_WAIT="0.3", **kw,
                                      GHCR_TOKEN="x"))


def o11(h):
    h.write("img/repo-toolchain_abc", "sha256:other\n", 0o644)
    res = finish([pull_main(h, STUB_TAG_RACE="1") for _ in range(8)])
    check(all(rc == 0 for _, rc in res), f"O11 a pull told its job to build: {res}")
    check(h.image(TAG) == "sha256:main", f"O11 the tag names {h.image(TAG)}")
    check("AlreadyExists" not in "".join(o for o, _ in res), f"O11 docker's error leaks: {res}")


def o12(h):
    h.write("img/repo-toolchain_abc", "sha256:other\n", 0o644)
    out, rc = finish([pull_main(h)])[0]
    check(rc == 0, f"O12 pull: {rc} {out}")
    rc, out = h.run("build", "--own", TAG, "--", "build", TAG, "sha256:b")
    check(rc == 0 and h.builds() == [] and h.image(TAG) == "sha256:main", f"O12 built over main's image: {out}")
    rc, out = h.run("build", "--own", TAG, "--", "build", TAG, "sha256:b", run="2")
    check(rc == 0 and h.image(TAG) == "sha256:b", f"O12 another run took a foreign record: {rc} {out}")
    out, rc = finish([pull_main(h, run="3", STUB_TAG_FAILS="1")])[0]
    check(rc == 1 and "5 tries" in out or rc == 1 and "refuses it" in out, f"O12 a tag that never sets: {rc} {out}")
    h.write("img/repo-toolchain_abc", "sha256:other\n", 0o644)
    out, rc = finish([pull_main(h, run="4", STUB_PULL_LATE="1")])[0]
    check(rc == 0 and h.image(TAG) == "sha256:main", f"O12 dropped the image another job of the run has: {rc} {out}")
    h.write("img/repo-toolchain_abc", "sha256:other\n", 0o644)
    out, rc = finish([pull_main(h, run="5", STUB_PULL_FAILS="1")])[0]
    check(rc == 1 and h.image(TAG) is None, f"O12 a failed pull keeps a foreign image: {rc} {out}")
    check(h.run("record", TAG)[0] == 1, "O12 record without an id passes")


def o13(h):
    h.run("build", "r:1", "build", "r:1", "sha256:a")
    h.write("img/r_1", "sha256:other\n", 0o644)
    res = finish([h.start("built", "r:1", STUB_TAG_RACE="1", IMAGE_ONCE_RETRY="0.3") for _ in range(8)])
    check(all(rc == 0 for _, rc in res) and h.image("r:1") == "sha256:a", f"O13 built: {res} {h.image('r:1')}")
    res = finish([h.start("drop", "r:1", STUB_TAG_RACE="1", IMAGE_ONCE_RETRY="0.3") for _ in range(8)])
    check(all(rc == 0 for _, rc in res) and h.image("r:1") is None, f"O13 drop: {res} {h.image('r:1')}")


def o14(h):
    def functions(name):
        text = open(name).read()
        return [re.sub("(?m)^" + m.group(1), "", m.group(0))
                for m in re.finditer(r"(?ms)^( *)image_lock\(\) \{\n.*?^\1\}\n", text)]
    ci, reap = functions(CI), functions(os.path.join(TOP, "scripts", "reap-stale-ci-stacks.sh"))
    check(not ci and len(reap) == 1, f"O14 image_lock copies: {len(ci)}, {len(reap)}")
    pre = ("lock=repo-ci-image-lock; lock_wait=60; dk() { docker \"$@\"; }; in_budget() { return 0; }\n")
    for name, fn in (("reaper", reap[0]),):
        ctr = os.path.join(h.d, "ctr", "repo-ci-image-lock")
        if not os.path.exists(ctr):
            os.mkdir(ctr)
        for n, v in (("id", "c-old"), ("image", "x"), ("created", "2026-01-01T00:00:00Z")):
            h.write(f"ctr/repo-ci-image-lock/{n}", v + "\n", 0o644)
        h.write("log", "", 0o644)
        r = subprocess.run(["timeout", "4", "bash", "-c", pre + fn + "image_lock"], capture_output=True, text=True,
                           env=h.env(STUB_RM_FAILS="1"))
        n = open(os.path.join(h.d, "log")).read().count("rm c-old")
        check(r.returncode == 124 and 2 <= n <= 4, f"O14 {name}: {n} removals in 4 s, exit {r.returncode}")
        check(r.stdout.count("removal is already in progress") == 1, f"O14 {name}: the reason: {r.stdout}")
        r = subprocess.run(["timeout", "4", "bash", "-c", pre + fn + "image_lock"], capture_output=True, text=True,
                           env=h.env())
        check(r.returncode == 0 and "removed the stale" in r.stdout, f"O14 {name}: not taken: {r}")


def o10():
    lines = open(CI).read().split("\n")
    n = 0
    for i, line in enumerate(lines):
        if re.match(r"\s+(\S.* )?make docker-build-(toolchain|it)\b", line) and not line.lstrip().startswith("#"):
            if "ci-image-once.sh build" in lines[i - 1]:
                n += 1
                continue
            job = next(x for x in reversed(lines[:i]) if re.match(r"  [a-z][a-z-]*:$", x)).strip()
            check(job == "toolchain:", f"O10 line {i + 1} ({job}) builds without the helper")
    check(n == 13, f"O10 {n} builds through the helper, want 13")


for t in (o1, o2, o3, o4, o4b, o5, o6, o7, o8, o9, o11, o12, o13, o14):
    host(t)
o10()
if failures:
    print("\n".join("FAIL " + f for f in failures))
    raise SystemExit(1)
print("ok: ci-image-once.sh O1 to O14")
