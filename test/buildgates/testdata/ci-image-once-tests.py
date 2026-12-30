"""Tests for ci-image-once.sh v5 and ci-image-cache.sh v17: a pool host builds an
image once per run, and each run uses a tag of its own. A stub docker keeps its
state in a directory; no daemon, no network.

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
  O14 the image lock of ci.yml (both copies alike) and of the reaper: a stale
      lock that cannot be removed is tried once a second, and the reason is
      printed once; one that can be removed is taken at once.

  O1 to O14 run without CI_IMAGE_RUN_TAG, as the web templates do. The rest
  run with it: two runs on one host, each with the tag `tag` prints for it.

  O15 `build --own` of a second run leaves the first run its image, also while
      the second one builds.
  O16 the first run asks for its image while the second one builds: the second
      run still builds its own image and records that one.
  O17 a job acquires the image between the last look for the run's record and
      what `pull` does with the tag: the job keeps it.
  O18 `pull`: main's image gets the run tag, and the shared tag only while no
      job holds the build lock; a merge_group run refuses a foreign image and
      leaves it under the shared tag; a pull request run takes it.
  O19 `tag` prints one name for either name of the image, and the shared name
      on a hosted runner and without run tags; eight jobs, one build; a pull
      request run takes the shared image, a merge_group run builds.
  O20 a record or a run tag that is gone is made again from what is left; a
      command that builds another tag than the run's fails and says so.
  O21 ci.yml, nightly.yml, scans.yml: no job reaches an image build through a
      Make prerequisite. Every `make` on the host asks for a name, builds one
      image behind the helper under the run's tag, or runs a test target on
      IT_IMAGE in a job that built it that way before.
  O22 a build sets the run tag before its check ends: `built` is false while
      the check runs, a job that waits builds for itself when the check fails,
      and neither a failed nor a stopped build leaves its tag to the next job.
  O23 `pull` with IMAGE_REF over another image this run already uses: a pull
      request run exits 1 and leaves that image its tag; a merge_group run
      takes main's image in its place. A pull request run does not take the
      shared tag; the next job of the run takes the pulled image without the
      registry, and only for that digest.
  O24 a merge_group or main run whose record, and mark of a pull, were written
      first for another image: `pull` refuses that image and takes main's,
      with IMAGE_REF and with the digest the registry gives; when the pull
      fails, the job is told to build. Main's image, once on the host, is
      taken without a second pull or build. With no published image the run's
      own build is taken, as before.

  CI_IMAGE_TEST_TOP names another copy of the templates: O15 to O18 and O21
  fail on those of v1.91.1, O22 and O23 on those of v1.93.0, O24 on those with
  ci-image-cache.sh v16.1.

  python3 -I test/buildgates/testdata/ci-image-once-tests.py
"""
import hashlib
import os
import re
import shutil
import subprocess
import tempfile
import time

TOP = os.environ.get("CI_IMAGE_TEST_TOP") or os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
ONCE = os.path.join(TOP, "scripts", "ci-image-once.sh")
CACHE = os.path.join(TOP, "scripts", "ci-image-cache.sh")
CI = os.path.join(TOP, ".github", "workflows", "ci.yml")
failures = []


def check(cond, msg):
    if not cond:
        failures.append(msg)


# State: img/<tag> holds an image id; ctr/<name> is a directory (mkdir is
# atomic, as a container name is) holding id, image, created and label.
# STUB_AFTER_LOOK: a command that runs once, after the first look for a run's
# record and before that look returns.
# STUB_CONTAINERD: a pulled image's id is its digest, as with Docker's
# containerd image store; without it the two differ, as with the classic one.
DOCKER = r"""#!/bin/bash
S=$STUB_DIR; enc() { printf '%s' "$1" | tr '/:' '__'; }
find_ctr() { local c; for c in "$S"/ctr/*; do
  if [ "$c" = "$S/ctr/$1" ] || [ "$(cat "$c/id" 2>/dev/null)" = "$1" ]; then echo "$c"; return 0; fi; done; return 1; }
echo "$*" >> "$S/log"
if [ -n "${STUB_AFTER_LOOK:-}" ] && [[ "$*" == "inspect -f {{.Image}} "*built-* ]] \
  && mkdir "$S/looked" 2>/dev/null; then
  hook=$STUB_AFTER_LOOK; unset STUB_AFTER_LOOK
  rc=0; out=$("$0" "$@") || rc=$?
  bash -c "$hook" >> "$S/hook.log" 2>&1
  [ -z "$out" ] || echo "$out"
  exit "$rc"
fi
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
  pull) got=sha256:main; [ -z "${STUB_CONTAINERD:-}" ] || got=${!#}; got=${got##*@}
    if [ -n "${STUB_PULL_LATE:-}" ]; then   # fails after another job of the run has the image
      env -u STUB_PULL_LATE scripts/ci-image-once.sh record repo-toolchain:abc "$got"; exit 1
    fi
    [ -z "${STUB_PULL_FAILS:-}" ] || exit 1
    echo "$got" > "$S/tmp.$BASHPID"; mv "$S/tmp.$BASHPID" "$S/img/$(enc "${!#}")" ;;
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
    shift; while :; do case $1 in --pull) shift 2 ;; --name) n=$2; shift 2 ;; --label) l=$2; shift 2 ;; *) break ;; esac; done
    img=$1; [ -f "$S/img/$(enc "$1")" ] && img=$(cat "$S/img/$(enc "$1")")
    case $n in *build-lock*-beat) ;; *build-lock*) sleep "${STUB_LOCK_DELAY:-0}" ;; esac
    mkdir "$S/ctr/$n" 2>/dev/null || exit 1
    date -u +%Y-%m-%dT%H:%M:%SZ > "$S/ctr/$n/created"; echo "$img" > "$S/ctr/$n/image"
    echo "${l:-}" > "$S/ctr/$n/label"
    echo "c-$n-$BASHPID" | tee "$S/ctr/$n/id" ;;
  rm) [ -z "${STUB_RM_FAILS:-}" ] || { echo "removal is already in progress" >&2; exit 1; }
    c=$(find_ctr "$2") || exit 1; rm -f "$c/id" "$c/image" "$c/created" "$c/label"; rmdir "$c" ;;
  ps)   # ps -aq --filter label=<label>, or name=^<start of the name>
    for c in "$S"/ctr/*; do
      case $4 in
        name=^*) [[ ${c##*/} != "${4#name=^}"* ]] || cat "$c/id" ;;
        *) [ "label=$(cat "$c/label" 2>/dev/null)" != "$4" ] || cat "$c/id" ;;
      esac
    done ;;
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
# checked <tag> <id> <seconds> <exit status>: sets the tag, then checks it, as
# `make docker-build-toolchain` does.
CHECKED = r"""#!/bin/bash
echo "start $1" >> "$STUB_DIR/builds"
echo "$2" > "$STUB_DIR/img/$(printf '%s' "$1" | tr '/:' '__')"
sleep "$3"; echo "end $1" >> "$STUB_DIR/builds"; exit "$4"
"""


class Host:
    def __init__(self, d):
        self.d = d
        for s in ("img", "ctr", "bin", "repo/scripts"):
            os.makedirs(os.path.join(d, s))
        self.write("bin/docker", DOCKER)
        self.write("bin/build", BUILD)
        self.write("bin/checked", CHECKED)

    def write(self, name, text, mode=0o755):
        p = os.path.join(self.d, name)
        with open(p, "w") as f:
            f.write(text)
        os.chmod(p, mode)

    # The stale limit is far above the beat: on a loaded host a heartbeat comes
    # seconds late, and a live holder must not lose its lock to that. O5 sets a
    # short one, because it tests the limit itself.
    def env(self, run="1", **kw):
        e = {"PATH": os.path.join(self.d, "bin") + ":" + os.environ.get("PATH", "/usr/bin:/bin"),
             "STUB_DIR": self.d, "TMPDIR": self.d, "CI_STACK_PREFIX": "repo-ci-", "GITHUB_RUN_ID": run,
             "GITHUB_RUN_ATTEMPT": "1", "RUNNER_ENVIRONMENT": "self-hosted", "GITHUB_EVENT_NAME": "merge_group",
             "IMAGE_ONCE_POLL": "0.1", "IMAGE_ONCE_BEAT": "1", "IMAGE_ONCE_STALE": "60"}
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

    def name(self, image, run, **kw):
        """The tag run <run> uses for <image>: the shared one before v3."""
        rc, out = self.run("tag", image, run=run, **dict(RUN_TAG, **kw))
        return out.strip() if rc == 0 else image

    def forget(self, *names):
        for c in os.listdir(os.path.join(self.d, "ctr")):
            if any(n in c for n in names):
                shutil.rmtree(os.path.join(self.d, "ctr", c))

    def untag(self, tag):
        p = os.path.join(self.d, "img", re.sub("[/:]", "_", tag))
        if os.path.exists(p):
            os.remove(p)

    def locks(self):
        # Not the heartbeat: a `docker create` under way when the holder ends
        # can leave one. Without its lock it holds up nobody.
        return [c for c in os.listdir(os.path.join(self.d, "ctr")) if "build-lock" in c and not c.endswith("-beat")]


RUN_TAG = {"CI_IMAGE_RUN_TAG": "1"}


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
    rc, out = h.run("build", "r:1", "build", "r:1", "sha256:b", IMAGE_ONCE_STALE="3")
    check(rc == 0 and "removing the build lock" in out, f"O5 a dead holder's lock stays: {rc} {out}")
    # The holder renews its sign every beat; the stale time leaves it room on a busy host.
    res = finish([h.start("build", "r:2", "build", "r:2", "sha256:c", "28", IMAGE_ONCE_STALE="20")
                  for _ in range(2)])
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
DIGEST = "sha256:" + "a" * 64
MAIN = "ghcr.io/o/repo/toolchain@" + DIGEST


def pool_repo(h):
    if not os.path.exists(os.path.join(h.d, "bin/make")):
        h.write("bin/make", "#!/bin/sh\necho repo-toolchain:abc\n")
        os.symlink(ONCE, os.path.join(h.d, "repo/scripts/ci-image-once.sh"))


def pull_main(h, run="1", **kw):
    pool_repo(h)
    return subprocess.Popen(["bash", CACHE, "pull"], cwd=os.path.join(h.d, "repo"), text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            env=h.env(run, GITHUB_SERVER_URL="https://github.com", GITHUB_REPOSITORY="o/repo",
                                      CI_PULL_WAIT="0.3", CI_PULL_RETRY_WAIT="0", GHCR_TOKEN="x",
                                      **{"IMAGE_REF": MAIN, **kw}))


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
    out, rc = finish([pull_main(h, run="4", STUB_PULL_LATE="1", STUB_CONTAINERD="1")])[0]
    check(rc == 0 and h.image(TAG) == DIGEST, f"O12 dropped the image another job of the run has: {rc} {out}")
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
    check(len(ci) == 2 and ci[0] == ci[1] and len(reap) == 1, f"O14 image_lock copies: {len(ci)}, {len(reap)}")
    pre = ("lock=repo-ci-image-lock; lock_wait=60; dk() { docker \"$@\"; }; in_budget() { return 0; }\n")
    for name, fn in (("ci.yml", ci[0]), ("reaper", reap[0])):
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


def o15(h):
    h.run("build", "--own", "r:1", "--", "build", h.name("r:1", "1"), "sha256:a", **RUN_TAG)
    one, two = h.name("r:1", "1"), h.name("r:1", "2")
    look = f'docker image inspect -f "{{{{.Id}}}}" {one} > "$STUB_DIR/seen"; build {two} sha256:b'
    rc, out = h.run("build", "--own", "r:1", "--", "bash", "-c", look, run="2", **RUN_TAG)
    seen = open(os.path.join(h.d, "seen")).read().strip()
    check(rc == 0 and seen == "sha256:a", f"O15 run 1 has {seen or 'no image'} while run 2 builds: {rc} {out}")
    check(h.image(one) == "sha256:a", f"O15 run 1's tag names {h.image(one)} after run 2's build")
    check(h.image(two) == "sha256:b", f"O15 run 2's tag names {h.image(two)}")


def o16(h):
    one, two = h.name("r:1", "1"), h.name("r:1", "2")
    h.run("build", "--own", "r:1", "--", "build", one, "sha256:a", **RUN_TAG)
    # Run 2 holds the lock and is about to build; its make target builds only
    # what the daemon does not hold.
    make = (f'env GITHUB_RUN_ID=1 bash {ONCE} build --own r:1 -- false; '
            f'docker image inspect {two} >/dev/null 2>&1 || build {two} sha256:b')
    rc, out = h.run("build", "--own", "r:1", "--", "bash", "-c", make, run="2", **RUN_TAG)
    check(rc == 0 and h.image(two) == "sha256:b", f"O16 run 2 has {h.image(two)} as its build: {rc} {out}")
    rc, out = h.run("built", "r:1", run="2", **RUN_TAG)
    check(rc == 0 and h.image(two) == "sha256:b", f"O16 run 2 recorded {h.image(two)}: {rc} {out}")
    rc, out = h.run("built", "r:1", run="1", **RUN_TAG)
    check(rc == 0 and h.image(one) == "sha256:a", f"O16 run 1 has {h.image(one)}: {rc} {out}")


def pull_own(h, run, **kw):
    pool_repo(h)
    p = subprocess.Popen(["bash", CACHE, "pull"], cwd=os.path.join(h.d, "repo"), text=True, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, env=h.env(run, GITHUB_SERVER_URL="https://github.com",
                                                             GITHUB_REPOSITORY="o/repo", **dict(RUN_TAG, **kw)))
    out = p.communicate(timeout=60)[0]
    return p.returncode, out


def o17(h):
    two = h.name(TAG, "2")
    h.write("img/repo-toolchain_abc", "sha256:other\n", 0o644)
    sibling = f"scripts/ci-image-once.sh build --own {TAG} -- build {two} sha256:b"
    rc, out = pull_own(h, "2", STUB_AFTER_LOOK=sibling)
    check(h.builds() == [f"start {two}", f"end {two}"], f"O17 the sibling job did not build: {h.builds()}")
    check(h.image(two) == "sha256:b", f"O17 the sibling job lost its image: {h.image(two)}, {rc} {out}")


def o18(h):
    h.write("img/repo-toolchain_abc", "sha256:other\n", 0o644)
    rc, out = pull_own(h, "1")
    check(rc == 1 and h.image(TAG) == "sha256:other", f"O18 a merge_group run took or untagged {h.image(TAG)}: {rc} {out}")
    pr = h.name(TAG, "2")
    rc, out = pull_own(h, "2", GITHUB_EVENT_NAME="pull_request")
    check(rc == 0 and h.image(pr) == "sha256:other", f"O18 a pull request run has {h.image(pr)}: {rc} {out}")
    key = hashlib.sha256(TAG.encode()).hexdigest()[:16]
    os.mkdir(os.path.join(h.d, "ctr", f"repo-ci-build-lock-{key}"))
    h.write(f"ctr/repo-ci-build-lock-{key}/id", "c-lock\n", 0o644)
    out, rc = finish([pull_main(h, run="3", **RUN_TAG)])[0]
    three = h.name(TAG, "3")
    check(rc == 0 and h.image(three) == "sha256:main", f"O18 run 3 has {h.image(three)}: {rc} {out}")
    check(h.image(TAG) == "sha256:other", f"O18 the shared tag moved to {h.image(TAG)} under another job's lock")
    h.forget("build-lock")
    out, rc = finish([pull_main(h, run="4", **RUN_TAG)])[0]
    check(rc == 0 and h.image(TAG) == "sha256:main", f"O18 the shared tag names {h.image(TAG)}: {rc} {out}")
    check(h.image(pr) == "sha256:other" and not h.locks(), f"O18 run 2 has {h.image(pr)}, locks {h.locks()}")


def o19(h):
    mine = h.run("tag", "r:1", **RUN_TAG)
    check(mine == (0, "r:1-r1-1\n") and h.run("tag", "r:1-r1-1", **RUN_TAG) == mine, f"O19 tag: {mine}")
    check(h.run("tag", "r:1") == (0, "r:1\n"), "O19 tag without run tags")
    check(h.run("tag", "r:1", RUNNER_ENVIRONMENT="github-hosted", **RUN_TAG) == (0, "r:1\n"), "O19 tag, hosted")
    res = finish([h.start("build", "--own", t, "--", "build", "r:1-r1-1", "sha256:a", "1", **RUN_TAG)
                  for t in ("r:1", "r:1-r1-1") * 4])
    check(all(rc == 0 for _, rc in res) and len(h.builds()) == 2, f"O19 not one build: {h.builds()} {res}")
    check(h.image("r:1") == "sha256:a" and not h.locks(), f"O19 shared {h.image('r:1')}, locks {h.locks()}")
    rc, out = h.run("build", "r:1", "--", "build", "r:1-r2-1", "sha256:b", run="2", GITHUB_EVENT_NAME="pull_request", **RUN_TAG)
    check(rc == 0 and h.image("r:1-r2-1") == "sha256:a" and len(h.builds()) == 2, f"O19 pull request: {rc} {out}")
    rc, out = h.run("build", "r:1", "--", "build", "r:1-r3-1", "sha256:c", run="3", **RUN_TAG)
    check(rc == 0 and h.image("r:1-r3-1") == "sha256:c" and len(h.builds()) == 4, f"O19 merge_group: {rc} {out}")
    check(h.run("take", "r:1", RUNNER_ENVIRONMENT="github-hosted", **RUN_TAG)[0] == 1
          and h.run("take", "r:1")[0] == 1, "O19 take without a run tag passes")


def o20(h):
    run = "r:1-r1-1"
    h.run("build", "r:1", "--", "build", run, "sha256:a", **RUN_TAG)
    h.write("img/r_1", "sha256:other\n", 0o644)
    h.untag(run)
    check(h.run("built", "r:1", **RUN_TAG)[0] == 0 and h.image(run) == "sha256:a", "O20 the run tag is gone")
    h.forget("built-")
    check(h.run("built", "r:1", **RUN_TAG)[0] == 0 and h.image(run) == "sha256:a", "O20 the record is gone")
    h.forget("built-")
    h.untag(run)
    check(h.run("built", "r:1", **RUN_TAG)[0] == 0 and h.image(run) == "sha256:a", "O20 a job's mark is left")
    h.forget("built-", "used-")
    h.untag(run)
    check(h.run("built", "r:1", **RUN_TAG)[0] == 1 and h.image(run) is None, "O20 nothing is left")
    rc, out = h.run("build", "r:1", "--", "build", "r:1", "sha256:b", **RUN_TAG)
    check(rc == 1 and "TOOLCHAIN_IMAGE=" in out and not h.locks(), f"O20 a build of another tag: {rc} {out}")


def o22(h):
    run = "r:1-r1-1"
    first = h.start("build", "r:1", "--", "checked", run, "sha256:bad", "3", "7", **RUN_TAG)
    end = time.time() + 20
    while h.image(run) is None and time.time() < end:
        time.sleep(0.05)
    check(h.image(run) == "sha256:bad", "O22 the first build did not start")
    rc, out = h.run("built", "r:1", **RUN_TAG)
    check(rc == 1 and first.poll() is None, f"O22 built is true while the check runs: {rc} {out}")
    second = h.start("build", "r:1", "--", "build", run, "sha256:good", **RUN_TAG)
    (out1, rc1), (out2, rc2) = finish([first, second])
    check(rc1 == 7 and rc2 == 0 and h.image(run) == "sha256:good", f"O22 {rc1} {rc2} {h.image(run)}: {out1} {out2}")
    check(len(h.builds()) == 4 and not h.locks(), f"O22 builds {h.builds()}, locks {h.locks()}")
    rc, out = h.run("build", "r:1", "--", "checked", "r:1-r2-1", "sha256:bad", "0", "7", run="2", **RUN_TAG)
    check(rc == 7 and h.image("r:1-r2-1") is None, f"O22 a failed build left {h.image('r:1-r2-1')}: {rc} {out}")
    h.write("img/r_1-r3-1", "sha256:stopped\n", 0o644)
    rc, out = h.run("built", "r:1", run="3", **RUN_TAG)
    check(rc == 1, f"O22 built takes a stopped build's tag: {rc} {out}")
    # The command sees no tag of the stopped build; `make` would skip on it.
    look = 'docker image inspect "$1" >/dev/null 2>&1 || build "$1" sha256:new'
    rc, out = h.run("build", "r:1", "--", "bash", "-c", look, "_", "r:1-r3-1", run="3", **RUN_TAG)
    check(rc == 0 and h.image("r:1-r3-1") == "sha256:new", f"O22 run 3 has {h.image('r:1-r3-1')}: {rc} {out}")


def o23(h):
    pool_repo(h)
    other = "ghcr.io/o/repo/toolchain@sha256:" + "b" * 64

    def pulls():
        return sum(ln.startswith("pull ") for ln in open(os.path.join(h.d, "log")))
    for run, event in (("1", "merge_group"), ("2", "pull_request")):
        tag = h.name(TAG, run)
        h.run("build", TAG, "--", "build", tag, "sha256:own" + run, run=run, **RUN_TAG)
        out, rc = finish([pull_main(h, run=run, GITHUB_EVENT_NAME=event, **RUN_TAG)])[0]
        if event == "pull_request":
            check(rc == 1 and "is not the image of" in out, f"O23 {event}: a pull over another image: {rc} {out}")
            check(h.image(tag) == "sha256:own" + run, f"O23 {event}: the run lost its image: {h.image(tag)}")
        else:
            check(rc == 0 and h.image(tag) == "sha256:main", f"O23 {event}: the run has {h.image(tag)}: {rc} {out}")
    h.write("img/repo-toolchain_abc", "sha256:other\n", 0o644)
    pr = {"GITHUB_EVENT_NAME": "pull_request", **RUN_TAG}
    three = h.name(TAG, "3")
    out, rc = finish([pull_main(h, run="3", **pr)])[0]
    check(rc == 0 and h.image(three) == "sha256:main", f"O23 a pull request run has {h.image(three)}: {rc} {out}")
    n = pulls()
    h.untag(three)
    out, rc = finish([pull_main(h, run="3", STUB_PULL_FAILS="1", **pr)])[0]
    check(rc == 0 and h.image(three) == "sha256:main" and pulls() == n, f"O23 the next job: {rc}, {pulls() - n} pulls, {out}")
    out, rc = finish([pull_main(h, run="3", **dict(pr, IMAGE_REF=other, STUB_PULL_FAILS="1"))])[0]
    check(rc == 1 and pulls() > n, f"O23 another digest is taken for the pulled one: {rc} {out}")
    # The container of the pull holds another image than the run's record.
    (held,) = [c for c in os.listdir(os.path.join(h.d, "ctr")) if "pulled-3-1-" in c]
    digest = "sha256:" + held.rsplit("-", 1)[1]
    check(h.run("built", TAG, digest, run="3", **RUN_TAG)[0] == 0, "O23 the run does not know the image it pulled")
    h.write(f"ctr/{held}/image", "sha256:other\n", 0o644)
    rc, out = h.run("built", TAG, digest, run="3", **RUN_TAG)
    check(rc == 1, f"O23 another image than the record's is taken for the pulled one: {rc} {out}")


CURL = r"""#!/bin/bash
cat >/dev/null
case "$*" in
*ghcr.io/token*) echo '{"token":"T"}' ;;
*/manifests/*) printf 'HTTP/2 200\r\ndocker-content-digest: %s\r\n\r\n' "$STUB_DIGEST" ;;
esac
"""


def o24(h):
    pool_repo(h)
    h.write("bin/curl", CURL)
    log = os.path.join(h.d, "log")

    def pulls():
        return sum(ln.startswith("pull ") for ln in open(log))
    run = 0
    for event in ("merge_group", "push"):
        for ref in (MAIN, ""):   # with IMAGE_REF, and with the job's own lookup
            for store in ("1", ""):   # containerd image store, classic store
                run += 1
                r, what = str(run), f"O24 {event} ref={bool(ref)} containerd={bool(store)}"
                env = dict(RUN_TAG, GITHUB_EVENT_NAME=event, GITHUB_REF="refs/heads/main", IMAGE_REF=ref,
                           STUB_DIGEST=DIGEST, STUB_CONTAINERD=store)
                tag, good = h.name(TAG, r), DIGEST if store else "sha256:main"
                # Another job writes the run's record and the mark of a pull by
                # main's digest, both for its own image.
                h.write("img/" + re.sub("[/:]", "_", tag), "sha256:false\n", 0o644)
                rc, out = h.run("record", TAG, "sha256:false", DIGEST, run=r, **RUN_TAG)
                check(rc == 0 and h.run("built", TAG, DIGEST, run=r, **RUN_TAG)[0] == 0, f"{what}: no false record: {out}")
                out, rc = finish([pull_main(h, run=r, **dict(env, STUB_PULL_FAILS="1"))])[0]
                check(rc == 1, f"{what}: the false image is taken when the pull fails: {rc} {out}")
                h.write("img/" + re.sub("[/:]", "_", tag), "sha256:false\n", 0o644)
                out, rc = finish([pull_main(h, run=r, **env)])[0]
                check(rc == 0 and h.image(tag) == good, f"{what}: the run has {h.image(tag)}: {rc} {out}")
                if store:
                    n = pulls()
                    out, rc = finish([pull_main(h, run=r, **dict(env, STUB_PULL_FAILS="1"))])[0]
                    check(rc == 0 and h.image(tag) == good and pulls() == n,
                          f"{what}: main's image is not reused: {rc}, {pulls() - n} pulls, {out}")
                rc, out = h.run("build", "--own", TAG, "--", "build", tag, "sha256:b", run=r, **RUN_TAG)
                check(rc == 0 and h.builds() == [] and h.image(tag) == good, f"{what}: built again: {rc} {out}")
    # Nothing published: the run's own build is taken without a pull.
    tag, n = h.name(TAG, "20"), pulls()
    h.run("build", "--own", TAG, "--", "build", tag, "sha256:own", run="20", **RUN_TAG)
    rc, out = pull_own(h, "20")
    check(rc == 0 and h.image(tag) == "sha256:own" and pulls() == n, f"O24 the run's own build: {rc} {h.image(tag)} {out}")


def prerequisite_problems(name, text):
    """What O21 finds in one workflow, and the number of image builds."""
    probs, builds, job, before = [], 0, "", ""
    if 'CI_IMAGE_RUN_TAG: "1"' not in text:
        probs.append(f"{name} does not set CI_IMAGE_RUN_TAG")
    # Comments, step names and what an echo prints are no commands.
    lines = [re.sub(r'echo "::[^"]*"', "echo", ln) for ln in text.split("\n") if not re.match(r"\s*(#|(- )?name: )", ln)]
    for line in re.sub(r"\\\n\s*", " ", "\n".join(lines)).split("\n"):
        line = re.sub(r"\s{2,}# .*", "", line)   # LOCAL: a comment behind the code
        m = re.match(r"  ([a-z][a-z-]*):$", line)
        if m:
            job, before = m.group(1), ""
        for m in re.finditer(r"(?:^|[;|&({]|\s--|\bthen|\bdo|\belse|\brun:|\benv(?: \S+=\S+)*)\s*make\s+(?=(.*))", line):
            head, args = line[:m.start(1)], m.group(1)
            where = f"{name} {job}: make {args[:60]}"
            built = re.match(r"docker-build-(toolchain|it)\b", args)
            if re.match(r"-s (toolchain|it)-image\)", args):
                if 'ci-image-once.sh tag "$(' not in head:
                    probs.append(where + " names an image without the run's tag")
            elif "in-toolchain-image.sh" in head:
                pass
            elif built and (name, job) == ("ci.yml", "toolchain"):
                pass   # GitHub-hosted runners alone
            elif built:
                builds += 1
                var = {"toolchain": 'TOOLCHAIN_IMAGE="$', "it": 'IT_IMAGE="$'}[built.group(1)]
                if "ci-image-once.sh build " not in head or var not in args:
                    probs.append(where + " builds outside the helper or without the run's tag")
            elif re.match(r"-s it-shard-packages |deps-check$", args):
                pass   # LOCAL: go list alone, needs no image
            elif re.match(r'(integration-test(-walsync)?|"\$SOAK_TARGET")\s', args):   # LOCAL: -walsync
                if 'IT_IMAGE="$IT_IMAGE"' not in args or not re.search(r"ci-image-once\.sh build .*make docker-build-it", before):
                    probs.append(where + " can build the integration image itself")
            else:
                probs.append(where + " is no call this check knows")
        if re.search(r"\bdocker (buildx )?build\s", line):
            probs.append(f"{name} {job}: {line.strip()[:60]}")
        before += line + "\n"
    return probs, builds


def o21():
    for name, want in (("ci.yml", 15), ("nightly.yml", 1), ("scans.yml", 3)):   # LOCAL: the counts
        text = open(os.path.join(TOP, ".github", "workflows", name)).read()
        probs, builds = prerequisite_problems(name, text)
        failures.extend("O21 " + p for p in probs)
        check(builds == want, f"O21 {name}: {builds} image builds seen, want {want}")
        if name != "ci.yml":
            continue
        # The check sees a soak job that leaves the build to its target.
        soak = text.index("\n  soak:\n")
        cold = text[:soak] + re.sub(r"scripts/ci-image-once\.sh build[^\n]*\n\s*make docker-build-it", "true", text[soak:], count=1)
        check(cold != text and prerequisite_problems(name, cold)[0], "O21 a soak job without its build passes")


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
    check(n == 15, f"O10 {n} builds through the helper, want 15")   # LOCAL: the count


for t in (o1, o2, o3, o4, o4b, o5, o6, o7, o8, o9, o11, o12, o13, o14, o15, o16, o17, o18, o19, o20, o22, o23, o24):
    host(t)
o10()
o21()
if failures:
    print("\n".join("FAIL " + f for f in failures))
    raise SystemExit(1)
print("ok: ci-image-once.sh O1 to O24")
