#!/usr/bin/env bash
# Run a command in the toolchain image against a COPY of the checkout.
#
#   usage: scripts/in-toolchain-image.sh <image> <command...>
#   e.g.   scripts/in-toolchain-image.sh go-quicraft-toolchain:abc make build
#
# in-toolchain-template: v10 (v9 was ci-template v1.90.0; v8 was ci-template v1.85.3; v7 was v1.85.0; v6 was v1.36; v5 was v1.34.1).
# v10: two host bounds. IN_IMAGE_CPUS_MAX (default 8) caps --cpus, GOMAXPROCS
#   and -p: a runner unit with no CPU quota otherwise gives the stage every core
#   of the host, and a few jobs at once overload it. CI_CGROUP_PARENT (default ci.slice) is the container's
#   --cgroup-parent, so the host's CI slice bounds all stages together.
# v9: the pids bound is 16384; it was 4096. The bound counts threads (cgroup
#   v2), and a stage whose Go tools fork many processes passed 4096 on the
#   hosts with many cores: the fork then fails with "resource temporarily
#   unavailable" ("fork/exec ...") and the stage goes red for no code fault.
#   An IN_IMAGE_... setting is not offered: the bound is a safety limit, not a
#   tuning value.
# v8: a `pr` or `mq` volume that is nearly empty is seeded too, not only an
#   empty one: each kind (gobuild, golangci, gomod) is copied from main's
#   when the class's holds less than SEED_MIN_KIB (512 MiB) and less than a
#   quarter of main's, so a volume a cancelled or failed first run left with
#   a few files no longer runs cold (a go-quicbaas lint ran 29 minutes on an
#   81 MiB pr volume). The quarter keeps a seeded volume from being copied
#   again until main's grows fourfold.
# v7 (Tenant Agent, ruling 1906 and the cache trust split):
# - CI_CACHE_CLASS takes `mq` for a merge_group run beside `main` (a push or
#   a schedule on main) and `pr` (everything else). A merge group is about
#   to become main, so it never shares the `pr` caches a pull request
#   writes. A `pr` or `mq` volume that is still empty is seeded once from
#   main's, which the helper mounts read-only: both read main's cache, write
#   only their own, and no class but main ever writes main's.
# - CI_GO_CACHE_DIR (a GitHub-hosted job's restored Actions cache, ci.yml
#   v1.85.0): when set, the stage binds <dir>/gobuild, <dir>/golangci and,
#   on a bridge stage, <dir>/gomod in place of the named volumes, owned by
#   IN_IMAGE_UID for the run. The job saves the directory only on main. Ships beside ci.yml; copy it to
# scripts/ with the workflow. From go-quicraft's scripts/in-toolchain-image.sh
# (a141c3c), with the container prefix and uid taken from the environment.
#
# How CI runs a stage in the devcontainer image (handbook ci-standard.md §2). A
# CI runner reaches its Docker daemon through a socket, so a bind mount would
# resolve on the daemon's host, where the checkout does not exist. This
# creates the container, streams the checkout into it (`.git` included: the
# releasability tests read it) owned by the image's non-root user, then starts
# it and returns the command's exit status. It works the same against a local
# daemon; on a workstation `make docker-run CMD=...` (bind mount) is the
# shorter path.
#
# The container keeps the integration service's posture where a copy-in allows
# it: every capability dropped, no-new-privileges, the same ulimits and pid
# bound, a non-root user, no network. The root filesystem is writable only
# because `docker cp` cannot write into a read-only one.
#
# IN_IMAGE_NETWORK=bridge gives the container a network, for the stages that
# must reach one: `make deps-check` asks the module proxy for the newest
# releases, and `make security` fetches the vulnerability databases. Only then
# are GOPROXY reopened, a writable module cache mounted (below; /tmp/gomodcache
# with CI_CACHE=off), and the forge credentials passed through, by NAME from
# this environment (the four variables dependency-resolution.md §6 has the
# runner inject), so no token ever appears on a command line.
#
# v2 (ci-template v1.22): the caches live in named
# volumes on the daemon's host (ci-standard.md §6), never in the container's
# writable layer or its 3 GB /tmp: GOCACHE at /cache/gobuild and
# GOLANGCI_LINT_CACHE at /cache/golangci for every stage, and, for a bridge
# stage, GOMODCACHE at /cache/gomod (a no-network stage keeps the image's own
# read-only module cache, so it still proves the image works offline). The
# volumes are <CI_STACK_PREFIX>cache-<class>-{gobuild,golangci,gomod}, one set
# per repo, trust class and daemon host, kept across jobs. CI_CACHE_CLASS
# (default pr) is `main` only for a push to main, so a pull request never
# writes a cache that main's build reads. A new volume's root is given to
# IN_IMAGE_UID by a helper container holding CHOWN and nothing else.
# scripts/trim-ci-caches.sh bounds their size. CI_CACHE=off mounts none (v1).
#
# v3 (ci-template v1.22.2): the
# stage runs in this sibling container, so the sibling holds the job slot's
# CPU bound. The job container's cgroup cpu.max gives it (rounded up; nproc
# when the job has no quota; IN_IMAGE_CPUS overrides), and the sibling gets
# --cpus N with GOMAXPROCS=N and GOFLAGS=-p=N. golangci-lint's default
# concurrency follows the container CPU quota, so lint takes N with no flag.
# From v10 the number is never above IN_IMAGE_CPUS_MAX.
#
# v4 (ci-template v1.29.4):
# - The sibling holds the job slot's memory bound the same way. The job container's cgroup
#   memory.max (8g when the job has no limit; IN_IMAGE_MEMORY, a size such as
#   12g, overrides) becomes --memory, and --memory-swap is set to the same
#   size, so the stage gets no swap: a stage that outgrows it is OOM-killed and
#   fails, instead of swapping the shared runner host. A 16g job slot gives 16g.
# - Go's build and link scratch is on disk, not the 3 GB /tmp tmpfs: `make coverage` links cgo test binaries in $WORK and filled
#   /tmp (ENOSPC "final link failed") in Devcontainer
#   jobs. An anonymous volume on the image's /var/tmp (IN_IMAGE_SCRATCH
#   overrides the path) is TMPDIR and GOTMPDIR; it is on the daemon's data disk,
#   and cleanup's `docker rm -v` removes it. A scratch directory the image
#   lacks, or the run's user cannot write, fails the stage by name.
# - A bridge stage's GOPROXY puts DEVCACHE_GOPROXY (a Go module proxy cache)
#   first when the runner sets it: <DEVCACHE_GOPROXY>|https://proxy.golang.org,
#   so a miss or an unreachable cache falls through to the public proxy.
#   GOPRIVATE travels with it, so a private path never reaches either proxy.
#   Unset, the chain is https://proxy.golang.org. There is no `direct` entry
#   (v5, dependency-resolution.md, "No direct fetch, anywhere"); a private
#   path is fetched by GOPRIVATE/GONOPROXY, never through GOPROXY.
# - v6 (ci-template v1.36): a bridge stage also takes TRIVY_DB_REPOSITORY,
#   TRIVY_JAVA_DB_REPOSITORY and TRIVY_INSECURE when the runner sets them (the
#   self-hosted pools name the dev-cache ghcr mirror first, the public
#   repositories after), so trivy's databases come from the LAN.
#
# The container is named <CI_STACK_PREFIX>tc-<pid>-<random>, under the prefix
# scripts/reap-stale-ci-stacks.sh reaps (default <checkout dir>-ci-, which in CI
# is <repo>-ci-), and is removed on every exit. IN_IMAGE_UID is the non-root
# uid the command runs as (default 10001; devcontainer.md §5: any non-root uid).
set -euo pipefail

# v8: the size under which a pr or mq cache volume counts as nearly empty.
SEED_MIN_KIB=524288

if [ "$#" -lt 2 ]; then
  echo "usage: $0 <image> <command...>" >&2
  exit 2
fi
image=$1
shift
network=${IN_IMAGE_NETWORK:-none}
case $network in
  none | bridge) ;;
  *) echo "IN_IMAGE_NETWORK must be none or bridge: $network" >&2; exit 2 ;;
esac

uid=${IN_IMAGE_UID:-10001}
case $uid in
  "" | 0 | *[!0-9]*) echo "IN_IMAGE_UID must be a non-root numeric uid: $uid" >&2; exit 2 ;;
esac
prefix=${CI_STACK_PREFIX:-$(basename "$PWD")-ci-}
name="${prefix}tc-$$-${RANDOM}"
cache=${CI_CACHE:-on}
case $cache in
  on | off) ;;
  *) echo "CI_CACHE must be on or off: $cache" >&2; exit 2 ;;
esac
class=${CI_CACHE_CLASS:-pr}
case $class in
  pr | mq | main) ;;
  *) echo "CI_CACHE_CLASS must be pr, mq or main: $class" >&2; exit 2 ;;
esac
cpus=${IN_IMAGE_CPUS:-}
if [ -z "$cpus" ]; then
  quota=max period=100000
  if [ -r /sys/fs/cgroup/cpu.max ]; then read -r quota period < /sys/fs/cgroup/cpu.max; fi
  case $quota in
    max | "" | *[!0-9]*) cpus=$(nproc) ;;
    *) cpus=$(((quota + period - 1) / period)) ;;
  esac
fi
# require_cpu_count exits 2 unless $2 is a decimal integer from 1 to 999999
# with no leading zero: a longer value would make the -gt below fail quietly.
require_cpu_count() {
  if ! [[ $2 =~ ^[1-9][0-9]{0,5}$ ]]; then
    echo "$1 must be a positive integer from 1 to 999999: $2" >&2
    exit 2
  fi
}
require_cpu_count IN_IMAGE_CPUS "$cpus"
# v10: the cap holds whatever the cgroup, nproc or IN_IMAGE_CPUS gives.
cpus_max=${IN_IMAGE_CPUS_MAX:-8}
require_cpu_count IN_IMAGE_CPUS_MAX "$cpus_max"
if [ "$cpus" -gt "$cpus_max" ]; then cpus=$cpus_max; fi
# LOCAL: the daemon refuses --cpus above its own CPU count, and the job
# container can see more CPUs than the daemon that runs the stage (a pooled
# runner host), so the bound is capped at the daemon's NCPU when it reports one.
daemon_cpus=$(docker info --format '{{.NCPU}}' 2>/dev/null || true)
case $daemon_cpus in
  "" | 0 | *[!0-9]*) ;;
  *) if [ "$cpus" -gt "$daemon_cpus" ]; then cpus=$daemon_cpus; fi ;;
esac
# v10: set CI_CGROUP_PARENT empty to pass no --cgroup-parent. Each /-separated
# part starts with a letter, a digit or an underscore, so an empty, dot or
# dash-led part is refused.
cgroup_parent=${CI_CGROUP_PARENT-ci.slice}
cgroup_parent_re='^/?[A-Za-z0-9_][A-Za-z0-9_.@:-]*(/[A-Za-z0-9_][A-Za-z0-9_.@:-]*)*$'
if [ -n "$cgroup_parent" ] && ! [[ $cgroup_parent =~ $cgroup_parent_re ]]; then
  echo "CI_CGROUP_PARENT must be a cgroup name or path such as ci.slice or /ci/builds, or empty: $cgroup_parent" >&2
  exit 2
fi
memory=${IN_IMAGE_MEMORY:-}
if [ -z "$memory" ]; then
  limit=max
  if [ -r /sys/fs/cgroup/memory.max ]; then read -r limit < /sys/fs/cgroup/memory.max; fi
  case $limit in
    max | "" | *[!0-9]*) memory=8g ;;
    *) memory=$limit ;;
  esac
fi
if ! [[ $memory =~ ^[1-9][0-9]*[mg]?$ ]]; then
  echo "IN_IMAGE_MEMORY must be a size in bytes, m or g, e.g. 16g: $memory" >&2
  exit 2
fi
scratch=${IN_IMAGE_SCRATCH:-/var/tmp}
case $scratch in
  /*) ;;
  *) echo "IN_IMAGE_SCRATCH must be an absolute path: $scratch" >&2; exit 2 ;;
esac
args=(
  --name "$name"
  --cpus "$cpus"
  --env GOMAXPROCS="$cpus"
  --env GOFLAGS="-p=$cpus"
  --init
  --cap-drop ALL
  --security-opt no-new-privileges:true
  --pids-limit 16384
  --memory "$memory"
  --memory-swap "$memory"
  --ulimit memlock=67108864:67108864
  --ulimit core=1048576:1048576
  --ulimit nofile=65536:65536
  --tmpfs "/tmp:rw,exec,nosuid,nodev,size=3g,mode=1777"
  # Go's build and link scratch on disk, not the tmpfs (v4, above).
  -v "$scratch"
  --env TMPDIR="$scratch"
  --env GOTMPDIR="$scratch"
  --network "$network"
  --user "$uid:$uid"
  --workdir /src
  --env HOME=/tmp
  --env CI="${CI:-}"
)
if [ -n "$cgroup_parent" ]; then args+=(--cgroup-parent "$cgroup_parent"); fi
modcache=/tmp/gomodcache
if [ "$cache" = on ] && [ -n "${CI_GO_CACHE_DIR:-}" ]; then
  # v7: the hosted Actions cache directory, bound in place of the volumes.
  case $CI_GO_CACHE_DIR in
    /*) ;;
    *) echo "CI_GO_CACHE_DIR must be an absolute path: $CI_GO_CACHE_DIR" >&2; exit 2 ;;
  esac
  mkdir -p "$CI_GO_CACHE_DIR/gobuild" "$CI_GO_CACHE_DIR/golangci" "$CI_GO_CACHE_DIR/gomod"
  docker run --rm --network none --cap-drop ALL --cap-add CHOWN \
    --security-opt no-new-privileges:true --user 0:0 -v "$CI_GO_CACHE_DIR:/c" \
    "$image" chown -R "$uid:$uid" /c/gobuild /c/golangci /c/gomod >/dev/null
  args+=(
    -v "$CI_GO_CACHE_DIR/gobuild:/cache/gobuild" --env GOCACHE=/cache/gobuild
    -v "$CI_GO_CACHE_DIR/golangci:/cache/golangci" --env GOLANGCI_LINT_CACHE=/cache/golangci
  )
  if [ "$network" = bridge ]; then
    args+=(-v "$CI_GO_CACHE_DIR/gomod:/cache/gomod")
    modcache=/cache/gomod
  fi
elif [ "$cache" = on ]; then
  vols="${prefix}cache-${class}"
  main="${prefix}cache-main"
  # v8: a pr or mq volume that is empty or nearly empty (under SEED_MIN_KIB
  # and under a quarter of main's, by du -sk) starts from main's (read-only
  # here); main's is never mounted writable by another class.
  seed=
  if [ "$class" != main ]; then
    seed="for k in gobuild golangci gomod; do [ -d /m/\$k ] || continue; c=\$(du -sk /c/\$k 2>/dev/null | cut -f1); m=\$(du -sk /m/\$k 2>/dev/null | cut -f1); c=\${c:-0}; m=\${m:-0}; if [ -n \"\$(ls -A /c/\$k 2>/dev/null)\" ]; then [ \"\$c\" -lt $SEED_MIN_KIB ] && [ \$((c * 4)) -lt \"\$m\" ] || continue; fi; cp -a /m/\$k/. /c/\$k/ 2>/dev/null || true; done; "
  fi
  margs=()
  if [ -n "$seed" ]; then
    margs=(-v "$main-gobuild:/m/gobuild:ro" -v "$main-golangci:/m/golangci:ro" -v "$main-gomod:/m/gomod:ro")
  fi
  docker run --rm --network none --cap-drop ALL --cap-add CHOWN \
    --security-opt no-new-privileges:true --user 0:0 \
    -v "$vols-gobuild:/c/gobuild" -v "$vols-golangci:/c/golangci" -v "$vols-gomod:/c/gomod" "${margs[@]}" \
    "$image" sh -c "${seed}for d in /c/*; do [ \"\$(stat -c %u:%g \"\$d\")\" = $uid:$uid ] || chown -R $uid:$uid \"\$d\"; done" >/dev/null
  args+=(
    -v "$vols-gobuild:/cache/gobuild" --env GOCACHE=/cache/gobuild
    -v "$vols-golangci:/cache/golangci" --env GOLANGCI_LINT_CACHE=/cache/golangci
  )
  if [ "$network" = bridge ]; then
    args+=(-v "$vols-gomod:/cache/gomod")
    modcache=/cache/gomod
  fi
fi
if [ "$network" = bridge ]; then
  # The baked module cache is read-only to the run's user and holds only the
  # root module's build list; the nested modules deps-check walks fetch more.
  # The module cache first when the runner sets DEVCACHE_GOPROXY (v4, above).
  args+=(--env "GOPROXY=${DEVCACHE_GOPROXY:+$DEVCACHE_GOPROXY|}https://proxy.golang.org" --env "GOMODCACHE=$modcache")
  # ci-template v1.36: the Trivy database repositories the runner sets (the
  # dev-cache ghcr mirror on the LAN first, the public ones after) travel
  # with the stage, so `make security` and `trivy image` fetch the vulnerability
  # and Java databases from the LAN instead of the internet.
  for v in GOPRIVATE GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0 \
    TRIVY_DB_REPOSITORY TRIVY_JAVA_DB_REPOSITORY TRIVY_INSECURE; do
    if [ -n "${!v:-}" ]; then args+=(--env "$v"); fi
  done
fi

cleanup() { docker rm -f -v "$name" >/dev/null 2>&1 || true; }
trap cleanup EXIT

# A scratch directory the image lacks, or the run's user cannot write, fails
# the stage here by name, not later as a tool's ENOSPC or EACCES.
# shellcheck disable=SC2016 # expands in the container, not here
guard='[ -d "$TMPDIR" ] && [ -w "$TMPDIR" ] || { echo "in-toolchain-image: scratch directory $TMPDIR is missing or not writable" >&2; exit 2; }'
docker create "${args[@]}" "$image" sh -c "$guard; $*" >/dev/null
tar -C "$PWD" --owner="$uid" --group="$uid" --numeric-owner -cf - . |
  docker cp -a - "$name:/src"
docker start -a "$name"
