#!/usr/bin/env bash
# ci-image-once.sh v2 (ci-template v1.91.1): `record`, and a tag two jobs set
# at the same moment. Docker replaces a tag by deleting it and creating it
# again, so of two `docker tag` calls for one tag one can fail with
# "AlreadyExists". v1 took that for "this run has no such image" and built an
# image main had already published. The tag is now read again and set again.
# v1 (ci-template v1.91.0): a runner host builds an image
# once per run, and never builds one image tag twice at the same time.
#
# On a GitHub-hosted runner the run's one build is handed over as an artifact
# (ci.yml v1.85.0). A self-hosted runner takes no artifact over the WAN,
# so each of its jobs built the image itself: N test jobs on one host ran N
# builds of one tag side by side, each unpacking its own copy of every layer.
#
#   ci-image-once.sh build [--own] <image> [--] <command> [args]
#       Runs the command, which must leave <image> in the daemon, unless this
#       run already built <image> on this host. Jobs that ask for the same
#       image at the same time wait for the one build and then use it. The
#       last failure of a build is the job's own exit status; after
#       IMAGE_ONCE_TRIES (2) failed builds in one run on one host the jobs
#       still waiting fail at once and name the image. --own: in a main or
#       merge_group run (CI_CACHE_CLASS, else the event) the tag is taken off
#       an image another run left before the command runs, because
#       `make docker-build-toolchain` builds nothing while the tag is held.
#   ci-image-once.sh built <image>
#       Exits 0 when this run built <image> on this host, and points the tag
#       at that very image id again; exits 1 otherwise. It never builds.
#   ci-image-once.sh record <image> <id>
#       v2: records <id>, which `ci-image-cache.sh pull` took from main's
#       published build, as this run's <image> on this host. From then on
#       `built` and `build` answer as if the run had built it, so no job of
#       the run takes the tag off it or builds it again.
#   ci-image-once.sh drop <image>
#       Takes the tag off its image, also when a container uses the image
#       (`docker image rm` refuses that). The image itself stays.
#
# On a GitHub-hosted runner `build` only runs the command and `built` exits 1:
# the host is the job's own.
#
# Trust: the record of a build is a created, never-started container
# <prefix>built-<run id>-<attempt>-<key>, made from the image id the build
# left. It names the run and the attempt, so an image that another run left
# under the tag, a pull request's for example, is never taken for this run's:
# a main or merge_group job still refuses it (ci-image-cache.sh `pull`), and
# `build` runs the command. The record also keeps `docker image rm` off the
# image while the run needs it; the reaper removes it by age like any other
# stale container (reap-stale-ci-stacks.sh).
#
# Lock: a created container <prefix>build-lock-<key>, one per image tag. Its
# holder renews <lock>-beat every IMAGE_ONCE_BEAT (30) seconds, so a build may
# take as long as the job allows; a lock whose holder has been silent for
# IMAGE_ONCE_STALE (300) seconds is removed by its id. The job's own timeout
# bounds the wait, IMAGE_ONCE_WAIT (5400 s) at the latest.
#
# Environment: CI_STACK_PREFIX (default <repository>-ci-), GITHUB_RUN_ID,
# GITHUB_RUN_ATTEMPT, RUNNER_ENVIRONMENT.
set -euo pipefail

die() { echo "::error::ci-image-once: $*" >&2; exit 1; }

usage='usage: ci-image-once.sh build [--own] <image> [--] <command> [args] | built <image> | record <image> <id> | drop <image>'
cmd=${1:-}
[ $# -eq 0 ] || shift
own=''
if [ "$cmd" = build ] && [ "${1:-}" = --own ]; then own=1; shift; fi
image=${1:-}
[ -n "$cmd" ] && [ -n "$image" ] || die "$usage"
shift
[ "${1:-}" != -- ] || shift
case $cmd in
  build) [ $# -gt 0 ] || die "$usage" ;;
  built | drop) ;;
  record) [ $# -eq 1 ] || die "$usage" ;;
  *) die "$usage" ;;
esac

if [ "${RUNNER_ENVIRONMENT:-}" = github-hosted ] && [ "$cmd" != drop ]; then
  [ "$cmd" = build ] || exit 1
  exec "$@"
fi
if [ -n "$own" ]; then
  case ${CI_CACHE_CLASS:-${GITHUB_EVENT_NAME:-}} in
    main | mq | push | schedule | merge_group) ;;
    *) own='' ;;
  esac
fi

beat=${IMAGE_ONCE_BEAT:-30}
stale=${IMAGE_ONCE_STALE:-300}
wait_max=${IMAGE_ONCE_WAIT:-5400}
tries=${IMAGE_ONCE_TRIES:-2}
repo=${GITHUB_REPOSITORY:-local}
prefix=${CI_STACK_PREFIX:-${repo##*/}-ci-}
key=$(printf '%s' "$image" | sha256sum | cut -c1-16)
run="${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-1}"
record="${prefix}built-$run-$key"
failed="${prefix}buildfailed-$run-$key"
lock="${prefix}build-lock-$key"
base="${prefix}image-lock:base"   # the empty image of ci.yml's image lock
lock_id=''
beat_pid=''

empty_image() {
  docker image inspect "$base" >/dev/null 2>&1 \
    || head -c 1024 /dev/zero | docker import - "$base" >/dev/null 2>&1 || true
}

# mark <name>: a created, never-started container of the empty image; prints
# its id. Fails when the name is taken.
mark() {
  empty_image
  docker create --pull never --name "$1" "$base" true 2>/dev/null
}

# age <container>: seconds since it was created; fails when there is none.
age() {
  local at t
  at=$(docker inspect -f '{{.Created}}' "$1" 2>/dev/null) || return 1
  t=$(date -d "$at" +%s 2>/dev/null) || return 1
  echo $(($(date +%s) - t))
}

# retag <id>: the tag names <id> after it. Another job may set or remove the
# same tag at that moment, which makes `docker tag` fail: look and try again.
retag() {
  local n
  for n in 1 2 3 4 5; do
    [ "$(docker image inspect -f '{{.Id}}' "$image" 2>/dev/null || true)" != "$1" ] || return 0
    if docker tag "$1" "$image" >/dev/null 2>&1; then return 0; fi
    [ "$n" -eq 5 ] || sleep "${IMAGE_ONCE_RETRY:-1}"
  done
  return 1
}

# built: this run's record names an image id the daemon holds; the tag is
# pointed at it again when another job moved or removed it.
built() {
  local id
  id=$(docker inspect -f '{{.Image}}' "$record" 2>/dev/null) || return 1
  [ -n "$id" ] || return 1
  retag "$id"
}

# drop: the tag moves to the empty image, which has a second name, and goes.
# Two jobs may drop one tag at the same time: gone is gone, whoever did it.
drop() {
  local n
  for n in 1 2 3 4 5; do
    docker image inspect "$image" >/dev/null 2>&1 || return 0
    empty_image
    if docker tag "$base" "$image" >/dev/null 2>&1 && docker image rm "$image" >/dev/null 2>&1; then return 0; fi
    [ "$n" -eq 5 ] || sleep "${IMAGE_ONCE_RETRY:-1}"
  done
  ! docker image inspect "$image" >/dev/null 2>&1
}

# shellcheck disable=SC2329 # the EXIT trap calls it
release() {
  if [ -n "$beat_pid" ]; then
    kill "$beat_pid" 2>/dev/null || true
    wait "$beat_pid" 2>/dev/null || true
    beat_pid=''
  fi
  if [ -n "$lock_id" ]; then
    docker rm "$lock-beat" >/dev/null 2>&1 || true
    docker rm "$lock_id" >/dev/null 2>&1 || true
    lock_id=''
  fi
}

# The holder's sign of life. It ends with the script, also when the script is
# killed and runs no trap.
heartbeat() {
  while sleep "$beat" && kill -0 "$1" 2>/dev/null; do
    docker rm "$lock-beat" >/dev/null 2>&1 || true
    mark "$lock-beat" >/dev/null || true
  done
}

# failures: how many builds of this image failed in this run on this host.
failures() {
  local n=0
  while docker inspect -f '{{.Id}}' "$failed-$((n + 1))" >/dev/null 2>&1; do n=$((n + 1)); done
  echo "$n"
}

give_up_after_tries() {
  if [ "$(failures)" -ge "$tries" ]; then
    die "the build of $image failed $tries times in this run on this host; the first jobs that built it show why"
  fi
}

if [ "$cmd" = built ]; then
  built || exit 1
  echo "ci-image-once: this run already has $image on this host"
  exit 0
fi

if [ "$cmd" = record ]; then
  docker create --pull never --name "$record" "$1" true >/dev/null 2>&1 \
    || docker inspect -f '{{.Id}}' "$record" >/dev/null 2>&1 \
    || die "no record of $image ($1)"
  exit 0
fi

if [ "$cmd" = drop ]; then
  drop || die "the tag $image could not be taken off its image"
  exit 0
fi

trap release EXIT
trap 'exit 143' TERM INT HUP
begin=$SECONDS
said=''
quiet=''   # the lock id seen without a sign of life, and when
quiet_at=0
while :; do
  if built; then
    echo "ci-image-once: this run already has $image on this host; no second build"
    exit 0
  fi
  give_up_after_tries
  if lock_id=$(mark "$lock"); then break; fi
  lock_id=''
  if [ -z "$said" ]; then
    echo "ci-image-once: another job on this host builds $image; waiting for it"
    said=1
  fi
  # Stale: the lock is old and its sign of life is old or gone. A holder
  # replaces the sign, so one missing look proves nothing: it must stay so
  # for two beats, on the same lock.
  held=$(docker inspect -f '{{.Id}}' "$lock" 2>/dev/null) || held=''
  if [ -n "$held" ] && lock_age=$(age "$lock") && [ "$lock_age" -ge "$stale" ] \
    && { ! beat_age=$(age "$lock-beat") || [ "$beat_age" -ge "$stale" ]; }; then
    if [ "$quiet" != "$held" ]; then
      quiet=$held
      quiet_at=$SECONDS
    elif [ $((SECONDS - quiet_at)) -ge $((2 * beat)) ]; then
      echo "ci-image-once: removing the build lock $lock, whose holder gave no sign for ${stale}s"
      docker rm "$held" >/dev/null 2>&1 || true
      quiet=''
      continue
    fi
  else
    quiet=''
  fi
  [ $((SECONDS - begin)) -lt "$wait_max" ] || die "waited ${wait_max}s for the build of $image on this host"
  sleep "${IMAGE_ONCE_POLL:-3}"
done

docker rm "$lock-beat" >/dev/null 2>&1 || true
heartbeat "$$" </dev/null >/dev/null 2>&1 &
beat_pid=$!

# The build that held the lock before may have been this run's.
if built; then
  echo "ci-image-once: this run already has $image on this host; no second build"
  exit 0
fi
# It may also have failed after this job counted and before it took the lock.
give_up_after_tries
if [ -n "$own" ]; then
  drop || die "the tag $image is held by another run's image and could not be taken off it"
fi
rc=0
"$@" || rc=$?
if [ "$rc" -eq 0 ]; then
  id=$(docker image inspect -f '{{.Id}}' "$image" 2>/dev/null) \
    || die "the build ended without an error, but the daemon holds no $image"
  docker rm "$record" >/dev/null 2>&1 || true
  docker create --pull never --name "$record" "$id" true >/dev/null 2>&1 \
    || echo "::warning title=image-once::no record of $image; the run's next job on this host builds it again"
  echo "ci-image-once: built $image ($id) for this run's jobs on this host"
  exit 0
fi
mark "$failed-$(($(failures) + 1))" >/dev/null || true
echo "::error::ci-image-once: building $image failed (exit $rc)" >&2
exit "$rc"
