#!/usr/bin/env bash
# ci-image-once.sh v6: a runner host builds an image once per pull request run,
# and never builds one image tag twice at the same time. With run tags a job of
# a main or merge_group run uses only an image it pulled or built itself.
#
# On a GitHub-hosted runner the run's one build is handed over as an artifact
# (ci.yml). A pool runner takes no artifact over the WAN, so without this script
# each of its jobs would build the image itself: N test jobs on one host would
# run N builds of one tag side by side, each unpacking its own copy of every
# layer.
#
# A run tag alone proves nothing: a build sets its tag before it checks the
# image. A job takes the run's image only by a record, which a finished build or
# a pull of this run made; a tag a stopped or failed build left is taken off.
# Ships with ci-image-cache.sh v18 or later.
#
# A record is a container, and whoever reaches the Docker daemon can make one.
# With run tags a main or merge_group job (the trust classes `main` and `mq`)
# therefore reads no record and no tag another job made. It has a name of its
# own, <image>-j<random>-r<run id>-<attempt>, and keeps the id of the image it
# built or pulled in its own directory, $RUNNER_TEMP/ci-image-once-<run
# id>-<attempt>, which the runner empties for each job. So each such job builds
# the image when it could not pull it, one after the other on a host, and a
# later step of the job finds the job's own image. The legs of a matrix job
# have the same job id, and still a name each.
#
# With CI_IMAGE_RUN_TAG=1 in the workflow's environment every command works on
# the run tag <image>-r<run id>-<attempt>, or on the job's own name above. The
# shared tag <image>, which every run on the host names alike, is then a cache
# and nothing else: it is read once, by image id, and set only under the build
# lock, and no job takes it off its image: another run's jobs may be about to
# start a container by it, and a run holding the lock could find another run's
# image under it. Without the variable, and on a GitHub-hosted runner, run tag
# and shared tag are one name.
#
# Two jobs may set one tag at the same moment. Docker replaces a tag by deleting
# it and creating it again, so of two `docker tag` calls for one tag one can
# fail with "AlreadyExists"; the tag is then read again and set again.
#
#   ci-image-once.sh tag <image>
#       Prints the name this job uses for <image>: the run tag, a main or
#       merge_group job's own name, or <image> itself where there is none. The
#       caller hands it to `make` (TOOLCHAIN_IMAGE=, IT_IMAGE=) and to
#       `docker`. Every other command takes either name.
#   ci-image-once.sh build [--own] <image> [--] <command> [args]
#       Runs the command, which must leave the run tag in the daemon, unless
#       this run already has <image> on this host. Jobs that ask for the same
#       image at the same time wait for the one build and then use it. The
#       last failure of a build is the job's own exit status; after
#       IMAGE_ONCE_TRIES (2) failed builds in one run on one host the jobs
#       still waiting fail at once and name the image. With run tags the trust
#       class (CI_CACHE_CLASS, else the event) decides whether the image under
#       the shared tag will do: a pull request's run takes it; each job of a
#       main or merge_group run builds, once in the job. --own matters without
#       run tags only: in a main or merge_group run the tag is taken off an
#       image another run left before the command runs, because `make
#       docker-build-toolchain` builds nothing while the tag is held.
#   ci-image-once.sh built <image> [<digest>]
#       Exits 0 when this run has <image> on this host, and points the run tag
#       at that very image id again; exits 1 otherwise. It never builds. With
#       <digest> (sha256:...) it exits 0 only when a job of this run recorded
#       the run's image for that digest. For a main or merge_group job with run
#       tags "this run" is the job itself, here and below.
#   ci-image-once.sh take <image>
#       Makes the image under the shared tag this run's <image>; exits 1 when
#       there is none, and always in a main or merge_group job.
#   ci-image-once.sh record <image> <id> [<digest>]
#       Records <id>, which `ci-image-cache.sh pull` took from main's
#       published build, as this run's <image> on this host. From then on
#       `built` and `build` answer as if the run had built it. The first
#       record of a run on a host stands. With <digest>, the digest <id> was
#       pulled by, a first record of another image is no success: exit 3 in a
#       pull request run. In a main or merge_group run <id> replaces it: main's
#       published image goes before anything a record on this host names. With
#       run tags such a job notes <id> for itself alone, in place of what it had.
#   ci-image-once.sh share <image> <id>
#       Sets the shared tag to <id> when the build lock is free; otherwise the
#       lock's holder sets it, and nothing is done here.
#   ci-image-once.sh drop <image>
#       Takes the run tag off its image, also when a container uses the image
#       (`docker image rm` refuses that). The image itself stays.
#
# On a GitHub-hosted runner `build` only runs the command, and `built`, `take`,
# `record` and `share` exit 1: the host is the job's own.
#
# Trust: the record of a build is a created, never-started container
# <prefix>built-<run id>-<attempt>-<key>, made from the image id the build
# left. It names the run and the attempt, so an image that another run left
# under the tag, a pull request's for example, is never taken for this run's:
# a main or merge_group job still refuses it (ci-image-cache.sh `pull`), and
# `build` runs the command. Without run tags such a job does take the record of
# its own run. The record also keeps `docker image rm` off the
# image while the run needs it; the reaper removes it by age like any other
# stale container (reap-stale-ci-stacks.sh).
#
# Use: with run tags the record, and one container <prefix>used-... for each
# job that asked for the image, carry the label ci.run-image=<tag>, the run tag
# or the job's own name, which ends like a run tag. The reaper removes such a tag
# when no container carries its label any more, so the tag stays for as long as a
# job that asked for it may still run.
#
# Lock: a created container <prefix>build-lock-<key>, one per image tag. Its
# holder renews <lock>-beat every IMAGE_ONCE_BEAT (30) seconds, so a build may
# take as long as the job allows; a lock whose holder has been silent for
# IMAGE_ONCE_STALE (300) seconds is removed by its id. The job's own timeout
# bounds the wait, IMAGE_ONCE_WAIT (5400 s) at the latest.
#
# Environment: CI_IMAGE_RUN_TAG (1: run tags), CI_STACK_PREFIX (default
# <repository>-ci-), GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT, GITHUB_EVENT_NAME,
# CI_CACHE_CLASS, RUNNER_ENVIRONMENT, RUNNER_TEMP (a main or merge_group job with run tags needs it).
set -euo pipefail

die() { echo "::error::ci-image-once: $*" >&2; exit 1; }

usage='usage: ci-image-once.sh tag <image> | build [--own] <image> [--] <command> [args] | built <image> [<digest>] | take <image> | record <image> <id> [<digest>] | share <image> <id> | drop <image>'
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
  tag | take | drop) ;;
  built) [ $# -le 1 ] || die "$usage" ;;
  record) [ $# -eq 1 ] || [ $# -eq 2 ] || die "$usage" ;;
  share) [ $# -eq 1 ] || die "$usage" ;;
  *) die "$usage" ;;
esac
digest=''
case $cmd in
  built) digest=${1:-} ;;
  record) digest=${2:-} ;;
esac
[ -z "$digest" ] || [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || die "'$digest' is not a sha256 digest"

run="${GITHUB_RUN_ID:-0}-${GITHUB_RUN_ATTEMPT:-1}"
hosted=''
[ "${RUNNER_ENVIRONMENT:-}" != github-hosted ] || hosted=1
runtag=''
[ -n "$hosted" ] || [ "${CI_IMAGE_RUN_TAG:-}" != 1 ] || runtag=1
# strict: this run takes no image another run left under the shared tag.
strict=''
case ${CI_CACHE_CLASS:-${GITHUB_EVENT_NAME:-}} in
  main | mq | push | schedule | merge_group) strict=1 ;;
esac

# own_name: this job's random name, made once and the same in all its steps.
own_dir=''
own_name() {
  local f=$own_dir/name name=''
  if [ ! -s "$f" ]; then
    (umask 077; mkdir -p "$own_dir") || return 1
    od -An -N8 -tx1 /dev/urandom | tr -d ' \n' >"$f.$$" || return 1
    ln "$f.$$" "$f" 2>/dev/null || true   # a name made meanwhile stands
    rm -f "${f:?}.$$"
  fi
  read -r name <"$f" || [ -n "$name" ] || return 1
  [[ $name =~ ^[0-9a-f]{16}$ ]] || return 1
  printf '%s' "$name"
}
# job: set where this job trusts nothing but what it pulled or built itself.
job=''
if [ -n "$runtag" ] && [ -n "$strict" ]; then
  [ -n "${RUNNER_TEMP:-}" ] || die "RUNNER_TEMP is not set; a main or merge_group job keeps the id of its own image there"
  own_dir=$RUNNER_TEMP/ci-image-once-$run
  job=$(own_name) || die "$own_dir holds no name for this job's images"
fi
# image: the name this run, or this job, uses. shared: the name every run on
# the host uses.
shared=$image
whose=run
if [ -n "$runtag" ]; then
  shared=${image%"-r$run"}
  [ -z "$job" ] || { shared=${shared%"-j$job"}; whose=job; }
  image="$shared${job:+-j$job}-r$run"
fi

if [ "$cmd" = tag ]; then
  printf '%s\n' "$image"
  exit 0
fi
if [ -n "$hosted" ] && [ "$cmd" != drop ]; then
  [ "$cmd" = build ] || exit 1
  exec "$@"
fi

beat=${IMAGE_ONCE_BEAT:-30}
stale=${IMAGE_ONCE_STALE:-300}
wait_max=${IMAGE_ONCE_WAIT:-5400}
tries=${IMAGE_ONCE_TRIES:-2}
repo=${GITHUB_REPOSITORY:-local}
prefix=${CI_STACK_PREFIX:-${repo##*/}-ci-}
key=$(printf '%s' "$shared" | sha256sum | cut -c1-16)
record="${prefix}built-$run-$key"
used="${prefix}used-$run-$key-"         # and a suffix for each job
pulled="${prefix}pulled-$run-$key-${digest#sha256:}"
failed="${prefix}buildfailed-$run-$key"
lock="${prefix}build-lock-$key"
base="${prefix}image-lock:base"   # the empty image of ci.yml's image lock
lock_id=''
beat_pid=''
label=()
[ -z "$runtag" ] || label=(--label "ci.run-image=$image")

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

# retag <id> <tag>: the tag names <id> after it. Another job may set or remove the
# same tag at that moment, which makes `docker tag` fail: look and try again.
retag() {
  local n
  for n in 1 2 3 4 5; do
    [ "$(docker image inspect -f '{{.Id}}' "$2" 2>/dev/null || true)" != "$1" ] || return 0
    if docker tag "$1" "$2" >/dev/null 2>&1; then return 0; fi
    [ "$n" -eq 5 ] || sleep "${IMAGE_ONCE_RETRY:-1}"
  done
  return 1
}

# own_id: the image this job built or pulled, from its own note.
own_id() {
  local id='' of=''
  [ -f "$own_dir/$key" ] || return 1
  read -r id of <"$own_dir/$key" || return 1
  [ -n "$id" ] || return 1
  [ -z "$digest" ] || [ "$of" = "$digest" ] || return 1
  printf '%s' "$id"
}

# write_record <id>: fails when this run already has a record of the image. A
# job with a name of its own notes the id instead, for itself.
write_record() {
  if [ -n "$job" ]; then
    printf '%s %s\n' "$1" "$digest" >"$own_dir/$key.$$" && mv -f "$own_dir/$key.$$" "$own_dir/$key"
    return
  fi
  docker create --pull never --name "$record" ${label[@]+"${label[@]}"} "$1" true >/dev/null 2>&1
}

# built: this run's record names an image id the daemon holds; the run's tag
# is pointed at it again when another job moved or removed it. Where the
# record is gone it is written from a mark `hold` made, which exists only after
# a success. Never from the run tag: a build sets it before it is checked.
built() {
  local id other
  if [ -n "$job" ]; then
    id=$(own_id) && docker image inspect "$id" >/dev/null 2>&1 && retag "$id" "$image"
    return
  fi
  id=$(docker inspect -f '{{.Image}}' "$record" 2>/dev/null) || id=''
  if [ -z "$id" ] && [ -n "$runtag" ]; then
    other=$(docker ps -aq --filter "name=^$used" 2>/dev/null | sed -n 1p) || other=''
    [ -z "$other" ] || id=$(docker inspect -f '{{.Image}}' "$other" 2>/dev/null) || id=''
    if [ -n "$id" ] && ! write_record "$id"; then
      # Another job wrote the record at this moment: that one stands.
      id=$(docker inspect -f '{{.Image}}' "$record" 2>/dev/null) || id=''
    fi
  fi
  [ -n "$id" ] || return 1
  if [ -n "$digest" ]; then
    other=$(docker inspect -f '{{.Image}}' "$pulled" 2>/dev/null) || return 1
    [ "$other" = "$id" ] || return 1
  fi
  retag "$id" "$image"
}

# take: the image under the shared tag becomes this run's. The tag is read
# once: what it names afterwards does not matter.
take() {
  local id
  [ -n "$runtag" ] && [ -z "$job" ] || return 1
  id=$(docker image inspect -f '{{.Id}}' "$shared" 2>/dev/null) || return 1
  [ -n "$id" ] || return 1
  write_record "$id" || true
  built
}

# ready: this run has the image, or may take the shared one.
ready() {
  if built; then return 0; fi
  [ -z "$strict" ] && take
}

# hold: this job's own mark that the run tag is in use.
hold() {
  local of=$image
  [ -n "$runtag" ] || return 0
  [ -z "$job" ] || of=$(own_id) || of=$image
  docker create --pull never --name "$used$(date +%s)-$$-$RANDOM" \
    "${label[@]}" "$of" true >/dev/null 2>&1 \
    || echo "::warning title=image-once::no mark that this job uses $image" >&2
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
  hold
  echo "ci-image-once: this $whose already has $image on this host"
  exit 0
fi

if [ "$cmd" = take ]; then
  take || exit 1
  hold
  echo "ci-image-once: this run uses the $shared this host holds, as $image"
  exit 0
fi

if [ "$cmd" = record ] && [ -n "$job" ]; then
  write_record "$1" || die "no note of $image ($1)"
  built || die "this job's tag $image could not be set to $1"
  hold
  exit 0
fi

if [ "$cmd" = record ]; then
  n=0
  until write_record "$1"; do
    have=$(docker inspect -f '{{.Image}}' "$record" 2>/dev/null) || have=''
    [ "$have" != "$1" ] || break
    if [ -n "$digest" ] && [ -n "$strict" ] && [ "$n" -lt 5 ]; then
      # Another job may write or replace the record at this moment: look again.
      n=$((n + 1))
      [ -z "$have" ] || echo "ci-image-once: this run's record of $image named $have; $1 ($digest) replaces it" >&2
      docker rm "$record" >/dev/null 2>&1 || true
      continue
    fi
    [ -n "$have" ] || die "no record of $image ($1)"
    if [ -n "$digest" ] && [ "$have" != "$1" ]; then
      echo "ci-image-once: this run already uses $have as $image on this host, not $1 ($digest)" >&2
      exit 3
    fi
    break
  done
  # The next job that is told to use this digest needs no registry for it. A
  # mark that names another image is no mark.
  if [ -n "$digest" ] && [ -n "$strict" ]; then
    have=$(docker inspect -f '{{.Image}}' "$pulled" 2>/dev/null) || have=''
    [ -z "$have" ] || [ "$have" = "$1" ] || docker rm "$pulled" >/dev/null 2>&1 || true
  fi
  [ -z "$digest" ] || docker create --pull never --name "$pulled" ${label[@]+"${label[@]}"} "$1" true >/dev/null 2>&1 || true
  if [ -n "$runtag" ]; then
    digest='' # settled above; the tag is what is left to set
    built || die "the run's tag $image could not be set to $1"
    hold
  fi
  exit 0
fi

if [ "$cmd" = share ]; then
  [ -n "$runtag" ] || exit 0
  trap release EXIT
  trap 'exit 143' TERM INT HUP
  lock_id=$(mark "$lock") || { lock_id=''; exit 0; }
  retag "$1" "$shared" || echo "::warning title=image-once::the shared tag $shared could not be set to $1" >&2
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
  if ready; then
    hold
    echo "ci-image-once: this $whose already has $image on this host; no second build"
    exit 0
  fi
  give_up_after_tries
  if lock_id=$(mark "$lock"); then break; fi
  lock_id=''
  if [ -z "$said" ]; then
    echo "ci-image-once: another job on this host builds $shared; waiting for it${job:+, then this job builds its own}"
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
  [ $((SECONDS - begin)) -lt "$wait_max" ] || die "waited ${wait_max}s for the build of $shared on this host"
  sleep "${IMAGE_ONCE_POLL:-3}"
done

docker rm "$lock-beat" >/dev/null 2>&1 || true
heartbeat "$$" </dev/null >/dev/null 2>&1 &
beat_pid=$!

# The build that held the lock before may have been this run's. A job with a name
# of its own does not take it.
if ready; then
  hold
  echo "ci-image-once: this $whose already has $image on this host; no second build"
  exit 0
fi
# It may also have failed after this job counted and before it took the lock.
give_up_after_tries
# The command builds nothing while its tag is held. A run tag held here has no
# record: a build that was stopped, or whose check failed, left it. Without run
# tags the tag may be another run's.
if [ -n "$runtag" ]; then
  drop || die "the tag $image, which no finished build left, could not be taken off its image"
  # A job that pulled main's build meanwhile set the tag again.
  if built; then
    hold
    echo "ci-image-once: this $whose already has $image on this host; no second build"
    exit 0
  fi
elif [ -n "$own" ] && [ -n "$strict" ]; then
  drop || die "the tag $image is held by another run's image and could not be taken off it"
fi
before=$(docker image inspect -f '{{.Id}}' "$image" 2>/dev/null) || before=''
rc=0
"$@" || rc=$?
if [ "$rc" -eq 0 ]; then
  id=$(docker image inspect -f '{{.Id}}' "$image" 2>/dev/null) \
    || die "the build ended without an error, but the daemon holds no $image${runtag:+; the make target must build the tag its command line names (TOOLCHAIN_IMAGE=, IT_IMAGE=)}"
  if [ -n "$runtag" ]; then
    # A job of this run that pulled main's build meanwhile has written the
    # record; then that image is the run's, and the tag goes back to it.
    write_record "$id" || true
    built || { sleep "${IMAGE_ONCE_RETRY:-1}"; built; } \
      || die "no record of $image ($id); the run's other jobs on this host could not use it"
    hold
    retag "$id" "$shared" \
      || echo "::warning title=image-once::the shared tag $shared could not be set to $id" >&2
  else
    docker rm "$record" >/dev/null 2>&1 || true
    write_record "$id" \
      || echo "::warning title=image-once::no record of $image; the run's next job on this host builds it again"
  fi
  echo "ci-image-once: built $image ($id) for this $whose on this host"
  exit 0
fi
mark "$failed-$(($(failures) + 1))" >/dev/null || true
# The tag a failed build set is no image for the next job. Where a job recorded
# main's build meanwhile, the tag goes back to that one.
left=$(docker image inspect -f '{{.Id}}' "$image" 2>/dev/null) || left=''
if [ -n "$left" ] && [ "$left" != "$before" ] \
  && [ "$left" != "$(docker inspect -f '{{.Image}}' "$record" 2>/dev/null || true)" ]; then
  drop || echo "::warning title=image-once::the tag $image of the failed build could not be removed" >&2
  built || true
fi
echo "::error::ci-image-once: building $image failed (exit $rc)" >&2
exit "$rc"
