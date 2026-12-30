#!/usr/bin/env bash
# Remove this repo's stopped CI leftovers on the runner host.
#
#   usage: scripts/reap-stale-ci-stacks.sh <prefix> [min-age-seconds]
#
# v1 (ci-template v1.18, 2026-10-12); v2 to v6 below. An integration job's
# `if: always()` teardown runs only while the job process lives. When the host
# or its Docker daemon dies mid-job, the job is gone and so is its teardown: the
# compose stack stays behind, exited, with its networks and volumes (11 stacks
# on two runner hosts after the 2026-10-11/12 restarts). Nothing else
# removes them, so the first step of every integration job runs this.
#
# What it removes, on the Docker host the job talks to:
#   - a compose project (label com.docker.compose.project) whose name starts
#     with <prefix>, when EVERY container in it is stale; then the project's
#     networks and volumes (same label);
#   - a container outside compose whose name starts with <prefix>, when stale,
#     with its anonymous volumes.
# v2 (ci-template v1.23, Tenant Agent m674 item 3, 2026-10-18; the go-qrdb
# #814 pattern): images too. The integration image is named by its content,
# <prefix>it:<hash> (`make -s it-image`, ci-standard.md §9), and every job and
# run of that tree on this runner reuses it, so no job removes it. This
# removes a <prefix>it image created at least REAP_IMAGE_MIN_AGE seconds ago,
# default 7200 (2 h: the longest full-tier run plus headroom), so an image a
# run still needs is not old enough. `docker image rm` without force refuses
# an image a container (running or stopped) uses, so a live stack's image is
# never removed. Age alone does not protect a reused image older than that,
# so every job that needs the image holds a lease on it: a created, never
# started container named <prefix>lease-<run>-..., removed at its Tear down
# (ci.yml). A lease a dead job leaves is stale like any other container
# outside compose, and goes after <min-age-seconds>; its image goes on the
# reap after that.
# v3 (ci-template v1.23.1, 2026-10-19): an image's age runs
# from the later of its `.Created` and its last tag time
# (`.Metadata.LastTagTime`). A rebuild from a full cache keeps the old
# `.Created` but re-tags the image, so v2 saw a just-rebuilt image as stale and
# a parallel job's reaper removed it between its build and its lease
# (go-quicraft main runs 57389 and 57484).
# v4 (ci-template v1.25.2, 2026-10-21, from a Codex review): a tag is kept
# while any container, running or created, uses its image id. Two trees that
# differ only in a file the build ignores get two <prefix>it tags on one cached
# image id. `docker image rm <tag>` on such an image only untags it, and it
# succeeds even while a lease holds the id, so v3 could remove the tag a leased
# job later saves or runs. Now the reaper resolves the tag's id and skips the
# tag, with a log line, when `docker ps -a --filter ancestor=<id>` lists a
# container. A failed lookup also keeps the tag.
# v5 (ci-template v1.25.3, 2026-10-21, from a Codex review): the image loop
# runs under the daemon's image lock. v4's in-use check and its `docker image
# rm` were two calls, so a job could take its lease and re-tag between them
# and still lose the tag. The lock is a created, never-started container
# named <prefix>image-lock, made from <prefix>image-lock:base (an empty
# image this script imports when it is missing); the daemon refuses a second
# container of that name, so one holder at a time. The ci.yml lease step and
# every re-tag take the same lock. A lock created more than 600 s ago is a
# dead holder's and is removed by its id. The reaper waits up to
# REAP_LOCK_WAIT seconds (default 60) for it, and without it removes no
# image that run. v5 also reads the tag time as a string: on Docker 29
# `{{.Metadata.LastTagTime.Unix}}` is a template error, the inspect line came
# back without an id, and v3 and v4 then removed the tag whatever its age or
# lease. An image the inspect gives no id for is now kept.
# v9 (ci-template v1.93.1): the run tags under a registry name too,
# <registry>/<owner>/<repository>-toolchain and <registry>/<owner>/<prefix>it.
# A job that sets IMAGE_REGISTRY (ci-registry-login.sh) builds under that name,
# and v8 listed the bare names only. Under a registry name only run tags go.
# v8 (ci-template v1.91.2): the runs' own image tags too, <image>-r<run
# id>-<attempt> (ci-image-once.sh v3), of the toolchain image
# (<repository>-toolchain) and of the integration image. Such a tag goes when
# it is REAP_IMAGE_MIN_AGE old and no container carries the label
# ci.run-image=<tag>: the run's record and its jobs' marks carry it, and are
# removed by age like every other container named <prefix>... (below).
#
# Stale: exited or dead and finished at least <min-age-seconds> ago, or
# created and never started at least that long ago. A project with any
# container running, paused, restarting or removing is never touched.
#
# <min-age-seconds> defaults to 11100: the runners' 3h job timeout plus 5 min,
# so no job that could still own the stack is alive. Pass the job's own
# timeout-minutes * 60 plus a margin only if you know every runner's timeout.
#
# The prefix is the repo's own (`qrdb-int`, `recountly-ci-`): the name the job
# gives its compose project, without the run id. Never a prefix another repo's
# projects could start with.
#
# v6 (ci-template v1.83.1, from go-xkms merge queue runs 48243503866,
# 48242085749 and 48270619089): the reaper is bounded. `docker inspect` waits
# on a container's lock, and in-toolchain-image.sh holds a <prefix>tc-*
# container's lock for the whole `docker cp` of the checkout into it, which
# took up to 40 minutes on a runner host under I/O pressure; the inspect
# blocked that long and the step hit its 15-minute timeout, failing the job.
# Now every docker call runs under REAP_CMD_TIMEOUT seconds (default 30), and
# the reaper starts no new item, and stops waiting for the image lock, once
# REAP_BUDGET seconds (default 300) have passed since it started. A container
# whose inspect does not answer in time is kept, like a live one; an item the
# budget leaves is the next job's reap. Either is a warning, never a failure.
#
# v7 (ci-template v1.91.1): a stale image lock that `docker rm` could not
# remove was tried again without a pause, so REAP_LOCK_WAIT's 60 rounds ended
# in 21 seconds, and docker's reason was never shown. A failed removal now
# waits a second like any other round, and its reason is printed once.
#
# A failed removal is reported and skipped: the reaper never fails the job.
# REAP_DRY_RUN=1 prints what would be removed and removes nothing.
set -u

prefix=${1:-}
min_age=${2:-11100}
case $prefix in
  '' | *[!A-Za-z0-9_.-]*) echo "usage: $0 <prefix [A-Za-z0-9_.-]> [min-age-seconds]" >&2; exit 2 ;;
esac
case $min_age in
  '' | *[!0-9]*) echo "min-age-seconds must be a number: $min_age" >&2; exit 2 ;;
esac
image_min_age=${REAP_IMAGE_MIN_AGE:-7200}
case $image_min_age in
  '' | *[!0-9]*) echo "REAP_IMAGE_MIN_AGE must be a number: $image_min_age" >&2; exit 2 ;;
esac

lock_wait=${REAP_LOCK_WAIT:-60}
case $lock_wait in
  '' | *[!0-9]*) echo "REAP_LOCK_WAIT must be a number: $lock_wait" >&2; exit 2 ;;
esac

cmd_timeout=${REAP_CMD_TIMEOUT:-30}
case $cmd_timeout in
  '' | 0 | *[!0-9]*) echo "REAP_CMD_TIMEOUT must be a positive number: $cmd_timeout" >&2; exit 2 ;;
esac
budget=${REAP_BUDGET:-300}
case $budget in
  '' | *[!0-9]*) echo "REAP_BUDGET must be a number: $budget" >&2; exit 2 ;;
esac

now=$(date +%s)

# dk <args...>: docker under the per-call bound (v6); a call that does not
# answer in time fails like any other failed call.
dk() { timeout -k 5 "$cmd_timeout" docker "$@"; }

# in_budget: 0 while REAP_BUDGET lasts; else a warning, once, and 1.
budget_spent=0
in_budget() {
  [ "$SECONDS" -lt "$budget" ] && return 0
  if [ "$budget_spent" = 0 ]; then
    echo "::warning::reaper: the ${budget}s budget is spent; what is left goes on the next job's reap"
    budget_spent=1
  fi
  return 1
}

# run <command...>: the command, or only its echo under REAP_DRY_RUN=1.
run() {
  if [ "${REAP_DRY_RUN:-0}" = 1 ]; then echo "dry   $*"; else timeout -k 5 "$cmd_timeout" "$@" >/dev/null; fi
}

# stale <container>: 0 when the container is stale (as above), 1 otherwise.
stale() {
  local out state finished created t
  if ! out=$(dk inspect -f '{{.State.Status}} {{.State.FinishedAt}} {{.Created}}' "$1" 2>/dev/null); then
    echo "warn  container $1 kept (inspect failed or did not answer within ${cmd_timeout}s)"
    return 1
  fi
  read -r state finished created <<<"$out" || return 1
  case $state in
    exited | dead) t=$finished ;;
    created) t=$created ;;
    *) return 1 ;;
  esac
  t=$(date -d "$t" +%s 2>/dev/null) || return 1
  [ $((now - t)) -ge "$min_age" ]
}

# image_lock: take the daemon's image lock (v5, above), waiting up to
# REAP_LOCK_WAIT seconds; 1 when it is not taken. image_unlock drops it.
lock="${prefix}image-lock"
lock_id=
image_lock() {
  local base="$lock:base" held at t i err said=
  for ((i = 0; i < lock_wait; i++)); do
    in_budget || return 1
    dk image inspect "$base" >/dev/null 2>&1 ||
      head -c 1024 /dev/zero | dk import - "$base" >/dev/null 2>&1
    lock_id=$(dk create --pull never --name "$lock" "$base" true 2>/dev/null) && return 0
    lock_id=
    if read -r held at < <(dk inspect -f '{{.Id}} {{.Created}}' "$lock" 2>/dev/null) &&
      t=$(date -d "$at" +%s 2>/dev/null) && [ $(($(date +%s) - t)) -ge 600 ]; then
      # v7: only a removal that worked goes round at once; a failed one says
      # why, once, and waits like any other round.
      if err=$(dk rm "$held" 2>&1 >/dev/null); then
        echo "lock  removed the stale $lock (created $at)"
        continue
      fi
      [ -n "$said" ] || echo "warn  the stale $lock (created $at) could not be removed: $err"
      said=1
    fi
    sleep 1
  done
  return 1
}
image_unlock() {
  [ -z "$lock_id" ] || dk rm "$lock_id" >/dev/null 2>&1
  lock_id=
}
trap image_unlock EXIT

reaped=0

# Compose projects.
for project in $(dk ps -a --filter label=com.docker.compose.project \
    --format '{{.Label "com.docker.compose.project"}}' | sort -u); do
  case $project in "$prefix"*) ;; *) continue ;; esac
  in_budget || break
  ids=$(dk ps -aq --filter "label=com.docker.compose.project=$project") || continue
  keep=0
  for id in $ids; do
    if ! in_budget || ! stale "$id"; then keep=1; break; fi
  done
  if [ "$keep" = 1 ]; then
    echo "keep  $project (a container is live or stopped within ${min_age}s)"
    continue
  fi
  # shellcheck disable=SC2086 # one id per word
  set -- $ids
  echo "reap  $project: $# container(s)"
  run docker rm -v "$@" || echo "warn  $project: container removal failed"
  for net in $(dk network ls -q --filter "label=com.docker.compose.project=$project"); do
    run docker network rm "$net" || echo "warn  $project: network $net not removed"
  done
  for vol in $(dk volume ls -q --filter "label=com.docker.compose.project=$project"); do
    run docker volume rm "$vol" || echo "warn  $project: volume $vol not removed"
  done
  reaped=$((reaped + 1))
done

# Containers outside compose.
while read -r id name project; do
  [ -z "$project" ] || continue
  case $name in "$prefix"*) ;; *) continue ;; esac
  in_budget || break
  if stale "$id"; then
    echo "reap  container $name"
    run docker rm -v "$id" || echo "warn  container $name not removed"
  fi
done < <(dk ps -a --filter "name=^$prefix" \
  --format '{{.ID}} {{.Names}} {{.Label "com.docker.compose.project"}}')

# Content-addressed integration images (v2, above) and the runs' own tags (v8),
# under the image lock (v5).
images=0
tc_repo=
if [ -n "${GITHUB_REPOSITORY:-}" ]; then
  tc_repo="${GITHUB_REPOSITORY##*/}-toolchain"
else
  case $prefix in ?*-ci-) tc_repo="${prefix%ci-}toolchain" ;; esac
fi
# is_run_tag <ref>: a name ci-image-once.sh gave one run, <image>-r<run>-<attempt>.
is_run_tag() { [[ $1 =~ -r[0-9]+-[0-9]+$ ]]; }
refs=
if [ "${REAP_DRY_RUN:-0}" = 1 ] || image_lock; then
  refs=$(dk images --filter "reference=${prefix}it" --filter "reference=*/*/${prefix}it" --format '{{.Repository}}:{{.Tag}}')
  [ -z "$tc_repo" ] || refs+=" $(dk images --filter "reference=$tc_repo" --filter "reference=*/*/$tc_repo" --format '{{.Repository}}:{{.Tag}}')"
else
  echo "keep  every ${prefix}it image (the image lock was not free within ${lock_wait}s)"
fi
for ref in $refs; do
  name=${ref%:*}
  case $name in
    "${prefix}it") ;;
    */"${prefix}it") is_run_tag "$ref" || continue ;;
    "${tc_repo:-/}" | */"${tc_repo:-/}") is_run_tag "$ref" || continue ;;   # the shared toolchain tag is not this script's
    *) continue ;;
  esac
  in_budget || break
  id='' created=''
  read -r id created < <(dk image inspect -f '{{.Id}} {{.Created}}' "$ref" 2>/dev/null)
  if [ -z "$id" ] || [ -z "$created" ]; then
    echo "keep  image $ref (docker image inspect gave no id)"
    continue
  fi
  t=$(date -d "$created" +%s 2>/dev/null) || continue
  # Go prints the tag time as "2026-10-21 00:35:47.26 +0000 UTC"; date -d
  # takes it without the fraction and the zone name. A never-tagged image
  # reports the zero time, a large negative number.
  # B1: the inspect runs on its own, not in a pipeline, so a timed-out or
  # failed call is seen here. An empty time given to date -d reads as
  # today's midnight, which would make a fresh image look old and reap it.
  if ! tagged=$(dk image inspect -f '{{.Metadata.LastTagTime}}' "$ref" 2>/dev/null) || [ -z "$tagged" ]; then
    echo "keep  image $ref (docker image inspect gave no tag time)"
    continue
  fi
  tagged=$(printf '%s\n' "$tagged" | sed -E 's/\.[0-9]+//; s/ [A-Z]+$//')
  tagged=$(date -d "$tagged" +%s 2>/dev/null) || tagged=
  case $tagged in ''|*[!0-9]*) ;; *) [ "$tagged" -le "$t" ] || t=$tagged ;; esac
  if [ $((now - t)) -lt "$image_min_age" ]; then
    echo "keep  image $ref (created or tagged within ${image_min_age}s)"
    continue
  fi
  # v8: a run's own tag. Several runs' tags may name one id, so the id's
  # containers say nothing about this one; the label on the run's record, its
  # jobs' marks and its leases does. A job may ask for the tag while it goes:
  # then its label is there afterwards, and the tag is set again.
  if is_run_tag "$ref"; then
    if ! users=$(dk ps -a -q --filter "label=ci.run-image=$ref" 2>/dev/null); then
      echo "keep  image $ref (could not list its run's containers)"
    elif [ -n "$users" ]; then
      echo "keep  image $ref (in use: $(echo "$users" | wc -l) container(s) of its run)"
    else
      echo "reap  image $ref"
      if ! run docker image rm "$ref"; then
        echo "warn  image $ref not removed (in use?)"
      elif [ "${REAP_DRY_RUN:-0}" != 1 ] && [ -n "$(dk ps -a -q --filter "label=ci.run-image=$ref" 2>/dev/null)" ]; then
        dk tag "$id" "$ref" && echo "keep  image $ref (its run asked for it meanwhile)"
      else
        images=$((images + 1))
      fi
    fi
    continue
  fi
  # v4: a container on the id (a lease or a stack) keeps every tag of it.
  if ! users=$(dk ps -a -q --filter "ancestor=$id" 2>/dev/null); then
    echo "keep  image $ref (could not list the containers on $id)"
    continue
  fi
  if [ -n "$users" ]; then
    echo "keep  image $ref (in use: $(echo "$users" | wc -l) container(s) on $id)"
    continue
  fi
  echo "reap  image $ref"
  if run docker image rm "$ref"; then images=$((images + 1)); else echo "warn  image $ref not removed (in use?)"; fi
done
image_unlock

if [ "${REAP_DRY_RUN:-0}" = 1 ]; then done_as="would be removed"; else done_as=removed; fi
echo "reaper: $reaped compose project(s) and $images image(s) $done_as for prefix '$prefix'"
exit 0
