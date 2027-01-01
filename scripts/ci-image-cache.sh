#!/usr/bin/env bash
# ci-image-cache.sh v18 — the registry cache of the toolchain image and the
# integration image: an image is built once per change to its inputs, and until
# it is published once per pull request run and host, or once per job of a main
# or merge_group run on a runner host. It also copies and resolves the third-party images. It ships
# beside ci.yml as scripts/ci-image-cache.sh.
#
# With IMAGE_REF set and run tags (CI_IMAGE_RUN_TAG=1) `pull` succeeds only with
# the image of that digest. A pull request job does not take the shared tag
# then, and where this run already uses another image on the host (its own build,
# made while the registry did not answer) `pull` says so and exits 1. The run's
# next job on the host takes the image a job of the run pulled by that digest
# without asking the registry again (ci-image-once.sh `built <image> <digest>`).
#
# Which image a `main` or `mq` job accepts:
#   - main published an image for this content hash (IMAGE_REF, or without it
#     the job's own lookup): only the image whose id is that digest. Docker's
#     containerd image store gives an image its digest as id, and an id cannot
#     be forged, so the check needs no registry. With the classic image store
#     the two differ; the job then pulls by digest, the layers being there. A
#     record of another image is replaced by the pulled one.
#   - nothing is published for the hash, or the login or the pull fails: with
#     run tags only the image this very job built (ci-image-once.sh v6 keeps
#     its id in the job's own directory); `pull` exits 1 and the job builds.
#     Without run tags the image a job of this run built and recorded on this
#     host, which cannot be proven while the jobs share a daemon.
#
# Third-party images come from one shared public namespace, by the pinned
# digest. A repository lists its third-party pins in scripts/tool-pins.sh:
#   THIRD_PARTY_IMAGES=GO_IMAGE,BUILDKIT_IMAGE      (comma-separated names)
#   GO_IMAGE=golang:1.27.5-bookworm@sha256:<64 hex>  (upstream name:tag@digest)
# The copy of <upstream>@<digest> is ghcr.io/<owner>/third-party/<path>, where
# <path> is the upstream repository path without its registry and without
# Docker Hub's library/ (golang, moby/buildkit, stefanberger/swtpm), tagged
# <tag> and sha256-<hex> so every pinned digest keeps a tag.
#   mirror                  main only (push, dispatch, schedule): copies each
#                           pin's whole index that ghcr.io does not hold, with
#                           `docker buildx imagetools create`, and fails unless
#                           the copy's digest is the pin
#   resolve third-party     read-only: prints one line, NAME=<copy>@<digest>
#                           for every pin, for MAKEFLAGS; fails naming the
#                           first pin with no copy. No upstream registry is
#                           ever read at run time.
#   pull third-party NAME   pulls NAME's copy by digest, or fails naming it
# resolve and pull read anonymously, so a copy that is not yet public fails
# there, naming the image, and never later inside a build.
#
# `pull` asks the registry up to 3 times (CI_PULL_TRIES), 15 s apart
# (CI_PULL_RETRY_WAIT), each try ended after 300 s (CI_PULL_TIMEOUT): 16
# minutes at most, inside the shortest limit of a job that pulls (20 minutes,
# ci-web.yml). The failures of all rounds count together, so a race for the tag
# does not start the tries again. The last error of `docker pull` is printed
# without the registry's host, its token, a URL's query or an IP address. An
# image the registry does not hold is a miss and is asked for once.
#
# The login to ghcr.io is tried as often and as far apart as the pull, with a
# count of its own, so that a late login takes no try from the pull. Each try
# ends after 30 s. `pull` then leaves the build to the job; `publish` and
# `mirror` fail.
#
# With CI_IMAGE_RUN_TAG=1 on a pool runner `pull` leaves the image under the
# run's own tag, or the job's own name in a main or merge_group job
# (ci-image-once.sh `tag`). The shared tag,
# `make -s <family>-image`, is read once and never taken off its image, because
# another run's jobs may be about to start a container by it. The image main
# published is recorded as the run's, and the shared tag is set to it only while
# no job on the host builds it.
#
# `pull` survives another job that sets the same tag at the same moment. Docker
# replaces a tag by deleting it and creating it again, so one of two calls can
# fail with "AlreadyExists": the tag is read again, and pulled and set again, up
# to 5 times. The pulled image is recorded for the run (ci-image-once.sh
# `record`), so the run's other jobs on that host take it and none takes the tag
# off it.
#
# On a pool runner `pull` takes the image this run already built on this host
# (scripts/ci-image-once.sh `built`), which for a main or merge_group job with
# run tags is the image that job built. Without run tags, a
# held tag of another run is refused in a main or merge_group job, also while a
# container uses it: the tag goes, not the image, so running containers keep
# running, but another run's job on that host that starts a container by this
# tag finds no image until the new build ends.
#
# On github.com the cache is ghcr.io, under the repository:
#   resolve [toolchain|it]  read-only: prints the digest reference of main's
#                           `<hash>-main` for this content hash, or exits 1;
#                           no Docker daemon needed (preflight, and the
#                           integration-image job, resolve once per run)
#   pull [toolchain|it]     takes the run's image: IMAGE_TAR (+ IMAGE_ID), the
#                           one build handed over as an artifact, loaded and
#                           refused unless its id is the builder's; else
#                           IMAGE_REF, the digest resolved once; else the
#                           lookup itself. A handover that cannot
#                           be taken fails, never builds.
#   save toolchain|it <f>   checks the image, writes it from the daemon to
#                           <f>, prints its id
#   hash [toolchain|it]     prints the content hash alone (no trust-class
#                           suffix), the hosted Go cache key's toolchain part;
#                           no daemon, no network
#   publish [toolchain|it]  on a push or dispatch on main only; the
#                           integration image is published as the run built it,
#                           never rebuilt
# The tag is the CONTENT hash and the class `main`: `<hash>-main`,
# where <hash> is `make -s <family>-hash` when the Makefile defines it, else
# the tag of `make -s <family>-image`. Every event class reads that one tag;
# only a push or dispatch on main writes it. A local tag that carries a trust
# class (`<hash>-pr`) must not reach the lookup: nobody writes
# `<hash>-pr-main`, so every job would rebuild.
#
# publish logs in with the workflow's GITHUB_TOKEN (packages: write), passed as
# GHCR_TOKEN; no other credential. It retries a refused push (4 tries, 30 s
# apart: CI_PUBLISH_TRIES, CI_PUBLISH_WAIT) and then fails naming the package.
# pull resolves the tag to its digest through the registry API with the job's
# GITHUB_TOKEN (packages: read), pulls the image BY DIGEST and tags it as
# `make -s toolchain-image`, so `make docker-build-toolchain` builds nothing.
# A miss, an unreachable registry or no GHCR_TOKEN exits 1 and the job builds
# the image itself (the first pull request that changes the toolchain inputs).
# The token reaches docker and curl on stdin only, never a command line, and
# this script switches a shell trace off.
#
# Checks before an image leaves the runner, by push or by artifact:
#   - scripts/ci-image-history.sh refuses an image whose history or config
#     carries an internal address or a credential. An artifact of a public
#     repository is a publication too, so `save` runs it as `publish` does.
#   - publish scans the image with trivy and refuses the push on
#     a fixed CRITICAL or HIGH finding, because ci.yml itself runs no `trivy
#     image` (scans.yml does, on a schedule). The scan runs through
#     scripts/in-toolchain-image.sh in the image itself, with the caller's
#     IN_IMAGE_NETWORK (bridge, for the database).
#
# On another forge (Gitea) the cache is the forge's own registry:
#   ci-image-cache.sh pull                 before `make docker-build`: when the
#                                          daemon lacks the toolchain tag, pull it
#                                          from the forge registry and tag it locally
#   ci-image-cache.sh publish [make args]  on the release runner, on a push to main
#                                          only: build and push the toolchain image
#                                          when the registry lacks its tag
#
# The toolchain tag is `make -s toolchain-image`, <repo>-toolchain:<hash>, the
# hash of the Dockerfile, the tool pin file and every devcontainer module's
# go.mod and go.sum. The published name is
# <registry>/<namespace>/<repo>-toolchain:<hash>-main, so the image is built
# once per change to those files, by the release runner, and every other job
# and runner pulls it instead of building it. The registry is host[:port] from
# GITHUB_SERVER_URL; no address is written here. The namespace is
# CI_IMAGE_NAMESPACE, the repository Actions variable (no default: unset, the
# script stops), public for anonymous pull; only the release runner writes
# there.
#
# pull exits 0 when the daemon holds the tag after it, and 1 otherwise; the
# caller runs `scripts/ci-image-cache.sh pull || true`, so a miss, an
# unreachable registry or a failed pull falls back to the local build, never to
# a red job. A pulled image keeps its digest in the log.
#
# publish reads the release runner's credentials from its environment:
# RELEASE_REGISTRY, which must be this forge's registry, RELEASE_REGISTRY_USER
# and RELEASE_REGISTRY_TOKEN. No credential value is printed or put on a
# command line: docker reads the token on stdin, into a private DOCKER_CONFIG
# that is removed on exit. A pull logs in with nothing, through an empty
# DOCKER_CONFIG.
{ set +x; } 2>/dev/null
set -euo pipefail

die() { echo "ci-image-cache: $*" >&2; exit 1; }

# runtag is set where a run has a tag of its own: what ci-image-once.sh `tag`
# puts after an image's name for this job.
runtag=''
if [ "${CI_IMAGE_RUN_TAG:-}" = 1 ] && [ "${RUNNER_ENVIRONMENT:-}" != github-hosted ] && [ -x scripts/ci-image-once.sh ]; then
  runtag=$(scripts/ci-image-once.sh tag image) || exit 1
  runtag=${runtag#image}
fi

# The trust class: CI_CACHE_CLASS, else from the event: `main` for a push
# or schedule, `mq` for merge_group, `pr` for the rest.
trust_class() {
  local class=${CI_CACHE_CLASS:-}
  if [ -z "$class" ]; then
    case ${GITHUB_EVENT_NAME:-} in
      push | schedule) class=main ;;
      merge_group) class=mq ;;
      *) class='pr' ;;
    esac
  fi
  case $class in pr | mq | main) ;; *) die "CI_CACHE_CLASS must be pr, mq or main: $class" ;; esac
  printf '%s' "$class"
}

# mine: the name this job's image has. own_image: that name is on the image this
# run, or this job, has; without run tags the name is the shared one.
# build_toolchain [make args]: the toolchain image under that name.
own_image() {
  mine=$local_tag$runtag
  [ -z "$runtag" ] || scripts/ci-image-once.sh built "$local_tag" >&2
}
build_toolchain() {
  if [ -z "$runtag" ]; then
    make docker-build-toolchain "$@"
  else
    scripts/ci-image-once.sh build --own "$local_tag" -- make docker-build-toolchain "$@" TOOLCHAIN_IMAGE="$local_tag$runtag"
  fi
}

# hide <text>: the text without the registry's host, with or without its port.
# What is left, a path or a digest, says which image it was.
registry=ghcr.io
hide() (
  shopt -s nocasematch
  msg=${1//"$registry"/<registry>}
  printf '%s\n' "${msg//"${registry%:*}"/<registry>}"
)

# The last line of what `docker pull` or `docker login` said, fit for a public
# log: the registry's host, the tokens, the query of a signed download URL and
# every IP address are removed.
pull_error() {
  local msg=$1
  [ -z "${GHCR_TOKEN:-}" ] || msg=${msg//"$GHCR_TOKEN"/<token>}
  [ -z "${RELEASE_REGISTRY_TOKEN:-}" ] || msg=${msg//"$RELEASE_REGISTRY_TOKEN"/<token>}
  msg=$(hide "$msg")
  printf '%s\n' "$msg" | tr -d '\r' \
    | sed -E -e 's/\?[^[:space:]"]*/?<query>/g' \
        -e 's/[0-9]{1,3}(\.[0-9]{1,3}){3}/<address>/g' \
        -e 's/\[[0-9A-Fa-f]*:[0-9A-Fa-f:.]*(%[^]]*)?\]/<address>/g' \
    | awk 'NF { l = $0 } END { print substr(l, 1, 500) }'
}

# pull_image <reference>. Returns 0 once the daemon holds the image, 1
# when the registry does not hold it (asked once) or when every try failed;
# either way the reason is in the log. It reads the script-level cfg. The
# failures of one run of this script count together (pull_fails), so the
# rounds do not multiply the tries.
pull_fails=0
pull_image() {
  local ref=$1 tries=${CI_PULL_TRIES:-3} wait=${CI_PULL_RETRY_WAIT:-15} limit=${CI_PULL_TIMEOUT:-300} rc raw err name
  name=$(hide "$ref")
  while :; do
    rc=0
    raw=$(DOCKER_CONFIG=$cfg timeout -k 10 "$limit" docker pull -q "$ref" 2>&1 >/dev/null) || rc=$?
    [ "$rc" -ne 0 ] || return 0
    pull_fails=$((pull_fails + 1))
    err=$(pull_error "$raw")
    if grep -qiE 'manifest unknown|name unknown|manifest for .* not found|repository does not exist|: not found[[:space:]]*$' <<<"$raw"; then
      echo "ci-image-cache: the registry does not hold $name: $err"
      return 1
    fi
    case $rc in 124 | 137) err="stopped after ${limit}s${err:+; $err}" ;; esac
    if [ "$pull_fails" -ge "$tries" ]; then
      echo "ci-image-cache: the pull of $name failed $pull_fails times; the last error: ${err:-none (exit $rc)}"
      return 1
    fi
    echo "ci-image-cache: the pull of $name failed (attempt $pull_fails); trying again in ${wait}s"
    sleep "$wait"
  done
}

# The github.com path, ghcr.io under the repository, for both image
# families. It exits; the forge path below never runs on github.com.
#
# family: toolchain (default) or it. The local tag is `make -s
# toolchain-image` or `make -s it-image`; the published name is
# ghcr.io/<owner>/<repo>/toolchain:<hash>-main or .../ci-it:<hash>-main.
# <hash> is the CONTENT hash alone: `make -s <family>-hash` when a tracked
# Makefile or *.mk defines that target, else the tag of the local name. A
# repository whose local tag carries more than the hash (a
# trust-class suffix, `<hash>-pr`) defines <family>-hash, so every event
# class looks up the very tag main published, `<hash>-main`, and never
# `<hash>-pr-main`.
content_hash() {
  local fam=$1 local_tag=$2 h mk
  mapfile -t mk < <(git ls-files -- Makefile '*.mk' 2>/dev/null)
  if [ "${#mk[@]}" -gt 0 ] && grep -qE "^$fam-hash[[:space:]]*:([^=]|$)" "${mk[@]}"; then
    h=$(make -s "$fam-hash") || die "make -s $fam-hash failed"
  else
    h=${local_tag##*:}
  fi
  [[ $h =~ ^[A-Za-z0-9_.-]{1,100}$ ]] || die "the $fam content hash '$h' is not a tag"
  printf '%s' "$h"
}

# The digest of ghcr.io/$path:$tag, read-only, with the job token on stdin.
# Prints sha256:<64 hex> and returns 0, or prints nothing and returns 1.
# A third argument `public` reads with an anonymous token, whatever
# GHCR_TOKEN holds: a third-party copy that answers is one every build step
# can pull with no login.
ghcr_digest() {
  local path=$1 tag=$2 tok digest
  if [ "${3:-}" = public ]; then
    tok=$(curl -fsS --max-time 20 "https://ghcr.io/token?scope=repository:$path:pull" 2>/dev/null \
      | sed -n 's/.*"token"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p') || tok=''
  else
    [ -n "${GHCR_TOKEN:-}" ] || return 1
    tok=$(printf 'user = "x-access-token:%s"\n' "$GHCR_TOKEN" \
      | curl -fsS --max-time 20 -K - "https://ghcr.io/token?scope=repository:$path:pull" 2>/dev/null \
      | sed -n 's/.*"token"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p') || tok=''
  fi
  [ -n "$tok" ] || return 1
  digest=$(printf 'header = "Authorization: Bearer %s"\n' "$tok" \
    | curl -fsSI --max-time 20 -K - \
        -H 'Accept: application/vnd.oci.image.index.v1+json' \
        -H 'Accept: application/vnd.docker.distribution.manifest.list.v2+json' \
        -H 'Accept: application/vnd.oci.image.manifest.v1+json' \
        -H 'Accept: application/vnd.docker.distribution.manifest.v2+json' \
        "https://ghcr.io/v2/$path/manifests/$tag" 2>/dev/null \
    | tr -d '\r' | sed -n 's/^[Dd]ocker-[Cc]ontent-[Dd]igest:[[:space:]]*//p') || digest=''
  unset tok
  [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || return 1
  printf '%s' "$digest"
}

# ghcr_login: docker logs in to ghcr.io with the job's token, into cfg. It
# returns 1 when every try failed, and the last error is in the log.
ghcr_login() {
  local tries=${CI_PULL_TRIES:-3} wait=${CI_PULL_RETRY_WAIT:-15} limit=30 n=1 rc raw err
  while :; do
    rc=0
    raw=$(printf '%s' "$GHCR_TOKEN" \
      | DOCKER_CONFIG=$cfg timeout -k 5 "$limit" docker login ghcr.io -u x-access-token --password-stdin 2>&1 >/dev/null) || rc=$?
    [ "$rc" -ne 0 ] || return 0
    if [ "$n" -ge "$tries" ]; then
      err=$(pull_error "$raw")
      case $rc in 124 | 137) err="stopped after ${limit}s${err:+; $err}" ;; esac
      echo "ci-image-cache: the registry login failed $n times; the last error: ${err:-none (exit $rc)}"
      return 1
    fi
    echo "ci-image-cache: the registry login failed (attempt $n); trying again in ${wait}s"
    sleep "$wait"
    n=$((n + 1))
  done
}

# The third-party pins. pins prints "NAME UPSTREAM PATH TAG DIGEST" for
# each name in THIRD_PARTY_IMAGES, read from scripts/tool-pins.sh as text
# (never sourced), or dies naming the line that is not a pin.
PINS=scripts/tool-pins.sh
pins() {
  local list name val ref reg rpath tag digest owner
  [ -f "$PINS" ] || die "$PINS does not exist; it lists the third-party pins"
  list=$(sed -n 's/^THIRD_PARTY_IMAGES=["'\'']\{0,1\}\([A-Z0-9_,]*\)["'\'']\{0,1\}[[:space:]]*$/\1/p' "$PINS" | tail -n 1)
  [ -n "$list" ] || die "$PINS has no THIRD_PARTY_IMAGES=<NAME>,<NAME> line"
  owner=$(printf '%s' "${GITHUB_REPOSITORY%%/*}" | tr '[:upper:]' '[:lower:]')
  for name in ${list//,/ }; do
    val=$(sed -n "s/^$name=[\"']\{0,1\}\([^\"' ]*\)[\"']\{0,1\}[[:space:]]*\$/\1/p" "$PINS" | tail -n 1)
    [[ $val =~ ^([a-z0-9._/:-]+):([A-Za-z0-9_][A-Za-z0-9_.-]{0,127})@(sha256:[0-9a-f]{64})$ ]] \
      || die "$name in $PINS is '$val', not <name>:<tag>@sha256:<64 hex>"
    ref=${BASH_REMATCH[1]} tag=${BASH_REMATCH[2]} digest=${BASH_REMATCH[3]}
    # The copy's path is made from this name: no part may be empty, `.` or `..`.
    case /$ref/ in
      *//* | */./* | */../*) die "$name in $PINS is '$val': a part of its path is empty, '.' or '..'" ;;
    esac
    reg=${ref%%/*}
    if [ "$reg" != "$ref" ] && { [[ $reg == *.* ]] || [[ $reg == *:* ]] || [ "$reg" = localhost ]; }; then
      rpath=${ref#*/}
    else
      reg=docker.io rpath=$ref
    fi
    rpath=${rpath#library/}
    [ "$reg/${rpath%%/*}" != "ghcr.io/$owner" ] || die "$name is this organization's own image, not a third-party pin"
    printf '%s %s %s %s %s\n' "$name" "$ref" "$owner/third-party/$rpath" "$tag" "$digest"
  done
}

third_party() {
  local cmd=$1 name up path tag digest got want line try out='' all
  shift
  [ -n "${GITHUB_REPOSITORY:-}" ] || die "GITHUB_REPOSITORY is not set"
  if [ "$cmd" = mirror ]; then
    case ${GITHUB_EVENT_NAME:-} in
      push|workflow_dispatch|schedule) ;;
      *) die "mirror runs on a push, a dispatch or a schedule on main only" ;;
    esac
    [ "${GITHUB_REF:-}" = refs/heads/main ] || die "mirror runs on main only"
    [ -n "${GHCR_TOKEN:-}" ] || die "GHCR_TOKEN is not set (the mirror job passes the workflow GITHUB_TOKEN)"
  fi
  # Read once, here: a pin that is not one fails the command before any
  # registry is read (a die inside a process substitution would not). The
  # loops read the pins on fd 3, so nothing they run can take stdin's lines.
  all=$(pins) || exit 1
  case $cmd in
    resolve)
      while read -r name up path tag digest <&3; do
        got=$(ghcr_digest "$path" "$digest" public) \
          || die "$up:$tag@$digest has no public ghcr.io copy: run the mirror job on main (toolchain-image.yml); a new package is public once an organization owner changes its visibility"
        out="$out${out:+ }$name=ghcr.io/$path:$tag@$digest"
      done 3<<<"$all"
      printf '%s\n' "$out"
      exit 0
      ;;
    pull)
      want=${1:-}
      [ -n "$want" ] || die "usage: ci-image-cache.sh pull third-party <NAME>"
      line=$(awk -v n="$want" '$1 == n' <<<"$all")
      [ -n "$line" ] || die "$want is not in THIRD_PARTY_IMAGES in $PINS"
      read -r name up path tag digest <<<"$line"
      ghcr_digest "$path" "$digest" public >/dev/null \
        || die "$up:$tag@$digest has no public ghcr.io copy: run the mirror job on main (toolchain-image.yml); a new package is public once an organization owner changes its visibility"
      pull_image "ghcr.io/$path@$digest" || die "the pull of $path@$digest failed"
      echo "ci-image-cache: pulled $path@$digest ($name)"
      exit 0
      ;;
    mirror)
      ghcr_login || die "no registry login; nothing is copied"
      while read -r name up path tag digest <&3; do
        if got=$(ghcr_digest "$path" "$digest") && [ "$got" = "$digest" ]; then
          echo "ci-image-cache: ghcr.io/$path holds $digest ($name); nothing to copy"
          continue
        fi
        # The whole index, as the pin names it: one source and no platform
        # or annotation, so the copy's digest is the pin's.
        try=1
        until DOCKER_CONFIG=$cfg docker buildx imagetools create \
                --tag "ghcr.io/$path:$tag" --tag "ghcr.io/$path:${digest/:/-}" "$up:$tag@$digest" >/dev/null; do
          [ "$try" -lt "${CI_PUBLISH_TRIES:-4}" ] \
            || die "the copy of $up:$tag@$digest to ghcr.io/$path failed $try times; if the package ghcr.io/$path exists, an organization owner adds this repository with the Write role under the package's Manage Actions access"
          echo "ci-image-cache: the copy of $up:$tag@$digest failed (attempt $try); retrying in ${CI_PUBLISH_WAIT:-30}s"
          sleep "${CI_PUBLISH_WAIT:-30}"
          try=$((try + 1))
        done
        # Checked by the digest's own tag: another repository may move <tag>.
        got=$(ghcr_digest "$path" "${digest/:/-}") || got=none
        [ "$got" = "$digest" ] || die "ghcr.io/$path:${digest/:/-} is $got after the copy, not the pinned $digest"
        echo "ci-image-cache: copied $up:$tag@$digest to ghcr.io/$path ($name)"
        echo "::notice title=third-party::ghcr.io/$path:$tag@$digest"
      done 3<<<"$all"
      exit 0
      ;;
  esac
}

ghcr() {
  # cfg is script-level: the EXIT trap reads it after this function unwinds
  # (v7; a local cfg ended every failure in `cfg: unbound variable`).
  local cmd=${1:-} fam=toolchain local_tag repo path hash tag ref digest want got try
  [ $# -gt 0 ] && shift
  # The third-party pins need no Makefile.
  case $cmd:${1:-} in
    mirror:*) cfg=$(mktemp -d)
      trap 'rm -f "${cfg:-/nonexistent}/config.json"; rmdir "${cfg:-/nonexistent}" 2>/dev/null || true' EXIT
      third_party mirror ;;
    resolve:third-party) shift; third_party "$cmd" "$@" ;;
    # An empty docker configuration: the pull is anonymous, as the check is.
    pull:third-party) shift; cfg=$(mktemp -d)
      trap 'rm -f "${cfg:-/nonexistent}/config.json"; rmdir "${cfg:-/nonexistent}" 2>/dev/null || true' EXIT
      third_party "$cmd" "$@" ;;
  esac
  case ${1:-} in toolchain|it) fam=$1; shift ;; esac
  local_tag=$(make -s "$fam-image") || die "make -s $fam-image failed"
  case $local_tag in
    *:*) ;;
    *) die "make -s $fam-image printed '$local_tag', not <name>:<tag>" ;;
  esac
  # A job whose environment names the run tag gets it back from make.
  [ -z "$runtag" ] || local_tag=${local_tag%"$runtag"}
  repo=${GITHUB_REPOSITORY:-}
  [ -n "$repo" ] || die "GITHUB_REPOSITORY is not set"
  path="$(printf '%s' "$repo" | tr '[:upper:]' '[:lower:]')/$([ "$fam" = it ] && echo ci-it || echo toolchain)"
  hash=$(content_hash "$fam" "$local_tag") || exit 1
  # The ONE tag every event class reads, and only main writes.
  tag="$hash-main"
  ref="ghcr.io/$path:$tag"
  cfg=$(mktemp -d)
  trap 'rm -f "${cfg:-/nonexistent}/config.json"; rmdir "${cfg:-/nonexistent}" 2>/dev/null || true' EXIT
  case $cmd in
    hash)
      printf '%s\n' "$hash"
      exit 0
      ;;
    resolve)
      # Read-only. Prints ghcr.io/<path>@<digest> of main's tag for this
      # content hash and exits 0, or exits 1 on a miss (or no token, or an
      # unreachable registry). It needs no Docker daemon.
      if digest=$(ghcr_digest "$path" "$tag"); then
        printf 'ghcr.io/%s@%s\n' "$path" "$digest"
        exit 0
      fi
      echo "ci-image-cache: $ref is not in ghcr.io (or the lookup failed)" >&2
      exit 1
      ;;
    pull)
      # On a shared daemon a pull request job can leave any image under
      # any tag, so a `main` or `mq` job never uses a tag the daemon already
      # holds unless it is the very image main published for this hash (its
      # id equals the id of main's digest). Without run tags a held tag that
      # is not is untagged, and the job takes or builds the right one; with
      # them it stays. A `pr` job may use it.
      class=$(trust_class) || exit 1
      held=$(docker image inspect -f '{{.Id}}' "$local_tag" 2>/dev/null) || held=''
      # This run's image; with IMAGE_REF and run tags only when a job of
      # the run pulled it by that very digest. The records are any job's to
      # write, so a main or mq job with IMAGE_REF also compares the image id.
      # With run tags `built` knows only the job's own image there; an image
      # another job pulled is taken when its id is main's digest.
      has_run_image() {
        got=${IMAGE_REF:-}
        got=${got##*@}
        if [ "$class" != pr ] && [ -n "$runtag" ] && [ -n "$got" ] \
          && [ "$(docker image inspect -f '{{.Id}}' "$got" 2>/dev/null)" = "$got" ]; then
          scripts/ci-image-once.sh record "$local_tag" "$got" "$got" || return 1
          echo "ci-image-cache: this host holds main's published image $got; no pull"
          return 0
        fi
        if [ "$class" != pr ] && [ -n "${IMAGE_REF:-}" ]; then
          scripts/ci-image-once.sh built "$local_tag" || return 1
          got=$(docker image inspect -f '{{.Id}}' "$local_tag$runtag" 2>/dev/null) || got=''
          [ "$got" = "${IMAGE_REF##*@}" ] && return 0
          echo "ci-image-cache: the image held for this run is ${got:-gone}, not ${IMAGE_REF##*@} by its id; a $class job asks the registry"
          return 1
        elif [ -n "$runtag" ] && [ -n "${IMAGE_REF:-}" ]; then
          scripts/ci-image-once.sh built "$local_tag" "${IMAGE_REF##*@}"
        else
          scripts/ci-image-once.sh built "$local_tag"
        fi
      }
      distrust() {
        # Another job of this run may have the image by now; then this
        # job takes it. Otherwise: what the tag names now, not what it named
        # before the lookup.
        if [ -x scripts/ci-image-once.sh ] && has_run_image; then exit 0; fi
        held=$(docker image inspect -f '{{.Id}}' "$local_tag" 2>/dev/null) || held=''
        [ -n "$held" ] || return 0
        if [ -n "$runtag" ]; then
          # Another run's jobs may start a container by the shared tag.
          echo "ci-image-cache: this run does not use the daemon's $local_tag ($held), and leaves it"
          return 0
        fi
        docker image rm "$local_tag" >/dev/null 2>&1 \
          || { [ -x scripts/ci-image-once.sh ] && scripts/ci-image-once.sh drop "$local_tag" >/dev/null 2>&1; } \
          || die "the daemon's $local_tag ($held) is not main's build and is in use; a $class job refuses it"
        echo "ci-image-cache: the daemon's $local_tag ($held) is not main's published build; a $class job does not use it"
        held=''
      }
      # The run's one build, handed over as an artifact (IMAGE_TAR, the
      # file `save` wrote). It must load as $local_tag with the builder's
      # image id (IMAGE_ID); anything else fails the job: a handover that
      # does not arrive is never answered by a second build.
      if [ -n "${IMAGE_TAR:-}" ]; then
        [ -s "$IMAGE_TAR" ] || die "the handed-over $fam image $IMAGE_TAR is missing or empty"
        docker load -q -i "$IMAGE_TAR" >/dev/null || die "docker load of $IMAGE_TAR failed"
        got=$(docker image inspect -f '{{.Id}}' "$local_tag" 2>/dev/null) || die "$IMAGE_TAR does not hold $local_tag"
        want=${IMAGE_ID:-}
        [ -n "$want" ] && [ "$got" = "$want" ] || die "$local_tag loaded as $got, not the builder's ${want:-<no id>}"
        echo "ci-image-cache: loaded $local_tag ($got), built once in this run"
        exit 0
      fi
      if [ -n "$runtag" ]; then
        if [ -n "${IMAGE_REF:-}" ]; then
          case $IMAGE_REF in
            "ghcr.io/$path@sha256:"*) if has_run_image; then exit 0; fi ;;
          esac
        elif [ "$class" = pr ]; then
          if has_run_image; then exit 0; fi
          if scripts/ci-image-once.sh take "$local_tag"; then exit 0; fi
        fi
      elif [ -n "$held" ] && [ "$class" = pr ]; then
        echo "ci-image-cache: the daemon holds $local_tag; no pull (a pr job)"
        exit 0
      fi
      # The image this very run built on this host, once for its jobs. A main
      # or mq job first asks whether main published one for this hash.
      if [ "$class" = pr ] && [ -z "${IMAGE_REF:-}" ] && [ -x scripts/ci-image-once.sh ] && scripts/ci-image-once.sh built "$local_tag"; then
        exit 0
      fi
      if [ -z "${GHCR_TOKEN:-}" ]; then
        distrust
        echo "ci-image-cache: no GHCR_TOKEN (the job's GITHUB_TOKEN); the job builds $local_tag"
        exit 1
      fi
      # IMAGE_REF is the digest reference the run resolved once
      # (`resolve`); without it the job looks the tag up itself.
      if [ -n "${IMAGE_REF:-}" ]; then
        case $IMAGE_REF in
          "ghcr.io/$path@sha256:"*) digest=${IMAGE_REF#*@} ;;
          *) die "IMAGE_REF '$(hide "$IMAGE_REF")' is no digest reference of $path in the registry" ;;
        esac
        [[ $digest =~ ^sha256:[0-9a-f]{64}$ ]] || die "IMAGE_REF carries no sha256 digest"
      elif ! digest=$(ghcr_digest "$path" "$tag"); then
        distrust
        echo "ci-image-cache: the registry holds no $path:$tag (or the lookup failed); the job builds $local_tag"
        exit 1
      elif [ "$class" != pr ]; then
        IMAGE_REF="ghcr.io/$path@$digest"
        if [ -x scripts/ci-image-once.sh ] && has_run_image; then exit 0; fi
      fi
      ghcr_login || { distrust; echo "ci-image-cache: no registry login; the job builds $local_tag"; exit 1; }
      # Another job on this host may pull the same digest, remove its
      # digest reference or set the same tag at any point here. A round that
      # loses such a race starts again; the layers are already there.
      try=1
      while :; do
        if ! pull_image "ghcr.io/$path@$digest"; then
          distrust
          echo "ci-image-cache: no pulled image; the job builds $local_tag"
          exit 1
        fi
        got=$(docker image inspect -f '{{.Id}}' "ghcr.io/$path@$digest" 2>/dev/null) || got=''
        if [ -n "$runtag" ]; then
          # The run's record and the run tag, then the shared tag.
          rc=1
          if [ -n "$got" ]; then
            rc=0
            scripts/ci-image-once.sh record "$local_tag" "$got" ${runtag:+${IMAGE_REF:+"$digest"}} || rc=$?
          fi
          if [ "$rc" -eq 0 ]; then
            scripts/ci-image-once.sh share "$local_tag" "$got" || true
            break
          fi
          if [ "$rc" -eq 3 ]; then
            docker image rm "ghcr.io/$path@$digest" >/dev/null 2>&1 || true   # untags only
            echo "ci-image-cache: this run's $local_tag$runtag on this host is not the image of $digest; no pulled image"
            exit 1
          fi
        elif [ -n "$got" ]; then
          # The record first: from here on no job of this run takes the tag off.
          if [ -x scripts/ci-image-once.sh ]; then
            mainref=''
            [ "$class" = pr ] || mainref=$digest
            scripts/ci-image-once.sh record "$local_tag" "$got" ${mainref:+"$mainref"} >/dev/null 2>&1 || true
          fi
          held=$(docker image inspect -f '{{.Id}}' "$local_tag" 2>/dev/null) || held=''
          [ "$held" != "$got" ] || break
          if [ -n "$held" ]; then
            echo "ci-image-cache: the daemon's $local_tag ($held) is not main's build ($got); main's replaces it"
          fi
          if docker tag "$got" "$local_tag" >/dev/null 2>&1; then break; fi
        fi
        if [ "$try" -ge 5 ]; then
          distrust
          echo "ci-image-cache: $local_tag could not be set to main's build in $try tries; the job builds it"
          exit 1
        fi
        try=$((try + 1))
        sleep "${CI_PULL_WAIT:-1}"
      done
      docker image rm "ghcr.io/$path@$digest" >/dev/null 2>&1 || true   # untags only
      echo "ci-image-cache: pulled $path@$digest ($tag) as $local_tag$runtag"
      exit 0
      ;;
    save)
      # `save <family> <file>` writes the image the daemon holds as
      # $local_tag, or under this job's name for it, to <file> for the run's
      # other jobs and prints its id.
      [ -n "${1:-}" ] || die "usage: ci-image-cache.sh save toolchain|it <file>"
      own_image || die "this job has no $local_tag to save"
      got=$(docker image inspect -f '{{.Id}}' "$mine" 2>/dev/null) || die "the daemon holds no $mine to save"
      # A hand-off is a workflow artifact, which anyone who can read a
      # public repository's runs can download: the image is checked first.
      scripts/ci-image-history.sh "$mine" \
        || die "$mine carries a private address, a runner-provided address or a credential in its history or config; refusing to save it"
      docker save -o "$1" "$mine" || die "docker save of $mine failed"
      printf '%s\n' "$got"
      exit 0
      ;;
    publish)
      [ "${GITHUB_EVENT_NAME:-}" = push ] || [ "${GITHUB_EVENT_NAME:-}" = workflow_dispatch ] \
        || die "publish runs on a push to main or a dispatch on main only"
      [ "${GITHUB_REF:-}" = refs/heads/main ] || die "publish runs on main only"
      [ -n "${GHCR_TOKEN:-}" ] || die "GHCR_TOKEN is not set (the publishing job passes the workflow GITHUB_TOKEN)"
      ghcr_login || die "no registry login; nothing is published"
      if DOCKER_CONFIG=$cfg docker manifest inspect "$ref" >/dev/null 2>&1; then
        echo "ci-image-cache: ghcr.io holds $ref; nothing to publish"
        exit 0
      fi
      if [ "$fam" = toolchain ]; then
        build_toolchain "$@"
        own_image || die "this job has no $local_tag to publish"
      else
        # The integration image is published as the run built it (its
        # build upgrades Alpine packages, so a rebuild can differ); never
        # rebuilt here.
        own_image && docker image inspect "$mine" >/dev/null 2>&1 || die "the daemon holds no $local_tag of this job to publish (load the run's build first)"
      fi
      local tar=$fam-image.tar
      docker save -o "$tar" "$mine"
      want=$(make -s toolchain-image)   # trivy runs in it
      [ -z "$runtag" ] || want=$(scripts/ci-image-once.sh tag "$want")
      if ! scripts/in-toolchain-image.sh "$want" \
          trivy image --input "$tar" --ignore-unfixed --skip-dirs /opt/go/mod --severity CRITICAL,HIGH --exit-code 1; then
        rm -f "${tar:?}"
        die "trivy image found a fixed CRITICAL or HIGH vulnerability in $local_tag; refusing the push"
      fi
      rm -f "${tar:?}"
      scripts/ci-image-history.sh "$mine" \
        || die "$local_tag carries a private address in its history or config; refusing the push"
      docker tag "$mine" "$ref"
      # ghcr.io at times denies the push that creates a new package and
      # takes the same push a minute later: a bounded retry,
      # then a failure that says what to check.
      try=1
      until DOCKER_CONFIG=$cfg docker push -q "$ref" >/dev/null; do
        [ "$try" -lt "${CI_PUBLISH_TRIES:-4}" ] \
          || die "ghcr.io refused the push of $ref $try times; if the package ghcr.io/$path exists, an organization owner adds this repository with the Write role under the package's Manage Actions access"
        echo "ci-image-cache: ghcr.io refused the push of $ref (attempt $try); retrying in ${CI_PUBLISH_WAIT:-30}s"
        sleep "${CI_PUBLISH_WAIT:-30}"
        try=$((try + 1))
      done
      digest=$(docker image inspect --format '{{index .RepoDigests 0}}' "$ref" 2>/dev/null || echo unknown)
      docker image rm "$ref" >/dev/null 2>&1 || true
      echo "ci-image-cache: published $local_tag as $digest"
      echo "::notice title=$fam-image::$digest"
      exit 0
      ;;
    *)
      die "usage: ci-image-cache.sh resolve|pull [toolchain|it|third-party <NAME>] | save toolchain|it <file> | publish [toolchain|it] [make args] | mirror"
      ;;
  esac
}

case ${GITHUB_SERVER_URL:-} in
  '') echo "ci-image-cache: no forge on this host; nothing to do"; exit 0 ;;
  https://github.com) ghcr "$@" ;;
esac
host=${GITHUB_SERVER_URL#*://}
host=${host%%/*}
registry=$host
ns=${CI_IMAGE_NAMESPACE:-}
[ -n "$ns" ] || die "CI_IMAGE_NAMESPACE is not set (the repository Actions variable)"

local_tag=$(make -s toolchain-image) || die "make -s toolchain-image failed"
case $local_tag in
  *:*) ;;
  *) die "make -s toolchain-image printed '$local_tag', not <name>:<tag>" ;;
esac
[ -z "$runtag" ] || local_tag=${local_tag%"$runtag"}
remote="$host/$ns/$local_tag-main"

cfg=$(mktemp -d)
cleanup() { rm -f "$cfg/config.json"; rmdir "$cfg" 2>/dev/null || true; }
trap cleanup EXIT

case ${1:-} in
  pull)
    if [ -n "$runtag" ]; then
      class=$(trust_class) || exit 1
      if scripts/ci-image-once.sh built "$local_tag"; then exit 0; fi
      if [ "$class" = pr ] && scripts/ci-image-once.sh take "$local_tag"; then exit 0; fi
    elif docker image inspect "$local_tag" >/dev/null 2>&1; then
      echo "ci-image-cache: the daemon holds $local_tag; no pull"
      exit 0
    fi
    if ! pull_image "$remote"; then
      echo "ci-image-cache: no pulled image; the job builds $local_tag"
      exit 1
    fi
    digest=$(docker image inspect --format '{{index .RepoDigests 0}}' "$remote" 2>/dev/null || echo unknown)
    if [ -n "$runtag" ]; then
      got=$(docker image inspect -f '{{.Id}}' "$remote" 2>/dev/null) || got=''
      if [ -z "$got" ] || ! scripts/ci-image-once.sh record "$local_tag" "$got"; then
        echo "ci-image-cache: $local_tag$runtag could not be set to $(hide "$remote"); the job builds it"
        exit 1
      fi
      scripts/ci-image-once.sh share "$local_tag" "$got" || true
      local_tag=$local_tag$runtag
    else
      docker tag "$remote" "$local_tag"
    fi
    docker image rm "$remote" >/dev/null 2>&1 || true   # untags only; $local_tag keeps the image
    echo "ci-image-cache: pulled $(hide "$digest") as $local_tag"
    ;;
  publish)
    shift
    [ "${GITHUB_EVENT_NAME:-}" = push ] && [ "${GITHUB_REF:-}" = refs/heads/main ] \
      || die "publish runs on a push to main only"
    [ -n "${RELEASE_REGISTRY_USER:-}" ] || die "RELEASE_REGISTRY_USER is not set (the release runner's env file exports it)"
    [ -n "${RELEASE_REGISTRY_TOKEN:-}" ] || die "RELEASE_REGISTRY_TOKEN is not set (the release runner's env file exports it)"
    [ "${RELEASE_REGISTRY:-$host}" = "$host" ] || die "RELEASE_REGISTRY is not this forge's registry; refusing the push"
    if DOCKER_CONFIG=$cfg docker manifest inspect "$remote" >/dev/null 2>&1; then
      echo "ci-image-cache: the registry holds $(hide "$remote"); nothing to publish"
      exit 0
    fi
    build_toolchain "$@"
    own_image || die "this job has no $local_tag to publish"
    tar=toolchain-image.tar
    trap 'cleanup; rm -f "${tar:?}"' EXIT
    docker save -o "$tar" "$mine"
    scripts/in-toolchain-image.sh "$mine" \
      trivy image --input "$tar" --ignore-unfixed --skip-dirs /opt/go/mod --severity CRITICAL,HIGH --exit-code 1 \
      || die "trivy image found a fixed CRITICAL or HIGH vulnerability in $local_tag; refusing the push"
    rm -f "${tar:?}"
    scripts/ci-image-history.sh "$mine" \
      || die "$local_tag carries a private address in its history or config; refusing the push"
    # What docker says names the host, so it goes through pull_error.
    err=$(printf '%s' "$RELEASE_REGISTRY_TOKEN" \
      | DOCKER_CONFIG=$cfg docker login "$host" -u "$RELEASE_REGISTRY_USER" --password-stdin 2>&1 >/dev/null) \
      || die "the registry login failed: $(pull_error "$err")"
    docker tag "$mine" "$remote"
    err=$(DOCKER_CONFIG=$cfg docker push -q "$remote" 2>&1 >/dev/null) \
      || die "the push of $(hide "$remote") failed: $(pull_error "$err")"
    digest=$(docker image inspect --format '{{index .RepoDigests 0}}' "$remote" 2>/dev/null || echo unknown)
    docker image rm "$remote" >/dev/null 2>&1 || true
    echo "ci-image-cache: published $local_tag as $(hide "$digest")"
    ;;
  *)
    die "usage: ci-image-cache.sh pull | publish [make args]"
    ;;
esac
