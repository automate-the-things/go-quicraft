#!/usr/bin/env bash
# ci-free-disk.sh v1 (ci-template v1.86.0): free a GitHub-hosted runner's disk
# only when it is short, and in the background, so the job's first steps
# (checkout, image pulls) run while the large preinstalled toolsets are
# deleted. Ships beside ci.yml; copy it to scripts/ with the workflow.
#
#   scripts/ci-free-disk.sh start   # at the job's start
#   scripts/ci-free-disk.sh wait    # before the first step that needs the space
#
# start: does nothing off a GitHub-hosted runner (RUNNER_ENVIRONMENT) or when
# the filesystem of DOCKER_ROOT (default /var/lib/docker, else /) already has
# CI_FREE_DISK_MIN_GB free (default 40). Otherwise it deletes FREE_DISK_PATHS
# (toolsets no CI job of ours uses) in the background and records the pid in
# $RUNNER_TEMP/ci-free-disk.pid. wait: waits for that deletion, at most
# CI_FREE_DISK_WAIT_SECONDS (default 600), then prints the free space; it
# fails only when the deletion is still running at the bound. Deleting never
# touches Docker's data, the workspace or the tool cache Go uses.
set -uo pipefail

: "${CI_FREE_DISK_MIN_GB:=40}"
: "${CI_FREE_DISK_WAIT_SECONDS:=600}"
: "${RUNNER_TEMP:?RUNNER_TEMP is not set}"
DOCKER_ROOT=${DOCKER_ROOT:-/var/lib/docker}
FREE_DISK_PATHS=${FREE_DISK_PATHS:-/usr/share/dotnet /usr/local/lib/android /opt/ghc /usr/local/.ghcup /opt/hostedtoolcache/CodeQL /usr/local/share/boost /usr/share/swift /usr/local/julia* /opt/az /usr/local/share/powershell /usr/local/share/chromium /opt/microsoft}
pidf="$RUNNER_TEMP/ci-free-disk.pid"

free_gb() {
  local d=$DOCKER_ROOT
  [ -d "$d" ] || d=/
  df -P -B1G "$d" 2>/dev/null | awk 'NR == 2 { print $4 }'
}

case "${1:-}" in
  start)
    if [ "${RUNNER_ENVIRONMENT:-}" != github-hosted ]; then
      echo "free disk: not a GitHub-hosted runner; nothing to do"
      exit 0
    fi
    f=$(free_gb)
    if [ -n "$f" ] && [ "$f" -ge "$CI_FREE_DISK_MIN_GB" ]; then
      echo "free disk: ${f} GB free, at least ${CI_FREE_DISK_MIN_GB}; nothing to delete"
      exit 0
    fi
    echo "free disk: ${f:-unknown} GB free, under ${CI_FREE_DISK_MIN_GB}; deleting the unused toolsets in the background"
    # shellcheck disable=SC2086 # FREE_DISK_PATHS is a word list with globs
    nohup sudo rm -rf $FREE_DISK_PATHS >/dev/null 2>&1 &
    echo $! > "$pidf"
    ;;
  wait)
    if [ ! -f "$pidf" ]; then
      echo "free disk: no deletion was started"
      exit 0
    fi
    pid=$(cat "$pidf")
    t=0
    while kill -0 "$pid" 2>/dev/null; do
      if [ "$t" -ge "$CI_FREE_DISK_WAIT_SECONDS" ]; then
        echo "::error::the disk deletion is still running after ${CI_FREE_DISK_WAIT_SECONDS} s"
        exit 1
      fi
      sleep 2
      t=$((t + 2))
    done
    rm -f "$pidf"
    echo "free disk: ${t} s waited; $(free_gb) GB free"
    ;;
  *)
    echo "usage: ci-free-disk.sh start|wait" >&2
    exit 2
    ;;
esac
