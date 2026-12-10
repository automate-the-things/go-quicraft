#!/usr/bin/env bash
# ci-buildx-reap.sh: remove a CI job's per-job BuildKit builders (#1418).
#
#   scripts/ci-buildx-reap.sh            reap every builder of this job
#   scripts/ci-buildx-reap.sh NAME...    remove the named builders only
#
# The Makefile's BUILDX_SETUP creates each devcontainer build's builder as
# go-quicraft-ci-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT-$GITHUB_JOB-<pid> and an
# EXIT trap in the recipe's shell removes it. A cancelled job's process tree
# is killed before that trap runs, which leaves the builder's BuildKit
# container and its buildx_buildkit_<name>_state volume on the host. Each
# job that builds therefore runs this script from an `if: always()` step,
# which runs on a cancelled job too, and it removes every builder whose name
# is this job's prefix followed by a PID. A matrix job's legs share
# GITHUB_JOB, so each leg sets BUILDX_LEG (its strategy.job-index), which
# the name carries before the PID, and reaps only its own builders.
#
# A builder that is already gone is success. Any other failure prints
# docker's error and exits non-zero: a builder that cannot be removed is a
# leak, not a detail.
set -u

prefix="go-quicraft-ci-${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-0}-${GITHUB_JOB:-job}-${BUILDX_LEG:+$BUILDX_LEG-}"

if ! command -v docker >/dev/null 2>&1; then
	# No docker, so no builder this job could have created.
	exit 0
fi

# rm_builder NAME: remove one builder; "no builder" is success.
rm_builder() {
	local out
	if out=$(docker buildx rm --force "$1" 2>&1); then
		echo "ci-buildx-reap: removed builder $1"
		return 0
	fi
	case "$out" in
	*"no builder"*) return 0 ;;
	esac
	echo "ci-buildx-reap: docker buildx rm --force $1 failed: $out" >&2
	return 1
}

rc=0
if [ "$#" -gt 0 ]; then
	for name in "$@"; do
		rm_builder "$name" || rc=1
	done
	exit "$rc"
fi

if ! names=$(docker buildx ls --format '{{.Name}}' 2>&1); then
	echo "ci-buildx-reap: docker buildx ls failed: $names" >&2
	exit 1
fi

while IFS= read -r name; do
	case "$name" in
	"$prefix"*) ;;
	*) continue ;;
	esac
	pid=${name#"$prefix"}
	case "$pid" in
	'' | *[!0-9]*) continue ;;
	esac
	rm_builder "$name" || rc=1
done <<<"$names"
exit "$rc"
