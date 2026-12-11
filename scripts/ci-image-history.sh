#!/usr/bin/env bash
# scripts/ci-image-history.sh: fail when an image carries a private address,
# a runner-provided address or a credential (ci-image-history v2, ci-template
# v1.85.3). A build takes the runner's
# caches and proxies as BuildKit secrets, which no layer and no history entry
# keeps; a build argument's value, by contrast, is recorded in every RUN of
# the history, and an ENV in the config. Any image may one day be pushed
# beyond the LAN, and internal addresses stay out of everything public,
# metadata included. For each image it reads the history (every
# entry's command and comment) and the config (env, labels, command) and
# fails on:
#   - an RFC 1918 address;
#   - v2: any runner-provided internal address or host NAME this job's
#     environment holds: exactly the entries, host:port pairs and hosts
#     scripts/ci-mask-lan.sh (beside this script) masks, so one rule decides
#     what is internal (DEVCACHE_*, GOPROXY, *_REGISTRY; an RFC 1918
#     address, an internal suffix or a single-label host), matched as a
#     whole word;
#   - v2: a credential's shape: a GitHub token, an AWS access key id, a PEM
#     private key, or a URL with a password in it.
# It names the image, the entry and the class, never the value. It runs on
# every runner kind: on a GitHub-hosted runner the variables are unset and
# the address and credential classes still apply.
#
#   usage: scripts/ci-image-history.sh <image>...
set -euo pipefail

if [ $# -eq 0 ]; then
	echo "usage: scripts/ci-image-history.sh <image>..." >&2
	exit 2
fi

octet='(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])'
private="(^|[^0-9.])(10\.$octet|172\.(1[6-9]|2[0-9]|3[01])|192\.168)\.$octet\.$octet([^0-9]|\$)"
credential='(gh[pousr]_[A-Za-z0-9]{36}|github_pat_[A-Za-z0-9_]{22,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY-----|[a-zA-Z][a-zA-Z0-9+.-]*://[^/@[:space:]:]+:[^/@[:space:]]+@)'
# The internal values of this job's environment, one per line, from the
# masking script's ::add-mask:: lines.
mask_lan=$(dirname "$0")/ci-mask-lan.sh
[ -x "$mask_lan" ] || { echo "ci-image-history: no executable $mask_lan beside it" >&2; exit 1; }
internal=$("$mask_lan" | sed -n 's/^::add-mask:://p' | sort -u)

# The line numbers of $1 that carry a runner-provided internal value.
runner_lines() {
	[ -n "$internal" ] || return 0
	{ grep -Fiwn -f <(printf '%s\n' "$internal") <<<"$1" || :; } | cut -d: -f1
}

status=0
for image in "$@"; do
	if ! history=$(docker history --no-trunc --format '{{.CreatedBy}} {{.Comment}}' "$image") ||
		! config=$(docker image inspect --format '{{json .Config}}' "$image"); then
		echo "ci-image-history: cannot read $image" >&2
		exit 1
	fi
	while IFS=: read -r entry _; do
		echo "ci-image-history: $image: history entry $entry carries a private address" >&2
		status=1
	done < <(grep -En "$private" <<<"$history" || :)
	while read -r entry; do
		echo "ci-image-history: $image: history entry $entry carries a runner-provided address" >&2
		status=1
	done < <(runner_lines "$history")
	while IFS=: read -r entry _; do
		echo "ci-image-history: $image: history entry $entry carries a credential" >&2
		status=1
	done < <(grep -En "$credential" <<<"$history" || :)
	if grep -Eq "$private" <<<"$config"; then
		echo "ci-image-history: $image: its config (env, labels, command) carries a private address" >&2
		status=1
	fi
	if [ -n "$(runner_lines "$config")" ]; then
		echo "ci-image-history: $image: its config (env, labels, command) carries a runner-provided address" >&2
		status=1
	fi
	if grep -Eq "$credential" <<<"$config"; then
		echo "ci-image-history: $image: its config (env, labels, command) carries a credential" >&2
		status=1
	fi
done
exit "$status"
