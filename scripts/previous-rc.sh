#!/usr/bin/env bash
# previous-rc.sh <tag>: prints the release candidate that precedes <tag>, the
# build release.yml passes to `make test-upgrade` as UPGRADE_FROM
# (docs/SPEC.md rolling-upgrade-proof, #1537).
#
# <tag> of the form vX.Y.Z-rc.N: prints the newest v*-rc.* tag in this
# repository that sorts below it by version and names another commit, and
# fails when there is none, so a candidate never publishes without the
# two-build upgrade test. Any other <tag> is not a candidate: prints nothing.
# The tags must be fetched first (a full-history checkout).
set -euo pipefail

fail() {
	echo "scripts/previous-rc.sh: $*" >&2
	exit 1
}

[ $# -eq 1 ] || fail "usage: previous-rc.sh <tag>"
tag=$1
rc='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-rc\.[1-9][0-9]*$'
[[ $tag =~ $rc ]] || exit 0

# resolve prints the commit a ref names, or nothing.
resolve() {
	git rev-parse -q --verify --end-of-options "refs/tags/$1^{commit}" 2>/dev/null || true
}
self=$(resolve "$tag")

# The candidates and <tag> itself, newest first by version; the first
# candidate after <tag> is the preceding one.
seen=0
while IFS= read -r t; do
	if [ "$t" = "$tag" ]; then
		seen=1
		continue
	fi
	[ "$seen" -eq 1 ] || continue
	[[ $t =~ $rc ]] || continue
	if [ "$(resolve "$t")" != "$self" ]; then
		printf '%s\n' "$t"
		exit 0
	fi
done < <({ git tag --list 'v*-rc.*'; printf '%s\n' "$tag"; } | sort -u | sort -V -r)

fail "no release candidate precedes $tag (git fetch --tags first); the two-build upgrade test needs the previous candidate's build"
