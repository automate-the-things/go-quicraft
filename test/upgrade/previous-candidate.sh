#!/usr/bin/env bash
# previous-candidate.sh <tag> [<commit>]: prints the release candidate a
# release of <tag> upgrades from, in make release-candidate's upgrade gate
# and in release.yml's upgrade job (#1512): the newest vX.Y.Z-rc.N tag that
# orders below <tag> and is at another commit. Plain vX.Y.Z and vX.Y.Z-alpha
# tags are never chosen; <tag> itself may be of any of the three kinds.
#
# Order is semver precedence on the numeric key, never on tag text:
# vX.Y.Z-alpha < vX.Y.Z-rc.N < vX.Y.Z, and rc.9 < rc.10. So the previous
# candidate of v1.2.0-rc.3 is v1.2.0-rc.2 (or an older rc if rc.2 is at the
# same commit), of v1.2.0 it is the newest v1.2.0-rc.N, and of v1.2.0-alpha
# it is the newest v1.1.x-rc.N. When the tag <tag> does not exist yet (make
# release-candidate runs the gate before it makes the tag), <commit> is
# where it will be. No such tag fails: the gate never skips.
#
# A malformed tag is refused, never compared or skipped: an rc-shaped tag
# that does not peel to a commit (a tag on a tree or blob), or <tag> or an
# rc-shaped tag with a numeric field longer than nine digits, exits non-zero
# with an error naming it.
#
# PREVIOUS_CANDIDATE_TAGS names the ref namespace the tags are read from
# (default refs/tags). make release-candidate sets it to
# refs/release-baseline, the release remote's tags as release-wire-gate
# fetched them, so a local-only tag is never chosen.
set -euo pipefail

fail() {
	echo "test/upgrade/previous-candidate.sh: $*" >&2
	exit 1
}

[ $# -eq 1 ] || [ $# -eq 2 ] || fail "usage: previous-candidate.sh <tag> [<commit>]"
tag=$1
ns=${PREVIOUS_CANDIDATE_TAGS:-refs/tags}
ns=${ns%/}
[[ $ns == refs/* ]] || fail "PREVIOUS_CANDIDATE_TAGS must name a ref namespace under refs/, not $ns"

# key <name> <kinds> prints a sortable key for a release tag whose kind is in
# <kinds> (a = -alpha, r = -rc.N, p = plain), or nothing for another name:
# major minor patch kind n, with kind 0 for -alpha, 1 for -rc.N, 2 for none.
# A name of an accepted kind with a numeric field over nine digits fails.
key() {
	local shape='^v([0-9]+)\.([0-9]+)\.([0-9]+)(-alpha|-rc\.([0-9]+))?$'
	local re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-alpha|-rc\.([1-9][0-9]*))?$'
	[[ $1 =~ $shape ]] || return 0
	local kind=p
	case ${BASH_REMATCH[4]} in
	-alpha) kind=a ;;
	-rc.*) kind=r ;;
	esac
	[[ $2 == *$kind* ]] || return 0
	local f
	for f in "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}" "${BASH_REMATCH[5]}"; do
		[ ${#f} -le 9 ] || fail "$1 has a numeric field longer than nine digits; refusing it"
	done
	[[ $1 =~ $re ]] || return 0
	local n=0
	case $kind in
	a) kind=0 ;;
	r) kind=1 n=${BASH_REMATCH[5]} ;;
	p) kind=2 ;;
	esac
	printf '%09d %09d %09d %d %09d\n' "$((10#${BASH_REMATCH[1]}))" "$((10#${BASH_REMATCH[2]}))" "$((10#${BASH_REMATCH[3]}))" "$kind" "$((10#$n))"
}

want=$(key "$tag" apr) || exit 1
[ -n "$want" ] || fail "$tag is not a release tag (vX.Y.Z, vX.Y.Z-rc.N or vX.Y.Z-alpha)"
if git rev-parse -q --verify "$ns/$tag" >/dev/null 2>&1; then
	at=$(git rev-parse -q --verify "$ns/$tag^{commit}" 2>/dev/null) || fail "tag $tag does not peel to a commit; refusing it"
else
	[ $# -eq 2 ] || fail "no tag $tag here"
	at=$(git rev-parse -q --verify "$2^{commit}" 2>/dev/null) || fail "no tag $tag here and no commit $2"
fi

best= bestkey=
for cand in $(git for-each-ref --format='%(refname)' "$ns/"); do
	cand=${cand#"$ns/"}
	k=$(key "$cand" r) || exit 1
	[ -n "$k" ] || continue
	c=$(git rev-parse -q --verify "$ns/$cand^{commit}" 2>/dev/null) || fail "tag $cand does not peel to a commit; refusing it"
	[[ $k < $want ]] || continue
	[ "$c" != "$at" ] || continue
	if [ -z "$best" ] || [[ $k > $bestkey ]]; then
		best=$cand bestkey=$k
	fi
done
[ -n "$best" ] || fail "no vX.Y.Z-rc.N tag orders below $tag at another commit; fetch the tags (fetch-depth: 0)"
echo "$best"
