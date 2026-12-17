#!/usr/bin/env bash
# previous-candidate.sh <tag>: prints the release candidate a release of <tag>
# upgrades from in release.yml's upgrade gate (#1512): the highest
# vX.Y.Z-rc.N tag that orders below <tag> and is at another commit.
#
# Order is semver precedence: vX.Y.Z-alpha < vX.Y.Z-rc.N < vX.Y.Z, so the
# previous candidate of v1.2.0-rc.3 is v1.2.0-rc.2 (or an older one if rc.2
# is at the same commit), and of v1.2.0 it is the newest v1.2.0-rc.N at
# another commit, else an older candidate. No such tag fails: the gate never
# skips.
set -euo pipefail

fail() {
	echo "test/upgrade/previous-candidate.sh: $*" >&2
	exit 1
}

[ $# -eq 1 ] || fail "usage: previous-candidate.sh <tag>"
tag=$1

# key prints a sortable key for a release tag, or nothing for another name:
# major minor patch kind n, with kind 0 for -alpha, 1 for -rc.N, 2 for none.
key() {
	local re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-alpha|-rc\.([1-9][0-9]*))?$'
	[[ $1 =~ $re ]] || return 0
	local kind=2 n=0
	case ${BASH_REMATCH[4]} in
	-alpha) kind=0 ;;
	-rc.*) kind=1 n=${BASH_REMATCH[5]} ;;
	esac
	printf '%010d %010d %010d %d %010d\n' "${BASH_REMATCH[1]}" "${BASH_REMATCH[2]}" "${BASH_REMATCH[3]}" "$kind" "$n"
}

want=$(key "$tag")
[ -n "$want" ] || fail "$tag is not a release tag (vX.Y.Z, vX.Y.Z-rc.N or vX.Y.Z-alpha)"
at=$(git rev-parse -q --verify "refs/tags/$tag^{commit}" 2>/dev/null) || fail "no tag $tag here"

best= bestkey=
for cand in $(git tag --list 'v*-rc.*'); do
	k=$(key "$cand")
	[ -n "$k" ] || continue
	[[ $k < $want ]] || continue
	[ "$(git rev-parse "refs/tags/$cand^{commit}")" != "$at" ] || continue
	if [ -z "$best" ] || [[ $k > $bestkey ]]; then
		best=$cand bestkey=$k
	fi
done
[ -n "$best" ] || fail "no release candidate tag orders below $tag at another commit; fetch the tags (fetch-depth: 0)"
echo "$best"
