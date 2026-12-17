#!/usr/bin/env bash
# previous-candidate.sh <tag> [<commit>]: prints the release a release of
# <tag> upgrades from, in make release-candidate's upgrade gate and in
# release.yml's upgrade job (#1512): the newest vX.Y.Z, vX.Y.Z-rc.N or
# vX.Y.Z-alpha tag that orders below <tag> and is at another commit.
#
# Order is semver precedence on the numeric key, never on tag text:
# vX.Y.Z-alpha < vX.Y.Z-rc.N < vX.Y.Z, and rc.9 < rc.10. So the previous
# release of v1.2.0-rc.3 is v1.2.0-rc.2 (or an older tag if rc.2 is at the
# same commit), of v1.2.0-alpha it is the newest v1.1.x tag of any kind.
# When the tag <tag> does not exist yet (make release-candidate runs the
# gate before it makes the tag), <commit> is where it will be. No such tag
# fails: the gate never skips.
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
if ! at=$(git rev-parse -q --verify "$ns/$tag^{commit}" 2>/dev/null); then
	[ $# -eq 2 ] || fail "no tag $tag here"
	at=$(git rev-parse -q --verify "$2^{commit}" 2>/dev/null) || fail "no tag $tag here and no commit $2"
fi

best= bestkey=
for cand in $(git for-each-ref --format='%(refname)' "$ns/"); do
	cand=${cand#"$ns/"}
	k=$(key "$cand")
	[ -n "$k" ] || continue
	[[ $k < $want ]] || continue
	[ "$(git rev-parse "$ns/$cand^{commit}")" != "$at" ] || continue
	if [ -z "$best" ] || [[ $k > $bestkey ]]; then
		best=$cand bestkey=$k
	fi
done
[ -n "$best" ] || fail "no release tag orders below $tag at another commit; fetch the tags (fetch-depth: 0)"
echo "$best"
