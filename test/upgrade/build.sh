#!/usr/bin/env bash
# build.sh <ref> <outdir>: builds the upgrade harness's node program twice,
# against the packages at <ref> (the previous build) and against this tree
# (the new build), each stamped with the commit it was built from, and prints
# the environment the tests in test/upgrade read.
#
# <ref> is UPGRADE_FROM; empty picks the newest v*-rc.* tag not at HEAD. The
# node program does not exist at <ref>, so this tree's test/upgrade/node is
# copied into the unpacked tree and built there, linking the old packages.
set -euo pipefail

fail() {
	echo "test/upgrade/build.sh: $*" >&2
	exit 1
}

[ $# -eq 2 ] || fail "usage: build.sh <ref> <outdir>"
ref=$1
out=$2
root=$(git rev-parse --show-toplevel)

# resolve prints the commit a ref names, or nothing.
resolve() {
	# --end-of-options: a ref starting with - is a name, never an option.
	git -C "$root" rev-parse -q --verify --end-of-options "$1^{commit}" 2>/dev/null || true
}

fetched=0
fetch_tags() {
	[ "$fetched" -eq 0 ] || return 0
	fetched=1
	# A shallow clone (CI's checkout) stays shallow: the build needs only the
	# tagged commit's tree, not its history.
	depth=
	[ "$(git -C "$root" rev-parse --is-shallow-repository)" != true ] || depth=--depth=1
	git -C "$root" fetch --tags -q $depth 2>/dev/null ||
		echo "test/upgrade/build.sh: git fetch --tags failed; using the local refs" >&2
}

new=$(git -C "$root" rev-parse HEAD)

if [ -z "$ref" ]; then
	fetch_tags
	for tag in $(git -C "$root" tag --list 'v*-rc.*' --sort=-v:refname); do
		if [ "$(resolve "$tag")" != "$new" ]; then
			ref=$tag
			break
		fi
	done
	[ -n "$ref" ] || fail "no v*-rc.* tag other than HEAD found; set UPGRADE_FROM to the previous build's tag or commit"
fi

old=$(resolve "$ref")
if [ -z "$old" ]; then
	fetch_tags
	old=$(resolve "$ref")
fi
[ -n "$old" ] || fail "UPGRADE_FROM=$ref does not name a commit here (after git fetch --tags); set UPGRADE_FROM to the previous build's tag or commit"
[ "$old" != "$new" ] || fail "UPGRADE_FROM=$ref is HEAD ($new); the upgrade needs two different builds"

mkdir -p "$out"
out=$(cd "$out" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

git -C "$root" archive --format=tar "$old" -- | tar -x -C "$tmp" || fail "cannot unpack UPGRADE_FROM=$ref ($old)"
rm -rf "$tmp/test/upgrade/node"
mkdir -p "$tmp/test/upgrade"
cp -R "$root/test/upgrade/node" "$tmp/test/upgrade/node"

(cd "$tmp" && GOWORK=off go build -ldflags "-X main.buildRef=$old" -o "$out/node-old" ./test/upgrade/node) >&2 ||
	fail "cannot build the node program against UPGRADE_FROM=$ref ($old)"
(cd "$root" && go build -ldflags "-X main.buildRef=$new" -o "$out/node-new" ./test/upgrade/node) >&2 ||
	fail "cannot build the node program against this tree ($new)"

echo "test/upgrade/build.sh: old build $ref ($old), new build HEAD ($new)" >&2
echo "UPGRADE_OLD_BIN=$out/node-old"
echo "UPGRADE_OLD_REF=$old"
echo "UPGRADE_NEW_BIN=$out/node-new"
echo "UPGRADE_NEW_REF=$new"
