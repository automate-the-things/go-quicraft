#!/usr/bin/env bash
# Copyright 2026 Jeremy Hahn
# SPDX-License-Identifier: Apache-2.0
#
# check-disk-format.sh <last-release-tag> [release-version]
# check-disk-format.sh --list
#
# Release gate for the persisted disk layouts, as check-wire-version.sh is the
# gate for the wire layout. Every layout a later build must read from disk is
# pinned by a golden fixture (docs/compatibility/engineering.md, "Pinned
# layouts and their golden fixtures"; the wire-only rows are left to the wire
# gate). The gate compares each fixture at HEAD with the same file at
# <last-release-tag>. The versioning rule it enforces is stated once in
# docs/compatibility/architecture.md, "Format versioning".
#
# release-version is the version being released (a leading v is ignored); it
# defaults to the VERSION file. It decides what a changed fixture needs:
#
#   - Before v1.0.0 (any 0.x version and any pre-release of 1.0.0), a changed
#     or removed fixture passes only when the tag's bytes are kept beside it
#     and a test reads them. Naming convention: the old bytes of
#     <dir>/<name>.bin are kept, unchanged, at <dir>/<name>.<last-release-tag>.bin
#     (for example entry.v1.0.0-rc.2.bin), and a compatibility test of the
#     owning package (the directory above testdata/) feeds them through the
#     production reader and checks the decoded result: a func TestXxx that
#     names the kept file in a string literal (a comment does not count) and
#     calls a function or method the package declares outside its tests
#     (scripts/disk-compat-tests.go finds them). The gate runs those tests on
#     the working tree, which a release cuts from HEAD, and each must pass.
#     This rule lives in kept_and_read below and nowhere else.
#   - From v1.0.0 on, disk formats are frozen: any changed fixture fails.
#
# A fixture absent at the tag is a new layout and has nothing to compare.
# --list prints the fixture list, one path per line.
set -euo pipefail

fixtures=(
	pkg/proto/testdata/golden/entry.bin
	pkg/proto/testdata/golden/configchange.bin
	pkg/proto/testdata/golden/membership.bin
	pkg/proto/testdata/golden/snapshot.bin
	pkg/proto/testdata/golden/state.bin
	pkg/proto/testdata/golden/snapshotfile.bin
	pkg/logdb/waldb/testdata/golden/walformat.bin
	pkg/logdb/waldb/testdata/golden/chunk.bin
	pkg/logdb/waldb/testdata/golden/record-entries.bin
	pkg/logdb/waldb/testdata/golden/record-state.bin
	pkg/logdb/waldb/testdata/golden/record-state-loghold.bin
	pkg/logdb/waldb/testdata/golden/record-snapshot.bin
	pkg/logdb/waldb/testdata/golden/record-bootstrap.bin
	pkg/logdb/waldb/testdata/golden/record-compact.bin
	pkg/logdb/waldb/testdata/golden/retired.bin
	pkg/logdb/waldb/testdata/golden/floors.bin
	pkg/internal/engine/testdata/golden/snapshot-meta.bin
	pkg/internal/engine/testdata/golden/snapshot-frame-aad.bin
	pkg/testdata/golden/export-artifact.bin
	pkg/testdata/golden/host-identity.bin
	pkg/seal/testdata/golden/barrier-frame.bin
	pkg/seal/testdata/golden/sealed-root-key.bin
	pkg/seal/testdata/golden/sealed-state-mac.bin
)

if [ "${1:-}" = "--list" ] && [ $# -eq 1 ]; then
	printf '%s\n' "${fixtures[@]}"
	exit 0
fi
if [ $# -lt 1 ] || [ $# -gt 2 ] || [ -z "$1" ]; then
	echo "usage: $0 <last-release-tag> [release-version] | --list" >&2
	exit 2
fi
tag=$1
version=${2:-}
here=$(cd "$(dirname "$0")" && pwd)
if [ -z "$version" ]; then
	if [ ! -f VERSION ]; then
		echo "check-disk-format: no release version given and no VERSION file" >&2
		exit 2
	fi
	version=$(tr -d '[:space:]' <VERSION)
fi
version=${version#v}

if ! git rev-parse -q --verify "refs/tags/$tag^{commit}" >/dev/null; then
	echo "check-disk-format: tag $tag does not exist" >&2
	exit 2
fi

# blob <rev> <path> prints the object id of <path> at <rev>, or nothing.
blob() { git rev-parse -q --verify "$1:$2" 2>/dev/null || true; }

# frozen succeeds when version is v1.0.0 or later. A pre-release of 1.0.0 is
# before v1.0.0; a pre-release of any later version is after it.
frozen() {
	local re='^([0-9]+)\.([0-9]+)\.([0-9]+)(-[0-9A-Za-z.-]+)?$'
	if ! [[ $version =~ $re ]]; then
		echo "check-disk-format: release version '$version' is not X.Y.Z[-pre]" >&2
		exit 2
	fi
	local major=${BASH_REMATCH[1]} minor=${BASH_REMATCH[2]} patch=${BASH_REMATCH[3]} pre=${BASH_REMATCH[4]}
	[ "$major" -ge 1 ] || return 1
	if [ "$major" -eq 1 ] && [ "$minor" -eq 0 ] && [ "$patch" -eq 0 ] && [ -n "$pre" ]; then
		return 1
	fi
	return 0
}

# kept_and_read <fixture> <old-blob> succeeds when HEAD keeps the tag's bytes
# of <fixture> beside it under the naming convention in the header and a
# _test.go file of the owning package names the kept file.
kept_and_read() {
	local f=$1 old=$2
	local kept=${f%.bin}.$tag.bin
	local pkg=${f%%/testdata/*}
	if [ "$(blob HEAD "$kept")" != "$old" ]; then
		echo "  $f: the $tag bytes are not kept at $kept" >&2
		return 1
	fi
	local tests out t
	if ! tests=$(go run "$here/disk-compat-tests.go" "$pkg" "${kept##*/}"); then
		echo "  $f: could not list the tests of $pkg" >&2
		return 1
	fi
	if [ -z "$tests" ]; then
		echo "  $f: no test in $pkg names $kept in a string literal and calls the package's reader" >&2
		return 1
	fi
	if ! out=$(go test -count=1 -v -run "^($(printf '%s\n' "$tests" | paste -s -d '|'))\$" "./$pkg" 2>&1); then
		echo "  $f: the test reading $kept failed:" >&2
		printf '%s\n' "$out" | tail -n 20 >&2
		return 1
	fi
	for t in $tests; do
		if ! printf '%s\n' "$out" | grep -q -F -e "--- PASS: $t "; then
			echo "  $f: $t, which reads $kept, did not pass (skipped or not run)" >&2
			return 1
		fi
	done
}

changed=()
for f in "${fixtures[@]}"; do
	old=$(blob "$tag" "$f")
	[ -n "$old" ] || continue
	[ "$(blob HEAD "$f")" = "$old" ] || changed+=("$f")
done

if [ ${#changed[@]} -eq 0 ]; then
	echo "check-disk-format: disk layouts unchanged since $tag"
	exit 0
fi
if frozen; then
	echo "check-disk-format: disk layouts changed since $tag, and disk formats are frozen from v1.0.0 (releasing $version):" >&2
	printf '  %s\n' "${changed[@]}" >&2
	exit 1
fi
rc=0
for f in "${changed[@]}"; do
	kept_and_read "$f" "$(blob "$tag" "$f")" || rc=1
done
if [ $rc -ne 0 ]; then
	echo "check-disk-format: a disk layout changed since $tag without its $tag bytes kept and read by a test." >&2
	echo "Keep the old fixture at <dir>/<name>.$tag.bin and add a test that reads it (scripts/check-disk-format.sh header)." >&2
	exit 1
fi
echo "check-disk-format: disk layouts changed since $tag, each with its $tag bytes kept and read (releasing $version):"
printf '  %s\n' "${changed[@]}"
