#!/usr/bin/env bash
# Copyright 2026 Jeremy Hahn
# SPDX-License-Identifier: Apache-2.0
#
# check-disk-format.sh <last-release-tag> [release-version]
# check-disk-format.sh --list | --discriminators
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
# defaults to the VERSION file and is checked for shape and reported. What a
# changed fixture needs depends on <last-release-tag>:
#
#   - Up to and including v1.0.0-rc.1 disk layouts were changed in place and
#     the directories those builds wrote are wiped, not opened. A changed
#     fixture against such a tag is reported and passes.
#   - From v1.0.0-rc.2 on (the tag is v1.0.0-rc.2, a later candidate, v1.0.0
#     or any later release) a layout changes only when the new build reads the
#     old one. A changed or removed fixture passes only with both:
#       - a version bump: a discriminator of the layout (its version number,
#         magic or WAL payload-type byte, listed in discriminators below)
#         is declared differently at HEAD than at the tag; and
#       - the tag's bytes kept and decoded: the old bytes of
#         <dir>/<name>.bin are kept, unchanged, at
#         <dir>/<name>.<last-release-tag>.bin (for example
#         entry.v1.0.0-rc.2.bin), and a compatibility test of the owning
#         package (the directory above testdata/) feeds them through the
#         production reader and checks the decoded result: a func TestXxx
#         that names the kept file in a string literal (a comment does not
#         count) and calls a function or method the package declares outside
#         its tests (scripts/disk-compat-tests.go finds them). The gate runs
#         those tests on the working tree, which a release cuts from HEAD, and
#         each must pass.
#     This rule lives in bumped and kept_and_read below and nowhere else.
#
# A fixture absent at the tag is a new layout and has nothing to compare.
# --list prints the fixture list, one path per line.
# --discriminators prints "<fixture> <file> <identifier>", one per line.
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

# discriminators: "<fixture> <file> <identifier>" per line. A layout change
# moves at least one discriminator of its fixture: the format's version
# number, its magic, or the WAL payload-type byte of the record that carries
# it (docs/compatibility/engineering.md, "Version discriminators").
discriminators='
pkg/proto/testdata/golden/entry.bin pkg/logdb/waldb/db.go payloadTypeEntries
pkg/proto/testdata/golden/configchange.bin pkg/logdb/waldb/db.go payloadTypeEntries
pkg/proto/testdata/golden/membership.bin pkg/proto/membership.go membershipFormatVersion
pkg/proto/testdata/golden/snapshot.bin pkg/logdb/waldb/db.go payloadTypeSnapshot
pkg/proto/testdata/golden/state.bin pkg/logdb/waldb/db.go payloadTypeState
pkg/proto/testdata/golden/snapshotfile.bin pkg/logdb/waldb/db.go payloadTypeSnapshot
pkg/logdb/waldb/testdata/golden/walformat.bin pkg/logdb/waldb/format.go walFormatVersion
pkg/logdb/waldb/testdata/golden/chunk.bin pkg/logdb/waldb/format.go walFormatVersion
pkg/logdb/waldb/testdata/golden/record-entries.bin pkg/logdb/waldb/db.go payloadTypeEntries
pkg/logdb/waldb/testdata/golden/record-state.bin pkg/logdb/waldb/db.go payloadTypeState
pkg/logdb/waldb/testdata/golden/record-snapshot.bin pkg/logdb/waldb/db.go payloadTypeSnapshot
pkg/logdb/waldb/testdata/golden/record-snapshot.bin pkg/logdb/waldb/db.go membershipSectionVersion
pkg/logdb/waldb/testdata/golden/record-bootstrap.bin pkg/logdb/waldb/db.go payloadTypeBootstrap
pkg/logdb/waldb/testdata/golden/record-compact.bin pkg/logdb/waldb/db.go payloadTypeCompact
pkg/logdb/waldb/testdata/golden/retired.bin pkg/logdb/waldb/retired.go retiredMagic
pkg/logdb/waldb/testdata/golden/floors.bin pkg/logdb/waldb/compaction_floor.go floorsMagic
pkg/internal/engine/testdata/golden/snapshot-meta.bin pkg/internal/engine/snapshot_meta.go snapshotMetaVersion
pkg/internal/engine/testdata/golden/snapshot-frame-aad.bin pkg/internal/engine/snapshot_meta.go snapshotAADMagic
pkg/testdata/golden/export-artifact.bin pkg/host.go snapshotArtifactVersion
pkg/testdata/golden/host-identity.bin pkg/host_identity.go hostIdentityMagic
pkg/seal/testdata/golden/barrier-frame.bin pkg/seal/algorithm.go AlgAES256GCM
pkg/seal/testdata/golden/sealed-root-key.bin pkg/seal/kdf.go KDFArgon2id
pkg/seal/testdata/golden/sealed-root-key.bin pkg/seal/barrier.go HKDFV2
pkg/seal/testdata/golden/sealed-state-mac.bin pkg/seal/barrier.go sealedStateMACVersion
'

if [ "${1:-}" = "--list" ] && [ $# -eq 1 ]; then
	printf '%s\n' "${fixtures[@]}"
	exit 0
fi
if [ "${1:-}" = "--discriminators" ] && [ $# -eq 1 ]; then
	printf '%s\n' "$discriminators" | grep -v '^$'
	exit 0
fi
if [ $# -lt 1 ] || [ $# -gt 2 ] || [ -z "$1" ]; then
	echo "usage: $0 <last-release-tag> [release-version] | --list | --discriminators" >&2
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

# semver_re matches X.Y.Z[-pre]; BASH_REMATCH holds the four parts after a match.
semver_re='^([0-9]+)\.([0-9]+)\.([0-9]+)(-[0-9A-Za-z.-]+)?$'
if ! [[ $version =~ $semver_re ]]; then
	echo "check-disk-format: release version '$version' is not X.Y.Z[-pre]" >&2
	exit 2
fi

# versioned succeeds when the tag is v1.0.0-rc.2 or a later release: from it
# on a disk layout changes only when the new build reads the old one. A tag
# before it (any 0.x, v1.0.0-rc.1 or another pre-release of 1.0.0 that is not
# rc.2 or later) wrote directories that are wiped, not opened.
versioned() {
	local t=${tag#v}
	[[ $t =~ $semver_re ]] || return 1
	local major=${BASH_REMATCH[1]} minor=${BASH_REMATCH[2]} patch=${BASH_REMATCH[3]} pre=${BASH_REMATCH[4]}
	[ "$major" -ge 1 ] || return 1
	if [ "$major" -gt 1 ] || [ "$minor" -gt 0 ] || [ "$patch" -gt 0 ] || [ -z "$pre" ]; then
		return 0
	fi
	[[ $pre =~ ^-rc\.([0-9]+)$ ]] && [ "${BASH_REMATCH[1]}" -ge 2 ]
}

# decl <rev> <file> <identifier> prints the line of <file> at <rev> that
# declares <identifier>, blanks squeezed, or nothing.
decl() {
	git show "$1:$2" 2>/dev/null |
		grep -m 1 -E "^[[:space:]]*(const[[:space:]]+)?$3([[:space:]]+[A-Za-z0-9_.]+)?[[:space:]]*=" |
		tr -s '[:space:]' ' ' || true
}

# bumped <fixture> succeeds when a discriminator of <fixture> is declared
# differently at HEAD than at the tag. A discriminator HEAD does not declare
# is a stale table and fails the gate.
bumped() {
	local f=$1 fx file id now moved=0 found=0
	while read -r fx file id; do
		[ "$fx" = "$f" ] || continue
		found=1
		now=$(decl HEAD "$file" "$id")
		if [ -z "$now" ]; then
			echo "  $f: $file declares no $id at HEAD; fix the discriminators table" >&2
			return 1
		fi
		[ "$now" = "$(decl "$tag" "$file" "$id")" ] || moved=1
	done <<<"$discriminators"
	if [ $found -eq 0 ]; then
		echo "  $f: no discriminator listed; add it to the discriminators table" >&2
		return 1
	fi
	if [ $moved -eq 0 ]; then
		echo "  $f: changed without a version bump: no discriminator of it moved since $tag" >&2
		return 1
	fi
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
if ! versioned; then
	echo "check-disk-format: disk layouts changed in place since $tag, which is before v1.0.0-rc.2; directories it wrote are wiped, not opened (releasing $version):"
	printf '  %s\n' "${changed[@]}"
	exit 0
fi
rc=0
for f in "${changed[@]}"; do
	bumped "$f" || rc=1
	kept_and_read "$f" "$(blob "$tag" "$f")" || rc=1
done
if [ $rc -ne 0 ]; then
	echo "check-disk-format: a disk layout changed since $tag without a version bump and its $tag bytes kept and decoded by a test." >&2
	echo "Move a discriminator of the layout, keep the old fixture at <dir>/<name>.$tag.bin and add a test that decodes it (scripts/check-disk-format.sh header)." >&2
	exit 1
fi
echo "check-disk-format: disk layouts changed since $tag, each with a version bump and its $tag bytes kept and decoded (releasing $version):"
printf '  %s\n' "${changed[@]}"
