#!/usr/bin/env bash
# Copyright 2026 Jeremy Hahn
# SPDX-License-Identifier: Apache-2.0
#
# check-disk-format.sh <last-release-tag> [release-version]
# check-disk-format.sh --list | --discriminators | --values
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
#         has a different value at HEAD than at the tag. The value is
#         evaluated, not the source text: a comment or another spelling of
#         the same number is no bump, and a value moved behind an unchanged
#         alias is one (see value below); and
#       - the tag's bytes kept and decoded: the old bytes of
#         <dir>/<name>.bin are kept, unchanged, at
#         <dir>/<name>.<last-release-tag>.bin (for example
#         entry.v1.0.0-rc.2.bin), and a compatibility test of the owning
#         package (the directory above testdata/) feeds them through the
#         production reader and checks the decoded result: a func TestXxx,
#         or a subtest it starts with t.Run and a literal name, that starts
#         no subtest of its own, names the kept file in a string literal (a
#         comment does not count) and feeds what it names, directly or
#         through local variables or the shared fixture loader, to a function
#         or method the package declares outside its tests; another
#         package's function of the same name does not count
#         (scripts/disk-compat-tests.go finds them). The gate runs those tests on the working tree, which a
#         release cuts from HEAD, and each must report its own PASS: a
#         parent passes when the subtest that decodes the kept bytes skips.
#   - From v1.0.0-rc.2 on, every kept copy of a fixture at the tag
#     (<dir>/<name>.<release>.bin) also stays kept, unchanged, and decoded by
#     a passing compatibility test, whether or not the fixture changed: the
#     tag read those older layouts, and the directories it wrote can still
#     hold records in them.
#     This rule lives in bumped, kept_and_read and retained below and nowhere
#     else.
#
# A fixture absent at the tag is never passed over in silence (unpinned
# below): when the tag declares a discriminator of the layout, the tag wrote
# it and the gate compares the discriminator values; otherwise the layout is
# new since the tag, and the gate says so.
# --list prints the fixture list, one path per line.
# --discriminators prints "<fixture> <file> <identifier>", one per line.
# --values prints "<fixture> <file> <identifier> <value>" at HEAD, one per line.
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
	pkg/logdb/waldb/testdata/golden/record-relocate.bin
	pkg/logdb/waldb/testdata/golden/retired.bin
	pkg/logdb/waldb/testdata/golden/floors.bin
	pkg/logdb/waldb/testdata/golden/record-log-hold.bin
	pkg/internal/engine/testdata/golden/snapshot-meta.bin
	pkg/internal/engine/testdata/golden/snapshot-frame-aad.bin
	pkg/testdata/golden/export-artifact.bin
	pkg/testdata/golden/host-identity.bin
	pkg/seal/testdata/golden/barrier-frame.bin
	pkg/seal/testdata/golden/sealed-root-key.bin
	pkg/seal/testdata/golden/sealed-root-key-json.bin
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
pkg/logdb/waldb/testdata/golden/record-relocate.bin pkg/logdb/waldb/db.go payloadTypeRelocate
pkg/logdb/waldb/testdata/golden/retired.bin pkg/logdb/waldb/retired.go retiredMagic
pkg/logdb/waldb/testdata/golden/floors.bin pkg/logdb/waldb/compaction_floor.go floorsMagic
pkg/logdb/waldb/testdata/golden/record-log-hold.bin pkg/logdb/waldb/db.go payloadTypeLogHold
pkg/internal/engine/testdata/golden/snapshot-meta.bin pkg/internal/engine/snapshot_meta.go snapshotMetaVersion
pkg/internal/engine/testdata/golden/snapshot-frame-aad.bin pkg/internal/engine/snapshot_meta.go snapshotAADMagic
pkg/testdata/golden/export-artifact.bin pkg/host.go snapshotArtifactVersion
pkg/testdata/golden/host-identity.bin pkg/host_identity.go hostIdentityMagic
pkg/seal/testdata/golden/barrier-frame.bin pkg/seal/algorithm.go AlgAES256GCM
pkg/seal/testdata/golden/sealed-root-key.bin pkg/seal/kdf.go KDFArgon2id
pkg/seal/testdata/golden/sealed-root-key.bin pkg/seal/barrier.go sealedRootKeyVersion
pkg/seal/testdata/golden/sealed-root-key-json.bin pkg/seal/barrier.go sealedRootKeyVersion
pkg/seal/testdata/golden/sealed-state-mac.bin pkg/seal/barrier.go sealedStateMACVersion
'

# decl <rev> <file> <identifier> prints the line of <file> at <rev> that
# declares <identifier>, or nothing.
decl() {
	git show "$1:$2" 2>/dev/null |
		grep -m 1 -E "^[[:space:]]*(const[[:space:]]+)?$3([[:space:]]+[A-Za-z0-9_.]+)?[[:space:]]*=([^=]|\$)" || true
}

# strval <rhs> prints s:<text> when <rhs>, the right-hand side of a
# declaration, is one or more Go string literals joined by +, interpreted or
# raw, without escapes, ending the line or followed by a // comment: "QRSNAP1",
# "QR" + "SNAP1" and `QRSNAP1` are all s:QRSNAP1. It fails on anything else
# (another operand, an escape, a /* comment, a literal continued on the next
# line), so a value is never credited with only its first token. A raw
# literal's value drops its carriage returns, as Go's does: `QR<CR>SNAP1` is
# s:QRSNAP1.
strval_dq='^"([^"\\]*)"(.*)$'
strval_raw='^`([^`]*)`(.*)$'
strval() {
	local rhs=$1 out=''
	while :; do
		rhs=${rhs#"${rhs%%[![:space:]]*}"}
		if [[ $rhs =~ $strval_dq ]]; then
			out+=${BASH_REMATCH[1]}
			rhs=${BASH_REMATCH[2]}
		elif [[ $rhs =~ $strval_raw ]]; then
			out+=${BASH_REMATCH[1]//$'\r'/}
			rhs=${BASH_REMATCH[2]}
		else
			return 1
		fi
		rhs=${rhs#"${rhs%%[![:space:]]*}"}
		if [[ $rhs == +* ]]; then
			rhs=${rhs#+}
		elif [ -z "$rhs" ] || [[ $rhs == //* ]]; then
			printf 's:%s\n' "$out"
			return 0
		else
			return 1
		fi
	done
}

# value <rev> <file> <identifier> prints the value <identifier> is declared
# with in <file> at <rev>: n:<decimal> for an integer, s:<text> for a string
# (strval).
# It is the value, not the source text, that a layout persists, so a comment
# or another spelling of the same number (1, 0x01, 0o1, 0b1, 1_0) is the same
# value, and an identifier declared as another one of the same file
# (membershipFormatVersion = membershipV1) has the value of the one it names,
# as does a conversion (byte(0x0b)). It fails, printing nothing, on a
# declaration it cannot evaluate (iota, an expression, another package).
value() {
	local rev=$1 file=$2 id=$3 depth=0 line rhs
	while :; do
		line=$(decl "$rev" "$file" "$id")
		[ -n "$line" ] || return 1
		rhs=${line#*=}
		rhs=${rhs#"${rhs%%[![:space:]]*}"}
		if [[ $rhs == [\"\`]* ]]; then
			strval "$rhs"
			return
		fi
		rhs=${rhs%%//*}
		rhs=${rhs%"${rhs##*[![:space:]]}"}
		while [[ $rhs =~ ^[A-Za-z_][A-Za-z0-9_]*\((.*)\)$ ]]; do
			rhs=${BASH_REMATCH[1]}
		done
		if [[ $rhs =~ ^0[xX]([0-9a-fA-F_]+)$ ]]; then
			printf 'n:%d\n' "$((16#${BASH_REMATCH[1]//_/}))"
			return 0
		elif [[ $rhs =~ ^0[oO]([0-7_]+)$ ]] || [[ $rhs =~ ^0([0-7_]+)$ ]]; then
			printf 'n:%d\n' "$((8#${BASH_REMATCH[1]//_/}))"
			return 0
		elif [[ $rhs =~ ^0[bB]([01_]+)$ ]]; then
			printf 'n:%d\n' "$((2#${BASH_REMATCH[1]//_/}))"
			return 0
		elif [[ $rhs =~ ^([0-9][0-9_]*)$ ]]; then
			printf 'n:%d\n' "$((10#${BASH_REMATCH[1]//_/}))"
			return 0
		elif [[ $rhs =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]] && [ $depth -lt 8 ]; then
			id=$rhs
			depth=$((depth + 1))
		else
			return 1
		fi
	done
}

if [ "${1:-}" = "--list" ] && [ $# -eq 1 ]; then
	printf '%s\n' "${fixtures[@]}"
	exit 0
fi
if [ "${1:-}" = "--discriminators" ] && [ $# -eq 1 ]; then
	printf '%s\n' "$discriminators" | grep -v '^$'
	exit 0
fi
if [ "${1:-}" = "--values" ] && [ $# -eq 1 ]; then
	rc=0
	while read -r fx file id; do
		[ -n "$fx" ] || continue
		if v=$(value HEAD "$file" "$id"); then
			echo "$fx $file $id $v"
		else
			echo "check-disk-format: cannot evaluate $id in $file at HEAD" >&2
			rc=1
		fi
	done <<<"$discriminators"
	exit $rc
fi
if [ $# -lt 1 ] || [ $# -gt 2 ] || [ -z "$1" ]; then
	echo "usage: $0 <last-release-tag> [release-version] | --list | --discriminators | --values" >&2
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

# bumped <fixture> succeeds when a discriminator of <fixture> has a different
# value at HEAD than at the tag (see value). A discriminator HEAD does not
# declare is a stale table and fails the gate, as does one the gate cannot
# evaluate; one the tag does not declare is new, and counts as moved.
bumped() {
	local f=$1 fx file id now old moved=0 found=0
	while read -r fx file id; do
		[ "$fx" = "$f" ] || continue
		found=1
		if [ -z "$(decl HEAD "$file" "$id")" ]; then
			echo "  $f: $file declares no $id at HEAD; fix the discriminators table" >&2
			return 1
		fi
		if ! now=$(value HEAD "$file" "$id"); then
			echo "  $f: cannot evaluate $id in $file at HEAD; declare it as an integer or string literal, or as another constant of that file" >&2
			return 1
		fi
		if [ -z "$(decl "$tag" "$file" "$id")" ]; then
			moved=1
			continue
		fi
		if ! old=$(value "$tag" "$file" "$id"); then
			echo "  $f: cannot evaluate $id in $file at $tag" >&2
			return 1
		fi
		[ "$now" = "$old" ] || moved=1
	done <<<"$discriminators"
	if [ $found -eq 0 ]; then
		echo "  $f: no discriminator listed; add it to the discriminators table" >&2
		return 1
	fi
	if [ $moved -eq 0 ]; then
		echo "  $f: changed without a version bump: no discriminator of it has a new value since $tag" >&2
		return 1
	fi
}

# kept_and_read <fixture> <old-blob> succeeds when HEAD keeps the tag's bytes
# of <fixture> beside it under the naming convention in the header and a
# passing test of the owning package decodes them (read_by_test).
kept_and_read() {
	local f=$1 old=$2
	local kept=${f%.bin}.$tag.bin
	if [ "$(blob HEAD "$kept")" != "$old" ]; then
		echo "  $f: the $tag bytes are not kept at $kept" >&2
		return 1
	fi
	read_by_test "$f" "$kept"
}

# retained <fixture> succeeds when every kept copy of <fixture> at the tag
# (<dir>/<name>.<release>.bin) is kept unchanged at HEAD and still decoded by
# a passing test (read_by_test). The tag read those older layouts, so the
# directories it wrote can still hold records in them: it retains records it
# never rewrote, and a release that drops their decoder cannot reopen those
# directories, whether or not the current fixture changed.
retained() {
	local f=$1 dir=${1%/*} name=${1##*/} kept
	name=${name%.bin}
	while IFS= read -r kept; do
		case ${kept##*/} in
		"$name".v*.bin) ;;
		*) continue ;;
		esac
		if [ "$(blob HEAD "$kept")" != "$(blob "$tag" "$kept")" ]; then
			echo "  $f: $kept, an older layout $tag still read, is removed or changed at HEAD; directories $tag wrote can hold records in it" >&2
			return 1
		fi
		read_by_test "$f" "$kept" || return 1
	done < <(git ls-tree --name-only "$tag" -- "$dir/")
}

# read_by_test <fixture> <kept> succeeds when a test of the owning package
# that starts no subtest, or a subtest it starts under a literal name, names
# <kept> in a string literal and feeds it to the package's reader
# (scripts/disk-compat-tests.go), and every such test reports its own PASS
# line on the working tree. A parent's PASS is not enough: it passes when the
# subtest that decodes <kept> skips.
read_by_test() {
	local f=$1 kept=$2
	local pkg=${f%%/testdata/*}
	local tests top out t
	if ! tests=$(go run "$here/disk-compat-tests.go" "$pkg" "${kept##*/}"); then
		echo "  $f: could not list the tests of $pkg that read $kept" >&2
		return 1
	fi
	if [ -z "$tests" ]; then
		echo "  $f: no test in $pkg names $kept in a string literal and feeds it to the package's reader in a test or literally named subtest that starts no subtest" >&2
		return 1
	fi
	top=$(printf '%s\n' "$tests" | cut -d / -f 1 | sort -u | paste -s -d '|')
	if ! out=$(go test -count=1 -v -run "^($top)\$" "./$pkg" 2>&1); then
		echo "  $f: the test reading $kept failed:" >&2
		printf '%s\n' "$out" | tail -n 20 >&2
		return 1
	fi
	while IFS= read -r t; do
		if ! grep -q -F -e "--- PASS: $t (" <<<"$out"; then
			echo "  $f: $t, which reads $kept, did not pass (skipped or not run)" >&2
			return 1
		fi
	done <<<"$tests"
}

# unpinned <fixture> reports a tracked layout whose fixture the tag lacks, so
# none is passed over in silence. Whether the tag already wrote the layout is
# read from the tag itself: it did when the tag declares a discriminator of
# the layout (host identity at v1.0.0-rc.2, which wrote it before its fixture
# was added), and the layout is new since the tag when it declares none. A
# layout the tag wrote is compared by its discriminators: unchanged values
# pass. A moved value is a new version of a layout the tag wrote, and with no
# fixture at the tag there are no bytes to keep and decode; it passes only
# when a fixture sharing that discriminator is pinned at the tag and changed,
# so its kept bytes are checked (bumped, kept_and_read), or when the tag is
# before v1.0.0-rc.2 (directories it wrote are wiped).
unpinned() {
	local f=$1 fx file id now old wrote=0 rc=0 g covered
	local same=() moved=()
	while read -r fx file id; do
		[ "$fx" = "$f" ] || continue
		[ -n "$(decl "$tag" "$file" "$id")" ] || continue
		wrote=1
		if ! old=$(value "$tag" "$file" "$id"); then
			echo "  $f: cannot evaluate $id in $file at $tag" >&2
			return 1
		fi
		if [ -z "$(decl HEAD "$file" "$id")" ]; then
			echo "  $f: $file declares $id at $tag but not at HEAD; fix the discriminators table" >&2
			return 1
		fi
		if ! now=$(value HEAD "$file" "$id"); then
			echo "  $f: cannot evaluate $id in $file at HEAD; declare it as an integer or string literal, or as another constant of that file" >&2
			return 1
		fi
		if [ "$now" = "$old" ]; then
			same+=("$id $now unchanged")
			continue
		fi
		moved+=("$id $old -> $now")
		covered=0
		for g in "${changed[@]}"; do
			[ "$g" != "$f" ] || continue
			if grep -q -x -F -e "$g $file $id" <<<"$discriminators"; then
				covered=1
			fi
		done
		if [ $covered -eq 0 ] && $strict; then
			echo "  $f: no fixture at $tag, and $id moved ($old -> $now): $tag wrote this layout and no kept bytes show the new build reads it; pin a fixture sharing $id at $tag" >&2
			rc=1
		fi
	done <<<"$discriminators"
	if [ $wrote -eq 0 ]; then
		echo "check-disk-format: $f has no fixture at $tag; its layout is new since $tag"
		return 0
	fi
	local IFS=,
	if [ ${#moved[@]} -eq 0 ]; then
		echo "check-disk-format: $f has no fixture at $tag, which wrote its layout; compared by discriminator: ${same[*]}"
	else
		echo "check-disk-format: $f has no fixture at $tag, which wrote its layout; discriminator moved: ${moved[*]}"
	fi
	return $rc
}

changed=()
unpinned_fixtures=()
for f in "${fixtures[@]}"; do
	old=$(blob "$tag" "$f")
	if [ -z "$old" ]; then
		unpinned_fixtures+=("$f")
		continue
	fi
	[ "$(blob HEAD "$f")" = "$old" ] || changed+=("$f")
done
strict=true
versioned || strict=false
rc=0
for f in "${unpinned_fixtures[@]}"; do
	unpinned "$f" || rc=1
done
if [ $rc -ne 0 ]; then
	echo "check-disk-format: a disk layout $tag wrote, with no fixture at $tag, changed its discriminator since $tag." >&2
	exit 1
fi

if ! versioned; then
	if [ ${#changed[@]} -eq 0 ]; then
		echo "check-disk-format: disk layouts unchanged since $tag"
		exit 0
	fi
	echo "check-disk-format: disk layouts changed in place since $tag, which is before v1.0.0-rc.2; directories it wrote are wiped, not opened (releasing $version):"
	printf '  %s\n' "${changed[@]}"
	exit 0
fi
for f in "${fixtures[@]}"; do
	retained "$f" || rc=1
done
if [ $rc -ne 0 ]; then
	echo "check-disk-format: an older disk layout $tag still read is no longer kept and decoded by a test." >&2
	echo "Directories $tag wrote can hold records in it: keep its kept fixture and the test that decodes it (scripts/check-disk-format.sh header)." >&2
	exit 1
fi
if [ ${#changed[@]} -eq 0 ]; then
	echo "check-disk-format: disk layouts unchanged since $tag"
	exit 0
fi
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
