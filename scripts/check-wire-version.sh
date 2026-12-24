#!/usr/bin/env bash
# Copyright 2026 Jeremy Hahn
# SPDX-License-Identifier: Apache-2.0
#
# check-wire-version.sh <last-release-tag>
#
# Release gate for the Raft wire version. pkg/proto/testdata/wire_layout.golden
# records a fingerprint of the encoded MessageBatch and SnapshotChunk fixtures,
# how it was derived and the WireVersion it was recorded at. When the
# fingerprint differs between <last-release-tag> and HEAD while the version line
# did not move, the wire layout changed without a WireVersion bump: fail.
#
# One exception: the one-time move of the fingerprint derivation to
# encoded-fixtures. Fingerprints across that move are not comparable, so the
# gate passes it only for the exact verified pair below (the v1.0.0-rc.1
# baseline, recorded without a derivation line, to the first encoded-fixtures
# fingerprint), with the version unchanged and the pinned encoded fixtures in
# pkg/proto/testdata/golden/ unchanged since the tag. Any other fingerprint
# change without a WireVersion bump fails, including a later encoding change
# with a regenerated fingerprint.
#
# The gate also compares the transport's pinned frames, the fixtures listed in
# transport_fixtures below (the pkg/internal/transport/testdata/golden/ rows of
# docs/compatibility/engineering.md, "Pinned layouts and their golden
# fixtures"), at <last-release-tag> and at HEAD, before any other check, so an
# unchanged or missing wire_layout.golden does not skip them. Per fixture:
#
#   - absent at the tag and at HEAD: nothing to compare;
#   - absent at the tag: a new layout since the tag, reported, passes;
#   - present at the tag and absent at HEAD: fails;
#   - equal bytes: passes;
#   - changed bytes of frame.bin or snapshot-header.bin: pass only when
#     WireVersion in pkg/internal/transport/frame.go is higher at HEAD than at
#     the tag;
#   - changed bytes of peer_proof_frame.bin: pass only when PeerProofVersion
#     in pkg/internal/transport/peerproof.go is higher at HEAD, or when that
#     WireVersion is higher and the frame-version byte (offset 2) is the only
#     byte that differs.
#
# A version is read as an integer literal; one that cannot be read at either
# side fails a changed fixture. The transport's WireVersion is the frame
# header's version, not proto.WireVersion, which the golden above records.
#
# check-wire-version.sh --list prints the transport fixtures, one per line.
set -euo pipefail

transport_golden=pkg/internal/transport/testdata/golden
transport_fixtures=(
	"$transport_golden/frame.bin"
	"$transport_golden/snapshot-header.bin"
	"$transport_golden/peer_proof_frame.bin"
)
frame_version_file=pkg/internal/transport/frame.go
frame_version_id=WireVersion
proof_version_file=pkg/internal/transport/peerproof.go
proof_version_id=PeerProofVersion

if [ "${1:-}" = "--list" ] && [ $# -eq 1 ]; then
	printf '%s\n' "${transport_fixtures[@]}"
	exit 0
fi

golden=pkg/proto/testdata/wire_layout.golden
migration_from=fbdf0062f194b1a5a23a19f06cf316c4193fcaacd5313f31d175ea347662b899
migration_to=28b9142a380d437c1f2efd5ed388bcbd0bfce5ce5fe7e6f302a71be6cad62a36

if [ $# -ne 1 ] || [ -z "$1" ]; then
	echo "usage: $0 <last-release-tag>" >&2
	exit 2
fi
tag=$1

if ! git rev-parse -q --verify "refs/tags/$tag^{commit}" >/dev/null; then
	echo "check-wire-version: tag $tag does not exist" >&2
	exit 2
fi

# blob <rev> <path> prints the object id of <path> at <rev>, or nothing.
blob() { git rev-parse -q --verify "$1:$2" 2>/dev/null || true; }

# intval <rev> <file> <identifier> prints, in decimal, the integer literal
# <identifier> is declared with in <file> at <rev> (decimal, 0x, 0o, 0 or 0b,
# with _ separators, a type and a trailing // comment allowed). It fails,
# printing nothing, when there is no such declaration or its value is not an
# integer literal.
intval() {
	local line rhs
	line=$(git show "$1:$2" 2>/dev/null |
		grep -m 1 -E "^[[:space:]]*(const[[:space:]]+)?$3([[:space:]]+[A-Za-z0-9_.]+)?[[:space:]]*=([^=]|\$)" || true)
	[ -n "$line" ] || return 1
	rhs=${line#*=}
	rhs=${rhs%%//*}
	rhs=${rhs//[[:space:]]/}
	if [[ $rhs =~ ^0[xX]([0-9a-fA-F_]+)$ ]]; then
		printf '%d\n' "$((16#${BASH_REMATCH[1]//_/}))"
	elif [[ $rhs =~ ^0[oO]([0-7_]+)$ ]] || [[ $rhs =~ ^0([0-7_]+)$ ]]; then
		printf '%d\n' "$((8#${BASH_REMATCH[1]//_/}))"
	elif [[ $rhs =~ ^0[bB]([01_]+)$ ]]; then
		printf '%d\n' "$((2#${BASH_REMATCH[1]//_/}))"
	elif [[ $rhs =~ ^([0-9][0-9_]*)$ ]]; then
		printf '%d\n' "$((10#${BASH_REMATCH[1]//_/}))"
	else
		return 1
	fi
}

# raised <fixture> <file> <identifier> succeeds when <identifier> in <file> is
# an integer literal at the tag and at HEAD and higher at HEAD. On failure it
# says why, naming <fixture>, the constant and its value on both sides.
raised() {
	local f=$1 file=$2 id=$3 old new
	old=$(intval "$tag" "$file" "$id") || old='unreadable'
	new=$(intval HEAD "$file" "$id") || new='unreadable'
	if [ "$old" = unreadable ] || [ "$new" = unreadable ]; then
		echo "  $f: $id in $file is not an integer literal on both sides ($tag: $old, HEAD: $new)" >&2
		return 1
	fi
	if [ "$new" -le "$old" ]; then
		echo "  $f: changed, but $id in $file is not higher ($tag: $old, HEAD: $new)" >&2
		return 1
	fi
}

# only_frame_version_differs <old-blob> <new-blob> succeeds when the two
# blobs have the same length and differ only in the byte at offset 2, the
# frame-version byte.
only_frame_version_differs() {
	local a b i n
	mapfile -t a < <(git cat-file blob "$1" | od -An -v -tx1 -w1)
	mapfile -t b < <(git cat-file blob "$2" | od -An -v -tx1 -w1)
	n=${#a[@]}
	[ "$n" -eq "${#b[@]}" ] && [ "$n" -gt 2 ] || return 1
	for ((i = 0; i < n; i++)); do
		[ "$i" -eq 2 ] || [ "${a[i]}" = "${b[i]}" ] || return 1
	done
	[ "${a[2]}" != "${b[2]}" ]
}

fixture_rc=0
for f in "${transport_fixtures[@]}"; do
	old_blob=$(blob "$tag" "$f")
	new_blob=$(blob HEAD "$f")
	if [ -z "$old_blob" ]; then
		if [ -n "$new_blob" ]; then
			echo "check-wire-version: $f has no fixture at $tag; its layout is new since $tag"
		fi
		continue
	fi
	if [ -z "$new_blob" ]; then
		echo "  $f: present at $tag, removed at HEAD" >&2
		fixture_rc=1
		continue
	fi
	if [ "$old_blob" = "$new_blob" ]; then
		echo "check-wire-version: $f unchanged since $tag"
		continue
	fi
	case ${f##*/} in
	peer_proof_frame.bin)
		if ! why=$(raised "$f" "$proof_version_file" "$proof_version_id" 2>&1); then
			if only_frame_version_differs "$old_blob" "$new_blob"; then
				if ! frame_why=$(raised "$f" "$frame_version_file" "$frame_version_id" 2>&1); then
					printf '%s\n%s\n' "$why" "$frame_why" >&2
					fixture_rc=1
					continue
				fi
			else
				printf '%s\n' "$why" >&2
				echo "  $f: bytes other than the frame-version byte changed, so a higher $frame_version_id alone does not pass it" >&2
				fixture_rc=1
				continue
			fi
		fi
		;;
	*)
		if ! raised "$f" "$frame_version_file" "$frame_version_id"; then
			fixture_rc=1
			continue
		fi
		;;
	esac
	echo "check-wire-version: $f changed since $tag with a version bump"
done
if [ $fixture_rc -ne 0 ]; then
	echo "check-wire-version: a pinned transport frame changed or was removed since $tag without the version bump it needs (scripts/check-wire-version.sh header)." >&2
	exit 1
fi
if [ ! -f "$golden" ]; then
	echo "check-wire-version: $golden is missing at HEAD" >&2
	exit 1
fi
if ! old=$(git show "$tag:$golden" 2>/dev/null); then
	echo "check-wire-version: $tag has no $golden; nothing to compare, skipping"
	exit 0
fi
new=$(cat "$golden")

line() { printf '%s\n' "$1" | grep -m 1 "^$2 " || true; }

if [ "$old" = "$new" ]; then
	echo "check-wire-version: wire layout unchanged since $tag ($(line "$new" version))"
	exit 0
fi
if [ "$(line "$old" derivation)" = "" ] &&
	[ "$(line "$old" sha256)" = "sha256 $migration_from" ] &&
	[ "$(line "$new" derivation)" = "derivation encoded-fixtures" ] &&
	[ "$(line "$new" sha256)" = "sha256 $migration_to" ] &&
	[ "$(line "$old" version)" = "$(line "$new" version)" ] &&
	git diff --quiet "$tag" HEAD -- pkg/proto/testdata/golden/; then
	echo "check-wire-version: fingerprint derivation changed since $tag" \
		"('$(line "$old" derivation)' -> '$(line "$new" derivation)'), pkg/proto/testdata/golden/" \
		"unchanged ($(line "$new" version))"
	exit 0
fi
if [ "$(line "$old" version)" = "$(line "$new" version)" ]; then
	echo "check-wire-version: the Raft wire layout changed since $tag but WireVersion did not." >&2
	echo "  $tag: $(line "$old" version), $(line "$old" sha256)" >&2
	echo "  HEAD: $(line "$new" version), $(line "$new" sha256)" >&2
	echo "Bump WireVersion in pkg/proto/constants.go, set PreviousWireVersion to the old value," >&2
	echo "and regenerate: go test ./pkg/proto/ -run TestWireLayoutGolden -update" >&2
	exit 1
fi
echo "check-wire-version: wire layout changed since $tag with a WireVersion bump ($(line "$old" version) -> $(line "$new" version))"
