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
# did not go up (read as integers; a lower version is no bump), the wire layout
# changed without a WireVersion bump: fail.
#
# Before any successful exit the gate also compares
# pkg/proto/testdata/wire_types.golden, the message, entry and config-change
# types this build accepts, each value with the name of its constant, with the
# tag. A changed set (a removed type included) or a changed name for a value
# (two types that swapped values included) passes only when proto.WireVersion
# in pkg/proto/constants.go is higher at HEAD. A new type extends a range and
# changes no layout, but an old node refuses every batch that carries a
# message or entry type it does not know, and stores a config change of a
# type it does not know and fails the shard when it applies it, so the type
# waits for the wire switch. A tag without the file is compared with the set
# v1.0.0-rc.1 and rc.2 accept, names included (types_before_golden below); a
# tag whose file has no names is compared by value only. The file missing at HEAD fails when
# the tag has it or when pkg/proto/constants.go exists at HEAD.
#
# Whenever proto.WireVersion is higher at HEAD than at the tag, for any
# reason, PreviousWireVersion at HEAD must be the tag's proto.WireVersion, the
# value it replaced (an integer literal, or WireVersion itself, read as its
# value): a bump that also raises PreviousWireVersion to the new value leaves
# the two releases no common version, and fails. A WireVersion that is an
# integer literal at the tag and not at HEAD fails too, since no bump can be
# shown.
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
#     byte that differs;
#   - changed bytes of peer_authenticator_frame.bin: the same rule with
#     PeerAuthenticatorVersion in pkg/internal/transport/peerauth.go in place
#     of PeerProofVersion.
#
# A version is read as an integer literal; one that cannot be read at either
# side fails a changed fixture. The transport's WireVersion is the frame
# header's version, not proto.WireVersion, which the golden above records.
#
# Every check runs before the gate fails, so one run names every difference: a
# frame, type or version-pair failure does not hide a changed wire layout.
#
# check-wire-version.sh --list prints the transport fixtures, one per line.
set -euo pipefail

transport_golden=pkg/internal/transport/testdata/golden
transport_fixtures=(
	"$transport_golden/frame.bin"
	"$transport_golden/snapshot-header.bin"
	"$transport_golden/peer_proof_frame.bin"
	"$transport_golden/peer_authenticator_frame.bin"
)
frame_version_file=pkg/internal/transport/frame.go
frame_version_id=WireVersion
proof_version_file=pkg/internal/transport/peerproof.go
proof_version_id=PeerProofVersion
auth_version_file=pkg/internal/transport/peerauth.go
auth_version_id=PeerAuthenticatorVersion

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

# The accepted wire types. pkg/proto/testdata/wire_types.golden lists, one line
# per kind, the message, entry and config-change types this build accepts, and
# one <kind>-name line per accepted value with the name of its constant. A
# changed set, a removed type included, or a changed name passes only when
# proto.WireVersion (pkg/proto/constants.go, not the transport's WireVersion)
# is higher at HEAD than at the tag: a node on the old build refuses every
# batch that carries a message or entry type it does not know, and stores a
# config change of a type it does not know and fails the shard when it
# applies it, so a new type is sent only on a shard that switched.
types_golden=pkg/proto/testdata/wire_types.golden
types_kinds=(message entry config-change)
proto_version_file=pkg/proto/constants.go
proto_version_id=WireVersion
proto_previous_id=PreviousWireVersion
# v1.0.0-rc.1 and v1.0.0-rc.2 predate wire_types.golden and accept exactly
# these types, under these names (the type constants and name maps in
# pkg/proto/constants.go are the same at both tags and at the commit that
# added the file); a tag without the file is compared with them.
types_before_golden='message 0-29
message-name 0 LocalTick
message-name 1 Election
message-name 2 LeaderHeartbeat
message-name 3 ConfigChangeEvent
message-name 4 NoOP
message-name 5 Ping
message-name 6 Pong
message-name 7 Propose
message-name 8 SnapshotStatus
message-name 9 Unreachable
message-name 10 CheckQuorum
message-name 11 BatchedReadIndex
message-name 12 Replicate
message-name 13 ReplicateResp
message-name 14 RequestVote
message-name 15 RequestVoteResp
message-name 16 InstallSnapshot
message-name 17 Heartbeat
message-name 18 HeartbeatResp
message-name 19 ReadIndex
message-name 20 ReadIndexResp
message-name 21 Quiesce
message-name 22 SnapshotReceived
message-name 23 LeaderTransfer
message-name 24 TimeoutNow
message-name 25 RequestPreVote
message-name 26 RequestPreVoteResp
message-name 27 RateLimit
message-name 28 LeaderExec
message-name 29 LeaderExecResp
entry 0-4,16-20
entry-name 0 EntryNormal
entry-name 1 EntryConfigChange
entry-name 2 EntryEncodedEntry
entry-name 3 EntryMetadata
entry-name 4 EntryInitialMembership
entry-name 16 EntryNormal|EntryCompressFlag
entry-name 17 EntryConfigChange|EntryCompressFlag
entry-name 18 EntryEncodedEntry|EntryCompressFlag
entry-name 19 EntryMetadata|EntryCompressFlag
entry-name 20 EntryInitialMembership|EntryCompressFlag
config-change 0-5
config-change-name 0 AddNode
config-change-name 1 RemoveNode
config-change-name 2 AddNonVoting
config-change-name 3 AddWitness
config-change-name 4 UpdateWitnessPolicy
config-change-name 5 UpdateWireVersion'

# check_types prints why and fails when the accepted wire types or their names
# changed since the tag without a proto.WireVersion bump, or when the record
# of them is missing at HEAD where it is expected.
check_types() {
	local old new kind ol nl why changed=() renamed=() missing=0
	if [ -n "$(blob "$tag" "$types_golden")" ]; then
		old=$(git show "$tag:$types_golden")
	else
		old=$types_before_golden
	fi
	if [ -z "$(blob HEAD "$types_golden")" ]; then
		if [ -n "$(blob "$tag" "$types_golden")" ] || [ -n "$(blob HEAD "$proto_version_file")" ]; then
			echo "  $types_golden: missing at HEAD; regenerate it with go test ./pkg/proto/ -run TestWireTypesGolden -update" >&2
			return 1
		fi
		echo "check-wire-version: no $types_golden at $tag or HEAD and no $proto_version_file at HEAD; no wire types to compare"
		return 0
	fi
	new=$(git show "HEAD:$types_golden")
	for kind in "${types_kinds[@]}"; do
		ol=$(line "$old" "$kind")
		nl=$(line "$new" "$kind")
		if [ -z "$nl" ]; then
			if [ -n "$(blob "$tag" "$types_golden")" ] || [ -n "$(blob HEAD "$proto_version_file")" ]; then
				echo "  $types_golden: no $kind line at HEAD" >&2
				missing=1
			fi
			continue
		fi
		if [ "$ol" != "$nl" ]; then
			changed+=("$kind")
		fi
		# The names: a baseline recorded without them is compared by value only.
		ol=$(lines "$old" "$kind-name")
		[ -n "$ol" ] || continue
		nl=$(lines "$new" "$kind-name")
		if [ -z "$nl" ]; then
			echo "  $types_golden: no $kind-name lines at HEAD" >&2
			missing=1
		elif [ "$ol" != "$nl" ]; then
			renamed+=("$kind")
		fi
	done
	[ "$missing" -eq 0 ] || return 1
	if [ ${#changed[@]} -eq 0 ] && [ ${#renamed[@]} -eq 0 ]; then
		echo "check-wire-version: accepted wire types unchanged since $tag"
		return 0
	fi
	if why=$(raised "$types_golden" "$proto_version_file" "$proto_version_id" 2>&1); then
		echo "check-wire-version: accepted types changed since $tag with a WireVersion bump" \
			"(values: ${changed[*]:-none}; names: ${renamed[*]:-none})"
		return 0
	fi
	for kind in "${changed[@]}"; do
		ol=$(line "$old" "$kind")
		nl=$(line "$new" "$kind")
		echo "  the accepted $kind types changed: $tag: ${ol#"$kind "}, HEAD: ${nl#"$kind "}" >&2
	done
	for kind in "${renamed[@]}"; do
		echo "  the $kind type names changed ($tag <, HEAD >):" >&2
		diff <(lines "$old" "$kind-name") <(lines "$new" "$kind-name") | grep '^[<>]' | head -n 20 >&2 || true
	done
	printf '%s\n' "$why" >&2
	echo "  Bump WireVersion in $proto_version_file (proto.WireVersion, not the transport's WireVersion)," >&2
	echo "  set PreviousWireVersion to the old value, and send the new type only on a switched shard." >&2
	return 1
}

# line <text> <key> prints the first line of <text> that starts with "<key> ".
line() { printf '%s\n' "$1" | grep -m 1 "^$2 " || true; }

# lines <text> <key> prints every line of <text> that starts with "<key> ".
lines() { printf '%s\n' "$1" | grep "^$2 " || true; }

# previousval <rev> prints, in decimal, PreviousWireVersion in
# pkg/proto/constants.go at <rev>: an integer literal, or WireVersion itself,
# read as its value. It fails, printing nothing, when it reads neither.
previousval() {
	local decl rhs
	decl=$(git show "$1:$proto_version_file" 2>/dev/null |
		grep -m 1 -E "^[[:space:]]*(const[[:space:]]+)?$proto_previous_id([[:space:]]+[A-Za-z0-9_.]+)?[[:space:]]*=([^=]|\$)" || true)
	[ -n "$decl" ] || return 1
	rhs=${decl#*=}
	rhs=${rhs%%//*}
	rhs=${rhs//[[:space:]]/}
	if [ "$rhs" = "$proto_version_id" ]; then
		intval "$1" "$proto_version_file" "$proto_version_id"
	else
		intval "$1" "$proto_version_file" "$proto_previous_id"
	fi
}

# check_previous prints why and fails when proto.WireVersion is higher at HEAD
# than at the tag while PreviousWireVersion at HEAD is not the tag's
# proto.WireVersion, the value it replaced. It also fails when the tag's
# WireVersion is an integer literal and HEAD's is not, since no bump can then
# be shown; a tag whose WireVersion is not one is judged by the checks that
# read it, not here.
check_previous() {
	local old new prev
	old=$(intval "$tag" "$proto_version_file" "$proto_version_id") || return 0
	if ! new=$(intval HEAD "$proto_version_file" "$proto_version_id"); then
		echo "  $proto_version_file: WireVersion is $old at $tag but not an integer literal at HEAD, so neither the version nor $proto_previous_id can be checked; write it as a decimal literal" >&2
		return 1
	fi
	[ "$new" -gt "$old" ] || return 0
	prev=$(previousval HEAD) || prev=unreadable
	if [ "$prev" != "$old" ]; then
		echo "  $proto_version_file: WireVersion went from $old ($tag) to $new (HEAD), but $proto_previous_id is $prev, not $old, the value it replaced; the two releases would share no wire version" >&2
		return 1
	fi
	echo "check-wire-version: WireVersion $old -> $new with $proto_previous_id $prev"
}

# check_layout compares wire_layout.golden at HEAD with the tag's. It prints why
# and fails when the layout changed without a WireVersion bump, or when the
# golden is missing at HEAD; a tag without the golden has nothing to compare.
check_layout() {
	local old new old_v new_v
	if [ ! -f "$golden" ]; then
		echo "check-wire-version: $golden is missing at HEAD" >&2
		return 1
	fi
	if ! old=$(git show "$tag:$golden" 2>/dev/null); then
		echo "check-wire-version: $tag has no $golden; nothing to compare, skipping"
		return 0
	fi
	new=$(cat "$golden")

	if [ "$old" = "$new" ]; then
		echo "check-wire-version: wire layout unchanged since $tag ($(line "$new" version))"
		return 0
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
		return 0
	fi
	# The version lines are compared as integers: a lower version at HEAD is no
	# bump, and neither is one that cannot be read.
	old_v=$(line "$old" version)
	new_v=$(line "$new" version)
	old_v=${old_v#version }
	new_v=${new_v#version }
	if ! [[ $old_v =~ ^[0-9]+$ ]] || ! [[ $new_v =~ ^[0-9]+$ ]] || [ "$((10#$new_v))" -le "$((10#$old_v))" ]; then
		echo "check-wire-version: the Raft wire layout changed since $tag but WireVersion did not go up." >&2
		echo "  $tag: $(line "$old" version), $(line "$old" sha256)" >&2
		echo "  HEAD: $(line "$new" version), $(line "$new" sha256)" >&2
		echo "Bump WireVersion in pkg/proto/constants.go, set PreviousWireVersion to the old value," >&2
		echo "and regenerate: go test ./pkg/proto/ -run TestWireLayoutGolden -update" >&2
		return 1
	fi
	echo "check-wire-version: wire layout changed since $tag with a WireVersion bump ($(line "$old" version) -> $(line "$new" version))"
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
	peer_proof_frame.bin | peer_authenticator_frame.bin)
		own_file=$proof_version_file own_id=$proof_version_id
		if [ "${f##*/}" = peer_authenticator_frame.bin ]; then
			own_file=$auth_version_file own_id=$auth_version_id
		fi
		if ! why=$(raised "$f" "$own_file" "$own_id" 2>&1); then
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
types_rc=0
check_types || types_rc=1
previous_rc=0
check_previous || previous_rc=1
if [ $fixture_rc -ne 0 ]; then
	echo "check-wire-version: a pinned transport frame changed or was removed since $tag without the version bump it needs (scripts/check-wire-version.sh header)." >&2
fi
if [ $types_rc -ne 0 ]; then
	echo "check-wire-version: the accepted message, entry or config-change types changed since $tag without a proto.WireVersion bump, or $types_golden is missing (scripts/check-wire-version.sh header)." >&2
fi
if [ $previous_rc -ne 0 ]; then
	echo "check-wire-version: the version pair is wrong or cannot be read: when proto.WireVersion is higher than at $tag, $proto_previous_id must be the value it replaced (scripts/check-wire-version.sh header)." >&2
fi
layout_rc=0
check_layout || layout_rc=1
if [ $fixture_rc -ne 0 ] || [ $types_rc -ne 0 ] || [ $previous_rc -ne 0 ] || [ $layout_rc -ne 0 ]; then
	exit 1
fi
