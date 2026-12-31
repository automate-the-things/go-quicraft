#!/usr/bin/env bash
# Copyright 2026 Jeremy Hahn
# SPDX-License-Identifier: Apache-2.0
#
# check-wire-version-tests.sh
#
# Regression tests for scripts/check-wire-version.sh. Each case builds a
# throwaway git repository with a release tag and a HEAD commit, runs the gate
# against the tag, and checks the exit status. Run from the repository root:
#   bash scripts/check-wire-version-tests.sh
set -euo pipefail
# The fixture repositories must not see the caller's Git configuration (a
# hooksPath or signing rule would refuse their commits): not the global and
# system files, not what `git -c` exports, and not the GIT_CONFIG_KEY_n and
# GIT_CONFIG_VALUE_n pairs, which git reads with those files disabled too.
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1
unset GIT_CONFIG_PARAMETERS GIT_CONFIG_COUNT "${!GIT_CONFIG_KEY_@}" "${!GIT_CONFIG_VALUE_@}"
# The only pairs are these: no detached gc or maintenance, which would write
# into a repository while the exit trap removes it.
export GIT_CONFIG_COUNT=3
export GIT_CONFIG_KEY_0=gc.auto GIT_CONFIG_VALUE_0=0
export GIT_CONFIG_KEY_1=gc.autoDetach GIT_CONFIG_VALUE_1=false
export GIT_CONFIG_KEY_2=maintenance.auto GIT_CONFIG_VALUE_2=false

# The root is taken from this script's path, not from git: with the caller's
# global configuration withheld, git may refuse a checkout another user owns.
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
gate="$root/scripts/check-wire-version.sh"
golden=pkg/proto/testdata/wire_layout.golden
# The v1.0.0-rc.1 golden, recorded before the derivation line existed. It is a
# copy, so the cases also run in a shallow checkout, which has no such commit.
baseline=$(
	cat <<'GOLDEN'
# Raft wire layout fingerprint: every type reachable from MessageBatch and
# SnapshotChunk, by reflection. Regenerate with
#   go test ./pkg/proto/ -run TestWireLayoutGolden -update
# and, from v1.0.0-rc.1 on, bump WireVersion in the same release when it moves.
version 1
sha256 fbdf0062f194b1a5a23a19f06cf316c4193fcaacd5313f31d175ea347662b899
GOLDEN
)

# golden_with <version> <derivation-or-empty> <sha256>
golden_with() {
	printf '# test golden\nversion %s\n' "$1"
	if [ -n "$2" ]; then printf 'derivation %s\n' "$2"; fi
	printf 'sha256 %s\n' "$3"
}

# The first encoded-fixtures golden, the migration_to fingerprint the gate
# names, frozen at version 1. No case reads the live wire_layout.golden, so the
# cases keep passing after a later WireVersion bump.
current=$(golden_with 1 encoded-fixtures 28b9142a380d437c1f2efd5ed388bcbd0bfce5ce5fe7e6f302a71be6cad62a36)

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
fails=0

# init_repo <repo>: a new repository with a pinned fixture, nothing committed.
init_repo() {
	local repo=$1
	mkdir -p "$repo/pkg/proto/testdata/golden"
	git -C "$repo" init -q
	git -C "$repo" config user.name test
	git -C "$repo" config user.email test@example.invalid
	git -C "$repo" config commit.gpgsign false
	git -C "$repo" config tag.gpgsign false
	printf 'fixture\n' >"$repo/pkg/proto/testdata/golden/f.bin"
}

# check_gate <name> <want-exit> <want-text> <repo>: runs the gate in <repo>
# against the tag and reports the case. Each line of want-text is an extended
# regular expression the gate's output must match; an empty text checks the
# exit status only.
check_gate() {
	local name=$1 want=$2 text=$3 repo=$4 re missing=''
	local got=0
	(cd "$repo" && bash "$gate" v0.0.0-test) >"$repo.log" 2>&1 || got=$?
	while IFS= read -r re; do
		if [ -n "$re" ] && ! grep -q -E -e "$re" "$repo.log"; then missing=$re; fi
	done <<<"$text"
	if [ "$got" -ne "$want" ]; then
		echo "FAIL: $name: exit $got, want $want" >&2
		tail -n 5 "$repo.log" >&2
		fails=$((fails + 1))
	elif [ -n "$missing" ]; then
		echo "FAIL: $name: output does not match /$missing/" >&2
		tail -n 5 "$repo.log" >&2
		fails=$((fails + 1))
	else
		echo "ok: $name"
	fi
}

# run_case <name> <want-exit> <tag-golden> <head-golden> [<fixture-change>]
run_case() {
	local name=$1 want=$2 old=$3 new=$4 fixture=${5:-}
	local repo="$work/$(printf '%s' "$name" | tr -c 'a-zA-Z0-9' '-')"
	init_repo "$repo"
	printf '%s\n' "$old" >"$repo/$golden"
	git -C "$repo" add -A
	git -C "$repo" commit -q -m tag
	git -C "$repo" tag v0.0.0-test
	printf '%s\n' "$new" >"$repo/$golden"
	if [ -n "$fixture" ]; then printf '%s\n' "$fixture" >"$repo/pkg/proto/testdata/golden/f.bin"; fi
	git -C "$repo" add -A
	git -C "$repo" commit -q --allow-empty -m head
	check_gate "$name" "$want" '' "$repo"
}

later_sha=0000000000000000000000000000000000000000000000000000000000000001

run_case "unchanged golden passes" 0 "$current" "$current"
run_case "verified derivation migration passes" 0 "$baseline" "$current"
run_case "migration with changed pinned fixtures fails" 1 "$baseline" "$current" changed
run_case "later encoding change without a version bump fails" 1 \
	"$baseline" "$(golden_with 1 encoded-fixtures "$later_sha")"
run_case "later encoding change after the migration tag fails" 1 \
	"$current" "$(golden_with 1 encoded-fixtures "$later_sha")"
run_case "later encoding change with a version bump passes" 0 \
	"$baseline" "$(golden_with 2 encoded-fixtures "$later_sha")"
run_case "unknown derivation change without a version bump fails" 1 \
	"$current" "$(golden_with 1 other-derivation "$later_sha")"
run_case "encoding change with a lower version fails" 1 \
	"$(golden_with 2 encoded-fixtures "$later_sha")" "$current"

# The transport fixtures. A side is described by words key=value: wire= and
# proof= are the declarations of WireVersion in frame.go and PeerProofVersion
# in peerproof.go (the right-hand side, spaces as _), auth= the one of
# PeerAuthenticatorVersion in peerauth.go, frame=, snap=, pp= and pa= the bytes
# of frame.bin, snapshot-header.bin, peer_proof_frame.bin and
# peer_authenticator_frame.bin as comma-separated hex. A key left out leaves its
# file out.
tdir=pkg/internal/transport
# write_side <repo> <spec>
write_side() {
	local repo=$1 word key val
	rm -rf "${repo:?}/$tdir"
	mkdir -p "$repo/$tdir/testdata/golden"
	for word in $2; do
		key=${word%%=*}
		val=${word#*=}
		case $key in
		wire) printf 'package transport\n\nconst (\n\t// WireVersion is the frame version.\n\tWireVersion byte = %s\n\tPreviousWireVersion byte = WireVersion\n)\n' "${val//_/ }" >"$repo/$tdir/frame.go" ;;
		proof) printf 'package transport\n\nconst (\n\tPeerProofVersion byte = %s\n)\n' "${val//_/ }" >"$repo/$tdir/peerproof.go" ;;
		auth) printf 'package transport\n\nconst (\n\tPeerAuthenticatorVersion byte = %s\n)\n' "${val//_/ }" >"$repo/$tdir/peerauth.go" ;;
		frame) printf "$(printf '\\x%s' ${val//,/ })" >"$repo/$tdir/testdata/golden/frame.bin" ;;
		snap) printf "$(printf '\\x%s' ${val//,/ })" >"$repo/$tdir/testdata/golden/snapshot-header.bin" ;;
		pp) printf "$(printf '\\x%s' ${val//,/ })" >"$repo/$tdir/testdata/golden/peer_proof_frame.bin" ;;
		pa) printf "$(printf '\\x%s' ${val//,/ })" >"$repo/$tdir/testdata/golden/peer_authenticator_frame.bin" ;;
		*) echo "write_side: unknown key $key" >&2; exit 2 ;;
		esac
	done
}

# run_fixture_case <name> <want-exit> <golden: same|absent-at-tag|changed>
#   <want-text> <tag-side> <head-side>
# changed gives HEAD another layout fingerprint at the same golden version.
# Each line of want-text is an extended regular expression the gate's output
# must match.
run_fixture_case() {
	local name=$1 want=$2 mode=$3 text=$4 tagside=$5 headside=$6 head_golden=$current
	if [ "$mode" = changed ]; then head_golden=$(golden_with 1 encoded-fixtures "$later_sha"); fi
	local repo="$work/fx-$(printf '%s' "$name" | tr -c 'a-zA-Z0-9' '-')"
	init_repo "$repo"
	if [ "$mode" != absent-at-tag ]; then printf '%s\n' "$current" >"$repo/$golden"; fi
	write_side "$repo" "$tagside"
	git -C "$repo" add -A
	git -C "$repo" commit -q -m tag
	git -C "$repo" tag v0.0.0-test
	printf '%s\n' "$head_golden" >"$repo/$golden"
	write_side "$repo" "$headside"
	git -C "$repo" add -A
	git -C "$repo" commit -q --allow-empty -m head
	check_gate "$name" "$want" "$text" "$repo"
}

fr=51,43,01,01,00,00,00,01,aa
fr2=51,43,01,01,00,00,00,01,ab
fr_v2=51,43,02,01,00,00,00,01,aa
sh=01,02,03
pp=51,43,01,04,00,00,00,02,01,bb
pp_v2=51,43,02,04,00,00,00,02,01,bb
pp_body=51,43,01,04,00,00,00,02,01,bc
pp_both=51,43,02,04,00,00,00,02,01,bc
v1="wire=0x01 proof=0x01"
base="$v1 frame=$fr snap=$sh pp=$pp"
layout_failure='the Raft wire layout changed since v0\.0\.0-test but WireVersion did not go up'

run_fixture_case "transport fixtures unchanged pass" 0 same 'frame.bin unchanged' \
	"$base" "$base"
run_fixture_case "frame changed without a bump fails while the golden is unchanged" 1 same \
	'frame\.bin: changed, but WireVersion in pkg/internal/transport/frame\.go is not higher \(v0\.0\.0-test: 1, HEAD: 1\)' \
	"$base" "$v1 frame=$fr2 snap=$sh pp=$pp"
run_fixture_case "frame changed without a bump fails while the golden is absent at the tag" 1 absent-at-tag \
	'frame\.bin: changed' "$base" "$v1 frame=$fr2 snap=$sh pp=$pp"
run_fixture_case "snapshot header changed without a bump fails" 1 same 'snapshot-header\.bin: changed' \
	"$base" "$v1 frame=$fr snap=01,02,04 pp=$pp"
run_fixture_case "frame changed with a bump passes" 0 same 'frame\.bin changed since v0\.0\.0-test with a version bump' \
	"$base" "wire=2 proof=0x01 frame=$fr_v2 snap=$sh pp=$pp_v2"
run_fixture_case "a fixture absent at the tag passes as new" 0 same \
	'peer_proof_frame\.bin has no fixture at v0\.0\.0-test; its layout is new' \
	"wire=0x01 frame=$fr snap=$sh" "$base"
run_fixture_case "a fixture removed at HEAD fails" 1 same 'snapshot-header\.bin: present at v0\.0\.0-test, removed at HEAD' \
	"$base" "$v1 frame=$fr pp=$pp"
run_fixture_case "proof frame changed only in the frame-version byte with a frame bump passes" 0 same \
	'peer_proof_frame\.bin changed since v0\.0\.0-test with a version bump' \
	"$base" "wire=0x02 proof=0x01 frame=$fr_v2 snap=$sh pp=$pp_v2"
run_fixture_case "proof frame changed only in the frame-version byte without a bump fails" 1 same \
	'peer_proof_frame\.bin: changed, but WireVersion' "$base" "$v1 frame=$fr snap=$sh pp=$pp_v2"
run_fixture_case "proof frame changed elsewhere with only a frame bump fails" 1 same \
	'peer_proof_frame\.bin: changed, but PeerProofVersion in pkg/internal/transport/peerproof\.go is not higher \(v0\.0\.0-test: 1, HEAD: 1\)' \
	"$base" "wire=0x02 proof=0x01 frame=$fr_v2 snap=$sh pp=$pp_both"
run_fixture_case "proof frame changed elsewhere with a proof bump passes" 0 same \
	'peer_proof_frame\.bin changed since v0\.0\.0-test with a version bump' \
	"$base" "wire=0x01 proof=2 frame=$fr snap=$sh pp=$pp_body"
run_fixture_case "a version not readable as an integer literal fails a changed fixture" 1 same \
	'frame\.bin: WireVersion in pkg/internal/transport/frame\.go is not an integer literal on both sides \(v0\.0\.0-test: 1, HEAD: unreadable\)' \
	"$base" "wire=1_+_1 proof=0x01 frame=$fr_v2 snap=$sh pp=$pp"
run_fixture_case "a version not readable leaves an unchanged fixture passing" 0 same '' \
	"$base" "wire=1_+_1 proof=0x01 frame=$fr snap=$sh pp=$pp"
run_fixture_case "a fixture absent on both sides is no failure" 0 same '' \
	"$v1" "$v1"
run_fixture_case "a frame failure and a layout failure are both named" 1 changed \
	'frame\.bin: changed, but WireVersion in pkg/internal/transport/frame\.go is not higher \(v0\.0\.0-test: 1, HEAD: 1\)'$'\n'"$layout_failure" \
	"$base" "$v1 frame=$fr2 snap=$sh pp=$pp"

# The frame of the second peer-verification version goes by its own version,
# not by the one of the first.
pa=51,43,01,04,00,00,00,02,02,cc
pa_v2=51,43,02,04,00,00,00,02,02,cc
pa_body=51,43,01,04,00,00,00,02,02,cd
pa_both=51,43,02,04,00,00,00,02,02,cd
auth_base="$base auth=0x02 pa=$pa"

run_fixture_case "an authenticator frame absent at the tag passes as new" 0 same \
	'peer_authenticator_frame\.bin has no fixture at v0\.0\.0-test; its layout is new' \
	"$base" "$auth_base"
run_fixture_case "authenticator frame unchanged passes" 0 same \
	'peer_authenticator_frame\.bin unchanged since v0\.0\.0-test' "$auth_base" "$auth_base"
run_fixture_case "authenticator frame removed at HEAD fails" 1 same \
	'peer_authenticator_frame\.bin: present at v0\.0\.0-test, removed at HEAD' \
	"$auth_base" "$base auth=0x02"
run_fixture_case "authenticator frame changed without a bump fails" 1 same \
	'peer_authenticator_frame\.bin: changed, but PeerAuthenticatorVersion in pkg/internal/transport/peerauth\.go is not higher \(v0\.0\.0-test: 2, HEAD: 2\)' \
	"$auth_base" "$base auth=0x02 pa=$pa_body"
run_fixture_case "authenticator frame changed with only a proof bump fails" 1 same \
	'peer_authenticator_frame\.bin: changed, but PeerAuthenticatorVersion' \
	"$auth_base" "wire=0x01 proof=0x03 auth=0x02 frame=$fr snap=$sh pp=$pp pa=$pa_body"
run_fixture_case "authenticator frame changed with an authenticator bump passes" 0 same \
	'peer_authenticator_frame\.bin changed since v0\.0\.0-test with a version bump' \
	"$auth_base" "$base auth=0x03 pa=$pa_body"
run_fixture_case "proof frame changed with only an authenticator bump fails" 1 same \
	'peer_proof_frame\.bin: changed, but PeerProofVersion' \
	"$auth_base" "$v1 auth=0x03 frame=$fr snap=$sh pp=$pp_body pa=$pa"
run_fixture_case "authenticator frame changed only in the frame-version byte with a frame bump passes" 0 same \
	'peer_authenticator_frame\.bin changed since v0\.0\.0-test with a version bump' \
	"$auth_base" "wire=0x02 proof=0x01 auth=0x02 frame=$fr_v2 snap=$sh pp=$pp_v2 pa=$pa_v2"
run_fixture_case "authenticator frame changed only in the frame-version byte without a bump fails" 1 same \
	'peer_authenticator_frame\.bin: changed, but WireVersion' "$auth_base" "$base auth=0x02 pa=$pa_v2"
run_fixture_case "authenticator frame changed elsewhere with only a frame bump fails" 1 same \
	'peer_authenticator_frame\.bin: bytes other than the frame-version byte changed' \
	"$auth_base" "wire=0x02 proof=0x01 auth=0x02 frame=$fr_v2 snap=$sh pp=$pp_v2 pa=$pa_both"

# The accepted wire types. A side is a types spec and a version: the spec is
# the lines of wire_types.golden with | for a newline and ! for a | inside a
# line, or "absent"; the version
# is the right-hand side of proto.WireVersion in pkg/proto/constants.go (spaces
# as _), optionally followed by /<n>, the right-hand side of
# PreviousWireVersion, which is WireVersion itself without it; or "absent".
# The cases hold their own sets and never read the live wire_types.golden.
types_golden=pkg/proto/testdata/wire_types.golden
# write_types <repo> <spec> <version>
write_types() {
	local repo=$1 spec=$2 version=$3
	rm -f "$repo/$types_golden" "$repo/pkg/proto/constants.go"
	if [ "$spec" != absent ]; then
		spec=${spec//|/$'\n'}
		printf '# test types\n%s\n' "${spec//!/|}" >"$repo/$types_golden"
	fi
	if [ "$version" != absent ]; then
		local previous=WireVersion
		if [[ $version == */* ]]; then
			previous=${version#*/}
			version=${version%%/*}
		fi
		printf 'package proto\n\n// WireVersion is the wire version.\nconst WireVersion uint64 = %s\n\nconst PreviousWireVersion uint64 = %s\n' \
			"${version//_/ }" "$previous" >"$repo/pkg/proto/constants.go"
	fi
}

# run_types_case <name> <want-exit> <golden: same|absent-at-tag|changed>
#   <want-text> <tag-spec> <tag-version> <head-spec> <head-version>
# changed gives HEAD another layout fingerprint at the same golden version.
# Each line of want-text is an extended regular expression the gate's output
# must match.
run_types_case() {
	local name=$1 want=$2 mode=$3 text=$4 head_golden=$current
	if [ "$mode" = changed ]; then head_golden=$(golden_with 1 encoded-fixtures "$later_sha"); fi
	local repo="$work/ty-$(printf '%s' "$name" | tr -c 'a-zA-Z0-9' '-')"
	init_repo "$repo"
	if [ "$mode" != absent-at-tag ]; then printf '%s\n' "$current" >"$repo/$golden"; fi
	write_types "$repo" "$5" "$6"
	git -C "$repo" add -A
	git -C "$repo" commit -q -m tag
	git -C "$repo" tag v0.0.0-test
	printf '%s\n' "$head_golden" >"$repo/$golden"
	write_types "$repo" "$7" "$8"
	git -C "$repo" add -A
	git -C "$repo" commit -q --allow-empty -m head
	check_gate "$name" "$want" "$text" "$repo"
}

set1='message 0-29|entry 0-4,16-20|config-change 0-5'
more_msg='message 0-30|entry 0-4,16-20|config-change 0-5'
more_entry='message 0-29|entry 0-5,16-20|config-change 0-5'
more_cc='message 0-29|entry 0-4,16-20|config-change 0-6'
less_msg='message 0-28|entry 0-4,16-20|config-change 0-5'
no_entry='message 0-29|config-change 0-5'

run_types_case "types unchanged pass" 0 same 'accepted wire types unchanged' \
	"$set1" 1 "$set1" 1
run_types_case "one higher message type without a bump fails" 1 same \
	'accepted message types changed: v0\.0\.0-test: 0-29, HEAD: 0-30' "$set1" 1 "$more_msg" 1
run_types_case "one more entry type without a bump fails" 1 same \
	'accepted entry types changed: v0\.0\.0-test: 0-4,16-20, HEAD: 0-5,16-20' "$set1" 1 "$more_entry" 1
run_types_case "one more config-change type without a bump fails" 1 same \
	'accepted config-change types changed' "$set1" 1 "$more_cc" 1
run_types_case "a removed type without a bump fails" 1 same \
	'accepted message types changed: v0\.0\.0-test: 0-29, HEAD: 0-28' "$set1" 1 "$less_msg" 1
run_types_case "the failure names both versions and the bump" 1 same \
	'WireVersion in pkg/proto/constants\.go is not higher \(v0\.0\.0-test: 1, HEAD: 1\)' "$set1" 1 "$more_msg" 1
run_types_case "a new type with a bump passes" 0 same \
	'accepted types changed since v0\.0\.0-test with a WireVersion bump \(values: message; names: none\)' \
	"$set1" 1 "$more_msg" 2/1
run_types_case "a bump that keeps PreviousWireVersion the replaced value passes" 0 same \
	'WireVersion 1 -> 2 with PreviousWireVersion 1' "$set1" 1 "$set1" 2/1
run_types_case "a bump with PreviousWireVersion left equal to WireVersion fails" 1 same \
	'WireVersion went from 1 \(v0\.0\.0-test\) to 2 \(HEAD\), but PreviousWireVersion is 2, not 1' \
	"$set1" 1 "$more_msg" 2
run_types_case "both version constants raised to the same value fails" 1 same \
	'but PreviousWireVersion is 2, not 1, the value it replaced' "$set1" 1 "$set1" 2/2
run_types_case "a bump with an unreadable PreviousWireVersion fails" 1 same \
	'but PreviousWireVersion is unreadable, not 1' "$set1" 1 "$set1" 2/1+0
run_types_case "a lower version does not pass a changed set" 1 same \
	'is not higher \(v0\.0\.0-test: 2, HEAD: 1\)' "$set1" 2 "$more_msg" 1
# The set v1.0.0-rc.1 and rc.2 accept, with the names, which the gate holds
# for a tag without the file.
rc_msg_names=(LocalTick Election LeaderHeartbeat ConfigChangeEvent NoOP Ping Pong
	Propose SnapshotStatus Unreachable CheckQuorum BatchedReadIndex Replicate
	ReplicateResp RequestVote RequestVoteResp InstallSnapshot Heartbeat
	HeartbeatResp ReadIndex ReadIndexResp Quiesce SnapshotReceived LeaderTransfer
	TimeoutNow RequestPreVote RequestPreVoteResp RateLimit LeaderExec LeaderExecResp)
rc_entry_names=(EntryNormal EntryConfigChange EntryEncodedEntry EntryMetadata EntryInitialMembership)
rc_cc_names=(AddNode RemoveNode AddNonVoting AddWitness UpdateWitnessPolicy UpdateWireVersion)
# rc_types <message names...> prints the rc set with these message names.
rc_types() {
	local i out="message 0-$(($# - 1))"
	for ((i = 1; i <= $#; i++)); do out+="|message-name $((i - 1)) ${!i}"; done
	out+="|entry 0-4,16-20"
	for i in "${!rc_entry_names[@]}"; do out+="|entry-name $i ${rc_entry_names[$i]}"; done
	for i in "${!rc_entry_names[@]}"; do out+="|entry-name $((i + 16)) ${rc_entry_names[$i]}!EntryCompressFlag"; done
	out+="|config-change 0-5"
	for i in "${!rc_cc_names[@]}"; do out+="|config-change-name $i ${rc_cc_names[$i]}"; done
	printf '%s' "$out"
}
rc_set=$(rc_types "${rc_msg_names[@]}")
rc_more=$(rc_types "${rc_msg_names[@]}" NewType)
rc_swapped=$(rc_types Election LocalTick "${rc_msg_names[@]:2}")

run_types_case "the tag lacks the file and HEAD holds the first set passes" 0 same \
	'accepted wire types unchanged' absent 1 "$rc_set" 1
run_types_case "the tag lacks the file and HEAD holds a higher message type without a bump fails" 1 same \
	'HEAD: 0-30' absent 1 "$rc_more" 1
run_types_case "the tag lacks the file and HEAD swaps two message names without a bump fails" 1 same \
	'^> message-name 0 Election$' absent 1 "$rc_swapped" 1
run_types_case "the tag lacks the file and HEAD holds no names fails" 1 same \
	'no message-name lines at HEAD' absent 1 "$set1" 1
run_types_case "the file removed at HEAD fails" 1 same \
	'wire_types\.golden: missing at HEAD' "$set1" 1 absent 1
run_types_case "the file absent on both sides with constants.go at HEAD fails" 1 same \
	'wire_types\.golden: missing at HEAD' absent 1 absent 1
run_types_case "the file absent on both sides without constants.go is no failure" 0 same \
	'no pkg/proto/testdata/wire_types\.golden at v0\.0\.0-test or HEAD and no pkg/proto/constants\.go at HEAD; no wire types to compare' \
	absent absent absent absent
run_types_case "a kind missing at HEAD fails" 1 same 'no entry line at HEAD' \
	"$set1" 1 "$no_entry" 1
run_types_case "a version not readable with a changed set fails" 1 same \
	'not an integer literal on both sides \(v0\.0\.0-test: 1, HEAD: unreadable\)' "$set1" 1 "$more_msg" 1_+_1
run_types_case "a version not readable at HEAD fails with an unchanged set" 1 same \
	'WireVersion is 1 at v0\.0\.0-test but not an integer literal at HEAD' \
	"$set1" 1 "$set1" 1_+_1
run_types_case "a tag at 1 and HEAD spelled 1+1 with unchanged types fails" 1 same \
	'WireVersion is 1 at v0\.0\.0-test but not an integer literal at HEAD' \
	"$set1" 1 "$set1" 1+1
run_types_case "a version not readable on both sides with an unchanged set passes" 0 same \
	'accepted wire types unchanged since v0\.0\.0-test' \
	"$set1" 1+1 "$set1" 1+1
run_types_case "a changed set fails while the layout golden is absent at the tag" 1 absent-at-tag \
	'accepted message types changed' "$set1" 1 "$more_msg" 1
run_types_case "a type failure and a layout failure are both named" 1 changed \
	'accepted message types changed: v0\.0\.0-test: 0-29, HEAD: 0-30'$'\n'"$layout_failure" \
	"$set1" 1 "$more_msg" 1
run_types_case "a version-pair failure and a layout failure are both named" 1 changed \
	'but PreviousWireVersion is 2, not 1'$'\n'"$layout_failure" "$set1" 1 "$set1" 2/2

# The names. Two message types that swap values keep the set and change the
# names.
named='message 0-1|message-name 0 LocalTick|message-name 1 Election|entry 0|entry-name 0 EntryNormal|config-change 0|config-change-name 0 AddNode'
swapped='message 0-1|message-name 0 Election|message-name 1 LocalTick|entry 0|entry-name 0 EntryNormal|config-change 0|config-change-name 0 AddNode'
unnamed='message 0-1|entry 0|config-change 0'
no_msg_names='message 0-1|entry 0|entry-name 0 EntryNormal|config-change 0|config-change-name 0 AddNode'

run_types_case "names unchanged pass" 0 same 'accepted wire types unchanged' \
	"$named" 1 "$named" 1
run_types_case "two message types that swap values without a bump fail" 1 same \
	'the message type names changed' "$named" 1 "$swapped" 1
run_types_case "the swap failure lists the changed names" 1 same \
	'^> message-name 0 Election$' "$named" 1 "$swapped" 1
run_types_case "two message types that swap values with a bump pass" 0 same \
	'with a WireVersion bump \(values: none; names: message\)' "$named" 1 "$swapped" 2/1
run_types_case "names removed at HEAD fail" 1 same \
	'no message-name lines at HEAD' "$named" 1 "$no_msg_names" 1
run_types_case "a baseline without names is compared by value" 0 same \
	'accepted wire types unchanged' "$unnamed" 1 "$named" 1

if [ "$fails" -ne 0 ]; then
	echo "check-wire-version-tests: $fails case(s) failed" >&2
	exit 1
fi
echo "check-wire-version-tests: all cases passed"
