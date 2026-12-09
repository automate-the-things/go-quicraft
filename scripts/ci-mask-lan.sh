#!/usr/bin/env bash
# scripts/ci-mask-lan.sh: mask the LAN addresses a pool runner's environment
# names (Tenant Agent ruling 887: internal addresses stay out of public
# repositories, and their CI logs count). The pool sets the DEVCACHE_*
# package caches, GOPROXY's LAN module proxy and the LAN CI registry; on a
# forge, the release registry (RELEASE_REGISTRY) and the forge's own host
# (GITHUB_SERVER_URL), which the image publishing and resolving name. A
# BuildKit build echoes its build arguments and `go env` prints GOPROXY.
# Run before any step that builds: for each entry of those variables whose
# host is internal, it prints ::add-mask:: for the entry, its host:port and
# its host, so the runner masks the address in every later line. A host is
# internal when it is a private IPv4 address, or (ci-template v1.53, Tenant
# Agent on trusted-firmware #821) a host name: a single label with no dot
# (a LAN host name) or a name under .internal, .lan, .local, .localdomain,
# .home.arpa or .corp. Public hosts and keywords (proxy.golang.org, direct,
# off) are left.
# v1.53 (Tenant Agent on go-quicbaas #2667): every variable whose name ends
# in _REGISTRY is scanned (CI_REGISTRY, CI_IMAGE_REGISTRY, RELEASE_REGISTRY,
# a copy's IT_REGISTRY). The template's mask step sets CI_IMAGE_REGISTRY from
# the Actions secret of that name, which the runner already masks whole; this
# script adds the bare host name. The registry is never a `vars` value: Actions
# prints a step's env in its log header before the run body, so no add-mask
# can cover a variable in time. A _REGISTRY_OWNER or other non-host name is
# not scanned.
# v3 (2026-11-22, the Tenant Agent's 15:28Z order, item 2; Codex on go-xkms
# #2340, fixed in go-qrdb #1680): DNS names are case-insensitive and may be
# written fully qualified, so cache.INTERNAL and registry.lan. are internal.
# The host is classified from a copy, lowercased with one terminal dot
# removed; the masks keep the entry's own spelling, which is what a log line
# repeats.
# LOCAL (go-quicraft #1259): an entry's userinfo (scheme://user:password@host)
# is masked on any host, and the host is read after it.
#
#   usage: scripts/ci-mask-lan.sh
set -euo pipefail

private() {
	local h=${1,,}
	h=${h%.}
	case $h in
	10.* | 192.168.* | 172.1[6-9].* | 172.2[0-9].* | 172.3[01].*) return 0 ;;
	'' | direct | off) return 1 ;;
	*.internal | *.lan | *.local | *.localdomain | *.home.arpa | *.corp) return 0 ;;
	*.*) return 1 ;;
	esac
	return 0
}

for v in $(compgen -e); do
	case $v in
	DEVCACHE_* | GOPROXY | *_REGISTRY | GITHUB_SERVER_URL) ;;
	*) continue ;;
	esac
	IFS='|, ' read -ra entries <<<"${!v}"
	for entry in "${entries[@]}"; do
		authority=${entry#*://}
		authority=${authority%%/*}
		hostport=${authority##*@}
		host=${hostport%%:*}
		if [ "$hostport" != "$authority" ]; then
			# LOCAL (go-quicraft #1259) userinfo: its password, or a user
			# long enough to be a token, is masked whatever the host. A
			# short user name such as git is left, or every later "git"
			# would be masked.
			userinfo=${authority%@*}
			password=${userinfo#*:}
			if [ "$password" != "$userinfo" ]; then
				[ -z "$password" ] || echo "::add-mask::$password"
				echo "::add-mask::$userinfo"
			elif [ "${#userinfo}" -gt 8 ]; then
				echo "::add-mask::$userinfo"
			fi
		fi
		private "$host" || continue
		echo "::add-mask::$entry"
		[ "$authority" = "$entry" ] || echo "::add-mask::$authority"
		[ "$hostport" = "$authority" ] || echo "::add-mask::$hostport"
		[ "$host" = "$hostport" ] || echo "::add-mask::$host"
	done
done
