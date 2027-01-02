#!/bin/sh
# api-check.sh -- compare each public package's exported API with apidiff against the last release or candidate tag (or API_BASE); exit 0 compatible or allowed, 1 incompatible, 2 could not run.

set -eu

cd "$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)"
root=$(pwd)

GOWORK=off
export GOWORK

API_MODULES=${API_MODULES:-". contrib/dragonboat"}

fail() {
	echo "api-check: $*" >&2
	exit 2
}

command -v go >/dev/null 2>&1 || fail "no go toolchain on PATH; refusing to report a pass"
command -v git >/dev/null 2>&1 || fail "no git on PATH; refusing to report a pass"

# check_version fails unless $2, the value of $1, is a semantic version without
# its leading v. The rules below read a version by its text, so a malformed one
# must not reach them. The case also refuses a newline, which grep cannot see.
check_version() {
	n='(0|[1-9][0-9]*)'
	pre='(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)'
	id='[0-9A-Za-z-]+'
	case $2 in
	*[!0-9A-Za-z.+-]*) ;;
	*) printf '%s\n' "$2" | LC_ALL=C grep -Eq "^$n\\.$n\\.$n(-$pre(\\.$pre)*)?(\\+$id(\\.$id)*)?\$" && return 0 ;;
	esac
	fail "$1 is not MAJOR.MINOR.PATCH with an optional pre-release or build part"
}

[ -f VERSION ] || fail "no VERSION file"
# Read VERSION once. Translate NUL to a byte outside the version alphabet
# before the shell can discard it. The final dot preserves trailing newlines
# through command substitution and is removed before validation.
version=$(LC_ALL=C tr '\000' '\001' <VERSION && printf '.') || fail "cannot read VERSION"
version=${version%.}
newline='
'
version=${version%"$newline"}
case $version in
*"$(printf '\001')"* | *"$newline") fail "VERSION is not one line: it holds an invalid byte or more than one newline" ;;
esac
version=${version#v}
check_version "VERSION '$version'" "$version"

base=${API_BASE:-}
if [ -z "$base" ]; then
	# v1.0.N-alpha tags are cut automatically from main, so one of them already
	# holds the change to report. An alpha is the base only when no release or
	# candidate is reachable.
	base=$(git describe --tags --abbrev=0 --match 'v[0-9]*' --exclude '*-alpha*' HEAD 2>/dev/null || true)
	if [ -z "$base" ]; then
		base=$(git describe --tags --abbrev=0 --match 'v[0-9]*' HEAD 2>/dev/null || true)
	fi
fi
if [ -z "$base" ]; then
	echo "api-check: no release tag (v*) is reachable from HEAD; there is no released API to compare against"
	exit 0
fi
check_version "base '$base'" "${base#v}"
# Only a tag is a released API. show-ref takes the exact ref name, where
# rev-parse would also find a branch.
base_ref=refs/tags/$base
git show-ref --verify --quiet "$base_ref" || fail "base $base is not a tag"
git rev-parse -q --verify "$base_ref^{commit}" >/dev/null 2>&1 || fail "base $base is not the tag of a commit"

base_major=${base#v}
base_major=${base_major%%.*}
new_major=${version%%.*}

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

if [ -n "${API_DIFF_BIN:-}" ]; then
	apidiff=$API_DIFF_BIN
else
	apidiff=$tmp/apidiff
	go build -o "$apidiff" golang.org/x/exp/cmd/apidiff || fail "cannot build the pinned apidiff"
fi

mkdir "$tmp/base"
git archive --format=tar "$base_ref" | tar -x -C "$tmp/base" || fail "cannot extract $base"

# public_packages lists the module's public packages, one import path a line.
# It returns non-zero when go list fails. The explicit return is needed: set -e
# is suspended in a function called on the left of ||.
public_packages() {
	(cd "$1" && go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./...) >"$tmp/raw" || return 1
	awk 'NF && $0 !~ /\/(internal|test)(\/|$)/' "$tmp/raw" | sort
}

incompatible=0
report=$tmp/report
: >"$report"
for mod in $API_MODULES; do
	[ -f "$mod/go.mod" ] || fail "$mod is not a module"
	if [ ! -f "$tmp/base/$mod/go.mod" ]; then
		echo "api-check: $mod is new since $base"
		continue
	fi
	public_packages "$tmp/base/$mod" >"$tmp/old.list" || fail "cannot list $mod at $base"
	public_packages "$mod" >"$tmp/new.list" || fail "cannot list $mod"
	comm -13 "$tmp/old.list" "$tmp/new.list" | while read -r pkg; do
		echo "api-check: new package $pkg"
	done
	while read -r pkg; do
		if ! grep -qxF "$pkg" "$tmp/new.list"; then
			printf '%s\n- package removed\n' "$pkg" >>"$report"
			incompatible=1
			continue
		fi
		(cd "$tmp/base/$mod" && "$apidiff" -w "$tmp/old.exp" "$pkg") || fail "cannot read $pkg at $base"
		(cd "$mod" && "$apidiff" -w "$tmp/new.exp" "$pkg") || fail "cannot read $pkg"
		"$apidiff" -incompatible "$tmp/old.exp" "$tmp/new.exp" >"$tmp/diff" || fail "cannot compare $pkg"
		if [ -s "$tmp/diff" ]; then
			{
				echo "$pkg"
				cat "$tmp/diff"
			} >>"$report"
			incompatible=1
		fi
	done <"$tmp/old.list"
done

cd "$root"

# The exported API is stable from v1.1.0, the first stable version. While
# VERSION and the base are both pre-releases of a version up to v1.1.0, every
# incompatible change is printed and passes. In every other case one fails,
# unless VERSION is a new major or the change is approved.
# An approved change is a line "<base> <package> <apidiff line>" in the tracked
# list scripts/api-approved.txt: it lets that one change pass against that one
# base.
# An entry for this base that apidiff does not report fails, whatever VERSION
# is and even when nothing is reported, so the list never outlives the change
# it names.
# Only the tracked list is read, so an approval is always a reviewed change
# to the tree, never a setting of the environment the check runs in.
approved=scripts/api-approved.txt

# before_first_stable succeeds when $1 is a pre-release of 0.x.y, 1.0.x or
# 1.1.0.
before_first_stable() {
	core=${1%%-*}
	case $1 in
	"$core-"?*) ;;
	*) return 1 ;;
	esac
	case $core in
	*+*) return 1 ;;
	0.*.* | 1.0.* | 1.1.0) return 0 ;;
	esac
	return 1
}
awk '/^- /{print pkg " " $0; next} {pkg=$0}' "$report" | sort -u >"$tmp/changes"
: >"$tmp/listed"
if [ -f "$approved" ]; then
	awk -v b="$base" '$1 == b {sub(/^[^ ]+ /, ""); print}' "$approved" | sort -u >"$tmp/listed"
fi
comm -23 "$tmp/changes" "$tmp/listed" >"$tmp/unapproved"
comm -13 "$tmp/changes" "$tmp/listed" >"$tmp/stale"
if [ -s "$tmp/stale" ]; then
	echo "api-check: FAIL: $approved approves changes against $base that are not reported; remove them:" >&2
	cat "$tmp/stale" >&2
	exit 1
fi

if [ "$incompatible" -eq 0 ]; then
	echo "api-check: the exported API is compatible with $base"
	exit 0
fi

echo "api-check: incompatible changes since $base:"
cat "$report"
if [ "$base_major" -lt 1 ]; then
	echo "api-check: $base is before v1.0.0, so these are reported and do not fail"
	exit 0
fi
if [ "$new_major" -gt "$base_major" ]; then
	echo "api-check: VERSION $version is a new major over $base, so these are permitted"
	exit 0
fi
if before_first_stable "$version" && before_first_stable "${base#v}"; then
	echo "api-check: VERSION $version and the base $base are both pre-releases of a version up to v1.1.0, so these are reported and do not fail"
	exit 0
fi
if [ ! -s "$tmp/unapproved" ]; then
	echo "api-check: every incompatible change since $base is approved in $approved"
	exit 0
fi
echo "api-check: not approved:"
cat "$tmp/unapproved"
echo "api-check: FAIL: an incompatible change needs a new major or an approval in $approved; VERSION is $version and the base is $base" >&2
exit 1
