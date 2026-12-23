#!/bin/sh
# licence-check.sh <allowlist> <scope>=<module dir>...: fail naming every
# resolved dependency of the named Go modules whose licence the allowlist does
# not allow for its scope. <scope> is shipped or build-test, the module's own
# scope. Each dependency's licence is found from the licence file in its
# module source by cyclonedx-gomod, the version pinned in the build tools
# module (LICENCE_TOOLS_MODULE, default tools/gotestsum). A module whose
# dependencies cannot be listed or read fails; nothing is skipped. The
# allowlist format is in its header comment (docs/licence-allowlist).
set -eu

prog=${0##*/}
NL='
'
TAB=$(printf '\t')
die() {
  echo "$prog: $*" >&2
  exit 1
}

[ $# -ge 2 ] || die "usage: $0 <allowlist> <shipped|build-test>=<module dir>..."
list=$1
shift
[ -f "$list" ] || die "allowlist '$list' does not exist"
command -v jq >/dev/null 2>&1 || die "jq is required"
command -v go >/dev/null 2>&1 || die "go is required"
tools=${LICENCE_TOOLS_MODULE:-${0%/*}/../tools/gotestsum}
[ -f "$tools/go.mod" ] || die "build tools module '$tools' has no go.mod"

# allowed: the licence identifiers, one per line. exceptions: module TAB
# licence TAB scope, one per line.
allowed=
exceptions=
n=0
while IFS= read -r line || [ -n "$line" ]; do
  n=$((n + 1))
  case $line in '' | '#'*) continue ;; esac
  case $line in
    *"$TAB"*) die "$list:$n: tab in an entry; fields are separated by ' | '" ;;
    'licence '*)
      id=${line#licence }
      case $id in '' | *' '*) die "$list:$n: 'licence' takes one SPDX identifier: '$line'" ;; esac
      allowed="$allowed$id$NL"
      ;;
    'exception '*)
      rest=${line#exception }
      fields=
      i=0
      while [ $i -lt 5 ]; do
        f=${rest%% | *}
        [ "$f" != "$rest" ] || die "$list:$n: an exception has six fields (module | licence | scope | where linked | reason | approval) separated by ' | ': '$line'"
        fields="$fields$f$TAB"
        rest=${rest#* | }
        i=$((i + 1))
      done
      fields="$fields$rest"
      case $rest in *' | '*) die "$list:$n: an exception has six fields, not more: '$line'" ;; esac
      IFS="$TAB" read -r f1 f2 f3 f4 f5 f6 <<EOF
$fields
EOF
      for f in "$f1" "$f2" "$f3" "$f4" "$f5" "$f6"; do
        case $f in '' | ' '* | *' ') die "$list:$n: an exception field is empty or padded: '$line'" ;; esac
      done
      case $f3 in shipped | build-test) ;; *) die "$list:$n: exception scope '$f3' is not shipped or build-test" ;; esac
      exceptions="$exceptions$f1$TAB$f2$TAB$f3$NL"
      ;;
    *) die "$list:$n: not a 'licence' or 'exception' entry: '$line'" ;;
  esac
done <"$list"
[ -n "$allowed" ] || die "$list lists no licence"

allowed_id() {
  case "$NL$allowed" in *"$NL$1$NL"*) return 0 ;; esac
  return 1
}

# allowed_expr: an SPDX expression: one allowed identifier, an OR of
# identifiers one of which is allowed, or an AND of identifiers all of which
# are. Anything else (WITH, brackets, a mix of AND and OR) needs an exception.
allowed_expr() {
  case $1 in *'('* | *')'* | *' WITH '*) return 1 ;; esac
  case $1 in
    *' OR '*' AND '* | *' AND '*' OR '*) return 1 ;;
    *' OR '*)
      rest=$1
      while :; do
        id=${rest%% OR *}
        allowed_id "$id" && return 0
        [ "$id" != "$rest" ] || return 1
        rest=${rest#* OR }
      done
      ;;
    *) allowed_ids "$1" ;;
  esac
}

# allowed_ids: SPDX identifiers joined by ' AND ', all of them allowed.
allowed_ids() {
  rest=$1
  while :; do
    id=${rest%% AND *}
    allowed_id "$id" || return 1
    [ "$id" != "$rest" ] || return 0
    rest=${rest#* AND }
  done
}

# excepted MODULE LICENCE SCOPE: an exception names the module and licence,
# and its scope covers the use (shipped covers both).
excepted() {
  case "$NL$exceptions" in
    *"$NL$1$TAB$2${TAB}shipped$NL"*) return 0 ;;
    *"$NL$1$TAB$2${TAB}build-test$NL"*) [ "$3" = build-test ] && return 0 ;;
  esac
  return 1
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
scanner=$work/cyclonedx-gomod
go build -C "$tools" -o "$scanner" github.com/CycloneDX/cyclonedx-gomod/cmd/cyclonedx-gomod ||
  die "cannot build cyclonedx-gomod from $tools/go.mod"

# One SBOM per module, with every dependency the module's packages and tests
# need and the licence detected in each one's licence file. own: the module
# paths checked here, which a module may require by a local replace.
bad=0
own=
i=0
for arg in "$@"; do
  scope=${arg%%=*}
  dir=${arg#*=}
  [ "$scope" != "$arg" ] || die "argument '$arg' is not <scope>=<module dir>"
  case $scope in shipped | build-test) ;; *) die "scope '$scope' in '$arg' is not shipped or build-test" ;; esac
  [ -f "$dir/go.mod" ] || die "module '$dir' has no go.mod"
  i=$((i + 1))
  sbom=$work/$i.json
  if ! "$scanner" mod -licenses -assert-licenses -test -json -noserial -notimestamp \
    -output "$sbom" "$dir" >"$work/$i.log" 2>&1; then
    tail -n 20 "$work/$i.log" >&2
    echo "$prog: module '$dir': cannot list or read its dependencies (above)" >&2
    bad=1
    continue
  fi
  name=$(jq -r '.metadata.component.name // empty' "$sbom") || name=
  [ -n "$name" ] || die "module '$dir': the SBOM names no module"
  own="$own$name$NL"
  printf '%s\t%s\t%s\n' "$sbom" "$scope" "$dir" >>"$work/sboms"
done
[ -f "$work/sboms" ] || exit 1

while IFS="$TAB" read -r sbom scope dir; do
  # Each component gives its licence kind: expression (one SPDX expression),
  # id (SPDX identifiers, all of which must be allowed) or name (a free-form
  # licence name, or entries of mixed kinds: only an exception covers it).
  rows=$(jq -r '
    (.components // [])[]
    | [ .name, (if (.version // "") == "" then "-" else .version end), (.scope // "required") ]
      + ( (.licenses // []) as $l
          | if ($l | length) == 0 then ["id", "NOASSERTION"]
            elif ($l | length) == 1 and ($l[0].expression | type) == "string"
              then ["expression", $l[0].expression]
            elif all($l[]; (.license.id | type) == "string"
                           and (.license.id | test("^[A-Za-z0-9.+-]+$")))
              then ["id", ([$l[].license.id] | join(" AND "))]
            else ["name", ([$l[] | (.expression // .license.id // .license.name // "NOASSERTION")]
                           | join(" AND "))]
            end )
    | @tsv' "$sbom") || die "module '$dir': cannot read its SBOM"
  while IFS="$TAB" read -r mod ver cscope kind lic; do
    [ -n "$mod" ] || continue
    # A module checked here, as a dependency of another (by a local replace
    # or a version), is this repository's code: it is checked on its own.
    case "$NL$own" in
      *"$NL$mod$NL"*)
        echo "$prog: module '$dir': $mod is a module of this repository, checked on its own"
        continue
        ;;
    esac
    # No version (tab is IFS white space, so jq writes "-"): a local replace.
    [ "$ver" != - ] || ver="(local replace)"
    use=$scope
    case $cscope in optional | excluded) use=build-test ;; esac
    note=
    case $kind in
      expression) allowed_expr "$lic" && continue ;;
      id) allowed_ids "$lic" && continue ;;
      *) note=" (a licence name, which is never read as an SPDX expression)" ;;
    esac
    [ "$lic" != NOASSERTION ] || note=" (no licence recognised in its licence file)"
    excepted "$mod" "$lic" "$use" && continue
    echo "$prog: module '$dir': $mod@$ver: licence '$lic' is not allowed for $use use$note; add it to $list only as an owner-approved exception" >&2
    bad=1
  done <<EOF
$rows
EOF
done <"$work/sboms"
[ "$bad" -eq 0 ] || exit 1
echo "$prog: every dependency's licence is allowed"
