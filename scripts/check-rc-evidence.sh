#!/usr/bin/env bash
# Copyright 2026 Jeremy Hahn
# SPDX-License-Identifier: Apache-2.0
#
# check-rc-evidence.sh <version> [tag namespace]
#
# Refuses a stable version (vX.Y.Z) unless its newest candidate, the highest
# vX.Y.Z-rc.N, passed the long fault run on its own commit, and nothing that
# is built or tested changed since (docs/plans/1466.md slice 5). `make release`
# runs it before it writes anything, with the tags the release remote
# advertises (refs/release-baseline); the default namespace is refs/tags.
#
# Everything is read from HEAD, never from the working tree. The record,
# docs/testing/rc-evidence/<tag>.md, is what `make candidate-evidence` measured and
# `scripts/candidate-evidence.py record` wrote:
#   - it names the tag, and the commit the tag points at;
#   - its result is "pass", and so is every job's;
#   - its jobs add up to at least 60 machine-hours, no two ran the same
#     seeds, and each checked operations and ran every suite.
# The totals are added up from the job rows, not read from the summary lines.
set -euo pipefail

MIN_SECONDS=$((60 * 3600))

refuse() {
	echo "ERROR: check-rc-evidence: $*. Nothing has been written." >&2
	exit 1
}

version=${1:-}
ns=${2:-refs/tags}
[[ $version =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] ||
	refuse "'$version' is not a stable version vX.Y.Z"

tags=$(git for-each-ref --format='%(refname)' "$ns/") || refuse "could not list the tags in $ns"
newest=0
while IFS= read -r ref; do
	n=${ref#"$ns/$version-rc."}
	if [[ $n =~ ^[1-9][0-9]{0,8}$ ]] && ((n > newest)); then newest=$n; fi
done <<<"$tags"
((newest > 0)) || refuse "$version has no release candidate ($version-rc.N)"
tag="$version-rc.$newest"

commit=$(git rev-parse --verify -q "$ns/$tag^{commit}") || refuse "$tag does not resolve to a commit"
git merge-base --is-ancestor "$commit" HEAD || refuse "$tag ($commit) is not an ancestor of HEAD"

path="docs/testing/rc-evidence/$tag.md"
record=$(git cat-file blob "HEAD:$path" 2>/dev/null) ||
	refuse "the newest candidate $tag has no committed record $path: run make candidate-evidence on the tag, join its jobs with scripts/candidate-evidence.py record, and commit the result"

problem=$(awk -v tag="$tag" -v commit="$commit" -v min="$MIN_SECONDS" '
	function bad(m) { if (msg == "") msg = m }
	# Compared as text: a seed has more digits than an awk number keeps.
	function less(a, b) { return length(a) != length(b) ? length(a) < length(b) : (a "") < (b "") }
	/^- Tag: / { tags++; if ($0 != "- Tag: " tag) bad("it is the record of another tag") }
	/^- Commit: / { commits++; if ($0 != "- Commit: " commit) bad("its commit is not the commit " tag " points at, " commit) }
	/^- Result: / { results++; if ($0 != "- Result: pass") bad("its result is not \"pass\"") }
	/^\| *[0-9]+ *\|/ {
		n = split($0, c, "|")
		for (i = 1; i <= n; i++) gsub(/^ +| +$/, "", c[i])
		job = "job " c[2]
		if (n != 10) { bad(job " has a malformed row"); next }
		jobs++
		if (c[3] != "pass") bad(job " did not pass")
		if (c[4] !~ /^[1-9][0-9]*$/ || c[5] !~ /^[1-9][0-9]*$/) bad(job " has no seconds or no operations checked")
		if (c[6] !~ /^[1-9][0-9]*\.\.[1-9][0-9]*$/ || c[7] !~ /^[1-9][0-9]*\.\.[1-9][0-9]*$/) bad(job " does not name its seeds")
		if (c[8] !~ /^[1-9][0-9]*$/ || c[9] !~ /^[1-9][0-9]*$/) bad(job " did not run every suite")
		split(c[6], fault, /\.\./); split(c[7], sim, /\.\./)
		if (less(fault[2], fault[1]) || less(sim[2], sim[1])) bad(job " has a seed range that ends below its start")
		# The seeds of a job are both ranges together, as in record().
		lo = less(sim[1], fault[1]) ? sim[1] : fault[1]
		hi = less(fault[2], sim[2]) ? sim[2] : fault[2]
		for (i = 1; i < jobs; i++) if (!less(hi, first[i]) && !less(last[i], lo)) bad(job " repeats the seeds of another job")
		first[jobs] = lo; last[jobs] = hi
		seconds += c[4]
	}
	END {
		if (tags != 1 || commits != 1 || results != 1) bad("it needs exactly one Tag, one Commit and one Result line")
		if (jobs == 0) bad("it lists no job")
		if (seconds < min) bad("its jobs ran " int(seconds / 3600) " machine-hours, not " min / 3600)
		print msg
	}' <<<"$record") || refuse "could not read $path"
[[ -z $problem ]] || refuse "$path does not prove $tag: $problem"

# No rename detection: a source file moved into docs/ must show as deleted.
changed=$(git diff --name-only --no-renames "$commit" HEAD) || refuse "could not compare HEAD with $tag"
while IFS= read -r file; do
	case $file in
	"" | VERSION | CHANGELOG.md | changelog.d/* | docs/*) ;;
	*) refuse "$file changed since $tag, so its evidence does not cover this commit: cut a new candidate" ;;
	esac
done <<<"$changed"

echo "check-rc-evidence: $tag ($commit) passed the long fault run, and only VERSION, the changelog and docs/ changed since"
