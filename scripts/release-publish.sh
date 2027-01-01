#!/usr/bin/env bash
# release-publish: v1.9. The version, the tag and the GitHub release of
# release-on-push.yml. Copy to scripts/release-publish.sh (chmod +x).
#
#   release-publish.sh finish            publish the draft of a run that died
#   release-publish.sh plan              which commit gets which version
#   release-publish.sh publish <assets>  draft, tag, images, release
#
# `plan` pushes nothing, and
# `publish` pushes the tag only after the gates passed and a complete draft
# release exists. A draft makes no tag, so a run that fails before the push
# uses no number, and the next run takes the same one.
#
# A run can still die between the push and the publication. The tag this
# script makes carries the subject "release-on-push: <tag>", so the next run's
# `finish` finds a newest tag of its own whose release is still a draft. That
# draft was complete and its gates had passed before the tag was pushed, so
# `finish` tags the images and publishes it. No gate and no build runs again:
# a gate whose result changes with time (a vulnerability scan) cannot hold a
# release that already passed it. `plan` then gives the new commit its number.
# A draft has the title "<tag> (incomplete)" until its assets are checked, and
# `finish` and `publish` take over only a draft with the final title.
# Only when a person deleted the checked draft does `plan` return the old tag
# and commit once more, to be gated and built again; the new commit then gets
# no version of its own and the next release contains it.
# `finish` looks at the highest tag only: when a person pushes a higher tag
# while a release is interrupted, a person must also publish that draft.
# `plan` names every draft below the highest tag in a warning, on each run,
# until a person publishes or deletes it.
# A commit that changes documentation only (ci.yml's docs-only rule against
# its first parent) gets no release: its CI run on main ran the docs checks and
# proves nothing about the code. Such a commit's run may still have replaced
# the waiting run of the code commit before it, so `plan` then looks back: the
# newest code commit since the highest tag is released on the first later or
# equal commit that has a CI run on main, the one that tested it, when that run
# is green. A red, running or missing run releases nothing; that run, or the
# next code commit, does it.
# A tag without that subject (a hand tag, an older workflow's tag) is never
# resumed; it only counts as the highest version.
# A release candidate tag (vX.Y.Z-rc.N) does not move the count: the alphas stay in the line below the next stable version. "The highest
# tag" is everywhere here the highest one that is not a candidate, and a VERSION
# that names a candidate is no floor. Only that exact form is a candidate; any
# other suffix counts by its X.Y.Z. A commit that a candidate or a stable tag
# (exactly vX.Y.Z) names or contains gets no alpha, also when its green run ends
# after the tag. `publish` reads the tags twice for this: before the draft and
# again just before it tags. When the second reading refuses, it deletes the draft.
# GitHub refuses the job's token a tag on a commit whose files under
# .github/workflows/ are not those of main. When they differ already, `plan`
# gives the commit it chose no tag, so no gate and no build runs for it. When
# main's workflow files changed while the gates or the upload ran, `publish`
# makes no tag and keeps no draft of its own. Both end with a notice and exit 0,
# and the run of a newer commit on main publishes under the same number. A
# release whose tags exist is never stopped.
# A workflow change that lands between the last comparison and the push still
# fails the run, and the next run replaces the draft.
# VERSION must be a whole version, X.Y.Z with an optional leading v, pre-release
# and build part; anything else ends `plan` and `publish`.
#
# Environment:
#   HEAD_SHA         finish, plan: the commit whose CI run on main was green
#   RELEASE_TAG      publish: plan's `tag`
#   RELEASE_SHA      publish: plan's `sha`
#   RELEASE_MODULES  nested Go modules tagged in lockstep ("sdk/go test/x")
#   RELEASE_IMAGES   images without a tag; build pushed each as :sha-<commit>
#   GITHUB_OUTPUT    the step's output file. publish writes published=true, or
#                    published=false when it stopped, and works without the file
#   GH_TOKEN         the job's token (plan: actions: read, for the lookup above)
set -euo pipefail
# Without this a failed git or gh inside $( ) would read as "no such tag".
shopt -s inherit_errexit

NUM='(0|[1-9][0-9]*)'
# release-candidate.mk's form, without the v. [.] and not \., which awk -v would unescape.
STABLE="${NUM}[.]${NUM}[.]${NUM}"
CANDIDATE="$STABLE-rc[.][1-9][0-9]*"
IDS='[0-9A-Za-z-]+([.][0-9A-Za-z-]+)*'   # a pre-release or build part
SUBJECT='release-on-push:'
DOCS_ONLY_PATTERN='(\.md$|^docs/)'   # as in ci.yml
read -r -a MODULES <<<"${RELEASE_MODULES:-}"
read -r -a IMAGES <<<"${RELEASE_IMAGES:-}"

fail() { echo "::error::$*" >&2; exit 1; }

# Every root tag but the release candidates, the highest first.
counted_tags() { # [git tag options]
  git -c versionsort.suffix=- tag --list 'v*' --sort=-v:refname "$@" | awk -v rc="^v$CANDIDATE\$" '$0 !~ rc'
}

highest_tag() {
  local all
  all=$(counted_tags)
  printf '%s' "${all%%$'\n'*}"
}

# A candidate or stable tag that names or contains this commit, or nothing.
named_release() { # commit
  git tag --list 'v*' --contains "$1" | awk -v rc="^v$CANDIDATE\$" -v stable="^v$STABLE\$" '($0 ~ rc || $0 ~ stable) && !n++'
}

# The next version: the highest tag with PATCH + 1, or VERSION when that is
# above it. VERSION is only the floor, and no floor when it names a release
# candidate; nothing here writes it.
next_tag() {
  local highest core next='' floor
  highest=$(highest_tag)
  if [ -n "$highest" ]; then
    core=${highest#v}; core=${core%%-*}
    [[ $core =~ ^$NUM\.$NUM\.$NUM$ ]] || fail "the highest tag $highest is not a vX.Y.Z version"
    next="${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.$((BASH_REMATCH[3] + 1))"
  fi
  [ -f VERSION ] || fail "this commit has no VERSION file"
  # Space around the version goes; a second line stays and fails the form check.
  floor=$(<VERSION)
  floor=${floor#"${floor%%[![:space:]]*}"}
  floor=${floor%"${floor##*[![:space:]]}"}
  if [[ $floor =~ ^v?$CANDIDATE$ ]]; then
    [ -n "$next" ] || fail "VERSION names the release candidate $floor and no alpha or stable tag exists: there is no number to count from"
    printf 'v%s-alpha' "$next"; return
  fi
  [[ $floor =~ ^v?($STABLE)(-$IDS)?([+]$IDS)?$ ]] || fail "VERSION does not name an X.Y.Z version"
  floor=${BASH_REMATCH[1]}
  if [ -z "$next" ] || [ "$(printf '%s\n%s\n' "$next" "$floor" | sort -V | tail -n 1)" != "$next" ]; then
    next=$floor
  fi
  printf 'v%s-alpha' "$next"
}

own_tag() { # tag: made by this script?
  [ "$(git cat-file -t "refs/tags/$1")" = tag ] &&
    [ "$(git for-each-ref --format='%(contents:subject)' "refs/tags/$1")" = "$SUBJECT $1" ]
}

tag_names() { # tag: the root tag and one per lockstep module
  local m
  printf '%s\n' "$1"
  for m in "${MODULES[@]}"; do printf '%s/%s\n' "$m" "$1"; done
}

# Ends the script unless $1 is still the number for commit $2.
still_next() { # tag commit
  local highest at named next
  highest=$(highest_tag)
  if [ -n "$highest" ]; then
    at=$(git rev-parse --verify "refs/tags/$highest^{commit}")
    if [ "$at" = "$2" ] || ! git merge-base --is-ancestor "$at" "$2"; then
      fail "$highest was tagged on $at while the gates ran: $2 gets no version"
    fi
  fi
  named=$(named_release "$2")
  [ -z "$named" ] || fail "$named, tagged while the gates ran, contains $2: it gets no alpha"
  next=$(next_tag)
  [ "$next" = "$1" ] || fail "$1 is no longer the next version: $next is"
}

# none | <commit> on the remote; an unreadable remote ends the script.
remote_commit() {
  local refs commit
  refs=$(git ls-remote --tags origin "refs/tags/$1" "refs/tags/$1^{}")
  commit=$(awk -v t="refs/tags/$1^{}" '$2 == t {print $1}' <<<"$refs")
  [ -n "$commit" ] || commit=$(awk -v t="refs/tags/$1" '$2 == t {print $1}' <<<"$refs")
  printf '%s' "${commit:-none}"
}

# none | incomplete | draft | published; "draft" is a checked one. A failed
# lookup is never read as "none".
release_state() {
  local out
  if out=$(gh release view "$1" --json isDraft,name --jq '"\(.isDraft) \(.name)"' 2>&1); then
    case $out in
      "true $1") printf draft ;;
      "true "*) printf incomplete ;;
      "false "*) printf published ;;
      *) fail "cannot read the draft state of release $1: $out" ;;
    esac
  elif [ "$out" = "release not found" ]; then
    printf none
  else
    fail "cannot tell whether release $1 exists: $out"
  fi
}

on_main() { # commit
  git fetch -q --tags origin refs/heads/main
  git merge-base --is-ancestor "$1" FETCH_HEAD || fail "commit $1 is not on main"
}

# True, with a notice, when any workflow file of this commit is not the one main
# has now: for `plan` and `publish`. It is called in an `if`, where a failed command does
# not end the script, so each one says so itself.
stopped_by_workflows() { # tag commit
  local changed
  git fetch -q --no-tags origin refs/heads/main || fail "cannot read main to compare the workflow files of $2"
  changed=$(git diff --name-only --no-renames "$2" FETCH_HEAD -- ':/.github/workflows') ||
    fail "cannot compare the workflow files of $2 with main"
  [ -n "$changed" ] || return 1
  echo "::notice::$2 is not released as $1: main has other workflow files now (${changed//$'\n'/, }), and GitHub refuses this token a tag on such a commit. The release run of a newer commit on main publishes."
}

# The last two steps of a release whose tags are pushed: safe to repeat.
publish_draft() { # tag commit
  local image
  for image in "${IMAGES[@]}"; do
    docker buildx imagetools create --tag "$image:$1" "$image:sha-$2"
  done
  gh release edit "$1" --draft=false
  [ "$(release_state "$1")" = published ] || fail "$1 is tagged and its release is still not published; the next run finishes it"
  echo "published $1 on $2"
}

finish() {
  : "${HEAD_SHA:?}" "${GITHUB_OUTPUT:?}"
  local highest at name got state=none
  on_main "$HEAD_SHA"
  highest=$(highest_tag)
  # Read on its own line: inside a test, a failed lookup would read as "no draft".
  if [ -n "$highest" ] && own_tag "$highest"; then state=$(release_state "$highest"); fi
  if [ "$state" != draft ]; then echo "no interrupted release"; return; fi
  at=$(git rev-parse --verify "refs/tags/$highest^{commit}")
  while IFS= read -r name; do
    got=$(remote_commit "$name")
    [ "$got" = "$at" ] || fail "$name names $got, not $at: a person must look"
  done < <(tag_names "$highest")
  publish_draft "$highest" "$at"
  echo "finished=$highest" >> "$GITHUB_OUTPUT"
}

# A draft below the highest tag is one no later run finishes. It holds no
# release, so this only warns; a failed lookup is said, not read as "none".
warn_older_drafts() { # highest tag
  local drafts draft
  if ! drafts=$(gh release list --limit 1000 --json tagName,isDraft --jq '.[] | select(.isDraft) | .tagName' 2>&1); then
    echo "::warning::cannot list the draft releases, so an older unpublished one may exist: ${drafts%%$'\n'*}"
    return
  fi
  while IFS= read -r draft; do
    [ -n "$draft" ] && [ "$draft" != "$1" ] || continue
    # `~` makes sort -V put v1.2.0-alpha before v1.2.0, as highest_tag does.
    [ "$(printf '%s\n%s\n' "${draft/-/\~}" "${1/-/\~}" | sort -V | tail -n 1)" = "${1/-/\~}" ] || continue
    echo "::warning::release $draft is still a draft and older than $1: no run publishes it, a person must publish or delete it"
  done <<<"$drafts"
}

# Is every file this commit changes documentation? No parent, an unreadable or
# an empty diff is no.
docs_only() { # commit
  local files rc=0
  files=$(git diff --name-only --no-renames "$1^1" "$1" 2>/dev/null) || return 1
  [ -n "$files" ] || return 1
  grep -qvE "$DOCS_ONLY_PATTERN" <<<"$files" || rc=$?
  [ "$rc" = 1 ]
}

# For a documentation commit: the commit whose green CI run tested the newest
# code since the highest tag, or nothing. A failed lookup ends the script.
tested_code() { # documentation commit, highest tag's commit or empty
  local commit list code='' runs named
  list=$(git rev-list --first-parent "$1" ${2:+"^$2"})
  while IFS= read -r commit; do
    [ -n "$commit" ] || continue
    if ! docs_only "$commit"; then code=$commit; break; fi
  done <<<"$list"
  [ -n "$code" ] || return 0
  named=$(named_release "$code")
  [ -z "$named" ] || return 0
  list=$(git rev-list --first-parent --reverse "$code..$1")
  while IFS= read -r commit; do
    # A run's conclusion is empty until it has ended.
    runs=$(gh run list --workflow CI --branch main --event push --commit "$commit" --json conclusion --jq '.[] | "run \(.conclusion)"') ||
      fail "cannot read the CI runs of $commit"
    [ -n "$runs" ] || continue
    if grep -qx 'run success' <<<"$runs"; then printf '%s' "$commit"; fi
    return 0
  done <<<"$code"$'\n'"$list"
}

plan() {
  : "${HEAD_SHA:?}" "${GITHUB_OUTPUT:?}"
  local highest at tag sha name state got named
  [ "$(git rev-parse HEAD)" = "$HEAD_SHA" ] || fail "the checkout is not $HEAD_SHA"
  on_main "$HEAD_SHA"
  highest=$(highest_tag)
  if [ -n "$highest" ]; then
    warn_older_drafts "$highest"
    at=$(git rev-parse --verify "refs/tags/$highest^{commit}")
    if own_tag "$highest"; then
      state=$(release_state "$highest")
      [ "$state" != draft ] || fail "$highest is tagged and still a draft: run finish first"
      if [ "$state" != published ]; then
        echo "$highest is tagged and has no complete release: making it again first"
        printf 'tag=%s\nversion=%s\nsha=%s\n' "$highest" "${highest#v}" "$at" >> "$GITHUB_OUTPUT"
        return
      fi
    fi
    if [ "$at" = "$HEAD_SHA" ]; then
      echo "$HEAD_SHA already is $highest: nothing to release"; return
    elif git merge-base --is-ancestor "$HEAD_SHA" "$at"; then
      echo "$HEAD_SHA is older than $highest and is contained in it: nothing to release"; return
    elif ! git merge-base --is-ancestor "$at" "$HEAD_SHA"; then
      fail "$highest and $HEAD_SHA have divergent histories"
    fi
  fi
  named=$(named_release "$HEAD_SHA")
  if [ -n "$named" ]; then echo "$HEAD_SHA is contained in $named: nothing to release"; return; fi
  sha=$HEAD_SHA
  if docs_only "$HEAD_SHA"; then
    sha=$(tested_code "$HEAD_SHA" "${at:-}")
    if [ -z "$sha" ]; then
      echo "$HEAD_SHA changes documentation only, and no green code commit waits: nothing to release"; return
    fi
    echo "$HEAD_SHA changes documentation only; $sha is the newest green commit with code"
  fi
  tag=$(next_tag)
  while IFS= read -r name; do
    got=$(remote_commit "$name")
    [ "$got" = none ] || fail "$name already exists on $got"
  done < <(tag_names "$tag")
  if stopped_by_workflows "$tag" "$sha"; then return; fi
  echo "$sha becomes $tag when its release gates pass (highest tag: ${highest:-none})"
  printf 'tag=%s\nversion=%s\nsha=%s\n' "$tag" "${tag#v}" "$sha" >> "$GITHUB_OUTPUT"
}

notes() { # tag commit
  local previous
  previous=$(counted_tags --merged "$2" | awk -v tag="$1" '$0 != tag && !n++')
  echo "Commit $2, every release gate green."
  echo
  git log --no-merges --format='- %s' "${previous:+$previous..}$2"
}

publish() {
  : "${RELEASE_TAG:?}" "${RELEASE_SHA:?}"
  local tag=$RELEASE_TAG sha=$RELEASE_SHA dir=${1:?the assets directory} name got state have=0 all=0
  [ "$(git rev-parse HEAD)" = "$sha" ] || fail "the checkout is not $sha"
  on_main "$sha"

  # Every asset is a plain file at the top of the directory.
  local files=()
  while IFS= read -r -d '' name; do files+=("$name"); done < <(find "$dir" -mindepth 1 -maxdepth 1 -type f -print0 | sort -z)
  [ "${#files[@]}" -gt 0 ] || fail "no release asset in $dir"
  [ -f "$dir/SHA256SUMS" ] || fail "no SHA256SUMS among the release assets"
  (cd "$dir" && sha256sum --check --strict --quiet SHA256SUMS) || fail "an asset does not match SHA256SUMS"

  # All tags of the set on this commit (a resumed release), or none.
  while IFS= read -r name; do
    all=$((all + 1)); got=$(remote_commit "$name")
    case $got in
      none) ;;
      "$sha") have=$((have + 1)) ;;
      *) fail "$name already names $got, not $sha: no tag is moved" ;;
    esac
  done < <(tag_names "$tag")
  if [ "$have" -eq 0 ]; then
    still_next "$tag" "$sha"
  elif [ "$have" -ne "$all" ] || ! own_tag "$tag"; then
    fail "$tag exists and this workflow did not make it whole: a person must look"
  fi

  state=$(release_state "$tag")
  if [ "$state" = published ]; then
    # A person published it; without our tag set that is not ours to finish.
    [ "$have" -eq "$all" ] || fail "release $tag is published without its tags"
    echo "$tag is already published"
    echo published=true >> "${GITHUB_OUTPUT:-/dev/null}"; return
  fi
  # Tags are pushed only behind a complete draft: that draft is the release.
  if [ "$state" = draft ] && [ "$have" -eq "$all" ]; then
    publish_draft "$tag" "$sha"
    echo published=true >> "${GITHUB_OUTPUT:-/dev/null}"; return
  fi
  if [ "$have" -eq 0 ] && stopped_by_workflows "$tag" "$sha"; then
    echo published=false >> "${GITHUB_OUTPUT:-/dev/null}" || fail "cannot write the output"
    return
  fi
  # Any other draft is incomplete or may hold another build's assets.
  [ "$state" = none ] || gh release delete "$tag" --yes

  local body
  body=$(mktemp)
  notes "$tag" "$sha" > "$body"
  # No --target: GitHub refuses this token a target commit that changes a
  # workflow file. The tag pushed below names the commit.
  gh release create "$tag" --draft --prerelease --title "$tag (incomplete)" --notes-file "$body" "${files[@]}"
  rm -f -- "${body:?}"
  local want uploaded
  want=$(for name in "${files[@]}"; do printf '%s %s\n' "$(basename "$name")" "$(stat -c %s "$name")"; done | sort)
  uploaded=$(gh release view "$tag" --json assets --jq '.assets[] | "\(.name) \(.size)"' | sort)
  [ "$want" = "$uploaded" ] || fail "the draft of $tag does not hold every asset; no tag is pushed"
  gh release edit "$tag" --title "$tag"

  if [ "$have" -eq 0 ]; then
    # The upload took time: a candidate or a higher tag may have come since.
    # An exit here leaves no tag, so the draft made above goes with it.
    DROP_DRAFT=$tag
    trap 'gh release delete "$DROP_DRAFT" --yes || echo "::warning::the draft of $DROP_DRAFT could not be deleted" >&2' EXIT
    on_main "$sha"
    still_next "$tag" "$sha"
    if stopped_by_workflows "$tag" "$sha"; then   # the trap deletes the draft
      echo published=false >> "${GITHUB_OUTPUT:-/dev/null}" || fail "cannot write the output"
      return
    fi
    trap - EXIT
    local refs=()
    while IFS= read -r name; do
      git -c user.name='github-actions[bot]' -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
        tag -a "$name" "$sha" -m "$SUBJECT $name"
      refs+=("refs/tags/$name")
    done < <(tag_names "$tag")
    # One atomic push without force: an existing tag refuses the whole set.
    git push --atomic origin "${refs[@]}"
  fi

  publish_draft "$tag" "$sha"
  echo published=true >> "${GITHUB_OUTPUT:-/dev/null}"
}

case ${1:-} in
  finish) finish ;;
  plan) plan ;;
  publish) publish "${2:-}" ;;
  *) echo "usage: release-publish.sh finish | plan | publish <assets directory>" >&2; exit 2 ;;
esac
