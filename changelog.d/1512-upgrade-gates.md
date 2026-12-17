### Changed

- release: `make release-candidate` runs the two-build upgrade test
  (`make test-upgrade`) after the wire gate and before it writes VERSION or
  pushes anything, upgrading from the release remote's previous release
  candidate; a failing selector or upgrade test refuses and nothing is written.
  The release workflow's upgrade job runs the same test again before it
  publishes.
- ci: `test/upgrade/previous-candidate.sh <tag> [<commit>]` names the release
  candidate to upgrade from: the newest earlier `vX.Y.Z-rc.N` tag in semver
  precedence (not text order) at another commit. Plain `vX.Y.Z` and
  `vX.Y.Z-alpha` tags are never chosen. It fails when there is none, and refuses
  a malformed tag (an rc tag that does not peel to a commit, or a numeric field
  longer than nine digits) rather than skipping it. `<commit>` stands in for a
  tag not yet made; `PREVIOUS_CANDIDATE_TAGS` names the ref namespace it reads.
