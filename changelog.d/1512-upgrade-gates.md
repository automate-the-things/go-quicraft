### Changed

- release: `make release-candidate` runs the two-build upgrade test
  (`make test-upgrade`) after the wire gate and before it writes VERSION or
  pushes anything, upgrading from the release remote's previous release; a
  failing selector or upgrade test refuses and nothing is written. The release
  workflow's upgrade job runs the same test again before it publishes.
- ci: `test/upgrade/previous-candidate.sh <tag> [<commit>]` names the release
  to upgrade from: the newest earlier `vX.Y.Z`, `vX.Y.Z-rc.N` or
  `vX.Y.Z-alpha` tag in version order (not text order) at another commit, and
  fails when there is none. `<commit>` stands in for a tag not yet made;
  `PREVIOUS_CANDIDATE_TAGS` names the ref namespace it reads.
