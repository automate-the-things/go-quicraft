### Changed

- ci: the release workflow runs `make test-upgrade` from the previous release
  candidate before it publishes; `test/upgrade/previous-candidate.sh <tag>`
  names that candidate: the highest earlier `vX.Y.Z-rc.N` tag in semver order
  at another commit, and fails when there is none.
