### Changed

- test: `test/upgrade/previous-candidate.sh <tag>` names the release
  candidate a release's upgrade test starts from: the highest earlier
  `vX.Y.Z-rc.N` tag in semver order.
- test: the upgrade harness requires each replica's first start on the new
  build, with no peer reaching it, to serve a write it held before the restart
  from its own directories, and the killed variant SIGKILLs the new build once
  its WAL is open instead of after a fixed sleep.

### Fixed

- build: `make test-upgrade` passes `UPGRADE_FROM` to the build script as data,
  so shell or make syntax in it never runs.
