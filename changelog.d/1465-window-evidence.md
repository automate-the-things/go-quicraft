### Fixed

- test: a mixed-version window of the rolling-upgrade tests counts only when
  its upgraded leader evaluated the wire switch during it and had recorded the
  version each other replica's build advertises; a window that lacks either is
  repeated, and the log and the final failure name what was missing (#1465).
- release: `scripts/check-wire-version.sh` compares the Raft wire layout also
  when a pinned frame, the accepted types or the version pair failed, so one
  run names every difference (#1465).
- build: the wire gate's own tests withhold configuration passed to git by
  `GIT_CONFIG_COUNT` from their fixture repositories (#1465).
