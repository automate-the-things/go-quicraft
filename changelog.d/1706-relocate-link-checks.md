### Fixed

- host: `Host.RelocateReplica` without a recorded snapshot also flushes the
  directories between the new root and the first symbolic link of the new
  replica directory before it writes the record (#1706).
- host: `Host.RelocateReplica` no longer refuses a move only because the path of
  the old directory passes a symbolic link that stands in the new one (#1706).
- host: `Host.RelocateReplica` refuses a new path with more than 40 symbolic
  links, or with a link cycle, with `ErrInvalidOperation` instead of the lookup
  error of the operating system (#1706).
