### Fixed

- host: `Host.RelocateReplica` no longer refuses a move only because the path of
  the old directory passes a second name of the new one; a path that leads into
  the new directory is still refused (#1706).
- host: `Host.RelocateReplica` with the `DataDir` that is already recorded
  refuses a path with more than 40 symbolic links, or with a link cycle, with
  `ErrInvalidOperation` instead of answering `Changed: false` (#1706).
