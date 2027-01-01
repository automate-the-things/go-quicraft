### Fixed

- host: `Host.RelocateReplica` no longer refuses a move because the path of the
  old directory passes a second name of the new one, when the old directory
  itself lies elsewhere (#1706).
- host: `Host.RelocateReplica` with the `DataDir` already recorded refuses a path
  with more than 40 symbolic links, or with a link cycle, with
  `ErrInvalidOperation` instead of answering `Changed: false` (#1706).

### Documentation

- host: the guide to `Host.RelocateReplica` says what may be removed when the
  `WALDir` lies inside the old directory (#1706).
