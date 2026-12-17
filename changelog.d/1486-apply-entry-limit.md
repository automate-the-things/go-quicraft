### Fixed

- The apply-path entry size limit is the same on every replica (#1486):
  committed compressed entries are bounded by the wire limit
  `proto.MaxEntrySize` on apply, not the local `Config.MaxEntrySize`, which
  stays a propose-time limit. A replica configured with a smaller
  `MaxEntrySize` than the leader applies every entry the leader committed.
