### Fixed

- The apply-path entry size limit is the same on every replica (#1486):
  committed compressed entries are bounded by the wire limit
  `proto.MaxEntrySize` on apply, not the local `Config.MaxEntrySize`, which
  stays a propose-time limit. A replica configured with a smaller
  `MaxEntrySize` than the leader applies every entry the leader committed.
- A committed batch is bounded by its decoded size on apply as well as its
  stored size (#1486): a batch whose decoded payloads exceed the bound is
  decoded and applied in parts, in log order, one part at a time.
