### Fixed

- `ImportSnapshot` no longer refuses a replica with a bootstrap record whose
  earlier `RemoveData` failed before it retired the replica (#1202). The
  import goes into the tree the record names, which is the tree a later
  `RemoveData` removes; a replica with no bootstrap record and a pending
  removal is still refused.
- `ExportSnapshot` checks the data file's size against the size the log
  store recorded, as recovery does, and refuses a different size with an
  error matching `ErrSnapshotSizeMismatch` before writing anything (#1202).
- A snapshot request with an `ExportPath` on a replica that has applied
  nothing returns a `*SnapshotError` matching `ErrSnapshotIndexNotAdvanced`
  instead of reporting success with no export written (#1202). A request
  without an export path still returns index 0 and no error.
