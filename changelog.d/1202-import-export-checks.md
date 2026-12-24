### Fixed

- `ImportSnapshot` no longer refuses a replica with a bootstrap record whose
  earlier `RemoveData` failed before it retired the replica (#1202). The
  import goes into the tree the record names, which is the tree a later
  `RemoveData` removes; a replica with no bootstrap record and a pending
  removal is still refused.
- `ExportSnapshot` checks the data file's size against the size the log
  store recorded, as recovery does, and refuses a different size with an
  error matching `ErrSnapshotSizeMismatch` before writing anything (#1202).
  The size is read from the file the export has opened.
