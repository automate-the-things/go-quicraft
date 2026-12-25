### Fixed

- `SnapshotOption` with `Exported` set and no `ExportPath` is refused (#1202).
  `RequestSnapshot` and `SyncRequestSnapshot` return a `*SnapshotOptionError`
  for `ExportPath`, which matches `ErrInvalidSnapshotOption`. Before, such a
  request was accepted and could report success, but no exported artifact was
  written. Set `ExportPath` to export, or leave `Exported` unset to take an
  ordinary snapshot.
