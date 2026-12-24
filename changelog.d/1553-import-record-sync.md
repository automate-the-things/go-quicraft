### Fixed

- host: an `ImportSnapshot` whose snapshot record fails its fdatasync keeps the
  snapshot directory it published (#1553). The record may still be on disk and
  replay at the next open, and the replica could then not start because the
  directory it names was gone. The import returns the error, which matches
  `waldb.ErrDBPoisoned`; after a restart, repeating the import with the same
  artifact completes it if the record survived, and is refused with
  `*ImportSnapshotDirExistsError` if it did not, when the directory can be
  removed. Every other failure still removes the directory.
- waldb: a standalone write (`SaveSnapshot`, `SaveBootstrap`,
  `RemoveEntriesTo`, `SaveLogHold`) whose own fdatasync fails now returns an
  error that matches `ErrDBPoisoned` as well as the cause, as `SaveState`
  already did (#1553).
