### Fixed

- host: an `ImportSnapshot` whose snapshot record fails its fdatasync keeps the
  snapshot directory it published (#1553). The record may still be on disk and
  replay at the next open, and the replica could then not start because the
  directory it names was gone. The import returns the error, which matches
  `waldb.ErrDBPoisoned`; after a restart, repeating the import with the same
  artifact completes it if the record survived, and is refused with
  `*ImportSnapshotDirExistsError` if it did not, when the directory can be
  removed. An import on a store that had already failed before this call, so
  that its write gate refused the record with the bare `waldb.ErrDBPoisoned`
  before writing any of it, removes the directory, and the same import
  completes after a restart. Every other failure still removes the directory.
- host: an import that keeps its directory holds the pins on the key epochs
  its snapshot is encrypted under until the host closes, so a key rotation
  and purge before the restart cannot destroy the keys the recorded snapshot
  needs (#1553).
- waldb: a standalone write (`SaveSnapshot`, `SaveBootstrap`,
  `RemoveEntriesTo`, `SaveLogHold`) whose own fdatasync fails now returns an
  error that matches `ErrDBPoisoned` as well as the cause, as `SaveState`
  already did (#1553).
  A custom `logdb.LogDB` must report such an error in the shape that
  `SaveSnapshot`'s contract now states.
