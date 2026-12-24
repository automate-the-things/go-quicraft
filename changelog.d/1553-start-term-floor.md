### Fixed

- host: `StartShard` keeps the stored term at or above the term of the
  snapshot the log store records (#1553). When the hard state is missing or
  below it, as an import on 1.0.0-rc.2 leaves a replica, the start stores the
  snapshot's term with the vote cleared, keeping commit and vote window, and
  logs one warning; a failed write fails the start. A replica imported on
  1.0.0-rc.2 therefore elects, and writes new entries, at terms above its
  snapshot's, whether or not it was started on 1.0.0-rc.2.
