### Fixed

- host: `StartShard` keeps the stored term at or above the term of the
  snapshot the log store records now (#1553). When the hard state is missing
  or below it, as an import on 1.0.0-rc.2 leaves a replica, the start stores
  that snapshot's term with the vote cleared, keeping commit and vote window,
  and logs one warning; a failed write fails the start. A replica imported on
  1.0.0-rc.2 therefore elects, and writes new entries, at terms above its
  snapshot's, whether or not it was started on 1.0.0-rc.2, as long as that
  snapshot is still the one its log store records. A replica that has since
  recorded a newer snapshot at a lower term is not raised.
- host: a logger that panics or stalls on the term-floor warning, or on the
  warnings of the log gap repair, no longer fails or stalls `StartShard`: the
  start logs them through the contained path, as it does its other recovery
  warnings.
