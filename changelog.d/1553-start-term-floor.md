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
- host: a logger that panics or stalls on one of these `StartShard` lines no
  longer fails or stalls the start: the term-floor warning, the two lines of
  the log gap repair, the "shard started" line, the "shard start aborted"
  lines, the sealed-barrier refusal and the state machine and snapshot file
  close failures of a failed or aborted start all go through the contained
  path, as the start's other recovery warnings do. A handler that panics or
  blocks on "shard started" no longer unwinds or holds a start whose shard
  already runs. The line for a state machine that fails to close when a shard
  stops is contained the same way.
