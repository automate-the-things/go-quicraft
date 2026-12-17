### Fixed

- host: `ImportSnapshot` stores the term of the imported snapshot in the
  replica's hard state, durably, before it records the snapshot (#1553). A
  shard restored onto fresh hosts now starts at a term no lower than its
  snapshot's, so the entries it writes after the restore carry a higher term
  than the snapshot. A stored term that is already higher is kept; when the
  term is raised the stored vote is cleared, since no vote was cast in the
  snapshot's term. An import whose snapshot term leaves no term below
  `proto.MaxTerm` to campaign in is refused before anything is written. A
  replica imported with an earlier build and not yet started is imported again
  with this build on fresh replica storage (empty WAL and data directories, so
  no snapshot record remains), bootstrapped with `StartShard` and stopped
  before the import; emptying the snapshot directory alone leaves the snapshot
  record, and the import is refused as out of date. A failed import from an
  earlier build is completed by retrying it with this build.
