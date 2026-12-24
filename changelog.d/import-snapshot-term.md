### Fixed

- host: `ImportSnapshot` stores the term of the imported snapshot in the
  replica's hard state, durably, before it records the snapshot (#1553). A
  shard restored onto fresh hosts now starts at a term no lower than its
  snapshot's, so the entries it writes after the restore carry a higher term
  than the snapshot. A stored term that is already higher is kept; when the
  term is raised the stored vote is cleared, since no vote was cast in the
  snapshot's term. A replica that holds an import made with an earlier build,
  started or not, whose stored term is below the term of the snapshot its log
  store records now, is started at that snapshot's term with its vote
  cleared, and the start logs one warning naming the old and new term. A
  replica that has since recorded a newer snapshot at a lower term is not
  raised.
