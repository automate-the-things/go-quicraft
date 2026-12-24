### Fixed

- host: `ImportSnapshot` stores the term of the imported snapshot in the
  replica's hard state, durably, before it records the snapshot (#1553). A
  shard restored onto fresh hosts now starts at a term no lower than its
  snapshot's, so the entries it writes after the restore carry a higher term
  than the snapshot. A stored term that is already higher is kept; when the
  term is raised the stored vote is cleared, since no vote was cast in the
  snapshot's term. A replica that holds an import made with an earlier build,
  started or not, is started at the snapshot's term with its vote cleared,
  and the start logs one warning naming the old and new term.
