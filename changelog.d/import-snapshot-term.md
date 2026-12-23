### Fixed

- host: `ImportSnapshot` stores the term of the imported snapshot in the
  replica's hard state, durably, before it records the snapshot (#1553). A
  shard restored onto fresh hosts now starts at a term no lower than its
  snapshot's, so the entries it writes after the restore carry a higher term
  than the snapshot. A stored term that is already higher is kept; when the
  term is raised the stored vote is cleared, since no vote was cast in the
  snapshot's term. A replica that holds an import made with an earlier build
  and not yet started must not be started on this build, which does not refuse
  it: remove it from the membership and add it back as a new replica, with a
  new replica ID, on empty storage.
