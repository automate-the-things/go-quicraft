### Fixed

- host: `ImportSnapshot` refuses, before it writes anything, a snapshot whose
  term is within 2^20 of `proto.MaxTerm`, that is a term at or above
  `proto.MaxTerm - 2^20` (#1553). A replica that imports a snapshot keeps room
  to campaign many times before it reaches the bound raft refuses. The retry
  of a recorded import is refused the same way.
- docs: a replica that holds an import made with an earlier build and not yet
  started is not started again. Remove it from the shard's membership and add
  it back as a new replica, with a new replica ID, on empty storage; when the
  shard has lost its majority, follow the quorum-loss runbook (#1553). This
  replaces the "on an empty directory" advice in the entry for the import term
  change.
