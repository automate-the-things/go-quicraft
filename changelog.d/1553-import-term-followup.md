### Fixed

- host: `ImportSnapshot` refuses, before it writes anything, a snapshot whose
  term is `proto.MaxTerm - 1` (#1553). A replica that stored that term could
  never campaign again: its next term is the bound raft refuses. The retry of
  a recorded import is refused the same way.
- docs: an import made with an earlier build and not yet started is done again
  with this build on new replica storage that holds no snapshot record, after
  the shard is bootstrapped there and stopped (#1553). Emptying the old
  directory is not enough: the replica's log store still records the earlier
  import. This replaces the "on an empty directory" advice in the entry for
  the import term change.
