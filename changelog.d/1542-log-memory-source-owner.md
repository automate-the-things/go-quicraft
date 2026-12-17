### Fixed

- A host clears only the log-memory gauge source it installed (#1542): hosts
  sharing one metrics collector no longer clear each other's
  `quicraft_logdb_memory_bytes` source on `Close`, and a host whose LogDB
  reports no log memory never clears the source of another host.
