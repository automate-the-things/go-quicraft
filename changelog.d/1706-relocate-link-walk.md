### Fixed

- host: `Host.RelocateReplica` with an empty `dataDir` refuses a `NodeHostDir`
  with a link cycle or more than 40 symbolic links with `ErrInvalidOperation`,
  where it returned the lookup error of the operating system. Symbolic links
  behind a name that is not a directory no longer refuse the call: the operating
  system never follows them (#1706).
