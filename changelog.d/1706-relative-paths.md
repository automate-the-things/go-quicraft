### Fixed

- host: with a relative `NodeHostDir`, `Host.RelocateReplica` accepts the
  absolute name of the directory the replica already lies in, and a snapshot
  record in no known layout inside the shard's snapshot tree starts whether
  the host names its `NodeHostDir` relative or absolute (#1706).
