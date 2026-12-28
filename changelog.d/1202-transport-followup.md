### Fixed

- transport: a chunk frame header that was read in full but is invalid (bad
  magic, version, flags or length) is counted as `malformed`, also while the
  transport is stopping; it was counted as `shutdown` or `io_error` (#1202).
- transport: a dial whose connection `CloseMember` closed while this side's
  peer-verification hook was still running returns at once, so sends to that
  peer no longer wait until `DialTimeout` before they dial again (#1202).
- transport: a stream opened on a connection that left the pool before the
  stream was pooled (for example after `CloseMember`) is no longer pooled on
  it; the send retries once on the pooled connection (#1202).
- transport: when a send's retry on a fresh connection finds a stream pooled
  on a connection that has just left the pool, it replaces that stream instead
  of failing the send as `identity_mismatch` (#1202).
- transport: a send that finds a pooled stream whose connection leaves the pool
  at that moment is no longer refused as `identity_mismatch` (#1202).
