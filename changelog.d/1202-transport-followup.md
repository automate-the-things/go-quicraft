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
