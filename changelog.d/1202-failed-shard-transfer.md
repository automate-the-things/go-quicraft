### Fixed

- Host (#1202): `RequestLeaderTransfer` on a failed shard returns
  `ErrShardFailed` instead of the retryable `ErrSystemBusy`.
