### Added

- Log memory limit settings (#1464): `config.NoLimit` (`math.MaxUint64`)
  removes `Config.MaxInMemLogSize` or `HostConfig.MaxTotalInMemLogSize`
  without creating a rate limiter, while 0 still selects the default (off).
  New `Config.SnapshotLogBytes` defaults to half a set per-shard limit and to
  0 (off) otherwise; nothing reads it yet. A set limit has no minimum.
  `Config.Validate` refuses a `SnapshotLogBytes` at or above a set
  `MaxInMemLogSize` (neither 0 nor `NoLimit`); `SnapshotLogBytes = NoLimit`
  turns the byte trigger off.
