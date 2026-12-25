### Added

- Log memory limit settings (#1464): `config.NoLimit` (`math.MaxUint64`)
  removes `Config.MaxInMemLogSize` or `HostConfig.MaxTotalInMemLogSize`
  without creating a rate limiter, while 0 still selects the default (off).
  New `Config.SnapshotLogBytes` defaults to half of a set `MaxInMemLogSize`,
  and to 0 otherwise, which turns off the shard's own byte trigger. A set
  `HostConfig.MaxTotalInMemLogSize` also triggers snapshots: at half of it,
  the shard that holds the most log is asked for one. A set limit has no
  minimum.
  `Config.Validate` refuses a `SnapshotLogBytes` at or above a set
  `MaxInMemLogSize` (neither 0 nor `NoLimit`); `SnapshotLogBytes = NoLimit`
  keeps a shard out of both byte triggers.
