### Added

- Snapshots start on stored log bytes (#1464): a shard whose log store holds
  `Config.SnapshotLogBytes` or more asks for a snapshot, checked when entries
  are applied and on every tick, so a shard that applies nothing new still
  gets the snapshot that frees its log. A byte-triggered snapshot that fails,
  or leaves the bytes at the trigger, is retried after a delay that doubles
  from one second up to one minute. With a shard limit set
  (`Config.MaxInMemLogSize`), compaction keeps `CompactionOverhead` entries or
  about a quarter of that limit in bytes, whichever is fewer, and never
  compacts past the snapshot index. When the host's stored log bytes pass
  half of `HostConfig.MaxTotalInMemLogSize`, the shard holding the most is
  asked first. Both limits are still off by default, and
  with them off nothing changes.
