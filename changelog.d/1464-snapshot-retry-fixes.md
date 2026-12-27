### Fixed

- Snapshots by stored log bytes free the log in the cases they missed (#1464):
  a log removal that failed after a snapshot is retried against that snapshot
  with nothing new applied; a restarted shard whose state machine keeps its
  own data on disk is snapshotted though no snapshot exists at its recovered
  index; compaction keeps the newest entries by their real bytes, so a few
  large entries can no longer keep the log above its limit; with only a host
  limit set, a host-triggered snapshot frees enough to bring the host below
  its trigger, and is retried when it does not; and a state machine whose
  save panics or calls `runtime.Goexit` is backed off like one that fails.
