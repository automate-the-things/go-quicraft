### Fixed

- A barrier that seals while a replica receives a snapshot no longer fails the
  shard or blocks the transfer until the unseal (#2020). A transfer that cannot
  be installed while sealed ends with `ErrSnapshotBarrierSealed` within about a
  second, and the leader sends the snapshot again. A snapshot the shard had
  already taken over is recorded and restored after the unseal, with no
  restart. Before, the shard could halt with `ErrShardFailed`.
