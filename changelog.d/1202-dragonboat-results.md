### Fixed

- contrib/dragonboat: a request whose outcome is unknown
  (`quicraft.MaybeApplied`, for example a proposal whose leader was lost after
  it was accepted) reports `RequestTimeout`, not `RequestDropped`: `Dropped()`
  promises nothing was submitted, and a retry without a session could apply
  the command twice (#1202).
- contrib/dragonboat: a config change refused as stale or by the membership
  rules, and a session registration the state machine refuses, report
  `RequestRejected` instead of `RequestAborted` (#1202).
- contrib/dragonboat: `quicraft.ErrTransferInProgress` reports
  `RequestDropped` and is translated to `ErrShardNotReady`, so `IsTempError`
  is true for it (#1202).
- contrib/dragonboat: a proposal, read or config change in flight when
  `StopShard` stops its shard reports `RequestTerminated`; a snapshot request
  keeps `RequestAborted` (#1202).
- contrib/dragonboat: `Config.WaitReady` returns as soon as the host is closed
  or the shard is stopped, instead of polling for 30 seconds (#1202).
- contrib/dragonboat: `StartReplica`, `StartConcurrentReplica` and
  `StartOnDiskReplica` refuse a nil create function with
  `ErrInvalidShardSettings` instead of panicking (#1202).
- contrib/dragonboat: the comments and README say that `SnapshotEntries` 0
  leaves the byte-based snapshot triggers on, that `NewNodeHost` never builds
  an in-memory log or skips the transport, and that external snapshot files
  are refused with `ErrSnapshotFilesNotSupported` (#1202).
