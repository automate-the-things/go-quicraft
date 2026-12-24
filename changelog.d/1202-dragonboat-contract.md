### Fixed

- contrib/dragonboat: the shim's `NodeHost` keeps more of Dragonboat v4's
  contract (#1202). `Propose` and `SyncPropose` copy the command, so the
  caller may reuse its buffer once the call returns. `QueryRaftLog` returns
  committed entries only. A snapshot request with `Exported` set and no
  `ExportPath` returns `ErrDirNotExist`, and one that finds nothing new since
  the last snapshot is rejected instead of completing at index 0. A `Sync…`
  call whose shard `StopShard` stopped returns `ErrShardClosed`, a session
  registration ended by a stop reports `RequestTerminated`, and one the state
  machine refuses returns `ErrRejected` from `SyncGetSession`.
  `SyncRemoveData` needs a deadline, refuses a running replica with
  `ErrShardNotStopped`, and waits for a replica that is still stopping. Every
  request whose outcome is unknown reports `RequestTimeout`, also when its
  cause would map to `RequestAborted`; one that `StopShard` ended still
  reports `RequestTerminated`. README.md lists the differences that remain.
