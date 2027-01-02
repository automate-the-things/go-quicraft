### Fixed

- host: a repeated snapshot that did not reach the shard is reported as a
  failed receive (#1202). A replica that already holds the snapshot gives the
  recorded one to raft again; when raft's queue refused every attempt, the
  receiving host still reported the snapshot as received. The receive now
  fails with `deliver_install` and `ErrSystemBusy`, as it does for a first
  delivery: the host logs `snapshot handler failed`, counts the transfer in
  `IncSnapshotsRejected` as `io_error`, and no longer calls
  `OnSnapshotReceived` or `IncSnapshotsReceived` for it. The leader sends the
  snapshot again when its wait for the acknowledgement ends, as before. The
  recovery of a replica behind the snapshot is still requested, and when that
  fails too the error names both causes.
