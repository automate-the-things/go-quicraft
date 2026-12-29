### Fixed

- A paused replica, and one held on a log write the sealed barrier refused,
  report no leader, no follower progress in `ShardInfo.Replicas` and
  `not leader` from `DiagRemotes` (#1202). A held replica is not reported
  healthy.
- `NodeHostInfo` logs a failed log store listing at WARN; `LogInfo` is nil
  then, as documented (#1202).
- `RequestLeaderTransfer` on a failed shard returns `ErrShardFailed`. Before,
  a failed leader returned nil for a transfer that never ran, or
  `ErrSystemBusy` once its message queue was full (#1202).
- A snapshot export on a replica that has applied nothing fails with a
  `*SnapshotFailedError`; its cause is an engine error that is not exported. A
  request without an export still completes at index 0 (#1202).
- `errors.Is(err, ErrSnapshotSizeMismatch)` matches a
  `*SnapshotSizeMismatchError` (#1202).
- The pending proposal sweep restarts after an abnormal exit, as the key
  rotation loop does, so expired proposals keep timing out (#1202).
- Import log floor and rewritten-membership warnings go to the host's logger
  (#1202).
