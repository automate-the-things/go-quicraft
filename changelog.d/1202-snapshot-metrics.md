### Fixed

- Snapshot counters count what happened (#1202). An inbound snapshot
  transfer that ends before every declared chunk arrived is now counted in
  `IncSnapshotsRejected` (`shutdown` when the transport is stopping,
  `malformed` when the header declared no chunks, `io_error` otherwise), as
  well as firing `OnSnapshotRejected`. A complete transfer the host fails to
  store is counted as `io_error` and logged, without the event. A snapshot
  save that found nothing new to write is no longer counted by
  `IncSnapshot`.
- The help text and doc comments of the commit and apply metrics describe
  the value observed: `quicraft_raft_commit_batch_size` is the number of
  shard updates in one commit-worker save, not a number of log entries;
  `quicraft_raft_commit_latency_seconds` is the time from the step worker's
  hand-off to the end of the durable local log save, on every replica,
  without proposal queueing or the quorum wait; and
  `quicraft_raft_apply_latency_seconds` is the time spent in the state
  machine's apply calls, without the wait in the apply queue. Names, labels
  and buckets are unchanged.
