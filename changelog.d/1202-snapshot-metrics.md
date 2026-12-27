### Fixed

- Snapshot counters count what happened (#1202). An inbound snapshot
  transfer that ends before every declared chunk arrived is now counted in
  `IncSnapshotsRejected` (`shutdown` when the transport is stopping,
  `malformed` when the header declared no chunks, `io_error` otherwise), as
  well as firing `OnSnapshotRejected`. A stream read cut short by a stop of
  the transport counts as `shutdown`, not `io_error`. A complete transfer
  whose snapshot handler returns an error (a refused chunk set; a refusal for
  a paused or stopped shard, a sender that is not a member, an identity
  mismatch or a superseded install; or a recovery that could not be queued
  after the snapshot was recorded) is counted as `io_error` and logged,
  without the event. A snapshot save that found nothing new to write is no
  longer counted by `IncSnapshot`.
- The help text and doc comments of the commit and apply metrics describe
  the value observed: `quicraft_raft_commit_batch_size` is the number of
  shard updates in one commit-worker save, not a number of log entries;
  `quicraft_raft_commit_latency_seconds` is the time from the step worker's
  hand-off of a shard update to the end of the commit worker's save of its
  batch to the log store, retries included, on every replica, without
  proposal queueing or the quorum wait (how durable that save is depends on
  the log store); and `quicraft_raft_apply_latency_seconds` is the time spent
  in the state machine's apply calls, without the wait in the apply queue.
  Names, labels and buckets are unchanged.
