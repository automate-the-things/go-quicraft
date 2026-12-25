### Fixed

- host: `SyncRead`, `SyncReadBuf` and `SyncGetShardMembership` now answer
  from the shard incarnation the read index was confirmed on. A shard restarted
  between confirmation and lookup returns the stopped-shard error instead of
  reading the later incarnation (#1202).
- host: `RequestState.Result`, `RequestState.Wait` and the snapshot and
  membership waits return a result already delivered instead of reporting a
  timeout or a cancelled context that ended at the same moment. The
  synchronous reads likewise return a refusal already delivered; when the
  read index is confirmed but the context has ended, `SyncRead` and
  `SyncReadBuf` report the context's error and do not start the lookup.
- host: when the first read of a ReadIndex batch expires while it waits, or
  has left the pending reads (expired, or failed by a leader change) before
  the batch is formed, its caller keeps that answer while later reads of the
  same batch keep waiting for the confirmation. A read with no deadline ends
  with the batch's confirmation or failure, a leader change or `Close`.
- host: a config change refused because the proposal queue is full now counts
  in `proposals_dropped`.
- host: `Close` unregisters each still-running shard from the metrics
  collector once, after engine and transport have stopped. `Close` does not
  wait for a `StartShard` that is still inside the collector's
  `RegisterShard`; that start unregisters the shard once `RegisterShard` ends.
