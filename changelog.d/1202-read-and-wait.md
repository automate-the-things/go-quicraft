### Fixed

- host: `SyncRead`, `SyncReadBuf` and `SyncGetShardMembership` now answer
  from the shard incarnation the read index was confirmed on. A shard restarted
  between confirmation and lookup returns the stopped-shard error instead of
  reading the later incarnation (#1202).
- host: `RequestState.Result`, `RequestState.Wait` and the synchronous read,
  snapshot and membership waits return a result already delivered instead of
  reporting a timeout or a cancelled context that ended at the same moment.
- host: when the first read of a ReadIndex batch expires, its caller gets
  `ErrTimeout` while later reads of the same batch keep waiting for the
  confirmation; reads with no deadline still end when nothing can answer them.
- host: a config change refused because the proposal queue is full now counts
  in `proposals_dropped`.
- host: `Close` unregisters each still-running shard from the metrics
  collector once, after engine and transport have stopped.
