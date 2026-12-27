### Fixed

- Snapshots by stored log bytes are safer and cheaper (#1464): compaction
  reads the entries it keeps from the newest end in batches bounded by its
  byte budget, and reads none when the budget is zero, instead of copying the
  whole suffix it is about to free; a retry that compacts against the recorded
  snapshot first verifies that snapshot's artifact as recovery does, and when
  it does not verify removes nothing and backs off; the backoff is logged
  after its record is made, off the snapshot worker, so a log handler that
  panics or calls `runtime.Goexit` cannot hold the shard's snapshot slots or
  stop the process; and the outcome of an unloaded replica's save no longer
  removes the backoff of the shard's next incarnation.
