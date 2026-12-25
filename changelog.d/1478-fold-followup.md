### Fixed

- The membership fold follows one rule on every path outside the commit path
  (#1478): the heartbeat retry, the requested tick and the campaign resolver
  fold no further than the index already delivered to the commit path while a
  committed batch is in flight, and fold to the commit index when nothing is in
  flight. The batch folds its own configuration changes when it is committed.
  While a batch is in flight the campaign resolver checks the committed entries
  above it read-only for a configuration fault, stores one it finds, and refuses
  the campaign until the batch ends. A batch the engine drops before the commit
  path (a failed save, an unload, a shutdown, a sealed barrier) clears the
  in-flight state, so the fold is not held back by a commit that never comes.
  The fold-read failure flag is cleared only when the fold reaches the commit
  index, not when it reaches this lower limit.
