### Fixed

- A `waldb` store whose directory flush fails, also one that publishes the
  retired-replica registry or the compaction floors, now refuses every further
  write with `ErrDBPoisoned` as soon as that flush has failed (#1202).
  The same holds when such a flush, the publish of the registry or the creation
  of a shard's first segment ends by a panic or `runtime.Goexit`.
- The first failed sync of a `SaveState` batch over several shards stops the
  store at once, not after every other sync has returned, and a batch whose
  rollback did not finish no longer returns after `Close` and a reopen (#1202).
