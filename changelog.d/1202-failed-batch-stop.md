### Fixed

- A failed sync in a `SaveState` batch over several shards now stops a `waldb`
  store before `SaveState` receives its result, so a write to another shard is
  refused from that moment (#1202).
- When the rollback of a failed batch ends by a panic or `runtime.Goexit`, the
  shards it had not reached no longer replay the batch's records after `Close`
  and a reopen (#1202).
