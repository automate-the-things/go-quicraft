### Fixed

- A failed sync in a `SaveState` batch over several shards now stops a `waldb`
  store before `SaveState` receives its result, so a write to another shard is
  refused from that moment (#1202).
- When the rollback of a failed batch ends by a panic or `runtime.Goexit`, the
  shards it had not reached no longer replay the batch's records after `Close`
  and a reopen (#1202).
- The rollback of a failed batch that spans several segments now empties them
  durably from the highest to the lowest before it removes any, so a crash or an
  interrupted rollback no longer leaves a hole in the log (#1202).
