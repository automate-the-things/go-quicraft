### Fixed

- logdb/waldb: replaced log entries stay replaced after compaction and a
  restart (#1202).
- logdb/waldb: a failed directory flush after segments are deleted (a
  compaction, the reclaim after `RemoveNodeData`, the purge of removed
  replicas at open) stops the store until the process restarts, since a later
  flush that succeeds does not prove the unlinks durable. `RemoveNodeData`
  still returns nil then; the next write reports `ErrDBPoisoned` (#1202).
