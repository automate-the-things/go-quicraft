### Added

- The log stores report how many bytes of log entries they hold in memory
  (#1464): waldb and memdb implement the new optional `logdb.LogMemoryReporter`
  (`LogMemory(shardID, replicaID)` and `TotalLogMemory()`), each entry counted
  as its `proto.Entry` size. `ShardInfo.LogMemory` carries the figure for the
  local replica, and the Prometheus collector exports the host total as the
  `quicraft_logdb_memory_bytes` gauge. A custom store
  that does not implement the interface gets no byte-triggered snapshots.
