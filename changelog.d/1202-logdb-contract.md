### Fixed

- Log store contract (#1202): the host starts a shard on an application log
  store that wraps `logdb.ErrNoSnapshot` or `logdb.ErrNoState`; recovery
  compared them with `!=`. memdb's `RemoveEntriesTo` on a node it has not seen
  records the compaction floor, and its `IterateEntries` answers `low` 0 on such
  a node with `ErrCompacted`, both as waldb does. The `LogDB` comments and
  docs/log-storage/api.md state the rules a store follows (durability, overwrite,
  the compaction floor, `ListNodeInfo`, size refusals, the errors each method
  returns), and shared tests run the overwrite, compaction floor, snapshot,
  listing and retirement rules against both stores.
