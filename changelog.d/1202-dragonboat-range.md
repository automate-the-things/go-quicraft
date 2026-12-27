### Fixed

- contrib/dragonboat: the log range an out-of-range `QueryRaftLog` reports
  is half-open, like the range of a completed query: its `LastIndex` is one
  past the newest retained entry. The range is what can be read: one query
  over it is capped in entry count and by its `maxSize`, so a caller reads
  the rest by continuing from the completed result's exclusive `LastIndex`
  (#1202). A log that never held an entry reports the zero range.
- contrib/dragonboat: a start the host refuses because `RemoveData` retired
  the replica ID (`quicraft.ErrReplicaRetired`) is reported as
  `ErrReplicaRemoved`, also when the shim's own removal marker is missing;
  the native error stays reachable with `errors.Is` and `errors.As` (#1202).
- contrib/dragonboat/raftio: the `SnapshotCompacted` comment says what the
  host does: it fires after each snapshot written, right after
  `SnapshotCreated` and with the same payload (#1202).
