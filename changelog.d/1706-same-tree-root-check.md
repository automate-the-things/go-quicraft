### Fixed

- host: `Host.RelocateReplica` refuses with `ErrInvalidOperation` to change a
  recorded `DataDir` from the `snapshots` directory of the `NodeHostDir` to
  `""`, or the reverse. Both name the same snapshot tree, so removing the old
  directory after the call would have removed the replica's live data (#1706).
