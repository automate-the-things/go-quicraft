### Added

- test: `RelocateReplica` of a replica with a pending `RemoveData` is refused,
  leaves both of the replica's records and the pending removal as they were,
  and succeeds once the removal is no longer pending. Test-only: no behaviour
  changes. (#1706)
