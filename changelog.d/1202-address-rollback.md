### Fixed

- host: the rollback of a failed membership add takes back only the address its
  own proposal registered, and only in the run of the shard that registered it
  (#1202). A late rollback no longer removes or replaces an address that a later
  proposal, a restarted shard or a committed change registered, including a
  change that has committed and not yet applied. When the failed add had
  replaced the address of an earlier add that is still pending, that address
  is registered again.
- host: a membership add that races `StopShard` registers no address once the
  shard is stopped, and `StopShard` now also removes the addresses of adds that
  had not committed.
- host: the connection to a removed member is closed also when an add of that
  member fails between the commit of the removal and its apply (#1202).
- host: the rollback of a failed membership add no longer replaces a member's
  committed address with the address of an earlier add that is still pending
  (#1202).
- host: a `StartShard` that overlaps `Host.Close` or `Drain` no longer loads the
  shard into the engine when the host began to close while the metrics
  collector's `RegisterShard` ran (#1202). It stops the shard and returns
  `ErrClosed`.
