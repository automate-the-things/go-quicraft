### Fixed

- host: the rollback of a failed membership add takes back only the address its
  own proposal registered, and only in the run of the shard that registered it
  (#1202). A late rollback no longer removes or replaces an address that a later
  proposal, a restarted shard or a committed change registered, including a
  change that has committed and not yet applied.
- host: a membership add that races `StopShard` registers no address once the
  shard is stopped, and `StopShard` now also removes the addresses of adds that
  had not committed.
