### Changed

- A set log memory limit now counts the bytes the log store holds as well
  as the unapplied entries (#1464): `Config.MaxInMemLogSize` counts the
  shard's stored entries, `HostConfig.MaxTotalInMemLogSize` the host's. A
  host with a limit set may therefore refuse proposals where it did not
  before. Both limits stay off by default.
- Membership changes are no longer refused at the host limit, so a replica
  can be added or removed on a full host.
- The leader refuses a forwarded proposal when its shard or host is full,
  and steps no forwarded proposal while a recovery owns the state machine;
  the forwarding caller's request ends at its deadline.
- A shard whose counted bytes are zero always admits one entry, however
  large. A shard limit below two maximum frames (32 MiB) is logged once at
  start.
- A follower's size report is kept for two report intervals, and a new
  leader keeps the size of the entries it still holds.
