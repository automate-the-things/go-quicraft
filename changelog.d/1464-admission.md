### Changed

- A set log memory limit now counts the bytes the log store holds as well
  as the unapplied entries (#1464): `Config.MaxInMemLogSize` counts the
  shard's stored entries, `HostConfig.MaxTotalInMemLogSize` the host's. A
  host with a limit set may therefore refuse proposals where it did not
  before. Both limits stay off by default.
- Membership changes are no longer refused at the host limit, so a replica
  can be added or removed on a full host.
- The leader refuses a forwarded proposal when its shard or host is full
  (a membership change in the batch still passes), and steps no forwarded
  proposal while a recovery owns the state machine; the forwarding caller's
  request ends at its deadline with `ErrTimeout`. A full leader also tells
  the forwarding replica, which, when its shard has a limit, refuses its
  next proposals at once with `*BusyError` until two election timeouts pass
  without a refusal.
- A shard's limiter now ticks on every replica and while quiesced, so a
  snapshot that frees a full shard's log ends its refusals.
- A shard whose counted bytes are zero always passes its own limit with one
  entry, however large; a host at its limit still refuses it with
  `ErrSystemBusy`. A shard limit below two maximum frames (32 MiB) is logged
  once at start.
- A follower's size report is kept for two report intervals, and a new
  leader keeps the size of the entries it still holds.
