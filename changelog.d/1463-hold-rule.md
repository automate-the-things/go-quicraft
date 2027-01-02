### Changed

- A replica with evidence that it lost log entries it acknowledged is held
  (#1463): it grants no pre-vote, vote or transfer vote, starts no campaign,
  refuses `TimeoutNow` and never becomes candidate or leader, while it still
  takes appends, heartbeats and snapshots from its leader. A replica is held
  when its saved commit index is above its recovered log (saved while the
  shard starts, before the Raft peer), when a heartbeat commits past its last
  index, and when its log ends at or below index 1 and it meets a candidate
  with a longer log or, after its first two election timeouts, a leader it
  did not vote for. The hold is saved before the hard state of the update
  that carries it, and no answer that depends on it leaves before both are
  durable. A replica that must be held does not start, and its shard fails
  while running, on a log store without `logdb.LogHoldStore`.
