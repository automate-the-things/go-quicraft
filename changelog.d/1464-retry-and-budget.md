### Fixed

- Log memory limits and byte-triggered snapshots close two more gaps
  (#1464): a leader's log-memory refusal taken on the commit-only path is sent
  before the hard state is written, so a slow or failed write no longer holds
  it back; and a shard limiter that released below 70 percent and then emptied
  limits the next oversized entry at once.
