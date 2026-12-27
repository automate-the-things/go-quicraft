### Fixed

- A replica records as leader only a replica it has heard from in its current
  term (#1202). The install the host injects after receiving a snapshot
  carries no term: it installs the snapshot, resets the election timer and
  answers the sender, but no longer names the sender as leader when no leader
  is known, and steps a candidate or pre-candidate down at its own term with no
  leader. The next `Replicate` or `Heartbeat` of the current term records the
  leader. A follower that skips an election because its own last log term
  cannot be read now forgets the leader when its election timer expires, like
  every other replica that does not campaign, so it answers a higher-term
  `RequestVote` instead of dropping it.
