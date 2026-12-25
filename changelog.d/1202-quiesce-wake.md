### Fixed

- An idle shard leaves quiesce when it should (#1202). A role change, and a
  leader that becomes unknown or another one, ends quiesce and restarts the
  idle count, so a quiesced leader that steps down for lack of a quorum
  campaigns after the normal election timeout instead of 30 of them. A
  proposal or a read at a follower wakes it before it is forwarded. A leader
  entering quiesce sends one round of heartbeats, so with `HeartbeatRTT`
  above 1 its first quorum check sees the peers that are alive and it no
  longer steps down from a healthy idle shard. A new term ends quiesce too,
  even under the same leader, so a follower never keeps the quiesced clock
  of an earlier term.
