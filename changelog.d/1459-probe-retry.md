### Fixed

- An acknowledgement at the index an empty probe after a snapshot checks no
  longer ends the snapshot retry (#1459): the snapshot's own acknowledgement,
  delayed, carries the same index. It moves the peer's match and leaves the
  retry countdown running; at its end the leader sends one more probe, not
  the snapshot, and an acknowledgement at or above the checked index then
  ends the retry. An idle follower that holds the snapshot is sent it once.
  Without such an acknowledgement the snapshot is sent again, as before, and
  a probe with entries keeps the old rule.
