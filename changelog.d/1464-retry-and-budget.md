### Fixed

- Log memory limits and byte-triggered snapshots close three more gaps
  (#1464): a retry that compacts against a recorded snapshot with no stored
  path verifies the snapshot directory recovery would use, and only a witness
  replica skips that check; a leader's log-memory refusal taken on the
  commit-only path is sent before the hard state is written, so a slow or
  failed write no longer holds it back; and a follower's limiter that released
  below 70 percent and then emptied limits the next oversized entry at once.
