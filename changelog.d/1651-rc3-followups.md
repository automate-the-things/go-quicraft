### Fixed

- A shard resumed after a pause drops a leadership-transfer request it had
  deferred before the pause, so its first tick after resume no longer starts
  an election against a leader that is still active (#1651).
- After a snapshot, a duplicate acknowledgement of the snapshot no longer
  settles the follow-up probe before it is sent; the peer stays in probe
  with the retry owed until that probe is sent and answered (#1651).
- The CRL early-check test hook belongs to one revocation checker, so a
  reload of another checker never runs it (#1651).
