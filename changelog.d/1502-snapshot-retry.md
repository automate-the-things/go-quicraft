### Fixed

- A follower installs a snapshot at its last log index when the term of
  that entry cannot be read (#1502).
- A leader whose follower refused a snapshot, and then left the probe that
  followed it unanswered, sends the latest snapshot again (#1502).
- A config change the leader refuses in a proposal batch releases its
  binding (`WithBoundConfigChangeIndex`) before any log line is written, so
  a panic at that line can no longer leave the binding held (#1468). In a
  batch holding a change that fails membership validation, only that change
  is refused; the rest of the batch is appended as before.
