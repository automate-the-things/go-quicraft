### Fixed

- Log recovery (#1202): a replica whose log is compacted past its recorded
  snapshot, or compacted with no snapshot recorded, no longer starts on an
  empty state machine. A WAL repair that cuts the snapshot record while the
  durable compaction floor survives leaves this shape. `StartShard` now fails
  with a `*HostInitError` that wraps `logdb.ErrLogGapDetected`; restore the
  replica from a backup or an exported snapshot, or replace it with a new
  replica.
