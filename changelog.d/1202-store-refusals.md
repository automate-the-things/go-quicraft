### Fixed

- logdb/waldb: a metrics collector that panics or ends its goroutine no
  longer leaves a batch or a segment rotation half applied; latencies are
  reported only after the operation is settled (#1202).
- logdb/waldb: an open whose purge of retired replicas stops the store now
  closes it and fails with `ErrDBPoisoned` (#1202).
- logdb/waldb: `Compact` raises the epoch floor after a directory sync that
  succeeds on retry (#1202).
- A snapshot import whose compaction stopped the log store now logs that the
  host must be restarted (#1202).
