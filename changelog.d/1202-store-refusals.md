### Fixed

- logdb/waldb: a metrics collector that panics or ends its goroutine no
  longer leaves a batch or a segment rotation half applied, nor a write that
  is durable but not reported by the store; latencies and byte counts are
  reported only after the write is committed or rolled back (#1202).
- logdb/waldb: an open whose purge of retired replicas stops the store now
  fails with `ErrDBPoisoned`. It removes the empty segment it created,
  except in a WAL shard whose unlinks were not proven durable: there the
  segment stays, so the next open writes above every unlinked segment (#1202).
- logdb/waldb: an open whose metrics collector or file system panics or ends
  its goroutine, including during the purge of retired replicas, no longer
  leaves the directory or a WAL shard locked, so a second open in the same
  process succeeds (#1202).
- logdb/waldb: `Compact` raises the epoch floor after a directory sync that
  succeeds on retry; before, the floor stayed low, so encryption keys of old
  data were kept longer than needed (#1202).
- A snapshot import whose compaction stopped the log store now logs that the
  host must be restarted (#1202).
