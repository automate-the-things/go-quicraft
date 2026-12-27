### Fixed

- logdb/waldb: a metrics collector that panics or ends its goroutine no
  longer leaves a batch or a segment rotation half applied, nor a write that
  is durable but not reported by the store; latencies and byte counts are
  reported only after the write is committed or rolled back (#1202).
- logdb/waldb: an open whose purge of retired replicas stops the store now
  fails with `ErrDBPoisoned`. It removes the empty segment it created,
  except in a WAL shard whose unlinks were not proven durable: there the
  segment stays, so the next open writes above every unlinked segment (#1202).
- logdb/waldb: an open that a panic or an ended goroutine stops while it
  recovers its shards or purges retired replicas, in the metrics collector or
  in one call of the file system, no longer leaves the directory or a WAL
  shard locked, so a second open in the same process succeeds (#1202).
- logdb/waldb: `Compact` raises the epoch floor after a directory sync that
  succeeds on retry; before, the floor stayed low, so encryption keys of old
  data were kept longer than needed (#1202).
- A snapshot import whose compaction stopped the log store now logs that the
  host must be restarted (#1202).
