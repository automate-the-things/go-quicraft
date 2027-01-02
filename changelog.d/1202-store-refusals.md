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
- logdb/waldb: a failed directory flush after segment deletions, or for a new
  segment, stops the store before anything is logged, so a log handler that
  blocks, panics or ends its goroutine cannot keep the store writable (#1202).
- logdb/waldb: a log handler that panics or ends its goroutine while a segment
  is created no longer leaves the segment's file open (#1202).
- logdb/waldb: `RemoveNodeData`, and the purge of retired replicas at open,
  flush the directory only after a segment removal, also one that reported an
  error; before, a failed flush stopped the store although nothing had been
  removed (#1202).
- logdb/waldb: when the epoch floor could not be recomputed after a deletion,
  the next compaction does it even if it deletes nothing; before, the floor of
  an idle shard stayed low and old encryption keys were kept (#1202).
- logdb: a snapshot at or below the stored index is refused with
  `ErrSnapshotOutOfDate` by `SaveSnapshot` and ignored by `SaveState` also
  when its compression is unknown (#1202).
- logdb/waldb: the fsync latency reported for closing a segment is that of the
  sync alone, and a close that fails before the sync reports none (#1202).
- logdb/waldb: a write or its rollback that a panic or an ended goroutine stops,
  for example in a log handler or a disk monitor callback, now stops the store
  with `ErrDBPoisoned` and keeps the encryption epochs of its records; before,
  the store took later writes above records that were not committed (#1202).
- logdb/waldb: a segment collection that ends before it removed anything no
  longer leaves a directory flush for the next one, whose failure would have
  stopped the store (#1202).
- A snapshot import whose compaction stopped the log store now logs that the
  host must be restarted (#1202).
