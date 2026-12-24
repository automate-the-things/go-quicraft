### Fixed

- logdb/waldb: replaced log entries stay replaced after compaction and a
  restart (#1202).
- logdb/waldb: a failed directory flush after a compaction stops the store,
  since a later flush that succeeds does not prove the unlinks durable
  (#1202).
