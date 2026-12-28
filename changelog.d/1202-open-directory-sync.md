### Fixed

- Opening a `waldb` store syncs the shard directory before it cuts a damaged
  last segment, so the earlier removal of a higher segment is durable first
  (#1202).
