### Fixed

- sm: `CachedDiskStateMachine` caches one entry per key and batch, the last one
  that took effect. With the same key twice in one batch, a `Lookup` during
  `Update` could return the first value from the cache although the store
  already held the second (#1202).
