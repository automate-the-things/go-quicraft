### Fixed

- metrics: a sample for a shard without pre-bound metrics that overlaps `UnregisterShard` on the Prometheus collector can no longer recreate the shard's series after the teardown deleted them; the tombstone check and the series lookup are now one step with respect to the teardown (#1740).
