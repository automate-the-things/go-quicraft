### Fixed

- host: `ExportSnapshot` returns `ErrSnapshotNotFound`, as documented, when the shard has no recorded snapshot, instead of the log store's internal no-snapshot error (#1740).
- metrics: `UnregisterShard` on the Prometheus collector removes every series labelled with the shard, including the `quicraft_security_*` counters and the per-message counters, and a late sample for the stopped shard no longer recreates them (#1740).
- state machines: every message the adapter logs goes to the logger set with `WithLogger`, and to the process `slog` default only when none is set (#1740).
