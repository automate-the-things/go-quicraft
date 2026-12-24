### Fixed

- host: `StartShard` calls the metrics collector's `RegisterShard` before the engine holds the shard, so a collector no longer receives a sample of a shard before its registration. A start that is stopped, or loses to `Host.Close`, after the registration calls `UnregisterShard` once; a start stopped before it makes neither call (#1202).
