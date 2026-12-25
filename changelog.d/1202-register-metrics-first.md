### Fixed

- host: `StartShard` calls the metrics collector's `RegisterShard` before the engine holds the shard, so a collector no longer receives a sample from the engine for a shard before its registration. This covers engine samples only: the transport counts a received message under the shard ID it names, registered or not. A start whose shard is stopped, or whose host is closed, while `RegisterShard` runs now returns `ErrClosed` without running the shard, and `UnregisterShard` is called once; a start stopped before the registration makes neither call (#1202).
