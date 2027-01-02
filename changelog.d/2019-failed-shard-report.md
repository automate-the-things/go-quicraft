### Changed

- **BREAKING**: a failed shard reports no leadership, as a paused one does
  (#2019). After a shard's failure latch had tripped, `Host.ShardInfo`,
  `Host.NodeHostInfo` and `Host.HealthCheck` still gave its last `LeaderID`,
  `IsLeader` and `Replicas`, and `Host.DiagRemotes` still rendered its remotes.
  They now report `LeaderID` 0, `IsLeader` false and no `Replicas`, and
  `DiagRemotes` answers `not leader`. `Health` is `ShardError` as before, and
  `Term`, `LastApplied` and `Nodes` keep their last values. `Host.DiagRaftState`
  returns the last snapshot the step worker published, which can come from a
  tick already in flight when the failure latch tripped. Until a snapshot has
  been published, it returns `(diagnostics warming up)`.
