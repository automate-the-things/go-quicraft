### Fixed

- contrib/dragonboat: `SyncPropose`, `Propose`, `ProposeSession` and `SyncCloseSession` return `ErrInvalidSession` for a nil or zero session instead of panicking (#1202).
- contrib/dragonboat: a replica with `SnapshotEntries` 1 and `DisableAutoCompactions` starts; the configuration was refused for its compaction overhead (#1202).
