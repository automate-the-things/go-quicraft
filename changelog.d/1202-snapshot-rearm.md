### Fixed

- A received snapshot is recovered even when a long save holds the replica's
  snapshotting slot past the receive's retry budget (#1202). The recovery
  stays owed on the engine's re-drive, without counting an attempt, and runs
  once the save ends, instead of leaving a replica that votes and can lead
  but applies nothing until a restart or a later snapshot.
- A snapshot save fails with a `*SnapshotEncryptError` when a delegated
  encryptor seals a frame more than 256 bytes longer than its plaintext
  chunk (#1202), instead of recording a snapshot that can never be read.
