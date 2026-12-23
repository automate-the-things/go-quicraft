### Fixed

- A received snapshot is recovered even when a long save holds the replica's
  snapshotting slot past the receive's retry budget (#1202). The recovery
  stays owed on the engine's re-drive, without counting an attempt, and runs
  once the save ends, instead of leaving a replica that votes and can lead
  but applies nothing until a restart or a later snapshot. A recovery that
  finishes for an older snapshot leaves the recovery of a newer snapshot,
  adopted while the older one was restored, owed.
- A snapshot save fails with a `*SnapshotEncryptError` when a delegated
  encryptor seals a frame longer than 65,792 bytes (a full 64 KiB chunk plus
  256) (#1202), instead of recording a snapshot that can never be read. The
  limit is a fixed size, so a snapshot smaller than one chunk does not reveal
  an encryptor whose overhead exceeds 256 bytes.
