### Fixed

- A snapshot recovery refused by a sealed barrier waits for the unseal (#2020).
  The refusal counted as one of the five recovery attempts, so a replica that
  had received an encrypted snapshot failed its shard when the barrier stayed
  sealed for a few seconds. The recovery is now retried without counting until
  the barrier is unsealed, with one log line and no `OnSnapshotRejected`. Every
  other refusal still counts, and the fifth still fails the shard. That includes
  a full disk, and a snapshot file lost or damaged during the wait, while the
  barrier is sealed.
