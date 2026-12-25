### Fixed

- Documentation (#1740). The seal-barrier guide's first-boot example records
  the barrier's first epoch before the host starts, its rotation wrapper is
  one variable that every option shares, and the guide, the threat model and
  the `MaxRetainedEpochs` comment say that a saved snapshot purges the epochs
  no retained data needs even when `MaxRetainedEpochs` is 0. The
  `BootstrapEntryMissingError` comment says to replace a damaged replica with
  a new replica ID and key instead of restoring its directory from a backup.
  The Dragonboat adapter's README names the snapshot options it refuses, the
  wait and result of `StartConcurrentReplica`, and the queue-size settings it
  ignores. The API references list missing errors, methods and constants of the
  barrier, the log reader, the disk monitor, message origin and leader transfer.
