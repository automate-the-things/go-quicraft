### Fixed

- test/proposer: `Try` and `ToLeader` no longer propose a command again after an
  `ErrTransferInProgress` that `quicraft.MaybeApplied` reports as possibly
  applied. Such an error is not the refusal of a leader, and it now reaches the
  caller (#1904).
