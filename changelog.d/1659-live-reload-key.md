### Fixed

- The barrier refuses to rotate past the largest epoch (#1659). `Rotate`, and
  the rotation `Unseal` runs for a loaded epoch, return `ErrInvalidSealedEpoch`
  (wrapped) when the epoch is already `math.MaxUint64`, before a key is derived
  or any state is persisted; the barrier keeps its current epoch.
