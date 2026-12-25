### Fixed

- The barrier refuses to rotate past the largest epoch (#1659). `Rotate` returns
  `ErrInvalidSealedEpoch` (wrapped) when the epoch is already `math.MaxUint64`,
  before a key is derived or any state is persisted; the barrier keeps its
  current epoch. The rotation `Unseal` runs for a loaded epoch is refused the
  same way, but `Unseal` itself succeeds: it logs the error, and the barrier
  then refuses to encrypt and still decrypts.
