### Fixed

- The barrier refuses to rotate past the largest epoch (#1659). `Rotate` returns
  `ErrEpochExhausted` (wrapped) when the epoch is already `math.MaxUint64`,
  before a key is derived or any state is persisted; the barrier keeps its
  current epoch. The rotation `Unseal` runs for a loaded epoch is refused the
  same way, but `Unseal` itself succeeds: it logs the error, and the barrier
  then refuses to encrypt and still decrypts.
- A live reload of a verified blob below the barrier's claimed `LoadGeneration`
  is written through the `StatePersister`, with the claimed generation, before
  it is adopted (#1659). When the write fails, `SetSealedRootKey` returns
  `*StatePersistError` and the barrier is unchanged. A superseded barrier
  refuses such a blob with `*SupersededError` and writes nothing.
- `Unseal` claims a `LoadGeneration` above the highest one the barrier has held,
  also after an older blob was loaded into it while sealed (#1659). With a
  `StatePersister`, the largest generation has no successor: `Unseal` returns
  `ErrInvalidSealedKey` (wrapped), writes nothing and the barrier stays sealed.
- The rollback floor rises together with the epoch in `Rotate`, before the
  invocation counter and the nonce tracker are reset (#1659).
- A `StateMAC` that is not 32 bytes long is refused like a missing one, by
  `Unseal` and by a live reload (#1659).
- An unsealed barrier refuses a blob without a `StateMAC` before it opens its
  root key, and a blob with another `HKDFVersion` with an error that matches
  `ErrLiveReloadKeyChange` as well as `ErrUnsupportedHKDFVersion` (#1659).
