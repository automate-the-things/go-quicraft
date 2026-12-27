### Added

- `seal.BarrierConfig.VerifiedEpochHook`, a `func(epoch uint64) error`, is
  called with the new epoch once after every finished rotation, one the host
  starts included, when the new sealed state is durable and the new epoch is
  active (#1659). `Initialize`, `Unseal` (the rotation it makes at a restart
  included), `SetSealedRootKey` and `PurgeEpochsBefore` never call it. Raise
  the record behind `BarrierConfig.MinEpoch` from this hook. It runs with the
  barrier's write lock held and must not call the barrier. Return nil only when
  the record is durable; an error does not undo the rotation, and `Rotate`
  returns it together with the new epoch. When the counter or nonce tracker
  panics after the epoch is committed, the hook is still called once and the
  panic continues unchanged.
- `seal.ErrLiveReloadKeyChange`: `SetSealedRootKey` refused a blob on an
  unsealed barrier. Seal, load, then `Unseal`.
- `seal.ErrEpochExhausted`: `Rotate` at epoch `math.MaxUint64`, which has no
  next epoch.

### Changed

- `SetSealedRootKey` on an unsealed barrier checks the blob's `StateMAC` under
  the loaded root key first. A blob that does not verify, or that changes
  `Epoch`, `Salt` or `HKDFVersion`, is refused with `ErrLiveReloadKeyChange`
  and changes nothing; it was adopted before.
- `Rotate` at epoch `math.MaxUint64` returns `ErrEpochExhausted` in place of
  `ErrInvalidSealedEpoch`, which now names only the epoch of a loaded blob.
- `SetSealedRootKey`'s in-process rollback floor is the highest epoch a root key
  has verified in this process, no longer the epoch last loaded: an epoch loaded
  into a sealed barrier and not yet verified no longer refuses a lower one.
- A verified live reload below the barrier's claimed `LoadGeneration` keeps the
  claimed generation in the retained blob, which is persisted before it is
  adopted.
