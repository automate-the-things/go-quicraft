### Added

- `seal.BarrierConfig.VerifiedEpochHook` reports each epoch a root key has
  verified: the active epoch after a successful `Unseal` whose `StateMAC` the
  root key authenticated, and the new epoch after a `Rotate` the
  `StatePersister` made durable (#1659). It is called once per epoch, in
  increasing order, with the barrier's write lock held. Raise the record
  behind `BarrierConfig.MinEpoch` from this hook, not from the
  `StatePersister`: a failed `Unseal` still writes its backoff counters
  through the persister with the blob's `Epoch` as loaded, which no root key
  has checked, so a blob whose `Epoch` was edited upward would lift the floor.
  A no-encryption unseal reports nothing. "Verified" is not "ours": another
  barrier sharing the `DeploymentID` and wrapping credential (a second cluster
  from the same passphrase or HSM key, a copied backup of a retired
  deployment) unseals under its own root key and its epoch reaches the hook
  too. Before raising the record from `VerifiedEpochHook`, check the epoch
  belongs to this barrier's root key: record the blob's `Salt` (fixed for the
  life of a root key, covered by the `StateMAC`) next to the floor, capture
  the `Salt` of the blob passed to `SetSealedRootKey` before `Unseal`, and
  advance the floor only when the two match. The hook must not call back into
  the barrier to read the `Salt`. A blob imported through
  `StampSealedStateMACWithRootKey` carries the `Salt` its caller chose, so
  give every imported root key a fresh random `Salt`.
- `seal.ErrLiveReloadKeyChange`: `SetSealedRootKey` on an unsealed barrier
  refuses an authenticated blob that changes `Epoch`, `Salt` or `HKDFVersion`;
  the barrier kept encrypting under the old key while labelling records with
  the new epoch. Seal, load, then `Unseal`.
- `seal.ErrEpochExhausted`: `Rotate` (and the rotation `Unseal` forces) at
  epoch `MaxUint64` refuses before persisting, instead of wrapping to epoch 0.

### Changed

- `SetSealedRootKey`'s in-process rollback floor is `max(MinEpoch, verified)`,
  the highest epoch a root key has verified in this process, no longer
  `max(MinEpoch, b.epoch)`: an epoch loaded into a sealed barrier and not yet
  verified no longer refuses a lower one. A verified live reload below the
  barrier's claimed `LoadGeneration` keeps the claimed generation in the
  retained blob, re-stamped, so `Rotate` persists the claim.
- A failed `Unseal` writes its backoff counters through `StatePersister`
  (best effort); the docs no longer tell embedders to save
  `SealedRootKeyData()` themselves after a failure.
