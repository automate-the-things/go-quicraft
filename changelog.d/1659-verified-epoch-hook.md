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
  the barrier to read the `Salt`.
