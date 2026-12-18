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
  A no-encryption unseal reports nothing.
