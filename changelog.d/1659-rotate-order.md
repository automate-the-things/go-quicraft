### Fixed

- A barrier at the largest epoch that also tracks `MaxKnownEpochs` epochs now
  gets `ErrInvalidSealedEpoch` from `Rotate`, not `ErrKnownEpochsExhausted`
  (#1659). Before, the host purged epochs and retried a rotation that could
  never succeed. The refusal still comes before the root key is opened, so it
  is reported even when the context has already ended.
