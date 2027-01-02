### Added

- seal: `(*Barrier).RotateTo(ctx, name)` opens the next epoch under another AEAD
  (#2028). Every earlier epoch stays readable under its own, and after
  `PurgeEpochsBefore` the sealed root key no longer names the old one. `Rotate` and
  every automatic rotation keep the current AEAD. A `BarrierConfig.Algorithm` that
  is set takes the new value in that barrier; change your stored setting too, or
  leave it unset, because a restart with the old name is refused. `RotateTo`
  another AEAD is refused with `ErrInvalidSealedParameters` while the sealed root
  key records no algorithm; the error says how to record it.
