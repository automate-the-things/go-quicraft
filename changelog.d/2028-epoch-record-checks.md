### Fixed

- seal: `SetSealedRootKey` on an unsealed barrier refuses a sealed root key that
  names another AEAD or key derivation for any epoch the barrier can open, not only
  the current one, with `ErrLiveReloadKeyChange` (#2028). A blob that only drops
  purged epochs loads as before.
- seal: `StampSealedStateMAC` refuses an `HKDFV2` sealed root key whose `Algorithm`
  is not the barrier's for every epoch it names, with `ErrInvalidSealedParameters`
  (#2028).
- seal: an `HKDFV3` sealed root key of the strategy `none` is refused at load with
  `ErrInvalidSealedParameters` (#2028).
- seal: `StampSealedStateMAC` and `StampSealedStateMACWithRootKey` refuse an
  `HKDFV3` sealed root key whose record of algorithms a load would refuse (#2028).
- seal: an epoch stays readable on an unsealed barrier after a live reload that no
  longer names it, until the barrier is sealed or the epoch is purged (#2028).
- seal: an algorithm this build does not have is reported by the name the sealed
  root key records, as `*UnsupportedParameterError`, whatever its `Algorithm` field
  holds (#2028).
