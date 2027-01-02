### Changed

- seal: a sealed root key names the AEAD and the key derivation of every epoch and
  the MAC over its own fields, in the new `SealedRootKey.Parameters` (#2028). Its
  `HKDFVersion` is then `HKDFV3`. A sealed root key written by v1.0.0-rc.2 opens.
  When the strategy gives the barrier a software epoch key and there is a
  `StatePersister`, the first unseal writes it in the new form, which v1.0.0-rc.2
  refuses with `ErrUnsupportedHKDFVersion`: after that the directory does not go
  back. Without a `StatePersister`, with a hardware strategy that encrypts for the
  barrier, and for the marker of the strategy `none`, it stays `HKDFV2`. Existing
  data is read as before. Code that copies a sealed root key field by field must
  copy `Parameters`; `StampSealedStateMAC` fills in a missing one, and
  `StampSealedStateMACWithRootKey` refuses it.
- seal: `StampSealedStateMAC` writes the barrier's algorithm into an `HKDFV2` blob
  whose `Algorithm` is 0, and refuses with `ErrInvalidSealedParameters` a blob that
  gives an epoch other algorithms than the barrier has for it, or names an epoch up
  to the current one that the barrier does not have (#2028).
- seal: a frame whose algorithm byte is not the AEAD of its epoch is refused with
  `ErrDecryptionFailed` (#2028).

### Added

- seal: `HKDFV3`, `Parameters`, `EpochParameters`, `MACParameters`,
  `ErrInvalidSealedParameters` and `UnsupportedParameterError`, which matches
  `ErrUnsupportedAlgorithm` (#2028).
