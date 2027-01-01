### Changed

- seal: a sealed root key names the AEAD and the key derivation of every epoch and
  the MAC over its own fields, in the new `SealedRootKey.Parameters` (#2028). Its
  `HKDFVersion` is then `HKDFV3`. A sealed root key written by v1.0.0-rc.2 opens,
  and the first unseal with a `StatePersister` writes it in the new form, which
  v1.0.0-rc.2 refuses with `ErrUnsupportedHKDFVersion`: after that the directory
  does not go back. Existing data is read as before. Code that copies a sealed
  root key field by field must copy `Parameters`; `StampSealedStateMAC` fills in a
  missing one, and `StampSealedStateMACWithRootKey` refuses it.
- seal: a frame whose algorithm byte is not the AEAD of its epoch is refused with
  `ErrDecryptionFailed` (#2028).

### Added

- seal: `HKDFV3`, `SealParameters`, `EpochParameters`, `MACParameters`,
  `ErrInvalidSealedParameters` and `UnsupportedParameterError`, which matches
  `ErrUnsupportedAlgorithm` (#2028).
