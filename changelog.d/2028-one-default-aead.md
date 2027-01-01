### Changed

- seal: with default settings a new data directory is encrypted with AES-256-GCM
  on every machine, and existing data keeps the cipher its sealed root key
  records, also on another host (#2028). Before, both followed the local CPU, and
  a data directory moved to a host that chose differently was refused.
  `SelectOptimalAlgorithm` always returns `AlgAES256GCM`, and
  `DefaultBarrierConfig` leaves `BarrierConfig.Algorithm` unset. A set
  `Algorithm` works as before. A sealed root key that records no algorithm now
  needs `Algorithm` set to load; without it `SetSealedRootKey` returns
  `ErrUnsupportedAlgorithm`. The marker of the strategy `none` still loads.
  `Barrier.Config().Algorithm` reads as unset when it was not set.

### Added

- seal: `(*Barrier).Algorithm()` returns the AEAD in force (#2028).
- seal: `SymmetricAlgorithmByName` finds an algorithm by its name, for settings
  files (#2028).
