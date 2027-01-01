### Added

- seal: `BarrierConfig.KDF` and `BarrierConfig.MAC` name the derivation of epoch
  keys and the MAC over the sealed root key (#2028). `HKDF-SHA-384`,
  `HKDF-SHA-512`, `HMAC-SHA-384` and `HMAC-SHA-512` are offered beside the
  defaults `HKDF-SHA-256` and `HMAC-SHA-256`, in every build. A set `KDF` holds
  from the next epoch on and a set `MAC` from the next write of the sealed root
  key. Existing epochs keep their keys, and data written with either name reads
  back under default settings. Neither has an effect while a sealed root key keeps
  the form `HKDFV2`, which has no place for the names; the user guide of the seal
  barrier says how it becomes `HKDFV3`.
