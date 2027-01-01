### Changed

- seal: a root key sealed with a passphrase records its derivation and costs in
  `SealedRootKey.Metadata`, behind the KDF version byte, and unsealing derives with
  the recorded values (#2028). A strategy with other costs opens it. `Metadata` is
  associated data of the wrapped root key. A root key sealed by v1.0.0-rc.2 has the
  version byte alone and opens with a strategy that has the costs it was sealed
  with; the next `SealRootKey` writes the record, which v1.0.0-rc.2 does not open.
- seal: costs of a passphrase derivation have a ceiling: 4 GiB of memory and 100
  passes for Argon2id, 100 000 000 iterations for PBKDF2 (#2028). Costs outside the
  floor or the ceiling are refused before a derivation runs.

### Added

- seal: `PassphraseParameters`, `(*SealedRootKey).PassphraseParameters`,
  `NewDeferredSoftwareStrategyFromParameters` and `ErrKDFExcessiveParams` (#2028).
