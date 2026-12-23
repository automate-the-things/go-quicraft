### Added

- Release (#1721): `make licence-check` checks the licence of every
  dependency of all seven modules, found from each dependency's licence
  file, against `docs/licence-allowlist`, and fails naming the module,
  version and licence of any that is unrecognised or not allowed, or of a
  module whose dependencies cannot be read.
