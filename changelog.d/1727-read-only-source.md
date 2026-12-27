### Changed

- deps: the root module, `contrib/dragonboat` and the quicraft performance
  module require github.com/jeremyhahn/go-enclave v0.13.6-alpha (#1727).
  go-enclave writes a new version of its sealed envelope; those envelopes are
  held only in memory here, so the format of data on disk and on the wire does
  not change.

### Fixed

- crypto/shamir: `NewProtectedShare` and `NewProtectedShareWith` no longer
  report a read-only share value as a `*ProtectedMemoryError`, whose contract
  says the value is already wiped. go-enclave refuses a source this process
  cannot write before it wipes anything, so the constructors now return
  `enclave.ErrSourceReadOnly` itself and the value is left as it was, still the
  caller's to release (#1727).
