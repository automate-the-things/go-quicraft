### Fixed

- shamir: `NewProtectedShareWith` refuses a read-only value with
  `enclave.ErrSourceReadOnly` itself, as documented, even when the supplied
  allocator wraps that error.
