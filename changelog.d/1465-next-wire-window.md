### Added

- host: `WithNextWireWindow()` starts a host on the next build's wire window so an embedder can test a mixed-version cluster; `NewHost` refuses it outside a test binary with `ErrNextWireWindowOutsideTest`.
