### Changed

- deps: the root module, `contrib/dragonboat` and the quicraft performance
  module require github.com/jeremyhahn/go-enclave v0.13.5-alpha (#1727).
  go-enclave writes a new version of its sealed envelope; those envelopes are
  held only in memory here, so the format of data on disk and on the wire does
  not change.
