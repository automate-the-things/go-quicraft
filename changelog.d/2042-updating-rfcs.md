### Documentation

- `docs/references/README.md` now says which of the RFCs and verified errata that
  update the pinned standards apply to go-quicraft, and names the test that shows
  each one the library's own configuration decides. New tests check that both
  sides of a handshake refuse a certificate with an unknown critical extension or
  without a signature, and that a ClientHello without `supported_versions` gets a
  `protocol_version` alert (#2042).
