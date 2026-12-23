### Changed

- release: `scripts/check-wire-version.sh` compares the transport's pinned
  frames (`frame.bin`, `snapshot-header.bin`, `peer_proof_frame.bin`) with the
  last release before its other checks; changed bytes need a higher transport
  `WireVersion`, or for the peer-proof frame a higher `PeerProofVersion`.
- release: `scripts/check-disk-format.sh` compares the WAL log hold record,
  whose fixture is renamed `record-log-hold.bin` with its bytes unchanged.
- build: a row of the pinned layouts table whose fixture is not a golden
  `.bin` file fails the build gates, and `check-wire-version-tests.sh` runs
  under `test/buildgates`.
