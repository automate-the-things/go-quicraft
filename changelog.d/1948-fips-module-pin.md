### Changed

- FIPS module version (#1948): `make build`, `make build-fips` and the release
  workflow's FIPS build compile under `GOFIPS140=v1.26.0` (was v1.0.0). Built on
  the Go Cryptographic Module v1.26.0, NIST certificate 5581, run in its
  approved mode. `make build-fips`, `make verify-fips` and
  `make verify-fips-exempt` run once under that version and once under
  `latest`; the tests ran only under `latest` before.
