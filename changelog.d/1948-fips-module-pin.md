### Changed

- FIPS module version (#1948): `make build`, `make build-fips` and the release
  workflow's FIPS build compile under `GOFIPS140=v1.26.0` (was v1.0.0). Built on
  the Go Cryptographic Module v1.26.0, NIST certificate 5581, run in its
  approved mode. That sentence describes the FIPS configuration these targets
  build and test. This library ships no FIPS artifact: the build settings of the
  application (`GOFIPS140`, `GODEBUG`) decide which module is linked and in which
  mode it runs. `make build-fips`, `make verify-fips` and
  `make verify-fips-exempt` run once under that version and once under
  `latest`; the tests ran only under `latest` before. `make verify-fips` fails when
  its package list is empty or cannot be read. A Go toolchain that ships the module
  is required for these targets: Go 1.26.12, 1.27.5, 1.28 or later.
