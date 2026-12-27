### Added

- release: `toolchain.cdx.json` and `integration.cdx.json` name the address of
  the source of every GPL and LGPL program in the container images, at its
  exact version. A program without one stops the release before the images are
  pushed (#1721).

### Changed

- images: `curl` and `xz` are no longer in the `toolchain` image, and the
  benchmarks in `test/performance` are no longer in the `integration` image
  (#1721).
