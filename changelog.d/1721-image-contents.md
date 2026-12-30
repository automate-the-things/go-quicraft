### Added

- release: `toolchain.cdx.json` and `integration.cdx.json` name the address of
  the source of every GPL and LGPL program in the container images, at its
  exact version. The scanner's inventory and the package database of the image
  both decide which Alpine packages these are. A program without an address, or
  an Alpine package that is missing from one of the two or has no licence
  there, stops the release before the images are pushed (#1721).

### Changed

- images: `curl` and `xz` are no longer in the `toolchain` image, and the
  benchmarks in `test/performance` are no longer in the `integration` image
  (#1721).
