### Changed

- Toolchain image (#1477): trivy v0.77.0 is built from source with the image's
  Go and golang.org/x/net v0.65.0 (`XNET_VERSION`, also raised for gosec)
  instead of the release binary, whose x/net v0.62.0 failed the image's own
  trivy gate. The release-archive digests and asset ids are gone from
  `scripts/tool-pins.sh`.
