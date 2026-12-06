### Changed

- Tool pins (#1202): golangci-lint v2.14.0 -> v2.15.0 and govulncheck
  v1.8.0 -> v1.10.0, in `scripts/tool-pins.sh` and every literal copy in the
  release and nightly workflows. actionlint v1.7.12, gosec v2.30.0 and trivy
  v0.77.0 are already the latest releases; gopls stays at v0.24.0 because
  the only newer gopls versions are v0.25.0 pre-releases.
