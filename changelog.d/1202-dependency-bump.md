### Changed

- Dependencies (#1202): golang.org/x/crypto v0.59.0 -> v0.60.0,
  github.com/prometheus/common v0.72.0 -> v0.74.0 and
  github.com/prometheus/procfs v0.22.0 -> v0.23.0 (indirect), which moves
  golang.org/x/net v0.62.0 -> v0.63.0; the nested modules are tidied to
  match. The x/net that gosec is built with (`XNET_VERSION` in
  `scripts/tool-pins.sh`) follows to v0.63.0.
- Base image: the `golang:1.27.4-alpine3.24` pin in `scripts/tool-pins.sh`
  and `.devcontainer/devcontainer.json` moves to the index digest Docker Hub
  republished on 2026-11-16
  (`sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280`).
  Go 1.27.4 is still the newest release, so the toolchain does not move.
