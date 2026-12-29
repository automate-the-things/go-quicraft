### Changed

- Dependencies (#1202): golang.org/x/crypto v0.59.0 -> v0.62.0,
  golang.org/x/sys v0.50.0 -> v0.51.0,
  github.com/prometheus/common v0.72.0 -> v0.74.0 and
  github.com/prometheus/procfs v0.22.0 -> v0.23.0 (indirect), and
  golang.org/x/net v0.62.0 -> v0.65.0 (indirect); the nested modules are
  tidied to match. The x/net that gosec is built with (`XNET_VERSION` in
  `scripts/tool-pins.sh`) is v0.65.0.
- Base image: the pin in `scripts/tool-pins.sh` and
  `.devcontainer/devcontainer.json` moves from `golang:1.27.4-alpine3.24` to
  `golang:1.27.5-alpine3.24`
  (`sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868`).
  The toolchain is Go 1.27.5.
