### Security

- Go 1.27.4 -> 1.27.5 (#1202) in the `go` directive of every module and in every
  toolchain pin, fixing GO-2026-7038, GO-2026-7049, GO-2026-7051 and
  GO-2026-7052 in the standard library, and golang.org/x/net v0.65.0 (fixed
  since v0.64.0), fixing GO-2026-7051 and GO-2026-7052 in that module. Building
  go-quicraft needs Go 1.27.5 or later.
