# Multi-Group Host — CLI

> **Status: NORMATIVE** · Scope: go-quicraft `pkg`, `pkg/config` ·
> Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

**No CLI surface: go-quicraft is a library and ships no commands.**

There is no `cmd/` directory. `make build` compiles every package and leaves no
executable; the only `main` packages are this repository's scripts, benchmark
tools and test programs. You use the library by importing `pkg` and implementing
its interfaces.

Because there are no verbs, this repository contributes no command definitions
to any CLI parity suite, and there is nothing here that can diverge from one.

## Where the operator commands live

An application embeds the `Host` and owns its operator surface. In this stack
that is go-qrdb, which provides peer discovery, cluster formation, bootstrap,
key custody and access control through its own SDK and CLI.

## Build and verification targets

`make help` lists the main targets. The ones you are most likely to need:

| Target | Runs |
|---|---|
| `make build` | `go build ./...`, then the same again as a FIPS build (`GOFIPS140=v1.26.0`). Leaves no artifact |
| `make test` | the unit suite (`go test -race -count=1 -v ./...`, no build tags) |
| `make lint` | the gofmt check, `go vet`, then golangci-lint over every module |
| `make ci` | `fmt no-mutants check-tool-versions vet lint lint-gates security build test` |
| `make ci-full` | `ci` plus all modules, cross-platform build and vet, I/O faults, the next-wire-version suite, fuzz seeds and mutation, integration, network faults and the FIPS targets |
| `make coverage` | the unit suite with coverage; the module total and every package under `pkg/` against `COVER_MIN` (91%, set with `COVERAGE_THRESHOLD`) |
| `make coverage-packages` | the old name of `make coverage`; runs the same checks |
| `make integration-test` | real clusters in containers |
| `make integration-test-linearizability` | the linearizability checker |
| `make ci-errfs` | I/O fault injection |
| `make ci-netfault` | partitions, delays, drops |
| `make fuzz-all` | every fuzz target |
| `make build-fips` | a compile check only, under `GOFIPS140=v1.26.0` and `latest`. No artifact, and no cryptographic operation runs |
| `make verify-fips` | approved-only enforcement (`GODEBUG=fips140=only`) over everything except `pkg/internal/transport/revocation/...`. The QUIC transport is inside this gate. Runs once under `GOFIPS140=v1.26.0` and once under `latest` |
| `make verify-fips-exempt` | that one excluded tree at `GODEBUG=fips140=on`, in the same two runs; see the [exemption record](../quic-transport/architecture.md#fips-140-3-exemption-record) |
| `make bench-compare` | benchmark regression of the working tree against the git ref `BASELINE` (default `origin/main`) |
| `make security` | `gosec vuln modverify trivy` |
| `make deps-check` | every module's dependencies against their current releases and known vulnerabilities |

Per-package `test-*`, `bench-*` and `fuzz-*` targets are listed in the feature
folders' `cli.md` files and by `make help`.

Built on the Go Cryptographic Module v1.26.0, NIST certificate 5581, run in its approved mode.
That sentence describes the FIPS configuration these targets build and test. This library
ships no FIPS artifact: the build settings of the application (`GOFIPS140`, `GODEBUG`)
decide which module is linked and in which mode it runs.
Sources: [NIST certificate 5581](https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581)
and the [Go FIPS 140-3 page](https://go.dev/doc/security/fips140), which names it as the
certificate of module v1.26.0.

Do not read `build-fips` as a compliance gate. It only compiles, and
`GOFIPS140` alone never executes a cryptographic operation. `verify-fips` is the
check that fails on a non-approved primitive.

## Settings that replace flags

All configuration is `HostConfig`, `Config` and `TransportConfig`, set by the
embedding application. These four have defaults that will hurt a production
deployment:

| Setting | Default | Why you set it |
|---|---|---|
| `MaxTotalInMemLogSize` | 0 (off) | otherwise one client can grow the in-memory log until the process dies |
| `MaxWALDiskSize` | 0 (unbounded) | otherwise the WAL can fill the volume, and the shards whose writes fail go offline |
| `TransportConfig.MTLSConfig` | none | the host refuses to start without it whenever the transport is enabled |
| `KeyRotationInterval` | 0 (no scheduled rotation) | 24h is a reasonable production value when a barrier is configured; the minimum is 1s |

Four fields do not treat zero as "off": `SnapshotEntries`,
`SessionExpiryEntries`, `MaxSessionsPerOwner` and `SnapshotLogBytes`. Zero
selects the default. For `SnapshotLogBytes` that is half of `MaxInMemLogSize`
when that limit is set, otherwise off. Assign `config.SnapshotsDisabled`,
`config.SessionExpiryDisabled`, `config.SessionsPerOwnerUnlimited` or
`config.NoLimit`, in that order, to turn them off.
