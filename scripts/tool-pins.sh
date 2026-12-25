# shellcheck shell=sh disable=SC2034 # read by make and sourced; no use here
# Tool pins: the one file every pinned tool version lives in (handbook
# devcontainer.md §2). The Makefile `include`s it and the devcontainer
# Dockerfile (build/docker/devcontainer/Dockerfile) sources it, so the host
# install targets, the toolchain image and the CI that runs in that image use
# the same versions.
#
# Format: plain KEY=value lines, no spaces, no quotes, so that both make and sh
# read them identically. Sourced, never executed.
#
# Every download carries its SHA-256. The `go install` tools need none: the Go
# checksum database verifies the module they are built from.

# The Go toolchain: the version go.mod names, pinned by index digest.
GO_IMAGE=golang:1.27.5-alpine3.24@sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868

# The golangci-lint version. Every literal pin in the CI workflows and
# devcontainer Dockerfiles must match it (check-tool-versions enforces this).
GOLANGCI_VERSION=v2.15.0
# The workflow linter `make lint` runs over .github/workflows.
ACTIONLINT_VERSION=v1.7.12
GOSEC_VERSION=v2.30.0
# gosec is built against this x/tools: the v0.49.0 its go.mod names cannot read
# the export data (version 5) Go 1.27 writes, so every import fails to type-check.
XTOOLS_VERSION=v0.53.0
# The golang.org/x/net that gosec and trivy are built with: gosec v2.30.0 names
# v0.61.0 (CVE-2026-78661) and the trivy v0.77.0 release binary carries v0.62.0
# (7 HIGH findings, fixed in v0.64.0); their build modules raise it to this.
XNET_VERSION=v0.65.0
GOVULNCHECK_VERSION=v1.10.0
# Sonatype's dependency scanner (`make install-nancy`, `make nancy`).
NANCY_VERSION=v1.2.0
# benchstat (`make install-benchstat`): golang.org/x/perf publishes no tags, so
# the pin is a pseudo-version.
BENCHSTAT_VERSION=v0.0.0-20261209194708-331cfee220ce
# The editor's language server: only the devcontainer's dev stage installs it.
GOPLS_VERSION=v0.24.0

# trivy: the toolchain image builds it from source with GO_IMAGE's Go and
# XNET_VERSION, because the release binary (x/net v0.62.0) fails the image's own
# trivy gate. Hosts install the release (Makefile) at the same version.
TRIVY_VERSION=v0.77.0
