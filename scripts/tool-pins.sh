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
# gosec v2.30.0 names golang.org/x/net v0.61.0 (CVE-2026-78661); its build module raises it
# to the version go.mod requires.
XNET_VERSION=v0.63.0
GOVULNCHECK_VERSION=v1.10.0
# The editor's language server: only the devcontainer's dev stage installs it.
GOPLS_VERSION=v0.24.0

# trivy: a release archive, checked against these digests (upstream's
# trivy_<version>_checksums.txt) before it is unpacked.
TRIVY_VERSION=v0.77.0
TRIVY_SHA256_LINUX_AMD64=c9504e6ff8184b91e8e7266c84ad8538f76347f1e5488e07cb083855883cd9a6
TRIVY_SHA256_LINUX_ARM64=fd74c0251b136a68532f1cdbe38c3a52c2da1b4f11b0b81f643babfbc36ca595
# The same two archives by release-asset id, the fallback when the release
# download URL fails: api.github.com/repos/aquasecurity/trivy/releases/assets/<id>.
# The digests above still check whatever either URL returns.
TRIVY_ASSET_ID_LINUX_AMD64=816999499
TRIVY_ASSET_ID_LINUX_ARM64=816999478
