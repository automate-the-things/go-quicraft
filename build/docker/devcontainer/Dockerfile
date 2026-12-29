# go-quicraft devcontainer: one Dockerfile, the shipped stages built FROM base
# (handbook devcontainer.md §1).
#
#   tools        build-only: the pinned tools, built or downloaded into /out
#   devtools     build-only: the pinned gopls, for the dev stage only
#   modules      build-only: the module cache, fetched with the forge credentials
#   base         the Go toolchain by digest, the C compiler -race needs, a
#                non-root user and the verified module cache; GOPROXY=off
#   toolchain    base + every tool the Makefile calls. `make build`, `make test`,
#                `make security` and `make deps-check` run here, in CI too.
#   integration  base + the source only. `make integration-test` runs it under
#                the hardened compose service (compose.yaml beside this file).
#   dev          toolchain + gopls: the editor's image (.devcontainer). The one
#                stage that fetches modules at run time: the baked cache first,
#                offline, then the public proxy into a writable cache under
#                /home/dev. No credentials and no direct fetch. CI never runs it.
#
# Build with `make docker-build`: it passes GO_IMAGE and every tool version from
# scripts/tool-pins.sh, the one pin file the Makefile also reads, and the forge
# credentials as the gomodauth BuildKit secret. GO_IMAGE has no default here, so
# a build that bypasses the pin file fails instead of drifting. Requires
# BuildKit.
#
# The build context is the repository root, filtered by the root .dockerignore.
# A CI runner reaches its Docker daemon through a socket, so a bind mount would
# resolve on the daemon's host, where the checkout does not exist: integration
# bakes the source in, and CI copies the checkout into a toolchain container
# (scripts/in-toolchain-image.sh) instead of mounting it.

ARG GO_IMAGE
# Build-time module and tool downloads go through https://proxy.golang.org, or
# the caller's proxy, which reaches each fetching RUN only as the BuildKit
# secret goproxy (devcontainer.md §4): never a build argument or ENV, which
# BuildKit records in the image history and config. No direct entry
# (ci-template v1.34.1): a module the proxy cannot serve fails the build
# instead of being fetched from its origin.

# ---------------------------------------------------------------------------
FROM ${GO_IMAGE} AS tools
ARG TARGETARCH
ENV GOTOOLCHAIN=local CGO_ENABLED=0 GOBIN=/out
RUN apk add --no-cache curl tar
COPY scripts/tool-pins.sh /tmp/tool-pins.sh
# gosec and trivy build in throwaway modules so x/tools and x/net can be raised
# to XTOOLS_VERSION and XNET_VERSION (see tool-pins.sh); the others build with
# the versions their go.mod names.
# retry runs a module fetch up to three times, so one transient proxy error
# does not fail the image build.
RUN --mount=type=secret,id=goproxy \
    set -eu; \
    GO_BUILD_PROXY="$(cat /run/secrets/goproxy 2>/dev/null || :)"; \
    GOPROXY="${GO_BUILD_PROXY:-https://proxy.golang.org}"; export GOPROXY; \
    retry() { \
      n=1; \
      while :; do \
        rc=0; "$@" || rc=$?; \
        [ "$rc" -eq 0 ] && return 0; \
        [ "$n" -ge 3 ] && return "$rc"; \
        if [ "$n" -eq 1 ]; then s=5; else s=15; fi; \
        n=$((n + 1)); \
        echo "==> retry $n/3: $*" >&2; \
        sleep "$s"; \
      done; \
    }; \
    . /tmp/tool-pins.sh; \
    retry go install "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@${GOLANGCI_VERSION}"; \
    retry go install "github.com/rhysd/actionlint/cmd/actionlint@${ACTIONLINT_VERSION}"; \
    ( d="$(mktemp -d)"; cd "$d"; \
      go mod init gosec-build; \
      retry go get "github.com/securego/gosec/v2/cmd/gosec@${GOSEC_VERSION}" "golang.org/x/tools@${XTOOLS_VERSION}" "golang.org/x/net@${XNET_VERSION}"; \
      retry go install github.com/securego/gosec/v2/cmd/gosec; \
      cd /; rm -rf "$d" ); \
    retry go install "golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION}"; \
    ( d="$(mktemp -d)"; cd "$d"; \
      go mod init trivy-build; \
      retry go get "github.com/aquasecurity/trivy/cmd/trivy@${TRIVY_VERSION}" "golang.org/x/net@${XNET_VERSION}"; \
      retry go install -ldflags "-s -w -X github.com/aquasecurity/trivy/pkg/version/app.ver=${TRIVY_VERSION#v}" github.com/aquasecurity/trivy/cmd/trivy; \
      cd /; rm -rf "$d" )

# ---------------------------------------------------------------------------
# The editor's language server, for the dev stage only.
FROM ${GO_IMAGE} AS devtools
ENV GOTOOLCHAIN=local CGO_ENABLED=0 GOBIN=/out
COPY scripts/tool-pins.sh /tmp/tool-pins.sh
RUN --mount=type=secret,id=goproxy \
    set -eu; \
    GO_BUILD_PROXY="$(cat /run/secrets/goproxy 2>/dev/null || :)"; \
    GOPROXY="${GO_BUILD_PROXY:-https://proxy.golang.org}"; export GOPROXY; \
    . /tmp/tool-pins.sh; \
    go install "golang.org/x/tools/gopls@${GOPLS_VERSION}"

# ---------------------------------------------------------------------------
# github.com/jeremyhahn/* modules resolve from the forge through git, so this
# stage has git and base does not.
FROM ${GO_IMAGE} AS modules
ENV GOTOOLCHAIN=local GOFLAGS=-mod=readonly GOMODCACHE=/gomodcache
RUN apk add --no-cache git
WORKDIR /src

# Download the module cache in its own layer. Credentials for the project
# forge arrive as the optional gomodauth BuildKit secret (the K=V lines of
# .devcontainer/.env), mounted for this RUN only: sourced, never written to a
# layer or a command line. With no secret, modules resolve from the public
# proxy, so a module only the forge serves (go-enclave) fails the build here,
# loudly. This RUN is byte-identical in every image that downloads such a
# module (test/buildgates/module_download_test.go). Requires BuildKit.
COPY go.mod go.sum* ./
RUN --mount=type=secret,id=gomodauth --mount=type=secret,id=goproxy \
    set -eu; \
    GO_BUILD_PROXY="$(cat /run/secrets/goproxy 2>/dev/null || :)"; \
    GOPROXY="${GO_BUILD_PROXY:-https://proxy.golang.org}"; export GOPROXY; \
    if [ -s /run/secrets/gomodauth ]; then \
      set -a; . /run/secrets/gomodauth; set +a; \
      echo "==> go mod download: Gitea module credentials mounted"; \
    else \
      echo "==> go mod download: no module credentials mounted; github.com/jeremyhahn/* resolves from the public proxy only"; \
    fi; \
    go mod download
RUN go mod verify
# gotestsum is pinned in its own tools module (not the library go.mod); every
# module it needs is on the public proxy, so no forge credentials.
COPY tools/gotestsum/go.mod tools/gotestsum/go.sum ./tools/gotestsum/
RUN --mount=type=secret,id=goproxy \
    set -eu; \
    GO_BUILD_PROXY="$(cat /run/secrets/goproxy 2>/dev/null || :)"; \
    GOPROXY="${GO_BUILD_PROXY:-https://proxy.golang.org}"; export GOPROXY; \
    go -C tools/gotestsum mod download; \
    go -C tools/gotestsum mod verify

# ---------------------------------------------------------------------------
FROM ${GO_IMAGE} AS base
# GOTOOLCHAIN=local: a go.mod asking for a newer Go fails instead of
# downloading one. CGO for -race.
ENV GOTOOLCHAIN=local \
    CGO_ENABLED=1 \
    GOFLAGS=-mod=readonly \
    GOMODCACHE=/gomodcache \
    GOCACHE=/gocache
RUN set -eu; \
    apk upgrade --no-cache; \
    apk add --no-cache gcc musl-dev; \
    addgroup -g 10001 dev; \
    adduser -D -u 10001 -G dev -h /home/dev dev; \
    install -d -m 0755 -o 10001 -g 10001 /src
COPY --from=modules /gomodcache /gomodcache
# Pre-warm the race-instrumented standard library, then open the build cache to
# any uid (the toolchain image runs as the invoking user).
RUN set -eu; \
    chmod -R a+rX /gomodcache; \
    go build -race std; \
    chmod -R a+rwX /gocache
# Nothing fetches a module at run time (devcontainer.md §4).
ENV GOPROXY=off

# ---------------------------------------------------------------------------
FROM base AS toolchain
ENV HOME=/tmp
# python3 and py3-yaml (PyYAML) run the build-gate template scripts
# (test/buildgates/testdata/*-tests.py, some of which import yaml) in the unit
# stage as they run on a hosted runner (devcontainer_pyyaml_test.go). rsync
# runs the remote-sync dry run of TestRemoteSyncSendsBuildDocker, which skips
# without it.
# Every package here is named with its caller in toolchainCallers
# (release_image_contents_test.go); one that nothing calls stays out (#1721).
RUN set -eu; apk add --no-cache bash make git jq shellcheck \
      coreutils grep sed gawk findutils diffutils tar openssh-keygen rsync \
      python3 py3-yaml; \
    git config --system --add safe.directory '*'
COPY --from=tools /out/ /usr/local/bin/
WORKDIR /src
USER dev:dev

# ---------------------------------------------------------------------------
FROM base AS integration
# ci-template v1.29 (devcontainer.md §6): the Alpine package index checksum CI
# reads (scripts/apk-index-sum.sh). A new sum misses the cache from here on, so
# the upgrade below re-runs and takes the fixed package. Declared in this stage
# only; base and toolchain do not take it.
ARG APK_INDEX_SUM
RUN apk upgrade --no-cache
WORKDIR /src
# The source only, by name, owned by root so the suite cannot rewrite it.
# test/performance, the benchmarks, is left out: no suite here uses it (#1721).
# A new directory of test needs a line of its own here;
# TestIntegrationImageHoldsNoBenchmark fails without it.
COPY --chown=root:root go.mod go.sum ./
COPY --chown=root:root pkg ./pkg
COPY --chown=root:root test/applyorder ./test/applyorder
COPY --chown=root:root test/buildgates ./test/buildgates
COPY --chown=root:root test/clusterproof ./test/clusterproof
COPY --chown=root:root test/durable ./test/durable
COPY --chown=root:root test/electionbudget ./test/electionbudget
COPY --chown=root:root test/errfs ./test/errfs
COPY --chown=root:root test/integration ./test/integration
COPY --chown=root:root test/leaderwait ./test/leaderwait
COPY --chown=root:root test/lockedmem ./test/lockedmem
COPY --chown=root:root test/membership ./test/membership
COPY --chown=root:root test/netfault ./test/netfault
COPY --chown=root:root test/netport ./test/netport
COPY --chown=root:root test/proposer ./test/proposer
COPY --chown=root:root test/releasability ./test/releasability
COPY --chown=root:root test/testpki ./test/testpki
COPY --chown=root:root test/upgrade ./test/upgrade
COPY --chown=root:root tools/gotestsum/go.mod tools/gotestsum/go.sum ./tools/gotestsum/
# IT_CMD runs the suites under `go tool -modfile=tools/gotestsum/go.mod
# gotestsum` (the tools module's tool directive): build it the same way here,
# so the offline run finds the tool in the cache. Its own RUN, before the
# compile step, whose chmod opens its cache entries too.
RUN go tool -modfile=tools/gotestsum/go.mod gotestsum --version >/dev/null
# Compile the suites here, so a broken build fails the image, and leave their
# packages in the cache for the run.
RUN set -eu; \
    go vet -tags=integration ./test/integration/...; \
    chmod -R a+rwX /gocache
ENV HOME=/home/dev
USER dev:dev

# ---------------------------------------------------------------------------
# The editor's image: the toolchain plus gopls. `make lint` walks the nested
# modules, whose dependencies the baked cache does not hold, so this stage
# serves the baked cache first, offline, and fetches anything else from the
# public proxy into a cache dev can write. No credentials, no direct entry.
FROM toolchain AS dev
COPY --from=devtools /out/gopls /usr/local/bin/
ENV HOME=/home/dev \
    GOMODCACHE=/home/dev/go/pkg/mod \
    GOPROXY=file:///gomodcache/cache/download,https://proxy.golang.org
USER dev:dev
