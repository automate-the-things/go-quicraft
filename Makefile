# go-quicraft Build System
# Multi-group Raft library

.DEFAULT_GOAL := build

# Project metadata
MODULE        := github.com/jeremyhahn/go-quicraft
BINARY        := go-quicraft
BUILD_DIR     := build
COVER_DIR     := $(BUILD_DIR)/coverage

# Version injection.
#
# The build reads BUILD_VERSION, not VERSION: VERSION is the release target's
# argument, and a variable read in a `:=` assignment is expanded at parse time,
# so a command-line value such as VERSION='$(shell ...)' would execute before
# any target runs. These values are derived (from a file, git and the clock) and
# are `override` so a command-line value is discarded. Rule: no variable
# expanded at parse time may carry a caller-supplied value. Tool knobs such as
# GO and BUILD_DIR stay settable.
#
# GNU make 4.4 and later expands every EXPORTED variable to build the
# environment of each $(shell ...) call, and a variable given on the command
# line is exported by default. So VERSION='$(shell ...)' would execute at parse
# time during the first $(shell) below, `override` or not. The caller-supplied
# release inputs are therefore unexported: they reach the release recipe only
# through the REL_* target-specific exports, via $(value ...).
#
# `unexport` creates the variable if it is not defined yet, and `?=` leaves a
# defined variable alone, so the RELEASE_* defaults are set first (see the
# Release section below for what they mean).
RELEASE_GIT             ?= git
RELEASE_ALLOWED_SIGNERS ?= .release-allowed-signers
RELEASE_REMOTE          ?= dev
unexport VERSION RELEASE_REMOTE RELEASE_GIT RELEASE_ALLOWED_SIGNERS
unexport BUILD_VERSION GIT_COMMIT BUILD_DATE
# test-upgrade's UPGRADE_FROM is caller-supplied the same way (#1512).
unexport UPGRADE_FROM
override BUILD_VERSION := $(shell cat VERSION 2>/dev/null || echo "0.0.1-alpha")
override GIT_COMMIT    := $(shell git rev-parse --short HEAD 2>/dev/null || echo "unknown")
override BUILD_DATE    := $(shell date -u +"%Y-%m-%dT%H:%M:%SZ")
LDFLAGS       := -X main.version=$(BUILD_VERSION) -X main.gitCommit=$(GIT_COMMIT) -X main.buildDate=$(BUILD_DATE)

# Go tooling
export GOTOOLCHAIN := auto
GO            := go
GOTEST        := $(GO) test -race -count=1 -v
# gotestsum runs a suite and names every failing test (--format=testname), so a
# red job log says which test failed. A failed test is never re-run: an
# automatic rerun would turn an intermittent race into a green run and hide it.
# A package that fails without a test name (a panic in TestMain, a build
# failure, -timeout) is reported by package; gotestsum exits non-zero either
# way. It is pinned in its own tools module (tools/gotestsum/go.mod), not in the
# library go.mod, whose tool line would raise gotestsum's dependency minimums
# for every downstream module. GOTESTSUM_TOOL is the `go` arguments GOTESTSUM
# and IT_CMD share, so the two cannot drift.
GOTESTSUM_TOOL := tool -modfile=tools/gotestsum/go.mod gotestsum --format=testname
GOTESTSUM     := $(GO) $(GOTESTSUM_TOOL)
# The repo's build-tag set, space separated, as CI passes it to lint, build,
# coverage, security and integration-test. Empty:
# no package of the default build is tag-gated; each tagged suite has its own
# ci-* target. GO_TAGS_FLAG is the go tool's form, empty when the set is.
GO_BUILD_TAGS ?=
space         := $(subst ,, )
GO_TAGS_CSV    = $(subst $(space),$(comma),$(strip $(GO_BUILD_TAGS)))
GO_TAGS_FLAG   = $(if $(strip $(GO_BUILD_TAGS)),-tags=$(GO_TAGS_CSV))
# The packages a PR touches, space-separated patterns of the root module
# (./pkg/proto/ ./pkg/internal/raft/...), as CI passes them.
# test, coverage, coverage-shard, coverage-merge, shard-packages, lint and vet
# run TEST_PKGS: those packages when set, every package (./...) when unset or
# empty. Build, fuzz, netfault, bench and integration targets ignore it.
GO_TEST_PKGS  ?=
TEST_PKGS      = $(if $(strip $(GO_TEST_PKGS)),$(strip $(GO_TEST_PKGS)),./...)

# The certified Go Cryptographic Module version: NIST CMVP certificate 5581,
# https://csrc.nist.gov/projects/cryptographic-module-validation-program/certificate/5581
# The Makefile names a certified version only here. Every FIPS target builds or
# tests under it and, except `build`, also under `latest` (the toolchain's own
# module source). The FIPS build in release.yml repeats this version, and like
# `build` it runs under the certified version only. Go 1.26.12, 1.27.5 and 1.28
# ship it; test/buildgates/fips_gate_test.go holds every Go pin to one that does.
FIPS_MODULE   := v1.26.0

# GOFIPS140=$(FIPS_MODULE) unpacks the frozen module from GOROOT/lib/fips140
# (no download) into the module cache, which the toolchain image bakes read-only
# with GOPROXY=off.
# Where the cache exists and is not writable, FIPS_GOENV serves it as a file
# proxy into a writable one outside the module (./... would walk it), so the
# snapshot builds offline; elsewhere it is empty and the go tool uses the cache
# as is. A missing cache is not a read-only one: it downloads as usual (#492).
GOMODCACHE_DIR := $(shell $(GO) env GOMODCACHE 2>/dev/null)
FIPS_MODCACHE  ?= $(or $(TMPDIR),/tmp)/go-quicraft-fips-modcache
FIPS_GOENV     := $(if $(shell test -d '$(GOMODCACHE_DIR)' && ! test -w '$(GOMODCACHE_DIR)' && echo ro),GOMODCACHE='$(FIPS_MODCACHE)' GOPROXY='file://$(GOMODCACHE_DIR)/cache/download' GOPRIVATE= GONOPROXY= GOFLAGS='-mod=readonly -modcacherw')
GOBENCH       := $(GO) test -run=^$$ -bench=. -benchmem
GOVET         := $(GO) vet
GOFMT         := gofmt
# The analyser's name on PATH. `make lint` runs GOLANGCI_BIN, which prefers the
# one `make install-lint` builds.
GOLINT        := golangci-lint
# Every pinned tool version: GOLANGCI_VERSION, ACTIONLINT_VERSION,
# TRIVY_VERSION and the rest. One file, also read by the devcontainer image.
# Every literal golangci-lint pin in the CI
# workflows and devcontainer Dockerfiles must match GOLANGCI_VERSION
# (check-tool-versions enforces this).
TOOL_PINS     := scripts/tool-pins.sh
include $(TOOL_PINS)
# Where `make install-lint` puts the analyser and the first place `make lint`
# looks. Repo-local so another project's `go install` cannot replace it.
TOOLS_BIN     := $(CURDIR)/.tools/bin
# The analyser `make lint` runs: the repo-local build first, then PATH.
# Recursive (`=`) so a missing tool is not a parse-time failure for every target.
GOLANGCI_BIN   = $(shell if [ -x '$(TOOLS_BIN)/golangci-lint' ]; then \
			echo '$(TOOLS_BIN)/golangci-lint'; \
		else command -v $(GOLINT) 2>/dev/null; fi)
# The workflow linter `make lint` runs over .github/workflows, at
# ACTIONLINT_VERSION. `make install-actionlint` builds it into TOOLS_BIN.
# The repo-local build first, then PATH; recursive for the same reason as
# GOLANGCI_BIN.
ACTIONLINT_BIN = $(shell if [ -x '$(TOOLS_BIN)/actionlint' ]; then \
			echo '$(TOOLS_BIN)/actionlint'; \
		else command -v actionlint 2>/dev/null; fi)
# The module's `go` directive, derived from go.mod (hence `override`). The
# analyser's build toolchain is checked against it.
override GO_DIRECTIVE := $(shell awk '$$1=="go"{print $$2; exit}' go.mod 2>/dev/null)
# Every Go module in the tree: each directory holding a go.mod, skipping what
# the go command ignores (names starting with `.` or `_`, and testdata).
# `git ls-files` is not used because remote-% ships the tree without .git.
# The same discovery as the CI jobs that loop over modules. Recursive (`=`) so
# only the targets that use it pay for the walk.
# ./tools is pruned: its modules pin build tools and hold no Go source to lint or build.
MODULE_DIRS    = $(shell find . -mindepth 1 -type d \( -name '.*' -o -name '_*' -o -name testdata -o -path ./tools \) -prune \
			-o -name go.mod -printf '%h\n' | sort)
# The platforms the cross-arch CI job builds and vets every module for.
CROSS_PLATFORMS := linux/arm64 linux/386 windows/amd64 darwin/arm64 freebsd/amd64
GOSEC         := gosec
GOVULNCHECK   := govulncheck

# gosec exclusions. Keep identical to the -exclude flag in
# .github/workflows/ci.yml.
#   G103: unsafe calls; the proto codec is a fixed-layout zero-copy encoding
#   G104: unhandled errors; false positive on hash.Write, which returns none
#   G115: integer overflow on conversion; flagged conversions follow a bounds
#         check (MaxFrameSize / MaxReplicationPayloadBytes). This exclusion
#         hides new unbounded narrowing conversions, so review those by hand
#   G301: directory permissions; 0755 is intended for data dirs
#   G304: file path via variable; snapshot/WAL paths are built internally from
#         (shard, replica, index), never from a request
#   G306: file write permissions; 0644 for data files, secrets are written 0600
#   G404: weak random; the only math/rand use is election jitter, seeded from
#         crypto/rand, and is not a security primitive
GOSEC_EXCLUDE := G103,G104,G115,G301,G304,G306,G404

# `make install-trivy` installs TRIVY_VERSION into TOOLS_BIN; the toolchain
# image carries the same release.
# The scanner every trivy target runs: the repo-local install first, then PATH.
# Recursive for the same reason as GOLANGCI_BIN; empty when there is none, which
# check-trivy turns into a failure.
TRIVY = $(shell if [ -x '$(TOOLS_BIN)/trivy' ]; then \
			echo '$(TOOLS_BIN)/trivy'; \
		else command -v trivy 2>/dev/null; fi)

# Coverage floor enforced by every coverage target. The flags live in the
# run-coverage recipe below.
COVERAGE_THRESHOLD ?= 91
COVER_MIN     := $(COVERAGE_THRESHOLD)

# Docker
# DOCKER_TAG names the checkout (host and directory) in docker compose project
# names only, so two checkouts sharing a daemon -- including a remote one
# reached through DOCKER_HOST -- never share a compose project. Images are
# tagged by their inputs (TOOLCHAIN_TAG, IT_TAG). Derived, hence override.
override DOCKER_TAG := checkout-$(shell printf '%s:%s' "$$(uname -n)" "$$(pwd)" | cksum | cut -d' ' -f1)
# The one file that holds module credentials for the project forge (format:
# .devcontainer/.env.example). Gitignored and excluded from every build context.
MODULE_ENV_FILE := $(CURDIR)/.devcontainer/.env

# Package paths
PKG_PROTO       := ./pkg/proto/...
PKG_CONFIG      := ./pkg/config/...
PKG_QUEUE       := ./pkg/internal/queue/...
PKG_INVARIANT   := ./pkg/internal/invariant/...
PKG_LOGDB       := ./pkg/logdb/...
PKG_RAFT        := ./pkg/internal/raft/...
PKG_WALDB       := ./pkg/logdb/waldb/...
PKG_SEAL        := ./pkg/seal/...
PKG_RSM         := ./pkg/internal/rsm/...
PKG_SESSION     := ./pkg/internal/session/...
# Snapshot code has no package of its own: it is spread across the root
# package, the engine, the transport, rsm, raft, proto and the log databases.
# test-snapshot therefore selects by test name across all of them.
PKG_SNAPSHOT    := ./pkg/...
RUN_SNAPSHOT    := Snapshot|Import|Export
PKG_ENGINE      := ./pkg/internal/engine/...
PKG_REGISTRY    := ./pkg/internal/registry/...
PKG_TRANSPORT   := ./pkg/internal/transport/...
PKG_QUICRAFT    := ./pkg
PKG_ERRORS      := ./pkg
PKG_SM          := ./pkg/sm/...
PKG_SERVER      := ./pkg/internal/server/...
PKG_WRITEMODE   := ./pkg/writemode/...
PKG_BATCH       := ./pkg/batch/...
PKG_CRYPTO      := ./pkg/crypto/...

# Integration test paths
INT_TEST_DIR    := ./test/integration
# The SIGKILL acknowledged-write harness (#1301): integration-tagged, run by
# every integration target and shard beside INT_TEST_DIR.
CLUSTERPROOF_DIR := ./test/clusterproof
# The durable-by-default quorum-fsync test (#1309): integration-tagged, run by
# every integration target and shard beside INT_TEST_DIR.
DURABLE_DIR     := ./test/durable
IT_TEST_DIRS    := $(INT_TEST_DIR) $(CLUSTERPROOF_DIR) $(DURABLE_DIR)
# The rolling-upgrade harness (#1465): integration-tagged, but run only by
# test-upgrade, which builds the previous build first; not in IT_TEST_DIRS.
UPGRADE_DIR     := ./test/upgrade
# UPGRADE_FROM is the previous build test-upgrade upgrades from: a tag or a
# commit. Empty picks the newest v*-rc.* tag not at HEAD.
UPGRADE_FROM    ?=

# Performance comparison paths
PERF_DIR        := ./test/performance
PERF_DRAGONBOAT := $(PERF_DIR)/dragonboat
PERF_ETCD       := $(PERF_DIR)/etcd

# ============================================================================
# Primary targets
# ============================================================================

.PHONY: all
all: build test lint

.PHONY: build
build:
	$(GO) build $(GO_TAGS_FLAG) ./...
	@# The FIPS variant, so CI's build stage compiles both.
	$(FIPS_GOENV) GOFIPS140=$(FIPS_MODULE) CGO_ENABLED=0 $(GO) build $(GO_TAGS_FLAG) ./...

.PHONY: clean
clean:
	$(GO) clean ./...
	rm -rf $(COVER_DIR) $(BUILD_DIR)/quicraft *.log *.test *.out *.prof .build-cache
	rm -rf test/performance/openraft/target
	@# test/performance/profiles/ holds stored results and is not build output;
	@# clean leaves it alone.
	rm -f test/performance/perfcompare test/performance/perfcompare.remote
	rm -f test/performance/cmd/perfcompare/perfcompare
	rm -f test/performance/quicraft/*.prof test/performance/quicraft/*.test
	rm -f contrib/dragonboat/*.test

# ============================================================================
# Unit tests
# ============================================================================

# run-tests: run one test-<pkg> selection, failing when it selects no tests.
# Usage: $(call run-tests,<package pattern>[,<-run regexp>])
#
# `go test` passes when a -run regexp matches nothing, so the selection is
# listed first (same -race build, reused from cache) and an empty list fails.
define run-tests
	@listing=$$($(GO) test -race -list='$(or $(2),.)' $(1)) || { printf '%s\n' "$$listing"; exit 1; }; \
	if ! printf '%s\n' "$$listing" | grep -qE '^(Test|Example)'; then \
		echo "FAIL: $(1)$(if $(2), -run '$(2)') selects no tests"; exit 1; \
	fi
	$(GOTEST)$(if $(2), -run '$(2)') $(1)
endef

.PHONY: test
test:
	$(GOTEST) $(TEST_PKGS)

.PHONY: test-proto
test-proto:
	$(call run-tests,$(PKG_PROTO))

.PHONY: test-config
test-config:
	$(call run-tests,$(PKG_CONFIG))

.PHONY: test-queue
test-queue:
	$(call run-tests,$(PKG_QUEUE))

.PHONY: test-invariant
test-invariant:
	$(call run-tests,$(PKG_INVARIANT))

.PHONY: test-logdb
test-logdb:
	$(call run-tests,$(PKG_LOGDB))

.PHONY: test-raft
test-raft:
	$(call run-tests,$(PKG_RAFT))

.PHONY: test-waldb
test-waldb:
	$(call run-tests,$(PKG_WALDB))

.PHONY: test-seal
test-seal:
	$(call run-tests,$(PKG_SEAL))

.PHONY: test-rsm
test-rsm:
	$(call run-tests,$(PKG_RSM))

.PHONY: test-session
test-session:
	$(call run-tests,$(PKG_SESSION))

.PHONY: test-snapshot
test-snapshot:
	$(call run-tests,$(PKG_SNAPSHOT),$(RUN_SNAPSHOT))

.PHONY: test-engine
test-engine:
	$(call run-tests,$(PKG_ENGINE))

.PHONY: test-registry
test-registry:
	$(call run-tests,$(PKG_REGISTRY))

.PHONY: test-transport
test-transport:
	$(call run-tests,$(PKG_TRANSPORT))

.PHONY: test-quicraft
test-quicraft:
	$(call run-tests,$(PKG_QUICRAFT))

.PHONY: test-errors
test-errors:
	$(call run-tests,$(PKG_ERRORS))

.PHONY: test-sm
test-sm:
	$(call run-tests,$(PKG_SM))

.PHONY: test-server
test-server:
	$(call run-tests,$(PKG_SERVER))

.PHONY: test-writemode
test-writemode:
	$(call run-tests,$(PKG_WRITEMODE))

.PHONY: test-batch
test-batch:
	$(call run-tests,$(PKG_BATCH))

.PHONY: test-crypto
test-crypto:
	$(call run-tests,$(PKG_CRYPTO))

# test-clusterproof: three replica processes, one random replica SIGKILLed
# and restarted per cycle and all three at once in every fourth cycle, under
# concurrent writes and reads; every acknowledged write must be on every
# replica (#1301). Flags via CLUSTERPROOF_ARGS, e.g.
# CLUSTERPROOF_ARGS='-clusterproof.cycles=50 -clusterproof.seed=7'.
# CLUSTERPROOF_TIMEOUT is go test's -timeout: 600s fits the default 10
# cycles; the consensus nightly passes a longer one for its 50.
CLUSTERPROOF_TIMEOUT ?= 600s
.PHONY: test-clusterproof
test-clusterproof:
	$(GOTEST) -tags=integration -timeout=$(CLUSTERPROOF_TIMEOUT) $(CLUSTERPROOF_DIR)/... $(if $(CLUSTERPROOF_ARGS),-args $(CLUSTERPROOF_ARGS))

# integration-test-clusterproof-harness: the SPEC row's feature target; the
# harness runs its replicas as host processes, so it needs no container.
.PHONY: integration-test-clusterproof-harness
integration-test-clusterproof-harness: test-clusterproof

# integration-test-clusterproof-ci: the clusterproof-ci SPEC row's feature
# target (#1302): the ci.yml wiring tests (path scope, push to main, the kept
# harness log) and then the harness itself, whose ack-before-commit check
# proves a lost acknowledged write fails the run. Host processes, no container.
.PHONY: integration-test-clusterproof-ci
integration-test-clusterproof-ci:
	$(GOTEST) -timeout=120s -run '^TestClusterproofCI|^TestCIGateTiersMatchTheJobs$$' ./test/buildgates/
	$(MAKE) test-clusterproof

# The release SBOM feature uses host Go builds, a temporary signing fixture
# and the actual release generator on a clean checkout (no Docker or private
# release key is needed for this proof).
.PHONY: integration-test-sbom
integration-test-sbom:
	$(call run-tests,./test/buildgates,^TestReleaseSBOM)
	@set -eu; \
	work=$$(mktemp -d); trap 'rm -rf "$$work"' EXIT; \
	read -r version < VERSION; \
	commit=$$(git rev-parse HEAD); \
	python3 scripts/release-sbom.py generate "$$work/sboms" "v$$version" "$$commit"

# test-upgrade: builds the node program against UPGRADE_FROM and against this
# tree, then restarts three replicas from the old build onto the new one over
# the same directories under constant writes; every acknowledged write must
# be on every replica (#1465). Fails, never skips, when UPGRADE_FROM does not
# resolve (git fetch --tags first).
# UPGRADE_FROM reaches the recipe as data: exported through $(value ...) and
# read as the quoted shell variable UPGRADE_REF, never substituted into the
# recipe text, so neither make nor the shell runs any part of it (#1512).
.PHONY: test-upgrade
test-upgrade: export override UPGRADE_REF := $(value UPGRADE_FROM)
test-upgrade:
	@out=$$(mktemp -d) && trap 'rm -rf "$$out"' EXIT && \
	envs=$$(./test/upgrade/build.sh "$$UPGRADE_REF" "$$out") && \
	echo "$$envs" && \
	env $$envs $(GOTEST) -tags=integration -timeout=1200s $(UPGRADE_DIR)/...

# ============================================================================
# Integration tests (always run in devcontainer)
# ============================================================================

# Host targets: build the devcontainer image quietly, then run the tests in it.

# The CI stage: IT_CMD in the devcontainer integration image, under the
# hardened compose service (read-only, no network, no capabilities), in its
# own compose project, torn down with its volumes however the run ends.
.PHONY: integration-test
integration-test: docker-build-it
	@echo "==> Running integration tests in $(IT_IMAGE) (project $(IT_PROJECT))..."
	@status=0; \
	GO_QUICRAFT_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' \
		run --rm integration $(IT_CMD) || status=$$?; \
	$(if $(filter 1,$(IT_WALSYNC)),if [ $$status -eq 0 ]; then :; $(IT_WALSYNC_RUN) fi;) \
	GO_QUICRAFT_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' \
		down --volumes >/dev/null 2>&1 || true; \
	exit $$status

.PHONY: integration-test-raft
integration-test-raft: docker-build-it
	@echo "==> Running raft integration tests in $(IT_IMAGE)..."
	@$(call IT_SUITE_RUN,600s,$(INT_TEST_DIR)/raft/...)

.PHONY: integration-test-host
integration-test-host: docker-build-it
	@echo "==> Running host integration tests in $(IT_IMAGE)..."
	@$(call IT_SUITE_RUN,600s,$(INT_TEST_DIR)/host/...)

.PHONY: integration-test-e2e
integration-test-e2e: docker-build-it
	@echo "==> Running e2e integration tests in $(IT_IMAGE)..."
	@$(call IT_SUITE_RUN,600s,$(INT_TEST_DIR)/e2e/...)

# Internal targets, run inside the devcontainer.

# -p 1 serializes packages: concurrent multi-node QUIC clusters under -race
# starve the CPU and make the 30s snapshot catch-up waits flake.
.PHONY: _integration-test
_integration-test:
	# 900s: -p 1 shares one deadline and linearizability alone takes ~305s.
	$(GOTEST) -tags=integration -timeout=900s -p 1 $(INT_TEST_DIR)/... $(CLUSTERPROOF_DIR)/... $(DURABLE_DIR)/...

.PHONY: _integration-test-raft
_integration-test-raft:
	$(GOTEST) -tags=integration $(INT_TEST_DIR)/raft/...

.PHONY: _integration-test-host
_integration-test-host:
	$(GOTEST) -tags=integration $(INT_TEST_DIR)/host/...

.PHONY: _integration-test-e2e
_integration-test-e2e:
	$(GOTEST) -tags=integration $(INT_TEST_DIR)/e2e/...

.PHONY: integration-test-linearizability
integration-test-linearizability: docker-build-it
	@echo "==> Running linearizability tests in $(IT_IMAGE)..."
	@$(call IT_SUITE_RUN,600s,$(INT_TEST_DIR)/linearizability/...)

.PHONY: _integration-test-linearizability
_integration-test-linearizability:
	$(GOTEST) -tags=integration -timeout=600s $(INT_TEST_DIR)/linearizability/...

# The integration command on the host: the IT_CMD that `make integration-test`
# runs in the image for the `integration` job in .github/workflows/ci.yml.
# Unlike _integration-test: no -v (large
# logs), and 1800s because shared runners are slower and -p 1 shares one
# deadline.
.PHONY: ci-integration
ci-integration:
	$(GO) test -race -count=1 -tags=integration -timeout=1800s -p 1 $(INT_TEST_DIR)/... $(CLUSTERPROOF_DIR)/... $(DURABLE_DIR)/...

# Network partitions between live replicas. Needs the quicraft_netfault tag,
# which compiles the transport's send-path drop hook in. Every test asserts
# netfault.BlockedCount() is non-zero, so a missing tag fails loudly. -p 1
# because the injector state is process-global.
#
# NETFAULT_PKGS lists every package with a quicraft_netfault test. Packages run
# whole (no -run filter); the recipe fails if a tagged package is missing here.
# NETFAULT_EVIDENCE_RUN picks the tests of FAULT_LIN_PKGS that start no
# cluster (the recovery evidence checks), so a pull request runs them; the
# real-time fault cases stay in ci-fault-linearizability. The recipe fails if
# the pattern matches no test.
# The transport's netfault tests are untagged files that switch on the tagged
# netfault_on.go, so the check scans NETFAULT_SRC_DIRS for any tagged file.
NETFAULT_SRC_DIRS := ./pkg/internal/transport
NETFAULT_EVIDENCE_RUN := ^TestFaults_(Recovery|CountingJoiner|Inversions)
NETFAULT_PKGS := $(INT_TEST_DIR)/e2e/... $(INT_TEST_DIR)/host/... ./pkg/internal/transport/...

.PHONY: ci-netfault
ci-netfault:
	@missing=""; \
	for d in $$( { grep -rl --include='*_test.go' '^//go:build.*quicraft_netfault' $(INT_TEST_DIR); grep -rl --include='*.go' '^//go:build.*quicraft_netfault' $(NETFAULT_SRC_DIRS); } | xargs -r -n1 dirname | sort -u); do \
		case " $(NETFAULT_PKGS) $(FAULT_LIN_PKGS) " in *" $$d/... "*) ;; *) missing="$$missing $$d" ;; esac; \
	done; \
	if [ -n "$$missing" ]; then \
		echo "FAIL: quicraft_netfault tests in packages missing from NETFAULT_PKGS:$$missing"; exit 1; \
	fi
	@set -e; \
	listed=$$($(GO) test -tags='integration quicraft_netfault' -list '$(NETFAULT_EVIDENCE_RUN)' $(FAULT_LIN_PKGS) | grep '^Test' || true); \
	if [ -z "$$listed" ]; then \
		echo "FAIL: NETFAULT_EVIDENCE_RUN matches no test in $(FAULT_LIN_PKGS)"; exit 1; \
	fi; \
	echo "==> fault-evidence tests that start no cluster:"; echo "$$listed" | sed 's/^/    /'
	$(GO) test -race -count=1 -tags='integration quicraft_netfault' -timeout=1800s -p 1 \
		$(NETFAULT_PKGS)
	$(GO) test -race -count=1 -tags='integration quicraft_netfault' -timeout=300s -p 1 \
		-run '$(NETFAULT_EVIDENCE_RUN)' $(FAULT_LIN_PKGS)

# Linearizability under live faults (docs/plans/1466.md slice 3): loss, delay,
# duplication, reordering and partitions between live replicas, with
# membership churn, snapshot recovery and leadership transfer. Real-time
# faults, so not in the pull-request gate: ci-netfault leaves this package to
# this target. Replay a failure with QUICRAFT_FAULT_SEED=<logged seed>. -v keeps
# the seed and history lines of a passing run.
FAULT_LIN_PKGS := $(INT_TEST_DIR)/linearizability/...

.PHONY: ci-fault-linearizability
ci-fault-linearizability:
	$(GO) test -v -race -count=1 -tags='integration quicraft_netfault' -timeout=1800s -p 1 \
		-run '^TestFaults_' $(FAULT_LIN_PKGS)

# The long fault run of a release candidate (docs/plans/1466.md slice 5): the
# consensus nightly's suites in rounds for EVIDENCE_SECONDS, from
# EVIDENCE_SEED (default: the clock, printed in the result). It writes
# $(EVIDENCE_OUT)/job-$(EVIDENCE_JOB).json. A candidate needs 12 jobs of
# 5 hours on its tag, each with its own EVIDENCE_JOB and EVIDENCE_SEED;
# scripts/candidate-evidence.py record joins them.
EVIDENCE_SECONDS ?= 18000
EVIDENCE_JOB ?= 1
EVIDENCE_SEED ?= $(shell date +%s)000001
EVIDENCE_OUT ?= $(BUILD_DIR)/candidate-evidence

.PHONY: candidate-evidence
candidate-evidence:
	python3 scripts/candidate-evidence.py run --seconds "$(EVIDENCE_SECONDS)" --job "$(EVIDENCE_JOB)" \
		--base-seed "$(EVIDENCE_SEED)" --out "$(EVIDENCE_OUT)"

# ============================================================================
# Benchmarks
# ============================================================================

.PHONY: bench-proto
bench-proto:
	$(GOBENCH) $(PKG_PROTO)

.PHONY: bench-raft
bench-raft:
	$(GOBENCH) $(PKG_RAFT)

.PHONY: bench-waldb
bench-waldb:
	$(GOBENCH) $(PKG_WALDB)

.PHONY: bench-engine
bench-engine:
	$(GOBENCH) $(PKG_ENGINE)

.PHONY: bench-registry
bench-registry:
	$(GOBENCH) $(PKG_REGISTRY)

.PHONY: bench-seal
bench-seal:
	$(GOBENCH) $(PKG_SEAL)

.PHONY: bench-transport
bench-transport:
	$(GOBENCH) $(PKG_TRANSPORT)

.PHONY: bench-quicraft
bench-quicraft:
	$(GOBENCH) $(PKG_QUICRAFT)

.PHONY: bench-server
bench-server:
	$(GOBENCH) $(PKG_SERVER)

.PHONY: bench-writemode
bench-writemode:
	$(GOBENCH) $(PKG_WRITEMODE)

.PHONY: bench-batch
bench-batch:
	$(GOBENCH) $(PKG_BATCH)

.PHONY: bench-crypto
bench-crypto:
	$(GOBENCH) $(PKG_CRYPTO)

# Every bench-<pkg> target, one after another also under `make -j`: packages
# that share the machine would measure each other.
.PHONY: bench
bench: bench-proto bench-raft bench-waldb bench-engine bench-registry \
	bench-seal bench-transport bench-quicraft bench-server bench-writemode \
	bench-batch bench-crypto
ifneq ($(filter bench,$(MAKECMDGOALS)),)
.NOTPARALLEL:
endif

# The log memory limits at their planned sizes, on running hosts: 1,000 shards
# on one host, and three hosts with one stopped and snapshots failing. Not part
# of `bench`: it writes several GiB under TMPDIR and holds as much memory. See
# docs/testing/benchmarking.md.
.PHONY: bench-log-memory
bench-log-memory:
	$(GO) test -run='^$$' -bench='^BenchmarkLogMemory_' -benchtime=1x -count=1 -timeout=60m ./test/logmemory

# ----------------------------------------------------------------------------
# Regression-grade benchmarking (release gate)
#
# The bench-<pkg> targets above are single-run smoke tests and cannot detect a
# regression. bench-compare builds baseline and current test binaries with the
# same toolchain, interleaves them over many rounds at a fixed iteration count,
# and compares the distributions with benchstat. Binaries run locally, or on
# PERF_HOST when set. See docs/testing/benchmarking.md.
# ----------------------------------------------------------------------------

BENCH_SCRIPT   := scripts/bench-compare.sh

# Git ref to compare the working tree against.
BASELINE       ?= origin/main
# Where the benchmark binaries run: unset for this machine, or an ssh
# destination (user@host) for a quiet dedicated host.
PERF_HOST      ?=
# Hot path: append (raft log), replicate (proto codec), apply (engine).
BENCH_PKGS     ?= ./pkg/internal/raft/ ./pkg/internal/engine/ ./pkg/proto/
BENCH_FILTER   ?= .
BENCH_ROUNDS   ?= 8
BENCH_ITERS    ?= 100000x
BENCH_TIMEOUT  ?= 30m

# $(value ...) passes these through unexpanded, so a filter such as
# 'BenchmarkA$|BenchmarkB$' keeps its '$|' instead of make expanding it.
BENCH_ENV = BASELINE='$(value BASELINE)' PERF_HOST='$(value PERF_HOST)' \
            BENCH_PKGS='$(value BENCH_PKGS)' BENCH_FILTER='$(value BENCH_FILTER)' \
            BENCH_ROUNDS='$(value BENCH_ROUNDS)' BENCH_ITERS='$(value BENCH_ITERS)' \
            BENCH_TIMEOUT='$(value BENCH_TIMEOUT)'

.PHONY: bench-compare
bench-compare:
	@$(BENCH_ENV) $(BENCH_SCRIPT) compare

# BASELINE_REF pins the stored baseline to a committed revision; a baseline
# from a dirty tree is not reproducible.
.PHONY: bench-baseline
bench-baseline:
	@$(BENCH_ENV) BASELINE_REF='$(BASELINE_REF)' BASELINE_LABEL='$(BASELINE_LABEL)' \
		$(BENCH_SCRIPT) baseline

.PHONY: install-benchstat
install-benchstat:
	@echo "==> Installing benchstat..."
	$(GO) install golang.org/x/perf/cmd/benchstat@$(BENCHSTAT_VERSION)

# ============================================================================
# Fuzz Testing
# ============================================================================

# Per-target budget for the fuzz-<pkg> targets: a duration or an execution
# count (`FUZZ_TIME=20000x`).
FUZZ_TIME     ?= 60s
FUZZ_TAGS     := -tags=quicraft_fuzz

# Shell functions shared by the mutation-fuzzing recipes. `go test -fuzz`
# takes one package and a pattern matching one target, so targets run singly:
#
#   fuzz_targets <pkg>              prints the fuzz targets in <pkg>; fails if
#                                   the package does not build or has none
#   fuzz_run <pkg> <target> <flag>… mutation-fuzzes one target; -run='^$'
#                                   skips the unit tests
FUZZ_SH = \
	fuzz_targets() { \
		listing=$$($(GO) test $(FUZZ_TAGS) -list='^Fuzz' "$$1") || return 1; \
		found=""; \
		for name in $$listing; do \
			case "$$name" in Fuzz*) found="$$found $$name" ;; esac; \
		done; \
		if [ -z "$$found" ]; then \
			echo "FAIL: no fuzz targets found in $$1" >&2; return 1; \
		fi; \
		echo $$found; \
	}; \
	fuzz_run() { \
		pkg=$$1; target=$$2; shift 2; \
		$(GO) test $(FUZZ_TAGS) -count=1 -run='^$$' -fuzz="^$$target\$$" "$$@" "$$pkg"; \
	}

# fuzz-pkg: mutation-fuzz every target in one package for FUZZ_TIME each,
# stopping at the first failure so its reproducer is the last thing printed.
# Usage: $(call fuzz-pkg,<package>)
define fuzz-pkg
	@set -u; $(FUZZ_SH); \
	targets=$$(fuzz_targets $(1)) || exit 1; \
	for t in $$targets; do \
		echo "==> $(1) $$t"; \
		fuzz_run $(1) "$$t" -fuzztime=$(FUZZ_TIME) || exit 1; \
	done
endef

# fuzz-list and fuzz-one: one package's fuzz targets, and one target alone,
# for a caller that runs each target by itself, so that a target which stops
# keeps the rest of its package from running no less (the consensus nightly).
#   make -s fuzz-list FUZZ_PKG=./pkg/internal/raft
#   make fuzz-one FUZZ_PKG=./pkg/internal/raft FUZZ_TARGET=FuzzX FUZZ_TIME=360s
.PHONY: fuzz-list
fuzz-list:
	@set -u; $(FUZZ_SH); \
	if [ -z "$(FUZZ_PKG)" ]; then echo "fuzz-list: FUZZ_PKG is required" >&2; exit 2; fi; \
	fuzz_targets "$(FUZZ_PKG)"

.PHONY: fuzz-one
fuzz-one:
	@set -u; $(FUZZ_SH); \
	if [ -z "$(FUZZ_PKG)" ] || [ -z "$(FUZZ_TARGET)" ]; then echo "fuzz-one: FUZZ_PKG and FUZZ_TARGET are required" >&2; exit 2; fi; \
	echo "==> $(FUZZ_PKG) $(FUZZ_TARGET)"; \
	fuzz_run "$(FUZZ_PKG)" "$(FUZZ_TARGET)" -fuzztime=$(FUZZ_TIME)

.PHONY: fuzz-proto
fuzz-proto:
	$(call fuzz-pkg,./pkg/proto)

.PHONY: fuzz-transport
fuzz-transport:
	$(call fuzz-pkg,./pkg/internal/transport)

.PHONY: fuzz-waldb
fuzz-waldb:
	$(call fuzz-pkg,./pkg/logdb/waldb)

.PHONY: fuzz-seal
fuzz-seal:
	$(call fuzz-pkg,./pkg/seal)

.PHONY: fuzz-session
fuzz-session:
	$(call fuzz-pkg,./pkg/internal/session)

.PHONY: fuzz-raft
fuzz-raft:
	$(call fuzz-pkg,./pkg/internal/raft)

.PHONY: fuzz-batch
fuzz-batch:
	$(call fuzz-pkg,./pkg/batch)

.PHONY: fuzz-shamir
fuzz-shamir:
	$(call fuzz-pkg,./pkg/crypto/shamir)

.PHONY: fuzz-engine
fuzz-engine:
	$(call fuzz-pkg,./pkg/internal/engine)

.PHONY: fuzz-revocation
fuzz-revocation:
	$(call fuzz-pkg,./pkg/internal/transport/revocation)

.PHONY: fuzz-kv
fuzz-kv:
	$(call fuzz-pkg,./pkg/sm/kv)

.PHONY: fuzz-rsm
fuzz-rsm:
	$(call fuzz-pkg,./pkg/internal/rsm)

.PHONY: fuzz-host
fuzz-host:
	$(call fuzz-pkg,./pkg)

.PHONY: fuzz-all
fuzz-all: fuzz-host fuzz-proto fuzz-transport fuzz-waldb fuzz-seal fuzz-session fuzz-raft \
          fuzz-batch fuzz-shamir fuzz-engine fuzz-revocation fuzz-kv fuzz-rsm

# CI parity: identical to the `fuzz-seeds` job in .github/workflows/ci.yml.
# -run=Fuzz without -fuzz runs each target over its seeds and committed corpus
# once, deterministically. Covers ./... so a new fuzz target is never missed.
.PHONY: ci-fuzz-seeds
ci-fuzz-seeds:
	$(GO) test -race -count=1 $(FUZZ_TAGS) -run=Fuzz ./...

# ============================================================================
# Bounded mutation fuzzing — the release gate
#
# A short regression pass per target, not a search; fuzz.yml, dispatched by
# hand, does the searching. The budget is an execution count (-fuzztime=<N>x) because a
# duration budget can end in a spurious "context deadline exceeded" at shutdown.
# -parallel=2 keeps concurrent gates on one runner from starving each other.
# ============================================================================

FUZZ_MUT_PKGS ?= ./pkg ./pkg/proto ./pkg/internal/transport ./pkg/internal/session \
                 ./pkg/internal/raft ./pkg/logdb/waldb ./pkg/seal ./pkg/batch \
                 ./pkg/crypto/shamir ./pkg/internal/engine \
                 ./pkg/internal/transport/revocation ./pkg/sm/kv \
                 ./pkg/internal/rsm
# Each budget is fuzz.yml's depth divided by FUZZ_MUT_DIVISOR.
FUZZ_MUT_DIVISOR ?= 6

.PHONY: ci-fuzz-mutation
ci-fuzz-mutation:
	@set -u; overall=0; $(FUZZ_SH); \
	budget() { \
		case "$$1" in \
		  ./pkg/proto)              base=4000000 ;; \
		  ./pkg/internal/transport) base=1700000 ;; \
		  ./pkg/internal/session)   base=3400000 ;; \
		  ./pkg/internal/raft)      base=680000 ;; \
		  ./pkg/logdb/waldb)        base=2000000 ;; \
		  ./pkg/seal)               base=2500 ;; \
		  ./pkg/batch)              base=700000 ;; \
		  ./pkg/crypto/shamir)      base=450000 ;; \
		  ./pkg/internal/engine)    base=480000 ;; \
		  ./pkg/internal/transport/revocation) base=380000 ;; \
		  ./pkg/sm/kv)              base=1500000 ;; \
		  ./pkg/internal/rsm)       base=6000 ;; \
		  ./pkg)                    base=160000 ;; \
		  *) echo "FAIL: no execution budget is calibrated for $$1 -- add one before adding the package to FUZZ_MUT_PKGS" >&2; return 1 ;; \
		esac; \
		case "$$2" in \
		  FuzzMessageFrameDecode) base=160000 ;; \
		  FuzzFrameHeaderUnmarshalCrash) base=4500 ;; \
		  FuzzSplitCombine) base=25000 ;; \
		  FuzzRecordRoundTrip|FuzzRecordDecodeCrash|FuzzSegmentReplayCrash|\
		  FuzzUnmarshalAddrMapCrash|FuzzUnmarshalRemovedMapCrash|FuzzReadWALFormat) base=20000 ;; \
		  FuzzReplayRecord|FuzzReplayMapBounds) base=400000 ;; \
		esac; \
		n=$$((base / $(FUZZ_MUT_DIVISOR))); \
		if [ "$$n" -lt 1 ]; then n=1; fi; \
		echo "$$n"; \
	}; \
	for pkg in $(FUZZ_MUT_PKGS); do \
		targets=$$(fuzz_targets "$$pkg") || { overall=1; continue; }; \
		for t in $$targets; do \
			n=$$(budget "$$pkg" "$$t") || { overall=1; break; }; \
			if ! fuzz_run "$$pkg" "$$t" -parallel=2 -fuzztime=$${n}x; then \
				echo "FAIL: $$pkg $$t"; overall=1; \
			fi; \
		done; \
		echo "ok $$pkg"; \
	done; \
	if [ $$overall -ne 0 ]; then exit 1; fi; \
	echo "All bounded mutation fuzz targets passed"

# ============================================================================
# ErrorFS I/O Error Injection
# ============================================================================

ERRFS_TAGS    := -tags=quicraft_errfs
ERRFS_PKGS    := ./test/errfs/...
GOERRFS       := $(GO) test $(ERRFS_TAGS) -race -count=1 -v

# Verbose developer run of the quicraft_errfs suite; -v shows which injection
# point failed. CI uses ci-errfs.
.PHONY: errfs-waldb
errfs-waldb:
	$(GOERRFS) $(ERRFS_PKGS)

# CI parity: identical to the `make ci-errfs` step of the `toolchain-suites` job
# in .github/workflows/ci.yml and the `errfs` gate in release-gates.yml. -race stays on because the tests inject I/O
# failures from concurrent goroutines.
.PHONY: ci-errfs
ci-errfs:
	$(GO) test -race -count=1 $(ERRFS_TAGS) $(ERRFS_PKGS)

# The mixed-version (rolling upgrade) test: three hosts on this build's wire
# window restarted one at a time onto the next build's. CI runs it when a pull
# request changes the transport, pkg/proto, pkg/wireswitch.go or the raft
# package, and on the full tier; release-gates.yml runs it as a gate (#1465).
.PHONY: ci-nextwire
#
# `go test` passes when -run matches nothing (a dropped tag, a renamed test),
# so the tagged build lists its selection first and every required test must
# be in it; then the run counts the passes (docs/testing/infrastructure.md).
NEXTWIRE_TESTS := TestNextWire_RollingUpgradeSwitchesOnlyOnceEveryReplicaRunsIt \
	TestNextWire_RollingUpgradeWithFsyncAndWritesDuringRestarts \
	TestNextWire_DowngradeBeforeTheSwitch \
	TestNextWire_RollingUpgradeEncrypted
.PHONY: ci-nextwire
ci-nextwire:
	@listing=$$($(GO) test -race -tags=quicraft_nextwire -list='^TestNextWire_' ./pkg/) || { printf '%s\n' "$$listing"; exit 1; }; \
	for t in $(NEXTWIRE_TESTS); do \
		if ! printf '%s\n' "$$listing" | grep -qx "$$t"; then \
			echo "FAIL: -tags=quicraft_nextwire ./pkg/ does not discover $$t"; exit 1; \
		fi; \
	done
	@out=$$($(GO) test -race -count=1 -v -tags=quicraft_nextwire ./pkg/ -run '^TestNextWire_' 2>&1); rc=$$?; \
	printf '%s\n' "$$out" | grep -E '^(--- |ok|FAIL|PASS)'; \
	[ $$rc -eq 0 ] || { printf '%s\n' "$$out" | tail -n 200; exit $$rc; }; \
	for t in $(NEXTWIRE_TESTS); do \
		if ! printf '%s\n' "$$out" | grep -qx -- "--- PASS: $$t ([0-9.]*s)"; then \
			echo "FAIL: $$t did not pass under -tags=quicraft_nextwire"; exit 1; \
		fi; \
	done

# ============================================================================
# Performance Comparison Benchmarks
# ============================================================================

PERF_CMD := $(PERF_DIR)/cmd/perfcompare
# The dragonboat engine is the fork github.com/jeremyhahn/dragonboat/v4, pinned
# in test/performance/dragonboat/go.mod.
#
# Stored results live under a machine profile, test/performance/profiles/<name>/
# (see test/performance/README.md). PERF_PROFILE is required by every target
# that reads or writes stored results and has no default; capture-env.sh
# records the machine's specs.
SYSTEMS ?= all
BENCHTIME ?= 30s
PERF_TIMEOUT ?= 3600s
PERF_EXTRA ?=
PERF_PROFILE ?=
# Systems to run and to cover in generated documents. Generation fails if a
# named system has no results, so narrow it explicitly:
#   make perf-generate PERF_PROFILE=<profile> PERF_SYSTEMS="quicraft dragonboat openraft"
PERF_SYSTEMS ?= all
# ssh destination for the remote targets, e.g. PERF_HOST=user@bench-host.example.
PERF_HOST ?=
# What perf-env records as the profile's host label and hardware class. The
# machine's own hostname is never recorded; the label defaults to the profile
# name and the class to empty, e.g. PERF_HARDWARE_CLASS="dual-socket server".
PERF_HOST_LABEL ?=
PERF_HARDWARE_CLASS ?=

PROFILE_DIR = profiles/$(PERF_PROFILE)

# Internal: common perfcompare flags.
PERF_FLAGS = --benchtime=$(BENCHTIME) --timeout=$(PERF_TIMEOUT) $(PERF_EXTRA)

# Internal: module credentials (GIT_CONFIG_* variables) for the benchmark image
# builds, from the environment or else the gitignored .devcontainer/.env.
# perfcompare passes them as a BuildKit secret and run-remote.sh sends them over
# stdin, so the token never appears on a command line or in an image. Without
# them, modules resolve from the public proxy only.
MODULE_AUTH_ENV = if [ -z "$${GIT_CONFIG_KEY_0:-}" ] && [ -f $(MODULE_ENV_FILE) ]; then \
	set -a; . $(MODULE_ENV_FILE); set +a; fi;
# Internal: every local perfcompare invocation, credentials staged.
PERFCOMPARE = cd $(PERF_DIR) && $(MODULE_AUTH_ENV) ./perfcompare

# Internal: refuse to run without a named profile.
REQUIRE_PROFILE = @if [ -z "$(PERF_PROFILE)" ]; then \
	echo "PERF_PROFILE is required (e.g. PERF_PROFILE=<profile>). Profiles: $$(ls $(PERF_DIR)/profiles 2>/dev/null | tr '\n' ' ')"; \
	exit 1; fi

.PHONY: perf-build
perf-build:
	cd $(PERF_DIR) && $(GO) build -o perfcompare ./cmd/perfcompare/

# ----------------------------------------------------------------------------
# Ad-hoc runs: print a report, store nothing, need no profile.
# ----------------------------------------------------------------------------
.PHONY: perf-quicraft
perf-quicraft: perf-build
	$(PERFCOMPARE) $(PERF_FLAGS) quicraft

.PHONY: perf-etcd
perf-etcd: perf-build
	$(PERFCOMPARE) $(PERF_FLAGS) etcd

.PHONY: perf-dragonboat
perf-dragonboat: perf-build
	$(PERFCOMPARE) $(PERF_FLAGS) dragonboat

.PHONY: perf-openraft
perf-openraft: perf-build
	$(PERFCOMPARE) $(PERF_FLAGS) openraft

.PHONY: perf-compare
perf-compare: perf-build
	$(PERFCOMPARE) $(PERF_FLAGS) $(SYSTEMS)

.PHONY: perf-compare-all
perf-compare-all: perf-build
	$(PERFCOMPARE) $(PERF_FLAGS) all

# ----------------------------------------------------------------------------
# Profile pipeline: run into a profile, then generate that profile's documents.
#
#   make perf-all PERF_PROFILE=<profile>
#   make perf-run PERF_PROFILE=<profile> PERF_SYSTEMS=etcd     # one engine
#   make perf-generate PERF_PROFILE=<profile>
# ----------------------------------------------------------------------------
.PHONY: perf-run
perf-run: perf-build
	$(REQUIRE_PROFILE)
	$(PERFCOMPARE) $(PERF_FLAGS) --profile=$(PROFILE_DIR) $(PERF_SYSTEMS)

# Regenerates <system>.md and every chart in the profile from its stored JSON.
# analysis.md is hand-written and is never touched.
.PHONY: perf-generate
perf-generate: perf-build
	$(REQUIRE_PROFILE)
	cd $(PERF_DIR) && ./perfcompare generate --profile=$(PROFILE_DIR) --systems=$(subst $(space),$(comma),$(strip $(PERF_SYSTEMS)))

.PHONY: perf-all
perf-all: perf-run perf-generate

# Capture a machine's specs into the profile: PERF_HOST if set, else this one.
.PHONY: perf-env
perf-env:
	$(REQUIRE_PROFILE)
	@mkdir -p $(PERF_DIR)/$(PROFILE_DIR)
	@if [ -n "$(PERF_HOST)" ]; then \
		ssh -o BatchMode=yes $(PERF_HOST) \
			"PERF_HOST_LABEL='$(PERF_HOST_LABEL)' PERF_HARDWARE_CLASS='$(PERF_HARDWARE_CLASS)' bash -s $(PERF_PROFILE)" \
			< $(PERF_DIR)/capture-env.sh > $(PERF_DIR)/$(PROFILE_DIR)/env.json; \
	else \
		PERF_HOST_LABEL='$(PERF_HOST_LABEL)' PERF_HARDWARE_CLASS='$(PERF_HARDWARE_CLASS)' \
			$(PERF_DIR)/capture-env.sh $(PERF_PROFILE) > $(PERF_DIR)/$(PROFILE_DIR)/env.json; \
	fi
	@cat $(PERF_DIR)/$(PROFILE_DIR)/env.json

# The whole pipeline on a remote machine: stage the tree, capture specs, run,
# fetch results and env.json into profiles/<name>/, regenerate documents.
#
#   make perf-remote PERF_HOST=user@host PERF_PROFILE=<profile>
#
# The remote run is detached; reattach with 'test/performance/run-remote.sh
# wait'. Knobs: BENCHTIME, PERF_TIMEOUT, PERF_SYSTEMS, BENCH_TMPDIR, REMOTE_DIR.
.PHONY: perf-remote
perf-remote:
	$(REQUIRE_PROFILE)
	@if [ -z "$(PERF_HOST)" ]; then \
		echo "PERF_HOST is required (e.g. PERF_HOST=user@host)"; exit 1; fi
	$(MODULE_AUTH_ENV) \
	PERF_HOST=$(PERF_HOST) PERF_PROFILE=$(PERF_PROFILE) PERF_SYSTEMS='$(PERF_SYSTEMS)' \
		BENCHTIME=$(BENCHTIME) PERF_TIMEOUT=$(PERF_TIMEOUT) \
		$(PERF_DIR)/run-remote.sh all

# Reattach to, or inspect, a run already in flight on PERF_HOST.
.PHONY: perf-remote-status
perf-remote-status:
	$(REQUIRE_PROFILE)
	@if [ -z "$(PERF_HOST)" ]; then \
		echo "PERF_HOST is required (e.g. PERF_HOST=user@host)"; exit 1; fi
	PERF_HOST=$(PERF_HOST) PERF_PROFILE=$(PERF_PROFILE) $(PERF_DIR)/run-remote.sh status

# ============================================================================
# Coverage
# ============================================================================

# check-coverage: fail if the profile is missing or empty, if no percentage can
# be read from it, or if coverage is below COVER_MIN. Without the first two
# checks an empty value makes the `bc` comparison error out and the gate pass.
# `/^total:/` avoids matching functions whose names contain "total".
# Usage: $(call check-coverage,profile.out,package-name)
define check-coverage
	@if [ ! -s $(1) ]; then \
		echo "FAIL: $(2) coverage profile $(1) is missing or empty; the test run produced no coverage data"; \
		exit 1; \
	fi; \
	COVERAGE=$$($(GO) tool cover -func=$(1) | awk '/^total:/ {print $$3}' | sed 's/%//'); \
	case "$${COVERAGE}" in \
		'' | *[!0-9.]* ) \
			echo "FAIL: $(2) coverage could not be read from $(1) (got '$${COVERAGE}')"; \
			exit 1 ;; \
	esac; \
	echo "$(2) coverage: $${COVERAGE}%"; \
	if awk -v c="$${COVERAGE}" -v m="$(COVER_MIN)" 'BEGIN { exit !(c < m) }'; then \
		echo "FAIL: $(2) coverage $${COVERAGE}% is below minimum $(COVER_MIN)%"; \
		exit 1; \
	fi
endef

# run-coverage: measure one scope's coverage and enforce COVER_MIN on it.
# Usage: $(call run-coverage,<label>,<package pattern>)
#
# -coverpkg is deliberately not passed: packages without tests already count at
# 0%, and -coverpkg would credit cross-package coverage and loosen the gate.
define run-coverage
	$(GOTEST) $(GO_TAGS_FLAG) -coverprofile=$(COVER_DIR)/$(1).out $(2)
	$(call check-coverage,$(COVER_DIR)/$(1).out,$(1))
endef

# SHARD and SHARDS pick one slice of a package list: `make coverage-shard
# SHARD=1 SHARDS=4` runs the second of four. The defaults are the whole list.
SHARD  ?= 0
SHARDS ?= 1

# check_shard is a recipe fragment: it exits 1, naming the target, unless
# SHARD and SHARDS are numbers and SHARD < SHARDS.
check_shard = case "$(SHARD):$(SHARDS)" in *[!0-9:]* | :* | *:) echo "FAIL: $@: SHARD and SHARDS must be numbers, got SHARD=$(SHARD) SHARDS=$(SHARDS)"; exit 1 ;; esac; \
	if [ "$(SHARD)" -ge "$(SHARDS)" ]; then echo "FAIL: $@: SHARD=$(SHARD) must be below SHARDS=$(SHARDS)"; exit 1; fi

# shard_deal is a pipeline stage: it reads "<package> <dir>" lines and prints
# the packages of shard SHARD of SHARDS. A package weighs the bytes of its
# _test.go files. Heaviest first (ties by name), each package goes to the
# lightest shard so far (ties to the lowest index). The deal depends only on
# the tree, so every shard computes the same split: the shards are disjoint
# and together hold every package, untested ones included.
shard_deal = while read -r p d; do printf '%s %s\n' "$$(cat "$$d"/*_test.go 2>/dev/null | wc -c)" "$$p"; done | \
	LC_ALL=C sort -k1,1nr -k2,2 | \
	awk -v s=$(SHARD) -v n=$(SHARDS) 'BEGIN { for (i = 0; i < n; i++) w[i] = 0 } { b = 0; for (i = 1; i < n; i++) if (w[i] < w[b]) b = i; w[b] += $$1; if (b == s) print $$2 }'

# shard_packages is a recipe fragment for $(call shard_packages,<go list
# flags>,<patterns>): it sets the shell variable pkgs to shard SHARD of SHARDS
# of the packages go list finds, dealt by shard_deal.
shard_packages = $(check_shard); \
	dirs=$$($(GO) list $(1) -f '{{.ImportPath}} {{.Dir}}' $(2)) || { echo "FAIL: $@: go list failed, so there is nothing to shard"; exit 1; }; \
	pkgs=$$(printf '%s\n' "$$dirs" | $(shard_deal)); \
	if [ -z "$$pkgs" ]; then echo "FAIL: $@: shard $(SHARD) of $(SHARDS) holds no package"; exit 1; fi

# The per-package -timeout of the -race unit run. Go's own default; CI raises
# it for a 4-core hosted runner.
COVER_TIMEOUT ?= 10m

# cover_shard_profile is shard $(1)'s profile in a run of SHARDS shards.
cover_shard_profile = $(COVER_DIR)/coverage-shard-$(1)-of-$(SHARDS).out

# The test stage is two pieces, so CI can run the -race unit run as parallel
# shards (ci.yml's unit and coverage jobs) and a developer runs the same
# targets in one go:
#   coverage-shard  one shard of the -race unit run, writing its profile
#   coverage-merge  joins the SHARDS profiles into total.out and gates it
# `make coverage` runs both with a single shard.
.PHONY: coverage
coverage: | $(COVER_DIR)
	@$(MAKE) --no-print-directory coverage-shard SHARD=0 SHARDS=1
	@$(MAKE) --no-print-directory coverage-merge SHARDS=1

.PHONY: coverage-shard
coverage-shard: | $(COVER_DIR)
	@$(call shard_packages,$(GO_TAGS_FLAG),$(TEST_PKGS)); \
	echo "==> coverage shard $(SHARD) of $(SHARDS): $$(printf '%s\n' "$$pkgs" | wc -l) packages"; \
	$(GOTEST) $(GO_TAGS_FLAG) -timeout=$(COVER_TIMEOUT) -coverprofile=$(call cover_shard_profile,$(SHARD)) $$pkgs

# The shards hold disjoint packages, so their profiles join by concatenation:
# one mode line, then every shard's blocks. Every one of the SHARDS profiles
# must be present and share the mode line, or the total would be wrong. The
# total is gated as one profile, and every package under pkg/ on its own.
.PHONY: coverage-merge
coverage-merge: | $(COVER_DIR)
	@$(check_shard); \
	out=$(COVER_DIR)/total.out; mode=""; i=0; \
	while [ $$i -lt $(SHARDS) ]; do \
		f=$(call cover_shard_profile,$$i); \
		[ -s "$$f" ] || { echo "FAIL: $@: $$f is missing or empty (make coverage-shard SHARD=$$i SHARDS=$(SHARDS))"; exit 1; }; \
		m=$$(head -n 1 "$$f"); \
		case "$$m" in mode:*) ;; *) echo "FAIL: $@: $$f does not start with a mode line"; exit 1 ;; esac; \
		if [ -z "$$mode" ]; then mode=$$m; printf '%s\n' "$$mode" > "$$out"; \
		elif [ "$$m" != "$$mode" ]; then echo "FAIL: $@: $$f has '$$m', shard 0 has '$$mode'"; exit 1; fi; \
		tail -n +2 "$$f" >> "$$out"; \
		i=$$((i + 1)); \
	done
	$(call check-coverage,$(COVER_DIR)/total.out,total)
	$(if $(strip $(GO_TEST_PKGS)),$(cover_pkg_gate_selected),$(cover_pkg_gate))

# The per-package gate. The profile holds only the packages the shards ran, so
# with GO_TEST_PKGS set it judges only those; a selection with nothing under
# pkg/ has no package to judge and passes.
cover_pkg_prefix = github.com/jeremyhahn/go-quicraft/pkg
cover_pkg_gate = scripts/check-coverage-packages.sh $(COVER_DIR)/total.out $(COVER_MIN) $(cover_pkg_prefix)
cover_pkg_gate_selected = @if grep -q '^$(cover_pkg_prefix)/' $(COVER_DIR)/total.out; then \
		$(cover_pkg_gate); \
	else echo "skip: GO_TEST_PKGS selects no package under $(cover_pkg_prefix)"; fi

# shard-packages prints shard SHARD of SHARDS of SHARD_PKGS under the tags
# SHARD_TAGS, one import path per line, for a workflow that runs go test
# itself (batch.yml's race-full). It deals packages as coverage-shard does.
SHARD_PKGS ?= $(TEST_PKGS)
SHARD_TAGS ?=

.PHONY: shard-packages
shard-packages:
	@$(call shard_packages,$(if $(strip $(SHARD_TAGS)),-tags='$(SHARD_TAGS)'),$(SHARD_PKGS)); \
	printf '%s\n' "$$pkgs"

# it-shard-packages prints shard SHARD of SHARDS of the integration packages
# (every directory under IT_TEST_DIRS with a test file), one per line, for
# ci.yml's integration shards to pass as IT_PKGS. It reads the tree, not go
# list, so the runner needs no Go toolchain: the suite runs in the image.
.PHONY: it-shard-packages
it-shard-packages:
	@$(check_shard); \
	dirs=$$(find $(IT_TEST_DIRS) -name '*_test.go' -printf '%h\n' | LC_ALL=C sort -u | while read -r d; do printf '%s %s\n' "$$d" "$$d"; done); \
	pkgs=$$(printf '%s\n' "$$dirs" | $(shard_deal)); \
	if [ -z "$$pkgs" ]; then echo "FAIL: $@: shard $(SHARD) of $(SHARDS) holds no package"; exit 1; fi; \
	printf '%s\n' "$$pkgs"

# `coverage` also holds every package under pkg/ to COVER_MIN, from the profile
# it writes, so no package hides under the total: CI's test stage is
# `make coverage`. coverage-packages is the old name.
.PHONY: coverage-packages
coverage-packages: coverage

# Prints the per-function coverage of the last `make coverage` and writes the
# annotated source as HTML. It runs no tests.
.PHONY: coverage-report
coverage-report:
	@[ -s $(COVER_DIR)/total.out ] || { echo "FAIL: $@: $(COVER_DIR)/total.out is missing or empty; run 'make coverage' first"; exit 1; }
	@$(GO) tool cover -func=$(COVER_DIR)/total.out
	@$(GO) tool cover -html=$(COVER_DIR)/total.out -o $(COVER_DIR)/total.html
	@echo "HTML report: $(COVER_DIR)/total.html"

.PHONY: coverage-proto
coverage-proto: | $(COVER_DIR)
	$(call run-coverage,proto,$(PKG_PROTO))

.PHONY: coverage-config
coverage-config: | $(COVER_DIR)
	$(call run-coverage,config,$(PKG_CONFIG))

.PHONY: coverage-queue
coverage-queue: | $(COVER_DIR)
	$(call run-coverage,queue,$(PKG_QUEUE))

.PHONY: coverage-invariant
coverage-invariant: | $(COVER_DIR)
	$(call run-coverage,invariant,$(PKG_INVARIANT))

.PHONY: coverage-logdb
coverage-logdb: | $(COVER_DIR)
	$(call run-coverage,logdb,$(PKG_LOGDB))

.PHONY: coverage-raft
coverage-raft: | $(COVER_DIR)
	$(call run-coverage,raft,$(PKG_RAFT))

.PHONY: coverage-waldb
coverage-waldb: | $(COVER_DIR)
	$(call run-coverage,waldb,$(PKG_WALDB))

.PHONY: coverage-seal
coverage-seal: | $(COVER_DIR)
	$(call run-coverage,seal,$(PKG_SEAL))

.PHONY: coverage-rsm
coverage-rsm: | $(COVER_DIR)
	$(call run-coverage,rsm,$(PKG_RSM))

.PHONY: coverage-session
coverage-session: | $(COVER_DIR)
	$(call run-coverage,session,$(PKG_SESSION))

.PHONY: coverage-engine
coverage-engine: | $(COVER_DIR)
	$(call run-coverage,engine,$(PKG_ENGINE))

.PHONY: coverage-registry
coverage-registry: | $(COVER_DIR)
	$(call run-coverage,registry,$(PKG_REGISTRY))

.PHONY: coverage-transport
coverage-transport: | $(COVER_DIR)
	$(call run-coverage,transport,$(PKG_TRANSPORT))

.PHONY: coverage-quicraft
coverage-quicraft: | $(COVER_DIR)
	$(call run-coverage,quicraft,$(PKG_QUICRAFT))

.PHONY: coverage-errors
coverage-errors: | $(COVER_DIR)
	$(call run-coverage,errors,$(PKG_ERRORS))

.PHONY: coverage-sm
coverage-sm: | $(COVER_DIR)
	$(call run-coverage,sm,$(PKG_SM))

.PHONY: coverage-server
coverage-server: | $(COVER_DIR)
	$(call run-coverage,server,$(PKG_SERVER))

.PHONY: coverage-writemode
coverage-writemode: | $(COVER_DIR)
	$(call run-coverage,writemode,$(PKG_WRITEMODE))

.PHONY: coverage-batch
coverage-batch: | $(COVER_DIR)
	$(call run-coverage,batch,$(PKG_BATCH))

.PHONY: coverage-crypto
coverage-crypto: | $(COVER_DIR)
	$(call run-coverage,crypto,$(PKG_CRYPTO))

$(COVER_DIR):
	mkdir -p $(COVER_DIR)

# ============================================================================
# FIPS
#
#
# Every target below runs twice, under the certified module version
# (FIPS_MODULE) and under `latest`; a failure of either run fails the target.
#
# build-fips compiles the tree under the Go Cryptographic Module with and
# without the `fips` tag. It runs no crypto and makes no compliance claim.
#
# verify-fips runs the tests under GODEBUG=fips140=only, which rejects every
# non-approved algorithm at use. `on` would still permit MD5, SHA-1 and
# arbitrary-IV AES-GCM, so do not weaken it or add exclusions to route around a
# failure. The QUIC transport passes under `only` and stays inside this gate.
#
# verify-fips-exempt runs pkg/internal/transport/revocation under
# GODEBUG=fips140=on. OCSP CertID is SHA-1 by definition (RFC 6960 section
# 4.1.1), an identifier inside golang.org/x/crypto/ocsp. Revocation Mode: crl
# never reaches it. The exemption is recorded in
# docs/quic-transport/architecture.md.
#
# verify-fips excludes exactly the tree verify-fips-exempt runs, so a new
# package is inside the approved-only gate by default
# (test/buildgates/fips_gate_test.go enforces this). Each run stops when the
# package list fails or is empty: `go test` without a package would test only the
# current directory.
#
# verify-fips allows a package 2700s: ./pkg needs about 5 minutes on a hosted
# runner and went past 1800 s on a busy self-hosted one.
# ============================================================================

# The one package tree outside the approved-only gate.
FIPS_EXCLUDED := github.com/jeremyhahn/go-quicraft/pkg/internal/transport/revocation

.PHONY: build-fips
build-fips:
	$(FIPS_GOENV) GOFIPS140=$(FIPS_MODULE) CGO_ENABLED=0 $(GO) build -ldflags="$(LDFLAGS)" ./...
	$(FIPS_GOENV) GOFIPS140=$(FIPS_MODULE) CGO_ENABLED=0 $(GO) build -tags fips -ldflags="$(LDFLAGS)" ./...
	GOFIPS140=latest CGO_ENABLED=0 $(GO) build -ldflags="$(LDFLAGS)" ./...
	GOFIPS140=latest CGO_ENABLED=0 $(GO) build -tags fips -ldflags="$(LDFLAGS)" ./...

.PHONY: verify-fips
verify-fips:
	@echo "==> GOFIPS140=$(FIPS_MODULE), then latest: GODEBUG=fips140=only, -tags fips, excluding $(FIPS_EXCLUDED)/..."
	pkgs=$$($(FIPS_GOENV) $(GO) list -tags fips ./...) && \
		pkgs=$$(printf '%s\n' "$$pkgs" | grep -v '^$(FIPS_EXCLUDED)') && test -n "$$pkgs" || \
		{ echo "verify-fips: go list failed or left no package to test" >&2; exit 1; }; \
	$(FIPS_GOENV) GOFIPS140=$(FIPS_MODULE) GODEBUG=fips140=only $(GO) test -tags fips -timeout=2700s $$pkgs
	pkgs=$$($(GO) list -tags fips ./...) && \
		pkgs=$$(printf '%s\n' "$$pkgs" | grep -v '^$(FIPS_EXCLUDED)') && test -n "$$pkgs" || \
		{ echo "verify-fips: go list failed or left no package to test" >&2; exit 1; }; \
	GOFIPS140=latest GODEBUG=fips140=only $(GO) test -tags fips -timeout=2700s $$pkgs

.PHONY: verify-fips-exempt
verify-fips-exempt:
	@echo "==> GOFIPS140=$(FIPS_MODULE), then latest: GODEBUG=fips140=on, -tags fips, $(FIPS_EXCLUDED) (exempt from only; see above)"
	$(FIPS_GOENV) GOFIPS140=$(FIPS_MODULE) GODEBUG=fips140=on $(GO) test -tags fips -timeout=900s \
		$(FIPS_EXCLUDED)/...
	GOFIPS140=latest GODEBUG=fips140=on $(GO) test -tags fips -timeout=900s \
		$(FIPS_EXCLUDED)/...

# ============================================================================
# CI pipeline
# Runs fmt, vet, lint, security scans, build, and tests.
# Requires: golangci-lint, gosec, govulncheck, trivy, nancy
# ============================================================================

.PHONY: ci
# nancy is not included: it needs OSS Index credentials, and govulncheck and
# trivy cover the same ground. Run `make nancy` where credentials exist.
ci: fmt no-mutants check-tool-versions vet lint lint-gates security build test
	@echo "CI pipeline passed"

# ============================================================================
# Analyser-version guard
#
# The CI workflows and devcontainer Dockerfiles carry literal golangci-lint
# pins because they cannot read a make variable. This fails if any pin differs
# from GOLANGCI_VERSION, since an analyser of another version gates on a
# different rule set. Finding no pins at all is also a failure.
# check-lint-toolchain covers the other half: which Go built the binary.
# ============================================================================
.PHONY: check-tool-versions
check-tool-versions: check-lint-toolchain
	@pins=$$(git grep -hoE 'golangci-lint(@|.* )v[0-9]+\.[0-9]+\.[0-9]+' -- \
		.github build/docker/devcontainer Makefile | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | sort -u); \
	count=$$(printf '%s\n' "$$pins" | grep -c . || true); \
	if [ "$$count" -lt 1 ]; then \
		echo "FAIL: found no golangci-lint version pins at all."; \
		echo "      Discovery has broken and this gate is verifying nothing."; \
		exit 1; \
	fi; \
	if [ "$$pins" != "$(GOLANGCI_VERSION)" ]; then \
		echo "FAIL: golangci-lint pins disagree with GOLANGCI_VERSION=$(GOLANGCI_VERSION):"; \
		git grep -nE 'golangci-lint(@|.* )v[0-9]+\.[0-9]+\.[0-9]+' -- \
			.github build/docker/devcontainer Makefile; \
		echo ""; \
		echo "Every literal pin must equal GOLANGCI_VERSION. A developer or a"; \
		echo "container linting on a different version gates on a different rule"; \
		echo "set from CI while looking like it passed the same gate."; \
		exit 1; \
	fi; \
	echo "golangci-lint pins agree ($(GOLANGCI_VERSION))"

# ============================================================================
# Analyser build-toolchain guard
#
# An analyser built by an older Go cannot analyse a module targeting a newer
# one, even at the pinned version. This reads the build toolchain from the
# binary's `--version` output ("built with goX.Y.Z"), compares it to the
# module's `go` directive, and prints the fix on a mismatch. staticcheck runs
# inside golangci-lint, so it needs no separate guard.
# ============================================================================
.PHONY: check-lint-toolchain
check-lint-toolchain:
	@bin='$(GOLANGCI_BIN)'; \
	want='$(GOLANGCI_VERSION)'; \
	need='$(GO_DIRECTIVE)'; \
	if [ -z "$$bin" ]; then \
		echo "FAIL: no golangci-lint found."; \
		echo "      Looked in $(TOOLS_BIN), then on PATH."; \
		echo ""; \
		echo "      Install the pinned analyser, built with this repo's Go:"; \
		echo "          make install-lint"; \
		exit 1; \
	fi; \
	report=$$("$$bin" --version 2>/dev/null); \
	have=$$(printf '%s' "$$report" | sed -n 's/.*has version \([0-9][0-9.]*\).*/v\1/p'); \
	built=$$(printf '%s' "$$report" | sed -n 's/.*built with go\([0-9][0-9.]*\).*/\1/p'); \
	if [ -z "$$have" ] || [ -z "$$built" ]; then \
		echo "FAIL: could not read the version of $$bin."; \
		echo "      It reported: $$report"; \
		echo ""; \
		echo "      Reinstall the pinned analyser:"; \
		echo "          make install-lint"; \
		exit 1; \
	fi; \
	if [ "$$have" != "$$want" ]; then \
		echo "FAIL: $$bin is $$have, this repo pins $$want."; \
		echo "      An analyser of the wrong version gates on a different rule"; \
		echo "      set from CI while looking like it passed the same gate."; \
		echo ""; \
		echo "      Install the pinned analyser:"; \
		echo "          make install-lint"; \
		exit 1; \
	fi; \
	if [ "$$(printf '%s\n%s\n' "$$need" "$$built" | sort -V | head -1)" != "$$need" ]; then \
		echo "FAIL: $$bin was built with go$$built, but this module targets $$need."; \
		echo "      An analyser built by an older Go cannot analyse a newer"; \
		echo "      module: golangci-lint refuses the config outright, and"; \
		echo "      staticcheck chokes parsing the go$$need standard library."; \
		echo "      The version pin ($$want) is satisfied and irrelevant here —"; \
		echo "      what is wrong is the toolchain that BUILT this binary."; \
		echo ""; \
		echo "      Rebuild it with the Go on this PATH ($$($(GO) env GOVERSION)):"; \
		echo "          make install-lint"; \
		exit 1; \
	fi; \
	echo "golangci-lint $$have built with go$$built (module targets $$need): $$bin"

# ============================================================================
# Full CI pipeline, including every build-tagged suite.
#
# `ci` runs untagged tests only, which silently skips the integration, errfs,
# netfault and fuzz suites. ci-full matches .github/workflows/ci.yml; run it
# before opening a PR. The slow tagged suites run last.
# ============================================================================

.PHONY: ci-full
ci-full: ci ci-modules ci-cross ci-errfs ci-nextwire ci-fuzz-seeds ci-fuzz-mutation ci-integration ci-netfault \
        build-fips verify-fips verify-fips-exempt
	@echo "Full CI pipeline passed (untagged + integration + netfault + errfs + nextwire + fuzz seeds + fuzz mutation + all modules on every platform + FIPS)"

# ============================================================================
# Heavyweight test offload to a remote build host
#
# The -race suites and multi-node integration clusters are sensitive to load; on
# a busy workstation the 30-second snapshot catch-up waits can flake. These
# targets run any target on REMOTE_HOST instead. There is no default host.
#
#   make remote-ci-integration REMOTE_HOST=build-host.example # one CI suite, off-box
#   make remote-test-raft REMOTE_HOST=build-host.example      # remote-<target> runs <target> there
#   make remote-build REMOTE_HOST=build-host.example REMOTE_USER=ci
#
# REMOTE_USER is optional. REMOTE_WORKDIR is where the tree lands; it is not
# named REMOTE_DIR because test/performance/run-remote.sh already uses that.
# `remote-sync` is an explicit rule, so it wins over the remote-% pattern.
#
# rsync --delete keeps the remote tree an exact mirror. .git is excluded: the
# working tree, including uncommitted edits, is what ships. So a target that
# reads git does not work there. Among the common testing targets these fail:
# check-tool-versions (so ci and ci-full); test, coverage and coverage-shard,
# which run test/releasability; bench-compare and bench-baseline; test-upgrade;
# and integration-test-sbom. api-check passes there without comparing anything:
# it finds no release tag. The integration image tag is hashed from git's file
# listing, so remote-<target> passes the one given or computed here, with the
# GO_IMAGE and the APK_INDEX_SUM it covers. Of $(BUILD_DIR) only docker/ (the
# devcontainer the image targets build from) is sent.
# ============================================================================

REMOTE_HOST    ?=
REMOTE_USER    ?=
REMOTE_WORKDIR ?= ~/ci/go-quicraft
# The ssh destination: user@host when REMOTE_USER is set, the bare host otherwise.
REMOTE_DEST     = $(if $(REMOTE_USER),$(REMOTE_USER)@)$(REMOTE_HOST)
# The remote PATH, which a non-interactive ssh does not set up. The toolchain is
# the go.mod `go` directive version installed via golang.org/dl into
# ~/sdk/go<ver>; a host without it is refused.
REMOTE_GO_SDK   := $$HOME/sdk/go$(GO_DIRECTIVE)
REMOTE_ENV_PATH := test -x $(REMOTE_GO_SDK)/bin/go || { \
	echo "remote host has no $(REMOTE_GO_SDK): install go$(GO_DIRECTIVE) with golang.org/dl" >&2; exit 1; }; \
	export PATH=$(REMOTE_GO_SDK)/bin:$$HOME/go/bin:$$PATH
REMOTE_SSH      = ssh -o BatchMode=yes -o ConnectTimeout=10 $(REMOTE_DEST)
RSYNC_EXCLUDE  := --exclude .git --exclude .build-cache --exclude $(COVER_DIR) \
                  --include /$(BUILD_DIR)/ --include /$(BUILD_DIR)/docker/ \
                  --exclude '/$(BUILD_DIR)/*' --exclude $(BUILD_DIR) --exclude '*.test' --exclude '*.prof' \
                  --exclude '*.out' --exclude test/performance/openraft/target

# Internal: the make variables a remote target gets: the IT_TAG given to this
# make, else IT_HASH. Empty where the tag cannot be computed, so a target that
# does not use it still runs; the default of IT_TAG would stop make there.
# A GO_IMAGE given to this make goes along: the tag covers it, so a remote build
# without it would store the pinned image under the tag of the given one.
REMOTE_MAKE_VARS = $(strip $(addprefix IT_TAG=,$(or $(if $(filter-out file,$(origin IT_TAG)),$(IT_TAG)),$(IT_HASH))) $(addprefix APK_INDEX_SUM=,$(APK_INDEX_SUM)) $(if $(filter-out file undefined,$(origin GO_IMAGE)),$(addprefix GO_IMAGE=,$(GO_IMAGE))))

# Internal: refuse to run a remote target with no host named.
REQUIRE_REMOTE_HOST = @if [ -z "$(REMOTE_HOST)" ]; then \
	echo "REMOTE_HOST is required: the remote targets have no default host."; \
	echo "usage: make remote-<target> REMOTE_HOST=<host> [REMOTE_USER=<user>] [REMOTE_WORKDIR=<dir>]"; \
	echo "       make remote-tools REMOTE_HOST=<host> [FORGE_SSH_HOST=<forge> FORGE_SSH_PORT=<port>]"; \
	exit 1; fi

.PHONY: remote-sync
remote-sync:
	$(REQUIRE_REMOTE_HOST)
	@$(REMOTE_SSH) 'mkdir -p $(REMOTE_WORKDIR)'
	@rsync -az --delete $(RSYNC_EXCLUDE) ./ $(REMOTE_DEST):$(REMOTE_WORKDIR)/
	@echo "synced working tree to $(REMOTE_DEST):$(REMOTE_WORKDIR)"

# remote-<target>: sync, then run <target> on REMOTE_HOST, streaming output.
.PHONY: remote-%
remote-%: remote-sync
	@echo "==> running 'make $*' on $(REMOTE_HOST)"
	@$(REMOTE_SSH) '$(REMOTE_ENV_PATH); cd $(REMOTE_WORKDIR) && make $* $(REMOTE_MAKE_VARS)'

# Install the scanners on the remote host (once, or after a toolchain bump).
# govulncheck, gosec and golangci-lint are installed unconditionally, at their
# pins, so a stale binary already on PATH is replaced; trivy is installed only
# when the host has none, so its version there is not checked. The first install
# that fails fails the target, and the closing listing fails it when any tool is
# still missing from PATH. trivy comes through scripts/install-trivy.sh, sent
# over the connection, which checks the release archive's SHA-256.
#
# FORGE_SSH_HOST optionally names a private forge that the remote host's git
# insteadOf rewrites module fetches to; its host key is seeded with github.com's.
FORGE_SSH_HOST ?=
FORGE_SSH_PORT ?= 22

.PHONY: remote-tools
remote-tools:
	$(REQUIRE_REMOTE_HOST)
	@$(REMOTE_SSH) '$(REMOTE_ENV_PATH) && \
		go install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) && \
		$(call GOSEC_INSTALL,go) && \
		go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION)'
	@$(REMOTE_SSH) '$(REMOTE_ENV_PATH) && \
		{ command -v trivy >/dev/null || bash -s -- "$$HOME/go/bin" $(TRIVY_VERSION); } && \
		echo "remote tools ready ($(GOLANGCI_VERSION))"' < scripts/install-trivy.sh
	@# Seed known_hosts so module fetches rewritten to ssh do not fail with
	@# "Host key verification failed".
	@$(REMOTE_SSH) 'mkdir -p $$HOME/.ssh && chmod 700 $$HOME/.ssh; \
		for hk in $(if $(FORGE_SSH_HOST),"-p $(FORGE_SSH_PORT) $(FORGE_SSH_HOST)") "github.com"; do \
			ssh-keyscan $$hk 2>/dev/null >> $$HOME/.ssh/known_hosts; \
		done; \
		sort -u $$HOME/.ssh/known_hosts -o $$HOME/.ssh/known_hosts; \
		chmod 600 $$HOME/.ssh/known_hosts; echo "  known_hosts seeded"'
	@$(REMOTE_SSH) '$(REMOTE_ENV_PATH); missing=; for t in go golangci-lint gosec govulncheck trivy; do \
		p=$$(command -v $$t) || { p=MISSING; missing="$$missing $$t"; }; \
		printf "  %-14s %s\n" "$$t" "$$p"; done; \
		if [ -n "$$missing" ]; then echo "remote-tools: not on the remote PATH:$$missing" >&2; exit 1; fi'

# ============================================================================
# Multi-module build
#
# contrib/dragonboat and the harnesses under test/performance/ are separate
# modules that require or replace the root, so a root change can break them.
# Every go.mod is discovered from the tree (MODULE_DIRS). The `toolchain-suites`
# job in .github/workflows/ci.yml runs `make ci-modules`; ci-cross mirrors the
# `cross-arch` job, building and vetting every module for each of
# CROSS_PLATFORMS.
# ci-cross sets CGO_ENABLED=0 because the toolchain image enables cgo for
# -race, and a cgo cross build needs a C cross compiler the image lacks.
#
# GOWORK=off (exported below) matters: in a workspace the modules would resolve
# the root through it rather than their own require/replace directives.
#
# Every module is attempted even after a failure, so one broken module cannot
# hide another.
# ============================================================================
# MODULE_FLOOR fails both targets when discovery comes back short, so a broken
# walk cannot pass over an empty set. Lower it in the commit that removes a
# module.
MODULE_FLOOR := 6
define check-module-floor
	n=$$(printf '%s\n' $(MODULE_DIRS) | grep -c .); \
	echo "Discovered $$n module(s)"; \
	if [ "$$n" -lt $(MODULE_FLOOR) ]; then \
		echo "FAIL: discovered $$n modules but expected at least $(MODULE_FLOOR)."; exit 1; \
	fi
endef

# Nested modules also run their tests (perfresult and benchutil gate
# `make bench-compare`); the root's run in `make coverage`. Every module is
# vetted with -tags=benchmark too, which nothing else compiles.
.PHONY: ci-modules
ci-modules:
	@$(check-module-floor); \
	rc=0; \
	for dir in $(MODULE_DIRS); do \
		echo "==> $$dir"; \
		test_cmd=true; [ "$$dir" = . ] || test_cmd="$(GO) test -count=1 ./..."; \
		if ! ( cd "$$dir" && $(GO) build ./... && $(GOVET) ./... && $(GOVET) -tags=benchmark ./... \
				&& $$test_cmd ); then \
			echo "    FAIL: $$dir"; rc=1; \
		fi; \
	done; \
	if [ $$rc -ne 0 ]; then \
		echo "ci-modules: one or more modules failed to build or vet"; \
	else \
		echo "All modules build and vet clean"; \
	fi; \
	exit $$rc

.PHONY: ci-cross
ci-cross:
	@$(check-module-floor); \
	rc=0; \
	for platform in $(CROSS_PLATFORMS); do \
		goos=$${platform%/*}; goarch=$${platform#*/}; \
		for dir in $(MODULE_DIRS); do \
			echo "==> $$platform $$dir"; \
			if ! ( cd "$$dir" && CGO_ENABLED=0 GOOS=$$goos GOARCH=$$goarch $(GO) build ./... \
					&& CGO_ENABLED=0 GOOS=$$goos GOARCH=$$goarch $(GOVET) ./... ); then \
				echo "    FAIL: $$platform $$dir"; rc=1; \
			fi; \
		done; \
	done; \
	if [ $$rc -ne 0 ]; then \
		echo "ci-cross: one or more modules failed to build or vet for another platform"; \
	else \
		echo "All modules build and vet clean for: $(CROSS_PLATFORMS)"; \
	fi; \
	exit $$rc

# ============================================================================
# Linting and static analysis
# ============================================================================

# Runs the analyser resolved by GOLANGCI_BIN in every module (MODULE_DIRS),
# after check-lint-toolchain has confirmed it can analyse this module. Nested
# modules share the root's .golangci.yml, and -tags=benchmark brings in the
# harness entry points under test/performance (the tag selects nothing in the
# root), without which their helpers read as unused. Every module is attempted
# even after a failure. gofmt and go vet run first, each also after an earlier
# failure: this is CI's lint stage. actionlint and
# api-check run in lint-gates.
.PHONY: lint
lint: check-lint-toolchain
	@rc=0; \
	$(MAKE) --no-print-directory fmt || rc=1; \
	$(GOVET) $(GO_TAGS_FLAG) $(TEST_PKGS) || rc=1; \
	for dir in $(MODULE_DIRS); do \
		echo "==> $$dir"; \
		if [ "$$dir" = . ]; then pkgs='$(TEST_PKGS)'; else pkgs=./...; fi; \
		( cd "$$dir" && '$(GOLANGCI_BIN)' run --timeout=5m --config '$(CURDIR)/.golangci.yml' \
			--build-tags benchmark$(if $(strip $(GO_BUILD_TAGS)),$(comma)$(GO_TAGS_CSV)) $$pkgs ) || rc=1; \
	done; \
	exit $$rc

# The repository's own gates: actionlint over the workflows and the API check
# against the last release or candidate tag. CI runs this in the Lint Gates job beside the
# image job's make lint, so each gate runs once. Both are
# attempted even after a failure, as in lint.
.PHONY: lint-gates
lint-gates:
	@rc=0; \
	$(MAKE) --no-print-directory actionlint || rc=1; \
	$(MAKE) --no-print-directory api-check || rc=1; \
	exit $$rc

# Compares the exported API of every public package (root module and
# contrib/dragonboat) with the last release or candidate tag, using apidiff pinned by the
# root go.mod's tool directive. While VERSION and that tag are both pre-releases
# of a version up to v1.1.0, the first stable version, incompatible changes are
# printed and pass. Otherwise one fails, unless VERSION is a new major or
# scripts/api-approved.txt approves the change against that tag. See
# scripts/api-check.sh and docs/compatibility/engineering.md.
.PHONY: api-check
api-check:
	@./scripts/api-check.sh

# Validates workflow syntax, expressions and runner labels before CI does.
# actionlint reads .github/actionlint.yaml by itself where one exists (the
# place to declare self-hosted runner labels; every job here runs on
# ubuntu-latest, so there is none). Its shell checks come from shellcheck, and
# without shellcheck on PATH actionlint skips them and still passes, so a
# missing shellcheck fails like a missing actionlint.
#
# actionlint v1.7.12 writes a run: script to shellcheck's stdin before it
# starts shellcheck, so a script larger than a pipe buffer (64 KiB) blocks
# it for ever: code-review.yml's ~68 KB harness script hung the Lint Gates
# job until it was cancelled. The workflows in ACTIONLINT_NO_SHELLCHECK
# (the vendored harness, shellchecked where it is maintained) are linted by
# every other actionlint rule with shellcheck off; the rest with it on. Both
# runs are bounded by ACTIONLINT_TIMEOUT so any later hang fails with a
# message instead of running until CI cancels the job.
ACTIONLINT_NO_SHELLCHECK ?= .github/workflows/code-review.yml
ACTIONLINT_TIMEOUT ?= 300
.PHONY: actionlint
actionlint:
	@bin='$(ACTIONLINT_BIN)'; \
	want='$(ACTIONLINT_VERSION)'; \
	if [ -z "$$bin" ]; then \
		echo "FAIL: no actionlint found, so the workflows were not linted."; \
		echo "      Looked in $(TOOLS_BIN), then on PATH."; \
		echo "      Install the pinned version with: make install-actionlint"; \
		exit 1; \
	fi; \
	have=$$("$$bin" --version 2>/dev/null | head -1); \
	if [ "$$have" != "$$want" ]; then \
		echo "FAIL: $$bin is '$$have', this repo pins $$want."; \
		echo "      Install the pinned version with: make install-actionlint"; \
		exit 1; \
	fi; \
	if ! command -v shellcheck >/dev/null 2>&1; then \
		echo "FAIL: shellcheck is not on PATH, so actionlint would skip every"; \
		echo "      run: script. Install shellcheck (apt install shellcheck)."; \
		exit 1; \
	fi; \
	if ! command -v timeout >/dev/null 2>&1; then \
		echo "FAIL: timeout (coreutils) is not on PATH; actionlint runs under it."; \
		exit 1; \
	fi; \
	skip=' $(strip $(ACTIONLINT_NO_SHELLCHECK)) '; checked=''; unchecked=''; \
	for f in .github/workflows/*.yml .github/workflows/*.yaml; do \
		[ -f "$$f" ] || continue; \
		case "$$skip" in *" $$f "*) unchecked="$$unchecked $$f";; *) checked="$$checked $$f";; esac; \
	done; \
	echo "==> actionlint $$have: .github/workflows"; \
	rc=0; \
	for mode in checked unchecked; do \
		if [ "$$mode" = checked ]; then files=$$checked; set -- ; \
		else files=$$unchecked; set -- -shellcheck=; fi; \
		[ -n "$$files" ] || continue; \
		[ "$$mode" = checked ] || echo "    shellcheck off (script over a pipe buffer):$$files"; \
		timeout $(ACTIONLINT_TIMEOUT) "$$bin" "$$@" $$files </dev/null; s=$$?; \
		if [ $$s -eq 124 ]; then \
			echo "FAIL: actionlint did not finish within $(ACTIONLINT_TIMEOUT)s on:$$files"; \
			echo "      It hangs when a run: script exceeds a pipe buffer (64 KiB);"; \
			echo "      add that workflow to ACTIONLINT_NO_SHELLCHECK or shrink the script."; \
		fi; \
		[ $$s -eq 0 ] || rc=1; \
	done; \
	[ $$rc -eq 0 ] && echo "Workflows pass actionlint"

.PHONY: vet
vet:
	$(GOVET) $(TEST_PKGS)

# ============================================================================
# Mutation-marker guard
#
# Mutation testing edits production code to confirm a test fails, and an
# unrestored mutation keeps tests green while disabling a guard. This fails on
# `if false {`, MUTANT or MUTATION in non-test Go files. Test files are excluded
# because `if false` is legitimate there.
# ============================================================================
.PHONY: no-mutants
no-mutants:
	@found=$$(grep -rnE '\bif false \{|\bMUTANT\b|\bMUTATION\b' \
		--include='*.go' pkg/ test/ contrib/ 2>/dev/null \
		| grep -v '_test\.go:' || true); \
	if [ -n "$$found" ]; then \
		echo "FAIL: mutation markers left in production code:"; \
		echo "$$found"; \
		echo ""; \
		echo "A mutation that is never restored disables a guard silently --"; \
		echo "the suite goes GREEN, which is the opposite of a visible failure."; \
		exit 1; \
	fi; \
	echo "No mutation markers in production code"

.PHONY: fmt
fmt:
	@UNFORMATTED=$$($(GOFMT) -l .); \
	if [ -n "$${UNFORMATTED}" ]; then \
		echo "Files not formatted:"; \
		echo "$${UNFORMATTED}"; \
		exit 1; \
	fi; \
	echo "All files formatted correctly"

# ============================================================================
# Security scanning
# ============================================================================

# gosec, govulncheck, go mod verify and trivy fs. trivy-image is excluded
# because it builds the devcontainer image and needs Docker; run it explicitly.
.PHONY: security
security: gosec vuln modverify trivy
	@echo "All security scans passed"
	@echo "Note: container images are scanned separately -- run 'make trivy-image'"

.PHONY: modverify
# Verify the module cache against go.sum before the scanners read it.
modverify:
	$(GO) mod verify

.PHONY: deps-check
# Fail when a direct dependency of any module in DEPS_CHECK_MODULES is behind
# its newest release, once that release is 7 days old (a younger one is
# reported as NEW and does not fail). deps-latest, by contrast, only updates
# github.com/jeremyhahn/*. Not in the push or pull-request gate, since an
# upstream release does not make a commit wrong: nightly.yml and scans.yml's
# bump job run it. Needs a go toolchain, network and govulncheck (GOVULNCHECK).
# deps-check and deps-bump: the shared depscheck v1.0.0 in
# scripts/depscheck. With
# DEPS_CHECK_BASE a lag fails only on a go.mod line the change adds or bumps;
# unset, every lag counts. -vuln fails a vulnerable version of a go.mod
# requirement. deps-bump moves every failing requirement to latest; the daily
# bump PR from scans.yml carries it. DEPS_CHECK_MODULES must name every
# directory holding a go.mod (TestDepsCheckCoversEveryModule).
DEPS_CHECK_MODULES ?= . contrib/dragonboat test/performance test/performance/dragonboat test/performance/etcd test/performance/quicraft tools/gotestsum

deps-check:
	$(GO) run ./scripts/depscheck -go $(GO) $(if $(DEPS_CHECK_BASE),-base $(DEPS_CHECK_BASE)) -vuln -govulncheck $(GOVULNCHECK) $(if $(DEPS_CHECK_VULN_TAGS),-vuln-tags $(DEPS_CHECK_VULN_TAGS)) $(DEPS_CHECK_MODULES)

.PHONY: deps-bump
deps-bump:
	$(GO) run ./scripts/depscheck -go $(GO) -bump $(DEPS_CHECK_MODULES)

.PHONY: gosec
# gosec alone, no network. CI's lint job runs it
# on the PR tier and `make security` on the full tier:
# only test/performance (separate modules that never ship) is excluded.
gosec:
	$(GOSEC) $(GO_TAGS_FLAG) -exclude=$(GOSEC_EXCLUDE) -exclude-dir=test/performance -severity=medium -confidence=medium ./...

.PHONY: vuln
# Fails on any reachable vulnerability govulncheck finds. Record any accepted
# exception explicitly rather than hiding it here.
vuln:
	$(GOVULNCHECK) $(GO_TAGS_FLAG) ./...

.PHONY: trivy
# Scoped to what ships: test/performance/* are separate benchmark modules that
# consumers never fetch, scripts/depscheck/testdata holds go.mod fixtures that
# pin vulnerable versions on purpose, and .build-cache is a local artifact. A missing binary
# fails rather than skips (check-trivy), because trivy is the only secret
# scanner here.
trivy: check-trivy
	$(TRIVY) fs --scanners vuln,secret --severity CRITICAL,HIGH --exit-code 1 \
		--skip-dirs .build-cache --skip-dirs test/performance --skip-dirs scripts/depscheck/testdata .

# Scans the devcontainer integration image. CI's `image`
# job runs the same scan on the image it builds at the commit under test.
.PHONY: trivy-image
trivy-image: check-trivy docker-build-it
	$(TRIVY) image --severity CRITICAL,HIGH --exit-code 1 $(IT_IMAGE)

# Every trivy target fails rather than skips without the binary: a scan that
# did not run must not read as a scan that passed.
.PHONY: check-trivy
check-trivy:
	@if [ -z '$(TRIVY)' ] || ! command -v '$(TRIVY)' >/dev/null 2>&1; then \
		echo "FAIL: trivy is not installed, so the scan did not run."; \
		echo "      This gate does not pass by default."; \
		echo "      Install trivy $(TRIVY_VERSION) with: make install-trivy"; \
		exit 1; \
	fi

# Nancy scans dependencies against Sonatype OSS Index, which needs credentials
# (~/.oss-index-config or OSSI_USERNAME / OSSI_TOKEN). An installed nancy fails
# closed on findings or errors, and on a failed `go list`, whose empty output
# would otherwise reach nancy as a module list with nothing to flag; a missing
# nancy is skipped because govulncheck and trivy cover the same ground.
.PHONY: nancy
nancy:
	@if command -v nancy >/dev/null 2>&1; then \
		mods="$$($(GO) list -json -m all)" || { echo "nancy: go list -m all failed" >&2; exit 1; }; \
		printf '%s\n' "$$mods" | nancy sleuth --quiet; \
	else \
		echo "nancy not installed, skipping (govulncheck and trivy cover this)"; \
	fi

# Write gosec and trivy SARIF reports, then exit non-zero if either reported
# findings or failed. Trivy is scoped the same as the `trivy` target.
.PHONY: security-sarif
security-sarif: check-trivy
	@mkdir -p $(BUILD_DIR)
	@rc=0; \
	$(GOSEC) -exclude=$(GOSEC_EXCLUDE) -exclude-dir=test/performance -severity=medium -confidence=medium -fmt=sarif -out=$(BUILD_DIR)/gosec-results.sarif ./... || rc=1; \
	$(TRIVY) fs --severity CRITICAL,HIGH --exit-code 1 \
		--skip-dirs .build-cache --skip-dirs test/performance --skip-dirs scripts/depscheck/testdata \
		--format sarif --output $(BUILD_DIR)/trivy-results.sarif . || rc=1; \
	echo "SARIF reports generated in $(BUILD_DIR)/"; \
	if [ $$rc -ne 0 ]; then \
		echo "security-sarif: findings reported (or a scanner failed); see the SARIF reports"; \
	fi; \
	exit $$rc

# ============================================================================
# Tool installation
# ============================================================================

# gosec builds in a throwaway module so x/tools can be raised to XTOOLS_VERSION
# (see scripts/tool-pins.sh): a plain `go install gosec@GOSEC_VERSION` links
# the x/tools its go.mod names, which cannot read Go 1.27 export data. The
# Dockerfile tools stage does the same. $(1) is the go command. One shell line
# with no single quotes, so remote-tools can embed it in its ssh command.
GOSEC_INSTALL = ( d="$$(mktemp -d)" && cd "$$d" && export GOWORK=off && \
	$(1) mod init gosec-build && \
	$(1) get github.com/securego/gosec/v2/cmd/gosec@$(GOSEC_VERSION) golang.org/x/tools@$(XTOOLS_VERSION) golang.org/x/net@$(XNET_VERSION) && \
	$(1) install github.com/securego/gosec/v2/cmd/gosec; \
	rc=$$?; cd / && rm -rf "$$d"; exit $$rc )

.PHONY: install-gosec
install-gosec:
	$(call GOSEC_INSTALL,$(GO))

.PHONY: install-govulncheck
install-govulncheck:
	$(GO) install golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)

# Installs the pinned scanner into $(TOOLS_BIN), where every trivy target looks
# first. The script checks the release archive's SHA-256 and installs on Linux
# x86_64 and arm64 only. On another system it fails, and a trivy of the pinned
# version on PATH serves the trivy targets. The closing check runs the installed
# binary and compares its version.
.PHONY: install-trivy
install-trivy:
	scripts/install-trivy.sh $(TOOLS_BIN) $(TRIVY_VERSION)
	@v=$$($(TOOLS_BIN)/trivy --version 2>/dev/null); \
	case "$$v" in \
		*"Version: $(patsubst v%,%,$(TRIVY_VERSION))"*) echo "trivy $(TRIVY_VERSION) installed in $(TOOLS_BIN)" ;; \
		*) echo "FAIL: trivy $(TRIVY_VERSION) was not installed in $(TOOLS_BIN)"; exit 1 ;; \
	esac

.PHONY: install-nancy
install-nancy:
	$(GO) install github.com/sonatype-nexus-community/nancy@$(NANCY_VERSION)

# golangci-lint comes from install-lint, which builds it with the local Go
# rather than downloading a release binary built by an older toolchain.
.PHONY: install-tools
install-tools: install-gosec install-govulncheck install-trivy install-nancy install-lint install-actionlint
	@echo "All CI tools installed ($(GOLANGCI_VERSION), actionlint $(ACTIONLINT_VERSION), trivy $(TRIVY_VERSION))"

# Builds the pinned workflow linter into $(TOOLS_BIN), where `make actionlint`
# looks first. shellcheck, which it runs on every run: script, comes from the
# system package manager.
.PHONY: install-actionlint
install-actionlint:
	GOBIN=$(TOOLS_BIN) $(GO) install github.com/rhysd/actionlint/cmd/actionlint@$(ACTIONLINT_VERSION)
	@$(TOOLS_BIN)/actionlint --version

# Builds the pinned analyser with this repo's Go into $(TOOLS_BIN), where
# `make lint` looks first.
.PHONY: install-lint
install-lint:
	@echo "==> golangci-lint $(GOLANGCI_VERSION), built with $$($(GO) env GOVERSION), into $(TOOLS_BIN)"
	GOBIN=$(TOOLS_BIN) $(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_VERSION)
	@$(TOOLS_BIN)/golangci-lint --version

# ============================================================================
# Docker
# ============================================================================

# Every docker target works against a remote daemon through the standard
# DOCKER_HOST variable (e.g. DOCKER_HOST=ssh://user@bench-host.example): the
# images COPY the source, nothing is bind-mounted, and the credential file is
# read by the local docker CLI.
#
# Internal: MODULE_ENV_FILE, when present, as the gomodauth BuildKit secret the
# Dockerfiles source for `go mod download` (never a layer or a command line).
# Absent, modules resolve from the public proxy and a forge-only module fails
# the build.
comma := ,
DOCKER_SECRET_ARGS = $(if $(wildcard $(MODULE_ENV_FILE)),--secret id=gomodauth$(comma)src=$(MODULE_ENV_FILE))
# Internal: on a self-hosted CI runner (RUNNER_ENVIRONMENT=self-hosted) every
# devcontainer build runs on a docker-container BuildKit builder of its own,
# whose BuildKit container runs under the host's ci.slice cgroup, so image
# builds are held to the CI share of the host like the jobs themselves, not run
# in the daemon outside it. Elsewhere the default builder builds.
# BUILDX_PER_JOB=1 or BUILDX_PER_JOB= forces the choice.
BUILDX_PER_JOB ?= $(filter self-hosted,$(RUNNER_ENVIRONMENT))
BUILDX_CGROUP_PARENT ?= ci.slice
# The BuildKit image the builder runs, pinned by digest.
BUILDKIT_IMAGE := moby/buildkit:v0.35.1@sha256:baf6138eb8c37644800c7c913fba051e840ebb9ba13eaf92d92ef9a1712d0b4c
# Internal: a shell fragment, ended by `;`, that creates the job's builder and
# leaves its name in $$builder. The name is the job's (run, attempt, job id)
# and the recipe shell's PID, so no two jobs, nor two builds of one job, share
# one. An EXIT trap removes the builder and its state when the recipe's shell
# exits, the build failed or not; INT and TERM exit through that trap. The
# trap removes it with scripts/ci-buildx-reap.sh, which treats a builder
# already gone as success and fails, printing docker's error, on any other
# failure, so a builder left behind fails the target. A cancelled job's
# process tree is killed before the trap runs, so each workflow job that
# builds runs the script again from an `if: always()` Tear down step (#1418).
# A matrix job's legs share GITHUB_JOB, so each sets BUILDX_LEG (its
# strategy.job-index), which the name carries before the PID: one leg's
# Tear down then reaps its own builders, never a sibling leg's mid-build.
# Empty when BUILDX_PER_JOB is empty.
BUILDX_SETUP = $(if $(strip $(BUILDX_PER_JOB)),builder="go-quicraft-ci-$${GITHUB_RUN_ID:-local}-$${GITHUB_RUN_ATTEMPT:-0}-$${GITHUB_JOB:-job}-$${BUILDX_LEG:+$${BUILDX_LEG}-}$$$$"; \
	trap 'rc=$$?; "$(CURDIR)/scripts/ci-buildx-reap.sh" "$$builder" >/dev/null || { [ $$rc -ne 0 ] || rc=1; }; exit $$rc' EXIT; \
	trap 'exit 130' INT; trap 'exit 143' TERM; \
	docker buildx create --name "$$builder" --driver docker-container \
		--driver-opt 'image=$(BUILDKIT_IMAGE)' \
		--driver-opt 'cgroup-parent=$(BUILDX_CGROUP_PARENT)' >/dev/null || exit 1;)
# Internal: the secret mount needs BuildKit; the legacy builder rejects it.
REQUIRE_BUILDX = @docker buildx version >/dev/null 2>&1 || { \
	echo "docker buildx is required: the devcontainer Dockerfiles mount module"; \
	echo "credentials as a BuildKit secret. Install the docker-buildx plugin."; \
	exit 1; }

# The devcontainer: one Dockerfile whose toolchain
# stage runs every CI stage but integration, and whose integration stage runs
# that, under the hardened compose service beside it.
DEVCONTAINER_DIR     := build/docker/devcontainer
DEVCONTAINER_COMPOSE := $(DEVCONTAINER_DIR)/compose.yaml
# The gotestsum module files, which the Dockerfile copies beside go.mod.
GOTESTSUM_MODULE     := tools/gotestsum/go.mod tools/gotestsum/go.sum
# The toolchain image tag, hashed from everything the image is built from, so a
# changed pin, Dockerfile or module list is a new tag (`make toolchain-image`).
# Recursive: only the targets that use it pay for the hash. TOOLCHAIN_INPUTS
# names every file the toolchain stage and the stages it builds from copy from
# the context (test/buildgates/image_inputs_test.go); a missing one fails the
# target instead of hashing what is left. GO_IMAGE, the base image, is a build
# argument of these stages, so it joins the hash.
TOOLCHAIN_INPUTS = $(DEVCONTAINER_DIR)/Dockerfile $(TOOL_PINS) go.mod go.sum $(GOTESTSUM_MODULE)
TOOLCHAIN_TAG   = $(or $(shell cat $(TOOLCHAIN_INPUTS) >/dev/null 2>&1 && { echo 'GO_IMAGE=$(GO_IMAGE)'; cat $(TOOLCHAIN_INPUTS); } | sha256sum | cut -c1-16),$(error TOOLCHAIN_TAG: a file of $(TOOLCHAIN_INPUTS) is missing; the toolchain image tag hashes them all))
TOOLCHAIN_IMAGE = go-quicraft-toolchain:$(TOOLCHAIN_TAG)
# The integration image tag, hashed from everything the integration stage is
# built from: the GO_IMAGE build argument, the
# Dockerfile and every path its stages COPY from the context, so a changed file
# is a new tag and runs of one tree on one daemon share one image
# (`make it-image`). Recursive: only the targets that use it pay for it.
# APK_INDEX_SUM, the
# Alpine package index checksum CI reads with scripts/apk-index-sum.sh, joins
# the hash, so a new Alpine package release is a new tag and a rebuild. Unset,
# as on a workstation that has not read it, it hashes as empty.
# Under pkg and test, but for IT_INPUTS_SKIP, every tracked file counts, and every
# untracked one that .dockerignore does not exclude, whether git ignores it or
# not: Docker copies it. A tracked file deleted from the working tree is left
# out, which changes the tag. A symlink counts as a link, by its path and its
# link text and never by what it points to: Docker copies the link, so one to a
# directory or to nothing has a tag too. A missing file or directory of
# IT_INPUTS, a listing git cannot give (no .git, as in the tree remote-% ships,
# or no git) and a regular file that cannot be hashed each fail the target.
IT_INPUTS = $(DEVCONTAINER_DIR)/Dockerfile $(TOOL_PINS) go.mod go.sum $(GOTESTSUM_MODULE) pkg test
IT_DIRS   = pkg test
# The one directory of them that no stage copies: the benchmarks, which no
# suite of the image uses. IT_SKIP is another thing: the test filter below.
IT_INPUTS_SKIP = test/performance
# Docker anchors a .dockerignore pattern at the context root, and git one
# without a slash at any depth, so each is handed to git with a leading slash;
# without its trailing slash it excludes a file too, as in Docker. Git cannot
# re-include below an excluded directory, so a `!` pattern is refused. A name
# git prints quoted stays in the list, where the hash fails on it.
IT_TAG_HASH = \
	for f in $(filter-out $(IT_DIRS),$(IT_INPUTS)); do \
		[ -f "$$f" ] || { echo "IT_TAG: $$f is missing" >&2; exit 1; }; \
	done; \
	for d in $(IT_DIRS); do \
		[ -d "$$d" ] || { echo "IT_TAG: directory $$d is missing" >&2; exit 1; }; \
	done; \
	set --; \
	while read -r p || [ -n "$$p" ]; do \
		case "$$p" in \
			(''|'\#'*) ;; \
			('!'*) echo "IT_TAG: .dockerignore pattern $$p is not supported" >&2; exit 1 ;; \
			(*) p="$${p\#/}"; set -- "$$@" "--exclude=/$${p%/}" ;; \
		esac; \
	done < .dockerignore || exit 1; \
	files="$$(git -c core.quotePath=false ls-files -co "$$@" -- $(IT_INPUTS) ':(exclude)$(IT_INPUTS_SKIP)')" && [ -n "$$files" ] || \
		{ echo "IT_TAG: git cannot list the files of $(IT_DIRS)" >&2; exit 1; }; \
	files="$$(printf '%s\n' "$$files" | LC_ALL=C sort -u)" || exit 1; \
	files="$$(printf '%s\n' "$$files" | while IFS= read -r f; do \
		if [ -e "$$f" ] || [ -L "$$f" ] || [ "$${f\#\"}" != "$$f" ]; then printf '%s\n' "$$f"; fi; \
	done)" || exit 1; \
	links="$$(printf '%s\n' "$$files" | while IFS= read -r f; do \
		[ -L "$$f" ] || continue; \
		text="$$(readlink -- "$$f")" || exit 1; \
		printf 'symlink\t%s\t%s\n' "$$f" "$$text"; \
	done)" || { echo "IT_TAG: a listed symlink cannot be read" >&2; exit 1; }; \
	files="$$(printf '%s\n' "$$files" | while IFS= read -r f; do \
		[ -L "$$f" ] || printf '%s\n' "$$f"; \
	done)" || exit 1; \
	sums="$$(printf '%s\n' "$$files" | xargs -r -d '\n' sha256sum)" || \
		{ echo "IT_TAG: a listed file cannot be hashed" >&2; exit 1; }; \
	{ echo 'GO_IMAGE=$(GO_IMAGE)'; echo 'APK_INDEX_SUM=$(APK_INDEX_SUM)'; printf '%s\n' "$$sums"; \
		[ -z "$$links" ] || printf '%s\n' "$$links"; } | sha256sum | cut -c1-16
# IT_HASH is empty when IT_TAG_HASH fails; IT_TAG then stops make, and only a
# target that uses it.
IT_HASH   = $(shell $(IT_TAG_HASH))
# An IT_TAG from the command line or the environment is used as given. An empty
# one in the environment is not exported: make would expand the default for
# every shell it starts, the one that computes it included.
ifeq ($(IT_TAG),)
unexport IT_TAG
IT_TAG    = $(or $(IT_HASH),$(error IT_TAG: the integration image tag needs git to list its inputs, and each input present and readable (see above); in a tree without .git pass IT_TAG=<hash>))
endif
# The integration image and the compose project it runs under. CI names the
# project per run so that concurrent runs on one daemon never meet, and
# scripts/reap-stale-ci-stacks.sh removes what a killed run left, the image
# included once no container uses it.
IT_IMAGE   ?= go-quicraft-ci-it:$(IT_TAG)
IT_PROJECT ?= go-quicraft-it-$(DOCKER_TAG)
# What `make integration-test` runs in the integration image: the CI job's
# command, -race and serialized packages (see _integration-test). IT_PKGS is
# the package scope; ci.yml's integration shards pass a slice of it
# (`make it-shard-packages`).
IT_PKGS    ?= $(INT_TEST_DIR)/... $(CLUSTERPROOF_DIR)/... $(DURABLE_DIR)/...
# The image has no make: make expands IT_CMD on the host into a plain
# `go tool -modfile=tools/gotestsum/go.mod gotestsum ...` command line (see
# GOTESTSUM_TOOL), which names every failing test; a failure is never re-run.
# No junit or json file: the container's root and /tmp are gone when the run ends.
IT_CMD     ?= go $(GOTESTSUM_TOOL) --packages='$(IT_PKGS)' -- -race -count=1 -tags=integration$(if $(strip $(GO_BUILD_TAGS)),$(comma)$(GO_TAGS_CSV)) -timeout=1800s -p 1
# IT_WALSYNC=0 leaves the WAL-sync pass out of integration-test (ci.yml runs it as its own legs).
IT_WALSYNC ?= 1
# One suite in the integration image (integration-test-raft and friends): the
# image carries no make, so the target passes the go test command itself.
# $(call IT_SUITE_RUN,<timeout>,<packages>) runs it under the hardened compose
# service and tears the project down with its volumes however the run ends.
IT_SUITE_COMPOSE = GO_QUICRAFT_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)'
IT_SUITE_RUN = status=0; \
	$(IT_SUITE_COMPOSE) run --rm integration go test -race -count=1 -tags=integration$(if $(strip $(GO_BUILD_TAGS)),$(comma)$(GO_TAGS_CSV)) -timeout=$(1) $(2) || status=$$?; \
	$(IT_SUITE_COMPOSE) down --volumes >/dev/null 2>&1 || true; \
	exit $$status
# WAL-sync mode (#1164): the linearizability suite and the e2e Partition
# cases again with QUICRAFT_IT_WAL_SYNC=1, so every host fdatasyncs its WAL
# before an ack as production does (the harnesses' default skips it). Only the
# packages of that pair that are in IT_PKGS run, and nothing when neither is.
# integration-test runs it after IT_CMD succeeds, under the same teardown,
# unless IT_WALSYNC=0; the target integration-test-walsync runs it alone.
# ci.yml's package shards pass IT_WALSYNC=0 and its walsync-lin-a/-b and
# walsync-e2e legs run integration-test-walsync. Host side: the image has no
# make.
IT_WALSYNC_ALL     = $(filter $(INT_TEST_DIR)/...,$(IT_PKGS))
IT_WALSYNC_LIN     = $(if $(IT_WALSYNC_ALL)$(filter $(INT_TEST_DIR)/linearizability $(INT_TEST_DIR)/linearizability/...,$(IT_PKGS)),$(INT_TEST_DIR)/linearizability/...)
IT_WALSYNC_E2E     = $(if $(IT_WALSYNC_ALL)$(filter $(INT_TEST_DIR)/e2e $(INT_TEST_DIR)/e2e/...,$(IT_PKGS)),$(INT_TEST_DIR)/e2e)
IT_WALSYNC_TEST    = go test -race -count=1 -tags=integration$(if $(strip $(GO_BUILD_TAGS)),$(comma)$(GO_TAGS_CSV)) -timeout=1800s -p 1
IT_WALSYNC_COMPOSE = GO_QUICRAFT_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' \
	run --rm -e QUICRAFT_IT_WAL_SYNC=1 integration $(IT_WALSYNC_TEST)
# IT_RUN and IT_SKIP, when set, become the linearizability pass's -run and
# -skip (the e2e pass keeps its own -run 'Partition'). ci.yml splits the
# walsync-lin pass in two legs with them: leg a runs IT_RUN, leg b skips the
# same regex, so a new test always lands in one leg. Empty runs every test.
IT_RUN ?=
IT_SKIP ?=
IT_WALSYNC_FILTER = $(if $(strip $(IT_RUN)), -run '$(IT_RUN)')$(if $(strip $(IT_SKIP)), -skip '$(IT_SKIP)')
# A shell fragment, each command ended by `;`: it leaves the first failure's
# exit code in $$status and runs nothing after a failure.
IT_WALSYNC_RUN = \
	$(if $(IT_WALSYNC_LIN),echo "==> WAL-sync mode: $(IT_WALSYNC_LIN)"; \
	$(IT_WALSYNC_COMPOSE)$(IT_WALSYNC_FILTER) $(IT_WALSYNC_LIN) || status=$$?;) \
	$(if $(IT_WALSYNC_E2E),[ $$status -ne 0 ] || echo "==> WAL-sync mode: $(IT_WALSYNC_E2E) -run Partition"; \
	[ $$status -ne 0 ] || $(IT_WALSYNC_COMPOSE) -run 'Partition' $(IT_WALSYNC_E2E) || status=$$?;)

# durable-by-default (#1303, #1309): a three-replica shard with the default
# HostConfig and write mode, two followers' WAL fsync held; the write is
# acknowledged only once one of them fsyncs. Same hardened compose service
# and teardown as integration-test-raft.
.PHONY: integration-test-durable-by-default
integration-test-durable-by-default: docker-build-it
	@echo "==> Running durable-by-default integration tests in $(IT_IMAGE)..."
	@$(call IT_SUITE_RUN,600s,./test/durable/...)

.PHONY: integration-test-walsync
integration-test-walsync: $(if $(strip $(IT_WALSYNC_LIN)$(IT_WALSYNC_E2E)),docker-build-it)
	@$(if $(strip $(IT_WALSYNC_LIN)$(IT_WALSYNC_E2E)),status=0; $(IT_WALSYNC_RUN) \
	GO_QUICRAFT_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' \
		down --volumes >/dev/null 2>&1 || true; \
	exit $$status,echo "==> WAL-sync mode: no linearizability or e2e package in IT_PKGS; nothing to run")
# Internal: a devcontainer build of one stage. GO_IMAGE comes from the pin file;
# GO_BUILD_PROXY, when set in the caller's environment or on the make line,
# replaces the public module proxy for the build-time fetches. It reaches the
# build only as the BuildKit secret goproxy, read from the exported variable,
# never as a build argument: BuildKit records a build argument in the history
# of every RUN in its scope, and the value never
# appears on the docker command line.
export GO_BUILD_PROXY
DEVCONTAINER_BUILD = docker buildx build$(if $(strip $(BUILDX_PER_JOB)), --builder "$$builder") --load $(DOCKER_SECRET_ARGS) \
	--build-arg GO_IMAGE=$(GO_IMAGE) \
	$(if $(GO_BUILD_PROXY),--secret id=goproxy$(comma)env=GO_BUILD_PROXY) \
	-f $(DEVCONTAINER_DIR)/Dockerfile

# The make target docker-make runs inside the toolchain image, and the
# container network it runs on (bridge: the default ci target downloads
# modules and advisories; none: an offline run such as DOCKER_MAKE_TARGET=test).
DOCKER_MAKE_TARGET ?= ci
DOCKER_MAKE_NETWORK ?= bridge

# Builds both devcontainer images: toolchain, tagged by content, and integration.
.PHONY: docker-build
docker-build: docker-build-toolchain docker-build-it

# Built only when the daemon lacks the tag, as docker-build-it. Two jobs on one daemon can both miss the tag and race
# to build it; the loser's build fails with the tag already held, so a failed
# build re-inspects and succeeds when the tag is now there.
.PHONY: docker-build-toolchain
docker-build-toolchain:
	$(REQUIRE_BUILDX)
	@if docker image inspect '$(TOOLCHAIN_IMAGE)' >/dev/null 2>&1; then \
		echo "==> $(TOOLCHAIN_IMAGE) is already on the daemon"; \
	else \
		$(BUILDX_SETUP) \
		if ! $(DEVCONTAINER_BUILD) --target toolchain -t '$(TOOLCHAIN_IMAGE)' .; then \
			if docker image inspect '$(TOOLCHAIN_IMAGE)' >/dev/null 2>&1; then \
				echo "==> $(TOOLCHAIN_IMAGE) was built by a parallel job; using it"; \
			else \
				exit 1; \
			fi; \
		fi; \
	fi

# Built only when the daemon lacks the tag: the tag is the content, so a held
# image is this tree's.
# APK_INDEX_SUM reaches the integration stage only, whose `apk upgrade` it
# re-runs when the index moves.
.PHONY: docker-build-it
docker-build-it:
	$(REQUIRE_BUILDX)
	@if docker image inspect '$(IT_IMAGE)' >/dev/null 2>&1; then \
		echo "==> $(IT_IMAGE) is already on the daemon"; \
	else \
		$(BUILDX_SETUP) \
		$(DEVCONTAINER_BUILD) --build-arg APK_INDEX_SUM=$(APK_INDEX_SUM) \
			--target integration -t '$(IT_IMAGE)' .; \
	fi

# Prints the toolchain image tag; `make docker-build` builds it.
.PHONY: toolchain-image
toolchain-image:
	@echo $(TOOLCHAIN_IMAGE)

# Prints the integration image tag, go-quicraft-ci-it:<hash>, from the content
# (never from IT_IMAGE); `make docker-build` builds it when the daemon lacks it.
.PHONY: it-image
it-image:
	@echo go-quicraft-ci-it:$(IT_TAG)

# Runs `make $(DOCKER_MAKE_TARGET)` in the toolchain image against a copy of
# the checkout (scripts/in-toolchain-image.sh), so nothing is bind-mounted and
# it honours DOCKER_HOST. The container runs on DOCKER_MAKE_NETWORK (default
# bridge, which the ci target's lint and security downloads need); pass
# DOCKER_MAKE_NETWORK=none for an offline run.
#   make docker-make DOCKER_MAKE_NETWORK=none DOCKER_MAKE_TARGET=test
#   DOCKER_HOST=ssh://user@bench-host.example make docker-make
.PHONY: docker-make
docker-make: docker-build-toolchain
	IN_IMAGE_NETWORK='$(DOCKER_MAKE_NETWORK)' scripts/in-toolchain-image.sh '$(TOOLCHAIN_IMAGE)' make $(DOCKER_MAKE_TARGET)

# Removes the images the docker-build* targets made for this checkout.
.PHONY: docker-clean
docker-clean:
	@for image in $(TOOLCHAIN_IMAGE) $(IT_IMAGE); do \
		if docker image inspect "$$image" >/dev/null 2>&1; then docker image rm "$$image"; fi; \
	done

# Runs CMD in the toolchain image as the invoking user, with the checkout
# bind-mounted (compose service `toolchain`), offline and under the integration
# service's posture: make docker-run CMD='make lint'. A workstation target; CI
# copies the checkout in instead (scripts/in-toolchain-image.sh).
CMD ?= make build
.PHONY: docker-run
docker-run: docker-build-toolchain
	GO_QUICRAFT_TOOLCHAIN_TAG=$(TOOLCHAIN_TAG) GO_QUICRAFT_UID=$$(id -u) GO_QUICRAFT_GID=$$(id -g) \
		docker compose -f $(DEVCONTAINER_COMPOSE) -p go-quicraft-tc-$(DOCKER_TAG) \
		run --rm toolchain sh -c '$(CMD)'

# An interactive shell in the toolchain image (compose service `shell`, the
# checkout bind-mounted, the network on): modules come from the baked cache,
# then the public proxy into /tmp, so `make lint` works across the nested
# modules. CI never runs it.
.PHONY: docker-shell
docker-shell: docker-build-toolchain
	GO_QUICRAFT_TOOLCHAIN_TAG=$(TOOLCHAIN_TAG) GO_QUICRAFT_UID=$$(id -u) GO_QUICRAFT_GID=$$(id -g) \
		docker compose -f $(DEVCONTAINER_COMPOSE) -p go-quicraft-tc-$(DOCKER_TAG) \
		run --rm shell sh

.PHONY: docker-test
docker-test:
	$(MAKE) docker-run CMD='make test'

# Removes what an interrupted integration-test* run left of its compose project.
.PHONY: docker-integration-down
docker-integration-down:
	GO_QUICRAFT_IT_IMAGE='$(IT_IMAGE)' docker compose -f $(DEVCONTAINER_COMPOSE) -p '$(IT_PROJECT)' down --volumes

# ============================================================================
# Help
# ============================================================================

.PHONY: help
help:
	@echo "go-quicraft Build System"
	@echo ""
	@echo "Primary:"
	@echo "  all                    Build, test, and lint (default)"
	@echo "  build                  Compile all packages"
	@echo "  clean                  Remove build artifacts"
	@echo ""
	@echo "Unit Tests:"
	@echo "  test                   Run all unit tests with race detector"
	@echo "  test-<pkg>             Run tests for a specific package"
	@echo "    packages: proto, config, queue, invariant, logdb,"
	@echo "              raft, waldb, seal, rsm, session, snapshot,"
	@echo "              registry, engine, transport, quicraft, errors, sm,"
	@echo "              server, writemode"
	@echo ""
	@echo "Integration Tests (run in devcontainer automatically):"
	@echo "  integration-test            Run all integration tests in devcontainer"
	@echo "  integration-test-walsync    Linearizability + e2e Partition with WAL fsync on"
	@echo "  integration-test-durable-by-default  Default config acks only after quorum fsync"
	@echo "  integration-test-raft       Run raft integration tests in devcontainer"
	@echo "  integration-test-host       Run Host API tests in devcontainer"
	@echo "  integration-test-e2e        Run E2E multi-node cluster tests in devcontainer"
	@echo "  integration-test-linearizability  Run porcupine linearizability tests in devcontainer"
	@echo ""
	@echo "Fuzz Testing:"
	@echo "  fuzz-all               Run all fuzz targets (FUZZ_TIME=60s)"
	@echo "  fuzz-host              Fuzz the host identity file and snapshot artifact header and trailer"
	@echo "  fuzz-proto             Fuzz proto codec round-trips"
	@echo "  fuzz-transport         Fuzz transport frame decoding and the message-frame receive path"
	@echo "  fuzz-waldb             Fuzz WAL record decoding"
	@echo "  fuzz-seal              Fuzz AES-GCM encrypt/decrypt"
	@echo "  fuzz-session           Fuzz session encoding"
	@echo "  fuzz-raft              Fuzz adversarial raft message sequences and log recovery"
	@echo "    Flags: FUZZ_TIME=60s"
	@echo "  ci-fuzz-seeds          Seed + committed-corpus pass only (deterministic, no mutation)"
	@echo ""
	@echo "ErrorFS I/O Error Injection:"
	@echo "  errfs-waldb            Verbose run of the injected-I/O-failure suite"
	@echo "  ci-errfs               Same suite, CI parity (no -v)"
	@echo ""
	@echo "Benchmarks (smoke test only - single run, noise-prone):"
	@echo "  bench                  Run the benchmarks of every package, one after another"
	@echo "  bench-<pkg>            Run benchmarks for a specific package"
	@echo "    packages: proto, raft, waldb, seal, registry, engine, transport, quicraft,"
	@echo "              server, writemode"
	@echo "  bench-log-memory       Run the log memory limits with 1,000 shards (needs several GiB of disk)"
	@echo ""
	@echo "Benchmark Regression Gate (see docs/testing/benchmarking.md):"
	@echo "  bench-compare          Interleaved baseline-vs-current comparison (benchstat)"
	@echo "  bench-baseline         Record the working tree as a stored baseline"
	@echo "  install-benchstat      Install benchstat (required for proper statistics)"
	@echo "    Flags: BASELINE=origin/main  PERF_HOST=user@host"
	@echo "           BENCH_PKGS='./pkg/internal/raft/ ...'  BENCH_FILTER=."
	@echo "           BENCH_ROUNDS=8  BENCH_ITERS=100000x  BENCH_TIMEOUT=30m"
	@echo "    PERF_HOST selects where the binaries run. Unset = this machine"
	@echo "    (supported, and what CI uses); set it to a quiet dedicated host"
	@echo "    for tighter confidence intervals. The method is the same either way."
	@echo ""
	@echo "Performance Comparison (via perfcompare orchestrator):"
	@echo "  perf-build                   Build the perfcompare orchestrator"
	@echo "  perf-quicraft                Run QuicRaft benchmarks"
	@echo "  perf-etcd                    Run etcd/raft benchmarks"
	@echo "  perf-dragonboat              Run Dragonboat benchmarks"
	@echo "  perf-openraft                Run OpenRaft (Rust) benchmarks"
	@echo "  perf-compare                 Compare systems (SYSTEMS=\"quicraft etcd\")"
	@echo "  perf-compare-all             Compare all systems"
	@echo "  (the four above store nothing and need no profile)"
	@echo ""
	@echo "Machine profiles (PERF_PROFILE is required; no default):"
	@echo "  perf-run                     Run into profiles/<name>/results"
	@echo "  perf-generate                Generate that profile's documents + charts"
	@echo "  perf-all                     perf-run then perf-generate"
	@echo "  perf-env                     Capture a machine's specs into the profile"
	@echo "    (PERF_HOST_LABEL, default the profile name; PERF_HARDWARE_CLASS)"
	@echo "  perf-remote                  Stage, capture, run, fetch and generate, on PERF_HOST"
	@echo "  perf-remote-status           Tail a remote run already in flight"
	@echo "    Flags: PERF_PROFILE=<profile> PERF_HOST=user@host PERF_SYSTEMS=all"
	@echo "           BENCHTIME=30s PERF_TIMEOUT=7200s PERF_EXTRA=--no-build"
	@echo ""
	@echo "Coverage (minimum $(COVER_MIN)%):"
	@echo "  coverage               Run total coverage report"
	@echo "  coverage-report        Print the last run's coverage, write build/coverage/total.html"
	@echo "  coverage-<pkg>         Run coverage for a specific package"
	@echo "    packages: proto, config, queue, invariant, logdb,"
	@echo "              raft, waldb, seal, rsm, session,"
	@echo "              registry, engine, transport, quicraft, errors, sm,"
	@echo "              server, writemode"
	@echo ""
	@echo "CI Pipeline:"
	@echo "  ci                     Untagged pipeline (fmt→vet→lint→security→build→test)"
	@echo "  ci-full                ci + every build-tagged suite and every module."
	@echo "                         This is what .github/workflows/ci.yml runs."
	@echo "  ci-integration         Integration suite on the host (-tags=integration, -p 1)"
	@echo "  ci-errfs               ErrorFS fault injection (-tags=quicraft_errfs)"
	@echo "  ci-nextwire            Mixed-version upgrade test (-tags=quicraft_nextwire)"
	@echo "  ci-fuzz-seeds          Every fuzz target vs its seeds + committed corpus"
	@echo "  ci-modules             Build and vet every go.mod in the tree"
	@echo "  ci-cross               Build and vet every module for each of CROSS_PLATFORMS"
	@echo ""
	@echo "FIPS:"
	@echo "  build-fips             Compile check: GOFIPS140=$(FIPS_MODULE) and latest, untagged and -tags fips"
	@echo "  verify-fips            Approved-only check: -tags fips under GODEBUG=fips140=only,"
	@echo "                         once per module version (GOFIPS140=$(FIPS_MODULE) and latest)"
	@echo "                         (covers the QUIC transport; excludes only"
	@echo "                         pkg/internal/transport/revocation -- see the Makefile)"
	@echo "  verify-fips-exempt     That excluded tree, same two runs under GODEBUG=fips140=on"
	@echo "                         (OCSP CertID SHA-1; the exemption is documented)"
	@echo ""
	@echo "Linting:"
	@echo "  lint                   Run golangci-lint in every module (install-lint's build, not PATH)"
	@echo "  check-tool-versions    Assert every golangci-lint pin matches GOLANGCI_VERSION"
	@echo "  check-lint-toolchain   Assert the installed analyser can analyse this module"
	@echo "  vet                    Run go vet"
	@echo "  fmt                    Check gofmt formatting"
	@echo ""
	@echo "Security:"
	@echo "  security               Full suite: gosec, govulncheck, go mod verify, trivy fs"
	@echo "  gosec                  Run gosec security scanner"
	@echo "  vuln                   Run govulncheck vulnerability scanner"
	@echo "  modverify              Verify module integrity against go.sum"
	@echo "  deps-check             Fail if a direct dependency of ANY module is behind"
	@echo "                         its newest release (nightly; not in the push gate)"
	@echo "  trivy                  Run Trivy filesystem scan (CRITICAL,HIGH)"
	@echo "  trivy-image            Build and scan the local Docker images with Trivy"
	@echo "                         (not part of 'security' -- needs Docker; run it"
	@echo "                          when a Dockerfile or its base image changes)"
	@echo ""
	@echo "Tool Installation:"
	@echo "  install-tools          Install all CI tools (golangci-lint, gosec, govulncheck, trivy)"
	@echo "  install-lint           Build the pinned golangci-lint with this repo's Go"
	@echo "  install-gosec          Install gosec"
	@echo "  install-govulncheck    Install govulncheck"
	@echo "  install-trivy          Install the pinned Trivy into .tools/bin"
	@echo ""
	@echo "Docker:"
	@echo "  docker-build                   Build the devcontainer toolchain and integration images"
	@echo "  docker-run CMD='make lint'     Run CMD in the toolchain image, checkout bind-mounted"
	@echo "  toolchain-image                Print the toolchain image tag (content-hashed)"
	@echo "  docker-make                    Run make DOCKER_MAKE_TARGET (default ci) in the"
	@echo "                                 toolchain image; honours DOCKER_HOST for a remote daemon;"
	@echo "                                 DOCKER_MAKE_NETWORK=none (default bridge) runs it offline"
	@echo "  docker-clean                   Remove this checkout's docker-build* images"
	@echo "  docker-shell                   Open a networked shell in the toolchain image (modules via the public proxy)"
	@echo "  docker-test                    Run make test in the toolchain image"
	@echo "  docker-integration-down        Stop and clean integration containers"

# Builds never resolve through a workspace; this ignores stray go.work files.
export GOWORK=off

# ---------------------------------------------------------------------------
# Release
#
# `make release-candidate VERSION=vX.Y.Z-rc.N` or `make release VERSION=vX.Y.Z`.
# No alpha is cut here: .github/workflows/release-on-push.yml publishes them.
# The version is explicit; the recipe never guesses. Every git write goes
# through RELEASE_GIT, the tag is annotated, only the release commit and its
# tags are pushed (atomically, by object ID), any failing step aborts before
# anything is pushed, and the push is read back from the remote before the
# release is reported.
# ---------------------------------------------------------------------------

# RELEASE_GIT is the git command every write runs through. The default is plain
# git, which signs per the releaser's own configuration (gpg.format=ssh,
# user.signingkey, commit.gpgsign, tag.gpgsign). A signing wrapper is named with
# any leading arguments it takes, e.g. RELEASE_GIT='/path/to/wrapper project';
# the value is split on whitespace into a command and its arguments.
#
# Trust model. RELEASE_GIT is trusted to authenticate and nothing else; in the
# company flow it is the wrapper that carries the push credentials, so the push
# has to run through it. Every read is plain git. After the writes, plain git
# resolves the release commit and its tag objects to object IDs, checks that
# the commit is exactly the VERSION bump (plus the contrib/dragonboat parent
# pin) on top of the main it started from and that each tag object targets it
# under its own name, and verifies every signature against RELEASE_ALLOWED_SIGNERS. The push names those object IDs,
# never a ref a helper could move. A helper can still ignore what it is asked
# to push, so afterwards plain git reads the remote back, at the URL resolved
# before RELEASE_GIT first ran, and the release fails unless the branch and every
# tag name exactly the verified objects. The read-back uses the releaser's own
# transport, which the duplicate-tag check already requires. A helper that
# rewrites the releaser's git configuration or binaries is outside what any
# recipe can check.

# (RELEASE_GIT defaults to plain git; the default is set at the top of this
# file, ahead of the `unexport` that keeps command-line values out of $(shell).)
# RELEASE_ALLOWED_SIGNERS is the trust anchor, a git allowed-signers file
# (gpg.ssh.allowedSignersFile format), relative to the checkout root. The
# release commit's author e-mail must be a principal in it, and the commit and
# both tags must carry SSH signatures that verify against a key it lists for
# that principal. A missing file fails the release before anything is written.

# (Defaulted at the top of this file, like RELEASE_GIT.)
# The git remote the release commit and tags are pushed to. Its existence is
# checked before anything is written.

# (Defaulted at the top of this file, like RELEASE_GIT.)
# deps-latest updates first-party dependencies to their highest tag, including
# -alpha prereleases, which a bare 'go get @latest' ignores.

.PHONY: release release-alpha release-candidate deps-latest

# Each settable variable reaches the recipe once, through these target-specific
# exports, and the body reads only the $$REL_* shell parameters, so a value is
# never expanded into recipe text. $(value ...) keeps make from expanding a
# $(shell ...) in a command-line value. $(origin ...) accepts VERSION only from
# the command line, not from an inherited environment variable.
#
# release-body is shared by release-candidate (vX.Y.Z-rc.N) and release
# (vX.Y.Z); every guard applies to both, and only release-candidate also sets
# REL_UPGRADE_GATE.
# release.yml publishes a tag with no alpha/beta/rc suffix as a full release.
#
# Before VERSION is written, the recipe fetches $$REL_REMOTE's main into
# FETCH_HEAD and refuses unless the local main is that same commit, so the
# atomic push can only publish the release commit on top of a main the remote
# already holds; a local commit that never landed through a PR (and never
# passed its CI) is refused, not published and tagged. A failed fetch refuses:
# an unreachable remote is not a matching main. The fetch passes --refmap=
# (empty) and turns pruning off, as release-wire-gate's fetches do, so a
# configured remote.<name>.fetch mapping cannot move or delete a local ref.
#
# In release and release-candidate (REL_ONE_COMMIT), the release commit is
# written only on top of the main commit release-preflight recorded
# (quicraft-release-validated); a missing or empty record refuses. In
# release-candidate (REL_UPGRADE_GATE), it must also be the commit
# release-upgrade-gate recorded as tested.
#
# The write, verify, push and read-back steps run as one shell, so the object
# IDs resolved after the writes are the ones verified, pushed and compared.
#
# Verification runs with an allowed-signers file holding only the lines that
# name the commit's author, so a key the anchor lists for someone else does not
# verify. The gpg.*program settings disable OpenPGP and X.509 verification: only
# an SSH signature checked against the anchor can pass, never a key that merely
# happens to be trusted in a local keyring.
#
# contrib/dragonboat is its own module. A consumer ignores its replace of the
# parent and resolves the parent through its require, so the release commit
# pins that require to the version being cut and the contrib/dragonboat/<version>
# tag is made beside the root and test/performance tags, signed and pushed the
# same way. release-contrib-pin rewrites the one require line on stdin or in the
# named file to $$REL_VERSION and fails unless exactly one such line exists; the
# guard runs it read-only before anything is written, and the verification
# re-derives the pinned go.mod from main to compare it with the release commit.
release-contrib-pin = awk -v v="$$REL_VERSION" '$$1 == "require" && $$2 == "github.com/jeremyhahn/go-quicraft" && NF == 3 { $$3 = v; n++ } { print } END { exit n == 1 ? 0 : 1 }'

# One release runs at a time in a clone (#1720). Two invocations share the
# records in the git directory (quicraft-release-validated and
# quicraft-release-upgrade-tested), so a second one could overwrite the first's
# record between its check and its commit. release-lock, the first step of
# release and release-candidate, takes the release lock: it
# creates the directory quicraft-release.lock in the git directory (mkdir is
# atomic) and writes into it a random value and the process ID of the make
# running the release. A second invocation finds the directory and stops with
# an error that names the lock; when the recorded make is not running, it says
# the lock is stale and how to remove it, and never removes it itself. Every
# later recipe line starts with release-lock-hold, which refuses unless the
# lock still holds this invocation's value and, if the line fails, removes the
# lock only while it is still this invocation's. A line that sets its own EXIT
# trap calls release_unlock from it. release-unlock, the last step, removes
# the lock after a release that succeeded. An interrupted release can leave a
# stale lock behind; the next invocation reports it.
release-lock-token = $(eval release-lock-token := $(shell od -An -N16 -tx1 /dev/urandom 2>/dev/null | tr -d ' \n'))$(release-lock-token)
release-lock-path = git rev-parse --path-format=absolute --git-path quicraft-release.lock
release-lock = @lock="$$($(release-lock-path))" || { echo "ERROR: could not locate the release lock in the git directory. Nothing has been written."; exit 1; }; \
	printf '%s\n' "$(release-lock-token)" | grep -Eq '^[0-9a-f]{32}$$' || { echo "ERROR: could not make the random value of the release lock. Nothing has been written."; exit 1; }; \
	if ! err="$$(mkdir "$$lock" 2>&1)"; then \
	  if [ ! -d "$$lock" ]; then echo "ERROR: could not create the release lock $$lock: $$err. Nothing has been written."; exit 1; fi; \
	  owner="$$(cat "$$lock/owner" 2>/dev/null)"; pid="$${owner\#\#* }"; \
	  if [ -n "$$owner" ] && kill -0 "$$pid" 2>/dev/null; then echo "ERROR: another release is running in this clone and holds the release lock $$lock (owner $$owner). One release runs at a time: wait for it to end. If it is not a release of this clone, the lock is stale: remove it with rm -rf '$$lock'. Nothing has been written."; \
	  else echo "ERROR: the release lock $$lock is stale: the make that took it ($${owner:-no owner recorded}) is not running. One release runs at a time; if no release is running in this clone, remove the stale lock with rm -rf '$$lock' and run the release again. Nothing has been written."; fi; \
	  exit 1; \
	fi; \
	printf '%s %s\n' "$(release-lock-token)" "$$PPID" > "$$lock/owner" || { rm -rf "$$lock"; echo "ERROR: could not write the release lock $$lock. Nothing has been written."; exit 1; }
release-lock-hold = lock="$$($(release-lock-path))" || { echo "ERROR: could not locate the release lock in the git directory. Refusing to continue."; exit 1; }; \
	release_held() { test "$$(cat "$$lock/owner" 2>/dev/null)" = "$(release-lock-token) $$PPID"; }; \
	release_unlock() { ! release_held || rm -rf "$$lock"; }; \
	release_held || { echo "ERROR: this release no longer holds the release lock $$lock: it was removed or another release took it. One release runs at a time; run it again from the start when no other release is running. Refusing to continue."; exit 1; }; \
	trap 'rc=$$?; test $$rc -eq 0 || release_unlock' EXIT;
release-unlock = @$(release-lock-hold) rm -rf "$$lock" || { echo "ERROR: could not remove the release lock $$lock after the release. Remove it with rm -rf '$$lock'."; exit 1; }

# release-entry-checks are the read-only checks of the inputs every release
# target makes first: the version is stated and of the target's form, the
# branch is main, RELEASE_GIT runs, the allowed-signers file is readable and
# the release remote resolves. release-main-check fetches $$REL_REMOTE's main
# into FETCH_HEAD and refuses unless the local main is that same commit,
# leaving it in $$local_main; it is one shell line, so a recipe line can go on
# after it.
define release-entry-checks
@$(release-lock-hold) test -n "$$REL_VERSION" || { echo "ERROR: state the version explicitly: make $$REL_TARGET VERSION=$$REL_FORM (release-versioning.md decides patch/minor/major -- the recipe refuses to guess)"; exit 1; }
@$(release-lock-hold) test "$$(printf '%s\n' "$$REL_VERSION" | grep -c '')" = 1 && printf '%s' "$$REL_VERSION" | grep -Eq "$$REL_PATTERN" || { echo "ERROR: VERSION is not of the form $$REL_FORM (no leading zeroes, one line, nothing before or after it): $$REL_VERSION"; exit 1; }
@$(release-lock-hold) test "$$(git rev-parse --abbrev-ref HEAD)" = main || { echo "ERROR: releases are cut from main; you are on $$(git rev-parse --abbrev-ref HEAD). 'push $$REL_REMOTE HEAD' would publish this branch."; exit 1; }
@$(release-lock-hold) set -- $$REL_GIT; test $$# -gt 0 && command -v "$$1" >/dev/null 2>&1 || { echo 'ERROR: RELEASE_GIT does not name an executable command -- every git write in this recipe runs through it, and a bad command must fail before VERSION is written'; exit 1; }
@$(release-lock-hold) test -f "$$REL_SIGNERS" && test -r "$$REL_SIGNERS" || { echo "ERROR: the allowed-signers file $$REL_SIGNERS is missing or unreadable. It is the trust anchor the release is verified against; set RELEASE_ALLOWED_SIGNERS to a git allowed-signers file listing your signing key. Nothing has been written."; exit 1; }
@$(release-lock-hold) test -n "$$REL_REMOTE" || { echo 'ERROR: RELEASE_REMOTE is empty -- set it to the remote the release tag is pushed to'; exit 1; }
@$(release-lock-hold) git remote get-url "$$REL_REMOTE" >/dev/null 2>&1 || { echo "ERROR: no git remote named $$REL_REMOTE. Set RELEASE_REMOTE to the remote the release tag is pushed to; the duplicate-tag check below cannot answer against a remote that does not resolve"; exit 1; }
endef

release-main-check = git -c fetch.pruneTags=false -c "remote.$$REL_REMOTE.pruneTags=false" fetch --quiet --no-tags --refmap= --no-prune --no-prune-tags "$$REL_REMOTE" refs/heads/main || { echo "ERROR: could not fetch main from $$REL_REMOTE to compare it with the local main. Refusing to continue: an unreachable remote is not a matching main. Nothing has been written."; exit 1; }; \
local_main="$$(git rev-parse --verify -q 'refs/heads/main^{commit}')" && remote_main="$$(git rev-parse --verify -q 'FETCH_HEAD^{commit}')" || { echo "ERROR: could not resolve the local main or the main fetched from $$REL_REMOTE. Nothing has been written."; exit 1; }; \
test "$$local_main" = "$$remote_main" || { echo "ERROR: the local main $$local_main is not $$REL_REMOTE's main $$remote_main. A release is cut from the main the remote holds, which landed through a PR and passed its CI; publishing a local commit the remote does not hold would put it on main untested. Bring the local main to $$REL_REMOTE's main and run the release again. Nothing has been written."; exit 1; }

# release-preflight runs first in release and release-candidate (#1465), before
# any gate runs a script from the checkout: release-entry-checks, a clean
# tree and release-main-check. It records the checked main commit in the git
# directory (quicraft-release-validated), and release-wire-gate runs its
# scripts only from a worktree of that recorded commit. A failed check leaves
# no record, and the record of an earlier run is removed as the first step,
# before release-entry-checks, so no later run reads it. A git status that
# fails refuses: a state that cannot be read is not a clean tree. release-body still makes
# every check itself afterwards, because time passes while the gates run, and
# in release and release-candidate (REL_ONE_COMMIT) it writes nothing unless
# main is still the recorded commit: every gate and the release parent use
# one checked commit.
define release-preflight
@$(release-lock-hold) validated_file="$$(git rev-parse --git-path quicraft-release-validated)" && rm -f "$$validated_file" || { echo "ERROR: could not clear the record of the checked main commit. Nothing has been written."; exit 1; }
$(release-entry-checks)
@$(release-lock-hold) st="$$(git status --porcelain)" || { echo 'ERROR: could not read the working tree state: git status failed. A state that cannot be read is not a clean tree, so the release gates do not run. Nothing has been written.'; exit 1; }; \
test -z "$$st" || { echo 'ERROR: working tree not clean. The release gates run scripts of the commit being released, so they run only on a clean main that the release remote holds. Nothing has been written.'; exit 1; }
@$(release-lock-hold) validated_file="$$(git rev-parse --git-path quicraft-release-validated)" || { echo "ERROR: could not locate the record of the checked main commit. Nothing has been written."; exit 1; }; \
$(release-main-check); \
printf '%s\n' "$$local_main" > "$$validated_file" || { echo "ERROR: could not record the checked main commit. Nothing has been written."; exit 1; }
endef

define release-body
$(release-entry-checks)
@$(release-lock-hold) ! git rev-parse -q --verify "refs/tags/$$REL_VERSION" >/dev/null || { echo "ERROR: tag $$REL_VERSION already exists locally"; exit 1; }
@$(release-lock-hold) rc=0; git ls-remote --exit-code --tags "$$REL_REMOTE" "refs/tags/$$REL_VERSION" >/dev/null 2>&1 || rc=$$?; \
case "$$rc" in \
  0) echo "ERROR: tag $$REL_VERSION already exists on $$REL_REMOTE (a local check alone would miss this and fail the push AFTER committing VERSION)"; exit 1 ;; \
  2) : ;; \
  *) echo "ERROR: could not reach $$REL_REMOTE to check whether tag $$REL_VERSION exists. Refusing to continue: an unreachable remote is not an absent tag"; exit 1 ;; \
esac
@$(release-lock-hold) st="$$(git status --porcelain)" || { echo 'ERROR: could not read the working tree state: git status failed. A state that cannot be read is not a clean tree. Nothing has been written.'; exit 1; }; \
test -z "$$st" || { echo 'ERROR: working tree not clean'; exit 1; }
@$(release-lock-hold) ver="## [$${REL_VERSION#v}]"; awk -v ver="$$ver" 'index($$0, ver) == 1 { f = 1 } END { exit f ? 0 : 1 }' CHANGELOG.md || { echo "ERROR: CHANGELOG.md has no \"$$ver\" section heading. Matched LITERALLY and anchored at the line start, at least as strictly as .github/workflows/release.yml matches it -- an unanchored prose mention does not count, and neither does a near-miss heading"; exit 1; }
@$(release-lock-hold) $(release-contrib-pin) contrib/dragonboat/go.mod >/dev/null || { echo "ERROR: contrib/dragonboat/go.mod does not hold exactly one 'require github.com/jeremyhahn/go-quicraft <version>' line. The release commit pins it to $$REL_VERSION so the contrib/dragonboat/$$REL_VERSION tag is importable; nothing has been written."; exit 1; }
@$(release-lock-hold) ! git rev-parse -q --verify "refs/tags/contrib/dragonboat/$$REL_VERSION" >/dev/null || { echo "ERROR: tag contrib/dragonboat/$$REL_VERSION already exists locally"; exit 1; }
@$(release-lock-hold) ! git rev-parse -q --verify "refs/tags/test/performance/$$REL_VERSION" >/dev/null || { echo "ERROR: tag test/performance/$$REL_VERSION already exists locally"; exit 1; }
@$(release-lock-hold) for t in "test/performance/$$REL_VERSION" "contrib/dragonboat/$$REL_VERSION"; do \
  rc=0; git ls-remote --exit-code --tags "$$REL_REMOTE" "refs/tags/$$t" >/dev/null 2>&1 || rc=$$?; \
  case "$$rc" in \
    0) echo "ERROR: tag $$t already exists on $$REL_REMOTE (the release would fail at the push AFTER committing VERSION and tagging $$REL_VERSION)"; exit 1 ;; \
    2) : ;; \
    *) echo "ERROR: could not reach $$REL_REMOTE to check whether tag $$t exists. Refusing to continue: an unreachable remote is not an absent tag"; exit 1 ;; \
  esac; \
done
@$(release-lock-hold) $(release-main-check)
@$(release-lock-hold) url="$$(git remote get-url "$$REL_REMOTE")" && base="$$(git rev-parse --verify -q 'refs/heads/main^{commit}')" || { echo "ERROR: could not resolve $$REL_REMOTE's URL or main before writing anything"; exit 1; }; \
relgit() { printf '%s\n' "$$REL_GIT $$*"; $$REL_GIT "$$@"; }; \
if [ -n "$$REL_ONE_COMMIT" ]; then validated="$$(cat "$$(git rev-parse --git-path quicraft-release-validated)" 2>/dev/null)"; test -n "$$validated" && test "$$base" = "$$validated" || { echo "ERROR: main $$base is not the commit release-preflight checked and the release gates ran on ($${validated:-none recorded}). Every gate and the release parent use one checked commit; run the release again from the start. Nothing has been written."; exit 1; }; fi; \
if [ -n "$$REL_UPGRADE_GATE" ]; then tested="$$(cat "$$(git rev-parse --git-path quicraft-release-upgrade-tested)" 2>/dev/null)"; test -n "$$tested" && test "$$base" = "$$tested" || { echo "ERROR: main $$base is not the commit the upgrade gate tested ($${tested:-none recorded}). Refusing to publish a commit the upgrade test did not pass on. Nothing has been written."; exit 1; }; fi; \
cmod=contrib/dragonboat/go.mod; \
printf '%s\n' "$${REL_VERSION#v}" > VERSION || exit 1; \
$(release-contrib-pin) "$$cmod" > "$$cmod.release" && mv "$$cmod.release" "$$cmod" || { rm -f "$$cmod.release"; echo "ERROR: could not pin $$cmod to $$REL_VERSION. Nothing has been committed. Reset with: git checkout -- VERSION $$cmod"; exit 1; }; \
relgit add VERSION "$$cmod" || exit 1; \
relgit commit -m "chore(release): $$REL_VERSION" || exit 1; \
relgit tag -a "$$REL_VERSION" -m "$$REL_VERSION" || exit 1; \
relgit tag -a "test/performance/$$REL_VERSION" -m "test/performance $$REL_VERSION (lockstep with root $$REL_VERSION)" || exit 1; \
relgit tag -a "contrib/dragonboat/$$REL_VERSION" -m "contrib/dragonboat $$REL_VERSION (lockstep with root $$REL_VERSION)" || exit 1; \
reset="git reset --hard $$base && git tag -d $$REL_VERSION test/performance/$$REL_VERSION contrib/dragonboat/$$REL_VERSION"; \
commit="$$(git rev-parse --verify -q 'refs/heads/main^{commit}')" && \
tag="$$(git rev-parse --verify -q "refs/tags/$$REL_VERSION")" && \
ptag="$$(git rev-parse --verify -q "refs/tags/test/performance/$$REL_VERSION")" && \
ctag="$$(git rev-parse --verify -q "refs/tags/contrib/dragonboat/$$REL_VERSION")" || { echo "ERROR: the release commit or one of its tags does not resolve. Nothing has been pushed. Reset with: $$reset"; exit 1; }; \
for t in "$$tag" "$$ptag" "$$ctag"; do \
  test "$$(git cat-file -t "$$t")" = tag || { echo "ERROR: $$t is not a tag object -- a lightweight tag; releases are annotated and signed. Nothing has been pushed. Reset with: $$reset"; exit 1; }; \
done; \
test "$$(git rev-list --parents -n 1 "$$commit")" = "$$commit $$base" || { echo "ERROR: the release commit $$commit is not a single commit on top of main $$base. Nothing has been pushed. Reset with: $$reset"; exit 1; }; \
test "$$(git diff-tree -r --no-commit-id --name-only "$$base" "$$commit")" = "$$(printf 'VERSION\n%s' "$$cmod")" && test "$$(git cat-file blob "$$commit:VERSION")" = "$${REL_VERSION#v}" && \
pinned_mod="$$(git cat-file blob "$$base:$$cmod" | $(release-contrib-pin))" && test "$$(git cat-file blob "$$commit:$$cmod")" = "$$pinned_mod" || { echo "ERROR: the release commit $$commit changes more than VERSION and the parent requirement in $$cmod, or VERSION does not read $${REL_VERSION#v}, or $$cmod does not require the parent at $$REL_VERSION. Nothing has been pushed. Reset with: $$reset"; exit 1; }; \
for pair in "$$tag $$REL_VERSION" "$$ptag test/performance/$$REL_VERSION" "$$ctag contrib/dragonboat/$$REL_VERSION"; do \
  set -- $$pair; \
  git cat-file tag "$$1" | awk -v o="object $$commit" -v n="tag $$2" 'NR == 1 { a = ($$0 == o) } NR == 2 { b = ($$0 == "type commit") } NR == 3 { c = ($$0 == n) } END { exit !(a && b && c) }' || { echo "ERROR: tag object $$1 does not point at the release commit $$commit under the name $$2. Nothing has been pushed. Reset with: $$reset"; exit 1; }; \
done; \
author="$$(git log -1 --format='%ae' "$$commit")"; \
pinned="$$(mktemp)" || exit 1; trap 'rc=$$?; rm -f "$$pinned"; test $$rc -eq 0 || release_unlock' EXIT; \
awk -v who="$$author" '/^[[:space:]]*(#|$$)/ { next } { n = split($$1, p, ","); for (i = 1; i <= n; i++) if (p[i] == who) { print; next } }' "$$REL_SIGNERS" > "$$pinned" || exit 1; \
test -s "$$pinned" || { echo "ERROR: the release commit's author <$$author> is not a principal in $$REL_SIGNERS. Nothing has been pushed. Reset with: $$reset"; exit 1; }; \
verify() { git -c gpg.program=false -c gpg.openpgp.program=false -c gpg.x509.program=false -c gpg.ssh.allowedSignersFile="$$pinned" "$$@" >/dev/null 2>&1; }; \
rc=0; \
verify verify-commit "$$commit" || { echo "ERROR: the release commit's signature does not verify against a key $$REL_SIGNERS lists for <$$author>. Nothing has been pushed. Reset with: $$reset"; rc=1; }; \
for pair in "$$tag $$REL_VERSION" "$$ptag test/performance/$$REL_VERSION" "$$ctag contrib/dragonboat/$$REL_VERSION"; do \
  set -- $$pair; \
  verify verify-tag "$$1" || { echo "ERROR: tag $$2's signature does not verify against a key $$REL_SIGNERS lists for <$$author>. Nothing has been pushed. Reset with: $$reset"; rc=1; }; \
done; \
test $$rc -eq 0 || exit 1; \
relgit push --atomic "$$REL_REMOTE" "$$commit:refs/heads/main" "$$tag:refs/tags/$$REL_VERSION" "$$ptag:refs/tags/test/performance/$$REL_VERSION" "$$ctag:refs/tags/contrib/dragonboat/$$REL_VERSION" || { echo "ERROR: the push through RELEASE_GIT failed. An atomic push publishes nothing on failure, but RELEASE_GIT is not trusted to have been atomic: inspect $$url before running the release again."; exit 1; }; \
published="$$(git ls-remote "$$url" refs/heads/main "refs/tags/$$REL_VERSION" "refs/tags/test/performance/$$REL_VERSION" "refs/tags/contrib/dragonboat/$$REL_VERSION")" || { echo "ERROR: RELEASE_GIT reported a successful push, but $$url could not be read back, so it does not hold the verified release as far as this recipe can tell. Inspect it before announcing anything."; exit 1; }; \
for pair in "refs/heads/main $$commit" "refs/tags/$$REL_VERSION $$tag" "refs/tags/test/performance/$$REL_VERSION $$ptag" "refs/tags/contrib/dragonboat/$$REL_VERSION $$ctag"; do \
  set -- $$pair; \
  got="$$(printf '%s\n' "$$published" | awk -v r="$$1" '$$2 == r { print $$1 }')"; \
  test "$$got" = "$$2" || { echo "ERROR: $$url has $$1 at $${got:-nothing}; the verified release has it at $$2."; rc=1; }; \
done; \
test $$rc -eq 0 || { echo "ERROR: RELEASE_GIT reported a successful push, but $$url does not hold the verified release. Do not announce it; inspect the remote."; exit 1; }; \
echo "Released $$REL_VERSION (signed, annotated; root, test/performance and contrib/dragonboat tags pushed atomically and read back from $$url)"
endef

# release-wire-gate runs scripts/check-wire-version.sh and then
# scripts/check-disk-format.sh (the persisted disk layouts, judged for the
# version being released, $$REL_VERSION) against the newest non-alpha v* tag
# the release remote $$REL_REMOTE advertises, before release and
# release-candidate write anything. It runs after release-preflight, and only
# on the clean main commit that release-preflight recorded: both scripts run
# in a detached temporary git worktree of that commit, never the live
# checkout, and a trap removes the worktree on every exit. The disk gate is skipped only in a tree
# holding neither the script nor pkg/proto/testdata/golden/. The remote's v* tags are fetched into
# refs/release-baseline/ and the baseline is chosen from that namespace only,
# so a local-only tag (even one sorting higher) is never the baseline, and a
# --no-tags or single-branch clone does not skip the gate. Both fetches turn
# tag pruning off (fetch.pruneTags / remote.<name>.pruneTags would otherwise
# add refs/tags/*:refs/tags/* and delete local-only tags); only
# refs/release-baseline/ is pruned. Both fetches also pass --refmap= (empty):
# a refspec named on the command line does not stop git applying the
# configured remote.<name>.fetch mappings to matching local refs, so a
# configured +refs/tags/*:refs/tags/* would otherwise force-overwrite a
# clashing local v* tag before the clash check below. The chosen tag is
# then fetched explicitly into refs/tags/ without force: a clashing local tag
# refuses. A failed fetch refuses: an unreachable remote is not an absent
# baseline. When the release remote advertises no non-alpha v* tag the gate
# fails closed if the tree holds pkg/proto/testdata/wire_layout.golden (it
# has a wire layout to protect), and is skipped only when that golden is
# absent. An empty or unresolved $$REL_REMOTE is refused by release-preflight
# before the gate runs.
release-wire-gate = @$(release-lock-hold) if test -n "$$REL_REMOTE" && git remote get-url "$$REL_REMOTE" >/dev/null 2>&1; then \
	validated="$$(cat "$$(git rev-parse --git-path quicraft-release-validated)" 2>/dev/null)"; \
	test -n "$$validated" && test "$$(git rev-parse --abbrev-ref HEAD)" = main && test "$$(git rev-parse --verify -q 'refs/heads/main^{commit}')" = "$$validated" && test -z "$$(git status --porcelain)" || { echo "ERROR: the wire gate runs only the scripts of the main commit release-preflight checked against $$REL_REMOTE ($${validated:-none recorded}), on a clean main at that commit; main, the branch or the working tree is not that. Nothing has been written."; exit 1; }; \
	git -c fetch.pruneTags=false -c "remote.$$REL_REMOTE.pruneTags=false" fetch --quiet --no-tags --refmap= --prune --no-prune-tags "$$REL_REMOTE" '+refs/tags/v*:refs/release-baseline/v*' || { echo "ERROR: could not fetch tags from $$REL_REMOTE to choose the wire version baseline. Refusing to continue: an unreachable remote is not an absent baseline. Nothing has been written."; exit 1; }; \
	tag="$$(git for-each-ref --sort=-v:refname --format='%(refname:lstrip=2)' refs/release-baseline/ | grep -v -- '-alpha$$' | head -n 1)"; \
	work="$$(mktemp -d)" || { echo "ERROR: could not make the wire gate's temporary directory. Nothing has been written."; exit 1; }; \
	trap 'rc=$$?; git worktree remove --force "$$work/tree" >/dev/null 2>&1; rm -rf "$$work"; test $$rc -eq 0 || release_unlock' EXIT; \
	git worktree add -q --detach "$$work/tree" "$$validated" || { echo "ERROR: could not make a worktree of the checked main commit $$validated. Nothing has been written."; exit 1; }; \
	if [ -z "$$tag" ] && [ -e "$$work/tree/pkg/proto/testdata/wire_layout.golden" ]; then echo "ERROR: $$REL_REMOTE advertises no non-alpha v* release tag to use as the wire version baseline, but this tree holds pkg/proto/testdata/wire_layout.golden, so it has a wire layout to protect. Refusing to continue: push the baseline release tag to $$REL_REMOTE first. Nothing has been written."; exit 1; \
	elif [ -z "$$tag" ]; then echo "check-wire-version: no non-alpha v* release tag yet; skipping the wire version gate"; \
	else git -c fetch.pruneTags=false -c "remote.$$REL_REMOTE.pruneTags=false" fetch --quiet --no-tags --refmap= --no-prune --no-prune-tags "$$REL_REMOTE" "refs/tags/$$tag:refs/tags/$$tag" || { echo "ERROR: could not fetch the wire version baseline tag $$tag from $$REL_REMOTE into refs/tags/$$tag (a local tag of that name that differs from the remote's refuses). Nothing has been written."; exit 1; }; \
	( cd "$$work/tree" && bash scripts/check-wire-version.sh "$$tag" ) || exit 1; \
	if [ -e "$$work/tree/scripts/check-disk-format.sh" ] || [ -d "$$work/tree/pkg/proto/testdata/golden" ]; then ( cd "$$work/tree" && bash scripts/check-disk-format.sh "$$tag" "$$REL_VERSION" ) || exit 1; \
	else echo "check-disk-format: no disk layout fixtures in this tree; skipping the disk format gate"; fi; fi; \
	fi

# release-upgrade-gate runs the two-build upgrade test (test-upgrade, #1512) in
# release-candidate, after release-wire-gate and before release-body writes
# VERSION or pushes anything. test/upgrade/previous-candidate.sh picks the
# release to upgrade from among the release remote's tags as release-wire-gate
# fetched them into refs/release-baseline/ (PREVIOUS_CANDIDATE_TAGS), never a
# local-only tag: the base line, the newest release tag that is not an alpha
# ordering below $$REL_VERSION at a commit other than HEAD. A $$REL_VERSION at
# or before v1.0.0-rc.2 has no base line (the disk formats' wipe boundary,
# docs/compatibility/architecture.md): the selector says so, and the gate
# records the commit and passes without the test. Any other $$REL_VERSION with
# no base line, or a failing upgrade test, refuses. The upgrade job of release-gates.yml, which release.yml
# calls, runs the same test again before Publish. An empty or unresolved $$REL_REMOTE, or a $$REL_VERSION not
# of the target's form, is left to release-body, which refuses it.
#
# The test builds and runs the chosen release, so it is authenticated first,
# as release-body authenticates its own tags: it must be an annotated tag
# object of a commit, named $$from inside the object (a signed tag pushed
# under another candidate's name refuses), whose tagger is a principal in
# $$REL_SIGNERS and whose SSH signature verifies against a key that file lists
# for that principal alone (OpenPGP and X.509 verification disabled). Only the
# commit the verified tag object names reaches test-upgrade, as environment
# data (UPGRADE_FROM), never as recipe text.
#
# The gate runs only on a clean main at the commit release-preflight recorded
# (quicraft-release-validated), the commit the wire gate ran on, and refuses
# when main is another one or no record exists. The selector is read from that
# commit (git show) into a private temporary file and run from there, never
# from the checkout, which can change after the commit was recorded. It builds the new side from a
# temporary git worktree of that commit, never the live checkout, so a branch change
# in between does not change what is built; a trap removes the worktree on
# every exit, a failure included. The sub-make runs there under env -i with a
# short list: PATH, a temporary HOME and TMPDIR, GOCACHE, GOMODCACHE and
# UPGRADE_FROM. No token, SSH agent or MAKEFLAGS reaches it, so neither a
# caller's credentials nor a command-line UPGRADE_FROM does. The gate records
# the commit it tested in the git directory
# (quicraft-release-upgrade-tested). It refuses if main, the branch or the
# tree changed while the test ran, and release-body (REL_UPGRADE_GATE) writes
# the release commit only on top of that recorded commit, so the candidate
# published is the commit the upgrade test passed on.
release-upgrade-gate = @$(release-lock-hold) if test -n "$$REL_REMOTE" && git remote get-url "$$REL_REMOTE" >/dev/null 2>&1 && printf '%s\n' "$$REL_VERSION" | grep -Eq -- "$$REL_PATTERN"; then \
	tested_file="$$(git rev-parse --git-path quicraft-release-upgrade-tested)" && rm -f "$$tested_file" || { echo "ERROR: could not clear the upgrade gate's record of the tested commit. Nothing has been written."; exit 1; }; \
	test "$$(git rev-parse --abbrev-ref HEAD)" = main && test -z "$$(git status --porcelain)" || { echo "ERROR: the upgrade test runs on a clean main, the commit the release publishes; you are on $$(git rev-parse --abbrev-ref HEAD) or the working tree is not clean. Nothing has been written."; exit 1; }; \
	validated="$$(cat "$$(git rev-parse --git-path quicraft-release-validated)" 2>/dev/null)"; tested="$$(git rev-parse --verify -q 'refs/heads/main^{commit}')"; \
	test -n "$$validated" && test "$$tested" = "$$validated" || { echo "ERROR: the upgrade test runs only on the main commit release-preflight checked and the wire gate ran on ($${validated:-none recorded}); main is $${tested:-unresolved}. Refusing to continue. Nothing has been written."; exit 1; }; \
	selector="$$(mktemp)" || { echo "ERROR: could not make a private file for the upgrade gate's selector. Nothing has been written."; exit 1; }; trap 'rc=$$?; rm -f "$$selector"; test $$rc -eq 0 || release_unlock' EXIT; \
	git show "$$tested:test/upgrade/previous-candidate.sh" > "$$selector" || { echo "ERROR: could not read test/upgrade/previous-candidate.sh from the checked main commit $$tested. Nothing has been written."; exit 1; }; \
	from="$$(PREVIOUS_CANDIDATE_TAGS=refs/release-baseline bash "$$selector" "$$REL_VERSION" HEAD)" || { echo "ERROR: could not choose the release to upgrade from: $$REL_REMOTE advertises no base line for $$REL_VERSION (a candidate or final from v1.0.0-rc.2 on, ordering below it, at a commit other than HEAD). Refusing to continue: the upgrade test never skips. Nothing has been written."; exit 1; }; \
	if test -z "$$from"; then test "$$(git rev-parse --verify -q 'refs/heads/main^{commit}')" = "$$tested" || { echo "ERROR: main changed while the upgrade gate chose its base line: it is no longer the commit release-preflight checked ($$tested). Refusing to continue. Nothing has been written."; exit 1; }; echo "release-upgrade-gate: $$REL_VERSION has no base line, so there is no upgrade to test; recording main ($$tested)"; release_held || { echo "ERROR: this release lost the release lock $$lock while the upgrade gate ran. Refusing to record the tested commit. Nothing has been written."; exit 1; }; printf '%s\n' "$$tested" > "$$tested_file" || { echo "ERROR: could not record the tested commit. Nothing has been written."; exit 1; }; exit 0; fi; \
	test -f "$$REL_SIGNERS" && test -r "$$REL_SIGNERS" || { echo "ERROR: could not authenticate the release to upgrade from, $$from: the allowed-signers file $$REL_SIGNERS is missing or unreadable. Refusing to build or run it. Nothing has been written."; exit 1; }; \
	tagobj="$$(git rev-parse --verify -q "refs/release-baseline/$$from")" && test "$$(git cat-file -t "$$tagobj")" = tag || { echo "ERROR: could not authenticate the release to upgrade from, $$from: $$REL_REMOTE's tag is not an annotated tag object, so it carries no signature. Refusing to build or run it. Nothing has been written."; exit 1; }; \
	git cat-file tag "$$tagobj" | awk -v n="tag $$from" 'NR == 2 { b = ($$0 == "type commit") } NR == 3 { c = ($$0 == n) } END { exit !(b && c) }' || { echo "ERROR: could not authenticate the release to upgrade from, $$from: the tag object $$tagobj is not a tag of a commit named $$from. Refusing to build or run it. Nothing has been written."; exit 1; }; \
	tagger="$$(git for-each-ref --format='%(taggeremail)' "refs/release-baseline/$$from" | tr -d '<>')"; \
	pinned="$$(mktemp)" || exit 1; trap 'rc=$$?; rm -f "$$selector" "$$pinned"; test $$rc -eq 0 || release_unlock' EXIT; \
	awk -v who="$$tagger" '/^[[:space:]]*(\#|$$)/ { next } { n = split($$1, p, ","); for (i = 1; i <= n; i++) if (p[i] == who) { print; next } }' "$$REL_SIGNERS" > "$$pinned" || exit 1; \
	test -n "$$tagger" && test -s "$$pinned" || { echo "ERROR: could not authenticate the release to upgrade from, $$from: its tagger <$$tagger> is not a principal in $$REL_SIGNERS. Refusing to build or run it. Nothing has been written."; exit 1; }; \
	git -c gpg.program=false -c gpg.openpgp.program=false -c gpg.x509.program=false -c gpg.ssh.allowedSignersFile="$$pinned" verify-tag "$$tagobj" >/dev/null 2>&1 || { echo "ERROR: could not authenticate the release to upgrade from, $$from: its signature does not verify against a key $$REL_SIGNERS lists for <$$tagger>. Refusing to build or run it. Nothing has been written."; exit 1; }; \
	fromcommit="$$(git rev-parse --verify -q "$$tagobj^{commit}")" || { echo "ERROR: could not authenticate the release to upgrade from, $$from: the verified tag does not peel to a commit. Nothing has been written."; exit 1; }; \
	echo "release-upgrade-gate: upgrading from $$from ($$fromcommit, signed tag verified against $$REL_SIGNERS) to main ($$tested)"; \
	work="$$(mktemp -d)" || { echo "ERROR: could not make the upgrade test's temporary directory. Nothing has been written."; exit 1; }; \
	trap 'rc=$$?; git worktree remove --force "$$work/tree" >/dev/null 2>&1; rm -rf "$$work"; rm -f "$$selector" "$$pinned"; test $$rc -eq 0 || release_unlock' EXIT; \
	mkdir "$$work/home" "$$work/tmp" && git worktree add -q --detach "$$work/tree" "$$tested" || { echo "ERROR: could not make a worktree of the tested commit $$tested. Nothing has been written."; exit 1; }; \
	gocache="$$($(GO) env GOCACHE)" && gomodcache="$$($(GO) env GOMODCACHE)" || { echo "ERROR: could not read the Go cache locations. Nothing has been written."; exit 1; }; \
	( cd "$$work/tree" && env -i PATH="$$PATH" HOME="$$work/home" TMPDIR="$$work/tmp" GOCACHE="$$gocache" GOMODCACHE="$$gomodcache" UPGRADE_FROM="$$fromcommit" $(MAKE) --no-print-directory test-upgrade ) || { echo "ERROR: the upgrade test from $$from failed. Refusing to continue. Nothing has been written."; exit 1; }; \
	test "$$(git rev-parse --abbrev-ref HEAD)" = main && test "$$(git rev-parse --verify -q 'refs/heads/main^{commit}')" = "$$tested" && test -z "$$(git status --porcelain)" || { echo "ERROR: main, the branch or the working tree changed while the upgrade test ran: main is $$(git rev-parse --verify -q 'refs/heads/main^{commit}'), not the commit the upgrade gate tested ($$tested). Refusing to continue. Nothing has been written."; exit 1; }; \
	release_held || { echo "ERROR: this release lost the release lock $$lock while the upgrade test ran. Refusing to record the tested commit. Nothing has been written."; exit 1; }; \
	printf '%s\n' "$$tested" > "$$tested_file" || { echo "ERROR: could not record the tested commit. Nothing has been written."; exit 1; }; \
	fi

# release-evidence-gate runs scripts/check-rc-evidence.sh in release, after
# release-wire-gate and before release-body: a stable version needs a passing
# candidate run (make candidate-evidence) recorded for its newest candidate's
# commit, and no change since but VERSION, the changelog and docs/. The
# candidate is chosen among the release remote's tags as release-wire-gate
# fetched them into refs/release-baseline/, never a local-only tag. An empty
# or unresolved $$REL_REMOTE, or a $$REL_VERSION not of the target's form, is
# left to release-body, which refuses it.
release-evidence-gate = @if test -n "$$REL_REMOTE" && git remote get-url "$$REL_REMOTE" >/dev/null 2>&1 && printf '%s\n' "$$REL_VERSION" | grep -Eq -- "$$REL_PATTERN"; then \
	bash scripts/check-rc-evidence.sh "$$REL_VERSION" refs/release-baseline || exit 1; \
	fi

# release-alpha cuts nothing and always refuses: release-on-push.yml publishes
# every alpha, after its release gates passed (#1961).
release-alpha:
	@echo "ERROR: no alpha is cut by hand. .github/workflows/release-on-push.yml publishes one for a green push to main, after the release gates pass. Use make release-candidate or make release for the other versions. Nothing has been written." >&2; exit 1

# QuicRaft is a Go library. Publish its compiled package archive for each
# supported Linux release architecture, and a checksum manifest.
.PHONY: release-artifacts
release-artifacts:
	mkdir -p "$(BUILD_DIR)/release"
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -buildmode=archive -o "$(BUILD_DIR)/release/go-quicraft-linux-amd64.a" ./pkg
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build -trimpath -buildmode=archive -o "$(BUILD_DIR)/release/go-quicraft-linux-arm64.a" ./pkg
	cd "$(BUILD_DIR)/release" && sha256sum go-quicraft-linux-amd64.a go-quicraft-linux-arm64.a > SHA256SUMS

# The alpha version after the highest tag that is not a release candidate. The
# selector is read-only. No workflow calls it: scripts/release-publish.sh
# chooses an alpha's version, and also counts no candidate.
.PHONY: next-alpha-version
next-alpha-version:
	@set -eu; \
	tags=$$(git -c versionsort.suffix=- tag --list 'v*' --sort=-v:refname); \
	latest=$$(printf '%s\n' "$$tags" | awk '!/^v(0|[1-9][0-9]*)[.](0|[1-9][0-9]*)[.](0|[1-9][0-9]*)-rc[.][1-9][0-9]*$$/ && !n++'); \
	latest=$${latest:-v0.0.0}; \
	base=$${latest%%-*}; \
	printf '%s\n' "$$base" | grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$$' || { echo "Invalid highest tag: $$latest" >&2; exit 1; }; \
	patch=$${base##*.}; next=$$((patch + 1)); \
	test "$$next" -gt "$$patch" || { echo "Patch overflow: $$latest" >&2; exit 1; }; \
	printf '%s.%s-alpha\n' "$${base%.*}" "$$next"

# Exercise the next-alpha-version selector.
.PHONY: check-next-alpha-version
check-next-alpha-version:
	@set -eu; \
	work=$$(mktemp -d); trap 'rm -rf "$$work"' EXIT; \
	git init -q "$$work"; \
	git -C "$$work" -c user.name=Test -c user.email=test@example.invalid -c commit.gpgsign=false commit -q --allow-empty -m test; \
	check() { \
		actual=$$(GIT_DIR="$$work/.git" GIT_WORK_TREE="$$work" $(MAKE) -s --no-print-directory next-alpha-version) || exit 1; \
		test "$$actual" = "$$1" || { echo "Expected $$1, got $$actual"; exit 1; }; \
	}; \
	check v0.0.1-alpha; \
	git -C "$$work" -c tag.gpgSign=false tag v1.1.0-rc.1; \
	check v0.0.1-alpha; \
	git -C "$$work" -c tag.gpgSign=false tag v1.0.9-alpha; \
	check v1.0.10-alpha; \
	git -C "$$work" -c tag.gpgSign=false tag v1.1.0; \
	check v1.1.1-alpha; \
	git -C "$$work" -c tag.gpgSign=false tag v1.9.9; \
	git -C "$$work" -c tag.gpgSign=false tag v1.10.9-rc.2; \
	check v1.9.10-alpha; \
	git -C "$$work" -c tag.gpgSign=false tag v1.10.10-alpha; \
	check v1.10.11-alpha; \
	git -C "$$work" -c tag.gpgSign=false tag v2.0.0; \
	check v2.0.1-alpha

# release cuts a stable version (no -alpha suffix).
release: export override REL_VERSION := $(if $(filter command line,$(origin VERSION)),$(value VERSION),)
release: export override REL_REMOTE  := $(value RELEASE_REMOTE)
release: export override REL_GIT     := $(value RELEASE_GIT)
release: export override REL_SIGNERS := $(value RELEASE_ALLOWED_SIGNERS)
release: export override REL_TARGET  := release
release: export override REL_FORM    := vX.Y.Z
release: export override REL_PATTERN := ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$$
release: export override REL_ONE_COMMIT := 1
release: export override REL_UPGRADE_GATE :=
release:
	$(release-lock)
	$(release-preflight)
	$(release-wire-gate)
	$(release-evidence-gate)
	$(release-body)
	$(release-unlock)

# release-candidate cuts a release candidate, vX.Y.Z-rc.N.
# N is a positive integer without leading zeroes. A candidate is never
# inferred: VERSION must be stated on the command line like every other release.
# VERSION and the CHANGELOG heading carry the unprefixed form (X.Y.Z-rc.N).
release-candidate: export override REL_VERSION := $(if $(filter command line,$(origin VERSION)),$(value VERSION),)
release-candidate: export override REL_REMOTE  := $(value RELEASE_REMOTE)
release-candidate: export override REL_GIT     := $(value RELEASE_GIT)
release-candidate: export override REL_SIGNERS := $(value RELEASE_ALLOWED_SIGNERS)
release-candidate: export override REL_TARGET  := release-candidate
release-candidate: export override REL_FORM    := vX.Y.Z-rc.N
release-candidate: export override REL_PATTERN := ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-rc\.[1-9][0-9]*$$
release-candidate: export override REL_UPGRADE_GATE := 1
release-candidate: export override REL_ONE_COMMIT := 1
release-candidate:
	$(release-lock)
	$(release-preflight)
	$(release-wire-gate)
	$(release-upgrade-gate)
	$(release-body)
	$(release-unlock)

deps-latest:
	@GOWORK=off sh -c ' \
	SELF=$$(go list -m); \
	for m in $$(go list -m -f "{{if not .Indirect}}{{.Path}}{{end}}" all 2>/dev/null | grep "^github.com/jeremyhahn/" | grep -vx "$$SELF"); do \
	  case "$$(go list -m -f "{{if .Replace}}{{.Replace.Path}}{{end}}" "$$m" 2>/dev/null)" in .*|/*) continue;; esac; \
	  V=$$(go list -m -versions "$$m" 2>/dev/null | tr " " "\n" | tail -1); \
	  if [ -n "$$V" ] && [ "$$V" != "$$m" ]; then go get "$$m@$$V" || exit 1; fi; \
	done; go mod tidy'
