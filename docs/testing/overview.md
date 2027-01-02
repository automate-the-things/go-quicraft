# Testing overview

> **Status: REFERENCE** · Scope: how this repository's suites are organised and
> run: `Makefile`, `test/`, `.github/workflows/ci.yml` · Last verified: 2026-12-27

The commands, the common test patterns and the Makefile target reference. What
each suite is built from, which build tag gates it, and why each gate is shaped
the way it is are in [Testing infrastructure](infrastructure.md), which also
states the two rules that outrank coverage.

## First run

You need the Go version in `go.mod`, a C compiler (the race detector uses cgo),
`make` and `git`. Suites marked "image" in the tables below also need Docker with
the `docker-buildx` plugin, and the module credentials described in
[Contributing](../../CONTRIBUTING.md#running-the-suites-in-the-devcontainer).

```sh
make test-raft              # one package: a quick check of the toolchain
make test                   # every untagged test
make ci-integration         # multi-node clusters, on the host
make integration-test       # the same packages in the integration image
make ci-errfs               # filesystem faults
make ci-netfault            # partitions between live replicas
make ci-nextwire            # mixed wire versions
make test-clusterproof      # SIGKILLed replica processes
make ci-fuzz-seeds          # the fuzz targets over their committed corpora
```

`make lint`, `make lint-gates` and `make security` also need the tools that
`make install-tools` installs, and `make lint-gates` needs `shellcheck` and the
release tags. `make test-upgrade` needs the release tags too
(`git fetch --tags`). Integration packages run one at a time and start real
clusters; on a loaded machine they time out, so run them on an idle one.

## Test categories

| Category | Tag | Run with |
|---|---|---|
| Unit | none | `make test`, `make test-<pkg>` |
| Integration and E2E | `integration` | `make integration-test` (image), `make ci-integration` (host) |
| Process crashes | `integration` | `make test-clusterproof` |
| Rolling upgrade | `integration` | `make test-upgrade` |
| Mixed wire versions | `quicraft_nextwire` | `make ci-nextwire` |
| Network partitions | `integration quicraft_netfault` | `make ci-netfault` |
| Linearizability under faults | `integration quicraft_netfault` | `make ci-fault-linearizability` |
| I/O fault injection | `quicraft_errfs` | `make errfs-waldb`, `make ci-errfs` |
| Fuzz | `quicraft_fuzz` | `make fuzz-<pkg>`, `make ci-fuzz-seeds`, `make ci-fuzz-mutation` |
| Benchmarks | none | `make bench`, `make bench-<pkg>` (smoke), `make bench-compare` (regression) |
| Cross-system performance | none | `make perf-*` |

`GOTEST := go test -race -count=1 -v`, so every unit and coverage run has the
race detector on and never reads cached results. No Makefile target or workflow
passes `-short`, so no `testing.Short()` guard skips a test there.

### Unit tests

Unit tests keep filesystem state in `t.TempDir()` and never modify the host. Most use the in-memory LogDB or a mock.
`make test` runs `go test ./...` with no build tags, which also picks up the
untagged tests under `test/` (the injector self-tests, the `test/applyorder`, `test/netport`,
`test/proposer`, `test/membership`, `test/electionbudget`, `test/leaderwait` and (on Linux)
`test/lockedmem` helpers' own tests, `test/upgrade`, `test/upgrade/node`,
`test/buildgates` and the `test/releasability` gate).

### Integration and E2E tests

Four packages under `test/integration/`, plus `test/clusterproof/` and
`test/durable/`, all behind `//go:build integration`. Every target runs with
`-race -count=1`. The package table and the reasoning behind `-p 1` and the timeouts are in
[infrastructure.md](infrastructure.md#integration-tests). Which SPEC feature each
test proves, and what no integration test covers, is in
[COVERAGE.md](../../test/integration/COVERAGE.md).

| Target | Runs | Timeout | Where |
|---|---|---|---|
| `integration-test` | all six packages, `-p 1`, then the WAL-sync pass | 1800s each pass | image |
| `integration-test-walsync` | the WAL-sync pass alone: `test/integration/linearizability/`, then the e2e tests matching `Partition`, with `QUICRAFT_IT_WAL_SYNC=1` | 1800s | image |
| `integration-test-raft` | `test/integration/raft/` | 600s | image |
| `integration-test-host` | `test/integration/host/` | 600s | image |
| `integration-test-linearizability` | `test/integration/linearizability/` | 600s | image |
| `integration-test-e2e` | `test/integration/e2e/` | 600s | image |
| `integration-test-durable-by-default` | `test/durable/` | 600s | image |
| `ci-integration` | all six packages, `-p 1` | 1800s | host |
| `ci-netfault` | see [Fault injection and fuzzing](#fault-injection-and-fuzzing) | 1800s, then 300s | host |
| `ci-fault-linearizability` | the `TestFaults_` cases of `test/integration/linearizability/` | 1800s | host |
| `test-clusterproof`, `integration-test-clusterproof-harness` | `test/clusterproof/`; flags through `CLUSTERPROOF_ARGS` ([harness](../clusterproof-harness/engineering.md)) | 600s | host |
| `test-upgrade` | `test/upgrade/`: three replicas restarted from the `UPGRADE_FROM` build onto this tree under writes. Empty `UPGRADE_FROM` takes the newest `v*-rc.*` tag that is not at `HEAD` | 1200s | host |

The harnesses skip the WAL fsync by default; the WAL-sync pass turns it on.
`make integration-test IT_WALSYNC=0` leaves that pass out.

Image targets run under the `integration` service of
`build/docker/devcontainer/compose.yaml`. The tests build their own loopback
clusters, so the container contributes the pinned toolchain, not topology.

### Benchmarks

`GOBENCH := go test -run=^$ -bench=. -benchmem`. The `bench-<pkg>` targets are
single unreplicated runs and cannot detect a regression; spread on a loaded
machine reaches 5x. `make bench` runs all of them one after another, also under
`make -j`. Use `make bench-compare` for that. See
[Benchmark regression testing](benchmarking.md).

`test/performance/` compares QuicRaft against dragonboat, etcd/raft and
OpenRaft through the `perfcompare` orchestrator, running each system in Docker.
Every target that stores a result requires `PERF_PROFILE`; see
[test/performance/README.md](../../test/performance/README.md).

## Unit test patterns

### Fixture helpers

Each package builds fixtures through small helpers and cleans up with
`t.Cleanup` or `t.TempDir`.

| Package | Helpers |
|---|---|
| `pkg/internal/raft` | `raftTestCfg(shardID, replicaID)`, `newTestRaft(replicaID)`, `newTestRaftWithMembers`, plus `raftTestCfgPreVote`, `raftTestCfgCheckQuorum`, `raftTestCfgQuiesce`, `newTestRaftPreVoteDisabled`, `newTestRaftCheckQuorumDisabled` |
| `pkg/internal/engine` | `newTestHostConfig()` (2 workers, 200ms RTT, transport defaults) |
| `pkg/logdb/waldb` | `openTestDB(t)`: `Open(dir, WithNoSync(true), WithBlockSize(1024), WithMaxFileSize(64*1024))`. Tests disable fsync for speed and keep every other production behaviour. |
| `pkg/internal/transport` | `transportPair(t, deploymentID)` returns two loopback `QUICTransport`s with their `testHandler`s and a cleanup; `transportPairWith` and `transportPairWithRevocation` vary it. `testHandler.waitBatch` blocks on a notification channel instead of sleeping. |

Table-driven tests appear in both styles: `t.Run` subtests (config, session)
and a slice of cases ranged over (raft, memdb).

### Golden format fixtures

Every pinned wire and on-disk layout has a fixture under its owning package's
`testdata/golden/`, checked through `pkg/internal/golden`. `golden.Check`
compares encoded bytes with a fixture and reports the first differing offset;
`golden.Load` reads one for the decode side. Each `TestGolden*` test encodes a
fixed input (no clock, no randomness) and decodes the fixture back to it, and
runs under `-race`. `-update-golden` rewrites a package's fixtures for a
deliberate layout change only; CI never passes it. The inventory and the
regeneration procedure are in
[compatibility/engineering.md](../compatibility/engineering.md#pinned-layouts-and-their-golden-fixtures).

### In-memory storage

`pkg/logdb/memdb` implements the full `logdb.LogDB` over Go maps:

```go
h, err := quicraft.NewHost(cfg, quicraft.WithMemoryLogDB(), quicraft.WithoutTransport(), quicraft.WithoutEncryption())
```

`mockLogDB` in `pkg/host_test.go` is lighter still, with injectable errors for
Host-level error paths.

### Test state machine

`kvStateMachine`, defined once per integration package
(`test/integration/e2e/helpers_test.go`, `test/integration/host/helpers_test.go`),
stores `[op:1][keyLen:2 big-endian][key][value]` updates in a map and snapshots
the whole map. `checkIndexLocked` enforces strict forward progress of the
applied index: a repeated or rolled-back index records an apply violation, and
a jump records a gap counted by `ApplyGaps()`. In the e2e copy, `RecoverCount()` reports how many
times the machine was rebuilt from a snapshot. A duplicate or reordered apply
therefore fails on its own terms instead of being masked by a later write.

```go
createFn, tracker := kvCreateFunc()
// ... start the shard with createFn ...
val, ok := tracker.Get(shardID, replicaID).Get("my-key")
```

### Typed error assertions

Tests check error identity or type, never message text: `errors.Is` against a
sentinel, `errors.As` into a typed error.

## E2E helpers

`newTestCluster(t, n)` builds N `quicraft.Host`s on loopback over real QUIC
with mTLS. Each host gets its own keypair from `test/testpki` and listens on a
port the kernel picks.

```go
cluster := newTestCluster(t, 3)
defer cluster.close()
trackers := cluster.startShard(1)
```

Tests poll instead of sleeping: `waitForClusterLeader`, `waitForSingleLeader`,
`waitForReplication`,
`waitForMembershipSize`, `waitForMembershipConverged`, `waitForNodeData`,
`waitForSnapshotArtifact`, and the generic `waitForCondition` /
`waitForConditionDiag`.

| Budget | Value | Source |
|---|---|---|
| `defaultTimeout` | 15s | one ordinary operation |
| `leaderElectionTimeout` | 30 election rounds, 30s at the default tick | `electionbudget.LeaderElection` |
| `failoverTimeout` | 20 election rounds, 20s at the default tick | `electionbudget.Failover` |

An election round is twice `ElectionRTT` ticks, because Raft randomises the
election timer over `[ElectionRTT, 2*ElectionRTT)`. The suite runs at
`RTTMillisecond=50` and the default `ElectionRTT=10`, so one round is 1s. In the
WAL-sync pass (`QUICRAFT_IT_WAL_SYNC=1`) the tick is 500ms, so that an election
timeout outlasts a slow fsync: one round is 10s and the two budgets are 300s and
200s. A cold start gets the larger budget because it pays for connection handshakes first.

### E2E test files

Three files also need `quicraft_netfault`. `helpers_test.go` also pins the
election budget and the WAL-sync mode.

| File | Covers |
|---|---|
| `paused_replica_test.go` | a paused follower or leader, idle, under load and across a seal cycle; snapshot recovery after resume; a paused shard leaves its shared worker unaffected |
| `replication_test.go` | sequential and concurrent proposals, stale read from a follower, 3N and 5N |
| `asymmetric_partition_test.go` | leader isolated from a minority or majority, follower isolated, snapshot catch-up after |
| `membership_election_test.go` | membership change during an election and alongside proposals, multi-shard failover under load, leader transfer during concurrent writes |
| `sealed_replica_test.go` | a sealed follower or leader, on an idle cluster and under load |
| `cluster_test.go` | 3N election, 5N leader agreement, multiple shards on one cluster |
| `barrier_replacement_test.go` | replacement and snapshot catch-up with a barrier, key rotation mid-replacement |
| `netpartition_test.go` | `quicraft_netfault`: deposed live leader, asymmetric leader, 2-of-4 cannot elect |
| `failover_test.go` | proposals after failover, 3N and 5N |
| `membership_test.go` | add/remove round-trip, proposal after removal |
| `barrier_test.go` | propose and read through an encrypted barrier, 5N |
| `quorum_loss_test.go` | writes rejected without quorum, recovery |
| `replacement_test.go` | replace a follower in 3N |
| `snapshot_catchup_test.go` | new node catch-up via snapshot |
| `partition_test.go` | heal and reconverge after a partition |
| `quorum_loss_runbook_test.go` | the quorum-loss recovery runbook end to end, and the floors and refusals of its steps |
| `election_safety_netfault_test.go` | `quicraft_netfault`: a spent term cannot be won twice |
| `propose_to_leader_netfault_test.go` | `quicraft_netfault`: a proposal resolves past an isolated incumbent leader |
| `grow_shrink_test.go` | a cluster grown from one replica to five and shrunk back to one |
| `peer_verifier_test.go` | an application peer verifier: the cluster elects and replicates; a node without the hook stays out |
| `peer_authenticator_test.go` | the second version of the peer check, with a request and an authenticator: the cluster elects and replicates; a member on the first version stays out |
| `member_close_test.go` | closing one member's connections leaves the others connected; a refused member cannot reconnect |
| `relocate_test.go` | replica directories moved under load, each in turn, and one moved there and back |

`partition_test.go`, `asymmetric_partition_test.go` and `quorum_loss_test.go`
build their topologies with `stopNode`, a process kill. Only the netfault files
drop packets between replicas that are still running; see
[infrastructure.md](infrastructure.md#network-partition-injection).

### Patterns that keep E2E tests stable

- **Warm up before stopping a node.** Propose one entry and wait for it on every
  replica (`proposeAndWait`, then `waitForReplication`) so all QUIC connections
  exist before the test kills anything. Otherwise re-election can stall under
  contention.
- **Poll every node for leader agreement.** `waitForClusterLeader` returns once
  one node leads; followers may not know it yet. Use `waitForCondition` over
  `ShardInfo` on every live node.
- **Route through the current leader.** `test/proposer` and `test/membership`
  submit proposals, reads and membership changes to whichever replica leads at
  the moment of each attempt, and treat the retry of an already committed
  change as success.
- **Drain after producing.** Concurrent producer tests for `ReadyMap` and the
  swap buffer drain sequentially after the producers finish, which keeps the
  assertions race-free while still loading the structure concurrently.

## Coverage

`COVER_MIN` is 91 (`COVERAGE_THRESHOLD` in the Makefile). Every `coverage-<pkg>` target and `make coverage` (which
measures `./...` into `build/coverage/total.out`) fail below it.
`make coverage` also holds every package under `pkg/` to the same floor through
`scripts/check-coverage-packages.sh`, so no package hides under the total's
average. `make coverage-packages` is an alias of it.

`make coverage` is `coverage-shard` followed by `coverage-merge`. CI runs the
first as the shards of its `unit` job and the second in its `coverage` job,
with the same two checks at `COVERAGE_THRESHOLD = 90`: one
point below the local floor, so a single package's flaky test (which
contributes no coverage when it fails) does not also fail the coverage gate.

Profiles land in `build/coverage/<label>.out`; open one with
`go tool cover -html=build/coverage/<label>.out`. `make coverage-report` prints
the per-function coverage of the last `make coverage` and writes
`build/coverage/total.html`; it runs no tests and fails without a profile. The fail-closed guards and the
`-coverpkg` decision are in
[infrastructure.md](infrastructure.md#the-coverage-gate-fails-closed).

## Running heavyweight suites off-box

`make remote-<target>` rsyncs the working tree to `REMOTE_HOST` (required, no
default; `REMOTE_USER` and `REMOTE_WORKDIR` are optional) and runs
`make <target>` there:

```
make remote-ci-integration REMOTE_HOST=build-host.example
make remote-build REMOTE_HOST=build-host.example REMOTE_USER=ci
make remote-test-raft REMOTE_HOST=build-host.example REMOTE_WORKDIR='~/ci/qr-myfeature'
make remote-tools REMOTE_HOST=build-host.example   # one-time scanner install
```

`.git` is not copied, so a target that reads git does not work there: `ci`,
`ci-full`, `test` and `coverage` are
among those that fail. The list of common testing targets that fail is in
[infrastructure.md](infrastructure.md#running-heavyweight-suites-off-box).

Develop with targeted local runs; do final verification through the Makefile
targets on the remote host. Why is in
[infrastructure.md](infrastructure.md#running-heavyweight-suites-off-box).

## Makefile target reference

### Unit and coverage

| Target | Package path |
|---|---|
| `test` | `./...` |
| `test-proto` | `./pkg/proto/...` |
| `test-config` | `./pkg/config/...` |
| `test-queue` | `./pkg/internal/queue/...` |
| `test-invariant` | `./pkg/internal/invariant/...` |
| `test-logdb` | `./pkg/logdb/...` |
| `test-raft` | `./pkg/internal/raft/...` |
| `test-waldb` | `./pkg/logdb/waldb/...` |
| `test-seal` | `./pkg/seal/...` |
| `test-rsm` | `./pkg/internal/rsm/...` |
| `test-session` | `./pkg/internal/session/...` |
| `test-engine` | `./pkg/internal/engine/...` |
| `test-registry` | `./pkg/internal/registry/...` |
| `test-transport` | `./pkg/internal/transport/...` |
| `test-quicraft`, `test-errors` | `./pkg` |
| `test-sm` | `./pkg/sm/...` |
| `test-server` | `./pkg/internal/server/...` |
| `test-writemode` | `./pkg/writemode/...` |
| `test-batch` | `./pkg/batch/...` |
| `test-crypto` | `./pkg/crypto/...` |
| `test-snapshot` | `./pkg/...`, tests matching `Snapshot\|Import\|Export` |

Every `test-<pkg>` lists its selection first and fails if it selects no tests,
so a stale package path or `-run` pattern cannot pass vacuously. Each has a
matching `coverage-<pkg>` except `test-snapshot`, whose name-filtered run cannot
meet the per-package coverage floor. `GO_TEST_PKGS=./pkg/seal` narrows `test`,
`coverage`, `vet` and `lint` to the packages it lists.

### Fault injection and fuzzing

| Target | Tag | Runs |
|---|---|---|
| `errfs-waldb` | `quicraft_errfs` | `./test/errfs/...` with `-v` |
| `ci-errfs` | `quicraft_errfs` | the same without `-v` |
| `ci-nextwire` | `quicraft_nextwire` | the `TestNextWire_` cases of `./pkg/`: replicas on two wire versions in one cluster |
| `ci-netfault` | `integration quicraft_netfault` | `./test/integration/e2e/...`, `./test/integration/host/...` and `./pkg/internal/transport/...`; then the `TestFaults_` evidence checks that start no cluster |
| `ci-fault-linearizability` | `integration quicraft_netfault` | every `TestFaults_` case: loss, delay, duplication, reordering and partitions under a linearizability check. `QUICRAFT_FAULT_SEED=<logged seed>` replays one |
| `fuzz-host`, `fuzz-proto`, `fuzz-transport`, `fuzz-waldb`, `fuzz-seal`, `fuzz-session`, `fuzz-raft`, `fuzz-batch`, `fuzz-shamir`, `fuzz-engine`, `fuzz-revocation`, `fuzz-kv`, `fuzz-rsm` | `quicraft_fuzz` | every target in the package, one at a time, for `FUZZ_TIME` (60s) each |
| `fuzz-all` | `quicraft_fuzz` | all of the above |
| `fuzz-list` | `quicraft_fuzz` | prints the fuzz targets of `FUZZ_PKG` |
| `fuzz-one` | `quicraft_fuzz` | the one target `FUZZ_TARGET` of `FUZZ_PKG`, for `FUZZ_TIME` |
| `ci-fuzz-seeds` | `quicraft_fuzz` | `-run=Fuzz` over `./...`: seeds and committed corpus only |
| `ci-fuzz-mutation` | `quicraft_fuzz` | a fixed execution count per target, over the packages in `FUZZ_MUT_PKGS` |

### CI pipeline

| Target | Runs |
|---|---|
| `ci` | `fmt`, `no-mutants`, `check-tool-versions`, `vet`, `lint`, `lint-gates`, `security`, `build`, `test`. Untagged suites only. |
| `ci-full` | `ci`, then `ci-modules`, `ci-cross`, `ci-errfs`, `ci-nextwire`, `ci-fuzz-seeds`, `ci-fuzz-mutation`, `ci-integration`, `ci-netfault`, `build-fips`, `verify-fips`, `verify-fips-exempt`. Run it before opening a pull request. It does not run `test-upgrade` or `ci-fault-linearizability`. |
| `ci-modules` | `go build` and `go vet` (also with `-tags=benchmark`) in every `go.mod` directory except `tools/`, and `go test` in the nested ones, with `GOWORK=off` |
| `ci-cross` | `go build` and `go vet` in the same modules for each of `CROSS_PLATFORMS`: linux/arm64, linux/386, windows/amd64, darwin/arm64, freebsd/amd64 |
| `build-fips` | `go build ./...` under the Go Cryptographic Module, with and without the `fips` tag |
| `verify-fips` | `go test -tags fips` under `GODEBUG=fips140=only`, over every package outside `pkg/internal/transport/revocation/` |
| `verify-fips-exempt` | the tests of `pkg/internal/transport/revocation/` under `GODEBUG=fips140=on` |
| `remote-<target>` | `<target>` on `REMOTE_HOST` |
| `remote-tools` | installs the remote host's scanners |

### Static analysis and security

| Target | Runs |
|---|---|
| `fmt` | fails if `gofmt -l .` lists anything |
| `vet` | `go vet ./...` |
| `lint` | `check-lint-toolchain`, `fmt`, `go vet`, then `golangci-lint run --build-tags benchmark` in the same modules as `ci-modules` with the root's config |
| `check-tool-versions` | `check-lint-toolchain`, then fails if a `golangci-lint` pin in `.github`, the devcontainer or the Makefile differs from `GOLANGCI_VERSION` |
| `lint-gates` | `actionlint`, then `api-check` |
| `actionlint` | the pinned actionlint, with `shellcheck`, over `.github/workflows/`; `code-review.yml` is checked without `shellcheck` |
| `api-check` | the exported API of every public package (root module and `contrib/dragonboat`) against the last release or candidate tag (an `-alpha` tag only when there is neither; `API_BASE` selects an exact version tag, with or without a leading `v`) with the pinned `apidiff`; an incompatible change is printed and passes while `VERSION` and the tag are both pre-releases up to v1.1.0, the first stable version, and against a tag of major 0 whatever `VERSION` is; otherwise it fails unless `VERSION` is a new major or the change is approved against that tag ([compatibility/engineering.md](../compatibility/engineering.md#exported-api-gate)) |
| `no-mutants` | fails if `if false {`, `MUTANT` or `MUTATION` appears in non-test Go under `pkg/`, `test/`, `contrib/` |
| `security` | `gosec`, `vuln` (govulncheck), `modverify` (`go mod verify`), `trivy` (filesystem scan) |
| `trivy-image`, `nancy`, `security-sarif` | opt-in scans outside `ci` |
| `integration-test-sbom` | the release SBOM tests, then the release SBOM generator on the checkout |
| `deps-check` | every module's direct dependencies: fails when a newer release is at least 7 days old, or when a version in use has a known vulnerability |
| `deps-bump` | moves each outdated requirement `deps-check` fails to its latest version, and any other vulnerable requirement to the highest fixed version its advisories name, or leaves it when an earlier upgrade already moved it to that version or past it. One advisory without a published fix stops the vulnerability upgrade of its module, so run `deps-check` again afterwards for what remains |

### Docker

| Target | Runs |
|---|---|
| `docker-build` | builds the `toolchain` and `integration` stages of `build/docker/devcontainer/Dockerfile`, with every pin from `scripts/tool-pins.sh` |
| `docker-run CMD=…` | `CMD` (default `make build`) in the toolchain image as the invoking user, checkout bind-mounted (compose service `toolchain`) |
| `toolchain-image` | prints the toolchain image tag, hashed from the Dockerfile, the pin file, `go.mod`, `go.sum`, `tools/gotestsum/go.mod` and `tools/gotestsum/go.sum` |
| `it-image` | prints the integration image tag |
| `integration-test` | the integration suites in the integration image (compose service `integration`: read-only, no network, no capabilities) |
| `docker-make` | `make $(DOCKER_MAKE_TARGET)` (default `ci`) in the toolchain image against a copy of the checkout; nothing is bind-mounted, so it honours `DOCKER_HOST`. `DOCKER_MAKE_NETWORK=none` runs it offline |
| `docker-clean` | removes the images `docker-build` made for this tree |
| `docker-shell` | a shell in the toolchain image with the network on (compose service `shell`) |
| `docker-test` | `make test` in the toolchain image |
| `docker-integration-down` | removes what an interrupted `integration-test*` run left of its compose project |

Module credentials for the forge come from `.devcontainer/.env` (format:
`.devcontainer/.env.example`): the builds mount it as the `gomodauth` BuildKit
secret. The `integration` and `toolchain` services run offline on the modules
baked into the image. See
[Contributing](../../CONTRIBUTING.md#running-the-suites-in-the-devcontainer).

## Cross-references

- [Testing infrastructure](infrastructure.md): suites, injectors, fuzzing, linearizability, gates
- [Benchmark regression testing](benchmarking.md): the `bench-compare` method
- [Pre-RC evidence](rc-evidence.md): the archived record of one pre-RC pass
- [Clusterproof harness](../clusterproof-harness/engineering.md): what the process-crash proof does
- [Contributing](../../CONTRIBUTING.md): what a change is expected to bring with it
- Per-feature test strategy lives in each feature's `engineering.md`, for
  example [log-storage](../log-storage/engineering.md) and
  [quic-transport](../quic-transport/engineering.md).
