# go-quicraft specification

> **Status: NORMATIVE** · Scope: what go-quicraft is, every feature, its requirements and status · Last verified: 2026-12-23
> A feature listed here, in any status, is never deleted (not its docs, code or issues) without the owner's change to this file.

## Purpose

QuicRaft is the Raft library of the stack, which is one product built in layers: a multi-group Raft consensus library for Go with QUIC transport, where one process hosts many independent Raft groups (shards).
It is Layer 1, the consensus engine under every project above it; the protocol follows the extended Raft paper and Ongaro's thesis, kept in [references/](references/).
It embeds go-enclave (Layer 0) as a library, and go-qrdb embeds it as the one consensus engine of a deployment and re-exports it through go-qrdb's SDK.

## Boundaries

- **Owns:** the Raft primitives; the QUIC transport (never TCP); the WAL; snapshots; the `Barrier`/`SealingStrategy` interfaces and `EpochBarrier`; the `none` and `passphrase` sealing strategies; the Shamir GF(256) primitive.
- **Embeds go-enclave:** its one local dependency, the portfolio's protected-memory primitive; locked plaintext (`ByteAccess`, from `enclave.NewMemory`) and material sealed at rest (`Sealed`) are consumed directly and carried through the SDK under go-enclave's names, never aliased, wrapped or re-modelled.
- **Embedded by go-qrdb only:** every layer above go-qrdb (go-xkms, go-quicbaas, go-trusted-platform) reaches consensus through go-qrdb's SDK, never by importing go-quicraft directly.
- **One engine per deployment:** the one go-qrdb embeds; no layer starts a second `Host` or Raft cluster of its own beside it.
- **Never a datastore:** the WAL and snapshots replicate and recover the state machines an embedder supplies; records, tenants and their isolation belong to go-qrdb.
- **Never:** a protected-memory type, store or handling of its own (go-enclave).
- **Never:** a database, a tenant model or a client of its own (go-qrdb); `pkg/sm/kv` holds reference state machines and test fixtures, not a datastore any layer deploys.
- **Never:** Shamir custody, the ceremony, recovery/rekey/root token, peer discovery or cluster formation (go-qrdb); the caller hands `StartShard` the member set.
- **Never:** hardware and cloud sealing strategies (go-xkms).
- **Never:** an implicit default sealing strategy or a strategy ranking; selection is always explicit at barrier setup.
- **Never (decided, not planned):** tracing or a health endpoint; not provided, because `context.Context` is threaded through the public API, so an embedder carries its own spans, and `Host.HealthCheck()` returns a value that the embedder serves (no OpenTelemetry integration, no metrics server). Source: [observability/architecture.md](observability/architecture.md#what-this-feature-deliberately-does-not-do).
- **Never (decided, not planned):** joint consensus; rejected for one membership change at a time, because joint consensus needs two quorums live at once, a second configuration in flight and a state machine with more states to get wrong, while one-at-a-time reaches the same configurations by composition at the cost of more round trips on a rare operation. Source: [membership-changes/architecture.md](membership-changes/architecture.md#rejected-joint-consensus).
- **Never (decided, not planned):** a snapshot backup and retention policy; not provided, because which exported snapshots to keep, and where, belongs to the layer that owns the data directory; `ExportSnapshot` and `ImportSnapshot` are the mechanism. Source: [snapshots/architecture.md](snapshots/architecture.md).
- **Never (decided, not planned):** client sessions on on-disk state machines; rejected and refused with `ErrSessionsUnsupportedOnDisk`, because the session table travels only in the snapshot stream, and a disk state machine that reports a non-zero applied index from `Open` skips that recovery on restart, so the replica would come up with no sessions and answer `SESSION_EXPIRED` for entries its peers apply; make commands idempotent and propose them without a session. Source: [client-sessions/architecture.md](client-sessions/architecture.md#rejected-sessions-on-disk-state-machines).

## Features

Status is one of `shipped`, `in progress`, `planned`, `future`. Each feature
folder `docs/<feature>/` is the detail behind its row; where a row links an
`architecture.md`, that file states the full requirements.

| Feature | Status | Requirements | Detail |
|---|---|---|---|
| multi-group-host | shipped | One `Host` per process manages many shards, each with its own state machine, log and membership; it routes proposals, reads, sessions and membership; it starts shards from an explicit member map and discovers no peers. [architecture.md](multi-group-host/architecture.md) | [multi-group-host/](multi-group-host/) |
| raft-consensus | shipped | Raft per the extended paper and the thesis: election with PreVote and CheckQuorum, log replication, ReadIndex reads, leadership transfer, quiescence, run by the step/commit/apply worker pipeline. [architecture.md](raft-consensus/architecture.md) | [raft-consensus/](raft-consensus/) |
| lease-read | shipped | Opt-in (`Config.LeaseRead`) linearizable reads that skip the heartbeat round while a lease is valid; the lease quorum spans every voting member, witnesses included; the lease is shortened by `Config.MaxClockDrift` (default 1 %). | [raft-consensus/](raft-consensus/) (engineering.md §15) |
| read-index-readiness | shipped | A ReadIndex read, `SyncRead` included, that the shard's leader cannot serve yet because it has not committed an entry of its current term returns `ErrReadIndexNotReady` (`errors.Is`-matchable, `Temporary` reports true) instead of waiting, both on the leader and on a follower that forwarded the read. A forwarded read or reply that is lost is still bounded only by the caller's context. Seam: go-qrdb's bounded startup read retries it until its own deadline. | [raft-consensus/](raft-consensus/) |
| heartbeat-under-fsync | shipped | A follower answers a leader's Heartbeat without waiting for an in-flight WAL fsync when the step left its hard state (term, vote, log) unchanged (HeartbeatResp free-order in that case), so CheckQuorum does not depose a leader while a quorum of followers is in a bounded fsync stall; a HeartbeatResp never acknowledges a log index that is not yet durable, and replies to steps that changed the hard state stay ordered behind the fsync. | [raft-consensus/](raft-consensus/) |
| membership-changes | shipped | Add and remove replicas, observers and witnesses; every member is authorized by its node identity (a hash of its certificate's public key), not its address; members join through the `...WithIdentity` requests. [architecture.md](membership-changes/architecture.md) | [membership-changes/](membership-changes/), [#1459](../../../issues/1459) |
| quic-transport | shipped | All inter-node traffic, snapshots included, runs over QUIC with mandatory mutual TLS and no TCP fallback; connection and stream pools, heartbeats on stream 0; CRL/OCSP revocation fails closed; the node registry. [architecture.md](quic-transport/architecture.md) | [quic-transport/](quic-transport/), [#1475](../../../issues/1475) |
| 0-rtt-policy | shipped | 0-RTT is off by default (`TransportConfig.Enable0RTT`); a node never sends early data; message frames and snapshots that arrive as 0-RTT early data are refused, because they are replayable. | [quic-transport/](quic-transport/) |
| fips-builds | shipped | `GOFIPS140` selects FIPS 140-3 mode and `-tags fips` compiles non-approved algorithms out (X25519 and every hybrid built on it included; the handshake offers `SecP256r1MLKEM768`, P-256, P-384); the boundary covers data at rest and the QUIC transport; OCSP revocation is the one exempt path; `make verify-fips` is the check. | [quic-transport/](quic-transport/), [seal-barrier/](seal-barrier/) |
| pq-key-exchange | shipped | The TLS 1.3 handshake offers a post-quantum hybrid group first, per RFC 10024 (ECDH plus FIPS 203 ML-KEM-768): `X25519MLKEM768` then `SecP256r1MLKEM768` in the non-FIPS build, `SecP256r1MLKEM768` in the FIPS build, which the Go fips140 module accepts under `fips140=only` (`TestFIPSOnlyNegotiatesHybrid`). The classical groups follow, X25519 never in a FIPS build; the two builds share `SecP256r1MLKEM768` and P-256, so a mixed fleet negotiates a hybrid. No quicraft format version changes. | [quic-transport/](quic-transport/), #412 |
| wire-protocol | shipped | A fixed-layout binary wire format with no protobuf, in two version namespaces. The transport version bumps with every layout change, inside a two-release window. A disk layout changes only when the new build reads the old one, because every candidate opens the data directories of the candidate before it. Directories written by v1.0.0-rc.1 or earlier are wiped, not opened. [architecture.md](wire-protocol/architecture.md) | [wire-protocol/](wire-protocol/) |
| log-storage | shipped | A 16-shard WAL (directory shard `shardID % 16`) with no embedded database; the `LogDB` interface, recovery, compaction and repair. [architecture.md](log-storage/architecture.md) | [log-storage/](log-storage/) |
| snapshots | shipped | Snapshot creation, streaming over QUIC, import and export, and re-encryption. [architecture.md](snapshots/architecture.md) | [snapshots/](snapshots/), [#1553](../../../issues/1553), [#1556](../../../issues/1556), [#1600](../../../issues/1600), [#1604](../../../issues/1604) |
| state-machines | shipped | Three interfaces an embedder implements (in-memory, concurrent, on-disk), the RSM adapter, and the reference KV backends. [architecture.md](state-machines/architecture.md) | [state-machines/](state-machines/) |
| client-sessions | shipped | At-most-once proposal delivery through client sessions. [architecture.md](client-sessions/architecture.md) | [client-sessions/](client-sessions/) |
| write-batching | shipped | The proposal aggregator (at-least-once, no deduplication) and the write-durability modes. [architecture.md](write-batching/architecture.md) | [write-batching/](write-batching/) |
| execute-on-leader | shipped | `Host.ExecuteOnLeader` runs the shard's registered `LeaderHandler` on the leader with no log entry; only on the leader of the term, after it commits an entry of that term; at most once per term; at most 1024 remote requests at once (`ErrBusy`). | [multi-group-host/](multi-group-host/) (architecture.md, Leader-executed requests) |
| seal-barrier | shipped | AEAD encryption at rest (AES-256-GCM or ChaCha20-Poly1305) of the WAL and snapshots with per-epoch DEKs, rotation and purge; the root key is sealed by an explicit `SealingStrategy`; plaintext is an explicit choice (`WithoutEncryption`); a sealed shard refuses proposals and reads with `ErrBarrierSealed`. [architecture.md](seal-barrier/architecture.md) | [seal-barrier/](seal-barrier/), [#1605](../../../issues/1605), [#1659](../../../issues/1659), [#1693](../../../issues/1693) |
| shard-pause | shipped | `Host.PauseShard(ctx, shardID)` and `Host.ResumeShard(ctx, shardID)` stop and restart one shard's replica on this host without unloading it, so that the embedder can seal the shard's barrier at runtime. A paused replica keeps its log, state machine, membership and persisted Raft state, writes nothing to the log or the snapshot store, and `ShardInfo` reports it paused. **Calls:** proposals, session operations, membership changes, `ExecuteOnLeader`, leader transfer and every read return `ErrShardPaused` (`errors.Is`-matchable, `Temporary` reports true); proposals and reads forwarded by peers are not served. A proposal accepted before the pause is never applied while paused: it completes after resume, ends at its context deadline, or returns the maybe-applied `NotLeaderError` if leadership moved. **Applies:** none while paused, committed entries already handed to the apply worker included; they apply in log order after resume. **Leadership:** a paused replica neither campaigns, votes, replicates nor acknowledges; a paused leader first transfers leadership to an up-to-date voter if one is reachable, and otherwise stops heartbeating. **Snapshots:** none is taken, sent, received, imported or recovered while paused; a due one runs after resume, and a pause never exhausts snapshot recovery into a shard failure. **Timing:** `PauseShard` returns once no log, apply or snapshot work of the shard is in flight, bounded by its context; only then may the embedder seal the barrier. `ResumeShard` is called after unseal and rejoins the replica as a follower with a fresh election timeout. Both are idempotent; a pause is not persisted. A barrier sealed without a pause takes the sealed-write hold, never a permanent shard failure. Seam: go-qrdb pauses every shard of a node before sealing it at runtime and resumes them after unseal. [api.md](multi-group-host/api.md) | [seal-barrier/](seal-barrier/), [multi-group-host/](multi-group-host/) |
| shamir-primitive | shipped | The GF(2^8) split/combine primitive and the share-custody interfaces; the engine never persists Shamir shares ([engineering.md §6](shamir-primitive/engineering.md#6-persistence)). [architecture.md](shamir-primitive/architecture.md) | [shamir-primitive/](shamir-primitive/) |
| memory-enclave | shipped | Key material is held in go-enclave locked memory (`ByteAccess`, from `enclave.NewMemory`) and sealed enclaves (`Sealed`), consumed directly, never aliased or wrapped. [architecture.md](memory-enclave/architecture.md) | [memory-enclave/](memory-enclave/) |
| observability | shipped | Metrics, logging and event notifications. [architecture.md](observability/architecture.md) | [observability/](observability/) |
| compatibility | shipped | The format-version rule (a version changes with its layout), every version discriminator, the interface requirements for embedders, and upgrade notes for each release. [architecture.md](compatibility/architecture.md) | [compatibility/](compatibility/) |
| contrib-dragonboat | shipped | A Dragonboat API compatibility layer over the `Host`, in its own module under `contrib/dragonboat/`. | [multi-group-host/](multi-group-host/) (architecture.md, Package structure) |
| testing | shipped | The test infrastructure: suite organisation, build tags, fault injectors, fuzzing, linearizability verification, coverage gates and benchmark regression. [overview.md](testing/overview.md) | [testing/](testing/), [#1565](../../../issues/1565), [#1596](../../../issues/1596), [#1611](../../../issues/1611), [#1638](../../../issues/1638), [#1655](../../../issues/1655), [#1663](../../../issues/1663), [#1694](../../../issues/1694) |
| release | shipped | Public releasability: what may be published from this tree, the development-tooling exclusion list and the `test/releasability` gate; the release recipe (`make release-candidate`, `make release-alpha`); successful main push CI triggers a patch `-alpha` pre-release with the CI commit and sibling module tags, skipping commits that already have a release tag or predate the latest release, subject to the release gates. [public-releasability.md](release/public-releasability.md) | [release/](release/), [#1720](../../../issues/1720) |
| maintenance | in progress | A standing row for dependency updates and CI configuration: dependency bumps, automated and manual, and CI workflow changes, template adoptions included, are worked on one row branch and land as PRs from it. It stays open and gates no release. | none, [#1202](../../../issues/1202), [#1250](../../../issues/1250), [#1649](../../../issues/1649), [#1727](../../../issues/1727) |
| v1.0.0-hardening | shipped | The v1.0.0 hardening work as one row and one PR: review fixes on the multi-group host and on the Dragonboat compatibility layer, worked on the row branch. | [multi-group-host/](multi-group-host/), [#1150](../../../issues/1150), [#1218](../../../issues/1218) |
| clusterproof-harness | shipped | A harness runs a three-replica cluster as separate OS processes with WAL fsync on, SIGKILLs a random replica for N cycles under concurrent writes and restarts it; every acknowledged write is present on every replica after each cycle and at the end, and reads are linearizable. `make test-clusterproof` runs it; a failure prints its seed. [engineering.md](clusterproof-harness/engineering.md) | [clusterproof-harness/](clusterproof-harness/), [#1301](../../../issues/1301) |
| clusterproof-ci | shipped | CI runs the clusterproof harness on every push to main and on pull requests that touch raft, the log store, the transport, the wire types, the version switch, the harness or the upgrade test; a lost acknowledged write fails the CI Gate and the run keeps the harness log. | [clusterproof-harness/](clusterproof-harness/), [#1302](../../../issues/1302) |
| durable-by-default | shipped | With the default `HostConfig` and write mode a write is acknowledged only after a quorum has fsynced it; every setting that weakens durability is opt-in, named and documented, and a test fails if a default weakens it. [README.md](durable-by-default/README.md) | [durable-by-default/](durable-by-default/), [#1303](../../../issues/1303) |
| campaign-config-current | shipped | A replica never campaigns, on a timeout or on a transfer, with a voting set older than the membership changes its own log proves committed. This holds while a snapshot recovery withholds committed entries and after a restart whose last batch was torn, not only for the entries committed at start. A change followed by a later change in the log counts as committed, because a leader admits the second only after the first has applied. Uncommitted content never blocks an election. Acceptance: in a shard of three grown to five while replica 1 recovers, a cut between {1,2} and {3,4,5} elects no leader in {1,2}; the same after a restart that kept the entries and lost the state record; the step fuzzer runs with a membership installed. | [membership-changes/](membership-changes/), [#1459](../../../issues/1459), [#1478](../../../issues/1478), [#1502](../../../issues/1502), [#1562](../../../issues/1562), [#1610](../../../issues/1610) |
| lost-log-replica | in progress | A replica that restarts without log entries it had acknowledged never helps to elect a leader that lacks committed entries. When the recovered commit index is above the recovered log, or the replica lost entries it had acknowledged beyond its saved commit index, the replica casts no vote and starts no campaign until it has caught up, and `ShardInfo` reports it. A voter started on an empty directory in a shard that already knows it is refused or held the same way. Acceptance: a three-replica shard in which one voter's log is removed while another is down keeps every acknowledged write, for a partly removed directory, for a fully removed directory, and for a removed tail above the voter's saved commit index. | [multi-group-host/](multi-group-host/), [#1463](../../../issues/1463) |
| log-memory-bounds | in progress | The memory one host uses for Raft logs and outbound messages has a limit in bytes that is on by default, and reaching it refuses proposals with `ErrSystemBusy` instead of growing. It covers the log store's in-memory entries, the unapplied log and each peer's send queue; a snapshot can also be triggered by log bytes, not only by entry count. Acceptance: a host under sustained large proposals, with one follower down and with snapshots failing, stays under the limit and recovers when the cause ends. | [log-storage/](log-storage/), [#1464](../../../issues/1464), [#1542](../../../issues/1542), [#1543](../../../issues/1543), [#1544](../../../issues/1544), [#1545](../../../issues/1545) |
| rolling-upgrade-proof | in progress | CI runs the two-build upgrade test on every change to the transport, the wire types or the version switch (`pkg/wireswitch.go`, with `pkg/messagehandler.go` and `pkg/host.go`, which feed and drive it), and each release candidate runs it from the previous candidate's real build on kept data directories, under load. A supported test option lets an embedder start a host on another wire window. The documents state one rule for when disk formats may change. Acceptance: the gate fails when the switch commits early or a node cannot reopen its directory. Seam: go-qrdb `rolling-upgrades`. | [compatibility/](compatibility/), [#1465](../../../issues/1465), [#1541](../../../issues/1541), [#1570](../../../issues/1570), [#1625](../../../issues/1625), [#1630](../../../issues/1630), [#1633](../../../issues/1633), [#1636](../../../issues/1636), [#1641](../../../issues/1641), [#1645](../../../issues/1645), [#1653](../../../issues/1653), [#1692](../../../issues/1692) |
| consensus-fault-evidence | in progress | The linearizability checker runs against live replicas under message loss, delay, reordering and partitions, combined with membership changes, snapshot recovery and leadership transfer, from a printed seed. A nightly run does this and mutation fuzzing for a fixed time; a release candidate needs a recorded long run on its own commit. Acceptance: undoing the `campaign-config-current` fix makes the run fail. | [testing/](testing/), [#1466](../../../issues/1466), [#1629](../../../issues/1629), [#1602](../../../issues/1602), [#1609](../../../issues/1609), [#1687](../../../issues/1687) |
| relocate-replica | in progress | A stopped replica continues under another data directory with the same replica ID, identity and membership. The caller copies the directory; `Host.RelocateReplica` checks that the copy holds the replica's recorded snapshot and then records the new directory in one durable log record. A crash at any point leaves exactly one recorded directory. It deletes nothing: the caller keeps the old directory until the replica has started and caught up. `StartShard` refuses a directory that was not recorded, and a replica whose recorded snapshot lies outside its directory; a removed replica's ID and identity stay refused. Acceptance: a three-replica shard relocates one replica under load and loses no acknowledged write; killed at every step, the replica starts from the recorded directory; a moved directory started without the call is refused and the old one is not read. Seam: go-qrdb `volume-pool-tenant-moves`. | [multi-group-host/](multi-group-host/), [#1706](../../../issues/1706) |
| peer-verification-hook | shipped | A host supplies one peer-verification hook. On every transport connection, in both directions, after the TLS 1.3 handshake and before any Raft message is accepted, each side sends the opaque proof its hook produced over the connection's TLS exporter value and passes the proof it received, with the peer's certificate chain and the same exporter value, to its hook. Each direction has its own exporter value, so a proof cannot be returned to the side that made it. A hook error, a missing proof or a proof made for another connection refuses the peer with a typed error, and no Raft message from it is processed. Without a hook the transport sends and expects no proof. go-quicraft treats the proof as bytes: it holds no post-quantum code and names no algorithm. The exporter labels are fixed and documented, and the proof exchange is a versioned part of the transport handshake. Acceptance: with a hook on both sides a cluster elects and replicates; a peer with no proof, a failing proof or a proof replayed from another connection is refused, each shown by a test; a build with no hook and the previous release candidate still form one cluster. Seam: go-qrdb `pq-cluster-pki` fills the hook. | [quic-transport/](quic-transport/), [#1712](../../../issues/1712) |
| sbom | in progress | Every release publishes a CycloneDX JSON SBOM for each artifact it ships (its 7 Go modules and the release container images), attached to the GitHub release and signed. Every pull request runs a licence check of all resolved dependencies against `docs/licence-allowlist`; a licence off the list fails the PR. | [release/](release/), [#1721](../../../issues/1721) |
| member-connection-close | planned | A host closes the live connections of one member, inbound and outbound, without removing the member. The next dial in either direction runs a full handshake and the peer proof again, and is refused if the hook refuses it. Early data (0-RTT) and TLS session resumption are not available between members. Acceptance: one member's connections close in both directions while the other members stay connected; a member its peers now refuse cannot reconnect; every reconnect is a full handshake. | [quic-transport/](quic-transport/), [#1734](../../../issues/1734) |
| docs-match-main | in progress | The SPEC statuses, every `docs/<feature>/` folder, the README, the API and SDK reference and the operator guides describe what main does today. | none, [#1740](../../../issues/1740) |

Every feature is shipped except `maintenance`, `lost-log-replica`, `log-memory-bounds`, `rolling-upgrade-proof`, `consensus-fault-evidence`, `relocate-replica`, `sbom` and `docs-match-main`, which are in progress, and `member-connection-close`, which is planned; no feature is future. Code on a planned row starts only after its plan is on main and accepted.

## Interfaces

- Go SDK: the `quicraft` package (`pkg/`) and `pkg/config`: [multi-group-host/api.md](multi-group-host/api.md).
- State machines: [state-machines/api.md](state-machines/api.md).
- Seal: [seal-barrier/api.md](seal-barrier/api.md).
- Wire protocol: [wire-protocol/](wire-protocol/).
- CLI: none; go-quicraft ships no binary.

## Release criteria

The current milestone is **v1.0.0 release candidate**, the final candidate
before v1.0.0. Between candidates only `-alpha` pre-releases are tagged, and a
candidate tag, once cut, is never moved. The checklist and the proof of each
item are in [release/engineering.md](release/engineering.md). It
closes when:

- Every major and serious issue is fixed.
- The seven candidate rows are shipped. Two are: `campaign-config-current`
  (#1459) and `peer-verification-hook` (#1712). Five are not:
  `lost-log-replica` (#1463), `log-memory-bounds` (#1464),
  `rolling-upgrade-proof` (#1465), `consensus-fault-evidence` (#1466) and
  `relocate-replica` (#1706).
- `TestLinearizability_3Node_LeaderFailover` and its soak pass reliably.
- CI builds, tests and scans the commit, with the project's toolchain image or
  the integration image built on it. The jobs of `.github/workflows/ci.yml`:

  | Runs on | Jobs |
  |---|---|
  | every pull request, the merge queue and pushes to `main` | `lint`, `lint-gates`, `image` (`make build`), `unit` and `coverage` (the unit suite under `-race`, with the coverage floors) |
  | the merge queue, pushes to `main`, the weekly run, and pull requests labelled `ci:full` | `integration-image`, `integration`, `netfault`, `toolchain-suites`, `cross-arch`, `contrib-dragonboat`, `fips` |
  | the weekly run and manual runs | `soak`, `fuzz-seeds` |

  `toolchain-suites` also runs the crash and upgrade suites on a pull request
  that touches the paths they cover. A documentation-only pull request skips
  the build and test jobs. `.github/workflows/nightly.yml` runs
  `make security`, `trivy image` and the latest-version check,
  `make deps-check`, on `main`. The required check is `CI Gate`.
- The latest-version check, `make deps-check`, runs in the project's toolchain
  image like the other checks. Not met: `nightly.yml` runs it on the plain runner.

A candidate is tagged, then deployed to staging, then released. Production is
considered after staging.

v1.0.0 is tagged only on the owner's word, and only when all of this holds too:

- go-enclave is at a public release, because its types are part of this
  library's public API (memory-enclave, #427). Not met: `go.mod` requires
  v0.13.17-alpha.
- go-trusted-platform is dev complete, every seam row its SPEC names on
  go-quicraft is shipped, and every library below it has a stable, complete
  API. Not met: it is decided outside this repository.
- The owner has acknowledged the
  [compatibility policy](compatibility/architecture.md). Met.
- The published tree, workflows included, names no internal host, repository
  or domain; `test/releasability` enforces it
  ([release/public-releasability.md](release/public-releasability.md)). Met.
- The transport version bumps with every layout change, and a disk
  discriminator moves only when the new build reads the old layout
  ([compatibility/engineering.md](compatibility/engineering.md#version-discriminators)).
- These stay true: no deprecated API; a build decodes the current layout of
  each format, the older layouts the release before it can have left in a data
  directory and the two wire versions of its window, and nothing older; data
  written by v1.0.0-rc.1 or earlier has no decoder; a sealed root key
  without metadata or with an unknown KDF is refused; the data directory has an
  exclusive lock and a host identity check; the compaction floor is durable and
  recovery with a missing log prefix fails closed; session settings agree
  across replicas; restart routing follows the recovered membership only;
  golden fixtures pin every format and `make api-check` the exported API; mTLS
  material reloads live; and the upgrade and root-key-compromise runbooks
  exist.
