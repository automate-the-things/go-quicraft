# QuicRaft documentation

> **Status: REFERENCE** · Scope: the index of this repository's documentation ·
> Last verified: 2026-12-27

Technical documentation for the QuicRaft multi-group Raft consensus library.

[SPEC.md](SPEC.md) lists every feature, its status and where it is documented.
Several features can share a folder. The documents of a feature folder are
drawn from `architecture.md` (design, boundaries, rejected alternatives),
`engineering.md` (the implementation contract), `cli.md`, `api.md` and
`user.md`. A document with nothing to say is not written. The
[durable-by-default](durable-by-default/README.md) folder holds one `README.md`
instead.

go-quicraft is a library and ships no binaries. Where a feature's `cli.md`
exists, it explains why the feature has no operator verb and where the
consuming surface is.

These guides describe `main`. The latest release, 1.0.0-rc.2, lacks some of what
they show. The "Unreleased" row of the
[upgrade notes](compatibility/user.md#upgrade-notes-by-release) lists what
changes for you between the two.

## Start here

| If you are | Read |
|---|---|
| looking for what the project is and every feature | [SPEC.md](SPEC.md) |
| new to the library | [multi-group-host/architecture.md](multi-group-host/architecture.md), which is also the system overview |
| writing a state machine | [state-machines/user.md](state-machines/user.md) |
| deploying it | [multi-group-host/user.md](multi-group-host/user.md) |
| looking for a function signature | [multi-group-host/api.md](multi-group-host/api.md) |
| upgrading | [compatibility/user.md](compatibility/user.md) |
| replacing a certificate authority | [quic-transport/ca-rollover.md](quic-transport/ca-rollover.md) |
| assessing its security | [threat-model.md](threat-model.md) |

## Features

| Feature | What it covers | Documents |
|---|---|---|
| multi-group-host | the `Host`: lifecycle, shard management, proposal and read paths, configuration, the performance contract. The system overview lives here. | [architecture](multi-group-host/architecture.md), [engineering](multi-group-host/engineering.md), [api](multi-group-host/api.md), [cli](multi-group-host/cli.md), [user](multi-group-host/user.md) |
| raft-consensus | the Raft protocol and the step/commit/apply worker pipeline | [architecture](raft-consensus/architecture.md), [engineering](raft-consensus/engineering.md), [api](raft-consensus/api.md), [cli](raft-consensus/cli.md), [user](raft-consensus/user.md) |
| membership-changes | adding and removing replicas, observers and witnesses, node identity | [architecture](membership-changes/architecture.md), [engineering](membership-changes/engineering.md), [api](membership-changes/api.md), [cli](membership-changes/cli.md), [user](membership-changes/user.md) |
| quic-transport | QUIC, mTLS, connection and stream pools, revocation, peer verification, the node registry | [architecture](quic-transport/architecture.md), [engineering](quic-transport/engineering.md), [api](quic-transport/api.md), [cli](quic-transport/cli.md), [user](quic-transport/user.md), [ca-rollover](quic-transport/ca-rollover.md) |
| wire-protocol | the binary wire format and the two version namespaces | [architecture](wire-protocol/architecture.md), [engineering](wire-protocol/engineering.md), [api](wire-protocol/api.md), [cli](wire-protocol/cli.md), [user](wire-protocol/user.md) |
| log-storage | the 16-shard WAL, the `LogDB` interface, recovery, compaction, repair | [architecture](log-storage/architecture.md), [engineering](log-storage/engineering.md), [api](log-storage/api.md), [cli](log-storage/cli.md), [user](log-storage/user.md) |
| snapshots | creation, streaming, import/export, re-encryption | [architecture](snapshots/architecture.md), [engineering](snapshots/engineering.md), [api](snapshots/api.md), [cli](snapshots/cli.md), [user](snapshots/user.md) |
| state-machines | the three interfaces you implement, the RSM adapter, the reference KV backends | [architecture](state-machines/architecture.md), [engineering](state-machines/engineering.md), [api](state-machines/api.md), [cli](state-machines/cli.md), [user](state-machines/user.md) |
| client-sessions | at-most-once proposal delivery | [architecture](client-sessions/architecture.md), [engineering](client-sessions/engineering.md), [api](client-sessions/api.md), [cli](client-sessions/cli.md), [user](client-sessions/user.md) |
| write-batching | the proposal aggregator and the write-durability modes | [architecture](write-batching/architecture.md), [engineering](write-batching/engineering.md), [api](write-batching/api.md), [cli](write-batching/cli.md), [user](write-batching/user.md) |
| seal-barrier | at-rest encryption: epoch DEKs, sealing strategies, the AEAD safety bounds, pausing a shard to seal it | [architecture](seal-barrier/architecture.md), [engineering](seal-barrier/engineering.md), [api](seal-barrier/api.md), [cli](seal-barrier/cli.md), [user](seal-barrier/user.md) |
| shamir-primitive | the GF(2^8) split/combine primitive and the share-custody interfaces | [architecture](shamir-primitive/architecture.md), [engineering](shamir-primitive/engineering.md), [api](shamir-primitive/api.md), [cli](shamir-primitive/cli.md), [user](shamir-primitive/user.md) |
| memory-enclave | how this library holds key material: go-enclave locked memory and sealed enclaves | [architecture](memory-enclave/architecture.md), [engineering](memory-enclave/engineering.md), [api](memory-enclave/api.md), [cli](memory-enclave/cli.md), [user](memory-enclave/user.md) |
| observability | metrics, logging and event notifications | [architecture](observability/architecture.md), [engineering](observability/engineering.md), [api](observability/api.md), [cli](observability/cli.md), [user](observability/user.md) |
| compatibility | the format-version rule (a version changes with its layout), every version discriminator, the interface requirements for embedders, and upgrade notes for each release | [architecture](compatibility/architecture.md), [engineering](compatibility/engineering.md), [api](compatibility/api.md), [user](compatibility/user.md) |
| clusterproof-harness | the test that kills replica processes under load and checks that no acknowledged write is lost | [engineering](clusterproof-harness/engineering.md) |
| durable-by-default | what the default write path guarantees, and every setting that weakens it | [README](durable-by-default/README.md) |

## Cross-feature documents

These describe the repository rather than one feature, and deliberately sit
outside the feature folders.

| Document | Description |
|---|---|
| [Testing overview](testing/overview.md) | how the suites are organised and run, coverage gates, the Makefile target reference |
| [Testing infrastructure](testing/infrastructure.md) | build tags, fault injectors, fuzzing, linearizability verification, test helper packages, and the gates |
| [Benchmark regression testing](testing/benchmarking.md) | `make bench-compare`, interleaved measurement, stored baselines |
| [Public releasability](release/public-releasability.md) | what may be published from this tree, the development-tooling exclusion list, and the `test/releasability` gate that enforces both |
| [Release candidate](release/engineering.md) | what must be true for the final release candidate, with the proof of each item; the release SBOMs and how to verify them |
| [Pre-RC evidence](testing/rc-evidence.md) | archived record of the evidence pass run before the first v1.0.0 candidate |
| [Threat model](threat-model.md) | the security properties, the trust boundaries and the threats |
| [Plans](plans/) | the implementation plan of a SPEC row, one file per issue number: [1110](plans/1110.md) multi-group-host, [1202](plans/1202.md) maintenance, [1463](plans/1463.md) lost-log-replica, [1464](plans/1464.md) log-memory-bounds, [1465](plans/1465.md) rolling-upgrade-proof, [1466](plans/1466.md) consensus-fault-evidence, [1706](plans/1706.md) relocate-replica, [1712](plans/1712.md) peer-verification-hook, [1720](plans/1720.md) release, [1721](plans/1721.md) sbom, [1734](plans/1734.md) member-connection-close, [1768](plans/1768.md) maintenance (the nightly dependency job), [1944](plans/1944.md) pq-peer-auth, [2041](plans/2041.md) raft-consensus, membership-changes and campaign-config-current, [2360](plans/2360.md) member-admission |
| [P2P control plane](plans/p2p-control-plane.md) | a proposal, not a feature: this library's part of the P2P control plane, the stated fault model (disk rollback included) and a formal model of membership change. Nothing in it is built, so it has no SPEC row |

Per-feature test strategy lives in each feature's `engineering.md`; the testing
overview, infrastructure and benchmark documents describe the harnesses that serve all of them.

## References

[references/README.md](references/README.md) lists every standard this library
implements, with a copy of each text. The two Raft sources:

- [Raft Paper (PDF)](references/raft.pdf)
- [Ongaro PhD Thesis (PDF)](references/OngaroPhD.pdf)
