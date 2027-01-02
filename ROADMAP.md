# go-quicraft roadmap

> **Status: REFERENCE** · Scope: the order in which the SPEC features are built · Last verified: 2026-12-27

Every line names the [SPEC](docs/SPEC.md) feature it belongs to. The features
across Complete, Now, Next, Later and Future are exactly the SPEC feature table.
The SPEC states the requirements; this file states only the order.

## Mission

go-quicraft is the Raft library of the stack: multi-group Raft consensus over
QUIC, with the `Barrier` and `SealingStrategy` interfaces, `EpochBarrier`, the
Shamir GF(256) primitive and the `none` and `passphrase` strategies. It embeds
go-enclave as a library and passes its types through unchanged. go-qrdb embeds
it as the one consensus engine of a deployment. It holds no datastore, tenant
model or client of its own ([SPEC](docs/SPEC.md#boundaries)).

## Milestones

- [`v1.0.0 release candidate`](../../milestone/4): open, the current milestone.
  Two of its seven rows are shipped. What must be true for the candidate, and
  the evidence: [release/engineering.md](docs/release/engineering.md).
- `v1.1.0`, the first stable version, has no milestone yet: it waits on a public
  release of go-enclave and on go-trusted-platform
  ([SPEC](docs/SPEC.md#release-criteria)).
- `Dev complete`, `Working fundamentally` and `v1.0.0 bar`: closed.

## Complete

- **lease-read** — linearizable reads without a heartbeat round while a lease is valid — [0.1.0-alpha](CHANGELOG.md) — done
- **read-index-readiness** — a ReadIndex read a new leader cannot serve yet returns `ErrReadIndexNotReady` instead of waiting — [0.22.0-alpha](../../releases/tag/v0.22.0-alpha), [0.23.0-alpha](../../releases/tag/v0.23.0-alpha) — done
- **heartbeat-under-fsync** — a follower answers a Heartbeat during an in-flight WAL fsync when its hard state and log are unchanged — [0.24.0-alpha](../../releases/tag/v0.24.0-alpha) — done
- **membership-changes** — replicas, observers and witnesses; identity-bound members since 0.3.0-alpha — [0.1.0-alpha](CHANGELOG.md), [0.3.0-alpha](../../releases/tag/v0.3.0-alpha) — done
- **campaign-config-current** — a replica never campaigns with a voting set older than the membership changes its log proves committed — [#1459](../../issues/1459) — done
- **quic-transport** — QUIC-only transport with mutual TLS — [0.1.0-alpha](CHANGELOG.md) — done
- **0-rtt-policy** — early data (0-RTT) is not available: no setting enables it, no session is resumed, and a node neither sends nor accepts it — [0.13.1-alpha](../../releases/tag/v0.13.1-alpha) — done
- **peer-verification-hook** — a host-supplied hook proves and checks every transport peer over the TLS exporter before any Raft message is accepted — [#1712](../../issues/1712) — done
- **member-connection-close** — a host closes one member's live connections without removing it; early data and session resumption are not available between members — [#1734](../../issues/1734) — done
- **pre-handshake-admission** — a host's admission check is asked for every inbound connection before the TLS handshake — [#2087](../../issues/2087) — done
- **fips-builds** — `-tags fips` at rest, and the QUIC transport inside the approved-only gate — [0.7.0-alpha](../../releases/tag/v0.7.0-alpha), [0.11.0-alpha](../../releases/tag/v0.11.0-alpha) — done
- **pq-key-exchange** — the handshake offers a post-quantum hybrid group first, in both builds — [0.24.0-alpha](../../releases/tag/v0.24.0-alpha) — done
- **wire-protocol** — fixed-layout binary wire format — [0.1.0-alpha](CHANGELOG.md) — done
- **log-storage** — 16-shard WAL, compaction, crash recovery — [0.1.0-alpha](CHANGELOG.md) — done
- **snapshots** — creation, streaming, import, export and re-encryption — [0.1.0-alpha](CHANGELOG.md) — done
- **state-machines** — three state machine interfaces, the RSM adapter, reference KV backends — [0.1.0-alpha](CHANGELOG.md) — done
- **client-sessions** — at-most-once proposal delivery — [0.1.0-alpha](CHANGELOG.md) — done
- **write-batching** — `pkg/batch` and `pkg/writemode` — [CHANGELOG](CHANGELOG.md) — done
- **execute-on-leader** — `Host.ExecuteOnLeader` — [0.21.0-rc.1](../../releases/tag/v0.21.0-rc.1) — done
- **shamir-primitive** — the GF(2^8) split/combine primitive; share values in protected memory — [0.4.0-alpha](../../releases/tag/v0.4.0-alpha), [0.7.0-alpha](../../releases/tag/v0.7.0-alpha) — done
- **memory-enclave** — key material in go-enclave locked memory — [0.11.0-alpha](../../releases/tag/v0.11.0-alpha) — done
- **observability** — metrics, logging and event notifications — [0.1.0-alpha](CHANGELOG.md) — done
- **compatibility** — the format-version policy, version discriminators and upgrade notes — [CHANGELOG](CHANGELOG.md) — done
- **contrib-dragonboat** — the Dragonboat compatibility layer, in its own module — [0.2.0-alpha](CHANGELOG.md) — done
- **testing** — the suites, fault injectors, fuzzing, linearizability checks and coverage gates — [0.1.0-alpha](CHANGELOG.md) — done
- **clusterproof-harness** — three replicas as separate processes, killed at random under load, lose no acknowledged write — [#1301](../../issues/1301) — done
- **clusterproof-ci** — CI runs that harness on `main` and on the pull requests that touch what it covers — [#1302](../../issues/1302) — done
- **durable-by-default** — with the defaults a write is acknowledged only after a quorum has fsynced it — [#1303](../../issues/1303) — done
- **v1.0.0-hardening** — review fixes on the multi-group host and the Dragonboat compatibility layer — [#1150](../../issues/1150) — done

## Now

The open rows of the `v1.0.0 release candidate` milestone, in order:

- **lost-log-replica** — a replica that restarts with less than it had acknowledged takes no part in the shard under its replica ID; a new replica with a new ID replaces it — [#1463](../../issues/1463) — open
- **log-memory-bounds** — a byte limit, on by default, on Raft log and send-queue memory; reaching it refuses proposals with `ErrSystemBusy` — [#1464](../../issues/1464) — open
- **rolling-upgrade-proof** — the two-build upgrade test gates transport, wire-type and version-switch changes and each release candidate — [#1465](../../issues/1465) — open
- **consensus-fault-evidence** — linearizability checked against live replicas under network faults, membership changes, snapshot recovery and transfer — [#1466](../../issues/1466) — open
- **relocate-replica** — a stopped replica continues under another data directory with the same replica ID, identity and membership; it adds a log record type, so it lands before the formats freeze — [#1706](../../issues/1706) — open
- **release** — the releasability gate and automatic `-alpha` pre-releases are on main; left: a candidate is signed in a job of its own ([#1961](../../issues/1961)), and alphas keep their `v1.0.N-alpha` numbers when a candidate is tagged — [#1720](../../issues/1720) — open
- **multi-group-host** — a failed shard reports no leader and no follower progress, as a paused one does — [#2019](../../issues/2019) — open
- **raft-consensus** — the saved mark of the in-memory log never falls behind its first entry — [#1964](../../issues/1964) — open
- **seal-barrier** — the review points left on the verified-epoch hook and the log records of a key rotation — [#1659](../../issues/1659) — open
- **seal-barrier** — the barrier takes and gives the root key through a strategy's protected pair where it has one; consumer go-qrdb `passkey-held-tenant` — [#2518](../../issues/2518) — open
- **shard-pause** — a snapshot recovery refused only because the barrier is sealed is not counted as a failed attempt — [#2020](../../issues/2020) — open

Also open, outside that milestone:

- **maintenance** — standing row: dependency updates and CI configuration; it gates no release — [#1202](../../issues/1202) — open
- **sbom** — a signed CycloneDX SBOM for each released artifact, and a licence check on every pull request — [#1721](../../issues/1721) — open
- **docs-match-main** — the documentation describes what `main` does today — [#1740](../../issues/1740) — open
- **member-admission** — an embedder's optional checks decide what a member may propose through another host and which members may lead; additive, nothing released changes; consumer go-qrdb — [#2360](../../issues/2360), [plan](docs/plans/2360.md) — open
- **pq-peer-auth** — the peer-verification exchange gains a second proof version for a hook whose proof is an RFC 9261 exported authenticator; additive, nothing released changes — [#1944](../../issues/1944) — open
- **seal-algorithm-parameters** — the barrier records the algorithm and the costs of every construction and reads them back; key rotation can move data to another cipher; an earlier candidate's data directory opens unchanged — [#2028](../../issues/2028), [plan](docs/plans/2028.md) — open

Further open work on rows named above:

- `raft-consensus`, `membership-changes`, `campaign-config-current` — membership changes follow thesis section 4.1 with its author's correction: votes by term and log, a configuration in effect on append — [#2041](../../issues/2041) — open; two of its slices wait for slices of `lost-log-replica`
- `log-storage` — each new segment names the segment before it and where that one ended — [#1463](../../issues/1463) — open; slice `segment-link` of `lost-log-replica`'s plan
- `quic-transport`, `seal-barrier` — TLS, QUIC, certificate and revocation checks and the barrier follow the current text of each pinned standard; the references index names its updates and errata — [#2042](../../issues/2042) — open

## Next

No SPEC feature is next.

## Later

- **long-link-evidence** — runs of a group over three sites, and the election and heartbeat times for a link's round trip; test work, nothing released changes; consumer go-qrdb — [#2436](../../issues/2436), [plan](docs/plans/2436.md) — open
- **snapshot-send-rate** — a limit on what a host sends in snapshots; additive, nothing released changes; consumer go-qrdb — [#2420](../../issues/2420), [plan](docs/plans/2420.md) — open
- **dial-by-identity** — a member is dialled by the identity membership records, without a host name in its certificate; off by default, nothing released changes; consumer go-qrdb — [#2442](../../issues/2442), [plan](docs/plans/2442.md) — open

Work on a planned row starts only after its plan is on `main` and accepted.

## Future

No SPEC feature is future.

## Dependencies

- Up: go-enclave. [`go.mod`](go.mod) requires v0.13.87-alpha; v1.1.0 needs a public release of it.
- Down: go-qrdb. Its `go.mod` is the source of truth for the go-quicraft version it uses.
- Standards watch: draft-irtf-cfrg-xchacha, pinned at -03 (`AlgXChaCha20Poly1305`) — [pkg/seal](pkg/seal); copy in [docs/references/](docs/references/README.md)
