# Threat model: go-quicraft

**Layer 1, consensus.** Multi-group Raft over QUIC; "Raft primitives only" (handbook 01). It is consumed by implementing its interfaces, and has no SDK (handbook 13).

**Status:** design-level. Code verification is owed (see the end of this file).

## Scope

- **In scope:**
  - Raft log replication, leader election and membership changes over QUIC;
  - the intra-cluster TLS;
  - the Raft WAL and LogDB (encrypted under the system barrier through `quicraft.WithBarrier(systemBarrier)` on `NewHost`, handbook 05);
  - snapshots;
  - the Layer 1 seal primitives in `pkg/seal` (handbook 05 §Layer 1):
    - the `Barrier` and `EpochBarrier` interfaces (AES-GCM, epoch rotation, memguard);
    - `SealingStrategy`, `NoneStrategy`, `SoftwareStrategy`;
    - `ShareSplitter` and `ShareAccumulator`;
  - the GF(256) Shamir primitive in `pkg/crypto/shamir`.
- **Out of scope:**
  - Shamir custody and the ceremony (go-qrdb);
  - hardware strategies (go-xkms);
  - the state-machine contents (go-qrdb).

## Assets

| Asset | Why it matters |
|---|---|
| A1: committed Raft log entries | The authoritative state of every qrdb group, system and raft-mode tenants included. |
| A2: epoch keys held in an `EpochBarrier` | Decrypt the WAL and LogDB. Held in memguard, which is outside the FIPS boundary (handbook 04 ruling 2). |
| A3: node TLS identity (certificate and private key) | Decides who is a cluster peer. |
| A4: membership configuration | Who votes; quorum. |
| A5: snapshots in transfer and at rest | A full copy of the state machine. |
| A6: Shamir primitive correctness | Every custody scheme above it depends on `Split` and `Combine`. |

## Actors

- **Legitimate:** the `platformd` instances in topology C (handbook 07), and qrdb as the embedding state machine.
- **Adversaries:**
  - a network attacker on the cluster segment;
  - a host that is not a member but holds a certificate from the same CA;
  - a compromised member node;
  - an attacker with disk access to a stopped node;
  - a malicious dependency.

## Trust boundaries and data flows

1. **Node to node (QUIC, TLS 1.3).**
   - Mutual TLS. X25519 is offered first; FIPS builds offer P-256 and P-384 only (handbook 04 ruling 4).
   - Carries AppendEntries, votes, snapshot chunks and membership changes.
2. **Process to disk.** The WAL and LogDB are encrypted by the system barrier; the state-machine Pebble is encrypted by qrdb's encfs (handbook 05).
3. **Embedder to library (in-process).** qrdb supplies the barrier, the state machine and the certificates.

## Entry points

- The QUIC listener for each Raft host.
- Snapshot receive.
- The membership-change API, called by the embedder.
- WAL replay at start.

## Threats

| ID | STRIDE | Threat | Existing control (design) | Gap / question | Risk |
|---|---|---|---|---|---|
| QR-1 | S | **A non-member joins or votes** with any certificate from the shared CA. | mTLS on the QUIC transport. | Whether a peer's certificate identity is bound to its Raft replica ID and to the current membership set, or whether the chain alone is checked. Without that binding, any certificate from the platform CA could be a peer. | H |
| QR-2 | T | **A compromised member** (leader or follower) injects or rewrites log entries. | Raft safety assumes non-Byzantine members. | By design there is no Byzantine tolerance, so one compromised node can corrupt state. Record this as an accepted assumption, and make sure attestation (TP) gates cluster admission. | M (accepted design limit) |
| QR-3 | I | **WAL or LogDB read from disk.** | System-barrier encryption (handbook 05). | Whether the WAL contains plaintext before the barrier is unsealed at start (the M6 barrier gate), and whether the barrier is bound at construction, never after first write. | M |
| QR-4 | T | **WAL rollback or replay at rest.** AEAD protects the confidentiality of each record, but not freshness. | Epoch rotation. | Whether the associated data binds the index, term and group, so that records cannot be swapped or truncated undetected. Whether a stopped node can be rolled back to an older WAL. | M |
| QR-5 | I | **AES-GCM nonce reuse in `EpochBarrier`.** | Epoch-based rotation. | The nonce construction (random 96-bit or counter) and the per-epoch encryption limit are not stated in the handbook. At WAL rates a random nonce needs a rotation bound. | M |
| QR-6 | I | **Snapshot exposed in transfer or at rest.** | TLS in transfer. | Whether snapshots on the receiving node are written through the barrier before install, and whether temporary files are cleaned up after a failed transfer. | M |
| QR-7 | D | **Election storms, QUIC amplification and oversized messages** from a peer or an on-path host. | QUIC address validation (protocol). | Whether message size, in-flight entry and snapshot-chunk limits exist before authentication completes. | M |
| QR-8 | E | **Membership change without authorisation.** | Called only by the embedder. | Make sure only qrdb's admin path, authorised by the PDP, reaches it. Cross-check in go-qrdb. | M |
| QR-9 | I | **Downgrade away from FIPS curves.** | Runtime activation (handbook 04 ruling 1). | A node not activated for FIPS offers X25519 to a FIPS node. Make sure a FIPS node refuses, not accepts. | L |
| QR-10 | T | **A Shamir primitive defect** (a GF(256) table error, or an x-coordinate of zero or duplicated). | Pure `Split`/`Combine`. | Known-answer tests and validation of duplicate or zero share indices. A defect here breaks every custody scheme above it. | M |
| QR-11 | R | **No audit of membership changes and term transitions.** | — | Make sure these reach the chained event log that qrdb owns. | L |
| QR-12 | I | **Epoch keys in memory.** | memguard. | V33: locked memory outside go-enclave. memguard is not a FIPS function (handbook 04 ruling 2). Move to the go-enclave seam when it lands. | L |

## Related register and boundary items

- C-1 to C-9 (README).
- Handbook 18 notes a doc-only drift in go-quicraft's ROADMAP: the qrdb and xkms pins are behind. There is no V-item against quicraft code.

## Recommendations (InfoSec proposes; Software applies)

1. **Bind peer identity to the replica.** Bind each peer certificate's SPKI, or a SAN carrying the replica ID, to the membership set at handshake, and refuse a peer whose identity is not in the current configuration. Issue node certificates from the go-xkms CA, with TP attestation before enrolment.
2. **Fix the AES-GCM inputs.** In `EpochBarrier`, bind the group, index and term as associated data, and document the nonce scheme and the rotation bound (records per epoch).
3. **Bound everything before authentication.** Add explicit limits on message size, snapshot chunks and in-flight entries, applied before authentication completes.
4. **Record the Byzantine assumption.** State in `docs/` that one compromised member can corrupt the log, and point to TP admission as the control.
5. **Move epoch-key memory to go-enclave** when the seam lands (V33).

## Code verification owed

- [ ] Transport: how a peer is authenticated and whether its identity is bound to the replica ID (QR-1).
- [ ] `pkg/seal` `EpochBarrier`: the nonce construction, the associated data, and the rotation trigger (QR-4, QR-5).
- [ ] The snapshot receive path and its temporary files (QR-6).
- [ ] Message and frame size limits (QR-7).
- [ ] `pkg/crypto/shamir`: tests for zero and duplicate share indices (QR-10).

## Basis, method and common threats

### Basis and limits

- **What the models rest on.** They were built from the handbook (`../handbook/software/docs/` 00–23, and mostly 01, 04, 05, 07, 08, 10, 12, 15, 16, 17, 18, 22, 23) and from this repository's register.md. Each statement cites its section and register item (IS-n) or boundary-violation item (V-n, from handbook 18).
- **These models are design-level:** they were built from the design documents, not from a read of the source code. Each ends with a list of code verification still owed.
- **No secret values appear in any model.** Paths, shapes and evidence only.
- **Unconfirmed items stay here.** A threat in a model is a hypothesis until it is verified. Only a confirmed exposure goes into `register.md`, with a severity, an owner and a fix.

### Method

- **Decomposition.** For each model: the assets, the actors, the trust boundaries (handbook 04 §nesting: TP ⊃ quicbaas ⊃ xkms ⊃ qrdb ⊃ quicraft) and the entry points.
- **Threats.** STRIDE per boundary crossing and per entry point. Each threat names its existing control (as the design states it), its gap, and a risk rating.
- **Risk rating.** Impact × likelihood at the project's current stage (alpha, not yet exposed to customers unless stated):
  - **H**: key or tenant-data compromise, or a cross-tenant break, reachable by a realistic actor;
  - **M**: needs an insider, a prior foothold or an unusual configuration, or a lower-impact break;
  - **L**: defence in depth, or hygiene.
- **Recommendations** prefer go-enclave (in-memory material), go-xkms (keys and certificates), go-quicbaas (credentials resolved at use time) and go-trusted-platform (attestation decides who receives what), per `handbook/software/conventions/dogfooding.md`.

### Threats common to every model

These hold for all ten models and are not repeated in each one.

| ID | Threat | Evidence | Risk |
|---|---|---|---|
| C-1 | **Release tampering.** Releases are unsigned and replaceable, and a release tag has been moved once already. A consumer pinned by tag can receive different code. | IS-14 (go-xkms), IS-43 (go-qrdb) | H |
| C-2 | **Unsigned history on main.** The signatures rule was removed from the P1 rulesets, and one ruleset requires no signed commits. A forged or unsigned commit is not stopped at merge. | IS-44, IS-68 | M |
| C-3 | **Review gate not enforced.** A required check that the ruleset does not require can be bypassed by merge. | IS-65 (go-enclave). Check every P1 ruleset the same way. | M |
| C-4 | **Rewritten or hidden history still served.** Old lineages, blobs included, are still fetchable by SHA from GitHub, and fold refs sit outside the branch view. Secrets removed by a rewrite remain public. | IS-16, IS-61, IS-19 | M |
| C-5 | **CI host trust.** Host-local caches and shared builders written by PR jobs and read by main, and build entitlements on the host. | IS-60, IS-24 | M |
| C-6 | **Agentic SDLC injection.** Lane briefs and self-check lists can quote text from fork PRs and review titles, so a crafted title becomes an instruction to a coding agent. | N-7 and its addendum (report.md, relayed to Software) | M |
| C-7 | **Dependency vulnerabilities and private modules.** Known-vulnerable modules, and builds that need private modules (reproducibility and exposure). | IS-56 (mcp-go SSRF), IS-26 | M |
| C-8 | **Duplicated security primitives.** Parallel transports, storage engines, locked memory and SPKI-pin copies outside their owning project mean a fix in the owner does not reach the copy. | V23, V27, V31, V33, V41 (handbook 18) | M |
| C-9 | **FIPS posture drift.** FIPS is activated at runtime (handbook 04 FIPS ruling 1), so a non-FIPS curve or KDF can be selected silently when activation is missing. | handbook 04 rulings 1–8 | L |
