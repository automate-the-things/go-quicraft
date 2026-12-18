# Claim check: docs/threat-model.md at f8c3189a (PR #1608, row #1605)

Every factual claim of `docs/threat-model.md` on branch `row/1605-threat-model`
(head f8c3189a), checked against the code **at f8c3189a**. File:line citations
are 1-based and refer to that commit. "TM:n" is the line of the threat model.
No text of the threat model is changed here; this table is read before any edit.

## Summary

| Verdict | Rows |
|---|---|
| TRUE | 120 |
| PARTIAL | 10 |
| FALSE | 4 |
| UNPROVEN | 5 |

Rows to **reword**: P2.7, P4.1, P8.2, T2.4, T2.10, T3.18, T3.31, T3.33, T3.48, T3.49, T3.50, T4.5, T4.13, T5.14, T7.1, T7.2, T8.2, T9.1.
Rows to **delete**: none. (Rows UNPROVEN only because the code lives in another
repository, go-qrdb or go-xkms, are marked keep-as-design or reword to cite that
repository; see T8.2.)

Most important findings:

1. **P2.7 / T3.31 — `WithoutEncryption` with `WithShardBarriers` on the default WAL is refused.** `NewHost` calls `requireEncryptedLogDB(options.logdb=nil, …)` for `WithShardBarriers` without `WithBarrier` (pkg/host.go:4207-4211), and a nil log store is refused before the plaintext-route test (pkg/host.go:597-600). So "shards with encrypting barriers of their own keep their snapshots encrypted" under `WithoutEncryption` holds only with a store supplied through `WithLogDB`; with the default WAL that host does not start (`ErrShardBarriersPlaintextWAL`).
2. **T3.18 — the host does not attempt rotation "only" of a software barrier.** The rotation loop starts for any `WithBarrier` barrier (pkg/host.go:4520-4531); on the `KeyRotationInterval` tick it calls `Rotate` unconditionally (pkg/host.go:11613-11614, 11645), so a delegated barrier is attempted, refused with `ErrHardwareMode` (pkg/seal/barrier.go:2315-2316), and logged as "at-rest key rotation is DISABLED" (pkg/host.go:11654-11658) every interval.
3. **T7.1 — no QUIC address validation is configured.** `quic.Config` (pkg/internal/transport/quic.go:583-604) sets no Retry/`VerifySourceAddress`; only quic-go v0.66.0's built-in RFC 9000 §8 three-times anti-amplification limit applies before the handshake completes. The oversized-message half of the threat (T7.2) has mitigations the row does not name (stream and receive-window limits, quic.go:591-596; frame-size bound, recv.go discardFrameBody comment).
4. **P4.1 / T9.1 — FIPS key exchange is chosen per build, not per runtime mode.** The curve list comes from `tls_curves_fips.go` (SecP256r1MLKEM768, P-256, P-384; pkg/internal/transport/tls_curves_fips.go:52) versus `tls_curves_nofips.go` (X25519MLKEM768 first; :47), selected at build time (pkg/internal/transport/tls.go:215). Whether a standard build running with `GODEBUG=fips140=on` restricts its offer is left to Go's crypto/tls; this repository does not decide it.
5. **T5.14 — the host already purges.** `rotateBarrierKey` calls `purgeRetainedEpochs` after every rotation it performs and on `ErrKnownEpochsExhausted` (pkg/host.go:11646-11649, 11662). The operator duty "call `PurgeEpochsBefore` … on a schedule" applies to per-shard barriers and to hosts whose rotation never succeeds, not to the `WithBarrier` barrier of a rotating host.

## Review findings (issue #1680 and the PR #1608 review)

These topics come from the row branch's fix commits. The findings of #1680 are mapped one by one in the last section, "#1680 findings".

| Review topic (fix commit on row/1605) | Rows |
|---|---|
| Membership changes forwarded by / proposed by a compromised member (f8c3189a, 2368bf46, 5973efc8) | T2.6, T2.7, T2.8, T8.1, T8.3 |
| Honest leader counts a false acknowledgement (9987013b) | T2.3, T2.4 |
| `MinEpoch` floor from `Rotate`, replayed blob, successor key (f8c3189a, c4257dc1, 11f1de9a, 3ea0d6fa) | T4.9, T4.10, T4.11, T4.12 |
| Exclusive export directory, backup deletion, split previous pair (f8c3189a, 5973efc8, 2368bf46) | T3.38 – T3.46 |
| Scratch/export sweeps only attempt removal (205817c6) | T3.40, T3.42, T3.45 |
| `NoneStrategy` export scratch (2368bf46) | T3.37 |
| Poisoned WAL not cleared by stop/start (71e2ce76, 2368bf46) | T3.29 |
| Commit-index-only write that self-heals (78ca92ca) | T3.26, T3.27 |
| Per-shard barrier encrypts only when its strategy does (78ca92ca) | P2.1, T3.1, T3.6 |
| Retry-then-fail and failed shards after rotation (e22e7506, 3ad2c387, c0b32686, d9e181ea) | T3.22 – T3.28, T5.10 |
| Per-shard log keys and default WAL (e22e7506, 1631c886, f3e7568b) | T3.2 – T3.8 |
| `WithoutEncryption` (e22e7506) | P2.7, T3.31 |
| StartShard refusal over plaintext WAL (28851c92) | T3.12, T3.13 |
| State persister for every rotation (4de5b570) | T3.20, T3.21, T5.6 |
| Limits of record authentication at rest (12a862d5, 58a64cde) | T4.1 – T4.8 |
| When the invocation limit is a bound (c2b5cc47) | T5.1 – T5.5 |
| Shamir list (1cbcff62) | P8.1, P8.2, T10.1, T10.2 |

## Properties (TM:9-16)

| id | claim | TM | verdict | evidence | action |
|---|---|---|---|---|---|
| P1.1 | Every node-to-node connection uses QUIC with TLS 1.3 and mutual certificate authentication. | 9 | TRUE | `MinVersion: tls.VersionTLS13` pkg/internal/transport/tls.go:226,247; `ClientAuth: tls.RequireAndVerifyClientCert` tls.go:224 | keep |
| P1.2 | Entries, votes, snapshots, membership changes never cross the network in the clear. | 9 | TRUE | all raft traffic goes through the QUIC transport (pkg/internal/transport/quic.go:583); TLS 1.3 as P1.1 | keep |
| P2.1 | Each storage path is encrypted/authenticated only when its covering barrier has an encrypting strategy. | 10 | TRUE | barrier resolution pkg/host.go:655-672; WAL protection by barrier pkg/logdb/waldb/db.go:5511-5518 | keep |
| P2.2 | Snapshot data: shard's own barrier when `WithShardBarriers` gives one, else `WithBarrier`. | 10 | TRUE | pkg/host.go:658-660 (own), 671-672 (fallback to `h.barrier`); test TestShardBarriers_PlaintextShardBarrier_SnapshotPlaintextUnderEncryptingHost pkg/host_shard_barrier_posture_test.go:380 | keep |
| P2.3 | Default WAL uses the `WithBarrier` barrier for every shard. | 10 | TRUE | `waldb.WithBarrier(options.barrier)` pkg/host.go:4243-4244 | keep |
| P2.4 | A multiplexing `WithLogDB` store can keep a shard's log under the shard's own barrier. | 10 | TRUE | `PerBarrierEpochAwareLogDB` check pkg/host.go:776-801 | keep |
| P2.5 | A path with no barrier or a `NoneStrategy` barrier is plaintext and unauthenticated. | 10 | TRUE | waldb reports `AtRestUnprotected`/`AtRestHostRouted` for nil/plaintext barrier pkg/logdb/waldb/db.go:5512-5517 | keep |
| P2.6 | `WithoutEncryption` declares only the host-wide path plaintext. | 10 | TRUE | `plaintextHostRoute` pkg/host.go:4097; nil barrier only for shards with no own barrier pkg/host.go:661-664 | keep |
| P2.7 | Under `WithoutEncryption`, shards with encrypting barriers keep snapshots encrypted. | 10 | PARTIAL | holds with a `WithLogDB` store (test TestShardBarriers_PlaintextHostRoute_SnapshotEncryptedOnDisk pkg/host_shard_barrier_posture_test.go:307); with the default WAL `NewHost` refuses the combination: pkg/host.go:4207-4208 → pkg/host.go:597-600 (nil store returns the refusal) | reword: "…keep their snapshots encrypted; that combination needs a log store supplied through `WithLogDB`, since `NewHost` refuses it over the default WAL (`ErrShardBarriersPlaintextWAL`)" |
| P2.8 | Encrypting `WithBarrier` does not encrypt snapshots of a shard whose own barrier is `NoneStrategy`. | 10 | TRUE | own barrier wins pkg/host.go:658-660; test pkg/host_shard_barrier_posture_test.go:380 | keep |
| P3.1 | Epoch keys are held in locked, guarded memory. | 11 | TRUE | `enclave.NewMemorySized` default allocator pkg/seal/barrier.go:348; mlock'd read-only key pkg/seal/barrier.go:375 | keep |
| P4.1 | When FIPS mode is active, nodes offer only FIPS-approved key-exchange groups. | 12 | PARTIAL | a FIPS build offers SecP256r1MLKEM768, P-256, P-384 (pkg/internal/transport/tls_curves_fips.go:52); a standard build offers X25519MLKEM768 first (tls_curves_nofips.go:47); the split is per build (tls.go:215), not on `fips140.Enabled()` (used only in pkg/seal/fips.go:68, barrier_config.go:343) | reword: "A FIPS build offers only FIPS-approved key-exchange groups" (and say what a standard build under runtime FIPS mode does, after checking Go crypto/tls) |
| P5.1 | Committed entries survive the loss of any minority, under standard Raft safety. | 13 | TRUE | quorum commit pkg/internal/raft/raft.go:3597-3619 (`tryCommit`); hard-state durability P6.* | keep |
| P6.1 | Log store refuses a hard state whose term is lower or that changes a vote in the same term. | 14 | TRUE | `CheckSuccessor` pkg/logdb/internal/hardstate/hardstate.go:83-87; used by waldb pkg/logdb/waldb/db.go:1186 and memdb pkg/logdb/memdb/memdb.go:273 | keep |
| P6.2 | The group stops rather than continue on a refused hard state. | 14 | TRUE | `isShardRefusal` → `failSaveState` pkg/internal/engine/commit.go:1282-1288; batch path commit.go:510-511 | keep |
| P6.3 | Replay keeps the highest term, the last vote in that term, the commit index of the last record. | 14 | TRUE | replay merges each record with `hardstate.Merge` (pkg/logdb/waldb/db.go:2364-2371); `Merge` takes term and vote from a higher term, the vote from a same-term record with a non-zero vote, and Commit from the later record unconditionally (pkg/logdb/internal/hardstate/hardstate.go:103-114, Commit :111) | keep |
| P6.4 | Importing a snapshot makes at least the snapshot's term durable before the import returns. | 14 | TRUE | `importStoreSnapshotTerm` pkg/host.go:10399-10409 (`SaveState` with the raised term) | keep |
| P7.1 | Membership is folded only from committed entries, in log order, no gaps. | 15 | TRUE | "a fold over a gapless prefix of the committed log" pkg/internal/raft/config_fold.go:26-37 | keep |
| P7.2 | A node whose membership has not caught up with its commit index does not campaign. | 15 | TRUE | campaign gate advances the fold to the commit index and refuses when incomplete pkg/internal/raft/config_fold.go:228-240 | keep |
| P7.3 | A configuration entry it cannot decode stops the group instead of being skipped. | 15 | TRUE | `processConfigChanges` returns `ErrCorruptConfigEntry` (pkg/internal/raft/peer.go:1441,1462) out of `Peer.Commit` (peer.go:1985-1987, "terminal for this shard"); the commit worker's `commitFailed` branch calls `failCommit` (pkg/internal/engine/commit.go:661), which calls `failShard` (commit.go:1012-1021); recovery refuses the same bytes and `StartShard` aborts (pkg/internal/raft/bootstrap.go:168,177) | keep |
| P8.1 | Package `shamir` provides the listed functions. | 16 | TRUE | `SplitBytes` pkg/crypto/shamir/shamir.go:144, `CombineBytes` :299, `VerifyShare` :360; `NewProtectedShare(With)` pkg/crypto/shamir/protected_share.go:467,485; `SplitProtected(With)` :587,608; `CombineProtected(With)` :800,818; `UnmarshalShareSet(With)` :1352,1374 | keep |
| P8.2 | The `With` forms take an allocator, which budgets the locked memory a share set may use. | 16 | PARTIAL | allocator parameter TRUE (protected_share.go:485,608,818,1374); "budgets" not checked in `enclave.Allocator` | reword: "take an `enclave.Allocator`" unless the budget is shown |

## Scope (TM:20-59)

| id | claim | TM | verdict | evidence | action |
|---|---|---|---|---|---|
| S1.1 | An embedded library hosting one or more Raft groups in one process. | 22 | TRUE | multi-shard host, `StartShard` per shard (pkg/host.go:766 per-shard checks) | keep |
| S1.2 | A single node works without replication. | 24 | TRUE | transport may be disabled (`transportMode := "disabled"` pkg/host.go:4543) | keep |
| S2.1 | Assets table (TM:30-35): committed entries, epoch keys, TLS identity, membership, snapshots, Shamir primitives. | 30-35 | TRUE | design statement; epoch keys decrypt WAL and snapshots (P2.*); TLS identity = SPKI hash (T1.2) | keep |
| S3.1 | Actors and adversaries (TM:39-45). | 39-45 | UNPROVEN | design statement, no code claim | keep |
| S4.1 | Node-to-node boundary: QUIC, TLS 1.3, mutual auth, revocation against loaded CRLs. | 49 | TRUE | as P1.1; revocation checker pkg/internal/transport/revocation/checker.go:1263-1301 | keep |
| S4.2 | Process-to-disk boundary per storage path (TM:50). | 50 | TRUE | as P2.1-P2.6 | keep |
| S4.3 | Embedder-to-library: library trusts the barrier, certificates and state machine supplied. | 51 | TRUE | design statement; `WithBarrier`/`WithLogDB` taken as given pkg/host.go:232,240 | keep |
| S5.1 | Entry points: QUIC listener, snapshot receive, `Host.ImportSnapshot`, membership API, WAL replay. | 55-59 | TRUE | `ImportSnapshot` pkg/host.go:9646; replay pkg/logdb/waldb/db.go:2349 | keep |

## T1 Spoofing (TM:65)

| id | claim | verdict | evidence | action |
|---|---|---|---|---|
| T1.1 | Mutual TLS. | TRUE | pkg/internal/transport/tls.go:224 | keep |
| T1.2 | Each member is authorised by the SHA-256 of its certificate's public key. | TRUE | `NodeIdentityFromCertificate` pkg/internal/transport/recv.go:1395-1396; mismatch dropped `identity_mismatch` pkg/messagehandler.go:783 | keep |
| T1.3 | Under enforced revocation, a revoked peer is refused. | TRUE | `IsRevoked` pkg/internal/transport/revocation/checker.go:1263 | keep |
| T1.4 | …or refused if no loaded CRL was signed by its issuer. | TRUE | `ErrNoCRLForIssuer` pkg/internal/transport/revocation/errors.go:64; checker.go:46-47 | keep |
| T1.5 | Live sessions are re-checked and closed. | TRUE | `revokeCheckConnections` pkg/internal/transport/conn.go:1347-1368 (`IsRevokedEstablished`) | keep |
| T1.6 | A CRL is matched to its CA by issuer name and signature. | TRUE | `hasSubject(crl.RawIssuer, …) && crl.CheckSignatureFrom(…)` pkg/internal/transport/revocation/checker.go:562 | keep |
| T1.7 | A CRL whose form the checker does not support is refused at load. | TRUE | `ErrCRLUnhandledCriticalExtension` errors.go:77; delta CRL refused errors.go:127, checker.go:601; `unhandledCriticalExtension` checker.go:613 | keep |
| T1.8 | Residual: none (—). | TRUE | follows from T1.1-T1.7 for a non-member; member compromise is T2 | keep |
| T1.9 | Operator: load a CRL per issuer before enforcing; dedicated CA; go-xkms issuance after attestation; private listener. | UNPROVEN | operator guidance; go-xkms is another repository | keep |

## T2 Tampering by a compromised member (TM:66)

| id | claim | verdict | evidence | action |
|---|---|---|---|---|
| T2.1 | Raft safety holds against crash/stop, not a compromised voter; it can vote, start elections, propose and overwrite uncommitted entries. | TRUE | no Byzantine checks in pkg/internal/raft (standard Raft, raft.go) | keep |
| T2.2 | Entries a compromised leader proposes commit when a quorum accepts them. | TRUE | `tryCommit` pkg/internal/raft/raft.go:3597-3619 | keep |
| T2.3 | An honest leader refuses only an acknowledged index beyond its own log and raises the match index to it. | TRUE | pkg/internal/raft/raft.go:3512-3520 (only check), 3531 `rm.update(msg.LogIndex)` | keep |
| T2.4 | It commits once a quorum of match indexes, its own durable index included, reach the entry. | PARTIAL | own match is the durable index `r.log.inmem.savedTo` (pkg/internal/raft/raft.go:3599-3606), quorum index raft.go:3615-3616; but `raftLog.tryCommit(mci, r.term)` (raft.go:3619) advances only when the entry at that index has the leader's current term (pkg/internal/raft/log.go:1006-1017): a false acknowledgement can complete the quorum for a current-term entry (and so commit its prefix), not commit an older-term entry by itself (#1680 finding 5) | reword: "…reach the entry and that entry is of the leader's current term; a false acknowledgement can thereby commit a current-term entry and the prefix before it" |
| T2.5 | A compromised leader can send different entries to different followers and report a non-quorum entry committed. | TRUE | consequence of T2.1; no cross-check in raft | keep |
| T2.6 | A node joins only through a committed configuration change that records its identity. | TRUE | fold from committed entries P7.1; identity checked against the committed field pkg/messagehandler.go:586,783 | keep |
| T2.7 | No replica checks the embedder asked for the change; a leader appends a forwarded change once it passes membership validation. | TRUE | a follower forwards every `Propose`, config changes included, to the leader (pkg/internal/raft/raft.go:1527-1548); the leader's only gate on the forwarded entry is the propose-time validation (raft.go:2767-2784, `validateConfigChangePolicy` comment raft.go:2894-2899: "follower-forwarded Propose … bypasses the Host API's ValidateConfigChange"); no embedder token exists on the path | keep |
| T2.8 | An added node must connect with a CA-trusted certificate whose public key matches the recorded identity. | TRUE | tls.go:224 (CA), recv.go:1395 + messagehandler.go:783 (identity) | keep |
| T2.9 | An uncommitted configuration entry never changes who votes. | TRUE | pkg/internal/raft/config_fold.go:26-46 (only committed, campaign proof only) | keep |
| T2.10 | Residual: a falsely committed entry can be lost and overwritten; a compromised member can change membership. | TRUE | follows from T2.3-T2.7 | reword: merge with T8 residual (it is stated twice, TM:66 and TM:72) |

## T3 Disclosure at rest (TM:67)

| id | claim | verdict | evidence | action |
|---|---|---|---|---|
| T3.1 | Only an embedder-configured barrier encrypts, and only when its strategy encrypts. | TRUE | pkg/logdb/waldb/db.go:5511-5518; pkg/host.go:655-672 | keep |
| T3.2 | Default WAL (built when no `WithLogDB`) writes every shard's records through `WithBarrier`. | TRUE | pkg/host.go:4229, 4243-4244 | keep |
| T3.3 | A `WithLogDB` store never receives the `WithBarrier` barrier. | TRUE | `waldb.WithBarrier` only in the default branch pkg/host.go:4229-4244 | keep |
| T3.4 | `WithShardBarriers` does not by itself encrypt a shard's log records. | TRUE | pkg/host.go:4249-4254 | keep |
| T3.5 | Snapshot under the shard's own barrier, `WithBarrier` only when none. | TRUE | pkg/host.go:658-672 | keep |
| T3.6 | Own `NoneStrategy` barrier writes plaintext snapshots under an encrypting `WithBarrier`. | TRUE | pkg/host.go:658-660; test pkg/host_shard_barrier_posture_test.go:380; that test's assertions (:424) check only for plaintext bytes and the absence of a marker, so they also pass if the shard's barrier were dropped (epoch 0, no decrypt scratch) or the artifact were unreadable (#1680 finding 6): the verdict rests on the code | keep; the test should check the recorded epochs and decode each artifact with its expected barrier |
| T3.7 | With both options over the default WAL, logs are under the host-wide barrier and the host warns at start. | TRUE | `logger.Warn("per-shard barriers do not cover the default WAL…")` pkg/host.go:4249-4254 | keep |
| T3.8 | Per-shard log keys need a multiplexing `WithLogDB` store. | TRUE | pkg/host.go:776-801 | keep |
| T3.9 | `NewHost` refuses a log store that would keep records in plaintext. | TRUE | pkg/host.go:4207-4225 | keep |
| T3.10 | With `WithBarrier`, `ErrBarrierPlaintextLogDB` for a store reporting none of: encrypted, non-durable, host-routed under `WithBarrier`. | TRUE | `requireEncryptedLogDB` pkg/host.go:597-611 (cases at 602-608), call 4221-4224 | keep |
| T3.11 | `WithShardBarriers` without `WithBarrier`: `ErrShardBarriersPlaintextWAL` for the default WAL and any plaintext supplied store. | TRUE | pkg/host.go:4207-4211, nil store refused 597-600; test TestNewHost_AtRestPostures pkg/host_shard_barrier_posture_test.go:79 | keep |
| T3.12 | Neither refusal asks whether `WithBarrier` encrypts; a `NoneStrategy` `WithBarrier` default WAL reports host-routed and `NewHost` accepts it. | TRUE | `IsPlaintextMode` → `AtRestHostRouted` db.go:5515-5516; accepted pkg/host.go:604-606 | keep |
| T3.13 | `StartShard` then refuses every shard with its own barrier with `ErrShardBarrierLogDBMismatch`; only barrier-less shards start, in plaintext. | TRUE | `verifyShardLogDBBarrier` pkg/host.go:766-801; test TestStartShard_AtRestPostures pkg/host_shard_barrier_posture_test.go:187 | keep |
| T3.14 | A `WithLogDB` store that reports barrier encryption is taken at its word. | TRUE | `AtRestBarrierEncrypted` returns nil pkg/host.go:602-603; not checked at start when `WithBarrier` is set (host.go:771-775) | keep |
| T3.15 | Who holds which key (TM:67 "Who holds which key"). | TRUE | restates T3.2, T3.5, T3.14 | keep |
| T3.16 | Software barrier: AES-GCM 128/192/256, or ChaCha20-Poly1305 / XChaCha20-Poly1305 when FIPS mode is off and the build is not FIPS. | TRUE | AES variants by key size pkg/seal/algorithm.go:214-231; the ChaCha family is registered only in a non-FIPS build (`//go:build !fips` pkg/seal/algorithm_chacha.go:15; FIPS build table algorithm_fips.go:15); at run time `FIPSEnabled()` refuses both ChaCha identifiers with `ErrAlgorithmNotFIPSApproved` (pkg/seal/barrier_config.go:349-352) | keep |
| T3.17 | Delegated barrier leaves algorithm, keys, nonces, rotation to its encryptor; `Rotate` and `PurgeEpochsBefore` refuse with `ErrHardwareMode`. | TRUE | `hwEncryptor.Encrypt(plaintext)` pkg/seal/barrier.go:1612; `ErrHardwareMode` barrier.go:2316, 2492 | keep |
| T3.18 | "so the host never rotates it" / "The host attempts to rotate only a software `WithBarrier` barrier". | PARTIAL | host never rotates per-shard barriers (only `h.barrier`, pkg/host.go:11641-11645): TRUE. But the loop runs for any `WithBarrier` barrier (host.go:4520-4531) and calls `Rotate` on each `KeyRotationInterval` tick (host.go:11613-11614): a delegated barrier is attempted, refused (barrier.go:2316) and logged as rotation DISABLED (host.go:11654-11658) | reword: "The host rotates only the `WithBarrier` barrier, and only a software one can succeed: a delegated barrier refuses each attempt with `ErrHardwareMode`, which the host logs at every interval" |
| T3.19 | A `NoneStrategy` barrier encrypts nothing. | TRUE | `IsPlaintextMode` db.go:5515 | keep |
| T3.20 | Rotation attempts: near the AEAD budget limit and on `KeyRotationInterval`. | TRUE | pkg/host.go:11596-11618 | keep |
| T3.21 | An attempt fails without a state persister. | TRUE | `ErrNoStatePersister` pkg/seal/barrier.go:2322-2324 | keep |
| T3.22 | Once the budget is spent every encrypting write fails with `ErrInvocationLimitExceeded`. | TRUE | pkg/seal/aead_tracking.go:75 | keep |
| T3.23 | Batch retry: any error except sealed or one shard's hard-state refusal; 5 attempts; waits 10/50/200/500 ms (~760 ms). | TRUE | pkg/internal/engine/commit.go:30, 38-43, 593-610 | keep |
| T3.24 | If any attempt is written, no shard fails. | TRUE | commit.go:599-601 returns nil error | keep |
| T3.25 | On the fifth failure or a stop during a wait, every shard of the batch is failed; the host and other shards keep running. | TRUE | commit.go:510-511 → `failBatchSaveState` commit.go:971-986; stop during wait commit.go:604-605, 456-458; tests pkg/internal/engine/invocation_limit_fail_test.go:36, 81 | keep |
| T3.26 | The commit-index-only write is retried the same way; sealed → held; hard-state refusal → shard fails. | TRUE | `savePiggybackState` commit.go:1392-1410; handling commit.go:1270-1288 | keep |
| T3.27 | On other exhausted errors that write does not fail the shard; entries stay unapplied and are retried later. | TRUE | pkg/internal/engine/commit.go:1290-1330: warns "piggyback commit-index persist failed after retries", requeues the ordered messages, releases the committed entries, clears `commitPending` and wakes the step worker; no `failSaveState`/`failCommit` on this branch ("SELF-HEALING — NOT a shard failure", commit.go:1291) | keep |
| T3.28 | A rotation does not restore a failed shard; `ErrShardFailed` until `StopShard`/`StartShard`. | TRUE | `ErrShardFailed` pkg/internal/engine/errors.go:34, failure latch pkg/internal/engine/node.go:754-755; test invocation_limit_fail_test.go:81 | keep |
| T3.29 | After an fsync failure the default WAL refuses every write with `ErrDBPoisoned`; stop/start does not clear it, only reopening. | TRUE | pkg/logdb/waldb/db.go:343, 402, 3687 | keep |
| T3.30 | `Barrier.Rotate` refuses a software barrier without a persister, whoever calls it. | TRUE | pkg/seal/barrier.go:2322-2324 | keep |
| T3.31 | Under `WithoutEncryption` a shard with no own barrier gets none: snapshots and default-WAL logs plaintext. | PARTIAL | TRUE when no shard has a barrier (pkg/host.go:655-656 with nil `h.barrier`); with `WithShardBarriers` the default WAL is refused (see P2.7) | reword as P2.7 |
| T3.32 | Both export paths write plaintext; `ExportSnapshot` decrypts frame by frame into the caller's writer and creates no file. | TRUE | pkg/host.go:8818 | keep |
| T3.33 | `ExportPath` copies in plaintext to `snapshot.dat`/`snapshot.meta`. | TRUE | pkg/host.go:8509; pkg/internal/engine/snapshot_pool.go:245-246 | reword: name only `Host.RequestSnapshot` if `SyncRequestSnapshot` takes no `SnapshotOption` (not checked) |
| T3.34 | Decrypt scratch `.decrypt-*.tmp` in the save's stage directory. | TRUE | `RecoverDecryptTempPrefix` pkg/internal/engine/snapshot_pool.go:3360 | keep |
| T3.35 | Each exported file staged as `.snapshot-export-*.tmp` and renamed. | TRUE | snapshot_pool.go:4161-4163 | keep |
| T3.36 | Previous pair moved to `.snapshot-export-prev-*` and moved back on failure. | TRUE | snapshot_pool.go:4250-4253, 4276, 4405 | keep |
| T3.37 | A `NoneStrategy` record carries a non-zero epoch, so a scratch file is made. | TRUE | `Initialize` sets `initialEpoch = 1` for every strategy, the None path included (pkg/seal/barrier.go:643, 727), and `Unseal` restores it (barrier.go:1009-1010); a None barrier is a non-nil barrier, so the save goes through the frame writer (pkg/internal/engine/snapshot_pool.go:1427-1429), which records the sealing epoch (`EncryptWithEpochPinnedContext` returns `b.epoch`, barrier.go:1799-1804; `MinEpoch` snapshot_frame_writer.go:166-167, snapshot_pool.go:1643-1646); `exportSnapshotBackup` copies verbatim only at epoch 0 and otherwise decrypts to scratch (snapshot_pool.go:4092-4105) | keep |
| T3.38 | Scratch and staged files hold full plaintext; the backup holds the previous export. | TRUE | follows from T3.34-T3.36 | keep |
| T3.39 | Scratch removed when the export step returns; stays if the process dies or removal fails. | TRUE | deferred `os.Remove(plainPath)` in `exportSnapshotBackup` (pkg/internal/engine/snapshot_pool.go:4110-4114); a failed removal is reported through `NoteScratchNotReclaimed` and the file stays; a process death skips the defer | keep |
| T3.40 | Each shard start attempts to remove stage dirs and decrypt scratch; failure logged and counted. | TRUE | pkg/host.go:5529, 5566 → snapshot_pool.go:3587, 3632; counter `StaleDecryptSweepFailures` snapshot_pool.go:3753-3761 | keep |
| T3.41 | Backup directory removed once the new pair and fsyncs succeed. | TRUE | `publishSnapshotExport`'s deferred `backup.discard()` runs only when `err` is nil (pkg/internal/engine/snapshot_pool.go:4306-4313), and `err` is the result of `SyncDirChainWith` after both renames (snapshot_pool.go:4315-4326) | keep |
| T3.42 | Only a later successful export into the directory removes leftovers, all `.snapshot-export-prev-*` and `.snapshot-export-*.tmp`. | TRUE | `sweepExportOrphans` snapshot_pool.go:4314 (after success), 4344-4346 | keep |
| T3.43 | A crash can split the previous pair between backup and export directory. | TRUE | the pair is moved aside file by file before the new data (pkg/internal/engine/snapshot_pool.go:4301-4302, `stashPreviousExport`); crash states listed in the doc comment: "part or all of the old pair moved aside" (snapshot_pool.go:4292) and "the complete previous pair survives across exportPath and the backup directory" (snapshot_pool.go:4298-4300) | keep |
| T3.44 | Nothing serialises exports into one directory; concurrent exports can lose files. | UNPROVEN | no lock found by the searches above; absence not proved | keep |
| T3.45 | A failed removal there is logged and the leftover stays. | TRUE | `sweepExportOrphans`: `os.RemoveAll` failure → `slog.Warn("snapshot export: failed to remove a crashed export's leftover")` and `continue` (pkg/internal/engine/snapshot_pool.go:4349-4355) | keep |
| T3.46 | Recovery/send decrypt into an anonymous file unlinked before a byte is written; failure to unlink fails the call. | TRUE | snapshot_pool.go:226, 2277, 2325, 2373; `SendDecryptTempPrefix` :3365 | keep |
| T3.47 | Residual and operator columns of T3. | TRUE | restate T3.1-T3.46; inherit their rewordings (T3.18, T3.31) | keep, applying T3.18 and T3.31 |
| T3.48 | Export cleanup is confined to the export directory, whatever path names it; one directory per shard isolates it. | FALSE | `sweepExportOrphans` globs `filepath.Join(exportPath, pattern)` (pkg/internal/engine/snapshot_pool.go:4344): glob metacharacters in a valid directory name (`*`, `?`, `[`) can match backups in a sibling directory for deletion, or, with an unmatched `[`, return `ErrBadPattern`, which the sweep skips silently (snapshot_pool.go:4345-4346), leaving plaintext leftovers (#1680 finding 1) | reword: state the restriction (an export path without glob metacharacters) until the sweeper lists the literal directory and matches entry names only |
| T3.49 | The snapshot is saved first and exported afterward; a failed request leaves the previous export in place. | FALSE | `saveSnapshot` publishes the plaintext export (and sweeps backups) at pkg/internal/engine/snapshot_pool.go:1708, before `p.logdb.SaveSnapshot` records the snapshot (snapshot_pool.go:1820); a later failure returns an error to `SyncRequestSnapshot` with the new export already visible and the previous backup possibly gone (#1680 finding 4) | reword: "a successful publication in the export directory replaces the previous export and triggers the sweep whatever the request's final result" |
| T3.50 | Operators set `KeyRotationInterval` (T3) and raise the `MinEpoch` record after every rotation from the epoch `Rotate` returns (T4). | FALSE | the host calls `h.barrier.Rotate` itself and consumes the returned epoch (pkg/host.go:11645); its log line is the only notice, so an embedder following both instructions leaves the floor stale after scheduled and threshold rotations (#1680 finding 3) | reword: when `MinEpoch` is required, T3 gives caller-owned rotation (no `KeyRotationInterval`; the caller calls `Rotate` and raises the record) and names the remaining threshold-rotation limitation |

## T4 Tampering at rest (TM:68)

| id | claim | verdict | evidence | action |
|---|---|---|---|---|
| T4.1 | Under an encrypting software barrier each record is AEAD-authenticated and bound to its epoch. | TRUE | `EncryptWithEpoch` pkg/seal/barrier.go:1626 | keep |
| T4.2 | A delegated barrier passes records without the epoch header. | TRUE | barrier.go:1612 | keep |
| T4.3 | Binding: WAL shard, segment, record seq; snapshot shard, replica, index, chunk seq. | TRUE | "SegmentID‖RecordSeq or SnapshotIndex‖ChunkSeq" pkg/seal/barrier.go:1701; `EncryptWithContext` barrier.go:1730 | keep |
| T4.4 | …and a final-frame flag; a truncated or extended snapshot fails on its final frame. | TRUE | `SnapshotAAD.Frame(seq, final)`: the writer seals exactly one frame as final (pkg/internal/engine/snapshot_frame_writer.go:37-40, `emit(final)` :160-161); the reader decrypts each frame with the flag its position implies and refuses an artifact with no frames (pkg/internal/engine/snapshot_frame_reader.go:51-70); binding exists only when the barrier supports context AAD (T4.5) | keep |
| T4.5 | A delegated encryptor without AAD gets no positional binding; `RequireContextAAD` refuses it at setup. | TRUE | pkg/seal/barrier_binding.go:300-312 | reword: also say the barrier logs a warning when `RequireContextAAD` is unset (barrier_binding.go:150) |
| T4.6 | Without a barrier, records carry only checksums. | TRUE | WAL chunk header `[CRC32:4][Length:2][Type:1][DurSeq:4][GenStart:4]` with CRC32-C (pkg/logdb/waldb/record.go:141,183-184, written :217, checked :250-251); the code's own security note: an adversary with disk access can recompute it (record.go:164-178) | keep |
| T4.7 | Hard-state refusal and snapshot-import term. | TRUE | as P6.1, P6.4 | keep |
| T4.8 | Removing trailing records with their sync mark equals a crash; not detected. | TRUE | recovery's only discriminator is the durability sequence and the sync mark written after each fdatasync (pkg/logdb/waldb/record.go:42-46, 49-75); nothing records a segment's length or final generation elsewhere, so a tail cut at a sync-mark boundary leaves an undamaged, earlier segment that recovery accepts as is | keep |
| T4.9 | `MinEpoch` refuses a sealed blob whose epoch is below it. | TRUE | `floor := b.config.MinEpoch` pkg/seal/barrier.go:3202-3210 | keep |
| T4.10 | A replayed blob at/above the floor unseals; with a persister Unseal rotates to the successor, re-derived key, fresh budget, empty nonce tracker. | TRUE | restart rotation barrier.go:1328-1344; test TestReplayedBlobReusesSuccessorKey pkg/seal/barrier_replay_successor_test.go:18 | keep |
| T4.11 | With the default counter the barrier never encrypts under the loaded epoch. | TRUE | barrier.go:1328-1380 (rotate or seed the count to the limit, 1374) | keep |
| T4.12 | Known limit #1659: epoch after Unseal or from Rotate is not a trusted floor. | TRUE | `rotateLocked` derives from `b.sealed` barrier.go:2302-2330; test as T4.10 | keep |
| T4.13 | The user guide's bootstrap example (docs/seal-barrier/user.md:135) is safe with the protected epoch record configured. | FALSE | on a missing sealed blob the example takes the `os.ErrNotExist` branch and calls `Initialize`, which creates a fresh root key at `initialEpoch = 1` (pkg/seal/barrier.go:576, 643) and never reads `MinEpoch` (only the unseal path does, barrier.go:3202-3210); the new key cannot decrypt the existing WAL or snapshots (#1680 finding 2) | reword the guide: initialize only when the independent record also says first boot; otherwise stop and recover the matching sealed state |

## T5 Nonce reuse (TM:69)

| id | claim | verdict | evidence | action |
|---|---|---|---|---|
| T5.1 | Counting per epoch key; refuses at the limit. | TRUE | pkg/seal/aead_tracking.go:30, 75 | keep |
| T5.2 | On by default; `InvocationLimit` = -1 turns it off. | TRUE | aead_tracking.go:30; barrier.go:1306-1307; barrier_config.go:136 | keep |
| T5.3 | After restart: rotate with a persister, else (or on failure) refuse to encrypt; decryption unaffected. | TRUE | barrier.go:1328-1380 | keep |
| T5.4 | An injected `InvocationCounter` is trusted as is. | TRUE | barrier.go:1311-1315 | keep |
| T5.5 | Host checks `WithBarrier` every 30 s; rotates past the threshold (95% default). | TRUE | pkg/host.go:11605-11618; `DefaultRotationThreshold` aead_tracking.go:35 | keep |
| T5.6 | The attempt fails without a persister. | TRUE | barrier.go:2324 | keep |
| T5.7 | A delegated encryptor manages its own nonces; barrier refuses to rotate it. | TRUE | barrier.go:2316 | keep |
| T5.8 | Residual: no bound at -1; an injected counter that loses its count passes the limit. | TRUE | T5.2, T5.4 | keep |
| T5.9 | Writes fail with `ErrInvocationLimitExceeded` until a rotation. | TRUE | T3.22 | keep |
| T5.10 | Shards of a batch still refused at the fifth attempt stay failed after rotation. | TRUE | T3.25, T3.28 | keep |
| T5.11 | The host does not rotate per-shard or delegated barriers. | TRUE | host.go:11641-11645; barrier.go:2316 | keep |
| T5.12 | Restart rotation is refused once `MaxKnownEpochs` epochs are known. | TRUE | `MaxKnownEpochs = 4096` barrier.go:89; barrier.go:2329-2330; warning barrier.go:1356-1363 | keep |
| T5.13 | An injected counter or -1 skips the restart refusal. | TRUE | barrier.go:1306-1315 | keep |
| T5.14 | Operator: call `PurgeEpochsBefore` with the minimum live epoch on a schedule. | PARTIAL | needed for per-shard barriers and barriers the host does not rotate; the host already purges its `WithBarrier` barrier after each rotation and on `ErrKnownEpochsExhausted` (pkg/host.go:11646-11649, 11662) | reword: "for per-shard barriers, and for a `WithBarrier` barrier the host does not rotate, call `PurgeEpochsBefore` … on a schedule" |

## T6-T11 (TM:70-75)

| id | claim | TM | verdict | evidence | action |
|---|---|---|---|---|---|
| T6.1 | TLS in transfer; at rest under the shard's barrier as T3. | 70 | TRUE | P1.1, T3.5 | keep |
| T6.2 | Exports are plaintext, through T3's temporaries. | 70 | TRUE | T3.32-T3.36 | keep |
| T7.1 | QUIC address validation limits amplification. | 71 | PARTIAL | no Retry/`VerifySourceAddress` in `quic.Config` pkg/internal/transport/quic.go:583-604 (searched pkg/internal/transport for `VerifySourceAddress|RequireAddressValidation`: none); only quic-go v0.66.0 (go.mod:12) built-in 3× anti-amplification limit before validation | reword: "QUIC's anti-amplification limit bounds what an unvalidated address can draw; no Retry-based address validation is configured" |
| T7.2 | (Mitigation for oversized messages / floods: none stated.) | 71 | PARTIAL | the row names only amplification; limits exist: `MaxIncomingStreams`, receive windows quic.go:591-596, connection memory quic.go:596; frame-size bound (recv.go `discardFrameBody`, MaxFrameSize) | reword: add the stream, receive-window and frame-size bounds to the mitigation |
| T7.3 | An authenticated peer can still cause elections. | 71 | TRUE | T2.1 | keep |
| T8.1 | Membership API is in-process and only the embedder calls it. | 72 | TRUE | API on `Host` (pkg/host.go); remote path is T2.7 | keep |
| T8.2 | go-qrdb authorises such changes at its single authorisation point. | 72 | UNPROVEN | go-qrdb is another repository; not checkable here | reword: "go-qrdb documents its authorisation point for such changes" with a link, or move to go-qrdb's threat model |
| T8.3 | Forwarded / leader-proposed changes bypass that authorisation; identity still bounds an added node. | 72 | TRUE | as T2.7, T2.8 | keep |
| T9.1 | In FIPS mode nodes offer only FIPS-approved groups. | 73 | PARTIAL | as P4.1 | reword as P4.1 |
| T10.1 | `SplitBytes` and `CombineBytes` keep no state between calls. | 74 | TRUE | package functions with no package-level state used, pkg/crypto/shamir/shamir.go:144, 299 | keep |
| T10.2 | `CombineBytes` refuses a zero or duplicate share index. | 74 | TRUE | `CombineError` zero x shamir.go:222, duplicate shamir.go:225 (share-set check used by `CombineBytes` :299); `VerifyShare` duplicate :376 | keep |
| T11.1 | Epoch keys in locked, guarded memory; root can still read process memory. | 75 | TRUE | P3.1 | keep |

## Out of scope (TM:79-83)

| id | claim | verdict | evidence | action |
|---|---|---|---|---|
| O1.1 | State-machine contents, unseal custody, hardware strategies, BFT, host OS, build/release are out of scope. | UNPROVEN | design statement; no code claim | keep |

## #1680 findings

| # | finding (Codex review of #1608) | row |
|---|---|---|
| 1 | Export cleanup globs the caller's path; metacharacters reach a sibling directory or skip the sweep (TM:67). | T3.48 (also T3.42, T3.45) |
| 2 | Bootstrap example in docs/seal-barrier/user.md:135 initializes a new root key on a restart despite the protected epoch record. | T4.13 (also T4.9) |
| 3 | T3's `KeyRotationInterval` leaves T4's `MinEpoch` floor stale: the host consumes `Rotate`'s epoch (TM:67). | T3.50 (also T4.12, T3.20) |
| 4 | A failed snapshot request can already have replaced the export and deleted its backup (TM:67). | T3.49 (also T3.41) |
| 5 | T2 omits the current-term condition for an honest leader's commit (TM:66). | T2.4 |
| 6 | pkg/host_shard_barrier_posture_test.go:424 passes if the `NoneStrategy` barrier is dropped or the artifact is unreadable. | T3.6 (also P2.8, T3.37) |

