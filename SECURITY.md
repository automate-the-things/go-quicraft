# Security Policy

QuicRaft is a Raft consensus library. A defect in it can cost an embedding
application its data, its availability, or the confidentiality of what it has
written to disk. Vulnerability reports are handled privately until a fix is
available.

## Supported versions

| Version | Supported |
|---------|-----------|
| The newest release | Yes. Fixes ship as the next release. |
| Every earlier release | No |

QuicRaft is in the 1.0 release-candidate phase. There is no long-term support
branch and no backporting: a security fix ships in the next release. That
release opens data directories written by the release right before it, from
v1.0.0-rc.2 on. Directories written by v1.0.0-rc.1 or earlier, or by an alpha,
are wiped and re-synced or restored. See the
[upgrade path](docs/compatibility/user.md#upgrade-path) and
[CHANGELOG.md](CHANGELOG.md).

## Reporting a vulnerability

**Do not open a public issue for a security vulnerability.**

Report privately through GitHub's private vulnerability reporting: open the
repository's **Security** tab and choose **Report a vulnerability**. This
creates a private advisory visible only to you and the maintainers.

The security contact is the maintainer, Jeremy Hahn, who owns the GitHub account
in the module path, `github.com/jeremyhahn`. If you cannot use the private
reporting channel, contact the maintainer directly and say only that you have a
security report; do not include details until a private channel is
established.

Please include, as far as you can determine it:

- The affected version or commit.
- The component (transport, WAL, seal/barrier, raft protocol, state machine
  adapter).
- What an attacker gains, and what position they must already hold to attempt
  it: an unauthenticated network peer, a cluster member, a removed member,
  an operator with disk access, or a local process.
- A reproduction: a test, a sequence of API calls, or a crafted payload.
- Any mitigation you have found.

## What to expect

- **Acknowledgement within 3 business days.** If you have not heard back,
  assume the report did not arrive and try the alternate channel.
- **An initial assessment within 10 business days**, stating whether the
  report is accepted, the severity assigned, and the intended fix timeline.
- **Coordinated disclosure.** A fix is prepared privately, released, and then
  published as a GitHub Security Advisory with credit to the reporter unless
  you ask to remain anonymous.
- We ask for **90 days** before public disclosure, or until a fix ships,
  whichever comes first. If a fix will take longer we will say so and explain
  why.

There is no bug bounty program.

## Scope

**In scope.** Anything reachable by an attacker who does not already hold the
privileges the defect grants:

- Raft safety violations reachable from a crafted or replayed message --
  election safety, log matching, leader completeness, state machine safety.
- Anything that lets an unauthorized peer's `msg.From` be counted toward
  election or commit quorum, or that lets a **removed** replica rejoin
  consensus.
- Cryptographic defects in `pkg/seal`, `pkg/crypto/shamir` or the WAL and
  snapshot at-rest paths: nonce reuse, missing or forgeable AEAD binding, key
  material reachable after a purge, downgrade to an unauthenticated path.
- Anything that lets an attacker with write access to the persisted
  `SealedRootKey` change how the barrier uses its key: forging or stripping
  `StateMAC`, rewriting `Epoch` or `KnownEpochs` downward, or getting a
  rolled-back blob accepted past `MinEpoch`.
- Memory-safety or panic conditions reachable from network input, including
  unbounded allocation from a crafted length prefix.
- Transport authentication and authorization defects: certificate validation,
  revocation handling, cross-deployment message acceptance.
- Data loss or corruption from a crash at any point in the WAL or snapshot
  write path.

**Out of scope.** These are documented behaviours, not vulnerabilities. Please
read the linked material before reporting:

- **A host declared `WithoutEncryption()`, or one whose barrier is plaintext
  (`seal.NoneStrategy`), provides no at-rest confidentiality or integrity on
  the paths that declaration or barrier covers.** Snapshot artifacts in
  particular have no tamper check there: the length and xxhash64 they carry
  find accidental damage, not a deliberate change. A shard with an encrypting
  `WithShardBarriers` barrier of its own keeps its snapshots encrypted; under
  `WithoutEncryption` that needs a log store supplied through `WithLogDB`,
  since `NewHost` refuses per-shard barriers over the default write-ahead log
  without `WithBarrier` (`ErrShardBarriersPlaintextWAL`). Plaintext is never
  reached by omission: `NewHost` refuses a host that neither configures a
  barrier nor makes that declaration. See [docs/seal-barrier/architecture.md](docs/seal-barrier/architecture.md).
- **DEK confidentiality after a purge is GC-bounded, not enclave-bounded.**
  `PurgeEpochsBefore` revokes the capability to decrypt; it is not
  crypto-shredding, and neither the standard library nor `x/crypto` offers a
  key-wipe API for a constructed AEAD.
- **At-rest rollback of the WAL is not detected.** Someone who can write a
  replica's data directory can remove the WAL's trailing records together
  with the sync mark after them, and the result is byte-for-byte what a crash
  inside the writeback window leaves, so recovery truncates as it would for
  the crash. No in-file format can separate the two; that needs a trusted
  monotonic anchor outside the disk (a hardware counter, or peers). Raft's
  safety assumes stable storage, so treat write access to a data directory as
  compromise of that replica. Snapshots are different: every frame's context
  carries a terminal flag, so a truncated or extended snapshot fails
  authentication, and one truncated to nothing is refused. See
  [docs/seal-barrier/architecture.md](docs/seal-barrier/architecture.md); a
  report restating the WAL property adds nothing, but a path that exploits it
  WITHOUT write access to the data directory is welcome.
- **Frames can be spliced between two snapshot artifacts of the same
  identity.** A frame's context binds shard, replica, snapshot index, ordinal
  and terminal flag, but nothing unique to one artifact, so two artifacts
  sealed under the same key at the same identity (a rebuild re-save, or a local
  save and a receive at one index) can exchange frames. Doing so needs write
  access to the data directory and a retained copy of the other artifact, which
  is the same threat class as the WAL rollback above, and accepted with it.
- **CRC32-C in the WAL detects accidental corruption only.** It is not a
  tamper control; an adversary with disk access can recompute it. Tamper
  protection comes from the barrier's AEAD.
- **Shamir reconstruction performs no integrity check.** `shamir.CombineProtected`,
  `CombineProtectedWith` and `CombineBytes` all return whatever the shares
  produce. Shares carry no digest by design, because one would be an offline
  brute-force oracle. The caller must authenticate the reconstructed secret out
  of band.
- **Two live barriers loading the same sealed blob is an embedder error, not a
  barrier defect.** Every DEK input is a function of the blob, so both derive
  the same key with a zeroed invocation counter and an empty nonce tracker.
  The load-generation fence (`SealedRootKey.LoadGeneration`) makes the second
  loader *detectable* (it fails closed with `ErrBarrierSuperseded`), but it
  is checked at load and enforced at write, never polled, so it is not a lock.
  Exclusive ownership of the blob is the embedder's to guarantee. See
  [docs/seal-barrier/user.md](docs/seal-barrier/user.md).
- **Delegated (hardware) mode bypasses the barrier's own AEAD safeguards.**
  When a `SealingStrategy` returns a non-nil `BarrierEncryptor`, epoch DEK
  derivation, the ciphertext header, the nonce-reuse tracker and the invocation
  counter are all skipped by design, because the external encryptor owns its
  key and nonce management. `Rotate` and `PurgeEpochsBefore` return
  `ErrHardwareMode`; for a delegated `WithBarrier` barrier the host still
  attempts its rotations and logs each refusal at Error. A weakness in the injected encryptor is that encryptor's
  defect; report it to whichever project supplies it.
- **No signal handler is installed**, and SIGKILL is uncatchable in any case.
  Key material surviving a `kill -9` is expected.
- Anything requiring an attacker who already has code execution in the host
  process, or write access to the configuration the host reads at startup.
- Missing hardening in a *deliberately* unauthenticated mode the operator
  selected explicitly (`AllowZeroDeploymentID`, `WithoutTransport`).
- Vulnerabilities in dependencies, unless QuicRaft's use of them is what makes
  the defect reachable. Report those upstream; tell us if we need to bump.

## Security-relevant configuration

Several defaults are permissive for development and must be changed for
production. A deployment that leaves them is misconfigured rather than
vulnerable, but the distinction is not useful to an operator who has been
breached, so they are listed here:

- Set a non-zero `HostConfig.DeploymentID`. `HostConfig.AllowZeroDeploymentID`
  disables only the validation rule that rejects a zero value, and with it the
  cross-cluster isolation the ID provides.
- Configure `TransportConfig.MTLSConfig`. QuicRaft never falls back to TCP and
  never runs QUIC without TLS: the only TLS config it builds requires TLS 1.3,
  `RequireAndVerifyClientCert` and the `quicraft` ALPN, with a fixed list of
  key-exchange groups (the hybrid post-quantum X25519MLKEM768 and
  SecP256r1MLKEM768, then X25519, P-256 and P-384; SecP256r1MLKEM768, P-256
  and P-384 only in a `-tags fips` build). The list is chosen when the binary
  is built, not by runtime FIPS 140 mode: under that mode, which groups a
  standard build negotiates is decided by Go's `crypto/tls`. It refuses to start without an mTLS config
  (`ErrMTLSConfigRequired`). None of that is adjustable. What you control is
  which CAs go in the pool and which certificates you issue against them.
- Give every member its node identity (`Config.MemberIdentities` at bootstrap
  and as the operator anchor, `Host.RequestAddNodeWithIdentity` thereafter).
  An identity is the SHA-256 of the peer leaf's SubjectPublicKeyInfo, taken
  from the verified TLS handshake, and it is the ONLY thing a member is
  authorized by: a host with a transport refuses to admit a member without
  one, and a sender no configuration names is dropped. There is no address
  fallback and no switch.
- Issue one keypair per host. Two hosts sharing a leaf share an identity, and
  one identity cannot be committed for two replicas
  (`ErrDuplicateMemberIdentity`). Avoid wildcard or shared-SAN certificates for
  the same reason (`refuseInboundPromiscuousCert` catches the case where the
  peer's leaf also covers the local node's host).
- Configure a barrier. `seal.NoneStrategy` is not encryption.
- Set `BarrierConfig.StatePersister`. Without it the barrier cannot rotate
  (`ErrNoStatePersister`), the load-generation fence is inert, and the first
  unseal after a restart refuses to encrypt at all, because the loaded epoch's
  spent invocation budget is unknowable. This is the single configuration
  omission with the widest blast radius; see
  [docs/seal-barrier/user.md](docs/seal-barrier/user.md).
- Pin `BarrierConfig.Algorithm` to an explicit value. The default is derived
  from the local CPU, and the algorithm is both an HKDF domain separator and
  the cipher `Decrypt` selects by epoch, so data that outlives one host needs a
  cluster-wide choice.
- Set `BarrierConfig.RequireContextAAD` if you require positional AEAD
  binding; it fails at startup rather than at the first write.
- Set `BarrierConfig.MinEpoch` to the barrier's current epoch, read from a
  record an attacker who can write the data directories cannot roll back in the
  same step (kept apart from the sealed blob). Raise that record durably and
  only ever upward, never lower it: `CurrentEpoch` after `Initialize` of a
  fresh barrier is its first value, and after every rotation the value
  `Rotate` returns is the epoch to raise it to, but only from a `Rotate` whose
  starting epoch was established independently of the blob: by `Initialize`,
  or by an `Unseal` of the state in hand with no `SetSealedRootKey` since.
  The host reports the epoch of a rotation it starts (on `KeyRotationInterval`
  or at the invocation threshold) to no caller, so with `MinEpoch` leave
  `KeyRotationInterval` at 0 and call `Rotate` yourself often enough that the
  budget never reaches the threshold; a threshold rotation the host still
  starts leaves the record behind until your next `Rotate`.
  `SetSealedRootKey` on an unsealed barrier (a live reload) adopts the blob's
  epoch without verifying its `StateMAC`, which only `Unseal` checks, and any
  `Rotate` before the next `Seal`, the host's scheduled or threshold rotation
  included, rotates from that epoch and restamps the state with a valid MAC
  that a later `Unseal` accepts, so an edited epoch can push the floor past the
  genuine state, which the next restart then refuses. Never load a blob into
  an unsealed barrier: quiesce the shards it serves, `Seal` it, then
  `SetSealedRootKey` and `Unseal`, and resume the shards, or raise the record
  again, only once that `Unseal` succeeds; one that fails leaves the barrier
  sealed. Even so, that value is not a trusted
  floor: `Rotate` names the epoch after the one the barrier loaded and derives
  its key from the loaded sealed blob, so after a replayed blob at or above
  `MinEpoch` unseals, it can name an epoch whose key the node already used.
  Raising the record does not detect or undo a replay at or above the floor
  (tracked in #1659). `CurrentEpoch` after `Unseal` must not raise the record
  beyond what it already holds: a replayed blob at or above `MinEpoch`
  unseals, and the epoch it reports derives from that blob.
  Known limit: the `StatePersister` can be handed an epoch that unseal has not
  verified, so it must not raise the record from what it receives (tracked in
  #1659). Do not set it from an epoch that live WAL segments or retained
  snapshots reference: that lags the current epoch and accepts every replayed
  state at or above it. The sealed blob's metadata is authenticated, but a MAC
  cannot detect replay of an older authentic copy.
- Set `BarrierConfig.RequireFIPS` if you require the FIPS 140-3 module.
  `FIPSEnabled()` is environment-derived, so without this flag a binary built
  without the module fails open onto Argon2id and possibly ChaCha20-Poly1305.
- Leave `NonceTracking` unset (a nil `*bool` defaults to enabled) unless you
  have a specific reason. Tracking covers a bounded prefix of each epoch, not
  the whole of it.
- Treat snapshot exports as plaintext, and verify their cleanup yourself.
  `Host.ExportSnapshot` and `SnapshotOption.ExportPath` write the state machine
  in plaintext, and an `ExportPath` save whose snapshot record carries a
  non-zero epoch (a `NoneStrategy` barrier included) also leaves a named
  `.decrypt-*.tmp` scratch copy under the shard's snapshot directory, in the
  save's own staging directory, until it is removed. Removal of these leftovers
  is best effort: the sweep at shard start and the sweep after a successful
  export log a removal that fails and carry on (the export sweep also logs a
  directory it cannot list and removes nothing from it), so a shard that starts
  or an export that succeeds does not prove a plaintext copy is gone. Check
  that no `.decrypt-*.tmp`, `.snapshot-export-*.tmp` or
  `.snapshot-export-prev-*` entry remains, at any depth, before you relax
  access controls on, or back up, those directories ([threat
  model](docs/threat-model.md#threats), T3, lists which path leaves which
  file).
- After a crash or failure during an export, check the export directory before
  deleting anything. The export is published before the snapshot is recorded in
  the log store, so a snapshot request that returns an error can already have
  replaced the previous export and deleted its backup. An export moves the
  previous `snapshot.dat` and `snapshot.meta` into a `.snapshot-export-prev-*`
  backup directory before it publishes the new pair, so the only recoverable
  previous export can sit wholly or partly in that backup. Verify the published
  pair; if it is incomplete, move the previous pair back from the backup and
  verify it, and only then delete the backup. Do this before the next export
  into that directory, which deletes every `.snapshot-export-prev-*` it finds.
