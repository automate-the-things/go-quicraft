# Compatibility and upgrades: user guide

> **Status: NORMATIVE** · Scope: go-quicraft, all persisted and wire formats ·
> Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

How to move a cluster from one version to another, what each release changes,
and how to bootstrap a cluster under mandatory node identities. Why the rules
are what they are is in [architecture.md](architecture.md).

## Before upgrading

1. Read the breaking changes in every CHANGELOG entry between your version and
   the target, and the [notes by release](#upgrade-notes-by-release) below.
   Entries that are not released yet are in `changelog.d/`.
2. Pin the exact target version. Until `v1.1.0` is tagged, `@latest` skips the
   pre-releases and picks an older 0.x release. Do not pick the highest tag
   either: `v1.0.N-alpha` sorts above `v1.0.0-rc.N`. An alpha carries no
   upgrade guarantee, as a source or as a target.
3. Choose the route: [carry over, step through, or wipe and
   restore](#upgrade-path).
4. If the route wipes, a verified backup of every shard is required: step 1 of
   the [cold upgrade](#upgrade-path). If it does not and you want a restore
   point, take a snapshot of each shard with `Host.SyncRequestSnapshot` and
   export it with `Host.ExportSnapshot(ctx, shardID, w)` on the old version.
5. If you enforce certificate revocation in a mode that reads CRLs, load a
   complete CRL for every trusted issuer first. The builds after v1.0.0-rc.2
   refuse every peer whose issuer has none (`ErrNoCRLForIssuer`).
6. Rehearse on scratch storage: run the route once with the target version
   on copies of the directories, or on empty ones for a wipe.

## Upgrade path

Which data directories a new build reads is set by the
[format versioning rule](architecture.md#format-versioning). Nothing migrates a
directory that rule does not cover: it is wiped and re-synced.

- **Written by v1.0.0-rc.1 or an earlier build: always wipe.** This includes the
  upgrade from v1.0.0-rc.1 to v1.0.0-rc.2. The build does not enforce it:
  v1.0.0-rc.1 stamped the same format versions as v1.0.0-rc.2, so do not expect
  an error, and do not take a directory that opens as permission to keep it.
- **Written by v1.0.0-rc.2 or a later candidate: kept for one step.** Each
  candidate reads the directories of the candidate before it, and v1.1.0 those
  of the last candidate. To skip a candidate, step through each skipped one in
  turn, or wipe and restore.

A build before v1.0.0-rc.1 and a build of an unreleased commit can stamp the
same version on different bytes, so nothing refuses the skew between two of
them. Never mix them in one cluster.

A whole-cluster cold upgrade works at every boundary. Choose its route first,
before you stop writes or any node, because the route decides what step 1
must do:

- **Carry over**: the data directories were written by v1.0.0-rc.2 or a later
  candidate, and the target is the release right after it (the next
  candidate, or v1.1.0 from the last candidate). Every node keeps its data
  directories. This route can also be
  [rolled out one node at a time](#roll-out-one-node-at-a-time), without
  stopping the cluster.
- **Step through**: the directories were written by v1.0.0-rc.2 or a later
  candidate and the target skips a candidate. Take the carry-over route once
  for each candidate in turn, oldest first; every node keeps its data
  directories at each step.
- **Wipe and restore**: every other upgrade. That is any upgrade from data
  directories written by v1.0.0-rc.1 or an earlier build, any upgrade from or
  to an alpha, and an upgrade that skips a candidate without stepping through
  it. Every node is wiped and every shard is restored from a backup verified in
  step 1.

1. On the wipe-and-restore route, take a verified backup of every shard
   before any node stops. Stopping writes does not bring a lagging replica up
   to date, and a snapshot covers only what its replica has applied, so for
   each shard:
   1. Stop all writes to the cluster, and let the writers drain: every
      proposal they made has returned, acknowledged or failed.
   2. Establish the shard's committed index with a quorum-confirmed barrier:
      call `Host.ReadIndex(ctx, shardID)` with a `ctx` that carries a deadline
      (`context.WithTimeout`), wait for its result with
      `RequestState.Result()`, which returns when the request completes or
      that deadline passes, and `Release` the request state once you have
      the result. Use the result only when `Result` returns no error: its
      `Value` is then the read index, which the shard's leader confirms with a
      quorum of the shard before it answers; on an error (`ErrTimeout`, no
      leader) retry the barrier. That index is the committed index the backup
      must cover. Every source release has `RequestState.Result`. Do not read
      the index from `Host.LeaderID` and
      `Host.DiagRaftState(shardID).Committed`: both report the asking node's
      local state, and a partitioned former leader reports a lower commit index
      after a majority has acknowledged newer writes. Taken after the writers
      drained, the barrier covers every acknowledged write.
   3. Wait until the backup source, the replica you back up from, has applied
      through it: its `Host.ShardInfo(shardID).LastApplied`
      (`Host.GetShardInfo` before 0.24.0-alpha) is at or above the committed
      index.
   4. Take the backup from that replica: an application-level backup, or a
      snapshot (`Host.SyncRequestSnapshot`, whose returned index must be
      at or above the committed index) exported with `Host.ExportSnapshot`.
      `ExportSnapshot` exports the latest existing snapshot, which can omit
      acknowledged writes, so take the snapshot after the wait and export
      after it. From a build before 0.24.0-alpha only an application-level
      backup works: the target cannot read its artifacts.
   5. Verify the backup restores and covers the committed index: on scratch
      storage with the target version, run the whole restore sequence of
      step 5 below, from empty directories through the bootstrap of each
      replica to the import of the artifact, with the scratch replicas'
      `WALDir`, `NodeHostDir` and every `Config.DataDir` on scratch paths of
      their own, never a production path or one the source replica uses,
      then start the shard there and check its `ShardInfo.LastApplied` is at
      or above the committed index. An artifact that does not import on the
      target is no restore point.
   6. Record the backup's SHA-256 digest and store the backup where no node of
      the cluster mounts it: another machine, or a disk taken off the node.
      Before step 5, fetch it from there and compare its digest with the
      recorded one.

   Do not delete any directory until every shard has a backup verified this
   way and stored off the cluster. On the carry-over and step-through routes a
   restore point is optional (see [Before upgrading](#before-upgrading)).
2. Stop every node with `Host.Close`, and check it returned no error.
3. Replace the binary on every node with one built against the target version,
   the same version on every node.
4. Keep the data directories, and skip to step 6, on the carry-over route:
   the directories were written by v1.0.0-rc.2 or a later candidate and the
   target is the release right after the one that wrote them. The cutoff is
   the version that wrote the directories, not the target
   ([format versioning](architecture.md#format-versioning)). On the
   step-through route, run steps 2 to 6 once for each candidate in turn.
5. On the wipe-and-restore route, and only once step 1 has a verified backup
   of every shard stored off the cluster and checked against its digest, wipe
   every node and restore every shard.

   First, the sealed root key. It is wherever your own code stored it. If that
   is inside a directory you are about to wipe, copy it out. Keep it across the
   upgrade unless the release notes say to reseal.

   Then wipe. Delete the contents of the node's `WALDir` and `NodeHostDir`,
   including the `WALFORMAT` marker (segments left without it are refused with
   `ErrWALFormatMissing`). A shard with a `Config.DataDir` keeps its snapshots
   and on-disk state there instead, and the import refuses to lay a snapshot
   over a directory that already exists (`ImportSnapshotDirExistsError`), so a
   shard tree left in place under a `DataDir` fails the restore after the WAL is
   gone. A `DataDir` can be a shared storage root holding other applications'
   data, another cluster's files or the very backup being restored, so never
   empty a `DataDir` itself. By default, restore each shard that has a `DataDir`
   into a fresh, dedicated, empty `DataDir` path and start it with that path
   from then on. Only to restore in place, delete the one tree the shard owns
   under it, `<DataDir>/shard-<ShardID>`, once you have confirmed it holds
   nothing else. Check that `WALDir`, `NodeHostDir` and each shard's tree are
   empty, or absent.

   Then restore each shard from its verified backup: the application-level
   backup into a newly founded shard, or the verified artifact imported on
   every replica of the shard. A wiped node cannot import yet: `ImportSnapshot`
   looks the replica up in the LogDB before it reads the artifact, and on an
   empty store it returns `ErrShardNotFound`, with or without
   `WithImportDataDir`. So on each destination, one node at a time:
   1. `StartShard` the replica as that replica was first started: the replica ID
      it had on that node before the wipe and the same `Config`, above all the
      same `Config.DataDir` (or the fresh path chosen above), which fixes where
      the import lays out the snapshot. A founding voter starts with
      `join=false`, the shard's initial members and their member identities. A
      replica added later, and every observer or witness, starts with
      `join=true` and a `Config.MemberIdentities` that names another replica of
      the shard.
   2. `StopShard` it as soon as `StartShard` returns, before the next node is
      bootstrapped, so that no quorum of the shard runs and nothing commits
      before the import.
   3. `ImportSnapshot` the artifact with `WithImportDataDir` set to that
      `DataDir` (`""` if it has none). Pass no `WithImportMembership`: a new
      member list naming more than one replica is refused with
      `ErrImportMembershipUnsafe`, and the artifact already carries the
      membership.

   Import every replica of the shard before step 6 starts any of them.
   Background and the error cases are in
   [Back up and restore](../multi-group-host/user.md#back-up-and-restore).
6. Start every node. Wait on each until `ShardInfo.Health` is `healthy` and
   `LastApplied` has reached the index the shard had before the stop, then give
   the cluster traffic.

`waldb.Reencrypt` re-serialises every record for a barrier migration; it is not
a format migration tool.

### Roll out one node at a time

Only on the carry-over route: from a release of v1.0.0-rc.2 or later to the
release right after it. At every other boundary an old node and a new node must
not run together. The release notes below say when a feature needs more than a
rolling restart.

1. Check that the shards can lose one node: on every node `Host.HealthCheck()`
   reports `ok`, and every shard has a majority of voters without the node you
   stop next. A shard with one or two voters is unavailable while its node is
   down.
2. On one node, move leadership away with `Host.RequestLeaderTransfer` (optional;
   it shortens the pause) and stop it with `Host.Close`.
3. Replace its binary with the target version and start it on the same
   directories, address and certificate.
4. Wait until each of its shards is `healthy` in `ShardInfo.Health` and its
   `LastApplied` has caught up with the other replicas.
5. Repeat steps 1 to 4 for the next node, never two at once, until every member
   of every shard, observers and witnesses included, runs the target.

If the target moved the wire version, each shard goes on sending the old one
until all its members run the target. Its leader then commits the switch by
itself; there is nothing to call. `Host.SyncGetShardMembership` reports the
committed value in `Membership.WireVersion` (0 means it never switched). After
the switch a node on the older release cannot rejoin the shard. Finish the
rollout: do not leave it half done, and do not
[roll back](#downgrades).

Each build accepts two wire versions, its current and its previous: read them
with `proto.DefaultWireWindow()` or, on a running host, `Host.WireWindow()`.
In v1.0.0-rc.1, v1.0.0-rc.2 and the current code the two are the same. A peer
outside the window is refused at the transport and again at the Raft layer; the
refusal is a `*WireVersionMismatchError` naming both sides, matched by
`errors.Is(err, proto.ErrUnsupportedVersion)`, and is logged once per peer until
its versions change. Bring the peer to a release inside the window and it is
accepted again with no restart. Two releases more than one wire bump apart do
not interoperate.

## Upgrade notes by release

Read the CHANGELOG entries between your version and the target; this table
summarises them. "Carry over" before v1.0.0-rc.2 means that the release did not
change a format, not that a rolling upgrade is supported.

| Target | Data directories | What changes for an embedder |
|---|---|---|
| **Unreleased** | carry over from 1.0.0-rc.2. The first unseal writes the sealed root key in a new form (`HKDFV3`) when the strategy gives the barrier a software epoch key and the barrier has a `StatePersister`; 1.0.0-rc.2 refuses it with `ErrUnsupportedHKDFVersion`, so such a host cannot go back to 1.0.0-rc.2 once it has unsealed. Without a `StatePersister`, with a hardware strategy that encrypts for the barrier, for a sealed root key that records no algorithm, and for the marker of the strategy `none`, the sealed root key stays `HKDFV2`. In either form, 1.0.0-rc.2 does not open a root key that this build sealed with a passphrase. New WAL record type `0x0f` (log hold); 1.0.0-rc.2 refuses a log that holds one with `ErrUnknownPayloadType`, but no code path of the host writes one yet. New WAL record type `0x10` (relocation), which 1.0.0-rc.2 refuses the same way: once `RelocateReplica` has moved a replica, the host cannot go back to 1.0.0-rc.2. | **Before the upgrade:** load a complete CRL for every trusted issuer if you enforce revocation with CRLs. A peer whose issuer has none is refused (`ErrNoCRLForIssuer`); a CRL matches its CA by the exact DER bytes of the issuer name, so a re-encoded name does not match; delta, partitioned and indirect CRLs and CRLs with an unhandled critical extension are refused at load (`*CRLScopeExtensionError`, `*CRLCriticalExtensionError`). These three errors are internal: they show in logs and error text, and code outside the module cannot match them. If you set `MaxInMemLogSize` or `HostConfig.MaxTotalInMemLogSize`, shards now also take snapshots by stored bytes, including shards with `SnapshotEntries` disabled; set `SnapshotLogBytes = config.NoLimit` on a shard that must not. **At start:** a replica whose stored term is below its recorded snapshot's term, as an import on 1.0.0-rc.2 leaves it, whether started there or not, is started at the snapshot's term with its vote cleared, and one WARN names the old and new term; a replica not started on 1.0.0-rc.2 needs no step before or after the upgrade, and for a shard that ran there after an import, let every replica apply the shard's last entry before the stop; an unreadable or malformed `host.id` fails `NewHost` with `*HostInitError`. Opening the write-ahead log can write and sync one state record per replica, for a replica whose stored term or vote once went back. A replica whose log is compacted past its recorded snapshot, as a repair can leave it, fails `StartShard` with `logdb.ErrLogGapDetected`. **At run time:** `ImportSnapshot` refuses a snapshot term at or above `proto.MaxTerm - 2^20`, and a `WithImportMembership` list naming more than the importing replica or given to a replica whose log goes past the snapshot (`ErrImportMembershipUnsafe`), and an artifact whose committed wire version this build cannot read (`*ImportWireVersionError`, matching `proto.ErrUnsupportedVersion`): import it with a build that reads that version. `ExportSnapshot` returns `ErrSnapshotNotFound`, not `logdb.ErrNoSnapshot`, when the shard has no recorded snapshot; a snapshot request can return `ErrAborted` for a moment after a membership change, so retry it. `ExecuteOnLeader` returns `*EntryTooLargeError` when the request exceeds the leader's payload limit, not only the caller's; a 1.0.0-rc.2 caller does not know that answer and waits for a later term or the end of its context, so keep `MaxProposalPayloadSize` and `MaxEntrySize` equal on every host. `shamir.NewProtectedShare` and `NewProtectedShareWith` return `enclave.ErrSourceReadOnly`, not `*ProtectedMemoryError`, for a read-only value and leave it unwiped. The Prometheus collector removes a stopped shard's `quicraft_security_*` and per-message series, so an alert on one of them loses its data when the shard stops. A committed entry is bounded on apply by `proto.MaxEntrySize`, not by the local `Config.MaxEntrySize`; no TLS session is resumed between members, so every reconnect is a full handshake, and mixed builds connect in both directions with no step needed. A custom LogDB's `SaveState` must refuse a term that goes back or a changed vote in one term, store nothing of that batch, and return an error that has a `RefusedShard() uint64` method or unwraps to one that has it, and a custom LogDB must add the method `RelocateNode`. A replica whose recorded snapshot lies outside the directory its Config selects is refused at `StartShard` (`*SnapshotOutsideDataDirError`) until `Host.RelocateReplica` records the move. Code that copies a `SealedRootKey` field by field must copy `Parameters` too. A root key sealed with a passphrase records its costs in `Metadata`, which is longer than one byte; one that 1.0.0-rc.2 sealed records none and still needs a strategy with the costs it was sealed with, until it is sealed again; a strategy of the other derivation opens it only if it was sealed with the default costs. Costs above 4 GiB or 100 passes of Argon2id, or above 100 000 000 iterations of PBKDF2, are refused (`ErrKDFExcessiveParams`): a root key that 1.0.0-rc.2 sealed above them does not open, so seal it with lower costs before the upgrade. **Added:** `SealedRootKey.Parameters`, `SealedRootKey.PassphraseParameters`, `NewDeferredSoftwareStrategyFromParameters`, `Host.RelocateReplica`, `WithPeerVerifier` (nodes with the hook and nodes without it refuse each other, so a rolling restart cannot turn it on), `EventListener.OnPeerVerificationFailed`, `config.NoLimit`, `Config.SnapshotLogBytes` (half of a set `MaxInMemLogSize` by default; a shard with that limit may keep fewer entries than `CompactionOverhead`), `HostConfig.MaxSendQueueSize`, `ShardInfo.LogMemory`, `LogMemoryMetrics`, the optional store interfaces `logdb.LogMemoryReporter` and `logdb.LogHoldStore`, `WithNextWireWindow` for tests, `Host.CloseMemberConnections`, `NodeIdentityFromCertificate`. **Removed:** `TransportConfig.Enable0RTT`: delete the field, it had no effect. Go 1.27.5 and go-enclave v0.13.87-alpha. |
| **1.0.0-rc.2** | **wipe** directories of 1.0.0-rc.1 and every earlier build (see [Upgrade path](#upgrade-path)). Directories 1.0.0-rc.2 writes are the first the upgrade guarantee covers. | From here no disk layout changes in place: a layout change bumps that format's version and the next release reads the old one. `BarrierConfig.RequireFIPS` needs an active FIPS 140-3 module and fails with `ErrFIPSUnavailable` when only the `GOFIPS140` environment variable is set. On a running shard, recovery from a snapshot record without a file path fails when the directory at the recorded index is missing, instead of using the newest directory; the error is internal, and `errors.Is` with the public `ErrSnapshotNotFound` does not match it. An unreadable or malformed `host.id` fails `NewHost` with `*HostInitError`. `waldb.Repair` takes the directory lock and fails with `ErrDirLocked` beside a running host. `Barrier.Rotate` is refused with `ErrKnownEpochsExhausted` at its epoch limit. A frame with an unknown flag is refused. Added `RequestState.Wait`. |
| **1.0.0-rc.1** | **wipe** directories of every earlier build. | Every release from here that changes the wire layout bumps the wire version, and a peer outside the window is refused with `*WireVersionMismatchError`. With revocation enforced in a mode that reads CRLs, a peer whose issuer is not in the trusted bundle is refused (`ErrNoIssuerCertificate`). `QueryRaftLog` returns `ErrBarrierSealed` on a sealed shard. `StartShard` refuses a `Config.DataDir` other than the recorded one; `RemoveData` refuses a replica that is still stopping. `Host.HealthCheck` reports `not-ready` for a shard without a leader and names it in `HealthStatus.NotReadyShards`. Added `WithBoundConfigChangeIndex` and `ReencryptSnapshotFileSized`. go-enclave is v0.12.0-alpha. |
| **0.24.2-alpha** | carry over from 0.24.0-alpha | build fix only. `v0.24.1-alpha` was tagged but not published. |
| **0.24.0-alpha** | **wipe**, and replace every node's binary together: the `proto.Membership` fixed region grew 57 → 65 bytes in place, in the index-1 entry, config-change entries, snapshots and exported artifacts; the fixed portion of `ConfigChange` is 60 bytes; the WAL snapshot record moved `0x0c` → `0x0e`; the `MessageBatch` header grew 24 → 32 bytes. An artifact exported by an earlier build is refused or misread: do not import it. **Reseal** a root key sealed under HKDF version 1, with no state MAC or a version-1 one, or with no KDF version byte or strategy name. New files `host.lock` and `host.identity` in `NodeHostDir`, `LOCK` and `COMPACTED` in the WAL directory. | `pkg/crypto` is deleted (use `pkg/seal`); `shamir.Share`, `Split`, `Combine`, `CombineUnverified` and `IntegrityError` are removed (use `ProtectedShare`, `SplitProtected` or `SplitBytes`, `CombineProtected` or `CombineBytes`) and `VerifyShare` takes `*ProtectedShare`; `waldb.Options.MaxBatchSize` and `EventListener.OnCampaignSkipped` are removed; `Host.DiagPipelineState`, `DiagRaftState`, `DiagRemotes` and `DiagShardGates` return typed structs; `Config.MaxSessionsPerClient` is `MaxResponsesPerSession`; `SyncRequestDeleteNode` is `SyncRequestRemoveNode`; the `Get` prefix is dropped from the `Host` accessors (`GetLeaderID` is `LeaderID`, `GetNoOPSession` is `NoOPSession`, and so on). go-enclave is v0.10.0-alpha: `*enclave.Memory` is gone (use `enclave.ByteAccess`), `*enclave.Sealed`, `*enclave.Sealer` and `*enclave.Allocator` are the interfaces `enclave.Sealed`, `enclave.Sealer` and `enclave.Allocator`, and `Freeze` is the `enclave.Freezer` capability reached with `enclave.As`. Run-time breaks: a second opener of a data directory fails with `ErrDirLocked`, a start under another `DeploymentID` with `ErrHostIdentityMismatch`, and a replica whose session settings disagree with the shard's committed policy with `ErrSessionPolicyMismatch`. A third-party LogDB must persist `DataDir` in every bootstrap record; `logdb.Bootstrap.DataDirRecorded` and `waldb.ErrBootstrapDataDirProvenance` are removed. Added `Host.ReloadMTLS`. |
| **0.23.0-alpha** | carry over from 0.22.0-alpha; no format changed | go-enclave is v0.8.0-rc.2: `MemoryEnclave` is `Memory`, `SealedEnclave` is `Sealed`, `NewMemoryEnclave`, `NewMemoryEnclaveCopy` and `NewMemoryEnclaveSized` are `NewMemory`, `NewMemoryCopy` and `NewMemorySized`, and `OpenWith` is `OpenIn`. Every signature here that took or returned the old types names the new ones. |
| **0.22.0-alpha** | carry over from 0.21.0-rc.2; no format changed | Added `Host.PauseShard`, `Host.ResumeShard` and `ShardInfo.Paused`; client calls on a paused shard return `ErrShardPaused`. A forwarded read the leader cannot serve yet fails at once with `ErrReadIndexNotReady`. |
| **0.21.0-rc.2** | carry over from 0.21.0-rc.1; no format changed | Run-time break: while a shard's barrier is sealed, `Propose`, `ProposeWithSession`, the session calls, the membership changes, `ReadIndex`/`SyncRead`, `StaleRead`, `FollowerRead`, `StaleReadBuf`, `RequestSnapshot` and `ExecuteOnLeader` return `ErrBarrierSealed` up front, so a health, seal-status or unseal path that reads a shard under the sealed barrier must use `Host.IsSealed()`, `Host.HealthCheck()` and the unseal material instead. Added `Config.MaxClockDrift`. |
| **0.21.0-rc.1** | carry over from 0.20.0; no format changed | Run-time break: `ShardInfo.Replicas` on the leader now lists observers and witnesses as well as voters, each with a `ReplicaProgress.Role` (`ReplicaRoleVoter`, `ReplicaRoleObserver`, `ReplicaRoleWitness`). Code doing quorum or health arithmetic over it must filter on `Role`. `Host.ExecuteOnLeader` adds message types `LeaderExec` (28) and `LeaderExecResp` (29), which a 0.20.0 node does not know: replace every node before calling it. |
| **0.20.0** | carry over from 0.19.0; no format changed | go-enclave is v0.8.0-alpha: `MemoryEnclave.Open`, `OpenString` and `NewMemoryEnclaveFromString` are gone (read inside `WithBytes`; construct with `NewMemoryEnclave`), `EqualTo` returns `(bool, error)` and `SealedEnclave.Destroy` returns an error. `shamir.ProtectedShare.Value` is removed: read the value inside `WithValue`. `WithShardBarriers` now combines with `WithoutEncryption`, so `ErrAtRestEncryptionConflict` is only `WithoutEncryption` with `WithBarrier`; `StartShard` refuses a sealed per-shard barrier with `ErrBarrierSealed`. |
| **0.19.0** | carry over from 0.18.0 | no breaking change: `EventListener.OnLeaderReady` and `Host.ShardReadReady` are added |
| **0.18.0** | carry over from 0.17.0; no format changed | `DefaultMaxMessageReceiveMemory` is removed; the default receive budget is derived from the frame size (512 MiB at the defaults). Every failure delivered to a proposal, config change or session operation after it reached Raft now reports `MaybeApplied(err) == true`, wrapped in `*MaybeAppliedError`, so an unsessioned caller must not blindly retry it. Raft's compacted and unavailable errors are `logdb.ErrCompacted` and `logdb.ErrUnavailable`, with `logdb:` text. A second bind of a live listener's UDP address now fails with `EADDRINUSE`. |
| **0.17.0** | carry over from 0.16.0; no format changed | `seal.NewCredentials`, `crypto.NewCredentials`, `seal.NewSoftwareStrategy`, `NewSoftwareStrategyWithParams`, `NewSoftwareStrategyFIPS`, and `(*Barrier).Rotate`, `PurgeEpochsBefore`, `RootKey`, `RootKeyProtected` and `StampSealedStateMAC` take a leading `context.Context`; so do `Rotate` and `PurgeEpochsBefore` on the `quicraft.Barrier` interface, so a custom `Barrier` must add it. `seal.ProtectedCredentials` and `seal.NewProtectedCredentials` are removed: use `Credentials` and `NewCredentials`. go-enclave is v0.7.0-alpha: `NewSealed` and `SealedEnclave.Open`/`OpenWith` take a context, `Open` returns a frozen enclave (copy into your own sized enclave to write), and `MemoryEnclave.Destroy` returns an error (`DestroyErr` is gone). |
| **0.16.0** | carry over from 0.16.0-alpha (identical code) | release candidate; nothing beyond 0.16.0-alpha |
| **0.16.0-alpha** | carry over from 0.15.x; no format changed | No API removed. `ConcurrentStateMachine` and `DiskStateMachine` now see `Lookup` and `GetHash` concurrently with `Update`, as documented: synchronise them and hash whole batches in `GetHash`. `UnmarshalShareSet` returns `*ProtectedMemoryError` when the kernel refuses a lock. A replica's observer role follows committed membership, so a promoted observer becomes a voter without a restart. Added `ErrRemovedMemberIdentity`. |
| **0.15.0-alpha** | **wipe**: hard-state record moved `0x02` → `0x0d` (adds `VoteWindow`); `0x06` retired | `logdb.LogDB` gains `NodeRemoved`. `RemoveData` retires the replica ID for good; a replica that rejoins needs a new ID. Exported artifacts carry a trailer; artifacts from earlier builds are refused, so re-export them. |
| **0.14.1-alpha** | carry over from 0.14.0-alpha | fixes only |
| **0.14.0-alpha** | **wipe**: at-rest snapshot frame context grew 39 → 40 bytes in place, so 0.13.x encrypted snapshots no longer authenticate | `NewHost` requires `WithBarrier`, `WithShardBarriers` or `WithoutEncryption()` (`ErrAtRestEncryptionUnspecified`, `ErrAtRestEncryptionConflict`). A custom `Barrier` must implement `EncryptWithEpochPinnedContext`. |
| **0.13.1-alpha**, **0.13.2-alpha** | carry over from 0.13.0-alpha | test fix; dependency updates |
| **0.13.0-alpha** | **wipe**: WAL chunk header grew 11 → 15 bytes in place | Identities required at admission (see [Node identities](architecture.md#node-identities-are-mandatory)); `TransportConfig.RequireMemberIdentity` removed. Every inbound message bound to a replica the receiver can vouch for. `WithMaxFileSize` above 4 GiB − 1 is `ErrInvalidMaxFileSize`. `logdb.RecoveryResidual`, `logdb.RecoveryResidualReporter` and `waldb.DB.RecoveryResiduals` removed. `ProposeWithSession` serves one proposal per session at a time (`ErrSessionBusy`); a session at series 0 is `ErrInvalidSession`. |
| **0.12.0-alpha** | carry over | no breaking change |
| **0.11.0-alpha** | carry over | `pkg/enclave` deleted: use `go-enclave` (`enclave.MemoryEnclave`, `enclave.SealedEnclave`) directly. `seal.Credentials.Secret` is a `*enclave.SealedEnclave`. `shamir.MaxShareSetBytes` is a `var`, not a `const`. |
| **0.10.0-alpha** | carry over | no breaking change |
| **0.9.0-alpha** | carry over; a stored Shamir init result must be re-created | `ShareSplitter` and `ShareAccumulator` removed in favour of the protected forms; `ShamirInitResult.Shares` is `[]*shamir.ProtectedShare` and its JSON `"shares"` is an array of share objects. `seal.StorageBackend` gains `CompareAndDelete`. |
| **0.8.0-alpha** | carry over | no breaking change |
| **0.7.0-alpha** | carry over | A `cipher.AEAD` returned by `pkg/seal` reports `NonceSize() == 0` and generates its own nonce; this package's own frames are unaffected. |
| **0.6.x** | **wipe** from 0.5.x: WAL payload types renumbered (`0x07` → `0x0b`, `0x0a` → `0x0c`) | `HostConfig.MaxApplyRetries`, `engine.CircuitBreakerError` and `proto.Bootstrap` removed; the revocation checker's enforcement field renamed and inverted. |

The 0.13.0-alpha chunk-header change is the dangerous kind. A 0.12.x directory
opened by 0.13.0-alpha or later is **not refused**: the marker passes, every
chunk fails the new CRC, which reads as a torn first batch, and recovery
truncates the segment to zero and opens with an empty log and no hard state.
Term and vote regress, so a quorum member upgraded in place can vote twice in
one term. Do not upgrade such a node in place, and do not replace nodes one at
a time: the boundary is a wipe, so the whole cluster takes the
wipe-and-restore route of the [cold upgrade](#upgrade-path). Stop writes and
take a verified application-level backup of every shard on the old build, stored
off the cluster; stop every node; start the upgraded build on empty directories;
found each shard again with `Config.MemberIdentities`, mapping each replica ID to
the `Host.NodeIdentity()` value its node reports on the upgraded build; and
restore the application-level backup into it. A snapshot artifact exported by
such a build does not import.

### Releases before 0.6.0

All are wipe and re-sync; none has a migration.

| Boundary | Nature |
|---|---|
| 0.4.x → 0.5.x | Layouts grew in place: `proto.Entry` header 60 → 68 bytes (`OwnerID`), WAL entry record header 76 → 84, `proto.SessionPolicy` 24 → 32 (`MaxSessionsPerOwner`), `proto.Membership` fixed region 49 → 57, `waldb` minimum membership section 66 → 74. `proto.Snapshot` lost `Type`, `Imported`, `Witness` and gained `Compression`; `snapshot.meta` gained `DataLen` and `DataHash`; the state MAC moved to version 2 (migrates itself). `0.5.x` still used payload types `0x07`/`0x0a`, so it reads 0.4.x records without refusing them and misparses them; do not run 0.5.x against 0.4.x data. |
| 0.3.1 → 0.4.0 | Every format version pinned at 1. The `WALFORMAT` marker went 2 → 1, so a pre-0.4 WAL is refused with `*WALFormatVersionError`. `Membership` grew `RemovedIdentities`; `ConfigChange` stopped being length-discriminated; `Snapshot.Checksum` removed. |
| 0.3.0 → 0.3.1 | CI and test infrastructure only; formats unchanged. |
| 0.2.0 → 0.3.0 | Four on-disk formats changed. Symptoms: `ErrWALFormatMissing`, `ErrUnknownPayloadType`, and `ErrDecryptionFailed` on every read (at-rest AAD binding changed). |

Changes from 0.4.0 that compile but fail at run time on a jump from 0.3.x:

| Symptom | Meaning | Remedy |
|---|---|---|
| `ErrSealedStateUnauthenticated` on first unseal | the sealed root key predates the state MAC, or carries a version-1 tag. A wrong `DeploymentID` or a damaged blob gives the same error: [rule those out first](../seal-barrier/user.md#troubleshooting) | for an old blob, wipe and restore the whole cluster by the [cold upgrade](#upgrade-path), initializing a fresh barrier on every node's empty storage |
| `ErrSessionsUnsupportedOnDisk` | client sessions on an `sm.DiskStateMachine` shard; the session table lives only in the snapshot stream, which an on-disk state machine never recovers from on restart | use no-op sessions (`Host.NoOPSession`) and idempotent operations |
| `ErrKDFNotFIPSApproved` on unseal | an Argon2id-wrapped blob under FIPS mode | unseal once with FIPS off, re-seal with `NewSoftwareStrategyFIPS` (PBKDF2-SHA256) |

## Downgrades

Not supported at any boundary before v1.1.0. A downgrade is a wipe and a restore
from a backup taken on the older version. An older binary fails closed on a
format version or a payload-type byte it does not know, but between builds that
changed a layout in place it accepts the version and misreads the bytes.

To take one node back before a rollout is finished, and before the shard's wire
version switched, do not open its directories with the older binary:
[replace its replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)
on a node that runs the older release.

## From v1.1.0

From the first stable release a MINOR release never breaks the API, reads the
data of the MINOR before it and can be rolled out one node at a time, and going
back one MINOR is supported until the shard's wire version switches. The full
policy is in [architecture.md](architecture.md#from-v110).

## Bootstrapping and growing a cluster

Every host with a transport needs a node identity for every member
([why](architecture.md#node-identities-are-mandatory)).

1. **Collect** `Host.NodeIdentity()` on each node, with its replica ID. It is a
   hash of a public key and safe to log and store. It cannot be learned from
   the peer's own connection; the operator or provisioning system supplies it.
2. **Found** with an identical `Config.MemberIdentities` on every founding
   member. The bootstrap entry at index 1 is built from it, and founders that
   disagree produce divergent entries Log Matching never reconciles.
3. **Grow** with the identity:

   ```go
   err := leader.SyncRequestAddNodeWithIdentity(ctx, shardID, replicaID,
       addr, identity, membership.ConfigChangeID)
   ```

   Start the new replica with `join=true` and a `Config.MemberIdentities`
   naming at least the current leader, or every member if leadership may move
   before the join completes. Use `RequestAddObserverWithIdentity` and
   `RequestAddWitnessWithIdentity` for the other roles, and take a fresh
   `ConfigChangeID` from `SyncGetShardMembership` before each call.
4. **Verify** with `SyncGetShardMembership`, and alert on the unauthorized-drop
   counter with reason `identity_mismatch`: a committed identity that does not
   match the peer's keypair is a stale identity or a forgery, never routine.

Give every host its own keypair. A wildcard or shared-SAN certificate across
distinct hosts stops connecting, and two hosts sharing a keypair share an
identity, which membership refuses to commit twice.

## Session policy when membership carries none

When the committed membership carries no session policy, each replica applies
its own `Config`. Set `SessionExpiryEntries`, `MaxTotalSessions`,
`MaxResponsesPerSession` and `MaxSessionsPerOwner` identically on every replica
in that case; nothing enforces it, and disagreement diverges the state machine
silently.

## Troubleshooting

When one of these errors follows an upgrade across a boundary the
[notes by release](#upgrade-notes-by-release) mark as a wipe, the remedy is
the whole-cluster wipe and restore of the [cold upgrade](#upgrade-path), never
a replacement one node at a time. The remedies below are for a single node
whose storage is damaged or was written elsewhere.

| Symptom at start | Cause | Remedy |
|---|---|---|
| `ErrWALFormatMissing` | segments from a build older than the marker, or a marker deleted while segments were kept | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrWALFormatUnsupportedVersion` | the directory was written by a build with another WAL format | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrWALFormatMalformed` | the `WALFORMAT` marker is damaged | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrUnknownPayloadType` | an encrypted WAL opened with no barrier, or records from an older layout | open with the barrier; otherwise [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrKDFUnsupportedVersion` on unseal | the passphrase-sealed root key carries no KDF version byte in its metadata, or one naming no known KDF; or the binary was built with `-tags fips` and the key was sealed under Argon2id | for an Argon2id key in a `-tags fips` build, unseal once with a non-FIPS build and re-seal with `NewSoftwareStrategyFIPS`; otherwise restore the genuine sealed root key; if it is lost, [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrStrategyMismatch` on unseal | the passphrase-sealed root key's `Strategy` field is empty or names another strategy | configure the strategy that sealed it, or restore the genuine sealed root key; if it is lost, [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrUnsupportedHKDFVersion` | the sealed root key names an HKDF version this build does not use: 1 is retired, 0 was never written, and a higher one was written by a newer build | for a higher version, run the newer build: a directory it has opened does not go back. Otherwise restore the genuine sealed root key; if it is lost, or an older build wrote it, [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrInvalidSealedParameters` | the sealed root key's record of algorithms was removed, added or changed, or the code that copies the sealed root key leaves `Parameters` out; or the record of the costs in `Metadata` is damaged | copy every field, `Parameters` included; otherwise restore the genuine sealed root key |
| `ErrDecryptionFailed` on unseal | the passphrase is wrong, or the sealed root key was changed; or v1.0.0-rc.2 sealed it with other costs than the strategy has | check the passphrase; for a root key of v1.0.0-rc.2 configure the costs it was sealed with |
| `*UnsupportedParameterError` | the sealed root key names an algorithm this build does not have; `Kind` and `Name` say which | run a build that has it; if no build does, restore the genuine sealed root key |
| `*AlgorithmMismatchError` | `BarrierConfig.Algorithm` is set and differs from the algorithm the sealed root key records | leave `BarrierConfig.Algorithm` unset, which adopts the recorded algorithm, or set it to the recorded value |
| `waldb.ErrTruncatedSnapshotRecord`, `waldb.ErrUnsupportedMembershipVersion` | a WAL snapshot record is damaged, or was written in another membership layout | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrTruncatedBootstrapRecord` | a WAL bootstrap record ends at the address map without the `DataDir` field | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrDirLocked` | another host or a `waldb.Repair`, in this process or another, holds `host.lock` in `NodeHostDir` or `LOCK` in the WAL directory | stop the other opener; give each host its own directories |
| `ErrHostIdentityMismatch` | `NodeHostDir/host.identity` records another `DeploymentID` | start with the recorded `DeploymentID`, or, if the directory belongs to another cluster, [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `waldb.ErrCompactionFloorsMalformed` | the WAL directory's `COMPACTED` file is damaged | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `*HostInitError` naming `host_id` | `NodeHostDir/host.id` cannot be read or is malformed | restore the file, or, if it is lost, [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrImportMembershipUnsafe` on import | `WithImportMembership` names more than the importing replica, or the replica's log goes past the snapshot | import with the artifact's own membership, or follow the [quorum-loss runbook](../multi-group-host/engineering.md#runbook-recovering-a-shard-that-has-lost-quorum) |
| `*WireVersionMismatchError` in the log | the peer it names runs a release outside this host's wire window | bring that node to a release inside the window |
| peers refused with `ErrNoCRLForIssuer` | revocation is enforced and no loaded CRL is signed by the peer's issuer | load a complete CRL for every trusted issuer |
| `ErrSessionPolicyMismatch` (from `StartShard`, or `OnShardFailed` on a joiner) | the replica's session settings disagree with the policy its shard committed | start the replica with the shard's values |
| `*SnapshotArtifactError` on import | the artifact has no trailer, was damaged, or was written in an artifact version this build does not read | export it again with a build of 0.24.0-alpha or later that can still open the shard's data; from an older build, restore an application-level backup |
| every message from a member dropped as `missing_identity` | the data was written by a build that did not require identities, or by a host without a transport | wipe and re-sync from a cluster founded with `Config.MemberIdentities` |
