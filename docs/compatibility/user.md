# Compatibility and upgrades: user guide

> **Status: NORMATIVE** · Scope: go-quicraft, all persisted and wire formats ·
> Last verified: 2026-10-21
> Conflicts with this document are defects. Fix them here first.

How to move a cluster from one version to another, what each release changes,
and how to bootstrap a cluster under mandatory node identities. Why the rules
are what they are is in [architecture.md](architecture.md).

## Before upgrading

- Read the `BREAKING` section of every CHANGELOG entry between your version and
  the target, and the [notes by release](#upgrade-notes-by-release) below.
- If the upgrade does not wipe, and you want a restore point, export a
  snapshot per shard (`Host.ExportSnapshot(ctx, shardID, w)`) while still on
  the old version. If it wipes, a verified backup of every shard is required,
  not optional: see step 1 of the [cold upgrade](#upgrade-path).
  `ImportSnapshot` on a fresh disaster-recovery host requires
  `WithImportDataDir`; see
  [Back up and restore](../multi-group-host/user.md#back-up-and-restore).
  Artifacts must carry the trailer, so export with a build that writes one.
- Start the target version against an empty data directory in staging first. A
  format break shows up at open time.
- Rebuild every consuming repository from the same commit: a repository built
  against the old layout writes bytes this build cannot parse while stamping
  the same version.

## Upgrade path

Which data directories a new build opens is set by the
[format versioning rule](architecture.md#format-versioning); beyond it there is
no upgrade path but wipe and re-sync. Nothing in the codebase migrates an old
data directory, and legacy formats fail closed.

Data directories written by v1.0.0-rc.1 or any earlier build are wiped and
re-synced. This is the one exception to the retention guarantee, and it
includes the upgrade from v1.0.0-rc.1 to v1.0.0-rc.2: v1.0.0-rc.2 does not open
directories written by v1.0.0-rc.1.

Directories written by v1.0.0-rc.2 are the earliest the retention guarantee
covers. From v1.0.0-rc.3 on, each candidate opens the data directories written
by the candidate before it, so an upgrade from a previous candidate that is
v1.0.0-rc.2 or later keeps its data directories. v1.0.0 opens the directories
of the last candidate in the same way. A candidate that changes a disk layout
bumps that format's version and reads the old one; no disk layout is changed
in place from v1.0.0-rc.2. The guarantee covers one step: to skip a
candidate, step through each skipped candidate in turn, or take the
wipe-and-restore route (both below).

Before v1.0.0-rc.1 the wire format was exact-match: two binaries built from
different commits before it, or from different unreleased commits, may be
mutually unreadable while both stamp the same version, so nothing refuses the
skew for you. A rolling upgrade between
such builds is not supported: a new node and an old node never exchange
traffic, so a node that starts on the new build cannot re-sync from peers
still on the old one.

A whole-cluster cold upgrade works at every boundary. Choose its route first,
before you stop writes or any node, because the route decides what step 1
must do:

- **Carry over**: the data directories were written by v1.0.0-rc.2 or a later
  candidate, and the target is the release right after it (the next
  candidate, or v1.0.0 from the last candidate). Every node keeps its data
  directories.
- **Step through**: the directories were written by v1.0.0-rc.2 or a later
  candidate and the target skips a candidate. Take the carry-over route once
  for each candidate in turn, oldest first; every node keeps its data
  directories at each step.
- **Wipe and restore**: every other upgrade. That is any upgrade from data
  directories written by v1.0.0-rc.1 or an earlier build (every upgrade from
  v1.0.0-rc.1 to v1.0.0-rc.2 included), and an upgrade that skips a candidate
  without stepping through it (skip and restore). Every node is wiped and
  every shard is restored from a backup verified in step 1.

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
      must cover. This works on the source binary of every route, v1.0.0-rc.1
      included, which has no `RequestState.Wait`. Do not read it
      from `Host.LeaderID` and `Host.DiagRaftState(shardID).Committed`: both
      report the asking node's local state, and a partitioned former leader
      reports a lower commit index after a majority has acknowledged newer
      writes. Taken after the writers drained, the barrier covers every
      acknowledged write.
   3. Wait until the backup source, the replica you back up from, has applied
      through it: its `Host.ShardInfo(shardID).LastApplied` is at or above
      the committed index.
   4. Take the backup from that replica: an application-level backup, or a
      snapshot (`Host.SyncRequestSnapshot`, whose returned index must be at
      or above the committed index) exported with `Host.ExportSnapshot`.
      `ExportSnapshot` exports the latest existing snapshot, which can omit
      acknowledged writes, so take the snapshot after the wait and export
      after it.
   5. Verify the backup restores and covers the committed index: on scratch
      storage with the target version, run the whole restore sequence of
      step 5 below, from empty directories through the bootstrap of each
      replica to the import of the artifact, with the scratch replicas'
      `WALDir`, `NodeHostDir` and every `Config.DataDir` on scratch paths of
      their own, never a production path or one the source replica uses
      (see also
      [Back up and restore](../multi-group-host/user.md#back-up-and-restore)),
      then start the shard there and check its `ShardInfo.LastApplied` is at
      or above the committed index. The target refuses an artifact with an older
      artifact layout, so an artifact that does not import on the target is
      no restore point.

   6. Store the backup where no node of the cluster mounts it: another
      machine, or a disk taken off the node. Before step 5, fetch it from
      there and compare its SHA-256 digest with the one taken when it was
      verified.

   Do not delete any directory until every shard has a backup verified this
   way and stored off the cluster. On the carry-over
   and step-through routes a restore point is optional (see
   [Before upgrading](#before-upgrading)).
2. Stop every node.
3. Replace the binary on every node, and rebuild every consuming repository,
   from one commit.
4. Keep the data directories, and skip to step 6, on the carry-over route:
   the directories were written by v1.0.0-rc.2 or a later candidate and the
   target is the release right after the one that wrote them. The cutoff is
   the version that wrote the directories, not the target: a candidate reads
   the directories its predecessor wrote, whether or not a disk layout
   changed, only when that predecessor is v1.0.0-rc.2 or later, and the
   release gate refuses a candidate that does not
   ([format versioning](architecture.md#format-versioning); see also the
   [notes by release](#upgrade-notes-by-release)). Directories written by
   v1.0.0-rc.1 or an earlier build are never opened, so the upgrade to
   v1.0.0-rc.2 from v1.0.0-rc.1 is a wipe and restore. On the step-through
   route, run steps 2 to 6 once for each candidate in turn.
5. On the wipe-and-restore route, and only once step 1 has a verified backup
   of every shard stored off the cluster and checked against its digest,
   wipe every node: delete its
   `WALDir` and `NodeHostDir` contents, including the `WALFORMAT` marker
   (segments left without it are refused with `ErrWALFormatMissing`).
   `Config.DataDir` can put a shard's snapshots and on-disk state anywhere,
   and the import refuses to lay a snapshot over a directory that already
   exists (`ImportSnapshotDirExistsError`), so a shard tree left in place
   under a `DataDir` fails the restore after the WAL is gone. A `DataDir` can
   be a shared storage root holding other applications' data, another
   cluster's files or the very backup being restored, so never empty a
   `DataDir` itself. By default, restore each shard that has a `DataDir`
   into a fresh, dedicated, empty `DataDir` path and start it with that path
   from then on. Only to restore in place, delete the one tree the shard owns
   under it, `<DataDir>/shard-<ShardID>` (its snapshots and on-disk
   state-machine store), once you have confirmed it holds nothing else.
   Check `WALDir`, `NodeHostDir` and each shard's tree are empty, or absent,
   before the restore. Keep the
   sealed root key unless the release notes list an encryption break. Then
   restore each shard from the backup verified in step 1: the
   application-level backup, or the verified artifact imported on every
   replica of the shard. A wiped node cannot import yet: `ImportSnapshot`
   looks the replica up in the LogDB before it reads the artifact, and on an
   empty store it returns `ErrShardNotFound`, with or without
   `WithImportDataDir`. So on each destination, first bootstrap the replica:
   1. `StartShard` it as the shard was first started: the replica ID it had
      on that node before the wipe, the shard's initial members and member
      identities, and the same `Config`, above all the same `Config.DataDir`
      (or the fresh path chosen above, used from now on), which fixes where
      the import lays out the snapshot.
   2. `StopShard` it as soon as `StartShard` returns, before the next node is
      bootstrapped. Bootstrap one node at a time so no quorum of the shard
      runs and nothing commits before the import.
   3. Import the artifact, passing `WithImportDataDir` with that `DataDir`
      (`""` if it has none), as described in
      [Back up and restore](../multi-group-host/user.md#back-up-and-restore).

   No peer remembers a replica's old ID or state here: the whole cluster is
   empty, and the import sets the state on every replica of the shard.

   Run this sequence on scratch storage first, as step 1 requires, and wipe
   production only once it restores there.
6. Start every node, and wait for `ShardInfo.Health` to leave `recovering` and
   `LastApplied` to catch up before the cluster takes traffic.

`waldb.Reencrypt` re-serialises every record for a barrier migration; it is not
a format migration tool.

The rolling wire upgrade is the acknowledged policy in
[architecture.md, From v1.0.0](architecture.md#from-v100); this page does not
restate it. It applies only where the data directories carry over: from a
release of v1.0.0-rc.2 or later to the release right after it (the
carry-over route above). The upgrade from v1.0.0-rc.1 to v1.0.0-rc.2, and
every upgrade from an earlier build, is a whole-cluster wipe and restore,
never a rolling upgrade: v1.0.0-rc.2 does not open the old directories, so a
node restarted on it cannot rejoin with its data. On a carry-over boundary, a
release that moves the wire version can be rolled out one node at a time from
the release before it. Until every member of a
shard runs the new release the shard keeps sending the old version; once
they all do, the shard's leader commits the switch on its own and
`Membership.WireVersion` reports the new value. Nothing needs to be called.
After the switch a node on the older release cannot rejoin that shard, so
finish the rollout rather than rolling back.

Each build accepts two wire versions, its current and its previous: read them
with `proto.DefaultWireWindow()` or, on a running host, `Host.WireWindow()`.
A peer outside that window is refused at the transport and again at the Raft
layer, where its messages never reach elections or replication; the refusal
is a `*WireVersionMismatchError` naming both sides, matched by
`errors.Is(err, proto.ErrUnsupportedVersion)`, and is logged once per peer
until its versions change. Bring the peer to a release inside the window and
it is accepted again with no restart. From v1.0.0-rc.1, every release that
changes the wire layout bumps the wire version, so two releases more than one
wire bump apart do not interoperate.

## Upgrade notes by release

Read the CHANGELOG `BREAKING` sections between your version and the target;
this table summarises them.

| Target | Data directories | What changes for an embedder |
|---|---|---|
| **Unreleased** | **wipe**, and replace every node's binary together (#456): `proto.Membership` fixed region grew 57 → 65 bytes in place (`WireVersion`), in the index-1 entry, config-change entries, snapshots and exported artifacts; `ConfigChange` gained `WireVersion` (fixed portion 60 bytes); the WAL snapshot record moved `0x0c` → `0x0e` (`0x0c` retired, replay fails with `ErrUnknownPayloadType`); `MessageBatch` header grew 24 → 32 bytes (`MaxBinVer`). An artifact exported by an earlier build is refused or misread: do not import it. New files `host.lock` and `host.identity` in `NodeHostDir` (#446), `LOCK` and `COMPACTED` in the WAL directory (#446, #452). | API freeze (#445): `pkg/crypto` is deleted (use `pkg/seal`); `shamir.Share`, `Split`, `Combine`, `CombineUnverified` and `IntegrityError` are removed (use `ProtectedShare`, `SplitProtected` or `SplitBytes`, `CombineProtected` or `CombineBytes`) and `VerifyShare` takes `*ProtectedShare`; `waldb.Options.MaxBatchSize` and `EventListener.OnCampaignSkipped` are removed; `Host.DiagPipelineState`, `DiagRaftState`, `DiagRemotes` and `DiagShardGates` return typed structs; `Config.MaxSessionsPerClient` is `MaxResponsesPerSession`; `SyncRequestDeleteNode` is `SyncRequestRemoveNode`; the `Get` prefix is dropped from the `Host` accessors (`GetLeaderID` is `LeaderID`, `GetNoOPSession` is `NoOPSession`, and so on). go-enclave is v0.9.0-alpha (#396): `*enclave.Memory` is gone (use `enclave.ByteAccess`), `*enclave.Sealed`, `*enclave.Sealer` and `*enclave.Allocator` are the interfaces `enclave.Sealed`, `enclave.Sealer` and `enclave.Allocator`, and `Freeze` is the `enclave.Freezer` capability reached with `enclave.As`. Run-time breaks: a second opener of a data directory fails with `ErrDirLocked`, and a start under another `DeploymentID` with `ErrHostIdentityMismatch` (#446); a replica whose session settings disagree with the shard's committed policy is refused with `ErrSessionPolicyMismatch` (#451). A passphrase-sealed root key with no KDF version byte in its metadata, or an unknown one, is refused with `ErrKDFUnsupportedVersion` instead of unsealing under the strategy's own KDF, and one with an empty `Strategy` field with `ErrStrategyMismatch`: wipe and reseal (#469, #473). A WAL bootstrap record without the `DataDir` field is refused with `ErrTruncatedBootstrapRecord`: wipe and re-sync (#473). `logdb.Bootstrap.DataDirRecorded` and `waldb.ErrBootstrapDataDirProvenance` are removed, and a third-party LogDB backend must persist `DataDir` in every bootstrap record (#482). Added `Host.ReloadMTLS` (#453) and the `UpdateWireVersion` config change (type 5, #456). |
| **1.0.0-rc.2** | **wipe**: v1.0.0-rc.2 does not open data directories written by v1.0.0-rc.1 or any earlier build; they are wiped and re-synced. Directories v1.0.0-rc.2 writes are the first the upgrade guarantee covers: each later candidate, and v1.0.0, opens the data directories of the candidate before it (see [Upgrade path](#upgrade-path)). | From v1.0.0-rc.2 no disk layout changes in place; a layout change bumps that format's version with a decoder for the old one. |
| **1.0.0-rc.1** | **wipe**: data directories from any earlier build are wiped and re-synced, not carried over. | The wire and disk formats are cut once at this candidate; from it, every release that changes the wire layout bumps the wire version. |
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
take a verified backup of every shard on the old build, stored off the
cluster; stop every node; start the upgraded build on empty directories; and
import the backup. A shard founded without member identities has none in its
artifact, so import it with `WithImportMemberIdentities`, mapping each replica
ID to the `Host.NodeIdentity()` value its node reports on the upgraded build.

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
| `ErrSealedStateUnauthenticated` on first unseal | the sealed root key predates the state MAC, or carries a version-1 tag | wipe and restore the whole cluster by the [cold upgrade](#upgrade-path), initializing a fresh barrier on every node's empty storage |
| `ErrSessionsUnsupportedOnDisk` | client sessions on an `sm.DiskStateMachine` shard; the session table lives only in the snapshot stream, which an on-disk state machine never recovers from on restart | use no-op sessions (`Host.NoOPSession`) and idempotent operations |
| `ErrKDFNotFIPSApproved` on unseal | an Argon2id-wrapped blob under FIPS mode | unseal once with FIPS off, re-seal with `NewSoftwareStrategyFIPS` (PBKDF2-SHA256) |

## Downgrades

Not supported at any boundary. A downgrade is a wipe and a restore from a backup
taken on the older version. An older binary reads a current `snapshot.meta` as
corrupt and fails closed on a payload-type byte it does not know; anything else
it accepts by version and then misreads.

## From v1.0.0

Everything above describes the pre-release policy, under the
[format versioning rule](architecture.md#format-versioning). The policy from
the first stable release, with the answer to each open question, is in
[architecture.md](architecture.md#from-v100). It is acknowledged
(#404); until v1.0.0 ships, plan an upgrade as described above.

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
`MaxResponsesPerSession` and `MaxSessionsPerOwner` identically on every replica in that case; nothing
enforces it, and disagreement diverges the state machine silently.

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
| `ErrUnknownPayloadType` | an encrypted WAL opened with no barrier, or records from an older layout | open with the barrier; otherwise [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrKDFUnsupportedVersion` on unseal | the passphrase-sealed root key carries no KDF version byte in its metadata, or one naming no known KDF | wipe and reseal |
| `ErrStrategyMismatch` on unseal | the passphrase-sealed root key's `Strategy` field is empty or names another strategy | wipe and reseal |
| `ErrTruncatedBootstrapRecord` | a WAL bootstrap record ends at the address map without the `DataDir` field | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrDirLocked` | another host, in this process or another, holds `host.lock` in `NodeHostDir` or `LOCK` in the WAL directory | stop the other opener; give each host its own directories |
| `ErrHostIdentityMismatch` | `NodeHostDir/host.identity` records another `DeploymentID` | start with the recorded `DeploymentID`, or, if the directory belongs to another cluster, [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `waldb.ErrCompactionFloorsMalformed` | the WAL directory's `COMPACTED` file is damaged | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrSessionPolicyMismatch` (from `StartShard`, or `OnShardFailed` on a joiner) | the replica's session settings disagree with the policy its shard committed | start the replica with the shard's values |
| `*SnapshotArtifactError` on import | the artifact has no trailer, or was damaged | export it again with a current build |
| every message from a member dropped as `missing_identity` | the data was written by a build that did not require identities, or by a host without a transport | wipe and re-sync from a cluster founded with `Config.MemberIdentities` |
