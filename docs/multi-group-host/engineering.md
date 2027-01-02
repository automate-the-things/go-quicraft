# Multi-Group Host — Engineering Contract

> **Status: NORMATIVE** · Scope: go-quicraft `pkg` — host lifecycle, startup,
> crash recovery, shutdown, and the performance contract · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.
> Go blocks are excerpts: abridged from the source they describe, they do not
> compile on their own.

Import path: `github.com/jeremyhahn/go-quicraft/pkg`

The exported surface is in [api.md](api.md); design rationale and the scope
fence are in [architecture.md](architecture.md). This document is the lifecycle
contract (startup, shard initialization, crash recovery, shutdown, the
quorum-loss runbook) followed by the performance properties a change must not
regress. Each sequence is traced from the code.

Wire and on-disk formats are pinned until the first stable release and change in
place; the upgrade path across a format change is to wipe and re-sync. See
[Compatibility and Upgrades](../compatibility/architecture.md).

## Source files

| File | Responsibility |
|---|---|
| `pkg/host.go` | `NewHost`, `StartShard`, `Close`, `recoverLogReader` |
| `pkg/messagehandler.go` | inbound message and snapshot handling |
| `pkg/internal/engine/engine.go` | engine `Start`, `Stop`, `LoadNode`, `UnloadNode` |
| `pkg/internal/engine/step.go` | step worker loop, tick, `processReady` |
| `pkg/internal/engine/commit.go` | commit worker loop, `drainAndProcess` |
| `pkg/internal/engine/apply.go` | apply dispatcher, per-shard goroutines |
| `pkg/internal/engine/snapshot_pool.go` | snapshot save, recover, log compaction |
| `pkg/internal/engine/node.go` | `Node`, stop and write-lease lifecycle |
| `pkg/internal/rsm/statemachine.go` | the RSM adapter: `Open`, `Apply`, `RecoverFromSnapshot` |
| `pkg/logdb/waldb/db.go` | WAL open, shard recovery, segment replay |

## Host startup

`NewHost(cfg, opts...)` does all initialization synchronously. When it returns,
the engine workers are running and the transport is listening. No shards are
loaded until `StartShard`.

```
NewHost(cfg, opts...)
  |
  |  0. Refuse an unstated or conflicting at-rest encryption choice
  |     (ErrAtRestEncryptionUnspecified, ErrAtRestEncryptionConflict),
  |     before anything touches the disk
  |  1. cfg.SetDefaults(); cfg.Validate()
  |     - empty WALDir, NodeHostDir, RaftAddress, ListenAddress rejected
  |     - DeploymentID 0 rejected unless AllowZeroDeploymentID
  |     - MTLSConfig required unless the transport is disabled
  |  2. Logger: WithLogger, or built from cfg.LogConfig
  |  3. Create NodeHostDir and WALDir (0750) and fsync the created chain;
  |     lock NodeHostDir (host.lock, ErrDirLocked) and check or record
  |     host.identity (ErrHostIdentityMismatch on a DeploymentID change).
  |     Every later failure closes the WAL it opened and releases the lock
  |  4. Refuse a plaintext log under a stated encryption choice
  |     (ErrShardBarriersPlaintextWAL, ErrBarrierPlaintextLogDB); a
  |     host_routed LogDB passes under WithoutEncryption, or when its
  |     host-wide route writes through the WithBarrier barrier
  |  5. Open LogDB
  |     - default: waldb.Open(WALDir, ...), with the host-wide barrier and
  |       the disk monitor wired in; it locks WALDir (LOCK) until Close
  |     - WithLogDB(l) or WithMemoryLogDB()
  |  6. Host ID: HostConfig.HostID when set; otherwise load or generate
  |     <NodeHostDir>/host.id, 32 hex characters (128 random bits), mode 0600
  |  7. registry.NewRegistry()
  |  8. Transport (unless disabled): message handler, QUICTransport,
  |     transportSender
  |  9. engine.NewEngine(...): per-tier stop channels, commit and apply
  |     channels, snapshot pool (max(NumWorkers/2, 2)). Not started
  | 10. Wire the message handler and sender to the engine and host; per-shard
  |     barriers and epoch trackers; the transport's listener dispatcher
  | 11. eng.SetCallback(hostEngineCallback)
  | 12. eng.Start()
  | 13. tr.Start() -- LAST. On failure: stop the engine, stop the
  |     transport, return *HostInitError
  | 14. Start key rotation when a barrier is configured
  | 15. Start the pending-request sweeper
```

**The transport starts last.** Once it starts, receive goroutines call into the
message handler, which reads the host's registry, config, LogDB and engine.
Starting it earlier is a data race between those reads and `NewHost` still
writing the fields.

`Engine.Start()` launches workers bottom-up so consumers exist before producers
send: the listener dispatcher, the snapshot pool, apply workers, commit workers,
then step workers. Each has its own `sync.WaitGroup` (`listenerWg`, `snapshotWg`,
`applyWg`, `commitWg`, `stepWg`) for ordered shutdown.

## StartShard

`StartShard(members, join, create, cfg)` loads one shard into the running
engine. Different shards can start concurrently.

```
StartShard(members, join, create, cfg)
  |
  |  1. Validate: host open, ShardID and ReplicaID > 0, cfg.Validate(),
  |     members (bootstrap: non-empty, contains self, well-formed)
  |  2. Certificate exclusivity over the members' addresses (fails closed)
  |  3. Identities: with a transport, cfg.MemberIdentities must cover the
  |     members map (founder) or name another replica (joiner)
  |  4. Resolve the shard's barrier (WithShardBarriers): nil takes the
  |     declared host-wide route or fails (ErrShardBarrierUnresolved), a
  |     sealed one fails (ErrBarrierSealed), and the LogDB must hold the
  |     shard under it (ErrShardBarrierLogDBMismatch)
  |  5. Refuse: already running (ErrShardAlreadyExists), a concurrent start
  |     or a close still finishing (ErrShardNotReady), an import in progress (ErrImportInProgress), a
  |     retired replica ID (*ReplicaRetiredError), a cfg.DataDir other than
  |     the one the replica's bootstrap record, pending RemoveData intent or
  |     snapshot record names (matches ErrInvalidOperation), a recorded
  |     snapshot outside the tree cfg.DataDir or NodeHostDir selects
  |     (*SnapshotOutsideDataDirError)
  |  6. recoverLogReader (see Crash recovery)
  |  7. Membership:
  |     - recovered from a snapshot: used as is
  |     - persisted entries but no snapshot: read from the
  |       committed index-1 entry; any other entry type there is refused
  |       (*BootstrapEntryMissingError). Later committed config changes
  |       are applied as the committed entries are replayed
  |     - first start: seeded from members, Config.Witness,
  |       Config.MemberIdentities and the session policy. A founder (join
  |       false) also writes it as EntryInitialMembership at index 1; a
  |       joiner writes no entry and, given no members, seeds nothing
  |     First start only: a witness or observer listed in members is
  |     refused (*NonVotingRoleInMembersError). On a restart the anchor
  |     is checked against the recovered identities
  |  8. raft.NewPeer(cfg, lr, engine.GlobalRateLimiter())
  |  9. Create the replica's snapshot directory; rsm.NewStateMachine(...)
  |     (type detection DiskStateMachine > ConcurrentStateMachine >
  |     StateMachine); Open
  | 10. Recover the recorded snapshot, if any: in-memory tiers always, an
  |     on-disk state machine only when Open returned 0 or an index below
  |     the snapshot's
  | 11. Save the bootstrap record with DataDir: the members' addresses on a
  |     non-join start, Join set and no addresses on a join
  | 12. engine.NewNode(...); engine.LoadNode(node), on step worker
  |     shardID % NumWorkers
  | 13. Register the effective membership's addresses in the registry
  | 14. engine.NotifyWork(shardID): the first tick begins
  | 15. OnNodeReady, on the caller's goroutine
```

On a restart, address routing uses exactly the recovered membership (voters,
observers and witnesses) and does not consult the caller's map. The map supplies
addresses only when no membership was recovered.

## Crash recovery

### LogReader recovery

`recoverLogReader` restores the log reader from LogDB. On a first boot every
step finds nothing (`ErrNoSnapshot`, `ErrNoState`, an empty range).

1. `logdb.GetSnapshot`, then `lr.ApplySnapshot`: marker index and term,
   membership.
2. `logdb.ReadState`, then `lr.SetState(Term, Vote, Commit)`, plus the
   membership when the state record carries one. If the stored term is missing
   or below the snapshot's, the snapshot's term is stored first, with the vote
   cleared, and one WARN names both terms.
3. `logdb.EntryRange`, then `lr.SetRange`, with no payload loading. A gap
   between the snapshot and the entries is repaired by removing entries up to
   the snapshot index. A log compacted past the recorded snapshot, or compacted
   with none recorded, fails the start with `logdb.ErrLogGapDetected`.
4. `GetLogHold`, when the LogDB is a `logdb.LogHoldStore`. A hold with no
   snapshot, state or entries still counts as a restart, not a first start: the
   replica lost acknowledged entries, so the bootstrap entry is not written
   again. A read error fails `StartShard`.

### WAL recovery

`waldb.Open(dir)` checks the `WALFORMAT` marker, then each of the 16 WAL shards
replays its segments in order and rebuilds entries, hard state, bootstrap
records, snapshot records and compaction markers. Finally every replica the
`RETIRED` registry names is dropped. The record format and replay rules are in
[log-storage](../log-storage/engineering.md).

**Every decode failure during replay is fatal, by design.** Skipping is worse
than failing: a skipped entry batch leaves a hole later served to followers as a
shortened range (a Log Matching violation); a skipped state record lets an older
`Term`/`Vote` win last-writer-wins replay and permits a double vote (an Election
Safety violation); a skipped snapshot record boots the node with empty
membership.

`ErrUnknownPayloadType` has one common cause, and it is not version skew:
**opening a keyed WAL with no barrier.** Barrier ciphertext starts with an
8-byte big-endian epoch whose first byte is `0x00` for any realistic epoch, so
with no decryption every record reads as payload type `0x00`. Skipping them
would boot the node as an empty replica that votes with no memory of its prior
votes. Check the barrier wiring before suspecting the disk. The other cause is a
directory written by a build whose record layout differs (a retired payload type
is never reallocated, so it lands here too); replace the node's replicas under
new replica IDs ([Replace a replica whose storage is lost](user.md#replace-a-replica-whose-storage-is-lost)).

### On-disk state machines

`rsm.StateMachine.Open` delegates to the user's `DiskStateMachine.Open`, which
returns its last applied index. An index at or above the recorded snapshot's
makes the state machine's own database authoritative: `StartShard` does not
recover the snapshot, which would roll the database back to the snapshot index,
and seeds the applied markers from `Open`'s index, clamped to the recovered
commit index. When `Open` returns 0 or an index below the recorded snapshot's (an
import, a lost or older database), the snapshot is recovered exactly as for the
in-memory tiers below.

### In-memory state machines

In-memory tiers start empty and must replay their last snapshot. After `Open`,
`StartShard` reads `logdb.GetSnapshot`; when a snapshot is recorded it verifies
the data against `snapshot.meta` and the recorded file size, decrypts and decompresses as needed, and feeds
it to `RecoverFromSnapshot`.

A recorded snapshot that cannot be opened, verified, decrypted or recovered is
**fatal**: `StartShard` returns a `*HostInitError` (`Field` is
`snapshot_open`, `snapshot_integrity`, `snapshot_decrypt`,
`snapshot_compression`, `snapshot_close` or `snapshot_recovery`). The Raft layer
starts the processed index at the snapshot index and the earlier entries are
compacted, so a skipped recovery would bring the state machine up empty with no
way to replay them.

### A replica that recovers committed but empty

A replica can come up with a durable `HardState.Commit` and no entries: a wiped
or partially restored data directory, a truncated segment set, a restore that
kept the state record but not the entries. Left alone this breaks Leader
Completeness: every index at or below `committed` is skipped by conflict
detection as "cannot conflict", so the replica answers a backtracking leader
with a non-rejecting `ReplicateResp` for entries it lacks, and the leader counts
that phantom match toward quorum.

`newRaftLog` clamps `committed` down to what the log actually holds (0 for an
empty log), so the replica re-learns its log and commit index from the leader.
The raft log records the clamp (`raft.RecoveryClamp`) and the Host reports
it on its own logger, the one `WithLogger` or `LogConfig` configured:
at ERROR when the log holds nothing (`recovered commit index over an EMPTY
log`), at WARN when it holds a shorter prefix (`recovered commit index exceeds
last log entry, clamping`).

**The host does not refuse to start.** One shard's corruption must not take down
a process carrying thousands of shards, and self-healing from the leader is the
right outcome for a wiped replica. The failure is loud in the log and visible in
`ShardInfo`.

**The clamp does not cure amnesia.** The replica keeps its recovered `Term` and
`Vote`, so it can still vote in new terms while holding no entries, and so help
elect a leader that lacks committed entries. No code change closes that: a voter
that has forgotten its log looks the same, from outside, as one that never had
it. When you see the clamp's ERROR line, treat the replica as having lost its
identity:

1. Stop the replica.
2. Remove it (`RequestRemoveNode` or `SyncRequestRemoveNode`) and wait for the
   change to commit.
3. `RemoveData` on its host, which retires the replica ID.
4. Re-add it under a **new replica ID** with
   `RequestAddNodeWithIdentity`. The removal tombstones the node's identity as
   well, so it also needs a **new keypair** (certificate and key); its old
   identity is refused with `ErrRemovedMemberIdentity`.

Restarting it in place, even from an empty directory, re-enters the same
identity and leaves the hazard open.

## Snapshot transfer

When a leader sends a snapshot to a lagging follower, the send path decrypts
the snapshot (verifying it against `snapshot.meta` as it reads) and streams it
as plaintext inside TLS in chunks of 2 MiB, or of what
`TransportConfig.MaxSnapshotSendRate` asks for. On the follower, `HandleSnapshot`:

1. validates the chunk set and puts it in order in place (`*SnapshotChunkError`,
   `*SnapshotSizeMismatchError`), and authorizes the sender against the shard's
   membership, failing closed;
2. writes `snapshot.dat`, encrypted under the receiver's own barrier as it is
   written, and `snapshot.meta` into a staging directory, fsyncs them, and
   publishes the directory with one rename;
3. hands the install to Raft. Once Raft adopts it, the snapshot is recorded in
   LogDB, the log floor is raised and superseded directories are reclaimed, all
   under the node's write lease.

The snapshot pool then recovers the state machine: it verifies the data against
the `DataLen` and `DataHash` (xxhash64 of the file as stored) in
`snapshot.meta`, decrypts into an unnamed scratch file, decompresses, and calls
`RecoverFromSnapshot`, then updates `lastApplied` and the last snapshot index.
A `snapshot.meta` that is missing, unreadable or lacks the integrity fields
fails closed, as does a hash mismatch (`ErrSnapshotCorrupt`). The full contract
is in [snapshots](../snapshots/engineering.md).

## Runbook: recovering a shard that has lost quorum

**When this applies.** A shard has lost more than a minority of its voters to
unrecoverable failure: the machines and disks are gone, not merely unreachable.
A 5-voter shard that has lost 3 is the canonical case.

**Why nothing else works.** Removing a dead replica is a config change, a config
change is a log entry, and committing it needs the quorum that no longer exists.
A snapshot carries the same configuration. Without this procedure the data is
intact on disk and unreachable.

**This loses data by design.** Rewriting membership discards Raft's safety
argument. The excluded replicas may hold committed entries the imported snapshot
lacks, and nothing will reconcile that: acknowledged writes can be lost. The
excluded replicas must be permanently gone: a partitioned replica that comes
back to a configuration it was written out of is told it is not a member while
still holding entries the new configuration never saw.

**One replica restarts from the snapshot; the others are added back.** A new
member list (`WithImportMembership`) names only the importing replica, and that
replica's log must not go past the snapshot. Several replicas restarted from one
list can each elect under it while holding different logs, and a replica whose
log runs past the snapshot keeps entries, and votes, the new configuration never
agreed on. `ImportSnapshot` refuses both before it writes anything, with
`*ImportMembershipUnsafeError` (matching `ErrImportMembershipUnsafe`), whose
remedy is the procedure below: import under a new replica ID, on a host holding
no data for the shard. Keep every surviving replica's data until the restored
data has been checked: its log may hold the last copy of a committed write.

**Exactly one host restores.** The library sees one host at a time and cannot
tell that a second host is restoring the same shard, so this rule is the
operator's. Before a second attempt on another host, stop the first and remove
its data for this shard (`SyncRemoveData`). After the restore, the other
survivors join the restored replica as new replicas (step 6); none of them
imports. `ImportSnapshot` logs a warning naming this rule on every import with
a new member list.

Procedure:

1. **Find the most up-to-date survivor** by `ShardInfo.LastApplied` or its
   highest recorded snapshot index, with the survivors' shards started (a shard
   starts without quorum; it just cannot elect). Data held only by a less
   advanced replica is lost.
2. **Export a snapshot from it while its shard is still loaded.**
   `ExportSnapshot` refuses a stopped shard with `ErrShardNotFound`. It exports
   the latest snapshot recorded in LogDB, not the log after it, and step 6
   deletes this replica's log, which may hold acknowledged writes the artifact
   lacks. So the artifact must cover every entry the replica knows to be
   committed, and that **committed boundary** must be one the replica has
   finished applying and can no longer move past. A stationary
   `ShardInfo.LastApplied` alone is not that boundary: committed entries can
   wait in the apply pipeline for longer than several election timeouts and
   apply after the last check, up to `StopShard`. Nor is a `DiagRaftState`
   copy on its own: it carries no publication time, and a step worker held
   in synchronous work (a metrics callback, say) keeps returning its last
   copy while a message that raises the commit index waits in its inbox.
   Snapshots run on the snapshot pool, not the step worker, so a successful
   `SyncRequestSnapshot` or `ExportSnapshot` shows nothing about it either.
   1. **Isolate the exporter.** A peer can tell the exporter of a higher
      commit index, so the exporter must stop hearing from every other
      survivor before step 2.2 starts. `StopShard` on a peer is not enough:
      it unloads the shard but leaves the host's transport running, and
      messages the shard already handed to it, or that are already on the
      wire, can still reach the exporter after `StopShard` returns. Close
      each other survivor's host (`Host.Close`). Close stops the host's
      transport last: from then on it sends nothing, and its connections to
      the exporter are closed. A host that serves other shards and must stay
      up instead gets its traffic to the exporter's Raft address blocked at
      the network, after `StopShard` on this shard. Before closing or blocking each other survivor,
      fence its writes and read the end of the log it stored:
      `StopShard(7)`, then `StartShard` under its old replica ID with its
      old member list and `cfg`, then read `LogRange(7)` and keep its
      `LastIndex` (see 2.3, "Compare `B` with the stored logs"). Do not
      read `LogRange` on the running shard instead: it reports the range
      the shard has registered in memory, and the commit worker
      acknowledges an append (`ReplicateResp`) once it is stored but
      before it registers it there, so a delayed commit worker leaves the
      in-memory range below an entry that is already stored, acknowledged
      and committed. `StopShard` returns only once the commit worker will
      store nothing more for the old incarnation, and the new incarnation
      rebuilds its range from LogDB, so the value read after the restart
      covers every entry the survivor stored. What the restarted shard
      stores later never removes a committed entry: it can replace
      uncommitted entries at the end of the log, so a later reading may be
      lower and still covers every committed entry. Read after quorum was
      lost, it covers every entry this survivor stored as one of a quorum
      that committed it: that quorum acknowledged the entry before it
      committed, and so before the loss. Then close the host, or stop the
      shard again and put the block in place.
      Start step 2.2 only after every `Close` has returned, or the block is
      in place. Messages the
      exporter received before that are handled by the fence of 2.2.
      Nothing then commits on the exporter: it has no quorum and hears from
      nobody. Until step 6 removes data, a closed survivor may still be
      started again under its old replica ID if the procedure is abandoned.
   2. **Record the known commit index, then fence the step worker: restart
      the exporter's shard.** First run the drain check of 2.3 once and keep
      the value it settles on as `K`: the commit index the exporter knows
      before the restart. A stale copy can only make `K` lower than what the
      replica knew, never higher. Then `StopShard(7)` on the exporter, and
      `StartShard` under its old replica ID with its old member list and
      `cfg`, on the same host. `StopShard` returns only
      once the step worker has let go of the shard, so a worker held in
      synchronous work holds the stop, and the procedure, with it. The new
      incarnation recovers its commit index from LogDB, and its
      `DiagRaftState` reads `Committed` 0 until its own step worker first
      publishes, so every non-zero copy read from here on was published by
      the new incarnation. With every peer cut off in 2.1, nothing can raise
      that commit index again, so a copy whose `Processed` has reached its
      `Committed` cannot fall behind the replica. The restart keeps only the
      commit index the replica stored. An index it had learned but not yet
      stored when it stopped is gone, and the entries up to it would be
      missing from the artifact. The step worker can learn a higher commit
      index, and enter synchronous callbacks, before it hands the update to
      the commit worker; `StopShard` marks the incarnation unloaded first,
      and the commit worker then drops that update unstored. Its
      `DiagRaftState` copy, published only from a tick, may never have
      shown the higher index, so `K` can equal `B` and still miss it. `K` is
      only a floor. What catches the dropped index is the stored log. A
      committed entry is stored on each replica of the quorum that
      committed it, and a replica stores an entry no later than a commit
      index covering it. So an entry the exporter learned was committed is,
      after the restart, in its own stored log or, when it was not yet
      stored there, in the stored log of a survivor read in 2.1 (or only on
      a lost replica, from which nothing recovers it). 2.3 refuses a
      boundary below the end of any survivor's stored log. An entry the
      replica never learned was committed is not in the artifact either way.
      If the check before the restart does not settle, or `StopShard` does
      not return, there is no boundary (see below).
   3. **Wait for the apply pipeline to drain.** Read `DiagRaftState(7)`,
      `DiagShardGates(7)` and `ShardInfo(7)` until `Committed`, `Processed`
      (the highest index handed to the apply pipeline) and `LastApplied` are
      one value, `ApplyInFlight` is 0, and all of it holds across reads
      spanning several election timeouts. `Committed` reads 0 until the
      replica first publishes its diagnostics; keep reading. That value is
      the boundary `B`: the replica's known committed index, fully applied.

      **Compare `B` with `K`.** If `B` is below `K`, stop and export
      nothing: the restart dropped a commit index the replica knew, the
      artifact would lack the entries between `B` and `K`, and step 6 would
      delete the last copy of them. Keep every survivor's data (see below)
      and begin again from step 1. `K` stays a floor for every later
      attempt, whichever survivor exports: a boundary below it is refused
      the same way. If no survivor reaches `K`, the survivors alone cannot
      restore the shard without losing committed writes. Bring a lost
      replica back with its data so the shard regains quorum instead.

      **Compare `B` with the stored logs.** `K` comes from a diagnostics
      copy and can miss a commit index the replica learned but never
      stored (see 2.2), so it cannot show on its own that nothing was
      dropped. The stored logs can: read the exporter's `LogRange(7)` once
      `B` has settled, and take `L`, the highest `LastIndex` among it and
      the values read from the other survivors in 2.1. `LastIndex` is read
      from the log the new incarnation recovered from LogDB, so a dropped
      update cannot hide from it, and nothing appends to it: the exporter
      is isolated and cannot lead. If `B` is below `L`, stop and export
      nothing, as for `K`: an entry between `B` and `L` may be one the
      replica knew was committed, and no call tells it from an entry that
      never committed, so step 6 could delete the last copy of a committed
      write. Keep every survivor's data and bring a lost replica back with
      its data so the shard regains quorum instead. `L` stays a floor for
      every later attempt, as `K` does. A boundary of at least `L` loses no
      entry any survivor stored.

      `DiagRaftState` is a copy the shard publishes from its tick, and a
      shard that is failed, paused or held on a sealed log write is not
      ticked, so its `Committed` and `Processed` hold still without the
      replica being drained. A read counts towards the quiet window only
      when all of these hold; any other read starts the window again:
      - `ShardInfo(7).Health` is not `ShardError` (a failed shard). Do not
        take a boundary from a failed replica.
      - `ShardInfo(7).Paused` is false. Resume a paused shard
        (`ResumeShard`) first.
      - The barrier that guards this shard's log reads unsealed. That is
        `host.IsSealed()` on a host with one barrier. On a host built with
        `WithShardBarriers`, it is `IsSealed()` of the barrier the resolver
        returns for shard 7 (the host barrier only when it returns nil);
        `host.IsSealed()` reports the host barrier alone and says nothing
        about a shard barrier. Unseal first.

      These conditions, with the fence of 2.2, are how a read knows its
      `DiagRaftState` copy is fresh: no call reports when the copy was
      published, and a shard publishes only while it is ticked and its step
      worker is free. The fence rules out a copy older than the restart; the
      conditions rule out a shard that stopped publishing since. Without the
      fence, the conditions alone can accept a stale copy from a stalled
      worker. A failed shard stops publishing, so
      its last copy can predate an entry that committed and then failed to
      apply; `LastApplied` stays below that entry, `ApplyInFlight` returns
      to 0, and the frozen `Committed` and `Processed` can agree with
      `LastApplied` indefinitely on an obsolete boundary. So in each read,
      take `ShardInfo(7)` after `DiagRaftState(7)` and `DiagShardGates(7)`:
      a shard that failed before its copy was read then reports
      `ShardError` in the same read. A replica that reads `ShardError` at
      any point of step 2, before or after the export, yields no boundary.
      `SyncRequestSnapshot` and `ExportSnapshot` can still succeed on a
      failed shard; their success shows nothing about its boundary.

      **A shard held on a sealed write gives no boundary.** A held shard is
      frozen: it is not ticked and publishes nothing, so its `Committed`,
      `Processed` and `LastApplied` can agree and stand still while entries
      wait behind the refused write. `ShardInfo` shows a held shard only as
      one without a leader (`LeaderID` 0), which an election shows too, and
      during a retry of the write it shows the replica's own view. So the
      check rests on the barrier alone. A read taken while
      the barrier reads sealed is not used, and it starts the window again.
      Once the barrier is unsealed, a held shard stays frozen until its
      commit worker retries the refused write. It retries at once when the
      barrier signals the unseal, and within one second when it does not.
      So the quiet window starts only after the barrier first reads
      unsealed, and spans several election timeouts of the shard's
      configured timing (`ElectionRTT` ticks of `RTTMillisecond`), measured
      from the first read to the last, and never less than a few seconds.
      Keep the barrier unsealed from the start of 2.3 until the exporter
      stops in 2.7. If it is sealed at any point of that span,
      or the host logs `log write refused: barrier sealed; shard held until
      unseal` for shard 7, the reads give no boundary: discard `B` and any
      artifact, unseal, and start again from 2.2.
   4. Take a snapshot (a snapshot is local and needs no quorum) and **wait for
      it to finish**: `RequestSnapshot` is asynchronous, and an export started
      while its save is still running succeeds with the older snapshot already
      recorded. Use `SyncRequestSnapshot`, and retry it on
      `ErrSnapshotInProgress` (an automatic snapshot already running). It
      returns `(0, nil)` when a snapshot already recorded covers the applied
      index and there is nothing to save: that is success, the export ships
      the recorded snapshot, and asking again returns `(0, nil)` again.
   5. Export, then repeat the drain check of 2.3, its `ShardError`, `Paused`
      and barrier conditions included: if `Committed`, `Processed` or
      `LastApplied` is no longer `B`, `ApplyInFlight` is not 0, the shard
      reads `ShardError`, or its barrier was sealed at any point since 2.3
      started, discard the artifact and start over from 2.2.
   6. **Read the artifact's index from its header** and require it to be at
      least `B`. The header is laid out in `docs/snapshots/architecture.md`
      ("The portable export artifact"): an 8-byte magic, a `u32` version,
      then `Index` as a little-endian `u64` at bytes 12 to 19. Neither the
      index `SyncRequestSnapshot` returned (0 when it saved nothing) nor any
      `ShardInfo` read stands in for it.
   7. Stop the exporter (`StopShard`). Isolated, fenced and drained, it has
      nothing left to commit or apply between the check of 2.5 and the stop.

   Step 5 checks the artifact's header index against `B` again on the
   importing host before step 6 removes anything.

   **When no boundary can be established, keep every survivor's data.** If
   the fence's `StopShard` or `StartShard` does not complete, the boundary
   after the fence is below `K` or below the end `L` of a survivor's stored
   log, the exporter
   reads `ShardError`, never drains, was held on a sealed
   write while step 2 ran, or no artifact's header
   index reaches `B`, stop the procedure: discard the artifact, import
   nothing, run no `SyncRemoveData` and start no survivor under a new
   replica ID. The survivors were only stopped or closed; their logs and snapshots
   are the only copy of the committed entries the artifact would lack.
   Repair the failure (a failed shard is stopped and started again under
   its old replica ID) and begin again from step 1.

   ```go
   // drainedBoundary reads DiagRaftState(7), DiagShardGates(7) and
   // ShardInfo(7) until Committed == Processed == LastApplied with no apply
   // in flight, the shard neither failed nor paused and its barrier unsealed,
   // unchanged across several election timeouts, and returns it. It reads
   // ShardInfo(7) last in each read and returns an error once it reads
   // ShardError: a failed replica yields no boundary, and its survivors'
   // data is kept.
   //
   // L: the highest LogRange(7).LastIndex read from each other survivor
   // after its restart in 2.1, before it was closed: the running shard's
   // range can lag an entry it stored and acknowledged.
   stored := peersLastIndex
   // K: the commit index the exporter knows before the fence. A floor only:
   // the copy can miss an index the step worker learned and never stored.
   known, err := drainedBoundary(host, 7)
   if err != nil {
       return err
   }
   // The fence of 2.2: a stopped shard's step worker has let go of it, and
   // the restarted incarnation publishes its own diagnostics.
   if err := host.StopShard(7); err != nil {
       return err
   }
   if err := host.StartShard(oldMembers, false, create, cfg); err != nil {
       return err
   }
   // B: the drained boundary of the new incarnation, never below K.
   boundary, err := drainedBoundary(host, 7)
   if err != nil {
       return err
   }
   if boundary < known {
       return fmt.Errorf("boundary %d after the fence is below the commit index %d "+
           "known before it: export nothing and keep every survivor's data", boundary, known)
   }
   // The exporter's stored log, recovered from LogDB by the new incarnation:
   // a commit index the fence dropped unstored leaves its entries here or
   // in another survivor's stored log, past B.
   lr, err := host.LogRange(7)
   if err != nil {
       return err
   }
   stored = max(stored, lr.LastIndex)
   if boundary < stored {
       return fmt.Errorf("boundary %d is below the end %d of a survivor's stored log: "+
           "the entries past it may be committed; export nothing and keep every survivor's data",
           boundary, stored)
   }
   if _, err := host.SyncRequestSnapshot(ctx, 7, quicraft.SnapshotOption{}); err != nil {
       return err // on ErrSnapshotInProgress, wait and retry
   }
   f, err := os.Create("/var/backups/shard-7.artifact")
   if err != nil {
       return err
   }
   if err := host.ExportSnapshot(ctx, 7, f); err != nil {
       f.Close()
       return err // discard the partial file
   }
   if err := f.Close(); err != nil {
       return err
   }
   if after, err := drainedBoundary(host, 7); err != nil || after != boundary {
       return fmt.Errorf("committed boundary moved from %d during the export: "+
           "discard the artifact and start over", boundary)
   }
   index, err := artifactIndex("/var/backups/shard-7.artifact")
   if err != nil {
       return err
   }
   if index < boundary {
       return fmt.Errorf("artifact index %d does not cover committed boundary %d: "+
           "discard the artifact and start over", index, boundary)
   }
   return host.StopShard(7)
   ```

   `artifactIndex` reads the index the header records:

   ```go
   func artifactIndex(path string) (uint64, error) {
       f, err := os.Open(path)
       if err != nil {
           return 0, err
       }
       defer f.Close()
       var hdr [20]byte // magic[8] | version:u32 | Index:u64
       if _, err := io.ReadFull(f, hdr[:]); err != nil {
           return 0, err
       }
       if string(hdr[:8]) != "QRSNAP01" {
           return 0, fmt.Errorf("%s is not a snapshot artifact", path)
       }
       return binary.LittleEndian.Uint64(hdr[12:20]), nil
   }
   ```

3. **Stop every surviving replica** (the others closed in 2.1, the exporter
   stopped in 2.7), and do not start any of them again under its old replica
   ID.
4. **Import on another host as the only member.** Pick a host holding no data
   for the shard and a replica ID the shard has never used. Start the shard there
   once with that replica as its only member, so the host records it, and stop
   it. Then import the artifact with a member list naming only that replica:

   ```go
   alone := map[uint64]string{8: "node8.example.com:63100"}
   err := host.ImportSnapshot(ctx, 7, artifact,
       quicraft.WithImportMembership(alone),
       quicraft.WithImportMemberIdentities(map[uint64]string{8: host.NodeIdentity()}))
   ```

   The artifact's observers and witnesses are dropped; shard policy (session
   limits, witness policy) is kept. On a host with a transport the replica needs
   an identity, and it must be this host's. A member list that is unusable (empty,
   missing the importing replica, an empty address, an identity that is not this
   host's) is refused with `ErrImportMembershipInvalid`. An artifact whose index
   does not advance the replica's recorded snapshot is refused with
   `*ImportSnapshotOutOfDateError`. A replica with no bootstrap record (one joined
   before joins were recorded) and a pending `RemoveData` (one that failed
   part-way) is refused with an error matching `ErrInvalidOperation`; retry
   `RemoveData` to finish it first. With a bootstrap record the import goes into
   the tree that record names, which a later `RemoveData` also removes.
   Once `RemoveData` has retired the ID the import returns `ErrShardNotFound`:
   finish the removal if it had failed, then use a new replica ID.

   Go on only after `ImportSnapshot` has returned nil, or after the completed
   import described below: a replica started without the import elects itself
   **empty**. If it returned an error or the host crashed, repeat the import with
   the same artifact and options before any start. If the error matches
   `waldb.ErrDBPoisoned`, a `*waldb.BatchWriteError` or a
   `*waldb.WALWriteError`, restart the host first and do not start this replica:
   the import keeps its directory, so a repeat before the restart is refused.
   If the repeat after that returns `*ImportSnapshotDirExistsError`, remove this
   new replica's data with `SyncRemoveData` and begin step 4 again under another
   new replica ID.

   The repeat can also return `*ImportSnapshotOutOfDateError`. Read its fields
   with `errors.As`:

   - `ReplicaID` is this step's new replica and `Recorded` equals `Index`: the
     earlier import had finished, and the host crashed before you saw it return.
     An unfinished import would have been completed by the repeat, which returns
     nil. This holds only if the artifact and the options are the ones the
     earlier import used. Go on to step 5. If you are not sure they are the
     same, remove this new replica's data with `SyncRemoveData` and begin step 4
     again under another new replica ID.
   - Anything else is a real refusal: the host already held other data for the
     shard. Do not start the replica and remove nothing. Begin step 4 again on a
     host that holds no data for the shard, under a new replica ID.

   In every case `SyncRemoveData` is only for the new replica this step created.
   Keep the artifact and every survivor's data.

   `SyncRemoveData` does not delete the files an on-disk state machine keeps in
   the directory passed to its `Open`. Every replica ID of the shard on that host
   gets the same directory. Delete the state machine's own files after
   `SyncRemoveData` and before you start another replica ID there; otherwise the
   new replica can open the old database instead of the imported snapshot.

5. **Check the artifact, start it and check the data.** Before anything is
   removed, read the index recorded in the header of the artifact this host
   imported (`artifactIndex`, step 2.6) and confirm it covers the boundary `B`
   from step 2. If it is below `B`, stop: the artifact lacks committed writes,
   and no survivor's data may be removed. Do not infer the index from the
   started replica: `LastApplied` advances on its own while leadership is
   published asynchronously, so a `LeaderID` of 0 does not show that the new
   leader's empty entry is still unapplied. Then
   `StartShard(alone, false, create, cfg)`, with `cfg.MemberIdentities` naming
   its identity. It elects itself. Before anything is proposed to it, read the
   data back (`SyncRead`) and confirm it is what the shard should hold before
   anything else joins.
6. **Add the other replicas back with new IDs, one at a time.** On each
   survivor's host, and only once step 5 has confirmed that the artifact's
   header index covers the exporter's committed boundary, remove the old replica's data (`SyncRemoveData` with its old
   replica ID). Add it through the leader with `SyncRequestAddNodeWithIdentity`
   under a replica ID the shard has never used, start it with
   `StartShard(nil, true, create, cfg)`, where `cfg.MemberIdentities` names the
   identity of every replica already a member plus the new one, and wait until its membership lists
   the new member before adding the next. Each catches up from the restored
   replica. Replacements for the lost hosts are added the same way. The joiner's
   `cfg.ReplicaID` is the new replica ID. `rejoinReplica` in
   `pkg/host_rejoin_example_test.go`, which
   `TestRejoinExample_AddsTheJoinerUnderItsNewReplicaID` runs, makes the same add
   and start. `TestRejoinExample_StartsTheJoinerWhenTheAddMayHaveCommitted` runs
   it with an add whose request expires before it is delivered: the call returns
   `ErrTimeout`, and the add commits eventually, before or after that return. The
   joiner starts, the add's error is returned, and a proposal that needs both
   members commits:

   ```go
   members[9] = joiner.NodeIdentity() // members: replica ID -> identity of every member
   addErr := leader.SyncRequestAddNodeWithIdentity(ctx, shardID, 9, joinerAddr, members[9], 0)
   if addErr != nil && !quicraft.MaybeApplied(addErr) {
       return addErr // refused: this call changed nothing
   }
   // The add committed, or it may have: start the joiner in both cases.
   cfg.ReplicaID = 9
   cfg.MemberIdentities = maps.Clone(members)
   if err := joiner.StartShard(nil, true, create, cfg); err != nil {
       return errors.Join(err, addErr)
   }
   return addErr // not nil: reconcile the membership before any other add
   ```

   When `MaybeApplied` is true for the add's error, the add may have committed or
   may still commit. If it did, the restored replica needs the joiner for quorum,
   and until the joiner runs even `SyncGetShardMembership` can time out. So start
   the joiner first, with the replica ID, address and identity of the add. Then
   call `SyncGetShardMembership` on the leader, with a new context, until it
   answers. If `Nodes` lists the joiner, the add is done. If not, repeat the same
   add, with the same replica ID, address and identity, and leave the joiner
   running; `ErrNodeAlreadyExists` then means the first add has committed, so
   read the membership again. Do not add another replica until `Nodes` lists
   this one.

   Open each closed host again with `NewHost` before `SyncRemoveData`, which a
   closed host refuses with `ErrClosed`. If step 2.1 used a network block, lift
   it only after that host's old data is removed. Once the first add commits, the
   shard needs both replicas for quorum, so start the joiner at once. If you are
   interrupted before that start, start the same new replica ID; do not add
   another one and do not remove data.

`TestE2E_QuorumLossRunbook` (`test/integration/e2e`) walks these steps on a
five-replica shard left with one survivor and with two. It reads `K` before the
fence and checks that `B` is not below it. With the exporter's apply held open
across the quorum loss, it checks that the drain check refuses until the apply
completes. With the exporter's step worker stalled, it checks that the fence's
`StopShard` does not return until the worker resumes. It restarts each other
survivor's shard, reads its `LogRange(7).LastIndex` and closes it, reads the
exporter's after the fence, and checks that `B` is below neither `K` nor `L`.
`TestLogRange_RestartReadsStoredEnd` (`pkg`) is the regression for reading a
survivor's stored end: entries stored but not yet registered with the log
reader are missing from the running shard's `LogRange`, and present once the
shard is restarted.
`TestE2E_QuorumLossRunbook_UnpublishedCommitAdvance` is the regression for a
commit index the step worker learned and the fence dropped unstored: with `K`
equal to `B` and the committed entries past `B` in the exporter's stored log,
or only in another survivor's, it checks that 2.3 refuses, which comparing `B`
with `K` alone does not. `TestE2E_QuorumLossRunbook_StoredLogFloor` checks that
2.3 refuses a `B` below `L` whichever survivor holds `L`, and passes one at or
above it. Both run the comparisons of 2.3 on given indexes: no test drives a
real step worker to drop a learned commit index at the fence.
`TestE2E_QuorumLossRunbook_DrainCheckRefusals` freezes a replica's diagnostics
at a stale boundary by pausing it, sealing its barrier or failing its state
machine, and checks that the drain check of 2.3 refuses each for that reason.
In its last case the barrier is sealed while the replica receives an entry and
unsealed before the first read, so no read finds it sealed. The test captures
the host's log and checks that the drain check refuses on the `log write
refused: barrier sealed; shard held until unseal` line for the shard. These
tests use the host barrier (`host.IsSealed()`) only and build no host with
`WithShardBarriers`. On such a host, read `IsSealed()` on the barrier the
resolver returns for shard 7, as 2.3 says.

To verify, `ShardInfo.Replicas` on the leader reports each remote member's `Role`
(`voter`, `observer`, `witness`), `Match`, `Next`, `State` (`probe`, `replicate`, `snapshot`), `Paused`, `Active` and
`Inflights`. The slice is empty on a follower, on a replica that is paused or held on a
sealed log write, and on the first call for a shard, so an empty `Replicas` means "ask the leader, and ask again". Compare
`Host.StateMachineHash` across replicas only at the same `appliedIndex`,
with writes paused and every compared replica applied through the same final
committed index.

## Graceful shutdown

### Host.Close

`Close` runs once (`stopOnce`); a concurrent or repeated call waits for it and
returns the same error.

```
Host.Close()
  |  1. Set the closed flag (new work is refused with ErrClosed), then fire
  |     OnNodeHostShuttingDown; stop every StartShard still in
  |     DiskStateMachine.Open or its start-up restore, without waiting for
  |     it; then close closeStartC, which cancels every running ImportSnapshot
  |  2. Hand leadership of every led, unpaused shard with at least two voters
  |     to the active voter with the highest match index, all shards at once,
  |     each for at most one election timeout; then drain: wait for accepted
  |     work. Both share one ShutdownTimeout. An incomplete drain is logged
  |     and joined into Close's error
  |  3. Stop key rotation: close(keyRotStopC), <-keyRotDone
  |  4. Stop the pending-request sweeper: close(sweepStopC), <-sweepDone
  |  5. Close the leader-exec router: local callers still waiting get
  |     ErrStopped, whatever their handler returns later; handlers
  |     serving remote callers see their context end, and Close waits for them;
  |     a remote caller whose handler returned its context's error is
  |     answered as deposed and retries on the next leader, as is any
  |     result once the replica no longer leads the term (Close hands
  |     leadership over first). Close refused host calls at step 1, so a
  |     handler that returns another error (an ErrClosed from a host call)
  |     while the replica still leads is a handler failure: the caller,
  |     local or remote, gets *LeaderHandlerError, except a local caller
  |     whose wait this step ended first
  |  6. engine.Stop() (ordered, below), then wait for wire-version switches
  |     in progress
  |  7. transportSender.Wait(): join snapshot sends the step workers started
  |     (no timeout: each send ends when it completes or a chunk deadline
  |     passes; a WARN after 2s)
  |  8. transport.Stop()
  |  9. For each shard: claim teardown (a concurrent StopShard owns a shard it
  |     claimed first), mark unloaded, close the stopper its
  |     DiskStateMachine.Open was given, fail pending proposals, reads and snapshots
  |     with ErrClosed; a second sweep catches requests registered during
  |     the first; close each state machine. Then take and release admitMu
  |     (a barrier for a call between its closed check and its count)
  |     and wait for every admitted RemoveData, StopShard, StopReplica and
  |     ImportSnapshot (removeDataWG, stopWG, importWG); join the state
  |     machine Close error of each such stop that ended after Close began
  | 10. Detach the log-memory source; logdb.Close()
  | 11. Seal the host-wide barrier and every distinct per-shard barrier the
  |     host was given; an already-sealed barrier is not an error
  | 12. Release the NodeHostDir lock
```

**The engine stops before the transport, and the transport stops last.** The
step workers are the only producers of snapshot sends, and each send does
`snapshotWg.Add(1)`. `engine.Stop()` joins the step workers, after which no new
`Add` can happen, so the `Wait()` that follows races nothing. Stopping the
transport first would allow `WaitGroup.Add` concurrent with `Wait`, and send
goroutines touching a torn-down transport.

**The engine's worker only hands a snapshot send over.** It starts the transfer
and pins the snapshot's directory, both in memory. The goroutine of the transfer
opens the file, reads its record, and then takes the pin away, also when it
panics or the host closes. The pins have a small lock of their own, which nobody
holds over disk work, so the worker never waits for a save or a clean-up that
holds the snapshot-directory lock. The clean-up asks for the pins again right
before each removal. If it had already begun to remove the directory, the open
fails, nothing is sent, and the leader sends the newer snapshot.

`Close` returns the `errors.Join` of an incomplete drain, each state machine's
`Close`, the LogDB `Close`, each barrier's `Seal` and the directory lock's
release. A transport stop failure is
only logged, at DEBUG. Returning nil after abandoning accepted work would tell the application its
shutdown was clean when it was not.

`ShutdownTimeout` bounds the leadership hand-off and the drain together, and
nothing after them. `Close` waits, with no timeout, for
every in-flight `SM.Apply` to return, so a state machine that blocks in `Apply`
blocks `Close`. When the wait has lasted 2 seconds, each apply worker logs the
shards it is still waiting on at WARN (`apply worker still waiting for in-flight
SM.Apply calls`).

`Close` also waits, with no timeout, for three more things:

- every snapshot send still running once the engine has stopped. Each send ends
  when it completes or a chunk deadline passes. When the wait has lasted
  2 seconds, `Close` logs one WARN (`host close still waiting for snapshot
  sends`).
- a `StopShard` or `StopReplica` admitted before the closed flag was set, which
  may still be in its state machine's `Close`. Its error is returned to its
  caller and joined into `Close`'s. A stop called from a dispatched listener
  has returned once `engine.Stop()` has joined the listener dispatcher, which
  happens before this wait, so it never waits for itself.
- an `ImportSnapshot` admitted the same way. `Close` cancels its context when it
  begins, and the import rolls back and returns `ErrClosed`. A reader blocked in
  `Read` holds `Close` until `Read` returns.

### Engine.Stop

Per-tier stop channels and WaitGroups make committed entries flow through the
whole pipeline before shutdown completes. Each tier is stopped and drained before
the next is signaled.

```
Engine.Stop()
  |  1. Stop every loaded node: close(node.stopC), unblocking snapshot I/O
  |  2. close(stepStopC); stepWg.Wait()      no new Updates
  |  3. close(commitStopC); commitWg.Wait()  drainAndProcess: persist and
  |                                         forward what is left (blocking
  |                                         send to applyC)
  |  4. close(applyStopC); applyWg.Wait()    drain applyC, close per-shard
  |                                         channels, wait for every SM.Apply
  |  5. close(snapshotStopC); snapshotWg.Wait()
  |  6. stop the listener dispatcher        last, so teardown events arrive
```

Why the order:

- step before commit: step produces Updates, so nothing new enters `commitC`
- commit before apply: commit must forward what it persisted, and the blocking
  send to `applyC` is safe because the apply workers are still running
- apply before snapshot: a snapshot reads state machine state and must not see a
  partially applied batch

The apply worker's `wg.Wait()` means `Engine.Stop` never returns while an
`SM.Apply` is running, so the host does not close LogDB or seal the barrier under
a state machine still writing.

`Node.Stop()` closes `stopC` once (`sync.Once`), closes the node's proposal
queue and answers any install a snapshot receive is awaiting. Closing `stopC` cancels
`SaveSnapshot` and a running replica's `RecoverFromSnapshot`, which select on the
stopper. An `Open` or a start-up restore still in progress has no node yet: only
`Host.Close` stops it, and `StopShard` cannot.

## StopShard

`Host.StopShard(shardID)` removes one shard without affecting others:

```
StopShard(shardID)
  |  1. Claim teardown (mark the node stopped); wake ExecuteOnLeader callers
  |     waiting on the shard, which return ErrStopped
  |  2. Mark ShardUnloaded; close the stopper DiskStateMachine.Open was given
  |  3. engine.UnloadNode(shardID)
  |     - mark the node unloaded, then node.Stop(); awaited installs answered
  |     - node.awaitWriteLeases(): a snapshot receive's staging-directory
  |       creation, publish and record, and a running snapshot recovery,
  |       finish; a receive's data write does not hold the lease
  |     - step worker drops the node
  |     - commit fence, waited on (below)
  |     - apply unload, waited on (below)
  |     - return the shard's share of the host-wide in-memory log limit
  |  4. Fail pending proposals, reads and snapshots with ErrAborted
  |  5. Remove the shard's registry entries and join window
  |  6. Remove from h.nodes
  |  7. Close the state machine; unregister the shard's metrics
  |  8. Fire OnNodeUnloaded; return the state machine's Close error
```

The node stays in `h.nodes` until the engine has unloaded it, so an apply that
completes during the unload still finds its proposal and answers it normally.

### Commit fence

`UnloadNode` waits for the commit worker to take the unload. The worker takes it
between batches, and also while its forward to the apply tier is blocked, so a
stop never waits out another shard's busy state machine. It never takes one while
a `SaveState` runs. When the wait returns, no `SaveState` of the stopped
incarnation is running; items of it still in the current batch are skipped
before they are committed or persisted; and an update still queued in `commitC`
is dropped when admitted to a batch, before `SaveState` and with its ordered
messages, exactly as a crash before the fsync would lose it. A following
`StartShard` therefore reads a LogDB the old incarnation can no longer write.
Without the fence, an old vote could land over the new incarnation's hard
state, or an adopted snapshot could be recorded against a directory a retried
receive had already reclaimed.

Every incarnation guard in the pipeline (commit admission, the post-`SaveState`
commit guard and the apply dispatcher) asks whether the node was **unloaded**,
which `UnloadNode` sets before stopping the node, and not whether it stopped.
`Engine.Stop` stops every node too, long before the commit and apply tiers exit,
but no incarnation follows a shutdown, so its drain keeps persisting, committing
and applying.

A dispatcher blocked on a full per-shard channel does not give up when the
engine stops: the shard's goroutine keeps consuming until the drain closes its
channel, so the item is applied, and `Engine.Stop` waits as long as the state
machine's `Apply` takes. Two shutdown paths do drop committed items on purpose:
the apply goroutine of a shard that is paused, saving or recovering abandons its
waiting batch once the node is stopped, and in the engine's no-LogDB mode (which
no `Host` uses) the step tier's stop can race its own apply hand-off. Their
callers are answered by the host's shutdown sweep. With a WAL the first is
crash-equivalent: the entries are durable and are applied on the next start.

The commit pipeline is not the only writer. A local snapshot save captures the
state machine into a `.save-*` staging directory, then publishes it: renames it
onto `snapshot-<index>`, records it, moves the log reader's marker, removes the
entries below it and reclaims superseded directories. Three steps run under the
node's write lease, which is refused once the node has stopped: creating the
staging directory and writing its `snapshot.meta` each take it without waiting
(`Node.TryAcquireWriteLease`, `ErrStopped` when refused), and the publish takes
it with `Node.AcquireWriteLease`. `UnloadNode` waits for any lease already held. The capture
is user code and `UnloadNode` never waits on it, which is why `SaveSnapshot` must
honor its stopper (the state machine's own `Close` still waits for an in-flight
stream). Saves and receives serialize on a per-node snapshot-directory lock,
taken after the lease, so a save never replaces a directory that a receive has
claimed, a recovery is reading or LogDB records (except to rebuild a recorded
artifact whose data file is missing); an orphan left by a crash or a failed
receive is replaced. A failed receive keeps a directory LogDB records.
A save on a stopped node publishes
nothing, and `StartShard` sweeps orphaned stages left by a crash. A runtime
snapshot recovery, unlike a save, holds the lease from before applies are gated
until `RecoverFromSnapshot` returns, so `UnloadNode` waits for the restore
(which is handed the node's stopper) instead of leaving
that wait to `rsm.StateMachine.Close`; a recovery
whose node has already stopped is
refused the lease and never touches the state machine. A recovery that
fails because its node stopped is abandoned by the snapshot pool rather than
reported, since the callbacks resolve by shard ID and would land on the next
incarnation.

### Apply drain

`requestUnload` sends the request to the apply dispatcher on its membership
channel. The dispatcher marks the shard unloaded and closes its per-shard
channel; the per-shard goroutine applies the items already queued and exits, and
a helper goroutine acknowledges the request once it has, so a slow `SM.Apply` on
the stopping shard does not block other shards. Items for the shard that reach
the dispatcher afterwards are discarded. If the engine is stopping, the request
joins the engine's drain instead.

On `Engine.Stop` the apply worker drains `applyC`, closes every per-shard
channel and waits for every final `SM.Apply`, so no state machine is used after
it is closed.

## Update lifecycle

```
Client
  | Host.Propose(ctx, shardID, cmd)
  |   checks: context, closed, draining, shard, witness, disk, paused,
  |   sealed barrier, size, known leader, global rate limiter, node ready,
  |   failure latch, per-shard rate limiter
  |   registers a RequestState under a random key; delivers to proposalQ
  v
Step worker (tick or work notification)
  | drain queues -> peer.Handle(...)
  | commitC full: send free-order messages only, skip this shard this pass
  | peer.GetUpdate() -> Update:
  |   EntriesToSave, CommittedEntries, Messages, State, ReadyToRead
  | send free-order messages (pipelined with persist); InstallSnapshot goes
  |   to the snapshot send path
  | ReadOnly update -> deliver ReadyToRead inline and skip the pipeline
  | commitPending.Store(true); commitC <- item (a full commitC skips the
  |   shard before GetUpdate; it is retried)
  v
Commit worker
  | drain-then-batch all available items
  | logdb.SaveState(batch): 5 attempts, waits of 10, 50, 200 and 500 ms
  | send ordered messages
  | peer.Commit(update) for each; forward to applyC (blocking)
  v
Apply dispatcher -> per-shard goroutine (ordered per shard)
  | decompress entries (bounded by proto.MaxEntrySize)
  | acquire the MaxApplyWorkers semaphore; sm.Apply(entries); release
  | callback.OnApplied: match entry.Key -> pending proposal -> complete;
  |   complete reads whose index is now applied
  | lastApplied.Store(last); automatic snapshot when SnapshotEntries or
  |   SnapshotLogBytes is reached (the step tick also checks SnapshotLogBytes)
  | commitPending.Store(false); notify step worker
```

Who may call a shard's `Peer` follows `commitPending`. While no commit is
pending (the flag is clear), the step worker owns the `Peer` alone and calls it
without a lock, except for `Tick`, which always takes `raftMu`. One exception is
the resume of a paused shard: `Engine.ResumeNode`, called by `Host.ResumeShard`
on the caller's goroutine, moves the `Peer` back to follower
(`Peer.RejoinAfterPause`) whether or not a commit is pending. It holds the write
lock of the step worker's `nodesMu`, which every step iteration holds for
reading, and the shard's `raftMu`, which keeps the commit worker out. While a
commit is pending, the step and commit workers share the `Peer`, and every call
that can overlap holds the per-shard `raftMu`; the step worker extracts no
further `Update` until the commit or apply worker that finishes the cycle clears
the flag. The few accessors that read published atomics (leader, term, membership)
need neither.

A full `commitC` (in memory mode, a full `applyC`) does not block the step
worker. Before `GetUpdate`, the worker checks the channel; when it is full it
sends that shard's free-order messages (`Peer.DrainFreeOrderMessages`:
heartbeats, `Ping`, `Quiesce`, pre-vote traffic, refusals that depend on no
saved state, `Replicate` once the term and vote are on stable storage, and a
`HeartbeatResp` whose step changed nothing that must be saved) so the shard's
followers and leader keep hearing from it, extracts no `Update`, and moves on to
the next shard. Ordered messages wait for a later cycle. The blocking send
with the `stopC` escape is reached only once the check has passed.

## Error handling and shard failure

The apply path is fail-fast: a terminal apply error takes the shard offline
immediately.

- On an `SM.Update` error or an entry decompression error (`failApply`): the
  batch's pending proposals fail through `OnProposalFailed`, `node.failed` is
  set on the first error with no retry counting, and an `ApplyError` is
  reported. `lastApplied` is not advanced: skipping the batch while advancing the
  watermark would silently diverge this state machine from its peers. When the
  state machine applied a prefix of the batch before the error, that prefix
  completes normally and `lastApplied` moves to its end.
- A panic in `Apply` is recovered, sets `node.failed` and reports an
  `SMPanicError`, with the same outcome.
- The step worker checks `IsFailed()` in `tick()` and `processReady()` and skips
  the shard. Recovery takes operator action: stop and restart the shard, or
  recover it from a snapshot.

There is no retry budget to configure.

A LogDB write failure in `SaveState` (retries exhausted, or shutdown during a
backoff) goes through `failBatchSaveState`: every node in the batch is marked
failed, `commitPending` is cleared, a `SaveStateError` is reported, and the
batch's pending proposals fail so callers do not wait for their deadline. The
node stays failed, because its Raft state advanced past stable storage. A
`Peer.Commit` failure (`failCommit`) is treated the same way and reported as a
`CommitError`: the processed marker has already moved, so the batch can never be
offered to the state machine again.

Three `SaveState` failures do not fail the whole batch. A write refused because
the barrier is sealed parks its shards until the unseal. A refusal the store
makes for one shard's update (a hard-state regression) is not retried and fails
that shard only; the other updates are written again one at a time. A failed
write of only an advanced commit index (the piggyback path) fails no shard: it is
logged and retried.

**What a failed caller is told.** A proposal that failed after it was handed to
Raft (a failed `SaveState`, commit or apply, or a committed batch discarded
unapplied) may still commit and apply, so its error is wrapped in
`*MaybeAppliedError` and still matches its own type and sentinel. A proposal
Raft refused before appending it (no leader, a transfer or config change in
progress, a config change before the leader has committed an entry of its term) gets the bare error. When the failure latch trips, every proposal and
read still pending on the shard is failed with `ErrShardFailed`: a proposal's
wrapped in `*MaybeAppliedError` if it was handed to Raft and bare if it was
still queued, a read's bare. Snapshot requests are answered
by the snapshot pool.

**Abnormal exits in user code.** Every long-lived goroutine that runs user code
(apply, commit and step workers, per-shard apply goroutines, snapshot pool
workers, the listener dispatcher, the key-rotation loop and the transport's
workers) runs under `supervise.Supervise`. A panic is recovered by the worker's
own loop; a `runtime.Goexit`, which `recover` cannot stop, is classified as
`supervise.ErrGoexit` and treated exactly as a panic, and the loop is restarted
on a fresh goroutine after the same 100 ms delay. What the step worker held at
the exit is settled, not lost: a proposal batch Raft never received fails with
`ErrDropped` (definite), one Raft had begun to handle fails with the exit's cause
wrapped in `*MaybeAppliedError`, and ReadIndex keys and undelivered read states
fail with `ErrDropped`.

## Key invariants

1. **One caller of the peer, one update in flight.** `Peer` is not thread-safe.
   While `commitPending` is false only the step worker touches it, except that
   `Tick` always runs under the node's `raftMu`. While it is true, the step,
   commit and tick calls that can overlap are made under `raftMu`; taking
   `raftMu` alone does not make a call from any other goroutine safe.
   `commitPending` limits a shard to one update in flight. While it is true,
   `tick()` still advances Raft's clock (except for a shard that is paused or
   held on a sealed log write), but `processReady()` does not call
   `GetUpdate`. It does not re-enqueue
   the shard, which would spin and starve the downstream workers.
2. **Ordered shutdown.** Per-tier stop channels and WaitGroups drain each tier
   before stopping the next. One shared `stopC` would let apply workers exit
   before commit workers finish forwarding.
3. **Blocking forward from commit to apply.** Persisted entries are sent to
   `applyC` with no escape on the commit tier's own stop; the send gives up only
   when the apply tier is stopping, which `Engine.Stop` does after the commit
   workers have exited. While it blocks, the worker still takes unload requests.
   Dropping persisted but unapplied entries would leave client proposals waiting
   forever.
4. **`Node.stopC` cancels snapshot work.** `Engine.Stop()` closes every node's
   `stopC` before stopping any tier.
5. **The apply worker joins every `SM.Apply`** before returning, so
   `Engine.Stop()` cannot return while a state machine is writing.

## Performance contract

Changes to the hot paths (append, replicate, apply) must be benchmarked before
merge with `make bench-compare` against a git ref (`BASELINE`, default `origin/main`); see
[benchmarking](../testing/benchmarking.md). A single `make bench-<pkg>` run cannot
answer the question. Comparisons with Dragonboat, etcd/raft and OpenRaft, with
the machine and date of every dataset, are in
[test/performance/README.md](../../test/performance/README.md).

Allocation counts (`B/op`, `allocs/op`) are deterministic for a build and are
stated here without qualification. Timings are properties of a machine and are
recorded only in the benchmark documents.

The target is 0 allocs/op on the uncompressed steady-state hot path with warm
pools; with compression on, 1 to 3 allocs/op.

```
Propose(cmd) -> EntryQueue.Add -> step worker -> Peer.Propose -> Peer.GetUpdate
  -> commit worker -> LogDB write -> fsync
  -> Transport.Send -> QUIC stream write
  -> apply worker -> StateMachine.Update -> response
```

### Allocation techniques

| Technique | Where | What it does |
|---|---|---|
| Zero-copy entry decode | `pkg/proto/entry.go` | 68-byte fixed header; `UnmarshalFrom` aliases `Entry.Cmd` into the source buffer. The receiver copies before reusing the buffer |
| Commit slots | `pkg/internal/engine/step.go` | `commitSlots` holds one reusable `commitItem` per shard; a pointer goes through `commitC` |
| Double-buffered messages | `pkg/internal/raft/raft.go` | `msgs` and `msgsBuf` swap roles each cycle |
| Reused sort buffer | `pkg/internal/raft/raft.go` | `tryCommit` sorts match indexes in the preallocated `matched` slice |
| Reused inbox buffer | `pkg/internal/engine/step.go` | one `inboxBuf` across all shard drains |
| Transport buffer pool | `pkg/internal/transport/quic.go` | `getBuf` / `putBuf`; buffers over 256 KB (`maxPoolBufSize`) are not pooled |
| ReadIndex ack bitfield | `pkg/internal/raft/raft.go` | acks are a `uint64` bitfield indexed through `replicaToBit` (built in `becomeLeader`, rebuilt by `rebuildReplicaToBit` on a mid-term membership change): one OR per response |
| LogDB group commit | `pkg/internal/engine/commit.go`, `convert.go` | one flat `[]logdb.Entry` sub-sliced across a batch: 0 B/op and 0 allocs/op in steady state |
| ReadyMap rotation | `pkg/internal/engine/ready.go` | two maps alternate as the live one; see below |

`SwapBuffer[T]` (`pkg/internal/queue/swapbuffer.go`) is on no hot path today;
the proposal path uses `EntryQueue[T]`.

### Compression

With `Config.EntryCompressionType = Snappy`, the leader compresses
`EntryNormal` payloads at proposal time (`handleLeaderPropose`); config changes
stay uncompressed. Incompressible data is left as is, and `EntryCompressFlag` is
OR'd into `Type`. `DecompressEntry` takes a `maxSize` to reject decompression
bombs. Separately, the transport Snappy-compresses each `MessageBatch` payload
when that makes it smaller, signaled by `FlagCompressed`.

| Stage | What | Direction |
|---|---|---|
| leader proposal | `Entry.Cmd` | compress |
| WAL write | stored compressed | pass-through |
| transport send (`sendBatch`) | `MessageBatch` payload | compress |
| transport receive | `MessageBatch` payload | decompress |
| apply worker | `Entry.Cmd` before the state machine | decompress |

With encryption on, the order is compress, then encrypt.

### Rate limiting and backpressure

**Per shard (`InMemRateLimiter`, `Config.MaxInMemLogSize`).** Tracks the
in-memory log size and follower reports, with hysteresis: limited when any
tracked size exceeds 100% of the limit, released when all are below 70%, with more
than `ChangeTickThreshold` (10) ticks between changes. It
also releases at once when every counted size is zero. A follower report not
refreshed within two report intervals is dropped (a follower reports once per
election timeout). Both limiters also count the log bytes the log store holds in
memory, when the store reports them. Mutations run on the Raft
goroutine; `IsLimited()` reads a published atomic.

**Global (`RateLimiter`, `HostConfig.MaxTotalInMemLogSize`).** Tracks the sum
across shards with lock-free atomics and a CAS loop that cannot underflow. It
guards against many shards each staying under their own limit while together
exhausting memory.

Both default to 0 (disabled). Every stage is bounded, so a slow stage pushes back
on the one before it:

```
Propose
  -> global limiter            ErrSystemBusy
  -> per-shard limiter         *BusyError
  -> proposalQ (256 entries)   full: ErrDropped
  -> step worker
  -> commitC (CommitCBufferSize)  full: step worker skips the shard, sends its
                                  free-order messages and retries
  -> LogDB.SaveState           fsync latency bounds throughput
  -> applyC                    full: commit worker blocks
  -> StateMachine.Update
```

### Read path

**ReadOnly bypass.** An update with no entries, state change or snapshot is
marked `ReadOnly` by `Peer.GetUpdate()`. The step worker delivers its
`ReadyToRead` inline through `OnReadyToRead` and skips the commit and apply
tiers and the LogDB write.

**Heartbeat batching.** Concurrent ReadIndex requests drained in one step cycle
share one heartbeat round; see [architecture](architecture.md#read-path-linearizable).

**LeaseRead.** With `Config.LeaseRead`, the leader records, per voter, the send
time of the newest heartbeat round it acked (`remoteLastAck`). The lease holds
while a quorum's acked rounds were sent less than `ElectionRTT - 2` ticks of real
time ago, less `MaxClockDrift` (default 1%), on the leader's monotonic clock, and only
acks whose promised vote window covers the lease count. A paused leader loses
the lease. A valid lease serves ReadIndex with no heartbeat round; otherwise the
heartbeat path is used. See
[raft-consensus](../raft-consensus/engineering.md#15-leaseread).

### Replication chunking

`sendAppend()` bounds the entry bytes in one Replicate message by
`Config.MaxApplyEntrySize` (default `config.MaxReplicationPayloadBytes`,
16,711,672 bytes, the most one transport frame can carry). To a follower in the
replicate state the leader pipelines chunks without waiting, up to 256
unacknowledged messages (`maxInflightMsgs`); each `ReplicateResp` frees slots and
sends more. To a follower in the probe state it sends one message and waits for
the answer.

### ReadyMap

One `sync.Mutex` guards the live map. `Set(shardID)` is one insert under the
lock. `Swap()` clears the alternate map outside the lock, exchanges pointers
under it, and returns the map that was live, which the caller iterates with no
lock held. `Swap` must be called only from the owning step worker, and the map
it returns is valid only until the next `Swap`, which recycles it with `clear()`.
`NewReadyMap` allocates three maps: the first `Swap` hands out the initial one
and rotation is between the other two from then on.

### Other hot-path structures

- **Cache-line padding.** `Node.commitPending` and `Node.lastApplied` are each
  padded to at least 128 bytes, the adjacent-line prefetch pair on x86 and ARM, so the
  step worker's reads and the apply worker's writes do not share a line.
- **`LogReader` term cache.** A fixed ring of `maxTermCacheEntries` (100,000)
  `(index, term)` pairs allocated once: O(1) append, O(log n) lookup and trim.
  Source: `pkg/logdb/reader.go`.
- **In-memory log compaction.** `inMemory` counts a `wastedPrefix` and compacts
  only when it is at least `entrySliceSize` (512) and at least twice the live
  length, so each copy is amortized against as much dead space as live data.
- **`Host.nodes` is a `sync.Map`** with an `atomic.Int64` count.
- **No-LogDB commit bypass.** The engine, run with no LogDB, has the step
  worker call `Peer.Commit()` and forward to `applyC`, skipping the commit
  worker. A `Host` always supplies a LogDB (`WithMemoryLogDB` is an in-memory
  one), so this mode is reachable only from engine-level code.
- **Proposal queue.** `EntryQueue[T]`, a double-buffered MPSC queue guarded by a
  `sync.Mutex`: producers hold it for one append, the consumer once per drain.
  Bounded at 256 entries; `Add` returns false when full.
- **Function-pointer dispatch.** Role-specific `stepFunc` and tick functions are
  set at role transitions, so `step()` does not switch on role per message.

### Transport

- **Connections.** A map of active connections under an `RWMutex`; dials are
  coalesced with `singleflight`. A cleanup pass every 30 s evicts dead
  connections and their pooled streams.
- **Stream pool.** Sharded over 16 buckets (`streamShardCount`). Heartbeats use
  stream 0; data uses `(shardID % (poolSize - 1)) + 1`, so heartbeats never queue
  behind a large Replicate. Lookup is double-checked: a read lock for an existing
  stream, a write lock with a re-check to open one. A peer that rejects a frame
  costs only that stream (`evictStream`); a write failure or dead connection
  evicts only the streams opened on that connection (`evictStreamsOwnedBy`), not
  those of one that has replaced it.
- **Send path.** `Send()` walks the messages once, deep-copies entries and
  snapshot references (breaking the alias with the step worker's reused
  buffers), resolves the target, and enqueues on that target's queues (data
  capacity 2048, heartbeat capacity 64) without blocking. A per-target
  `sendQueueWorker` drains them, heartbeats first, coalescing up to 16
  heartbeats or 256 data messages per batch, frames and optionally compresses
  each batch, and splits an oversized batch across frames. Sends to different
  peers proceed in parallel. A worker exits after `sendQueueIdleTimeout` (60 s)
  idle. See [quic-transport](../quic-transport/engineering.md#send-path).
- **Persistent heartbeat stream.** `dialAndPool()` starts
  `preOpenHeartbeatStream()` after connecting, so the first heartbeat skips a
  stream-open round trip.

## Configuration

`pkg/config` holds `HostConfig`, `Config` and `TransportConfig`. `SetDefaults`
fills zero fields and `Validate` checks them; `NewHost` and `StartShard` run
both. Full tables are in [api.md](api.md#configuration). The settings whose
default is a trap:

| Field | Default | Why it matters |
|---|---|---|
| `HostConfig.MaxTotalInMemLogSize` | 0 (disabled) | without it one client can grow the in-memory log until the process dies |
| `HostConfig.MaxWALDiskSize` | 0 (unbounded) | without it the WAL fills the volume and a failed `fdatasync` poisons the store |
| `HostConfig.NoSyncWAL` | false | tests and container benchmarks only; outside a test binary `Validate` refuses it with `ErrNoSyncWALOutsideTest`, in one it logs a warning |
| `HostConfig.KeyRotationInterval` | 0 | no scheduled rotation; 24h is a reasonable production value. Budget-driven rotation runs whenever a barrier is configured |
| `HostConfig.MaxRetainedEpochs` | 0 (no purge after a rotation) | see [seal-barrier](../seal-barrier/user.md) |
| `Config.SnapshotEntries` | 100000 | zero selects the default; use `config.SnapshotsDisabled`, and for manual snapshots only also set `Config.SnapshotLogBytes` to `config.NoLimit` |
| `Config.SessionExpiryEntries` | 100000 | zero selects the default; use `config.SessionExpiryDisabled` |
| `Config.CheckQuorum` | nil = on | always on; `config.BoolPtr(false)` is refused |
| `Config.PreVote` | nil = enabled | use `config.BoolPtr(false)` to disable; it logs a warning |
| `Config.OrderedConfigChange` | nil = enabled | no effect: membership changes are always serialised; `config.BoolPtr(false)` is accepted and logs a warning |
| `Config.MaxResponsesPerSession` | 128 | bounds cached responses per session, not sessions |
| `Config.LeaseRead` | false | requires `CheckQuorum` (`ErrLeaseReadRequiresCheckQuorum`) |
| `Config.Witness` | zero | bootstrap seed only; the live policy is replicated |
| `TransportConfig.MTLSConfig` | nil | required whenever the transport is enabled (`ErrMTLSConfigRequired`) |

There is no apply-retry setting, and adding one would be a defect.

## Test strategy

`make test` runs the unit suite and `make ci` is the gate. Per-package targets
are in each feature folder's `cli.md`.

| Layer | Command | Covers |
|---|---|---|
| unit | `make test` | every package, under the race detector (`go test -race ./...`, no build tags) |
| fuzz | `make fuzz-all` | every `Fuzz*` target of the host (`pkg`), proto, transport, waldb, seal, session, raft, batch, shamir, engine, revocation, kv and rsm packages |
| integration | `make integration-test` | real clusters in containers |
| linearizability | `make integration-test-linearizability` | observed histories are linearizable |
| I/O faults | `make ci-errfs` | the `test/errfs` harness |
| network faults | `make ci-netfault` | partitions, delays, drops |
| FIPS | `make verify-fips`, `make verify-fips-exempt` | approved-only enforcement inside the boundary (QUIC transport included), and `fips140=on` over `pkg/internal/transport/revocation` |
| benchmarks | `make bench-compare` | regression against a git ref (`BASELINE`, default `origin/main`) |

The host-level regression suites each encode a bug that was found once, and must
not be deleted in a refactor: `host_hardening_regression_test.go`,
`host_pending_lifecycle_test.go`, `host_state_regression_test.go`,
`host_api_regression_test.go`, `host_config_fault_regression_test.go`,
`messagehandler_hardening_test.go`.

**Coverage.** The Makefile floor is `COVER_MIN`, taken from
`COVERAGE_THRESHOLD ?= 91`: `make coverage` checks the
module total and holds every package under `pkg/` to the same floor
(`make coverage-packages` is its old name). CI gates both the total and every package at its
`COVERAGE_THRESHOLD` (90). Coverage runs without build tags, so the integration
and fault-injection suites do not count toward it.

**Rules for tests here:** no `time.Sleep` to wait for consensus (use the request
channels, listener notifications or diagnostic accessors), no assertion on a
latency histogram bucket, and no `WithNoSync(true)` in a durability test.

## Observability

The `Host` is where the collector, the logger and the event listener are
installed. Interfaces, the closed `reason` vocabularies, metric names and
alerting guidance are in [observability](../observability/engineering.md) and
[api.md](api.md#metrics).

Host-level introspection, separate from metrics:

```go
host.HealthCheck()                // *HealthStatus
host.NodeHostInfo(opt)         // *NodeHostInfo
host.ShardInfo(shardID)        // *ShardInfo, including ShardHealth
host.ShardCount()
host.ID(); host.NodeIdentity(); host.RaftAddress()
host.IsSealed(); host.IsDraining()
host.DiagRaftState / DiagPipelineState / DiagShardGates / DiagRemotes
```

The `Diag*` accessors are for incident response, not monitoring. Each returns a
typed struct (`RaftStateDiag`, `PipelineDiag`, `ShardGatesDiag`, `RemotesDiag`);
see [api.md](api.md#diagnostics).

## Cross-references

- [Usage](user.md): configuration, monitoring, tuning, disaster recovery
- [Compatibility and Upgrades](../compatibility/architecture.md): format versions
- [Raft protocol and engine pipeline](../raft-consensus/engineering.md)
- [Log storage](../log-storage/engineering.md): segment format, framing,
  compaction
- [Snapshots](../snapshots/engineering.md): save, transfer, recovery, integrity
- [State machines](../state-machines/engineering.md): `Open`, `Update`,
  `SaveSnapshot`, `RecoverFromSnapshot`
- [Testing infrastructure](../testing/infrastructure.md): fault injection,
  partitions, the linearizability suite
