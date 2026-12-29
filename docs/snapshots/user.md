# Snapshots — Usage

> **Status: NORMATIVE** · Scope: go-quicraft snapshot creation, streaming,
> import/export and re-encryption · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Snapshots happen on their own. You deal with them when you tune how often they
are taken, move one between machines, re-key one, or work out why a follower
keeps falling behind.

## Before you start

- Your state machine's `SaveSnapshot` and `RecoverFromSnapshot` must round-trip
  exactly. Nothing here can check that, and a mismatch shows up as a replica
  that recovers into the wrong state.
- Leave disk space under `<NodeHostDir>/snapshots/` (or the shard's `DataDir`).
  Each snapshot is a full image.
- With at-rest encryption on, the barrier must be unsealed for every snapshot
  operation. A sealed barrier fails the operation instead of falling back to
  plaintext.

## Set the cadence

```go
cfg.SnapshotEntries = 100000   // applied entries between snapshots
cfg.CompactionOverhead = 5000  // entries kept below the snapshot when the log is compacted
```

Zero does not disable snapshotting; it selects the default. To turn automatic
snapshots off:

```go
cfg.SnapshotEntries = config.SnapshotsDisabled // no snapshot by entry count
cfg.SnapshotLogBytes = config.NoLimit          // no snapshot by log size
```

Set both. When `MaxInMemLogSize` is set, `SnapshotLogBytes` defaults to half of
it and still triggers snapshots. With `config.NoLimit`, the shard is also left
out when the host asks shards for snapshots to stay under
`MaxTotalInMemLogSize`.

That costs more than "no snapshots": the log never compacts, snapshot
directories are never reclaimed, and old encryption keys can never be purged.
With the default log store, a per-shard barrier (`WithShardBarriers`) is never
used, because it covers only snapshots; a host-wide barrier still encrypts the
log. If you turn them off, calling `RequestSnapshot` is your job.

Snapshotting more often shortens recovery and compacts the log sooner, at the
cost of writing a full image more often. Snapshotting less often does the
reverse and makes followers more likely to need a full transfer instead of a
log replay. `CompactionOverhead` softens that: the entries it keeps let a
slightly-behind follower catch up from the log.

## Take a snapshot on demand

```go
index, err := host.SyncRequestSnapshot(ctx, shardID, quicraft.DefaultSnapshotOption)
```

`ExampleHost_SyncRequestSnapshot` in `pkg/example_snapshot_test.go` runs this
and checks that the returned index is non-zero.

If nothing has been applied since the last recorded snapshot, the call succeeds
with index 0: nothing is written, no event fires, and the last snapshot is still
current.

`RequestSnapshot` is the asynchronous form and returns a `*RequestState`. Only
one snapshot per shard runs at a time; a second request gets
`ErrSnapshotInProgress`. When a request has completed, the shard accepts the
next one. A call that returned early because its context ended does not stop the
save: a new request gets `ErrSnapshotInProgress` until that save finishes.
`ErrBusy` means that the host's snapshot queue is full; try again later.

To keep a different amount of log for this one snapshot:

```go
opt := quicraft.SnapshotOption{
    CompactionOverhead:         50000,
    OverrideCompactionOverhead: true, // required: without it the field is ignored
}
```

## Export a snapshot

To a directory, as part of taking one:

```go
opt := quicraft.SnapshotOption{ExportPath: "/var/backups/shard-1"} // absolute
index, err := host.SyncRequestSnapshot(ctx, shardID, opt)
```

This directory holds `snapshot.dat` and `snapshot.meta`. `ImportSnapshot` cannot
read it: for a backup you can restore, use the stream form below.

The directory is created if needed, and the snapshot is also written to the
normal snapshot directory, so log compaction still happens. Leave `Exported`
alone; it follows from `ExportPath`. `ExampleSnapshotOption_exportPath` in
`pkg/example_snapshot_test.go` runs this into a directory that does not exist
yet and checks that the snapshot file is written there.

If nothing has been applied since the last recorded snapshot, this form fails
with `*SnapshotFailedError` and writes no files. The last snapshot is still
valid: export it with `ExportSnapshot`.

To a stream, from the latest snapshot:

```go
err := host.ExportSnapshot(ctx, shardID, w)
```

The stream is a header, the plaintext snapshot data, and a trailer with the
data's length and a hash covering header and data. The trailer is written last
and only when the export succeeds, so the output of a failed export can never be
imported. On any error, discard what `w` received anyway.

The replica must have a snapshot: `ExportSnapshot` returns `ErrSnapshotNotFound`
before the first one. Call `SyncRequestSnapshot` first when you need a current
backup.

`ImportSnapshot` accepts at most 4 GiB of snapshot data, whatever the shard's
`MaxSnapshotSize` is, and refuses a larger artifact with
`*SnapshotTooLargeError`. The export does not warn you. If your snapshots can
exceed 4 GiB, do not rely on export and import as your only backup.

## Export a lost replica

`ExportSnapshot` needs a running shard. When no voter of a shard is healthy,
`quicraft.ExportLostReplica` makes the artifact from the store of a stopped,
lost replica instead. It needs no `Host` and starts no replica. go-quicraft ships
no command for it: call it from a tool of your application, as you do
`waldb.Repair`.

**The export can lack acknowledged writes.** What lay behind the damage, or only
on other replicas, is gone. It can also hold a write that was never
acknowledged, because it takes the whole readable log and not only the committed
part. The person who admits this is named in the call.

1. Stop every host of the shard, and keep every store as it is until the restored
   data has been read back. Work before any `waldb.Repair`: a repaired store may
   no longer show its loss, and the export then refuses it.
2. Compare the stores. A run without `Artifact` writes nothing and returns the
   facts:

   ```go
   facts, err := quicraft.ExportLostReplica(ctx, quicraft.LostExportConfig{
       WALDir: walDir, ShardID: shardID, ReplicaID: replicaID,
       DeploymentID: deploymentID,
       Barrier:      barrier, // unsealed; nil for a store without encryption
   })
   // facts.Term, facts.Index, facts.CommitIndex, facts.Cause, facts.Damage
   ```

   Choose the store with the highest `Term` and, among equal terms, the highest
   `Index`. A `CommitIndex` above `Index` counts committed entries that this store
   has lost. With `Damage`, a `CommitIndex` that is not above `Index` does not
   show that nothing committed was lost: a higher one may have been saved behind
   the damage.
3. Export that one, with the factory you pass to `StartShard`:

   ```go
   rec, err := quicraft.ExportLostReplica(ctx, quicraft.LostExportConfig{
       WALDir: walDir, ShardID: shardID, ReplicaID: replicaID,
       DeploymentID:       deploymentID,
       Barrier:            barrier,
       Artifact:           "/srv/restore/shard-7/lost.snap", // a new file
       CreateStateMachine: create,
       WorkDir:            "/srv/restore/shard-7-work", // empty or missing
       AdmittedBy:         operator, // the person you authenticated
       Reason:             "both other hosts burned out",
   })
   ```

   Give each export a directory of its own: the record of the admission,
   `data-loss-admission.json`, is written beside the artifact and never replaces
   another one. It is on disk before the artifact is complete. The call also
   returns it and logs it at ERROR. Put it in your application's audit log too:
   go-quicraft cannot check the name.
4. Import the artifact with `WithImportMembership` under a **new** replica ID, as
   the only member, on exactly one host that holds no data for the shard
   ([Import a snapshot](#import-a-snapshot)). Read the data back, then add the
   other replicas one at a time under new replica IDs. No replica returns under
   an old ID.
5. Remove `WorkDir`. It and the artifact hold application data in plaintext, also
   when the store was encrypted.

The replica's snapshot is read at the path its record names, so its
`NodeHostDir` or `DataDir` must be mounted where it was. The store directory must
be writable, because the call takes the lock a host takes. An on-disk state
machine must keep its data in the directory its `Open` gets, which is `WorkDir`
here. One that opens existing data elsewhere is refused with `ErrInvalidConfig`.
If the shard's snapshots have a barrier of their own (`WithShardBarriers`), pass
it as `SnapshotBarrier`.

Each refusal is a `*LostExportError` and leaves no artifact:

| `Refusal` | What to do |
|---|---|
| `LostExportDirInUse` | a host has the directory open (`ErrDirLocked`); stop it |
| `LostExportNoLoss` | the store shows no loss. After a repair that proves nothing: use the copy made before it. Otherwise start the replica as usual, and if the shard has lost its majority but this replica is sound, follow the [quorum-loss runbook](../multi-group-host/engineering.md#runbook-recovering-a-shard-that-has-lost-quorum) |
| `LostExportNothingStored` | the store holds neither a snapshot nor a log entry of this replica; check the IDs, or use another store |
| `LostExportGap` | entries are missing right above the snapshot, or at the start of the log, or the log is older than the snapshot; use another store or a backup |
| `LostExportSnapshotDamaged` | the snapshot file is missing or fails its recorded size or hash; use another store or a backup |
| `LostExportBarrier` | the barrier is missing, sealed or has another key |
| `LostExportWitness` | a witness holds no application data; use a voter's or an observer's store |
| `LostExportRetired` | `RemoveData` removed this replica for good |
| `LostExportNotAdmitted` | `AdmittedBy` or `Reason` is empty |

If the call ends with an error, it removes what it wrote beside the artifact. A
crash can leave both files; remove them. The import refuses an artifact that is
not complete. The call never empties `WorkDir`: after any error, and not only
after a crash, empty it before you run the call again.

## Import a snapshot

**Read this first.** An import replaces the replica's snapshot, membership and
log. Use it to restore a shard whose replicas are all lost. To replace one
replica of a shard that still has its majority, do not import:
[replace the replica under a new replica ID](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost).

An import needs the replica's record on this host. A host that has never run the
replica refuses it with `ErrShardNotFound`, whatever options you pass. Run these
steps on every replica:

1. Keep the artifact outside the host's `WALDir` and `NodeHostDir` and the
   shard's `Config.DataDir`.
2. On a fresh or wiped host, call `StartShard` as the shard was first started:
   the same replica ID, members, identities and `Config`, `DataDir` included. Do
   this one host at a time, with steps 3 and 4 before the next host, so that no
   quorum runs before the import.
3. Stop the shard on this host with `StopShard`. A running shard refuses the
   import with `ErrInvalidOperation`.
4. Import the artifact that `ExportSnapshot` wrote. Name the shard's
   `Config.DataDir`, or `""` if it has none:

   ```go
   err := host.ImportSnapshot(ctx, shardID, r,
       quicraft.WithImportDataDir(cfg.DataDir))
   ```

5. When every replica holds the import, call `StartShard` on each with the same
   `Config`. Each recovers from the imported snapshot.
6. Confirm with `ShardInfo`: `LastApplied` reaches the snapshot index and
   `Health` leaves `recovering`.

[Back up and restore](../multi-group-host/user.md#back-up-and-restore) covers the
backup side and the checks to make on the artifact first.
`ExampleHost_ImportSnapshot` in `pkg/example_snapshot_test.go` runs the sequence
on one host and reads the exported key after the restart.

The options:

- `WithImportDataDir` is a check. The replica's record decides where the data
  goes, and a value that contradicts it is refused.
- `WithImportMemberIdentities` supplies the node identity (what each node's
  `host.NodeIdentity()` reports) of any member the artifact has none for. On a
  host with a transport, every member needs one.
- `WithImportMembership` replaces the artifact's member list. It restarts
  exactly one replica, as the only member, on exactly one host.

  **This can lose acknowledged writes.** Any committed entry the artifact lacks
  is gone. Use it only when the lost replicas are gone for good, and follow the
  [quorum-loss runbook](../multi-group-host/engineering.md#runbook-recovering-a-shard-that-has-lost-quorum).
  Follow every step of it: it shows how to check that the artifact covers every
  entry the survivors stored. Do not
  remove any surviving replica's data before that check passes and you have
  read the restored data back.

  Pick a host that holds no data for the shard, and a replica ID the shard has
  never used. Start the shard there once so the host records the replica, stop
  it, then import. The artifact has no identity for a new replica ID, so a host
  with a transport refuses the import unless you supply this host's own:

  ```go
  alone := map[uint64]string{newReplicaID: addr}
  identities := map[uint64]string{newReplicaID: host.NodeIdentity()}
  cfg.ReplicaID = newReplicaID
  cfg.MemberIdentities = identities

  if err := host.StartShard(alone, false, create, cfg); err != nil {
      return err
  }
  if err := host.StopShard(shardID); err != nil {
      return err
  }
  if err := host.ImportSnapshot(ctx, shardID, r,
      quicraft.WithImportDataDir(cfg.DataDir),
      quicraft.WithImportMembership(alone),
      quicraft.WithImportMemberIdentities(identities),
  ); err != nil {
      return err
  }
  return host.StartShard(alone, false, create, cfg)
  ```

  Read the data back, then add the others one at a time as new replicas with
  new replica IDs. Never import with this option on a second host: each
  would run as a separate shard under the same shard ID. A list that names more
  than the importing replica, or a replica whose log goes past the snapshot, is
  refused with `*ImportMembershipUnsafeError`. 1.0.0-rc.2 has neither refusal and
  accepts both, so check them yourself there. Without the option the artifact's
  own member list is kept, which is what a restore of every replica needs.

The refusals are the safety net:

| Error | Means |
|---|---|
| `ErrShardNotFound` | this host has no record of the replica; do steps 2 and 3 first |
| `ErrInvalidOperation` | the shard is running on this host, this host holds data for more than one of its replicas, or a `RemoveData` is pending |
| `*ImportSnapshotDirExistsError` | a directory for this snapshot index already exists, and an import never overwrites one. It is not the snapshot this replica has recorded: move it out of the shard's snapshot tree, then import again |
| `*ImportSnapshotOutOfDateError` | the snapshot is not newer than the one this replica holds; it will not move you backwards. If an import failed after it recorded the snapshot, retry with the same artifact and options: the retry completes that import and is not refused |
| `*ImportDataDirMismatchError` | `WithImportDataDir` names a directory that is not this replica's |
| `*ImportLayoutUnknownError` | the replica's record does not say where its data lives; pass `WithImportDataDir` |
| `*ImportMembershipInvalidError` | the membership or identities cannot be used |
| `*ImportMembershipUnsafeError` | (not in 1.0.0-rc.2) `WithImportMembership` names more than the importing replica, or the replica's log goes past the snapshot |
| `*ImportWireVersionError` | (not in 1.0.0-rc.2) the shard's committed wire version is outside the versions this host speaks |
| `*ReplicaRetiredError` | this replica ID was retired by `RemoveData`; use a new one |
| `*SnapshotArtifactError` | the artifact is malformed, truncated, damaged or has no trailer. Nothing was adopted. A damaged payload also matches `ErrSnapshotCorrupt`. Also returned for a snapshot whose term is too close to the largest term. |
| `*SnapshotTooLargeError` | the artifact holds more than 4 GiB of data |
| `ErrSnapshotBarrierSealed`, `ErrShardBarrierUnresolved` | the shard's barrier is sealed or was not supplied; unseal or supply it and import again |
| `ErrDiskFull` | the host is out of disk space; free some and import again |

If you find yourself wanting to work around one of these, stop and check which
replica you are operating on.

## Re-key a snapshot

```go
epoch, fileSize, err := quicraft.ReencryptSnapshotFileSized(srcPath, dstPath,
    shardID, replicaID, index, srcBarrier, dstBarrier)
```

Both barriers must be unsealed. A nil barrier means that side is plaintext; a
sealed one is not plaintext and fails the call.

When the source has a `snapshot.meta` beside it, `dstPath` must not exist yet.
A destination that already holds a `snapshot.dat` is refused with a `*SnapshotDestinationError` that
names it and matches `fs.ErrExist`, before anything is written: re-key into a
fresh directory. A `snapshot.meta` already in that directory (a copy of the
source's) is fine; it is replaced whole, by rename, with one that describes the
re-encrypted data.

Name the destination file `snapshot.dat`. With another name, or when the source
has no `snapshot.meta`, the source is not checked against its record, no
`snapshot.meta` is written, and an existing destination file is replaced.

`shardID`, `replicaID` and `index` must be the identity the snapshot was sealed
under. They are part of what each frame authenticates, and there is no weaker
fallback.

**Record the returned epoch as the migrated snapshot's `Epoch`.** It is the
destination's lowest epoch across all frames, and the key-purge floor uses it
to protect every frame. **Record the returned `fileSize` as its `FileSize`**:
re-encryption changes the file's length whenever the framing differs
(plaintext to encrypted, encrypted to plaintext, or a different nonce size),
and the host checks the recorded size against `snapshot.dat` when it starts the
shard. In a WAL migration, `waldb.ReencryptSized` records both for you from
the hook's return values:

```go
snapFn := func(shardID, replicaID uint64, snap logdb.Snapshot) (uint64, uint64, error) {
    rel, err := filepath.Rel(srcNodeDir, snap.Filepath)
    if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
        return 0, 0, fmt.Errorf("snapshot %s is outside %s", snap.Filepath, srcNodeDir)
    }
    return quicraft.ReencryptSnapshotFileSized(
        filepath.Join(snap.Filepath, "snapshot.dat"),
        filepath.Join(dstNodeDir, rel, "snapshot.dat"),
        shardID, replicaID, snap.Index, srcBarrier, dstBarrier)
}
count, err := waldb.ReencryptSized(srcWAL, srcBarrier, dstWAL, dstBarrier, snapFn)
```

When `Config.DataDir` keeps snapshots outside the node directory, the hook
above refuses them; stage and swap that snapshot tree separately, with its own
source and destination roots.

Handle this case specifically:

```go
epoch, fileSize, err := quicraft.ReencryptSnapshotFileSized(srcPath, dstPath,
    shardID, replicaID, index, srcBarrier, dstBarrier)
if err != nil {
    var cnd *quicraft.SnapshotCommittedNotDurableError
    if errors.As(err, &cnd) {
        // The new snapshot.dat is at dstPath, sealed at cnd.Epoch with
        // length fileSize, but its snapshot.meta or the directory sync
        // failed. Record both to keep the key, then re-key again into a
        // fresh directory before using it.
        recordSnapshot(cnd.Epoch, fileSize)
    }
    return err
}
recordSnapshot(epoch, fileSize)
```

The usual `if err != nil { return err }` would drop that epoch, and the next
key purge could then orphan the snapshot's key.

## Tune snapshot transfer

```go
tc.MaxSnapshotReceiveRate = 256 << 20      // bytes per second, for each transfer
tc.MaxConcurrentSnapshotReceives = 4
tc.MaxSnapshotReceiveMemory = 1 << 30      // bytes
```

A recovering follower uses whatever bandwidth you allow. Snapshot transfers run
outside the stream pool, so they do not block ordinary replication, but they do
compete for the link.

A whole snapshot transfer is held in memory while it is received. With
n = `MaxConcurrentSnapshotReceives`, one sending host may use ceil(n/2) of the
n receive slots and the same share, ceil(n/2)/n, of `MaxSnapshotReceiveMemory`:
512 MiB at the defaults (n = 4, 1 GiB). A snapshot larger than that share is
refused on every attempt, and the follower that needs it cannot catch up. To
size the setting, take your largest snapshot and multiply by n/ceil(n/2), which
is about 2: keep the default concurrency and set `MaxSnapshotReceiveMemory` on
every host to more than twice the size of your largest snapshot, and make sure
the host has that memory. Validate refuses a value above 0 but below the memory
one largest chunk needs (`proto.MaxSnapshotChunkDataLen` plus 64 KiB); 0 selects
the default. The refusal is logged naming `MaxSnapshotReceiveMemory` and counted
in the rejected-transfers metric with the reason `memory_budget`.

## Watch the right things

1. **Time since the newest snapshot, per shard.** A shard that stopped
   snapshotting will not compact its log, and its old keys can never be purged.
   This matters most and is the one most often left off dashboards.
2. **Rejected snapshot transfers**, by reason.
3. **Any `ErrSnapshotCorrupt`**: a damaged or truncated snapshot, not a
   transient error.

## Troubleshooting

**`ErrSnapshotBarrierSealed`**: the barrier is configured but sealed. This is
deliberate: carrying on would copy ciphertext and record it as plaintext, or
store a snapshot unencrypted that must be encrypted. Unseal the barrier.

**`ErrSnapshotEncryptedBarrierUnavailable`**: an encrypted snapshot and no
barrier to open it. Usually a data directory moved to a node configured without
encryption, or with a different barrier.

**`*SnapshotTooLargeError`**: the state machine's output exceeds
`MaxSnapshotSize` (4 GiB by default), measured after compression and before
encryption, so the limit means the same with or without a barrier. Either your
state really is that large, in which case raise the limit, raise
`MaxSnapshotReceiveMemory` with it (see
[Tune snapshot transfer](#tune-snapshot-transfer)), and consider a
`DiskStateMachine`; or `SaveSnapshot` writes more than it needs. An import
returns it for an artifact with more than 4 GiB of data, and raising the limit
does not change that.

**`ErrSnapshotCorrupt` at recovery or start**: the snapshot data does not match
its recorded length and hash, or its metadata is missing or unreadable, so
nothing can vouch for it. There is no way to load it unverified. Remove the
replica from its shard and add it back under a new replica ID on empty storage
([Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)).

**`OnSnapshotRejected` with a non-nil `SnapshotInfo.Err`**: a request was
refused or abandoned, a `SaveSnapshot` panicked (the requester gets
`*SnapshotFailedError` wrapping `*SnapshotSavePanicError`), an inbound transfer
was rejected, or a recovery failed before your `RecoverFromSnapshot` was
called. None of these fails the shard; a rejected recovery is retried with
backoff. A save that returns an error fires no event: watch the WARN log line
or `OnSnapshotCreated` going quiet.

**`OnShardFailed` with `*SnapshotRecoveryExhaustedError`**: five recovery
attempts in a row failed before reaching your state machine. `Err` is the last
cause. Fix that cause (usually the barrier or a damaged artifact), then stop and
restart the shard. A failure or panic inside `RecoverFromSnapshot` fails the
shard on the first attempt.

**A snapshot fails to decrypt after losing trailing bytes**: that is the
truncation check working. Each frame records whether it is the last one, so a
snapshot that lost frames off the end, or had frames added, fails instead of
restoring a shorter state machine. Rather than repairing the file,
[replace the replica under a new replica ID](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost).

**Recovery succeeds but the state is wrong**: check that the shard, replica and
index match what the snapshot was sealed under. A mismatch normally fails
decryption, so wrong state without an error points at your
`SaveSnapshot`/`RecoverFromSnapshot` round trip.

**Old keys are never purged**: some snapshot operation left its epoch marked in
use. Every operation releases what it marks on every path, including error
paths, so a leak is a defect worth reporting.

**A follower keeps needing full transfers instead of log replay**: raise
`CompactionOverhead` so more log survives compaction, or snapshot less often.

**Snapshots stopped after setting `SnapshotEntries = 0`**: they did not stop;
zero selected the default. Use the two settings in
[Set the cadence](#set-the-cadence).

**A snapshot save stalls the cluster**: it should not. Snapshot work runs on its
own pool of workers, separate from consensus. If consensus stalls during a save,
look at disk saturation.
