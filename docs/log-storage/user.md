# Log Storage — Usage

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/logdb`, `pkg/logdb/waldb`,
> `pkg/logdb/memdb` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

You deal with log storage in three ways: choosing a store when you build a
`Host`, sizing and watching its directory, and recovering one that came back
damaged.

## Before you start

- Go 1.27.5 or later, and `github.com/jeremyhahn/go-quicraft` as a dependency.
- A directory on a filesystem whose `fdatasync` you trust. Everything below
  assumes it.
- A decision about block size if you will not use the default, because it
  cannot be changed later.

## First run

This program starts a one-replica shard on the default durable log, plaintext
and without a network. Add the module first:

```sh
go get github.com/jeremyhahn/go-quicraft/pkg@v1.0.0-rc.2
```

```go
package main

import (
	"log"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

func main() {
	cfg := config.HostConfig{
		WALDir:        "data/wal",      // the log
		NodeHostDir:   "data/nodehost", // host identity and snapshots
		RaftAddress:   "127.0.0.1:63001",
		ListenAddress: "127.0.0.1:63001",
		DeploymentID:  1, // must not be zero
	}
	host, err := quicraft.NewHost(cfg, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		log.Fatal(err)
	}
	defer host.Close()

	members := map[uint64]string{1: "127.0.0.1:63001"}
	err = host.StartShard(members, false, kv.NewMemoryCreateFunc(), config.Config{ShardID: 1, ReplicaID: 1})
	if err != nil {
		log.Panic(err)
	}
	for {
		if _, _, ready, err := host.ShardReadReady(1); err == nil && ready {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	log.Print("shard 1 is ready")
}
```

`NewHost` creates both directories. After the run, `data/wal` holds `LOCK`,
`WALFORMAT` and one directory for each log shard in use, here only `shard-1`.
The log of Raft shard 1 is in `shard-1/000000.log`. Run the program again and it
replays that log.

For a real node, encrypt the log ([Encrypt it](#encrypt-it)), configure the
transport ([Form a multi-node shard](../multi-group-host/user.md#form-a-multi-node-shard))
and set a disk ceiling ([Size the directory](#size-the-directory)).

## Choose a store

The Go blocks on this page are excerpts: `cfg`, `barrier`, `store`, `walDir`
and `blockSize` are your own values, and the first block shows three
alternatives, not one program.

```go
// Durable, the default. The log lives in cfg.WALDir; the barrier encrypts it.
host, err := quicraft.NewHost(cfg, quicraft.WithBarrier(barrier))

// In memory: tests, development, ephemeral nodes, benchmarks. Nothing survives a restart.
host, err := quicraft.NewHost(cfg, quicraft.WithMemoryLogDB(), quicraft.WithoutEncryption())

// Your own logdb.LogDB, or a WAL you opened yourself with non-default options.
host, err := quicraft.NewHost(cfg, quicraft.WithLogDB(store), quicraft.WithoutEncryption())
```

Every host states its at-rest encryption: `WithBarrier` or `WithShardBarriers`
to encrypt, or `WithoutEncryption` to store plaintext. `NewHost` refuses a host
that says neither (`ErrAtRestEncryptionUnspecified`) or both `WithoutEncryption`
and `WithBarrier` (`ErrAtRestEncryptionConflict`), so you never get plaintext by
leaving an option out. `WithShardBarriers` is a per-shard axis and combines with
either host-wide choice.

The default WAL takes one barrier. With `WithShardBarriers` and no
`WithBarrier`, `NewHost` fails with `ErrShardBarriersPlaintextWAL` unless you
pass a `LogDB` that encrypts per shard (`WithLogDB`). With both, the default WAL
encrypts the log under the host-wide barrier, and the per-shard barriers cover
snapshots only.

The host's barrier is wired only into the default WAL. If you pass your own
store together with `WithBarrier`, that store must itself report that it is
encrypted (or that it is in memory), or that its host-wide route writes through
that same barrier, or `NewHost` fails with `ErrBarrierPlaintextLogDB`. Open the
WAL with the same barrier; this holds too while the barrier is in plaintext
mode (unsealed under the no-encryption strategy, `IsPlaintextMode()`):

```go
store, err := waldb.Open(walDir, waldb.WithBarrier(barrier))
host, err := quicraft.NewHost(cfg, quicraft.WithBarrier(barrier), quicraft.WithLogDB(store))
```

## Size the directory

| Setting | Default | Change it later? |
|---|---|---|
| block size | 32 KiB | **No.** Fixed for the life of the directory; `Open` refuses a different value instead of destroying the log. If you deviate, match the filesystem block size (4096 for ext4). |
| segment size | 64 MiB | Yes, safely, on a populated directory. It only moves future rotations. For thousands of shards, 256–512 MiB. At most 4 GiB − 1. |
| shard count | 16 | No, and it is not configurable. |

The default WAL uses the default sizes. To use others, open the WAL yourself
and pass it with `WithLogDB`:

```go
store, err := waldb.Open(walDir,
    waldb.WithBarrier(barrier),
    waldb.WithMaxFileSize(256<<20),
)
```

`ExampleOpen` in `pkg/logdb/waldb/example_test.go` compiles this open, saves
one update, reopens and reads the state back, with checked output.

Set a disk ceiling. Without one, the WAL fills the volume and the first sign is
`fdatasync` returning ENOSPC, which stops the store until a restart:

```go
cfg.MaxWALDiskSize = 50 << 30 // bytes
cfg.EventListener = &config.EventListener{
    OnLogDBDiskWarning: func(info config.DiskInfo) { /* alert: 85% used */ },
    OnLogDBDiskFull:    func(info config.DiskInfo) { /* page: 90% used */ },
}
```

`MaxWALDiskSize` and the two callbacks apply only to the WAL that `NewHost`
opens itself. With `WithLogDB` the host does not watch the disk, refuses no
proposals for it and does not call them. Give a WAL you open yourself its own
ceiling with `waldb.WithDiskMonitorOpts(maxBytes, ...)`, and its alerts with
`waldb.WithOnWarning` and `waldb.WithOnFull` in the same call. That ceiling
refuses writes at 95%, which fails the shard; proposals are not refused at 90%
first.

The ceiling is compared with the used space of the whole filesystem holding the
WAL (Linux `statfs`), not with the WAL's own size, so other files on the volume
count against it. On other systems usage always reads as zero, so the ceiling
has no effect there. Two thresholds apply:

- **90%: proposals are refused.** The host samples usage every 10 proposals;
  at 90% of the ceiling or more, `Propose`, `ProposeWithSession` and snapshot
  imports fail with `quicraft.ErrDiskFull`, `OnLogDBDiskFull` fires once and
  `HealthCheck` reports `DiskOK` false. The shard keeps serving reads.
  Proposals resume once a sample sees usage below 90%.
- **95%: the WAL refuses writes.** The WAL samples usage every 100 writes;
  at 95% or more it refuses the write with `waldb: disk full`. Once it has
  refused, it samples on every write until usage is below 95%. An entry that
  cannot be persisted must not be acknowledged, so the shard that issued the write
  fails (`OnShardFailed`) and must be restarted once space is freed.

Because the proposal threshold sits below the WAL's and the host samples ten
times as often, a workload driven by this host's proposals is refused before
the WAL fills. The shard still fails when the WAL reaches 95% first, which
happens when:

- usage jumps from below 90% to 95% or more between two proposal samples
  (another process filling the volume, a large snapshot, a large batch);
- the replica writes without proposing: a follower persisting the leader's
  entries, or a node catching up, samples only through the WAL.

Size `MaxWALDiskSize` so that 5% of it covers the volume's growth between
samples, and alert on both events: `OnLogDBDiskWarning` (85%) and
`OnLogDBDiskFull`. Two cases raise only the full event, never the warning
before it, so a handler of the warning alone misses them: the proposal gate at
90%, which samples ten times as often as the WAL and can see usage pass 90%
before a WAL sample has seen it pass 85%, and usage that jumps past 95% between
two samples.

## Limit the memory the log uses

Every live log entry is also held in memory, so the log's memory grows until a
snapshot lets it be compacted.

With a store that implements `logdb.LogMemoryReporter`, as the built-in stores
do, the two byte limits below count the entries that are not applied yet and
the log the store holds, applied entries included. With any other store, and in
v1.0.0-rc.2, they count only the entries that are not applied yet: an applied
entry leaves the count, but the store keeps it in memory until compaction. The
limits refuse new proposals; they are not a hard cap on the memory of the host.
Messages waiting to be sent to peers are not counted, so leave room for them.
`HostConfig.MaxSendQueueSize` (off by default, not in v1.0.0-rc.2) limits the
messages queued for each peer.

| Setting | Default | Effect |
|---|---|---|
| `Config.MaxInMemLogSize` | 0, off | bytes of log one shard may hold, counted as described above; above it proposals fail with `quicraft.ErrBusy` |
| `HostConfig.MaxTotalInMemLogSize` | 0, off | the same limit over all shards of the host; above it proposals fail with `quicraft.ErrSystemBusy`. When the stored log of all shards reaches half of it, the shard holding the most is asked for a snapshot (not in v1.0.0-rc.2) |
| `Config.SnapshotLogBytes` (not in v1.0.0-rc.2) | half of a set `MaxInMemLogSize` and at least 1, otherwise off | bytes the log store holds for one shard, applied entries included, at which the shard asks for a snapshot. Must be below a set `MaxInMemLogSize`, or `config.NoLimit` to turn this trigger off; a one-byte `MaxInMemLogSize` allows a trigger of 1 |
| `Config.SnapshotEntries` | 100,000 | applied entries between automatic snapshots |

`config.NoLimit` states explicitly that a limit is off. A set limit has no
minimum. Keep a snapshot trigger on (`SnapshotEntries` or `SnapshotLogBytes`)
when you set a byte limit: only compaction frees the memory of applied entries.
Both byte triggers, `SnapshotLogBytes` and the one at half of
`MaxTotalInMemLogSize`, need a log store that implements the optional
`logdb.LogMemoryReporter`. The built-in stores do. With a custom store that does
not, they never ask for a snapshot, so keep `SnapshotEntries` on.

With a store that implements `LogMemoryReporter`, a byte limit also shortens the
log kept after compaction (not in v1.0.0-rc.2). Compaction keeps
`CompactionOverhead` entries, or fewer when those hold more than a quarter of
`MaxInMemLogSize` or half of `SnapshotLogBytes`, whichever is less. A snapshot
asked for by `MaxTotalInMemLogSize` can keep less still. A follower that is far
behind may then need a snapshot sooner.

`Config.SnapshotLogBytes`, `HostConfig.MaxSendQueueSize` and `config.NoLimit`
are all in `v1.0.15-alpha` and later `v1.0.N-alpha` tags. The release
that [First run](#first-run) installs, v1.0.0-rc.2, does not have them, and code
that names them does not compile against it. There, leave a limit at 0 to turn it
off.

## Encrypt it

The barrier must be initialized and unsealed before the WAL opens. A sealed
barrier fails the open with `ErrBarrierContextUnresolved`. Keys, epochs and
rotation are covered in [the seal-barrier guide](../seal-barrier/user.md). What
matters on this side:

- Rotation needs nothing from you. Each record carries its epoch, so older
  records keep reading after a rotate.
- Before purging old keys, ask the store for its floor (`MinLiveEpoch`, or
  `MinLiveEpochForBarrier` per tenant). With the per-tenant form,
  `known == false` means the store cannot account for that barrier at all. It
  never means "no constraint". Treat it, and any error, as "do not purge".
- Check what the store reports (`AtRestProtection()`) rather than assuming it is
  encrypted because you passed a barrier.
- Changing the sealing strategy across a restart while the WAL holds records is
  not supported. Re-encrypt into a new directory with `waldb.Reencrypt` and swap
  it in. The node must be stopped, and you must supply the callback that
  re-encrypts the snapshot files, which are not in the WAL. Use
  `waldb.ReencryptSized` when the re-encrypted snapshot files can change length,
  which moving between plaintext and encrypted does.

## Instrument it

`quicraft.WithMetrics(collector)` wires the write, fsync and compaction latency
of the default WAL into your collector. For a WAL you open yourself, also pass
`waldb.WithMetrics(collector)` to `waldb.Open`. Write and fsync latency are the
pair worth graphing: together they tell "the disk is slow" apart from "the pipeline is
slow".

## Remove a replica's data

`host.RemoveData(shardID, replicaID)` retires that replica ID on this host for
good. The store refuses any later write for it, and the host refuses to start
it again (`ErrReplicaRetired`). To bring that member back, add it under a **new**
replica ID. Reusing the old ID could let it vote twice in one term, because its
vote history was removed with its data.

## Recover a damaged segment

On open, the store cuts off an interrupted write at the end of the last
segment. Nothing in such a write was ever acknowledged. It syncs the directory
first; if that fails, the open fails with a `*waldb.DirSyncError` and nothing is
cut. Fix the disk fault and open again. The store never discards
acknowledged data on its own: when it finds damage it cannot explain as an
interrupted write, it refuses to open and says why:

- `ErrMidSegmentCorruption` or `ErrNonFinalSegmentCorruption`: damage below
  records that were already acknowledged.
- `ErrAcknowledgedDataLost`: only records of the last, unsynced write survive
  above the damage, but the damage starts below what had already been
  acknowledged. A power cut cannot do that; failing media or tampering can.
- `ErrRecordSequenceRegression`: bytes this log cannot have written.

**First choice: replace the replica.** Make sure the rest of the cluster holds
a quorum, stop the node, and put a new replica, with a new replica ID, on empty
storage, in the place of each of its replicas; see
[Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost).
The new replica catches up from its peers and loses nothing they hold.

**No peers: export the lost replica, then a new replica.** When no other voter of
a shard is healthy, this store is the source. Every replica in the cut log shard
has lost acknowledged entries, and none of them goes on under its old replica ID.
The replicas of the other log shards are not touched.

1. Stop the node and copy the data directory. Do this before a repair: a repaired
   store may no longer show its loss, and the export then refuses it.
2. For each shard whose replica was in the damaged log shard, call
   `quicraft.ExportLostReplica`
   ([Export a lost replica](../snapshots/user.md#export-a-lost-replica)). It reads
   the same clean prefix a repair keeps, changes nothing, and records who admitted
   the loss in `data-loss-admission.json` beside the export.
3. Import each export under a new replica ID as the only member, as the
   [quorum-loss runbook](../multi-group-host/engineering.md#runbook-recovering-a-shard-that-has-lost-quorum)
   describes. Then add the other members again.
4. Keep the copy of step 1 until the restored data has been read back.

**Authorized repair** makes the directory open again for the shards of the other
log shards. It gives back no replica of the cut log shard: these are lost. Do not
start them again; remove them and bring each back under a new replica ID. Repair
cannot be undone. Planned (#1463): the start of a replica in the cut log shard is
refused.

With the node stopped:

```go
var corrupt *waldb.SegmentCorruptionError
if errors.As(openErr, &corrupt) {
    res, err := waldb.Repair(walDir, waldb.RepairTarget{
        ShardIndex: corrupt.ShardIndex,
        SegmentID:  corrupt.SegmentID,
        TruncateAt: corrupt.CleanEnd,
    }, waldb.WithBlockSize(blockSize))
    // res.RecordsKept, res.BytesDiscarded, res.SegmentsDeleted
}
```

`ExampleRepair` in `pkg/logdb/waldb/example_test.go` runs this end to end:
it damages a segment, matches the `*SegmentCorruptionError` from `Open`,
repairs, and reopens on the entries before the damage, with checked output.

Pass the block size the directory was written with. `Repair` refuses a segment
that is not damaged (`ErrRepairNoCorruption`), an offset other than the one the
error named (`ErrRepairOffsetMismatch`), and a shard index that does not exist
(`ErrRepairShardOutOfRange`). It fails with `quicraft.ErrDirLocked` while the
node still has the directory open. Those refusals stop you truncating the wrong
thing. Everything above the offset is lost, in that segment and in every later
segment of the log shard, which `Repair` deletes. That can include the newest
vote records in that shard.

Two consequences to plan for:

- **The cut reaches more than one group.** A WAL shard holds every group with
  the same `shardID % 16`. All of them lose what was above the offset.
- **A compacted group may need its snapshot back.** If the cut removed the record
  of the snapshot its log was compacted to, repairing again does not help.
  `StartShard` then fails with a `*quicraft.HostInitError` that wraps
  `logdb.ErrLogGapDetected`, and applies nothing. This store can give no export.
  Restore the shard from an exported snapshot made earlier
  ([snapshots](../snapshots/user.md)) whose index is at or above the index the
  log is compacted to; with peers, replace the replica with a new one. The error reports only a lower bound of that index (the
  snapshot index + 1); to read the exact index, open the stopped node's WAL with
  `waldb.Open` and call `(*waldb.DB).CompactedTo(shardID, replicaID)` before you
  choose the snapshot to import. An exported snapshot below that index is imported without
  an error, but the next start is refused again. The import refuses to overwrite
  a snapshot directory it did not create, so remove the directory a lost
  snapshot record named before importing a snapshot at the same index.

## Test against I/O failures

```sh
make test-waldb     # the WAL
make test-logdb     # the interface, conformance suite and in-memory store
make ci-errfs       # injected I/O errors
make fuzz-waldb     # record and segment decoding
```

Pass your own `waldb.FS` with `waldb.WithFS` to inject failures in your tests.

Do not use `waldb.WithNoSync(true)` (or `cfg.NoSyncWAL`, which is refused
outside a test binary with `config.ErrNoSyncWALOutsideTest`) to make a durability
test pass. It skips every sync, so nothing is ever acknowledged and recovery may
truncate anywhere. A test that needs recovery to keep acknowledged data must let
the syncs run.

## Troubleshooting

**`ErrDirLocked` on open**: another `Host` or another process has the directory
open. Stop it. Do not delete `LOCK`: the lock is held by the process, not by the
file, and is released when the process ends.

**`ErrDBPoisoned`**: an `fdatasync` failed, a failed write could not be
rolled back, or the flush of a shard directory after segments were deleted
failed (a compaction, the reclaim after `RemoveNodeData`, or the purge of
removed replicas at open, which then fails the open), so no later write can
be proven durable. `RemoveNodeData` itself still returns nil in that case: the
node is removed, and the next write reports the error. Every write is refused
and the process must restart; there is no in-process reset. Do not treat it as
transient: after a failed `fdatasync` the kernel may have dropped the data
while marking it clean. Check the disk.

**`ErrDiskFull`**: the disk ceiling was reached and proposals are refused on
purpose. Free space or raise `MaxWALDiskSize`.

**`ErrWALGeometryMismatch` on open**: the block size differs from the one the
directory was written with. Change it back; the error names both values.

**`ErrWALFormatMalformed` or `ErrWALFormatMissing` on open**: malformed means
the `WALFORMAT` file is damaged. Missing means segments exist without it, or it
holds only zeros: an incomplete copy does that, and so does a build older than
the file (next entry). If a copy of the directory left the file out or damaged
it, make the copy again in full. Otherwise replace each of the node's replicas
under a new replica ID
([Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)).

**`ErrWALFormatUnsupportedVersion` or `ErrUnknownPayloadType` on open, or
`ErrWALFormatMissing` after an upgrade**: the
directory was written by a build with a different on-disk layout. An older build
does not read what a newer one wrote: after a downgrade, start the newer build
again. After an upgrade across a boundary the [notes by release](../compatibility/user.md#upgrade-notes-by-release)
mark as a wipe, wipe and restore the whole cluster by the
[cold upgrade](../compatibility/user.md#upgrade-path), never one node at a
time. For a single node whose directory was written elsewhere, stop the node
and replace each of its replicas under a new replica ID
([Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)).
If the WAL was encrypted, `ErrUnknownPayloadType` can also mean it
was opened without its barrier: supply the barrier first.

**`ErrRetiredRegistryMalformed` on open**: the record of removed replicas is
damaged. Do not delete it to get the node up; that would let removed replica IDs
back in. Restore it, or replace each of the node's replicas under a new replica
ID ([Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)).

**`ErrCompactionFloorsMalformed` on open**: a log shard's `COMPACTED` file is
damaged. Do not delete it: it records how far the log was compacted. Replace
each of the node's replicas under a new replica ID
([Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)).

**`ErrLogGapDetected`**: the stored log has a hole where you asked to read. It
is reported instead of returning a shorter result, because a silently short read
is a hole nobody downstream can see. `StartShard` also returns it, inside a
`*quicraft.HostInitError`, when the log is compacted past the recorded snapshot
or no snapshot is recorded for it, as a repair can leave it. Replace the replica
with a new one, or, with no peers, restore the shard from an exported snapshot
made earlier ([Recover a damaged segment](#recover-a-damaged-segment)).

**`ErrEntriesBelowCompactionFloor`**: a write tried to store entries the log has
already compacted. The whole batch is refused, not trimmed.

**`ErrCompacted` on a read**: those entries were compacted away. A follower that
needs them needs a snapshot; see [the snapshots guide](../snapshots/user.md).

**A decrypt failure on open**: fatal by design, since skipping the record would
lose data silently. Check that the barrier is the one that wrote the directory.

**Reads are slow**: they never touch the disk. Slow reads mean the live log has
outgrown memory, so compaction is not keeping up.

**Writes are slow on one shard only**: shards fsync independently, so one slow
shard reflects its own Raft groups' write rate, not the store as a whole.
