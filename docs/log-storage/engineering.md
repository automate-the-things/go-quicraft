# Log Storage — Engineering Contract

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/logdb`, `pkg/logdb/waldb`,
> `pkg/logdb/memdb` · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Import paths:

- `github.com/jeremyhahn/go-quicraft/pkg/logdb`: the `LogDB` interface and the
  storage-layer types
- `github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb`: the durable sharded-WAL
  implementation
- `github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb`: the in-memory
  implementation

Design rationale, rejected alternatives and the scope fence are in
[architecture.md](architecture.md). The call surface is in [api.md](api.md).
This document is the implementation contract behind both.

## The LogDB contract

`logdb.LogDB` is a supported extension point. Implementations must be safe for
concurrent use, and every implementation must meet the same contract so the
engine behaves identically on any of them. `memdb.MemDB` and `waldb.DB` are
both held to it by `pkg/logdb/conformance_test.go`.

- **`SaveState`** persists a batch atomically per Raft shard. It must not retain
  the caller's `Entry.Cmd` arrays. An `Update` whose first entry is at or below
  the node's compaction floor fails the whole batch with
  `*EntriesBelowCompactionFloorError` (`ErrEntriesBelowCompactionFloor`), before
  anything is written. So does a hard state that goes back: a lower term than
  the stored one, or another vote in the same term once a vote is set. The error
  text starts `logdb: hard state goes back` and names the shard, the replica and
  both states. A lower commit index is allowed. A snapshot in an `Update` is persisted exactly as
  `SaveSnapshot` would persist it when its `Index > 0` and it is newer than the
  stored one; a stale one is ignored. Its index and term are checked against the
  protocol bound first (`Snapshot.CheckBounds`, which returns
  `proto.ErrLogIndexOutOfRange` or `proto.ErrTermOutOfRange`).
- **`IterateEntries`** returns `[low, high)`. `low >= high` returns the input
  unchanged. `low` at or below the compaction floor is `ErrCompacted`, which is
  what makes Raft fall back to `InstallSnapshot`. An unknown node, or a range
  holding no entries, is `ErrUnavailable`. A stored range that does not start at
  `low`, or has an interior hole, is `ErrLogGapDetected`: a short result would
  be a Log Matching violation handed to a follower with a nil error. Each entry
  costs `EntryOverheadBytes + len(Cmd)` against `maxSize` (0 is unlimited);
  iteration stops before the entry that would cross it, but an entry is always
  appended while the result slice is empty. Returned `Cmd`s must not alias the
  store (`CopyEntryCmd`). On an error the whole result is discarded.
- **`EntryRange`** returns the first index and the contiguous span
  `last - first + 1`, or `(0, 0, nil)` when there are no entries. A stored count
  that disagrees with the span is `ErrLogGapDetected`, never a short length.
- **`ReadState`** returns the hard state and the membership of the latest stored
  snapshot (an empty `Membership` when there is none), or `ErrNoState`.
- **`RemoveEntriesTo`** raises the compaction floor. A floor at or below the
  current one is a no-op. The floor is monotonic.
- **`SaveSnapshot`** refuses an index of 0, or one at or below the stored
  snapshot, with `ErrSnapshotOutOfDate`, and applies the same bound check.
- **`RemoveNodeData`** removes a node's data and retires its
  `(shardID, replicaID)`. From then on `NodeRemoved` reports `true`, across
  restarts, and `SaveState` (the whole batch), `SaveSnapshot`, `SaveBootstrap`,
  `RemoveEntriesTo` and, where implemented, `SaveLogHold` refuse the node with
  `ErrReplicaRetired`. The host
  refuses to start or import a retired replica.
- After `Close`, every method that returns an error returns `ErrClosed`; `Name`
  and the `LogMemoryReporter` methods have none to return. Two exceptions: a
  second `Close` returns nil, and `waldb` checks the hold passed to `SaveLogHold`
  first, so an invalid one is `ErrInvalidLogHold`.

### Storage-layer types

These field lists are complete. A backend that persists only some of them
compiles and fails silently at runtime; the notes say what breaks.

**`Entry`**: `Index`, `Term`, `Type`, `Key` (proposal completion key),
`ClientID` (0 means not session-managed), `SeriesID`, `RespondedTo`, `OwnerID`
(the principal the embedder declared for the session; 0 means none), `Cmd`.

`Key`, `ClientID`, `SeriesID` and `RespondedTo` must be persisted, or session
deduplication, and with it at-most-once delivery, breaks across a restart.
Dropping `OwnerID` fails more quietly. It feeds the deterministic per-owner
session cap (`MaxSessionsPerOwner`), and 0 is both "no owner" and what a dropped
field decodes to, so the replica lifts the cap on every replayed entry and
admits registrations its peers refuse.

`EntryOverheadBytes` (84) equals `waldb`'s per-entry record header and must
track it exactly, so the same `maxSize` admits the same entries on every
backend.

**`State`**: `Term`, `Vote`, `Commit`, `VoteWindow`. `VoteWindow` is the vote
window, in nanoseconds, this replica may still owe a leader's read lease. A
backend that drops it brings a restarted replica up owing nothing, so it can
help elect a new leader while an old leader still counts its acknowledgement
toward a lease.

**`Membership`**: `ConfigChangeID`, `MaxWitnesses`,
`RequireFullReplicaMajority`, `SessionExpiryEntries`, `MaxTotalSessions`,
`MaxResponsesPerSession` (a response-cache depth, not a session count),
`MaxSessionsPerOwner` (0 disables it), `WireVersion` (the shard's committed
wire version, 0 when never switched), `Addresses`, `Observers`, `Witnesses`,
`Removed`, `Identities`, `RemovedIdentities`.

- The witness and session-policy fields are replicated state, not local
  configuration. The deterministic apply path reads them, so a replica that
  evaluates a different value diverges its state machine with every Raft
  invariant intact.
- `MaxTotalSessions` is non-zero in every committed policy, which makes it the
  marker for "a session policy was recorded at all". That lets
  `SessionExpiryEntries == 0` keep its own meaning: expiry disabled.
- `Identities` is the committed node identity per replica, across every role.
  A replica that rebuilds its configuration from a snapshot whose log was
  compacted past the configuration entries learns identities only from this
  record. Drop it and, on a host with a transport, every member is missing an
  identity: their messages are refused and the shard stops making progress.
- `RemovedIdentities` is the identity a removed replica held when its removal
  committed, and is the deny-list checked against the authenticated connection
  identity. Its keys are a subset of `Removed`'s. Dropping it revokes a
  revocation: the replica forgets which keypairs it ejected and readmits a
  decommissioned node that still holds a valid certificate.

**`Snapshot`**: `Index`, `Term`, `Membership`, `Filepath`, `FileSize`,
`OnDiskIndex`, `Epoch` (barrier epoch, 0 for plaintext), `Compression`.
`Compression` describes the artifact, not the writer's configuration: every
recovery path builds its reader from this field, never from
`Config.SnapshotCompressionType`, or an artifact written before a configuration
change is decoded wrongly. The zero value is `config.NoCompression`.

**`Bootstrap`**: `Addresses`, `Join`, `Type`, `DataDir` (the shard's
`Config.DataDir`; empty when the shard roots under `NodeHostDir`). `""` is a
meaningful value, so a `LogDB` backend persists `DataDir` in every bootstrap
record; a record that cannot state it is not a valid record.

**`Update`**: `ShardID`, `ReplicaID`, `State`, `Entries`, `Snapshot`.

**`LogHold`**: `Index`, `Term`, `Cause`. Stored only by a backend that
implements `LogHoldStore`; see the [log hold record](#record-layouts).

### Optional interfaces

The engine finds these by type assertion; semantics and the fail-safe table are
in [api.md](api.md#optional-interfaces). `waldb.DB` implements
`AtRestProtectedLogDB`, `EpochAwareLogDB`, `PerBarrierEpochAwareLogDB`,
`LogHoldStore` and `LogMemoryReporter`. `memdb.MemDB` implements
`AtRestProtectedLogDB` (reporting `AtRestNonDurable`), `LogHoldStore` and
`LogMemoryReporter`.

- `LogMemoryReporter` feeds admission. The shard limiter adds
  `LogMemory(shard, replica)` to its unapplied bytes, and the host limiter adds
  `TotalLogMemory()` to its own, on every limit check: both are atomic loads
  with no lock, so a check never waits on an `fdatasync`. An entry not yet
  applied is counted twice, once unapplied and once stored; the limit is
  conservative by that much. A follower's report to its leader carries the
  same sum.
- `MinLiveEpoch` is what keeps the snapshot pool from purging a DEK that a live
  WAL record still needs; purging it would make the next recovery fail with
  `*WALDecryptError`.
- `BarrierShardEnumerator` is an extra, stricter check for a multiplexing
  backend: when it answers, the snapshot pool declines to purge a barrier while
  any shard mapped to it is unloaded. It is not what protects a stopped shard.
  The pool accounts for every unloaded shard through `ListNodeInfo` and
  `GetSnapshot`, which every `LogDB` has, and declines to purge when
  `ListNodeInfo` fails.
- `AtRestProtection` exists because `waldb.DB` satisfies the per-barrier
  interfaces whether or not it was opened `WithBarrier`, so a type assertion
  alone would accept a store writing every command in the clear. A store with
  no barrier reports `AtRestUnprotected`; one whose barrier is in plaintext mode
  (`StrategyNone`) reports `AtRestHostRouted`, so the host accepts it only where
  the route is declared: under `WithoutEncryption`, or under `WithBarrier` with
  that same barrier. The answer must not depend on what is stored: an empty
  encrypted store reports `AtRestBarrierEncrypted`.
- `AtRestHostRouted` is also what a multiplexing LogDB reports: each record goes
  either through a dedicated per-shard barrier or through one host-wide route
  that may be plaintext. The host judges the host-wide route against its own
  declaration and checks each per-shard barrier by identity at `StartShard`
  (`ErrShardBarrierLogDBMismatch`).
- `logdb.SameBarrier(a, b any) bool` is how barrier handles are compared. No
  barrier interface requires a comparable dynamic value, so `==` or a map key
  panics when the value holds a slice, map or func; `SameBarrier` never panics.
  It is true only for the same pointer of the same type. A nil, a typed nil or a
  non-pointer handle has no identity and matches nothing, not even itself, so
  `SameBarrier(b, b)` answers whether `b` has an identity at all.

### Metrics

```go
type LogDBMetrics interface {
    ObserveWriteLatency(d time.Duration)      // per SaveState batch
    ObserveFsyncLatency(d time.Duration)      // per sync issued, the sync alone: of a commit, at a rotation, and at Close
    ObserveCompactionLatency(d time.Duration) // per Compact
    IncWriteBytes(n int64)                    // record bytes after sealing, without framing or padding
}
```

`waldb.LogDBMetrics` is the interface that `waldb.WithMetrics` accepts; `nil`
disables collection. The concrete collector is the public `quicraft`
package's, which the host wires in when it has a `MetricsCollector`.

## Sharding and locking

`DB` holds 16 `walShard`s (`DefaultShardCount`). A Raft shard maps to
`shardID % 16`. With 10,000 groups that is about 625 groups per WAL shard; the
groups that share a shard share one segment file and one `fdatasync`, which
amortizes durability across them.

Each shard has two locks:

- **`mu`** guards segment-file state: the active segment, segment IDs, rotation,
  record writes, fsync and rollback. `SaveState` holds it from checkpoint
  through write, fsync and commit or rollback. Releasing it between the durable
  write and a rollback would let a concurrent batch on the same WAL shard (two
  Raft shards hashing to one WAL shard are served by different commit workers)
  commit past this batch's checkpoint, and the rollback would then truncate away
  that batch's acknowledged records.
- **`dataMu`** (`RWMutex`) guards only the in-memory maps that reads use:
  indexes, entries, states, bootstraps, snapshots, log holds, compaction floors,
  segment pins, the committed-segment high-water mark and the epoch floor. Readers
  (`IterateEntries`, `ReadState`, `EntryRange`, `GetSnapshot`, `GetBootstrap`,
  `GetLogHold`, `CompactedTo`, `ListNodeInfo`, `MinLiveEpoch`) take `dataMu.RLock` and no
  `mu`, so they never wait on an fsync.

Lock order is always `mu` then `dataMu`. `dataMu` is never held across I/O.
Every mutator of a `dataMu` field also holds `mu`.

## On-disk layout

```
<dir>/
  LOCK             exclusive lock while the store is open; never removed
  WALFORMAT        16-byte marker: block size + format version
  RETIRED          retired-replica registry (absent until a replica is removed)
  ACKMARKS         says every shard directory with a segment has an ACKED mark
  shard-0/
    ACKED          acknowledged mark: how far this WAL shard acknowledged writes
    COMPACTED      durable compaction floors (absent until the first compaction after a floor is raised)
    000000.log
    000001.log
  ...
  shard-15/
```

Segments are named `%06d.log`, starting at 0. `WALFORMAT.tmp`, `RETIRED.tmp`,
`ACKMARKS.tmp`, `ACKED.tmp` and `COMPACTED.tmp` may appear while a file is being
published. None of these names parses as a segment, so recovery ignores them.

### The format marker

`WALFORMAT` is `magic "QRWALFMT" (8) || version (4, LE) || blockSize (4, LE)`.
It lives in the root, not in each segment, because a per-segment preamble would
shift every record off the block grid recovery strides over.

- **`BlockSize` is immutable for the life of a data directory.** Segments carry
  no header, so recovery rebuilds the block grid from configuration alone, and a
  different size misparses every boundary. `Open` refuses a mismatch with
  `*WALGeometryMismatchError` (`ErrWALGeometryMismatch`), naming both sizes.
  To change it, [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) on an empty directory.
- **`MaxFileSize` is freely tunable.** It only decides when the writer rotates;
  recovery never reads it, so it is not recorded. It is capped at 4 GiB − 1
  because the generation start is a 32-bit file offset.
- **`walFormatVersion` is 1** and covers block framing and chunk framing
  together. It is checked against the closed set `{current, previous}`, which is
  1 alone today, before a segment byte is read; any other value is
  `*WALFormatVersionError` (`ErrWALFormatUnsupportedVersion`).
  Without that check, a build with different framing would fail every CRC from
  the first chunk, find an empty clean prefix, and truncate the whole log as a
  "torn tail". The marker does not cover record layouts, so a clean marker check
  does not prove the records match this build: the payload-type byte polices
  those, one layer down.
- **A directory with no marker** gets one of two outcomes, decided before `Open`
  writes anything. With no segments anywhere, the marker is stamped before the
  first segment exists, and a failure to stamp is fatal. With segments present,
  the directory predates the marker and its framing, so `Open` refuses with
  `ErrWALFormatMissing`; guessing the framing would produce an empty clean
  prefix, not a detectable mismatch.
- **Publication is atomic**: write `WALFORMAT.tmp`, fsync it, rename it over
  `WALFORMAT`, fsync the directory. Every error path unlinks the temp file. A
  marker that is all zero bytes (including empty) is read as absent, since that
  is what an interrupted stamp leaves and the real magic is non-zero. A marker
  with other bytes that are not this format, or a block size that is not a
  power of two of at least 16, is `ErrWALFormatMalformed`. Under `noSync` the
  syncs are skipped but the rename is not.

### The retired-replica registry

```
magic "QRRETIRE"[8] | count:u64 | count × (shardID:u64 | replicaID:u64) | crc32c:u32
```

Little-endian, entries sorted, CRC over every byte before it. The file is
rewritten whole on each retirement and published like the marker (temp, fsync,
rename, directory fsync). A registry that is present but has the wrong length,
magic or checksum fails `Open` with `ErrRetiredRegistryMalformed`: opening
without it would hand retired IDs back.

### The acknowledged mark

```
slot (32 bytes, twice): magic "QACK"[4] | crc32c:u32 | counter:u64 | segment:u64 | offset:u32 | flags:u32
```

One `ACKED` file per shard directory, two slots, little-endian, the CRC over
bytes 8 to 32 of its slot. The valid slot with the higher counter is the mark. A
write goes to the slot that does not hold the last flushed mark, so a torn write
never costs that one. The mark names a position in the shard's log: every byte
below it was flushed and may have been acknowledged. Flag 1 says `Repair` set it (`acked.go`).

- **It never leads the log.** It moves after the flush that acknowledges a
  write: in `SaveState` once every dirty shard of the batch is flushed, before
  the batch takes effect, and after each standalone write's flush (the hold
  writes included). It is not flushed per write: a lagging mark is safe. It is
  flushed when a segment is closed and at most once a second. A failed mark
  write poisons the database, as a failed flush does.
- **It moves before bytes go.** A rollback that would cut below it first lowers
  and flushes it. Garbage collection flushes it before it deletes a segment that
  the mark, or the last flushed mark, names: a power loss can bring the flushed
  one back. If that fails while `Open` finishes a node removal, `Open` fails with
  `ErrDBPoisoned` and closes the store.
- **Recovery never reuses the segment number the mark names.** New segments are
  numbered above it even when that segment is missing. Otherwise the holds could
  fill a new segment of that number up to the mark, and a start after an
  interruption would skip the holds not yet written.
- **`Open` checks it before recovery cuts anything**, against the end of the
  last complete record of each segment replay read (`segment.dataEnd`, not the
  file size; a sync mark or the first chunks of an interrupted record above it
  do not count). If the log ends before the mark, every replica of that WAL
  shard that is not retired, also one with only a compaction marker, gets a hold
  with an unknown target
  (`logdb.LogHoldCauseLostAcknowledged`, or `LogHoldCauseRepair` for a flagged
  mark), each written and flushed; only then is the mark moved back to the
  log's end. A crash in between repeats the holds.
- **A missing mark is noticed through `ACKMARKS`.** Its presence means every
  shard directory with a segment has a mark, so a shard directory with segments
  and no readable mark is held with `LogHoldCauseLostAcknowledged`. A directory
  without it (written by rc.2) gets a mark per shard directory with segments,
  at the end of the last record recovery read (an empty last segment does not
  count), and `ACKMARKS` is published last, like `WALFORMAT`. The segment a mark
  names is flushed before the mark: a killed process may have left its end in
  the page cache. A new shard directory gets its flushed mark before its first
  segment.
- **A shard directory that lost every segment** but kept a mark past offset zero
  is reported at Error level, and nothing is held: only the segments name its
  replicas. Each of them starts with an empty log. If the `ACKED` file is gone
  too, the directory looks like a new one and nothing is reported.
- **`Repair`** first writes any missing marks of the other shards, each at the
  readable end of its shard's log and after a flush of the segment it names. Then
  it leaves the mark of the shard it cuts ahead of the cut, flagged, and
  flushed, and publishes `ACKMARKS` if it was missing. It does not read the log
  of that shard for its mark, so a second damaged segment there does not stop
  the repair. The next `Open` holds every replica of that shard with
  `LogHoldCauseRepair`.
- **The offset has 32 bits**, which always hold it: a segment has at most
  2^32 - 1 bytes (`maxSegmentFileSize`), and `Open` refuses a larger
  `MaxFileSize`.
- **Without flushes** (`WithNoSync`) the mark is not flushed either. It still
  never leads what was written, but the holds are no more durable than any other
  record.
- **Cost on the append path**: one 32-byte slot write into the page cache per
  shard and batch; the flush rides on segment close or the once-a-second bound.

### The durable compaction floors

```
magic "QRFLOORS"[8] | count:u64 | count × (shardID:u64 | replicaID:u64 | floor:u64) | crc32c:u32
```

One `COMPACTED` file per shard directory, holding the floor of every replica
whose records live there. Little-endian, entries sorted by key, CRC over every
byte before it, rewritten whole and published like the marker (temp, fsync,
rename, directory fsync). It is the second copy of each floor, independent of
the WAL block holding the marker; see
[Reconciling a lost compaction floor](#reconciling-a-lost-compaction-floor) for
when it is written and how recovery uses it. A file that is present but has the
wrong length, magic or checksum fails `Open` with
`ErrCompactionFloorsMalformed`: the floors it held cannot be proven any other
way, so guessing them would fail open.

## Segment format

Each shard writes to one active segment. When the next record would not fit
below `MaxFileSize` (keeping room for a sync mark), the segment is closed and a
new one created. New segments are pre-allocated (`fallocate` on Linux,
`ftruncate` elsewhere) and truncated to their written size on close.

| Parameter | Default | Option | Rule |
|---|---|---|---|
| `BlockSize` | 32768 | `WithBlockSize` | power of two, at least `recordHeaderSize + 1` (16) |
| `MaxFileSize` | 67108864 | `WithMaxFileSize` | positive, at most 4 GiB − 1; `Open` also requires at least two blocks |
| `NoSync` | false | `WithNoSync` | tests only |

`Options.Validate` and `Open` (`validateOpenOptions`) share the rules above,
with two differences. Only `Open` refuses a `MaxFileSize` smaller than two
blocks (`ErrSegmentTooSmallForEntry`). Only `Validate` checks `WALDir`
(`ErrEmptyWALDir`); `Open` checks its `dir` argument instead.

### Blocks and chunks

A segment is a sequence of `BlockSize` blocks. Records are written as chunks
into blocks. When a block has fewer than `recordHeaderSize + 1` bytes left, the
rest is zero-padded and the writer moves to the next block, so padding is never
more than `recordHeaderSize` (15) bytes. That bound is what lets recovery treat
a longer zero run with data after it as a write hole, not padding.

```
Chunk header (15 bytes, little-endian):
+----------+---------+---------+------------+--------------+------------+
| CRC32: 4 | Len: 2  | Type: 1 | DurSeq: 4  | GenStart: 4  | Payload: N |
+----------+---------+---------+------------+--------------+------------+
```

- **CRC** is CRC32-C (Castagnoli, hardware-accelerated) over type, `DurSeq`,
  `GenStart` and payload. It detects accidental corruption only; tamper
  protection is the barrier's AEAD.
- **Len** is the payload length. A chunk carries at most 65535 bytes
  (`maxRecordDataLen`) whatever the block size; `segment.Write` and the fit
  calculation apply the same cap, so blocks of 64 KiB or more still frame
  correctly.
- **Type** is one of:

| Value | Constant | Meaning |
|---|---|---|
| 1 | `RecordFull` | a whole record in one chunk |
| 2 | `RecordFirst` | first chunk of a split record |
| 3 | `RecordMiddle` | middle chunk |
| 4 | `RecordLast` | last chunk |
| 5 | `RecordSyncMark` | header-only witness appended after a completed `fdatasync`; carries no record |

Anything outside 1..5 is rejected as corruption before the CRC is checked.
Keeping the range tight makes a random or forged header byte less likely to
pass that screen.

### Durability sequence and generation start

`DurSeq` is the number of `Sync` calls the segment had completed when the chunk
was encoded. It splits a segment into durability generations:

- a chunk in generation `g` was written before `Sync #(g+1)` was called;
- the writer writes generation `g+1` only after `Sync #(g+1)` returned;
- so any chunk on disk above generation `g` proves every chunk at or below `g`
  was durable and acknowledged.

`GenStart` is the file offset where the chunk's generation began, which is the
acknowledged end at the moment the previous `fdatasync` returned. Any chunk that
survives above damage therefore names the acknowledged end exactly.

Rules that keep the proof valid:

- Both are stamped per chunk, not per block. A block holds many independently
  synced batches, and the damage and the batch boundary usually sit inside one.
- Every chunk of one record carries the same generation. `Write` runs under the
  shard lock and never syncs, so a split record is wholly inside the in-flight
  generation or wholly below it.
- `Sync` advances `DurSeq` only after the `fdatasync` returns. A `Sync` with
  nothing new written since the last one advances nothing and appends no mark.
- `DurSeq` is capped at `maxDurabilitySeq`; at the cap `CanFit` reports the
  segment full, so the counter can never wrap and make an old generation look
  newest.
- `DiscardPending` (rollback) does not rewind `DurSeq`: a completed sync is a
  fact about the medium. `GenStart` is a position in the file, so a cut below it
  sets it back to the end of the last acknowledged record that is kept, or to
  zero in an emptied segment. Otherwise the next acknowledged mark would lie
  past the end of the log.

The cost is 8 bytes per chunk.

### The sync mark

After its `fdatasync` returns, `Sync` appends one `RecordSyncMark` chunk stamped
with the generation it just opened and the acknowledged end, and writes it to
the file without a second `fdatasync`. A generation is proven closed only by a
chunk of a higher generation, and a segment's last generation has none when
nothing follows it (an idle node, a clean shutdown, a rotated segment). With the
mark, damage inside that final generation takes the fail-closed path. If the
mark itself did not survive (a crash in the writeback window after the last
`fdatasync`), the file looks exactly like an unfinished batch, and truncating is
the right verdict.

- A mark starts only where a full header fits, so the padding it can force reads
  as block padding. `CanFit` keeps `syncMarkReserve` free below `MaxFileSize`
  so a mark never lands past the limit.
- `segment.Close` runs one more `fdatasync`, which puts the segment's last mark on
  the medium. Rotation calls `Sync` and then `Close`, so a rotated segment is
  covered too.
- After a process crash, the last mark may still be only in the page cache.
  Recovery fdatasyncs the highest surviving segment before the next write can
  create a higher one, so a segment only becomes non-final with its mark on the
  medium.
- Replay never emits a mark. The cost is one 15-byte write per `fdatasync`,
  which the `fdatasync` dominates.

## Payload types

Each logical record starts with a one-byte payload type.

| Value | Constant | Status | Record |
|---|---|---|---|
| `0x01` | unallocated | retired | an entry format with no session fields |
| `0x02` | unallocated | retired | a 40-byte hard state without `VoteWindow` |
| `0x03` | unallocated | retired | a snapshot format with no `MaxWitnesses` or policy flags |
| `0x04` | `payloadTypeBootstrap` | current | bootstrap |
| `0x05` | `payloadTypeCompact` | current | compaction floor marker |
| `0x06` | unallocated | retired | the remove-node tombstone, replaced by the `RETIRED` registry |
| `0x07` | unallocated | retired | a 76-byte entry header without `OwnerID` |
| `0x08` | unallocated | retired | a membership section starting at `ConfigChangeID`, with no version byte |
| `0x09` | unallocated | retired | a snapshot record with no `Compression` field |
| `0x0a` | unallocated | retired | a three-field session-policy tail |
| `0x0b` | `payloadTypeEntries` | current | entry batch, 84-byte per-entry header |
| `0x0c` | unallocated | retired | a policy tail without the committed `WireVersion` |
| `0x0d` | `payloadTypeState` | current | hard state, 48 bytes |
| `0x0e` | `payloadTypeSnapshot` | current | snapshot metadata, policy tail with the committed `WireVersion` |
| `0x0f` | `payloadTypeLogHold` | current | log hold, 40 bytes; all-zero ends the hold |
| `0x10` | `payloadTypeRelocate` | current | relocation: a stopped node's new `DataDir` and snapshot path |
| `0x11` | `payloadTypeSegmentLink` | planned ([#1463](../plans/1463.md)) | segment link, 16 bytes: the segment before this one and where it ended |

**The rule for changing a layout.** A record layout is never changed under an
existing payload type. The new layout takes the next free byte. From
v1.0.0-rc.2 on, the next release still decodes the old byte, as the
[compatibility policy](../compatibility/architecture.md#format-versioning)
requires. Once no release may read it, the old byte is retired: left
unallocated and never reused. Replay refuses any byte this build does not
decode with the standard `ErrUnknownPayloadType`, which is fatal to the open.
There is no per-layout constant or per-layout error, because every retired
layout has the same remedy: after an upgrade over a boundary marked wipe, the
[cold upgrade of the whole cluster](../compatibility/user.md#upgrade-path).
[Replacing the node's replicas under new replica
IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) is
only for one damaged node.

The danger with a stale record is not that it fails to parse but that it
parses. Offsets shift instead of running off the end, so an old record can pass
every length check and decode into plausible garbage: an `OwnerID` read from
the command length, a membership deny-list located eight bytes late. Reusing a
retired byte would make a stale record indistinguishable from a current one.

An unknown byte has one other common cause: a keyed WAL opened with no barrier.
Every ciphertext begins with a big-endian epoch whose first byte is `0x00`, so
every record would decode as type `0x00`. Skipping them would boot the node as
an empty replica with no memory of its votes, which is why the error is fatal.

### Record layouts

All little-endian. The payload-type byte precedes each layout.

**Entry batch** (`0x0b`), repeating per entry:

```
[ShardID:8][ReplicaID:8][Index:8][Term:8][Type:8]
[Key:8][ClientID:8][SeriesID:8][RespondedTo:8][OwnerID:8][CmdLen:4][Cmd:N]
|<---------------- 84-byte header (entryRecordHeaderSize) ---------------->|
```

`Cmd` is capped at 8 MiB (`maxCmdLen`, matching `proto.MaxEntrySize`) on both
sides. `writeEntries` checks every entry before touching a segment and returns
`ErrCmdTooLarge`; without the write-side check an oversized `Cmd` would be
stored durable but unreadable. This layout is not `proto.Entry`'s (68-byte
header); the two are converted at the storage boundary. See
[the wire format](../wire-protocol/engineering.md).

**Hard state** (`0x0d`), fixed width; any other length is
`ErrTruncatedStateRecord`:

```
[ShardID:8][ReplicaID:8][Term:8][Vote:8][Commit:8][VoteWindow:8]   = 48 bytes
```

**Log hold** (`0x0f`), fixed width:

```
[ShardID:8][ReplicaID:8][Index:8][Term:8][Cause:8]                 = 40 bytes
```

The last record for a node counts. `Index`, `Term` and `Cause` all zero is the
ended record, which `ClearLogHold` writes; any other record needs a non-zero
`Index` and a `Cause` from 1 to 5 (`logdb.LogHoldCause*`). A record breaking
either rule, or of another length, fails replay with `logdb.ErrInvalidLogHold`:
a hold dropped at replay would let a replica that lost acknowledged entries vote
as if it had not. `SaveLogHold` and `ClearLogHold` are standalone writes that
fdatasync before they return; `ClearLogHold` writes nothing for a node with no
hold. The segment of a node's latest hold record, an ended one included, is
pinned like the bootstrap record's, so an older hold cannot become the last one
replay reads. `RemoveEntriesTo` writes that latest record again when it is not
in the active segment, before its compaction marker, so the old segment is not
kept for it alone. `RemoveNodeData` drops the hold, and `ListNodeInfo` lists a
node that has only a hold. `Reencrypt` copies the hold before anything else of
the node, and the host counts a hold alone as a restart (through the optional
`logdb.LogHoldStore`, which `waldb` and `memdb` implement), so it never writes the
bootstrap entry again over a log the replica lost. The hard state does not
carry the hold: `0x0d` stays 48 bytes.

**Snapshot metadata** (`0x0e`):

```
[ShardID:8][ReplicaID:8][Index:8][Term:8][FileSize:8][OnDiskIndex:8][Epoch:8]
[Compression:2][FilePathLen:4]                    = 62 bytes (snapshotRecordBaseSize)
[FilePath:N][Membership section]
```

A `Compression` value this build cannot decompress fails replay with
`ErrUnsupportedSnapshotCompression`.

The membership section:

```
[MembershipVersion:1][ConfigChangeID:8][MaxWitnesses:8][PolicyFlags:1]
[NumAddresses:4]{[ReplicaID:8][AddrLen:4][Addr:N]}...
[NumObservers:4]{...}
[NumWitnesses:4]{...}
[NumRemoved:4]{[ReplicaID:8]}...
[NumIdentities:4]{[ReplicaID:8][IdLen:4][Id:N]}...
[SessionExpiryEntries:8][MaxTotalSessions:8][MaxResponsesPerSession:8][MaxSessionsPerOwner:8]
[WireVersion:8]
[NumRemovedIdentities:4]{[ReplicaID:8][IdLen:4][Id:N]}...
```

- `MembershipVersion` is `membershipSectionVersion` = 1, read against the
  closed set `{current, previous}` (1 alone today); anything else is
  `ErrUnsupportedMembershipVersion`. See
  [Compatibility](../compatibility/architecture.md#format-versions-are-pinned-until-the-first-production-release).
- The fixed region is 18 bytes (`membershipFixedSize`), the replicated-policy
  tail 40 (`membershipSessionPolicySize`: the four session fields and the
  shard's committed `WireVersion`), and the smallest section replay accepts is
  82 (`minMembershipSize`): fixed region, six empty count headers, policy. That
  floor is checked before the version byte is read, so a section too short to
  hold the layout is reported as a torn record, not read past its end.
- This is deliberately not `proto.Membership`'s layout. `PolicyFlags` packs
  `RequireFullReplicaMajority` into one byte, and the session policy is a tail
  rather than part of the fixed region, so the section can grow from the end
  without moving every map.
- Each of the six maps holds at most 10,000 entries
  (`maxMembershipMapEntries`). A larger one is refused with
  `ErrMembershipTooLarge` before anything is written, and replay refuses a
  record that declares more.

**Bootstrap** (`0x04`):

```
[ShardID:8][ReplicaID:8][Join:1][Type:8][NumAddrs:4]   = 29 bytes (bootstrapRecordBaseSize)
{[ReplicaID:8][AddrLen:4][Addr:N]}...
[DataDirLen:4][DataDir:N]
```

Every record carries `DataDirLen`, possibly zero (the shard roots under
`NodeHostDir`). A record that ends at
the address map is refused with `ErrTruncatedBootstrapRecord`, as is one with
bytes after `DataDir`. `DataDirLen` is bounded at 4096
(`maxBootstrapDataDirLen`) and `NumAddrs` at 10,000; a write above either bound
fails with `ErrMembershipTooLarge`.

**Compaction marker** (`0x05`):

```
[ShardID:8][ReplicaID:8][CompactedTo:8]   = 24 bytes
```

**Relocation** (`0x10`), written by `RelocateNode`:

```
[ShardID:8][ReplicaID:8][SnapshotIndex:8][Flags:1]
[DataDirLen:4][DataDir:N][SnapshotPathLen:4][SnapshotPath:N]   base 33 bytes (relocateRecordBaseSize)
```

One record replaces the `DataDir` of the node's bootstrap record and the
`Filepath` of its snapshot record, so a crash leaves either both old values or
both new ones. `DataDir` "" is a stated value, as in a bootstrap record.
`SnapshotIndex` is the index of the snapshot record the relocation changes, 0
when the node had none; then `SnapshotPath` must be empty. `Flags` bit 0
(`relocateFlagBootstrap`) is set when the node had a bootstrap record when the
record was written; every other bit is zero. Both lengths are bounded at 4096
(`maxRelocatePathLen`). A short record, a length past its end, trailing bytes,
an unknown flag bit, a path with index 0, or index 0 without the bootstrap flag
is `ErrTruncatedRelocateRecord`.

Replay applies the `DataDir` to the node's bootstrap record and the path to its
snapshot record when that is the one at `SnapshotIndex`, each half on its own;
later bootstrap and snapshot records win as usual. A node with a snapshot path
and no bootstrap record (one that joined before joins were recorded) is
relocated too: only its snapshot path changes, and no bootstrap record is
created. Its segment stays pinned until a later bootstrap record (when the node
had one) and, when it changed a snapshot path, a later snapshot record have
been written. Compaction can meanwhile take the bootstrap (or snapshot) the
record changed once a later one replaced it, so replay can meet the record
without it: a missing snapshot, or a missing bootstrap under a record with the
bootstrap flag, is held missing, and its segment pinned, until the later
record of its kind is replayed; a record of the other kind does not resolve
it. A record without the bootstrap flag is not held for a missing bootstrap,
since a node without one is relocated by design. A half no later record replaces is
refused at the open with `ErrRelocateRecordUnresolved` (wrapped in a
`RelocateError` naming the node), unless the node is retired.

Planned ([plan #1463](../plans/1463.md), slice `segment-link`): **Segment link**
(`0x11`, `payloadTypeSegmentLink`), fixed width:

```
[PrevSegmentID:8][PrevEnd:8]                                       = 16 bytes
```

The first record of every segment. It is written in front of the segment's
first other record and flushed by the same `fdatasync`, so a segment without
records has none. `PrevSegmentID` is the highest lower segment that holds a
record, and `PrevEnd` is where that segment ended: its acknowledged end, the
file offset after its last record, sync marks not counted. Both are zero when no
lower segment holds a record. The record is framed, sealed and bound to its
position like every other. It adds its epoch to the segment's and pins no
segment. A batch that is rolled back after a rotation takes the link with it, and
the next write to the segment writes a new one with the end the rollback left.
A link of another length, one that is not the first record of its segment, one
that names its own or a higher segment, or one with only one zero field is
refused at the open with `ErrTruncatedSegmentLinkRecord`.

`Open` compares each link with the segment it names. When that segment's last
record ends before `PrevEnd`, the open is refused with
`ErrNonFinalSegmentCorruption`, and the error names that segment and the end of
its last record. The node's replicas are then
[replaced under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)
(Raft thesis, section 3.8), or `waldb.Repair` is authorized for the named
segment. When the named segment was garbage collected, there is nothing to
compare. A segment without a link, as 1.0.0-rc.2 writes it, opens; every segment
the new build writes carries one.

## Write path

### SaveState

```
SaveState([]Update)
  refuse if closed or poisoned (ErrClosed, ErrDBPoisoned); DiskMonitor.MaybeCheck
  lock every touched shard's mu, ascending index; check closed and poisoned again
  validate the whole batch: retired replicas, snapshot bounds, hard states that
      go back, compaction floors
  Phase 1, batchMode = true (no fsync, except when a record rotates the segment):
      flush the open block and capture each shard's checkpoint before its first write
      saveUpdate: entries, then hard state, then snapshot (each only if present)
      stage in-memory changes in pendingMemUpdates
      any failure: roll every shard back to its checkpoint; a failed sync of a
          rotated segment also poisons the DB
      a panic or runtime.Goexit, here or in phase 2: poison the DB before the
          shard locks are released, keep the epochs of sealed records, truncate nothing;
          this includes the creation of a shard's first segment
  Phase 2: fdatasync every dirty shard, in parallel when more than one
      the first failure: poison the DB at once, wait for the other syncs, return
          ErrDBPoisoned joined with the cause
  Phase 3: apply staged changes under each shard's dataMu   <- commit point
  unlock, descending index
```

Without a rotation this makes the fsync count O(shards touched), at most 16,
instead of O(records). Each rotation adds two `fdatasync`s of the closed segment
and two directory fsyncs. Properties that must hold:

- **Every touched shard's `mu` is held for the whole batch**, checkpoint through
  commit or rollback (see [Sharding and locking](#sharding-and-locking)).
- **Locks are taken in ascending shard order**, so batches with overlapping
  shard sets cannot deadlock. Single-shard lockers (`Compact`, `SaveSnapshot`,
  `RemoveEntriesTo`, `RemoveNodeData`) hold at most one `mu`.
- **Validation runs before Phase 1** under every touched lock, so a refusal
  costs no write and no rollback. Checking retirement under the shard locks
  means a concurrent `RemoveNodeData` either precedes the check or follows the
  whole batch and drops it.
- **Nothing in Phase 1 touches the in-memory maps.** A mid-batch failure cannot
  produce a phantom read.
- **The staged epochs are committed even when Phase 2 fails.** The records are
  on the medium and nothing truncates them, so they may replay on the next start
  and their DEKs must stay retained.

`SaveState` is atomic per WAL shard, not across shards. A crash after a
non-fsynced partial write loses only unacknowledged records. Raft tolerates
that: it re-sends uncommitted entries, each record is independently framed, and
replaying the same hard state twice changes nothing.

### Per update

`saveUpdate` writes entries, then hard state (when it is not the zero `State`),
then snapshot metadata (when `Index > 0` and newer than both the stored snapshot
and any earlier one in the same batch).

The entries of one update may span several records. A record must fit inside one
segment, its usable payload is smaller than the segment (every block it spans
costs a chunk header), and the WAL adds an 84-byte header per entry that Raft's
batch cap does not count. `writeEntries` splits a large batch into as many
records as it needs; a lagging follower catching up on many small entries
legitimately produces such a batch. A single entry too large for any record
returns `ErrRecordTooLarge`. Splitting is safe on replay, and across a crash,
because the entry records still precede the update's state record and the WAL
recovers at a prefix: a torn tail can lose the state while keeping entries,
never the reverse.

The write path copies every field of every `Entry`, all five session fields and
a fresh `Cmd`, before staging it. Dropping the session fields here would
silently disable deduplication across a restart.

### writeRecord

`writeRecord` is the lowest level: ensure the active segment exists (creating
the shard directory and segment on first write), reserve the landing segment,
seal the record when a barrier is configured, append it to the block buffer,
and return a `recordLanding` naming the segment and the epoch.

- **The landing is reserved before sealing** (`reserveLanding`), with the framed
  length bounded by `len(data) + maxCiphertextExpansion`. The context-AAD names
  the segment and record ordinal, so both must be final at seal time. `CanFit` is
  monotonic in the length, so a generous bound only rotates early.
- **A record is sealed once.** If a positionally bound record still does not
  fit, `writeRecord` returns `ErrLandingSegmentOverflow` instead of writing a
  ciphertext where its AAD does not point. An unbound record may rotate and
  retry.
- **Inside a batch, no fsync, except when the segment rotates.** `rotateSegment`
  syncs the segment it closes, inside a batch too. Standalone writers (`RemoveEntriesTo`,
  `SaveSnapshot`, `SaveBootstrap`, `RelocateNode`, `SaveLogHold`,
  `ClearLogHold`) run with
  `batchMode` off and `writeRecord` syncs inline; a failure poisons the DB. A
  write that does not return (a log handler or `DiskMonitor` callback panics or
  calls `runtime.Goexit`) poisons it too, before the shard lock is released.
- **The landing is returned, not applied**, because the record is not durable
  yet. Each caller folds it into the epoch floor at its own commit point, so a
  rolled-back batch contributes nothing. The one exception: when the record was
  written and only the inline `fdatasync` failed, the epoch is applied at once.
  Those bytes may be on the medium, and an epoch floor above a record recovery
  must decrypt stops the node from starting.

### Sync and flush

`segment.Sync` flushes the open block's unflushed bytes, calls the file's `Sync`
(`fdatasync` on Linux, `fsync` elsewhere), and then, if anything was written
since the last sync, advances `DurSeq`, records the new generation start and
appends the sync mark.

`flushBlock` writes only `blockBuf[flushed:blockOffset]`, at its file position,
and advances the watermark. It never rewrites bytes an earlier `fdatasync`
already made durable. That is a durability rule first: rewriting an
acknowledged record, such as a hard state carrying a vote, inside a later batch
puts it back at risk of a power loss that has no right to touch it. It also
avoids quadratic write amplification when many small syncs fill one block.

`fileOffset` moves only in `padAndFlushBlock`, by exactly one block, after the
block is complete on disk. Recovery therefore always finds a chunk header at
every multiple of `BlockSize`. `DiscardPending` rewinds the watermark, offsets
and record ordinal to the checkpoint together, and the generation start when it
lies past the cut.

Directory fsyncs:

- At `Open`, the WAL root's whole created ancestor chain is fsynced. `MkdirAll`
  may create several levels, and POSIX durability needs each new directory's
  parent synced, or a crash after an acknowledged write can take the tree with
  it and the node boots with no term and no vote. The walk is
  `fsutil.MkdirAllSyncedWith`, run through the database's `FS`. It fsyncs the
  parent of the deepest existing ancestor, then creates the missing levels
  top-down, fsyncing the directory that holds each new entry before it creates
  the next level, and fsyncs the WAL root last; it reaches the filesystem root
  when nothing above the WAL root existed. A level is created only after the
  entry above it is durable, so an `Open` repeated after one that failed or was
  killed part way makes every level durable, with two tolerated exceptions: the
  parent of the deepest existing level cannot be opened for lack of permission,
  or its filesystem does not support a directory flush (`EINVAL`, `ENOTSUP`).
  The entry of the deepest existing level is then not known to be durable.
- When a lazy shard creates its directory, the WAL root is fsynced.
- After each new segment is created, the shard directory is fsynced. If that
  fails, the segment is closed and the write fails.

## Read path

All reads are served from memory; the WAL is never read outside recovery.
Readers take `dataMu.RLock` only.

Each `(shardID, replicaID)` has an `index` of `indexEntry{Index, Term,
SegmentID, Offset, Size}` sorted by index, where `Size` is the `maxSize` charge.
`Lookup` and `Range` binary-search it. `Append` handles a leader overwrite: an
entry at or below the tail truncates everything from that index before
appending. `Compact(upTo)` drops entries at or below `upTo`. `AllSegmentIDs`
feeds garbage collection. Entry payloads live in a separate per-node map.

`IterateEntries` follows the contract above. On a gap it logs at `ERROR`
naming the shard, replica and indexes. Every returned entry goes through
`logdb.CopyEntryCmd`, one copy per entry, so a caller that keeps one `Cmd` does
not pin the whole batch.

## Encryption

`WithBarrier` encrypts every record before it is written and decrypts during
recovery. The barrier must be initialized and unsealed before `Open`. Each
ciphertext starts with the 8-byte big-endian epoch (`ciphertextEpochSize`), so
the epoch is readable without decrypting and a DEK rotation needs no rewrite of
the WAL. Keys, epochs and algorithms are in
[the barrier documentation](../seal-barrier/architecture.md).

A configured barrier does not by itself mean records are encrypted. Under
`StrategyNone` it is an identity pass-through. The WAL accepts that, because it
is not the layer that decides whether a deployment requires encryption, but it
reports `AtRestHostRouted`, never `AtRestBarrierEncrypted`, so the host decides
where the policy lives: it accepts the store under `WithoutEncryption` or under
`WithBarrier` with that same barrier, and refuses it otherwise.

### Positional context-AAD

The barrier binds only the epoch into the AEAD AAD, so two records under the
same DEK and epoch would authenticate anywhere, and an attacker with write
access could reorder, splice or drop records. Every encrypted WAL record also
binds its position:

```
"QRWAL1" (6) || WALShardIdx (8) || SegmentID (8) || RecordSeq (8)   = 30 bytes, big-endian
```

`WALShardIdx` is required because each shard has its own `%06d.log` ID space and
all share one barrier. `RecordSeq` is the 0-based ordinal of the logical record
within its segment, which is exactly the position `ReadAll` returns it at;
chunking does not affect it. `DiscardPending` rewinds the ordinal with the
offsets, or one rollback would leave the rest of the segment undecryptable.

The magic is a self-authenticating scheme tag. There is no on-disk version for
it and no epoch-only fallback: a reader that fails to authenticate never retries
without the context.

### Capability resolution at Open

`Open` resolves the barrier's context-binding capability once, before any shard
exists, and fails closed:

| Condition | Error |
|---|---|
| the barrier lacks the context methods entirely | `ErrBarrierContextUnsupported` |
| the barrier has the context methods but not `ContextBindingResolved` | `ErrBarrierContextBindingUnreportable` |
| the barrier is sealed, so the capability is not yet known | `ErrBarrierContextUnresolved` |

`SupportsContextAAD()` alone cannot be cached: `false` means both "cannot bind"
and "cannot say yet", and caching the second as the first would make a node that
starts sealed write unbound records forever. `ContextBindingResolved()`
separates them.

A barrier that resolves as unable to bind (a delegated hardware or KMS
encryptor without AAD support, or no-encryption mode) is accepted with a
one-time `WARN`, and its shards write unbound records. On that branch every
write re-checks the barrier; if it now reports it can bind, the write fails with
`ErrBarrierContextBindingChanged`. That is the one drift nothing else catches,
since `Host.EmergencySeal` can seal a barrier at runtime and an operator can
unseal it under a different strategy. The opposite drift fails closed already,
because `EncryptWithContext` refuses a context it cannot authenticate.

`maxCiphertextExpansion` (8 + 1 + 24 + 16 = 49 bytes) bounds `pkg/seal`'s
envelope `[epoch:8][algID:1][nonce:N][ciphertext+tag]` with the largest nonce
(XChaCha20-Poly1305) and a 16-byte tag. A delegated encryptor with a larger
envelope surfaces as `ErrLandingSegmentOverflow` near segment boundaries and
needs a segment size with headroom.

## Re-encryption

`Reencrypt` (`reencrypt.go`) copies a WAL from one barrier to another through
the public LogDB surface and returns the number of nodes copied.
`ReencryptSized` is the same, with a callback that also returns the length of
the re-encrypted snapshot file. Use it whenever the length can change, plaintext
to sealed or back included: `Reencrypt` records the source's `FileSize`, and a
file of another length is refused when the shard starts.

1. Open the source with `srcBarrier`, the destination with `dstBarrier`.
2. Carry the source's retired replicas into the destination in one registry
   write.
3. Per node: log hold, bootstrap, latest snapshot metadata, compaction floor, the live
   entry range in 64 MiB batches (`reencryptBatchBytes`), then hard state.
   A node known only by its compaction floor, which `ListNodeInfo` does not
   return, is copied too and counted like any node: its floor is what refuses a
   start on the compacted log. A retired replica's floor is not copied.

- **Hard state goes last.** Each step is fsynced and the destination recovers at
  a prefix, so a crash mid-migration can lose state while keeping entries, never
  recover a commit index past the last durable entry.
- **`opts` apply to both sides**; `srcBarrier` and `dstBarrier` override any
  `WithBarrier` in them. Opening the source with the wrong block size is
  refused by the marker check, and opening the destination with the default
  would produce a directory the node's own configuration rejects.
- **The source is not opened read-only.** `Open` runs full crash recovery on
  it, which may truncate a torn tail in the highest segment and delete segments
  that hold only a retired replica's records. It never
  removes a record a normal open would have replayed.
- **Snapshot data files are not WAL records.** They are sealed by the host's
  barrier in the host's frame format. `SnapshotReencryptFunc` is the host's
  callback (`SnapshotReencryptSizedFunc` for `ReencryptSized`), called once per
  node with a snapshot, returning the destination epoch to record. It may be
  nil only when no barrier is involved or no node has a snapshot; otherwise
  `Reencrypt` fails with `ErrSnapshotReencryptRequired` rather than copy
  metadata pointing at a file the destination cannot decrypt. A node with no
  snapshot (`logdb.ErrNoSnapshot`) is copied without one.
- **`dstDir` must be absent or empty.** A lock file left by an earlier open
  does not count. It is checked before anything is created or changed there;
  a destination holding anything else is refused
  (`Op` `"dest-not-empty"`, wrapping `fs.ErrExist`). The caller verifies the result and swaps the
  directories; a partial run never changes the source's Raft-visible content.
  A run that fails or is interrupted part way leaves a partial destination,
  which opens like a complete one. A retry
  refuses it as not empty, so the caller deletes it before trying again, but
  only when it was absent or empty before the failed run. A run refused with
  `dest-not-empty` or `ErrDirLocked` wrote nothing there. Another `open-dest`
  error can leave the format marker behind, or mean that the directory could
  not be read. After any of these the caller checks what the directory holds
  before deleting anything.
- **Closing the destination is part of the migration.** Its error is reported
  (`Op` `"close-dest"`), because `DB.Close` completes every active segment and a
  swallowed error would report success for an unfinished WAL. The source's close
  error is discarded.
- Errors are `*ReencryptError` with an `Op` naming the step (`dest-not-empty`,
  `open-source`, `open-dest`, `retire-nodes`, `list-nodes`, `get-log-hold`, `save-log-hold`,
  `get-bootstrap`, `save-bootstrap`, `get-snapshot`, `snapshot-reencrypt`,
  `save-snapshot`, `compacted-to`, `remove-entries-to`, `entry-range`,
  `iterate-entries`, `save-state`, `close-dest`).

## Durability guarantees

Data is durable when `fdatasync` returns: Phase 2 of a batch, or the inline sync
of a standalone write.

| Stage | After a crash |
|---|---|
| encoded into the block buffer | lost |
| written to the OS (`WriteAt`) | in the page cache; lost on power failure |
| `fdatasync` returned | durable; closes a generation, so later chunks prove it was acknowledged |
| in-memory maps updated | redundant; rebuilt by replay |

`WithNoSync(true)` skips every `fdatasync` and directory sync. `Open` still
creates a missing WAL root, without syncing it. Nothing is ever acknowledged,
every chunk carries generation 0, and recovery may truncate the
highest-numbered segment anywhere. Tests only.

### Invariants recovery depends on

1. **A WAL is valid only as a prefix.** Nothing after the first damaged byte is
   replayed, whatever it decodes to.
2. **A chunk's durability generation never decreases within a segment.**
3. **An acknowledged byte is written exactly once** (the flush watermark).
4. **`fileOffset` moves only by whole blocks, after the block is complete on
   disk.**
5. **An fsync failure is terminal for the DB**, and so is a rollback that cannot
   finish, and so is a failed fsync of the WAL root or of the shard directory
   when a segment is created, and a failed flush of the shard directory after
   a segment collection (`Compact`, the reclaim after `RemoveNodeData`, the
   purge of retired replicas at open) or after publishing the retired-replica
   registry or the compaction floors. The same holds for a write, a rollback,
   such a flush or the publish of the registry that ends by a panic or
   `runtime.Goexit`: its records may be on disk although nothing acknowledged
   them. `Close` completes the cut of a rollback that did not finish, so its
   batch does not return at the next open. After `poison`, every write
   returns `ErrDBPoisoned` until the process restarts into recovery.
6. **Only `ErrNotExist` reads as absence.** Any other error from the `Stat` of a
   shard directory fails the open. Treating `EACCES`, `EIO` or `ENOTDIR` as
   absence would skip recovery, start segment IDs at 0, and let the first write
   recreate `000000.log` over the node's term, vote and entries.
7. **The compaction floor is monotonic.** A lower floor is dropped before it
   reaches the WAL, because persisting it would also move the garbage-collection
   pin and let the higher marker's segment be reclaimed.
8. **Entries at or below the floor are refused, not clamped.** Storing them would
   truncate the live suffix; clamping would discard entries the caller was told
   were persisted.
9. **A stored hard state never goes back.** `SaveState` refuses one that does,
   because storing it could let the replica vote twice in a term.

## Disk-full detection

`WithDiskMonitorOpts(maxBytes, ...)` installs a `DiskMonitor` when `maxBytes >
0`. `SaveState` calls `MaybeCheck` before writing anything; a failed segment
pre-allocation forces an immediate check. Thresholds are fractions of
`maxBytes`, not of free space: past `DefaultWarningPercent` (0.85) the warning
callback fires; past `DefaultFullPercent` (0.95) the full callback fires and
`SaveState` returns `ErrDiskFull`. Usage equal to a threshold counts as past
it. A check runs every `DefaultCheckEvery` (100) writes. Callbacks fire on
transitions only: `WithOnWarning`, `WithOnFull`, and `WithOnRecovery` on the
way from full back below the threshold. A sample that goes straight past the
full threshold fires only the full callback, and a fall from full into the
warning range fires only the recovery callback, so alert on both `WithOnWarning`
and `WithOnFull`.

- **The probe measures the filesystem, not the WAL directory.** On Linux
  `platformDiskUsage` is `statfs` total minus available, so other tenants of the
  volume count against `maxBytes`. Other platforms have a stub that reports zero,
  which disables the monitor there. `WithDiskUsageFunc(DiskUsageFunc)` replaces
  the probe; a failed `statfs` is a `*DiskUsageError`.
- **`WithCheckEvery(0)` is not honored.** It would divide by zero on the commit
  worker, so the option logs a WARN (`WithCheckEvery(0) is not a valid sampling
  interval; using the default`) and uses `DefaultCheckEvery`. "Check every write"
  is `WithCheckEvery(1)`.

- **Once full, every call re-checks** until usage drops below the threshold.
  Followers' replication writes reach the monitor only through `SaveState` (the
  host's own gate, at 90% of `maxBytes`, refuses only proposals and snapshot
  imports, never reads), so sampling in the full state would admit writes until
  `fdatasync` hit ENOSPC and poisoned the DB.
- **If the usage query fails**, the monitor logs at `DEBUG` and does not block.
  That is fail-open on the monitor only: an unreadable `statfs` is not evidence
  of a full disk, and a real ENOSPC still surfaces from the write or the sync.

## Compaction

### RemoveEntriesTo

Writes a compaction marker, then prunes memory. It refuses a retired node,
ignores a floor at or below the current one, and captures a checkpoint first so
a failed write leaves nothing behind. The floor, index pruning, entry-map
pruning, segment pin, committed high-water mark and epoch floor all change in
one `dataMu` section, so a reader never sees the raised floor without the
pruning, which would read as a gap.

### Compact and garbage collection

`Compact(shardID, _)` deletes segment files that are:

- below the active segment (the active segment is never deleted, so an
  in-flight write never targets a deleted file);
- at or below `committedSegmentHWM`, the highest segment whose batch fully
  committed. Without this, a concurrent `Compact` could take the shard lock
  between a batch's durable write and its index update and reclaim the segment
  just written;
- not referenced by any entry index or by any node's meta-record pin;
- not a segment that replaced part of a node's log while an older segment
  still holds the replaced entries (below).

**Meta-record pins.** State, snapshot, bootstrap, compaction and log-hold records
are not in any entry index, so a segment whose entries were all compacted can still hold
the only copy of one. Losing a compaction marker, for example, resets the floor
on the next recovery. Each shard therefore keeps, per node, the segment holding
the latest record of each kind, with an explicit presence flag because segment 0
is a valid pin. Pins are set at each write's commit point and during replay,
last writer wins, and are folded into the live set before collection.

**Replaced suffixes.** Replay reads segments in ID order, so a batch that
replaces part of a node's log (a new leader overwriting entries the node never
committed) stays effective only while its segment is replayed after the older
segments that hold the replaced entries. Compaction can remove the replacing
segment's last index entry while an older segment is kept for another node;
collecting it then would let the next open replay the replaced entries with
nothing after them to replace them. When a batch truncates the index, on the
write path at its commit point and in replay, the shard notes, per node, the
replacing segment, the older segments that held the truncated entries, the
lowest index the batch wrote and the highest index it truncated. The live set of
`Compact` and of the node-removal reclaim keeps every noted replacing segment.
A note goes only after a pass that completed and whose directory fsync succeeded
leaves none of its older segments on disk, so the older and the replacing
segment are never unlinked in one pass and no crash can keep an older segment
alone; the next pass may collect the replacing segment. A note also goes once
the node's durable compaction floor covers every index it replaced, since the
open drops those entries whatever segment holds them, and when the node is
dropped. A replacement of a replacement follows from the same rule: the second
segment outlives the first, which outlives the oldest. A batch that writes no
index above an earlier note's lowest index absorbs that note, so the notes of a
node have increasing lowest indexes. Nothing of this is on disk: a rollback
undoes a batch before its commit point, so it never sees a note, and the open
rebuilds every note whose segments survive.

**Deletion durability.** After deleting, the shard directory is fsynced, or a
metadata-lazy filesystem could resurrect a deleted segment after a crash.
`Compact` returns a directory-sync error (a `*DirSyncError`) and logs it at
`WARN`; the two failures are handled differently:

- A directory that cannot be opened was never flushed: the segments are
  already unlinked, but the unlinks are not yet durable, and a crash can bring
  them back. The error is reported, the epoch floor is not raised on them, and
  the sync is tried again by the next compaction, which syncs the directory
  even when it deletes nothing.
- A flush that fails stops the store (`ErrDBPoisoned`, joined to the returned
  error), before anything is logged and before the directory is closed, until the
  process restarts into recovery. So does a flush that ends by a panic or
  `runtime.Goexit`. The kernel may have dropped the dirty directory state with
  it, so a later flush that succeeds would wrongly be taken as proof that the
  unlinks are durable. The
  same holds for the reclaim after `RemoveNodeData`, which itself returns nil
  (the node is already retired) so that the next write reports
  `ErrDBPoisoned`, and for the purge of retired replicas at open, whose failed
  flush fails the open.

A pass that issues no removal, with no earlier unlink left to make durable,
issues no flush and so cannot stop the store. A collection stops at the first
removal that reports an error. The directory is flushed after it, also when it
was the first of the pass: the error does not prove that the file is still
there. A collection that could not list the directory, also when the call ended
by a panic or `runtime.Goexit`, removed nothing and leaves no flush owed of its
own.

**The epoch floor is raised only on proven deletions.** After a successful
collection and directory fsync, the shard recomputes its minimum live epoch from
the segments actually on disk (never from the intended live set, since
collection deletes one file at a time and can stop partway). The engine purges
DEKs below that floor. Raising it on an unlink that a crash could undo would let
the DEK go while the segment reappears, and the next restart would fail with
`*WALDecryptError`. Deferring the raise is always safe. A recompute that did not
run, because the collection returned an error or the directory could not be
read, stays owed: the next pass runs it even when it deletes nothing. A record that is sealed
but not yet counted in the floor holds its epoch in the barrier, so a purge in
between cannot take its DEK.

The rule holds at open too. A directory listing alone proves no removal: after a
failed flush and a restart of the process on the same boot, it can miss a
segment that a crash would bring back. So an open flushes the directory of every
WAL shard that has segments before `Open` returns, and no caller can read
`MinLiveEpoch` before that. The flush comes after the open has created the
shard's new active segment, so the directory has a new change to write. A flush
that fails fails the open.

### Compaction by stored log bytes

The engine compacts a shard whose stored log passes `Config.SnapshotLogBytes`,
or the shard holding the most when the host passes half of
`HostConfig.MaxTotalInMemLogSize`. These rules decide what it removes:

- **Every set limit has a trigger.** `SnapshotLogBytes` defaults to half of a
  set `MaxInMemLogSize`, and to 1 when that half is 0, so a one-byte limit
  still compacts. A host limit with no shard limit gets its own byte budget,
  so it does not wait for the entry-count overhead.
- **The kept suffix is counted in bytes.** Entries are read from the newest
  end in batches of at most 64 entries and at most the bytes still allowed.
  The read stops as soon as the kept bytes reach the budget, because a read
  of size 0 means no limit. One large entry therefore cannot pull the whole
  log into memory, or keep it from being removed.
- **A retry against the recorded snapshot.** When a byte-triggered save
  cannot advance past the recorded snapshot, the engine compacts against that
  record. It reads the stored range first and does nothing, without opening
  the artifact, when no stored entry lies at or below the compaction point.
  Otherwise it verifies the artifact as recovery does, resolving an empty
  `Filepath` to the snapshot directory at the record's index by the rule
  recovery uses, under the snapshot-directory lock. An empty `Filepath` does
  not mark a witness: only a replica configured as a witness, which keeps no
  artifact, skips the check. An artifact that is missing or does not verify
  removes nothing; the retry reports the error and its backoff starts.

Nothing is removed that a verified snapshot does not cover, and never more
than a lagging follower's retention allows.

**Admission after a refusal.** A leader whose log memory is full refuses a
follower's forwarded proposals with a `RateLimit` message carrying the full
hint. The step worker sends that refusal without waiting for the pending
commit, because it promises no persisted state. A follower applies it at once,
without the ten-tick debounce that ordinary reports use. A follower above its
limit keeps reporting while the shard is quiesced, and the report does not end
quiesce. After a shard releases its last entry it holds no debounce, so the
next oversized entry is refused at once.

### RemoveNodeData and retirement

`RemoveNodeData`, holding the shard's `mu`:

1. publishes the new `RETIRED` registry (temp, fsync, rename, root fsync);
2. drops the node's records and pins from memory;
3. only then makes the retirement visible to `NodeRemoved`, so a caller never
   sees it reported while readers still return the node's records;
4. reclaims the segments no live node references, as above.

A failure before the rename changes nothing. A failed root fsync after it
leaves the retirement's durability unknown, so the DB is poisoned. `RemoveNodeData`
writes no WAL record.

At `Open`, the registry is read before any segment, and once every shard has
replayed, `purgeRetired` drops each retired replica's records wherever they were
found. Replay finds such records only when a removal stopped before reclaiming
them, so `purgeRetired` runs the same reclaim, once per affected shard. Records
in a segment still shared with a live node are dropped on every open until that
segment can be collected.

## Recovery

### Open sequence

```
Open(dir)
  validateOpenOptions
  createWALRoot: MkdirAll, fsync the created ancestor chain
  take LOCK; held elsewhere -> fsutil.ErrDirLocked            <- before any read
  readWALFormat: version and block size must match            <- before any segment
  resolveBarrierContextBinding                                <- before any shard
  establishWALFormat when no marker exists
  loadRetiredRegistry
  for each shard 0..15: openWALShard
      Stat(shardDir)
        exists       -> recover()
        ErrNotExist  -> lazy; nothing created
        other error  -> fail the open
  write and fsync each hard state that replay merged
  purgeRetired
```

`recover()`:

1. lists the shard directory and reads its `COMPACTED` floors.
2. collects the `%06d.log` files, sorts them, and advances `nextSegmentID` past every
   one observed, before replay. An orphan that could not be deleted can then
   never be ordered after a freshly written segment, where its stale records
   would win.
3. replays each segment in order; on damage, classifies it (below) and either
   repairs and stops or fails.
4. fdatasyncs the highest surviving segment (see [the sync mark](#the-sync-mark)).
5. reconciles compaction floors (below).

`recover()` takes no locks: the shard is not reachable by any caller yet. After
recovery, a shard that had segments gets a fresh active segment. If `Open` fails,
each shard already opened unlinks the empty segment it created, so repeated
failed opens during diagnosis do not pile up files. The exception is a shard
whose segment collection unlinked segments without a directory flush proving
the unlinks: it keeps its new segment, whose number is the only record that
the numbers below it were used. A crash can bring an unlinked segment back,
and the next open must still write above it. An open that does not return,
because the metrics collector or a file system call panicked or ended its
goroutine, closes its shards and releases the directory lock the same way; the
samples the open queued reach the collector only after it has finished.

### Scanning a segment

`segment.ReadAll` reads block by block and decodes chunks in order:

- an all-zero remainder of a block is padding;
- fewer than 15 bytes left with a non-zero byte among them is damage, as a CRC
  failure is: the writer pads only with zeros;
- `RecordFirst`/`RecordMiddle`/`RecordLast` are reassembled; `RecordFull` is
  emitted as is; `RecordSyncMark` emits nothing;
- a CRC failure, an invalid type, or a zero run with data after it (a write
  hole) ends the clean prefix. The scan does not resynchronize and resume.

A real I/O error from a block read (EIO, a failing sector) is never treated as
end of data, however many bytes came back. It returns `*SegmentReadError` inside
`*RecoveryError`.

### Replay

Each record is decrypted (under its positional context) when a barrier is
configured, then dispatched by payload type:

- entries go into the index and entry map; a batch that starts at an existing
  index is a leader overwrite, and the superseded suffix is removed from both;
- hard-state records merge: the highest term wins, and in that term the last
  record that names a vote; the commit index and vote window are the last
  record's. When the result differs from the last record, which only a log
  holding a state that went back produces, `Open` writes the merged state as a
  new record, fdatasyncs it and logs a `WARN`;
- snapshot, bootstrap and log-hold records replace earlier ones, last writer
  wins; an all-zero log hold ends the hold;
- a relocation record rewrites the bootstrap's `DataDir` and the matching
  snapshot's path; a half that matches no earlier record is held unresolved
  until a later record of its kind (bootstrap or snapshot) replaces it;
- compaction markers prune the index and entry map; a marker below the current
  floor changes nothing;
- every record re-establishes its segment pin and epoch-floor contribution,
  except a compaction marker at or below the current floor, which pins nothing
  but still contributes its epoch while its segment remains.

**No replay failure is skipped.** The one record passed over, with a `WARN`, is an
empty one, which carries nothing. A record that passed its CRC and fails to
decode is corruption the CRC did not explain. Skipping it while later records
replay would leave a silent hole: a dropped entry batch is a Log Matching
violation; a dropped state record brings back an older term and vote (a double
vote); a dropped snapshot record boots the node with empty
membership.

### Classifying damage

Truncating to the clean prefix is correct for an interrupted write and destroys
acknowledged data otherwise, and the framing alone cannot tell them apart. A
batch larger than a block is written one block at a time before a single
`fdatasync`, so writeback can persist any subset: losing a page of block N while
block N+1 survives leaves CRC-valid records above a CRC failure, exactly what
bit rot inside a live segment leaves.

After the first failure, the scan keeps probing for chunks that still decode
above the damage: byte by byte within the damaged block (each candidate
validated by its own CRC), then in later blocks, stopping as soon as the answer
is settled. Nothing it finds is replayed. The verdict:

| Found above the damage | Meaning | Action |
|---|---|---|
| nothing | torn tail | repair and continue |
| only the segment's highest generation, and the survivors' `GenStart` is at or below the damage | interrupted write: no completed `fdatasync` covers the damaged bytes | repair and continue |
| chunks spanning more than one generation | a completed `fdatasync` sits above the damage | refuse: `ErrMidSegmentCorruption` |
| a survivor whose `GenStart` is above the damage | the damage began below the acknowledged end | refuse: `ErrAcknowledgedDataLost` |
| a generation lower than one in the clean prefix | bytes this writer cannot have produced (misdirected write, partial restore, tampering) | refuse: `ErrRecordSequenceRegression` |
| damage in a segment that is not the highest | acknowledged by construction: a segment was fully synced before a higher one existed | refuse: `ErrNonFinalSegmentCorruption` |

A refusal leaves every file byte-for-byte intact and returns a
`*SegmentCorruptionError` (`ShardIndex`, `SegmentID`, `CleanEnd`) wrapped in
`*RecoveryError`.

A zero hole with data after it is judged by the same evidence as a CRC failure.
A crash cannot produce a hole under acknowledged data (writes ascend in file
offset, so a block below a later generation was covered by that generation's
`fdatasync`), so a hole whose survivors span a completed sync is media damage
or tampering.

**Repair runs high to low.** Segments above the damage are deleted first and the
directory fsynced; only then is the damaged segment truncated to its clean end
and fsynced. Only `waldb.Repair` finds segments above the damage; `Open` refuses
damage in any segment but the highest, so it deletes nothing. It still fsyncs
the directory before the cut, because an earlier repair may have deleted higher
segments and then failed to fsync it. If that fsync fails, `Open` returns the
`*DirSyncError` and does not cut the segment.
Every intermediate crash state is still a valid prefix: the damaged
segment keeps its damaged tail, so the next recovery stops at the same offset
and repeats the same repair. Truncating first would let a restart replay the cut
segment cleanly and then the higher segments, resurrecting records past a hole.
If a higher segment cannot be removed it is truncated to zero and fsynced; if
neither works, recovery fails, because an intact orphan would replay stale
records.

Truncating at all is what keeps a torn tail from being found again on every
boot. Left in place, it would sit in a segment that the next write makes
non-final, and the open after that would refuse it.

**Remaining limits:**

- Rot inside the final generation is truncated, not refused, when its sync mark
  did not persist. That needs rot and a crash inside the writeback window after
  the last `fdatasync`.
- Under `noSync`, truncation is permitted anywhere in the highest-numbered
  segment, since nothing was ever acknowledged. Damage in a lower segment is
  still refused with `ErrNonFinalSegmentCorruption`.

Planned ([plan #1463](../plans/1463.md), slice `segment-link`): each new segment
starts with a record that names the segment before it and its acknowledged end
([Record layouts](#record-layouts), `0x11`). A lower segment that ends before
that point is refused with `ErrNonFinalSegmentCorruption`. An ordinary crash
does not produce this: a segment is synced in full before the next one is
created.

### Recovery error reference

| Error | Raised when | Recovery |
|---|---|---|
| `ErrWALGeometryMismatch` (`*WALGeometryMismatchError`) | configured `BlockSize` differs from the marker | restore the original `BlockSize`; the error names both |
| `ErrWALFormatMalformed` | the marker has non-zero bytes that are not this format | investigate the file. An empty or all-zero marker is read as absent. |
| `ErrWALFormatUnsupportedVersion` (`*WALFormatVersionError`) | the marker records a format version this build does not read | after a downgrade, start the newer build again; otherwise [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost). See the `WALFORMAT` section of [Compatibility](../compatibility/engineering.md#4-walformat-marker). |
| `ErrWALFormatMissing` | segments exist but no marker | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrRetiredRegistryMalformed` | `RETIRED` does not parse | investigate; opening without it would readmit retired replicas |
| `ErrCompactionFloorsMalformed` | a shard directory's `COMPACTED` does not parse | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost); opening without it could report compacted entries as a log gap |
| `ErrMidSegmentCorruption` | damage below records a completed `fdatasync` acknowledged | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost), or authorize `waldb.Repair` |
| `ErrAcknowledgedDataLost` | damage begins below the acknowledged end the survivors name | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost), or authorize `waldb.Repair` |
| `ErrNonFinalSegmentCorruption` | damage in a segment that is not the highest | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost), or authorize `waldb.Repair` |
| `ErrRecordSequenceRegression` | a generation lower than the clean prefix's | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost), or authorize `waldb.Repair`; treat the device as suspect |
| `*SegmentReadError` in `*RecoveryError` | an I/O error during the scan | hardware fault; [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `*DirSyncError` | the directory fsync before a torn tail is cut failed; the tail is not cut | fix the disk or file system fault, then open again |
| `*WALDecryptError` | a record failed authentication | wrong barrier, wrong epoch, or tampering. Never retried without the context. |
| `ErrTruncatedEntryRecord`, `ErrTruncatedStateRecord`, `ErrTruncatedSnapshotRecord`, `ErrTruncatedBootstrapRecord`, `ErrTruncatedCompactionRecord`, `ErrCmdTooLarge` | a record passed its checksum but its content does not have the layout this build reads | the directory holds a stale layout, or the record is damaged: after an upgrade over a boundary marked wipe, the [cold upgrade of the whole cluster](../compatibility/user.md#upgrade-path); [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) only for one damaged node. `Repair` does not apply. |
| `fsutil.ErrDirLocked` | another open store, in this process or another, holds `LOCK` | stop the other process; never delete the lock file |
| `logdb.ErrInvalidLogHold` | a log-hold record has another length, a zero `Index`, or an unknown `Cause` | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrTruncatedRelocateRecord` | a relocation record does not parse | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrRelocateRecordUnresolved` (`*RelocateError`) | a relocation record changed a bootstrap or snapshot record the log no longer holds, no later one replaced it, and the replica is not retired | [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) |
| `ErrBarrierContextUnresolved` | the barrier is sealed at `Open` | unseal it before opening |
| `ErrBarrierContextBindingUnreportable` | the barrier lacks `ContextBindingResolved()` | add the method to the out-of-tree barrier; see [Compatibility](../compatibility/api.md#interface-requirements-for-embedders) |
| `ErrBarrierContextUnsupported` | the barrier cannot bind caller context | use a context-capable barrier; there is no epoch-only fallback |
| `ErrUnknownPayloadType` | a record's payload type is retired or unknown | most often a keyed WAL opened without its barrier: supply it. After a downgrade, start the newer build again. Otherwise the directory holds a stale layout: after an upgrade over a boundary marked wipe, take the [cold upgrade of the whole cluster](../compatibility/user.md#upgrade-path); [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) only for one damaged node. |
| `ErrUnsupportedMembershipVersion` | a snapshot record's membership version is not one this build reads | build skew; after an upgrade over a boundary marked wipe, the [cold upgrade of the whole cluster](../compatibility/user.md#upgrade-path); [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) only for one damaged node |
| `ErrUnsupportedSnapshotCompression` | a snapshot record names an unknown compression | build skew; after an upgrade over a boundary marked wipe, the [cold upgrade of the whole cluster](../compatibility/user.md#upgrade-path); [replace the node's replicas under new replica IDs](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost) only for one damaged node |

These surface from `Open`. Three fail a running DB instead:

| Error | Raised when | Recovery |
|---|---|---|
| `ErrDBPoisoned` | an `fdatasync` (a batch, a standalone write or the closing sync of a rotated segment), the directory fsync of the WAL root or of the shard directory when a segment is created, the directory fsync after publishing a retirement or the compaction floors, the flush of the shard directory after a segment collection (`Compact`, the reclaim after `RemoveNodeData`, the purge of retired replicas at open, which fails the open), or the rollback of a failed write failed; or a write, one of these directory flushes or the publish of a retirement ended by a panic or `runtime.Goexit` | restart the process into recovery; there is no in-process reset |
| `ErrBarrierContextBindingChanged` | a shard latched "cannot bind" and the barrier now reports it can | the barrier was resealed under another strategy; restart the node |
| `ErrLandingSegmentOverflow` | a sealed record no longer fits the segment its AAD names | unreachable with the software barrier; give a delegated encryptor more segment headroom |

### Recovering from a refusal

`ErrMidSegmentCorruption`, `ErrAcknowledgedDataLost`,
`ErrNonFinalSegmentCorruption` and `ErrRecordSequenceRegression` stop the node
on purpose. Above the damage are records it acknowledged to its leader, and
truncating past them would shorten the log it promised and roll term and vote
back. An interrupted write repairs itself, so reaching one of these means damage
an interrupted write does not explain: bit rot, a misdirected write, a lying
fsync, or tampering.

**Preferred: replace the replica.** Confirm the other nodes hold a quorum, stop
the node, remove each of its replicas from its shard, and add it back as a new
replica, with a new replica ID, on empty storage
([Replace a replica whose storage is lost](../multi-group-host/user.md#replace-a-replica-whose-storage-is-lost)).
The new replica catches up from its peers and loses nothing they hold.

**With no peers: authorized repair.** For a single-node deployment or a cluster
that has lost quorum, `waldb.Repair` truncates one segment at one offset and
deletes the segments above it. It is a separate call made by hand: not an
`Option`, not reachable from `Open`. An excerpt; `err`, `walDir` and
`blockSize` are the caller's:

```go
var corrupt *waldb.SegmentCorruptionError
if errors.As(err, &corrupt) {
    res, rerr := waldb.Repair(walDir, waldb.RepairTarget{
        ShardIndex: corrupt.ShardIndex,
        SegmentID:  corrupt.SegmentID,
        TruncateAt: corrupt.CleanEnd, // must match exactly
    }, waldb.WithBlockSize(blockSize))
    // res.RecordsKept, res.BytesDiscarded, res.SegmentsDeleted
}
```

1. Copy the data directory first. Repair is destructive and has no undo.
2. Take the shard, segment and clean end from the `*SegmentCorruptionError`
   (also logged at `ERROR` by the failed open).
3. Run `Repair` with the database closed and no other process on the directory,
   with the block size the directory was written with.
4. Restart the node and reconcile it with any peers.

Guards, each of which refuses instead of proceeding:

- `TruncateAt` must equal the clean end the scan computes
  (`*RepairOffsetMismatchError`, `ErrRepairOffsetMismatch`, reporting both). An
  operator confirms the offset; they cannot choose one.
- `Repair` takes the directory's `LOCK`, so it is refused (`fsutil.ErrDirLocked`)
  while a store has the directory open.
- A segment that is not corrupt is refused (`ErrRepairNoCorruption`), so a stale
  or copied error cannot truncate a healthy segment.
- A shard index outside `[0, 16)` is refused (`ErrRepairShardOutOfRange`).
- The block size is checked against `WALFORMAT` as `Open` does, because a
  repair on the wrong grid computes a meaningless clean end.
- No barrier is needed: the scan works on the chunk framing and never decrypts.

Every record above `TruncateAt` is destroyed, including the shard's newest hard
state. A replicated shard catches up from peers; on a single node the loss is
final. `Repair` logs at `ERROR` before acting, with the offset, bytes discarded,
records kept and segments to delete, and at `WARN` after, with the records kept.
`RepairResult` returns the records kept, bytes discarded and segments deleted.

### Reconciling a lost compaction floor

A marker record is as durable as the one block it lands in, but its effect (the
compacted segment being unlinked) is irreversible. Tear the block holding the
marker and replay comes back with a lower floor, often 0, while the entries are
gone. That state would fail open: a missing prefix keeps span equal to count,
so `EntryRange` accepts it, reads below the real floor return
`ErrLogGapDetected` instead of `ErrCompacted`, and Raft never falls back to a
snapshot.

Each floor therefore has a second copy in the shard directory's `COMPACTED`
file ([format](#the-durable-compaction-floors)). The ordering is the argument:

1. `RemoveEntriesTo` makes the marker durable first. The file only ever copies
   floors the WAL already acknowledged, so it never claims more.
2. `Compact`, and the reclaim after `RemoveNodeData`, publish the file before
   any segment is unlinked, and only when a floor changed since the last
   publication, so a compaction that raised nothing costs no I/O. A failed
   publication unlinks nothing: `Compact` returns the error, and the reclaim
   logs a `WARN` and skips garbage collection.
3. A crash after the publication and before the unlink leaves the segments on
   disk under a floor that already covers them. A crash before the rename
   leaves the old file and every segment.
4. `recover()` reads the file before replay. Its last step,
   `reconcileCompactionFloors`, raises each replayed floor to the file's floor
   when the file's is higher, drops the entries the restored floor covers from
   the index and the entry map so none is served, and logs a `WARN`. Losing
   either copy alone cannot lower a floor.

After that, a prefix still missing below the floor is re-derived as
`firstIndex - 1` from the rebuilt index when a recorded snapshot covers it, with
a `WARN`. It never anchors on the snapshot index, because the snapshot pool
keeps `CompactionOverhead` entries (or fewer, by their bytes; see
[snapshots](../snapshots/engineering.md#4-configuration)) below the snapshot
for follower catch-up, and anchoring there would mark them unreadable. When neither the file nor a
snapshot covers the prefix, nothing is changed and nothing below the first
entry is reported compacted: compaction cannot leave that shape, because every
unlink waited for the file, so it is a node that legitimately starts at a high
index.

## Filesystem abstraction

`FS` and `File` (see [api.md](api.md#the-filesystem-seam)) cover every
filesystem call. `osFS` is the production implementation; `osFile.Sync` is
`fdatasync` on Linux and `fsync` elsewhere. `WithFS` injects another.

- `Rename` is required, not optional. The marker and the registry are published
  by temp-fsync-rename, and an in-place fallback would bring back the torn state
  the rename removes. An `FS` that cannot rename cannot host a WAL.
- The segment writer uses `WriteAt` only, so a file's implicit position never
  disturbs the block grid.
- Directory syncs use `FileMetadataSyncer.SyncMetadata` (a full `fsync`), never
  `Sync`: on Linux `Sync` is `fdatasync`, which may skip exactly the directory
  entry changes a directory sync exists to persist.
- `FilePreAllocator.PreAllocate` reserves segment space.
- `DirLocker.LockDir` takes `LOCK`. It is optional: with an `FS` that does not
  implement it, `Open` and `Repair` run unlocked, so a wrapper around the real
  filesystem must forward it.

## Test strategy

| Target | What it covers |
|---|---|
| `make test-waldb`, `make test-logdb` | unit and conformance tests, including crash simulation on an in-process crash filesystem (`crashfs_test.go`, `crash_durability_test.go`), durability generations (`durability_seq_test.go`), torn blocks and holes, mid-segment corruption, repair, retirement (`retired_test.go`, `node_retired_test.go`), poisoning, rollback under concurrency, aliasing and gap hardening |
| `make ci-errfs` | `test/errfs`: an `FS` that injects I/O errors into a real filesystem, exercising every error path through the public API |
| `make fuzz-waldb` | fuzzing of the chunk, entry, state and bootstrap codecs, the address and removed maps, record and segment replay, and the `WALFORMAT`, `COMPACTED` and `RETIRED` files |
| `make bench-waldb` | write, sync, compaction and read benchmarks |

`pkg/logdb/conformance_test.go` runs the same contract suite against
`memdb.MemDB` and `waldb.DB`.

## Observability

Metrics are injected, never global. `WithMetrics(m LogDBMetrics)` installs a
collector; `nil` costs nothing on the write path. The Prometheus collector and
metric names are in [observability](../observability/engineering.md). Write and
fsync latency are the pair to alert on: they separate "the disk is slow" from
"the pipeline is slow".

Logging uses `log/slog` with the caller's handler:

| Level | Event | Why it matters |
|---|---|---|
| ERROR | the DB is poisoned; the `error` attribute names the cause | the store has stopped accepting writes |
| ERROR | corruption under acknowledged data | the open is refused; see [Recovering from a refusal](#recovering-from-a-refusal) |
| ERROR | a gap on the read path | a hole in the stored log; the read fails |
| WARN | `replay merged a hard state that went back; writing the merged state` | the log held a hard state older than one before it |
| WARN | compaction floor re-derived at recovery | a compaction marker was lost |
| WARN | directory sync failed after garbage collection | deletions not yet durable; the epoch floor was not raised; with `flush_failed=true` the store has stopped |
| WARN | a barrier that cannot bind context | records are encrypted without positional binding |
| WARN | a barrier in plaintext mode | records are not encrypted |
| ERROR | a directory with segments but no `WALFORMAT` | the open is refused with `ErrWALFormatMissing` |
| ERROR | a barrier that starts to bind context after the open resolved that it cannot | further writes fail with `ErrBarrierContextBindingChanged`; logged once per shard |
| ERROR | `OPERATOR-AUTHORIZED WAL REPAIR` | `Repair` is about to discard records above the clean prefix |
| WARN | `WAL repair complete` | the node has lost its most recent records and must catch up from peers |
| WARN | `WithCheckEvery(0)` rejected | the disk monitor uses `DefaultCheckEvery` |
| WARN | `disk check after fallocate failure reports pressure` | segment pre-allocation failed and the monitor agrees |
| DEBUG | `disk usage check failed, continuing without blocking` | the `statfs` probe failed; writes are not blocked |

No key material, nonce or record payload appears in any log line. There are no
per-record counters: the write path is the hottest loop in the repository, and
the latency histograms cover the same ground per batch.

## Source files

| File | Holds |
|---|---|
| `pkg/logdb/logdb.go` | `LogDB`, optional interfaces, `AtRestProtection`, `EntryOverheadBytes` |
| `pkg/logdb/types.go` | storage-layer types, `CopyEntryCmd` |
| `pkg/logdb/errors.go` | `logdb` sentinels, `EntriesBelowCompactionFloorError` |
| `pkg/logdb/reader.go` | `LogReader` |
| `pkg/logdb/memdb/memdb.go` | the in-memory implementation |
| `pkg/logdb/internal/hardstate/hardstate.go` | the rule that a stored hard state never goes back, and the merge replay uses |
| `pkg/logdb/internal/logmem/logmem.go` | the count of entry bytes held in memory |
| `pkg/logdb/waldb/db.go` | `DB`, sharding, `SaveState`, reads, replay, record layouts, recovery errors |
| `pkg/logdb/waldb/segment.go` | segment I/O, blocks, `Sync`, sync mark, `ReadAll` and its damage classifier |
| `pkg/logdb/waldb/record.go` | chunk encoding, chunk types, durability sequence, positional context-AAD |
| `pkg/logdb/waldb/format.go` | the `WALFORMAT` marker |
| `pkg/logdb/waldb/retired.go` | the retired-replica registry |
| `pkg/logdb/waldb/repair.go` | `Repair` |
| `pkg/logdb/waldb/relocate.go` | `RelocateNode`, the relocation record (`0x10`), its replay, `RelocateError` |
| `pkg/logdb/waldb/reencrypt.go` | `Reencrypt` |
| `pkg/logdb/waldb/index.go` | the in-memory index |
| `pkg/logdb/waldb/compaction.go` | segment garbage collection |
| `pkg/logdb/waldb/compaction_floor.go` | the durable per-node compaction floors file, `ErrCompactionFloorsMalformed` |
| `pkg/logdb/waldb/copy.go` | deep copies on the read boundary |
| `pkg/logdb/waldb/options.go` | `Options`, defaults, validation |
| `pkg/logdb/waldb/errors.go` | sentinels and typed errors |
| `pkg/logdb/waldb/fs.go`, `sync_linux.go`, `sync_other.go` | `FS`/`File`, `osFS`, `fdatasync`/`fallocate` |
| `pkg/logdb/waldb/diskmon.go` | `DiskMonitor`, `DiskUsageFunc` |
| `pkg/logdb/waldb/diskmon_linux.go`, `diskmon_other.go` | the `statfs` probe and its zero-usage stub |
| `pkg/logdb/barrier_identity.go` | `SameBarrier` |
| `pkg/fsutil` | `MkdirAllSyncedWith`, `SyncDirWith`; `waldb.FileMetadataSyncer` aliases its `MetadataSyncer` |

## Related documentation

- [Wire format](../wire-protocol/engineering.md): `proto.Entry` and
  `proto.Membership`, which are separate layouts from the ones stored here
- [Seal barrier](../seal-barrier/architecture.md): epoch DEKs and sealing
  strategies behind `WALBarrier`
- [Compatibility](../compatibility/architecture.md): the format policy and the
  version discriminators that exist
- [Multi-group host](../multi-group-host/engineering.md): the commit worker's
  group commit, `Peer.Commit`, and the in-memory log buffer that sit above this
  layer
- [Testing infrastructure](../testing/infrastructure.md): the `test/errfs`
  harness
