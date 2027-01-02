# Log Storage — API

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/logdb`, `pkg/logdb/waldb`,
> `pkg/logdb/memdb` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## Transport coverage

go-quicraft is a library. The Go API is the API.

| Transport | This feature |
|---|---|
| **Embedded (Go call)** | the surface below |
| Unix socket / REST / gRPC / MCP | n/a: this repository serves no socket, HTTP handler, gRPC service or MCP tool |
| QUIC | n/a for storage. The QUIC listener carries Raft messages; entries reach the log through the engine's commit worker, never from a socket. |

## The interface

Import: `github.com/jeremyhahn/go-quicraft/pkg/logdb`

```go
type LogDB interface {
    Name() string
    SaveState(updates []Update) error
    IterateEntries(entries []Entry, size uint64, shardID, replicaID, low, high, maxSize uint64) ([]Entry, uint64, error)
    ReadState(shardID, replicaID uint64) (State, Membership, error)
    EntryRange(shardID, replicaID uint64) (firstIndex, length uint64, err error)
    RemoveEntriesTo(shardID, replicaID, index uint64) error
    Compact(shardID, replicaID uint64) error
    SaveSnapshot(shardID, replicaID uint64, snapshot Snapshot) error
    GetSnapshot(shardID, replicaID uint64) (Snapshot, error)
    RemoveNodeData(shardID, replicaID uint64) error
    NodeRemoved(shardID, replicaID uint64) (bool, error)
    ListNodeInfo() ([]NodeInfo, error)
    SaveBootstrap(shardID, replicaID uint64, bootstrap Bootstrap) error
    GetBootstrap(shardID, replicaID uint64) (Bootstrap, bool, error)
    RelocateNode(shardID, replicaID uint64, dataDir, snapshotPath string) error
    Close() error
}

type LogHoldStore interface {
    SaveLogHold(shardID, replicaID uint64, hold LogHold) error
    GetLogHold(shardID, replicaID uint64) (LogHold, bool, error)
    ClearLogHold(shardID, replicaID uint64) error
}
```

`LogHoldStore` is optional, like `LogMemoryReporter`: it is not part of
`LogDB`, so a `LogDB` compiles without it. waldb and memdb implement it. A `LogDB` that does not can hold no hold, and the host
reads it as holding none.

`LogHold{Index, Term, Cause uint64}` is a replica's log hold: it must not vote
or campaign until its durable log reaches `Index` (`math.MaxUint64` while the
index is not known). `Cause` is one of the `LogHoldCause*` constants, 1 to 5.
`SaveLogHold` replaces any earlier hold and returns once it is durable; it
refuses a hold with a zero `Index` or an unknown `Cause` with
`ErrInvalidLogHold` (`ValidLogHold` reports the same rule). `ClearLogHold`
durably ends the hold and does nothing for a replica that has none.
`RemoveNodeData` drops the hold. Nothing in this release sets one.

`RelocateNode` replaces the `DataDir` of a stopped node's bootstrap record and
the `Filepath` of its snapshot record together, so that a crash leaves both old
values or both new ones. For a node with a snapshot and no bootstrap record it
replaces the path alone. A `LogDB` written against v1.0.0-rc.2 has to add it.

The doc comments on the declaration (`pkg/logdb/logdb.go`) carry the
per-method contract; [engineering.md](engineering.md) restates what an
implementer must get right. The contracts below are repeated here because
getting most of them wrong corrupts data silently instead of failing a test.

**No aliasing, in either direction.**

- `SaveState` must not retain or alias the caller's `Entry.Cmd` backing arrays.
  Callers reuse those buffers after it returns.
- `IterateEntries` must not return an `Entry` whose `Cmd` aliases the store's
  memory. The returned payloads are the caller's to keep and to modify, and what
  a caller would otherwise write through into is the live log this replica
  serves to followers and replays on restart. `CopyEntryCmd(e Entry) Entry`
  returns an entry that owns its `Cmd`.

**Size accounting in `IterateEntries`.** Each entry is charged
`EntryOverheadBytes + len(Cmd)` against `maxSize`, and `maxSize` 0 means
unlimited. Iteration stops before the entry that would cross the limit, except
that one entry is always returned when the result slice is still empty, even if
it alone exceeds `maxSize`. A non-empty slice passed in whose `size` has already
used the budget gets nothing appended, and no error.

**Writes.** A store that writes to disk returns from `SaveState` and
`SaveSnapshot` only once the write is durable. Of an `Update`'s entries and
state, a crash may lose the state while keeping the entries, never the reverse.
A crash may also keep an `Update`'s state and lose its snapshot; recovery then
lowers the commit index to what the log and any surviving snapshot hold.
`Update.Entries`
is ascending and without gaps, and a node's log starts at index 1. An `Update`
whose first entry is already stored overwrites: every stored entry from that
index on goes, higher ones included. A store may refuse an entry or a
membership larger than it can hold; waldb does, and the whole batch is refused.

**The compaction floor.** `RemoveEntriesTo(index)` makes `index` the node's
floor. The floor never goes back, may be set past the last entry (which removes
every entry), is recorded for a node the store has not seen, and outlives a
restart of a store on disk. `IterateEntries` with `low` at or below it returns
`ErrCompacted`; every node's floor starts at 0, so `low` 0 does too. A snapshot
newer than the log removes no entry: only `RemoveEntriesTo` does.

**Listing nodes.** `ListNodeInfo` returns every node that holds entries, a hard
state, a snapshot, a bootstrap record or a log hold, in no order, and no node
`RemoveNodeData` removed. Whether a node known only by its floor is listed
differs between waldb and memdb.

**Wrapped errors.** A store may wrap the errors below; the host matches them
with `errors.Is`.

**Retirement.** `RemoveNodeData` removes a node's data and retires its
`(shardID, replicaID)` for good. `NodeRemoved` reports that from then on (across
restarts in `waldb`), and every call that would store something for the node
fails with `ErrReplicaRetired`. A removed
replica must rejoin under a new replica ID: its term and vote went with its
data, so reusing the ID could let it vote twice in one term.

**Snapshot bounds.** `SaveSnapshot`, and a snapshot carried in an `Update`, are
refused when the index or term is at or above the protocol bound
(`Snapshot.CheckBounds`). `SaveSnapshot` refuses a snapshot at index 0, or at or
below the stored one, with `ErrSnapshotOutOfDate`; `SaveState` skips a stale
snapshot silently.

### Errors

| Error | Meaning |
|---|---|
| `ErrNoState` | no saved hard state for this node |
| `ErrNoSnapshot` | no saved snapshot |
| `ErrNoBootstrap` | no saved bootstrap record; `GetBootstrap` does not return it, it answers `(Bootstrap{}, false, nil)`; from `RelocateNode`, no snapshot record naming a file either |
| `ErrRelocateSnapshotPath` | `RelocateNode` with a snapshot path for a node that has none recorded, or without one for a node that has. Nothing is changed. |
| `ErrClosed` | the store is closed |
| `ErrCompacted` | `low` is at or below the node's compaction floor |
| `ErrUnavailable` | unknown node, or a range holding no entries |
| `ErrSnapshotOutOfDate` | `SaveSnapshot` with a snapshot no newer than the stored one, or at index 0 |
| `ErrLogGapDetected` | the stored range does not begin exactly at `low`, an interior index is missing, or the stored count disagrees with the first..last span. A log hole is never served as a short result. |
| `ErrEntriesBelowCompactionFloor` (`*EntriesBelowCompactionFloorError`) | an `Update` whose first entry is at or below the floor. The whole batch is refused and nothing is stored: those indexes are already deleted, so writing them would replace the live suffix above the floor with entries nothing can serve. |
| `ErrReplicaRetired` | a write names a node `RemoveNodeData` removed |
| `ErrInvalidLogHold` | `SaveLogHold` with a zero `Index` or an unknown `Cause`; `waldb` also fails `Open` with it when a stored hold is not valid |
| no exported sentinel; the text starts `logdb: hard state goes back` | an `Update` whose hard state has a lower term than the stored one, or another vote in the same term. The whole batch is refused and nothing is stored: a replica that forgets its term or vote can vote twice. |

`ErrCompacted` and `ErrUnavailable` are also the Raft log's own errors for a
compacted index and an index past the end of the log; it has no separate
sentinel. Match them with `errors.Is` wherever they surface, including in a
`ShardFailedInfo.Err` or a `CommitError`.

[engineering.md](engineering.md#recovery-error-reference) covers `waldb`'s
errors and which paths fail closed.

### Optional interfaces

The engine type-asserts for these. A `LogDB` that implements none still works;
each one enables a capability without changing a contract.

| Interface | Method | Enables |
|---|---|---|
| `AtRestProtectedLogDB` | `AtRestProtection() AtRestProtection` | the store's own statement of at-rest protection: `AtRestUnprotected` (the zero value, and what a missing implementation means), `AtRestNonDurable`, `AtRestBarrierEncrypted`, or `AtRestHostRouted` (each record goes through a dedicated per-shard barrier or through one host-wide route that may be plaintext; a multiplexing LogDB, or a `waldb` under a plaintext-mode barrier). A host that requires encryption checks this instead of inferring it from the presence of a barrier, and accepts `AtRestHostRouted` only under `WithoutEncryption` or when that route writes through its own `WithBarrier` barrier. |
| `EpochAwareLogDB` | `MinLiveEpoch() (uint64, error)` | the safe-purge floor for barrier DEKs. `0` with a nil error means no encrypted records, or no barrier. |
| `PerBarrierEpochAwareLogDB` | `MinLiveEpochForBarrier(barrier any) (epoch uint64, known bool, err error)` | the same floor, restricted to one barrier's records |
| `BarrierShardEnumerator` | `ShardsForBarrier(barrier any) (shards []uint64, known bool)` | the complete shard set behind a barrier, when that set is fixed |
| `LogMemoryReporter` | `LogMemory(shardID, replicaID uint64) uint64` and `TotalLogMemory() uint64` | the bytes the live log holds in memory, one replica or all. The host reports 0 for a store without it. |
| `LogHoldStore` | the three methods [above](#the-interface) | durable log holds |

The `barrier` handle of `MinLiveEpochForBarrier` and `ShardsForBarrier` is
matched with `logdb.SameBarrier(a, b any) bool`, the one identity rule the
host, the snapshot pool and `waldb` also use: identity is pointer identity, and
a nil or non-pointer handle matches nothing, not even a copy of itself. The
handle's dynamic value need not be comparable, so an implementation must never
compare it with `==` or use it as a map key (either panics on a value holding a
slice or map), and must answer `known == false` for a handle that is not a
pointer.

`waldb.DB` implements all of these except `BarrierShardEnumerator`.
`memdb.MemDB` implements `AtRestProtectedLogDB` (reporting `AtRestNonDurable`),
`LogMemoryReporter` and `LogHoldStore`. Nothing in this
repository implements `BarrierShardEnumerator`; it exists for a multiplexing
per-tenant `LogDB`.

The three-value form of `MinLiveEpochForBarrier` is a fail-safe contract.
Callers must honour it before purging any DEK:

| Result | Means | May purge below the floor? |
|---|---|---|
| `known == false` | the store cannot attribute the barrier: it holds no records under it, or cannot prove which records belong to it | No |
| any error | the value could not be determined | No |
| `known == true, epoch == 0` | the store owns the barrier and has no live encrypted records | yes, as far as this store goes; other floors still apply |
| `known == true, epoch > 0` | the oldest live record under this barrier is at `epoch` | not below `epoch` |

With two return values, "unknown barrier" and "zero live records" look the
same, and reading the first as the second over-purges.

### Types

`Entry`, `State`, `Membership`, `Snapshot`, `Bootstrap`, `Update`, `NodeInfo`,
`LogHold`. They are deliberately separate from `pkg/proto`'s types so serialization and
persistence change independently. Every field must be persisted; see
[engineering.md](engineering.md#storage-layer-types) for what breaks when one
is dropped.

`LogReader` (`NewLogReader(shardID, replicaID, logdb)`) is the read-side
adapter the Raft peer uses. Its `IndexRange` returns the first and last
available entry indices. The reader holds no entries when the first is above
the last, as after `ApplySnapshot` of a snapshot at N, where it returns
(N+1, N), or when both are 0, for a reader with no entries whose log starts at
index 0. `CreateSnapshot` records a snapshot and leaves the range as it was.

```go
func (lr *LogReader) IndexRange() (first, last uint64) // no entries when first > last, or (0, 0)
func (lr *LogReader) GetRange(low, high, maxSize uint64) ([]proto.Entry, error)
func (lr *LogReader) GetRangeCopy(low, high, maxSize uint64) ([]proto.Entry, error)
func (lr *LogReader) Term(index uint64) (uint64, error)
func (lr *LogReader) SetRange(firstIndex, length uint64) error
func (lr *LogReader) SetState(state proto.State)
func (lr *LogReader) Append(entries []proto.Entry) error
func (lr *LogReader) PersistBootstrap(entries []proto.Entry, state proto.State) error
func (lr *LogReader) NodeState() (proto.State, proto.Membership)
func (lr *LogReader) SetMembership(m proto.Membership)
func (lr *LogReader) CreateSnapshot(ss proto.Snapshot) error
func (lr *LogReader) ApplySnapshot(ss proto.Snapshot) error
func (lr *LogReader) Snapshot() proto.Snapshot
func (lr *LogReader) RefreshSnapshotFileSize(index, fileSize uint64) error
func (lr *LogReader) Compact(index uint64) error
func (lr *LogReader) CompactTo(index uint64) (bool, error)
```

`GetRange` returns a reused buffer and is for the step worker only; any other
goroutine uses `GetRangeCopy`, which returns entries the caller owns. `CompactTo`
is `Compact` that also reports whether the start of the log moved.

```go
const EntryOverheadBytes = 84
```

## The durable implementation

Import: `github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb`

### Open a store

```go
func Open(dir string, opts ...Option) (*DB, error)
```

| Option | Effect | Default |
|---|---|---|
| `WithBlockSize(n)` | block size: a power of two, at least 16 bytes | 32 KiB. Immutable for the life of the directory; `Open` refuses a changed value (`ErrWALGeometryMismatch`). |
| `WithMaxFileSize(n)` | segment rotation threshold, at most 4 GiB − 1 (`ErrInvalidMaxFileSize` above, or at 0 or less) and at least two blocks (`ErrSegmentTooSmallForEntry` below) | 64 MiB. Safe to change on a populated directory: recovery never reads it, so it only moves future rotations. |
| `WithNoSync(true)` | skip every fsync and every directory sync | off. Tests and container benchmarks only. Nothing in such a segment is ever acknowledged, so recovery is always free to truncate it. |
| `WithBarrier(b WALBarrier)` | at-rest encryption | none. The barrier must be initialized and unsealed before `Open`; a sealed one fails with `ErrBarrierContextUnresolved`. |
| `WithMetrics(m LogDBMetrics)` | `SaveState` write latency, fsync latency (also of the sync and the close at a segment rotation, and of each segment close at `Close`), compaction latency, and record bytes written (after encryption, without block framing) | nil, which skips collection |
| `WithFS(fs FS)` | filesystem abstraction | `DefaultFS()`. The fault-injection seam. An `FS` that also implements `DirLocker` (as `DefaultFS()` does) is used to lock the directory; one that does not opens unlocked, so a wrapper around the real filesystem should forward `LockDir`. |
| `WithDiskMonitorOpts(maxBytes, ...DiskMonitorOption)` | disk-usage ceiling | none |

`DiskMonitorOption`s: `WithWarningPercent` (default `DefaultWarningPercent` =
0.85), `WithFullPercent` (default `DefaultFullPercent` = 0.95), `WithCheckEvery`
(default `DefaultCheckEvery` = 100 writes), `WithOnWarning`, `WithOnFull`,
`WithOnRecovery`, `WithDiskUsageFunc`, `WithOnSample` (a `func(s DiskSample)
func()` called for every sample; the function it returns runs after the monitor
releases its lock) and `WithSampleClock` (an `*atomic.Uint64` that several
monitors share to order their samples). Thresholds are fractions of `maxBytes`,
compared with the used bytes of the whole filesystem (`statfs` total minus
available; a stub reporting zero on non-Linux).
`WithCheckEvery(0)` logs a WARN and uses the default. `DiskUsageFunc` is
`func(dir string) (usedBytes uint64, err error)`.
`WithOnWarning` is not called when a sample goes from below the warning
threshold straight to the full one.
At or past the full threshold `SaveState` returns `ErrDiskFull`. When usage
cannot be read, the write is allowed. `SaveSnapshot`, bootstrap and compaction
writes are not checked. A
`DiskMonitor` can also be built on its own with `NewDiskMonitor`. Its
`MaybeCheck() error` counts a write and samples when one is due (every call
while the monitor is full), `ForceCheck() error` samples at once, and
`WriteCount() uint64` returns the count. `Full() bool` reports whether the
latest sample was at or above the full threshold. `DiskSample.Seq` orders the
samples of monitors that share a clock.

A directory has one writer. `Open` takes a non-blocking exclusive lock on
`dir/LOCK` (flock on unix, `LockFileEx` on Windows) before it replays a
segment, and holds it until `Close`. A second `Open` of the same directory, in
this process or another, fails with a `*DBOpenError` wrapping
`fsutil.ErrDirLocked` (`quicraft.ErrDirLocked` is the same value) that names
the lock file. An `Open` that fails after taking the lock releases it, and the
kernel releases it when the process dies. The lock file is never removed.

`Options` is a declarative mirror of these (`WALDir`, `BlockSize`,
`MaxFileSize`, `NoSync`) with `DefaultOptions`, `SetDefaults` and `Validate`;
`Open` does not take it. A record is bounded by segment geometry, an entry's
`Cmd` by 8 MiB (`ErrCmdTooLarge`), each membership map by 10,000 entries and
`Bootstrap.DataDir` by 4096 bytes (`ErrMembershipTooLarge`), and the batch Raft
hands to `SaveState` by `config.Config.MaxApplyEntrySize`.

Besides the `LogDB` methods, `*DB` has `CompactedTo`, `MinLiveEpoch`,
`MinLiveEpochForBarrier`, `AtRestProtection`, `LogMemory`, `TotalLogMemory`,
the `LogHoldStore` methods, and the single-node conveniences `SaveEntries`,
`GetEntries`, `SaveNodeState` and `GetState`.

`Compact` makes the shard directory's compaction floors durable in its
`COMPACTED` file before it unlinks any segment, and unlinks nothing when that
publication fails: the error is returned and the next call retries. The floor
`CompactedTo` reports after a restart is the higher of that file's and the
replayed marker's, so a torn marker block cannot lower it (see
[Reconciling a lost compaction floor](engineering.md#reconciling-a-lost-compaction-floor)).

### Repair a corrupt segment

```go
func Repair(dir string, target RepairTarget, opts ...Option) (RepairResult, error)

type RepairTarget struct {
    ShardIndex int    // WAL shard, in [0, DefaultShardCount)
    SegmentID  uint64
    TruncateAt int64  // must equal the clean-prefix end the scan computes
}
type RepairResult struct {
    RecordsKept     int
    BytesDiscarded  int64
    SegmentsDeleted []uint64
}
```

Run it with the database closed: it takes the directory's `LOCK` and is refused
with `fsutil.ErrDirLocked` while another opener holds it. Use the same `WithBlockSize` the directory
was written with. Every field of `RepairTarget` comes from the
`*SegmentCorruptionError` `Open` returned (`ShardIndex`, `SegmentID`,
`CleanEnd`). It refuses a segment that is not corrupt (`ErrRepairNoCorruption`),
an offset that is not the clean-prefix end (`ErrRepairOffsetMismatch`,
`*RepairOffsetMismatchError`), and a shard index out of range
(`ErrRepairShardOutOfRange`). A repair discards data, which is why recovery
never runs one on its own. Recovery itself truncates only an interrupted write,
which was never acknowledged; it never discards acknowledged data.
A repair that fails after it has started deleting
segments still returns, beside the error, a `RepairResult` whose
`SegmentsDeleted` lists the segments already removed or emptied, and a failed
`Sync` or `Close` after the cut still reports the bytes cut in
`BytesDiscarded`. After any error of the removal step, a `*DirSyncError` or a
`*RecoveryError`, the listed removals are not proven durable and may not
survive a crash: run the repair again before the node is started.

### Read a closed store

```go
func ReadClosedReplica(dir string, shardID, replicaID uint64, opts ...Option) (ClosedReplica, error)

type ClosedReplica struct {
    Retired       bool // removed for good; every other field is zero
    HasSnapshot   bool
    Snapshot      logdb.Snapshot
    HasState      bool
    State         logdb.State
    HasBootstrap  bool
    Bootstrap     logdb.Bootstrap
    HasHold       bool
    Hold          logdb.LogHold
    Entries       []logdb.Entry // without a missing index
    FirstAboveGap uint64        // lowest index above a missing one, or 0
    Damage        *ClosedReplicaDamage
}
type ClosedReplicaDamage struct {
    ShardIndex int
    SegmentID  uint64
    CleanEnd   int64
    Refusal    error // why Open refuses; nil for an interrupted write
}
```

Reads what a store holds for one replica, also a store that `Open` refuses because
of damage. It writes no record, cuts and deletes nothing, and purges no key. It ends
where `Repair` would cut, so it returns the same entries before and after a repair.
`quicraft.ExportLostReplica` is built on it
([snapshots](../snapshots/user.md#export-a-lost-replica)).

It takes the directory's `LOCK` and is refused with `fsutil.ErrDirLocked` while
another opener holds it. A directory without a WAL format marker is refused with
`ErrNotWALDirectory`. Of the options only `WithBarrier` and `WithFS` are used; the
block size is the one the directory records. A sealed barrier is refused with
`ErrBarrierContextUnresolved` and a wrong key with `*WALDecryptError`. The entries
are held in memory.

### Re-encrypt a WAL

```go
func Reencrypt(srcDir string, srcBarrier WALBarrier, dstDir string, dstBarrier WALBarrier,
    snapFn SnapshotReencryptFunc, opts ...Option) (count int, err error)

type SnapshotReencryptFunc func(shardID, replicaID uint64, snap logdb.Snapshot) (dstEpoch uint64, err error)
```

Copies every node into an empty `dstDir` and returns how many nodes it copied.
`dstDir` must be absent or empty (a lock file left by an earlier open does
not count); this is checked before anything is created
or changed there, and any other destination is refused with a
`*ReencryptError` whose `Op` is `"dest-not-empty"`, wrapping `fs.ErrExist`. A
destination another opener holds is refused as before (`Op` `"open-dest"`,
wrapping `fsutil.ErrDirLocked`).
Either barrier may be nil for a plaintext side. `opts` apply to both sides, so
pass the options the node normally opens its WAL with. This is the supported
path for a sealing-strategy change; changing it in place across a restart is
not. After a run that failed part way, delete the partial destination before
you try again: the next run refuses it as not empty. Delete it only if you
know that it was absent or empty before the run that failed. A run refused
with `Op` `"dest-not-empty"` or with `fsutil.ErrDirLocked` wrote nothing
there. After either, and after any other `"open-dest"` error, check what that
directory holds before you delete anything.

Snapshot data files are not in the WAL. `snapFn` must re-encrypt each node's
file and return its new epoch; when either barrier is set and a node has a
snapshot, a nil `snapFn` fails with `ErrSnapshotReencryptRequired`. Run it with
the node stopped. The source is opened normally, so recovery may truncate an
interrupted write in it. After a failed run, start again with a new directory.

`Reencrypt` carries over the snapshot file length recorded in the source. When
re-encryption can change that length, plaintext to sealed or back included, use
`ReencryptSized`, whose callback also returns the new length. A snapshot file
whose length differs from the recorded one is refused when the shard starts.

```go
func ReencryptSized(srcDir string, srcBarrier WALBarrier, dstDir string, dstBarrier WALBarrier,
    snapFn SnapshotReencryptSizedFunc, opts ...Option) (count int, err error)

type SnapshotReencryptSizedFunc func(shardID, replicaID uint64, snap logdb.Snapshot) (dstEpoch, dstFileSize uint64, err error)
```

### The filesystem seam

```go
type FS interface {
    OpenFile(name string, flag int, perm fs.FileMode) (File, error)
    Open(name string) (File, error)
    MkdirAll(path string, perm fs.FileMode) error
    ReadDir(name string) ([]fs.DirEntry, error)
    Stat(name string) (fs.FileInfo, error)
    Remove(name string) error
    Rename(oldpath, newpath string) error
}
func DefaultFS() FS
```

`File` is `Read`, `ReadAt`, `Write`, `WriteAt`, `Seek`, `Stat`, `Truncate`,
`Sync` and `Close`. `FileMetadataSyncer` (`SyncMetadata`) and
`FilePreAllocator` (`PreAllocate`) are optional and found by type assertion.
`FileMetadataSyncer` is an alias of `fsutil.MetadataSyncer`: every directory
fsync goes through `fsutil.SyncDirWith`, which uses `SyncMetadata` when the
handle has it.
`Rename` is required: an embedder's own `FS` must provide it. `DirLocker`
(`LockDir(dir, name string) (io.Closer, error)`) is optional; an `FS` without
it opens the directory unlocked.

### The barrier seam

```go
type WALBarrier interface {
    Encrypt(dst, plaintext []byte) ([]byte, error)
    Decrypt(dst, ciphertext []byte) ([]byte, error)
    EncryptWithEpoch(dst, plaintext []byte) ([]byte, uint64, error)
    DecryptForEpoch(dst, ciphertext []byte, epoch uint64) ([]byte, error)
    CurrentEpoch() uint64
}
```

Declared here instead of imported from `pkg/seal`, so the two are tested
independently. At `Open`, a configured barrier must also provide
`EncryptWithContext`, `DecryptWithContext`, `IsHardwareMode`,
`SupportsContextAAD` and `ContextBindingResolved`; `*seal.Barrier` does. A
barrier missing only `ContextBindingResolved` fails with
`ErrBarrierContextBindingUnreportable`, one missing the rest with
`ErrBarrierContextUnsupported`. Note that `seal.ContextBinding`'s zero value is
`ContextBindingUnresolved`, not a binding.

### Errors

Sentinels: `ErrCorruptedRecord`, `ErrMidSegmentCorruption`,
`ErrNonFinalSegmentCorruption`, `ErrAcknowledgedDataLost`,
`ErrRecordSequenceRegression`, `ErrUnknownPayloadType`,
`ErrUnsupportedMembershipVersion`, `ErrUnsupportedSnapshotCompression`,
`ErrNotWALDirectory`, `ErrWALFormatMissing`, `ErrWALFormatMalformed`,
`ErrWALFormatUnsupportedVersion`, `ErrWALGeometryMismatch`,
`ErrRetiredRegistryMalformed`, `ErrCompactionFloorsMalformed`,
`ErrBarrierContextUnsupported`,
`ErrBarrierContextBindingUnreportable`, `ErrBarrierContextUnresolved`,
`ErrBarrierContextBindingChanged`, `ErrLandingSegmentOverflow`,
`ErrDBPoisoned`, `ErrDiskFull`, `ErrRecordTooLarge`, `ErrCmdTooLarge`,
`ErrMembershipTooLarge`, `ErrSegmentFull`,
`ErrClosed`, `ErrBufferTooSmall`, `ErrInvalidRecordType`,
`ErrSnapshotReencryptRequired`, the replay decode errors
(`ErrTruncatedEntryRecord`, `ErrTruncatedStateRecord`,
`ErrTruncatedSnapshotRecord`, `ErrTruncatedBootstrapRecord`,
`ErrTruncatedCompactionRecord`, `ErrTruncatedRelocateRecord`),
`ErrRelocateRecordUnresolved`, the option errors (`ErrEmptyWALDir`,
`ErrInvalidBlockSize`, `ErrInvalidMaxFileSize`, `ErrSegmentTooSmallForEntry`)
and the repair sentinels above.

Typed errors: `*SegmentCorruptionError`, `*RecoveryError`, `*DBOpenError`,
`*SegmentReadError`, `*SegmentCreateError`, `*SegmentDiscardError`,
`*WALEncryptError`, `*WALDecryptError`, `*WALWriteError`, `*BatchWriteError`,
`*DirSyncError`, `*DiskUsageError`, `*CompactionDeleteError`,
`*CompactionReadDirError`, `*ReencryptError`, `*WALFormatVersionError`,
`*WALGeometryMismatchError`, `*RepairOffsetMismatchError`,
`*WriteBootstrapBatchModeError`, `*RelocateError`.

Fields that help to find the cause: `SegmentReadError.Offset` is the file offset
of the failed read; `WALWriteError.WriteErr`, `TruncateErr` and `SwitchErr` are
the failed write and the two steps of its recovery; `BatchWriteError.WriteErr`
is the failed write and `DiscardErrors` holds the rollback failures, one per
shard; `WALFormatVersionError.Supported` is the version this build reads; `RepairOffsetMismatchError.Requested` is the
offset the caller gave.

`IsCleanRefusal(err, cause error) bool` reports whether `err` is a write refused
because of `cause` with nothing left behind: the error wraps `cause` and carries
no poisoned store, failed rollback or failed segment recovery.

When each is raised, and which fail closed:
[engineering.md](engineering.md#recovery-error-reference).

### Constants

```go
const DefaultShardCount = 16
const (
    DefaultWarningPercent = 0.85
    DefaultFullPercent    = 0.95
    DefaultCheckEvery     = 100
)
const (
    RecordFull     byte = 1
    RecordFirst    byte = 2
    RecordMiddle   byte = 3
    RecordLast     byte = 4
    RecordSyncMark byte = 5
)
```

## The in-memory implementation

Import: `github.com/jeremyhahn/go-quicraft/pkg/logdb/memdb`

```go
func New() *MemDB
```

Satisfies `logdb.LogDB`, `logdb.AtRestProtectedLogDB`,
`logdb.LogMemoryReporter` and `logdb.LogHoldStore` with no durability.
The `Host` selects it with `WithMemoryLogDB()`.

## Versioning and deprecation

- `walFormatVersion` = 1, recorded in the `WALFORMAT` marker and checked
  before any segment is read.
- The membership section inside a snapshot record has its own version byte,
  `membershipSectionVersion` = 1. It is separate from
  `proto.WireVersion` and from `proto.Membership`'s persisted format version.
- Each version is checked against the closed set `{current, previous}`, which is
  1 alone today. From v1.0.0-rc.2 on, a layout change raises its version, or
  takes the next free payload-type byte for a record, and the next release also
  reads the one before it.
- A build refuses what it cannot read: a record type it does not know fails
  replay with `ErrUnknownPayloadType`. An older build does not read what a newer
  one wrote, so after a downgrade start the newer build again.

The policy and the per-release upgrade notes are in
[`../compatibility/`](../compatibility/architecture.md).
