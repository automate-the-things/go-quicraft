# Snapshots — API

> **Status: NORMATIVE** · Scope: go-quicraft snapshot creation, streaming,
> import/export and re-encryption · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Transport coverage

go-quicraft is a library. The Go API is the API.

| Transport | This feature |
|---|---|
| **Embedded (Go call)** | the surface below |
| **QUIC** | snapshot transfer between replicas: `proto.SnapshotChunk` frames on a dedicated frame path, outside the stream pool. Not a client-facing API: no caller can request a snapshot over it. |
| Unix socket / REST / gRPC / MCP | n/a: this repository serves none of them |

## Go API

Import: `github.com/jeremyhahn/go-quicraft/pkg` (package `quicraft`)

### Request a snapshot

```go
func (h *Host) RequestSnapshot(ctx context.Context, shardID uint64, opt SnapshotOption) (*RequestState, error)
func (h *Host) SyncRequestSnapshot(ctx context.Context, shardID uint64, opt SnapshotOption) (uint64, error)
```

| | |
|---|---|
| Request | the shard and a `SnapshotOption`; `DefaultSnapshotOption` (the zero value) uses the shard's defaults |
| Response | a `*RequestState` whose result carries the snapshot index, or the index directly from the sync form. The index is 0, with no error, when nothing was applied since the last recorded snapshot |
| Errors | on submit: `*SnapshotOptionError` (`ErrInvalidSnapshotOption`), `ErrShardNotFound`, `ErrShardPaused`, `ErrBarrierSealed` (the shard's barrier is sealed), `ErrShardNotReady`, `ErrSnapshotInProgress`, `ErrBusy`, `ErrDraining`, `ErrClosed`, and `ErrCanceled` / `ErrTimeout` for a context already done (nothing is started). From the save: `*SnapshotFailedError` (wrapping `*SnapshotSavePanicError` when `SaveSnapshot` panicked), `*SnapshotTooLargeError`, `ErrSnapshotBarrierSealed`, `ErrStopped` (the snapshot pool stopped), `ErrAborted` (transient, retry; also when `StopShard` stopped the shard before the save completed), `ErrClosed` (the host closed before the save completed). The save can also end with `ErrShardPaused`, `ErrShardBarrierUnresolved` or `ErrSnapshotCorrupt`. Both forms return `ErrTimeout` when the context's deadline, or one hour, passes first, and the sync form returns `ErrCanceled`; the save itself keeps running. |
| Permission | none; in-process call |

```go
type SnapshotOption struct {
    ExportPath                 string   // absolute; created if absent
    CompactionOverhead         uint64   // used only with OverrideCompactionOverhead
    OverrideCompactionOverhead bool
    Exported                   bool     // implied by ExportPath; refused without one
}
func (o *SnapshotOption) IsExport() bool
func (o *SnapshotOption) Validate() error
```

`ExportPath` writes the files `snapshot.dat` and `snapshot.meta`. They are not an
import artifact: `ImportSnapshot` accepts only what `ExportSnapshot` or
`ExportLostReplica` wrote.

An export must name its destination: `Exported` without `ExportPath` is refused
at the request with `*SnapshotOptionError` for the field `ExportPath`, as is a
relative `ExportPath`. Set `ExportPath` alone to export.

An exported snapshot is also written to the standard snapshot directory, so log
compaction still happens.

If nothing has been applied since the last recorded snapshot, a request with
`ExportPath` fails with `*SnapshotFailedError` and writes no files. The last
snapshot is still valid: export it with `ExportSnapshot`.

### Force log compaction

```go
func (h *Host) RequestCompaction(shardID, replicaID uint64) error
```

Deletes the replica's WAL segments that no longer hold a live record. It does not
move the point the log is compacted to: a snapshot save does that, keeping
`CompactionOverhead` entries. So after `RequestCompaction` alone every entry
still in the log is still there; take a snapshot first to free more.

Errors: `*ReplicaNotFoundError` (the host runs another replica of the shard; a
shard that is not running is not an error), `ErrShardPaused`, `ErrClosed`, and
the log store's own errors.

### Export a snapshot to a writer

```go
func (h *Host) ExportSnapshot(ctx context.Context, shardID uint64, w io.Writer) error
```

| | |
|---|---|
| Request | the shard and a destination writer |
| Response | none; the artifact is streamed to `w` |
| Errors | `ErrSnapshotNotFound` (the shard has no snapshot yet, or its data file is missing; any other failure to open the file is returned as the wrapped I/O error), `ErrSnapshotCorrupt` (the stored file fails its recorded length or hash, or a frame fails to decrypt), `ErrSnapshotSizeMismatch` (before anything is written: the snapshot's LogDB record states a nonzero size and the data file has another), `ErrSnapshotEncryptedBarrierUnavailable` (an encrypted snapshot and no barrier, or a sealed one), `ErrShardNotFound`, `ErrShardBarrierUnresolved`, `ErrClosed`, `ErrCanceled` / `ErrTimeout` |
| Permission | none |

Needs a live `Host` that knows the shard. The artifact is a header, the
plaintext data and a trailer with the length and xxhash64 of header and data.
The trailer is written last and only on success, so the output of a failed
export cannot be imported. On any error, discard what `w` received.

`ImportSnapshot` accepts at most 4 GiB of snapshot data, whatever the shard's
`MaxSnapshotSize` is, and refuses a larger artifact with
`*SnapshotTooLargeError`. The export does not warn you. If your snapshots can
exceed 4 GiB, do not rely on export and import as your only backup.

### Export a lost replica

```go
func ExportLostReplica(ctx context.Context, cfg LostExportConfig) (DataLossAdmission, error)

type LostExportConfig struct {
    WALDir       string // of the stopped host
    ShardID      uint64
    ReplicaID    uint64
    DeploymentID uint64 // copied into the record

    Barrier         Barrier // nil for a store without encryption
    SnapshotBarrier Barrier // nil means Barrier

    Artifact           string // a new file; empty returns the facts only
    CreateStateMachine sm.CreateFunc
    WorkDir            string // missing or empty; the state is built here
    AdmittedBy         string
    Reason             string

    Logger *slog.Logger // nil means slog.Default()
}

const DataLossAdmissionFile = "data-loss-admission.json"
```

A package function, not a `Host` method: it reads the store of a stopped, lost
replica under the lock a host takes and changes neither the store nor the
snapshot. The artifact has the format of `ExportSnapshot`, with the index and term
of the last entry the store proves: the last one that is readable and has no
missing index before it. Entries above the saved commit index are included.

| | |
|---|---|
| Request | the lost replica, the barriers of its store, and, for an artifact, where to write it, the state machine factory, an empty directory to build in, and who admits the loss and why |
| Response | the `DataLossAdmission`. With `Artifact` empty it has the facts only, nothing is written, and the fields below `Artifact` are not used |
| Errors | `*LostExportError` for a replica that must not be exported. `ErrInvalidConfig`: no factory, no `WorkDir` or one that is not empty, `WorkDir` or `Artifact` inside `WALDir`, or a state machine that opened existing data. `ErrInvalidSMType`. `fs.ErrExist`: the artifact or a `DataLossAdmissionFile` is already there. `waldb.ErrNotWALDirectory`. `ErrCanceled` / `ErrTimeout`. Also the errors of the state machine, the store and the files. After an error no artifact is left, unless removing it failed too: the error then says so, and a complete artifact keeps its `DataLossAdmissionFile` |
| Permission | none in this library; the caller authenticates `AdmittedBy` |

`DataLossAdmission` is the content of `DataLossAdmissionFile`, as JSON:

| Field | JSON | Meaning |
|---|---|---|
| `AdmittedBy`, `Reason` | `admitted_by`, `reason` | who admits the loss and why; absent in the facts |
| `Time` | `time` | when the store was read, in UTC |
| `DeploymentID`, `ShardID`, `ReplicaID` | `deployment_id`, `shard_id`, `replica_id` | the lost replica |
| `Cause` | `cause` | how the store shows the loss: `DataLossCommitAboveLog` (`commit above the log`), `DataLossAcknowledgedEntries` (`lost acknowledged entries`), `DataLossRepair` (`repair`) or `DataLossEmptyDirectory` (`empty directory`) |
| `Index`, `Term` | `index`, `term` | the last entry in the export |
| `SnapshotIndex` | `snapshot_index` | the replica's snapshot, 0 without one |
| `CommitIndex` | `commit_index` | the last saved commit index the store can still read; with `Damage` it can be lower than the one that was saved, or 0 |
| `Damage` | `damage`, with `wal_shard`, `segment_id`, `offset`, `reason` | where the log's damage begins (`WALShard`, `SegmentID`, `Offset`, `Reason`); absent when the log reads to its end. Also set for a last write that a crash interrupted: `Reason` is then empty and `reason` absent, and this alone is no loss |
| `ArtifactSHA256` | `artifact_sha256` | the hash of the whole artifact file, in hex |

The file and its name are durable before the artifact gets its trailer, and an
artifact without a trailer cannot be imported. The record is also logged at
ERROR.

`LostExportError` has `ShardID`, `ReplicaID`, `Refusal` and `Err`, the cause if
there is one. The `LostExportRefusal` values are in
[user.md](user.md#export-a-lost-replica), with what to do about each.

### Import a snapshot

```go
func (h *Host) ImportSnapshot(ctx context.Context, shardID uint64, r io.Reader, opts ...ImportOption) error

func WithImportDataDir(dir string) ImportOption
func WithImportMembership(members map[uint64]string) ImportOption
func WithImportMemberIdentities(identities map[uint64]string) ImportOption
```

| | |
|---|---|
| Request | the shard, a reader, and optionally the shard's data directory, a replacement membership, and node identities for the resulting membership |
| Response | none |
| Errors | `*SnapshotArtifactError` (also `ErrSnapshotCorrupt` on a length or hash mismatch), `*SnapshotTooLargeError` (more than 4 GiB of data), `*ImportSnapshotDirExistsError`, `*ImportSnapshotOutOfDateError`, `*ImportDataDirMismatchError`, `*ImportLayoutUnknownError`, `*ImportMembershipInvalidError`, `*ImportMembershipUnsafeError`, `*ImportWireVersionError` (matches `proto.ErrUnsupportedVersion`), `*ReplicaRetiredError`, `ErrSnapshotBarrierSealed`, `ErrShardBarrierUnresolved`. Before anything is read: `ErrInvalidOperation` (the shard is running on this host, this host holds data for more than one of its replicas, or a `RemoveData` of a replica with no bootstrap record is pending: retry `RemoveData` to finish it; a replica with a bootstrap record imports into the tree that record names, which a later `RemoveData` also removes), `ErrShardNotFound` (this host has no record of a replica of the shard: start it once and stop it first), `ErrShardPaused`, `ErrDiskFull`. At any point before the snapshot is recorded: `ErrCanceled` / `ErrTimeout`. `ErrClosed` when `Close` ran first or while the import was running: `Close` cancels the import and waits for it, and any other error of that import is joined with `ErrClosed` |
| Permission | none in this library |

**This rewrites the replica's membership.** It is an offline, deliberate
operation, and the refusals are the point: `StartShard` of the shard fails with
`ErrImportInProgress` while an import runs, `*ImportSnapshotDirExistsError`
stops a silent overwrite, `*ImportSnapshotOutOfDateError` stops it moving a
replica backwards, and `*ImportDataDirMismatchError` stops it targeting the
wrong replica. The data is checked against the trailer as it is written, and a
truncated, damaged or trailerless artifact is refused before anything is
published or recorded. If an import recorded the snapshot but failed to advance
the log floor, retry with the same artifact and options: the retry completes
that import instead of returning `*ImportSnapshotOutOfDateError`.

On a host with a transport, every member of the resulting configuration needs a
node identity. `WithImportMemberIdentities` supplies or overrides them.
`*ImportMembershipInvalidError` refuses an identity for a replica the
configuration gives no role, one identity held by two replicas, an identity the
artifact records as removed, a missing identity, and an importing replica whose
identity is not this host's.

`WithImportMembership` replaces the artifact's member list and restarts one
replica as the only member. A list naming more than the importing replica, or a
replica whose log goes past the snapshot, is refused with
`*ImportMembershipUnsafeError` before anything is written. Use it on exactly one
host, then add the other replicas back with new replica IDs, one at a time. The
order of a full restore is in [user.md](user.md#import-a-snapshot).

### Re-encrypt a snapshot under a different barrier

```go
func ReencryptSnapshotFile(srcPath, dstPath string, shardID, replicaID, index uint64,
    srcBarrier, dstBarrier Barrier) (epoch uint64, err error)
func ReencryptSnapshotFileSized(srcPath, dstPath string, shardID, replicaID, index uint64,
    srcBarrier, dstBarrier Barrier) (epoch, fileSize uint64, err error)
```

`ReencryptSnapshotFile` is `ReencryptSnapshotFileSized` without `fileSize`.

| | |
|---|---|
| Request | source and destination paths, the snapshot's identity, and both barriers |
| Response | the destination's lowest at-rest epoch across the written frames, and (`ReencryptSnapshotFileSized`) the destination data file's length. Record the epoch as the migrated snapshot's `Epoch` so the DEK-purge floor protects every frame (`0` for a plaintext destination), and `fileSize` as its `FileSize`: the length changes whenever the framing differs. A `waldb.ReencryptSized` hook returns both and the migrated record carries them. `*SnapshotCommittedNotDurableError` returns both too. |
| Errors | `ErrSnapshotBarrierSealed`, `ErrSnapshotCorrupt` (a source frame is malformed or fails authentication, or the source does not match its `snapshot.meta`), `*SnapshotDestinationError` (before anything is written: the source has a `snapshot.meta` beside it and the destination already holds a `snapshot.dat`, matching `fs.ErrExist`, or the source or destination path is not in clean form, matching `fs.ErrInvalid`), `*SnapshotCommittedNotDurableError`, and the underlying I/O errors |
| Permission | none in this library; the barriers' credentials are the authorization |

The data streams through an in-memory pipe, so a large snapshot is never fully
loaded and its plaintext never lands on disk. The write is atomic: temp file,
fsync, rename, fsync the destination directory chain.

`shardID`, `replicaID` and `index` are required. Frames are bound to their
position through the AEAD context, and there is no weaker fallback for a caller
that omits them.

A nil barrier means that side is plaintext. A non-nil, sealed barrier returns
`ErrSnapshotBarrierSealed` instead of falling through: reading an encrypted
source under it would copy ciphertext and record it as plaintext, and a sealed
destination would durably downgrade a snapshot that must be encrypted.

Every epoch the source's frames reference is pinned on `srcBarrier` for the
duration, so a concurrent `PurgeEpochsBefore` cannot remove a DEK mid-migration.

#### The error that carries a value you must keep

```go
type SnapshotCommittedNotDurableError struct {
    Path  string   // already holds the migration
    Epoch uint64   // what the call would have returned on success
    Err   error    // the underlying durability failure
}
```

The new `snapshot.dat` is in place, but writing its `snapshot.meta` or syncing
the directory failed; `Err` says which. **Record `Epoch`, and the `fileSize` the
call returned alongside the error**, so that the key is not purged. Do not start
a shard from this directory yet: fix the cause and re-key the source again into
a new, empty directory, then record the values of that call.
The usual `if err != nil { return 0, err }` drops exactly the value this case
delivers, and dropping it lets the next DEK purge orphan the artifact's key.

### Errors

`ErrSnapshotBarrierSealed`, `ErrSnapshotEncryptedBarrierUnavailable`,
`ErrSnapshotCorrupt`, `ErrSnapshotInProgress`, `ErrSnapshotNotFound`,
`ErrSnapshotSizeMismatch`, `ErrInvalidSnapshotOption`, and
the typed errors `*SnapshotFailedError`, `*SnapshotTooLargeError`,
`*SnapshotSendError`, `*SnapshotReceiveError`, `*SnapshotArtifactError`,
`*SnapshotOptionError`, `*SnapshotDestinationError`, `*SnapshotCommittedNotDurableError`,
`*ImportSnapshotDirExistsError`, `*ImportSnapshotOutOfDateError`,
`*ImportDataDirMismatchError`, `*ImportLayoutUnknownError`,
`*ImportMembershipInvalidError`, `*ImportMembershipUnsafeError`,
`*ImportWireVersionError`, `*LostExportError`, `*ReplicaRetiredError`.

### Events and failure reporting

`config.EventListener` reports snapshot activity with a `config.SnapshotInfo`:
`OnSnapshotCreated`, `OnSnapshotCompacted`, `OnSnapshotRecovered`,
`OnSnapshotSendStarted`, `OnSnapshotSent`, `OnSnapshotSendAborted`,
`OnSnapshotReceived` and `OnSnapshotRejected`. `SnapshotInfo.Err` is the cause
of an `OnSnapshotRejected` when one exists and nil for every other event.
`OnSnapshotRejected` is delivered on the listener dispatcher, so a listener may
call `StopShard` from it. A recovery that fails before the state machine's
restore began is rejected and re-driven; after five consecutive rejections the
shard fails and `OnShardFailed` carries `*SnapshotRecoveryExhaustedError`
(`*SnapshotRecoveryPanicError` is a possible cause). A `SaveSnapshot` panic
reaches the requester as `*SnapshotSavePanicError` inside `*SnapshotFailedError`
and does not fail the shard. Details in
[engineering.md](engineering.md#7-observability).

### The AAD helper

```go
const engine.SnapshotFrameAADLen = 40
func engine.NewSnapshotAAD(shardID, replicaID, index uint64, barrier contextAADBarrier) *SnapshotAAD
```

`pkg/internal/engine` is internal. These are named because the 40-byte layout is
part of the on-disk format, not because they are callable; see
[architecture.md](architecture.md#positional-binding).

### What your state machine implements

```go
PrepareSnapshot() (interface{}, error)                                   // tiers 1 and 2
SaveSnapshot(ctx, [snapshotCtx,] w io.Writer, stopper <-chan struct{}) error
RecoverFromSnapshot(ctx, r io.Reader, stopper <-chan struct{}) error
```

`RecoverFromSnapshot` always receives plaintext, whether or not at-rest
encryption is on. See [the state-machine API](../state-machines/api.md).

## Configuration

| Field | Owner | Default |
|---|---|---|
| `SnapshotEntries` | `config.Config` | 100000. Zero selects the default; `config.SnapshotsDisabled` turns the entry-count trigger off; `SnapshotLogBytes` and `MaxTotalInMemLogSize` still trigger snapshots. Manual-only snapshots need `SnapshotsDisabled` plus `SnapshotLogBytes = config.NoLimit`. |
| `SnapshotLogBytes` | `config.Config` | half of `MaxInMemLogSize` when that is set, otherwise off. A snapshot is requested when the log kept for the shard reaches this size; `config.NoLimit` turns it off. |
| `CompactionOverhead` | `config.Config` | 5000 |
| `MaxSnapshotSize` | `config.Config` | 4 GiB. A received snapshot must also fit one sending host's share of `MaxSnapshotReceiveMemory` (512 MiB at the defaults), or it is refused on every attempt. |
| `SnapshotCompressionType` | `config.Config` | `config.NoCompression` |
| `MaxSnapshotReceiveRate` | `config.TransportConfig` | 256 MiB/s for each transfer; the total can reach this times `MaxConcurrentSnapshotReceives` |
| `MaxConcurrentSnapshotReceives` | `config.TransportConfig` | 4 |
| `MaxSnapshotReceiveMemory` | `config.TransportConfig` | 1 GiB, for all transfers together. A transfer is held in memory; one sending host gets ceil(n/2) of the n = `MaxConcurrentSnapshotReceives` slots and the same share of this budget (512 MiB at the defaults), so a larger snapshot is refused on every attempt. Set it to more than n/ceil(n/2) (about 2) times your largest snapshot. Validate refuses a value above 0 but below one chunk (`proto.MaxSnapshotChunkDataLen` plus 64 KiB). |

## Versioning and deprecation

- `snapshot.meta` is self-describing and grows only by appending fields. A
  record without `DataLen`/`DataHash` is refused at recovery
  (`ErrSnapshotCorrupt`).
- The export artifact header version is 2. Its trailer was added without
  changing that version; an artifact with no trailer is refused.
- The encrypted frame layout carries no version discriminator and needs none:
  each frame's epoch and algorithm ID are in its own header, and the AAD magic
  identifies the binding scheme.
- `proto.SnapshotChunk` is accepted only when `BinVer` is in the host's wire
  window (`Host.WireWindow()`: the current and previous wire versions). Its
  embedded `Membership` carries its own section version.
- The versioning rule for every wire and disk format is in
  [Compatibility](../compatibility/architecture.md#format-versioning).
- Nothing here is deprecated.
