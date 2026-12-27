# Wire Protocol — Architecture

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/proto` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## The problem

A Raft implementation serializes the same handful of types on two very different
paths: onto the network, where both ends are live processes and a mismatch costs
one rejected connection, and onto disk, where the bytes outlive the binary that
wrote them and are replayed forever. The two paths have separate layouts and
separate version namespaces, and the difference is easy to get wrong in a way
that strands a released cluster.

`pkg/proto` is the network format. The WAL writes its own records
([log storage](../log-storage/engineering.md#record-layouts)). Proto bytes reach
disk only inside another record: a `ConfigChange` or the initial `Membership` as
an `Entry.Cmd`, and the `Membership` in an exported snapshot's header.

## The shape chosen: fixed-layout hand-written codecs

No protobuf, no varints, no type tags, no code generation, no dependency outside
the standard library.

- Every `uint64` is 8 bytes little-endian; every `uint32` is 4 bytes
  little-endian; every `bool` is a `uint64` 0 or 1.
- Fixed-header types have statically known field offsets: `Entry` 68 bytes,
  `Message` 88, `MessageBatch` 32.
- Variable-length fields carry a 4-byte length prefix.
- Maps are written with keys sorted ascending, so identical membership
  configurations produce identical bytes.
- `Entry.Cmd`, `SnapshotChunk.Data` and `SnapshotFile.Metadata` **alias** the
  source buffer after decode.
- Every limit except `MaxBatchSize` is validated **before** the allocation it
  bounds; `MaxBatchSize` is checked after each decoded message. The same limits
  are applied on the **write** side, with two exceptions the encoder leaves to
  its caller: the `BinVer` window (`MessageBatch`, `SnapshotChunk`) and
  `MaxBatchSize` (`MessageBatch`).

### Rejected: protobuf

Protobuf buys schema evolution and cross-language readers. Neither is a
requirement here: the only consumers are Go, and layouts evolve by the version
rules below. What it costs is a code-generation step in the build, a
dependency in a library that keeps its dependencies near zero, and varint
decoding on the hottest path in the repository. A heartbeat is 100 bytes and
the step worker parses one per peer per tick.

### Rejected: reflection-based encoding

Same throughput objection, plus the offsets stop being statically knowable,
which is what makes the layout auditable: a reviewer can read the offset table
and check it against the struct.

### Rejected: booleans as one byte

They are widened to 8 so every field in a fixed-header struct stays 8-byte
aligned. The seven extra bytes per bool are cheaper than the alignment branch.

### Rejected: reserved padding for future fields

There is none, deliberately. Reserved bytes are only useful if a reader that
does not understand them can skip them, and every decoder here gates on exact
sizes. `Entry.Type`'s upper 59 bits look like the exception and are not: they
are **rejected** rather than ignored, so they buy no forward compatibility at
all. Masking them would let a sender attach 59 bits of its own and have the
receiver agree to a type it read as something else, on an entry that is then
committed to the Raft log and replayed forever.

## Two version namespaces holding one value

This is the design decision most likely to be undone by accident, so it is
stated here rather than left in a code comment.

| Namespace | Constant | Stamped into | Lifetime of the bytes |
|---|---|---|---|
| **Transport-scoped** | `WireVersion` | `MessageBatch.BinVer`, `SnapshotChunk.BinVer`, mirrored by the frame header byte in the transport | both ends are live processes; a mismatch costs one rejected connection and nothing durable |
| **Persisted-scoped** | `membershipFormatVersion` | the leading byte of every `Membership` section, including the `Cmd` of the `EntryInitialMembership` entry at log index 1 (stored in the WAL) and the header of an exported snapshot artifact | outlives the process, and the binary, that wrote it |

Both are `1` today and **must not be derived from each other**. `Membership` is
the bootstrap configuration at log index 1, so if the persisted version were
derived from `WireVersion`, the first transport-only bump would
simultaneously change the version byte every replica expects at index 1 and
leave a released cluster unable to replay its own log.

### The transport version is a supremum

Independent does not mean unrelated. `Membership` is embedded in `Snapshot`,
which is embedded in `Message`, which is embedded in `MessageBatch`, and it is
embedded directly in `SnapshotChunk`. Both of those gate on `BinVer` alone, so
a `Membership` layout change with no `WireVersion` bump alters the transport
bytes without altering the discriminator that is supposed to describe them: two
dialects stamping one version number.

**The rule: bump `WireVersion` whenever ANY type reachable from `MessageBatch`
or `SnapshotChunk` changes layout, including the embedded persisted ones, and
set `PreviousWireVersion` to the value it replaced.** The transport number is the
supremum of every layout version on the wire, never a number that tracks only
the transport-only fields.

The converse does **not** hold: `WireVersion` may move without
`membershipFormatVersion` moving, because a transport-only change leaves every
persisted byte alone. That asymmetry is why the compile-time assertion in
`membership.go` is `>=` and not `==`. It holds trivially at `1 >= 1` and is
retained precisely because it is what stops the two drifting apart at the bump
that matters.

## How a layout changes

The full rule is in
[format versioning](../compatibility/architecture.md#format-versioning). The two
namespaces follow it separately:

- **Transport.** `WireVersion` bumps in every release that changes the layout of
  a type reachable from `MessageBatch` or `SnapshotChunk` (the rule above). A
  receiver accepts the closed set `{WireVersion, PreviousWireVersion}`, so two
  adjacent releases read each other during a rolling restart.
- **Disk.** No disk layout changes in place: a layout change bumps that format's
  version, and the new build decodes both the old and the new number. Each
  release therefore opens the data directories written by the release before it.
  v1.0.0-rc.2 wrote the earliest directories this covers; those written by
  v1.0.0-rc.1 or earlier are wiped, not upgraded.

**Two binaries built from different unreleased commits may be mutually
unreadable while both stamp the same version.** Mixing them, over the wire or
over a data directory one of them wrote, is unsupported, and the failure is a
decode error, not a version mismatch that names itself.

`MessageBatch`, `SnapshotChunk` and `Membership` write their version and refuse
any value they do not read. `Entry`, `State` and `ConfigChange` carry none, so
their layout cannot change in band: on the network the enclosing batch's version
covers them, but a `ConfigChange` stored as an `Entry.Cmd` has no version of its
own. There are two reasons for a version:

1. **It is what makes a bump possible at all.** A format with no
   discriminator cannot be superseded in band: a section with no version byte
   is byte-indistinguishable from one whose first field happens to start with
   the same value.
2. **It turns a version skew into a clean refusal instead of a misparse.**
   `MessageBatch` and `Membership` carry the version first, so the wrong bytes
   are rejected at the gate. `SnapshotChunk` carries `BinVer` after its
   variable-length fields, so a skew in an earlier field can surface as another
   decode error first.

## Data flow

```
   Proposal            Replication                Network
   ────────            ───────────                ───────
 Entry.MarshalTo ──▶ Message ──▶ MessageBatch ──▶ QUIC frame
                                                   (transport/)

   Snapshot ──▶ SnapshotChunk ──▶ QUIC frame
```

`Entry.Cmd` bytes are stored unchanged inside waldb's own entry record.

Nothing in this package touches a socket or a file. It converts between structs
and `[]byte`; the transport owns the bytes on the network side, and
`pkg/logdb/waldb` has its own codec. That is
what makes the **buffer ownership rules** in
[`engineering.md`](engineering.md#buffer-ownership-rules) the load-bearing part
of the contract rather than an optimization note: a decoded `Entry.Cmd` points
into a pooled receive buffer, and every consumer either copies it or finishes
with it before the buffer is returned.

## Trust boundary

**Every input to `UnmarshalFrom` is hostile.** These bytes arrive from the
network, and the peer is authenticated by mTLS but its payload is not
trustworthy: a compromised or buggy peer is exactly the case the bounds exist
for.

- Every limit except `MaxBatchSize` is checked **before** the allocation it
  bounds. A crafted count that
  would drive a proportional `make()` is refused first.
- Counts are cross-checked against the bytes actually remaining, so a short
  buffer claiming a large count cannot size a map.
- A length prefix above `math.MaxInt32` is rejected before any narrowing
  conversion, because `int(len)` is negative for those values on a 32-bit
  platform and would turn the bounds check into a slice panic.
- Duplicate map keys are rejected: `putMap` writes each key once in ascending
  order, so a repeat is a non-canonical encoding.
- **A wire-byte budget is not a memory budget.** `MaxDecodeMemoryFactor` (8)
  records how much heap one decode may claim as a multiple of the frame's wire
  length, and it is measured by a test rather than asserted. The transport
  charges each inbound frame at that multiple against
  `MaxMessageReceiveMemory`, so the budget bounds decoded heap rather than
  bytes read.

## Component boundaries

- **`pkg/proto`** owns every serializable type and its codec, and depends on
  nothing in this repository.
- **`pkg/internal/transport`** frames `MessageBatch` and `SnapshotChunk` and
  owns the frame header, whose version byte covers the frame layout and moves
  separately from `proto.WireVersion`.
- **`pkg/logdb`** defines its **own** storage-layer types (`Entry`, `State`,
  `Membership`, `Snapshot`, `Bootstrap`, `Update`) rather than reusing these,
  deliberately, to keep serialization and persistence separable.
- **`pkg/logdb/waldb`** owns the WAL's own `membershipSectionVersion`, a third
  discriminator, for the membership section of its snapshot records. That
  section has its own layout, independent of `proto.Membership`, and is gated
  the same way.


## What this feature deliberately does not do

- **No schema evolution.** No optional fields, no unknown-field preservation, no
  wire-compatible field addition. A layout change is a coordinated change.
- **No cross-language support.** Go only.
- **No compression.** `EntryCompressFlag` records only *that* `Cmd` is
  compressed; the algorithm is a local configuration value that never reaches an
  `Entry`. It reaches the wire only as `Snapshot.Compression`, which describes a
  snapshot data file.
- **No encryption or authentication.** Confidentiality at rest is
  [`../seal-barrier/`](../seal-barrier/architecture.md); in transit it is mTLS
  on [`../quic-transport/`](../quic-transport/architecture.md).
- **No transport.** No sockets, no files, no framing beyond the type layouts.
- **No `Message.Origin` on the wire.** It is a process-local field describing
  where a message came from; putting it on the wire would let a sender assert
  its own provenance.
