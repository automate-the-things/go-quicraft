# Wire Protocol — Usage

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/proto` · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Most people embedding go-quicraft never import `pkg/proto`. You reach it in
three situations: your state machine keeps the commands it is given, you are
reading a captured payload by hand to diagnose something, or you are changing
a layout. The third is where the damage happens.

## Before you start

- Go 1.27.5 or later, and `github.com/jeremyhahn/go-quicraft` as a dependency.
- Released builds on every node. A release that changes a layout moves its
  version ([format versioning](../compatibility/architecture.md#format-versioning)).
  Two binaries from different unreleased commits may be mutually unreadable
  while both stamp the same version, and the failure is a decode error, not a
  version mismatch that names itself.

## Task: keep a command past `Update()`

Your state machine receives `sm.Entry` values: an `Index` and a `Cmd`, already
decompressed, with no entry type to inspect. Whether `Cmd` is yours to keep
depends on `Config.ZeroCopyEntryCmd`:

- **false (the default)**: `Cmd` is an owned copy. Keep it.
- **true**: `Cmd` aliases an internal buffer that is reused after `Update()`
  returns. Copy anything you keep, with `CopyCmd`.

```go
func (s *MyStateMachine) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	for _, e := range entries {
		// WRONG under ZeroCopyEntryCmd: s.pending would point into a reused buffer.
		// s.pending = append(s.pending, e.Cmd)

		s.pending = append(s.pending, e.CopyCmd())
	}
	return nil
}
```

If you are not certain which mode you run under, copy. The cost is one
allocation per retained command; the alternative is a bug that reads another
entry's data.

## Task: read `proto.Entry` directly

If you decode log entries yourself, mask the type before comparing it:

```go
switch e.Type & proto.EntryTypeMask { // always mask
case proto.EntryNormal:
	// ordinary command
case proto.EntryConfigChange:
	// membership change
}

if e.Type&proto.EntryCompressFlag != 0 {
	// Cmd is compressed. The algorithm is the writer's configuration
	// (config.Config.EntryCompressionType); it is not carried on the entry.
}
```

Comparing `e.Type` without masking fails as soon as compression is enabled,
because the flag is bit 4 of the same field.

After `UnmarshalFrom`, `proto.Entry.Cmd`, `SnapshotChunk.Data` and
`SnapshotFile.Metadata` alias the buffer they were decoded from. Copy them
before you reuse or pool that buffer.

## Task: bound what you produce

If you build `MessageBatch`es, `Message`s or membership maps yourself (you
should not need to, but the types are exported), respect these bounds:

| Bound | Value |
|---|---|
| messages per batch | 10,000 |
| entries per message | 10,000 |
| membership entries per map | 10,000 |
| batch bytes | 64 MB in the codec; one transport frame carries at most 16 MB |
| `Entry.Cmd` | 8 MB |
| address / node identity | 256 bytes |
| filepath | 4096 bytes |

Exceeding one does not produce a friendly error at the peer. The peer rejects
the frame, and at the sender a rejected frame looks like a broken connection.
`MarshalTo` enforces these bounds too, except batch bytes, so check that one
yourself. It does not check the version either: set
`BinVer = proto.WireVersion` on every `MessageBatch` and `SnapshotChunk` you
build.

## Task: size the receive budget

A decoded frame is larger than its bytes: a 100-byte heartbeat becomes a
312-byte `Message` allocation, and a membership map entry costs 12 bytes on
the wire and roughly 62 in a Go map. `MaxDecodeMemoryFactor` (8) is the bound
charged for that ratio, with headroom; the measured worst case is 5.2x.

The transport charges every inbound frame at eight times its wire length
against `TransportConfig.MaxMessageReceiveMemory`, so that setting is a heap
budget. The default is four maximum-size frames at that charge, 512 MB, which
admits at most 64 MB of frames in flight; raise
`TransportConfig.MessageReceiveBudgetFrames`, or set the budget outright, if
many peers send large batches at once.

## Task: inspect a captured payload by hand

There is no dump tool, deliberately; see [`cli.md`](cli.md). Use the offset
tables in [`engineering.md`](engineering.md) with `xxd`. They describe transport
payloads, not WAL records; those are in
[log storage](../log-storage/engineering.md#record-layouts). Two orientation
points:

- **A `Membership` section starts with a version byte**, currently `1`. That
  byte is your anchor when you are lost in a record.
- **A `MessageBatch` starts with `BinVer`**, deliberately first, so a receiver
  can reject a foreign wire version before parsing anything else. It is `1`
  today. If the first eight bytes are not `01 00 00 00 00 00 00 00`, stop: you are at the wrong
  offset or looking at a frame from a different build. Apply this to the
  decompressed payload: a captured frame starts with its own 8-byte header
  (`51 43`, version, flags, big-endian length), and the flags say whether the
  payload is compressed.

All `pkg/proto` integers are little-endian.

## Task: change a layout

Read [`architecture.md`](architecture.md) first, then:

1. **Move the wire version** if the type is reachable from `MessageBatch` or
   `SnapshotChunk`, which includes the embedded persisted ones. The transport
   version is a supremum: bump `proto.WireVersion` and set
   `proto.PreviousWireVersion` to the value it replaced, so the new build still
   reads the previous release. Then regenerate the recorded layout with
   `go test ./pkg/proto/ -run TestWireLayoutGolden -update`.
   A new message, entry or config-change type needs the same bump, and
   `-run TestWireTypesGolden -update` regenerates the recorded types.
   `scripts/check-wire-version.sh` refuses a release whose layout or types moved
   while the version did not.
2. **Move the persisted version** if the type is written to disk, and decode
   both the old and the new layout: a release opens the data directories the
   release before it wrote. Keep the old fixture beside the new one; see
   [regenerating a fixture](../compatibility/engineering.md#regenerating-a-fixture).
3. **Check both codecs.** Every bound except `MaxBatchSize` and the `BinVer`
   window is enforced on the write side too, because an entry is committed to
   the Raft log before any peer parses it.
4. **Re-run the round-trip fuzz targets.** They assert byte-stability, which is
   what catches a field being silently masked instead of rejected.
5. **Check `TestDecodeMemoryAmplification`** if you added a variable-length
   field or a map. A decoder that clamps its map size hint can exceed the
   bound.

Adding a field to a fixed header moves every offset after it. Insert eight
bytes before `Entry.CmdLen` and an older reader takes the new field's low four
bytes as the command length. That is the failure you are risking.

## Troubleshooting

**`ErrUnsupportedVersion`.** The bytes carry a version this build does not
read: the peer runs a release outside this build's window of current and
previous, or the data was written by a build this one does not follow directly.
Damaged bytes, a decode started at the wrong offset, and a batch or chunk built
without setting `BinVer` (it reads 0) give the same error.
Upgrade one release at a time
([upgrade path](../compatibility/user.md#upgrade-path)). Do not relax the check.

**`ErrBufferTooSmall` on marshal.** Allocate `Size()` bytes, not a guess.

**`ErrInvalidEntryType`.** Either a genuinely unknown type, or reserved bits
above bit 4 are set. They are rejected rather than masked, on purpose.

**`ErrEntrySizeLimitExceeded`.** An `Entry.Cmd` above 8 MB reached the codec.
A proposal never gets that far: `Propose()` refuses a payload above
`min(MaxProposalPayloadSize, MaxEntrySize)` first, with
`*quicraft.EntryTooLargeError` (`errors.Is` `quicraft.ErrEntryTooLarge`).
Split the payload or put it behind a reference; do not raise the constant.

**`ErrDuplicateMapKey`.** A membership map repeated a key. Encoding writes each
key once in ascending order, so a repeat means the bytes were not produced by
this encoder.

**`ErrSnapshotWithoutPosition`.** You are marshalling a `Message` whose
embedded `Snapshot` has content but zero `Index` and `Term`.

**A state machine reads another entry's data, or garbage that changes between
runs.** You kept an `sm.Entry.Cmd` past `Update()` with `ZeroCopyEntryCmd`
on. See the copy rule above.

**Fewer frames are admitted than the receive budget suggests.** Each frame is
charged at `MaxDecodeMemoryFactor` times its wire length. Raise
`MessageReceiveBudgetFrames` or `MaxMessageReceiveMemory`.
