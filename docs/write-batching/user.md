# Write Batching — Usage

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/batch`, `pkg/writemode` ·
> Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

Use the aggregator when you have many small writes and the fixed cost of each
Raft proposal (a log entry, a WAL write, a replication round, an apply)
dominates your payload. Otherwise propose directly.

## Before you start

Three things must hold:

1. **Your commands tolerate being applied twice.** Delivery is at-least-once: a
   batch whose propose timed out, or was interrupted by a leader change, may
   still commit, and retrying it applies every
   command in it again.
2. **You do not need a per-command result.** `Submit` reports only whether the
   batch went through. A command your state machine rejected still returns nil.
3. **Your state machine decodes batches.** Each batch arrives as one entry.

If any of these is a problem, use `Host.SyncPropose`, or a session
([`../client-sessions/user.md`](../client-sessions/user.md)) for at-most-once.

## Wire up an aggregator

Import `github.com/jeremyhahn/go-quicraft/pkg/batch`. `host` is a running
`*quicraft.Host` with the shard started
([`../multi-group-host/user.md`](../multi-group-host/user.md)).

```go
agg, err := batch.NewAggregator(batch.HostProposer{Host: host})
if err != nil {
	return err
}
defer agg.Close()

if err := agg.Submit(ctx, shardID, cmd); err != nil {
	return err
}
```

`*Host` cannot be passed directly: its `SyncPropose` also returns an
`sm.Result`, which a batch cannot attribute to one command. `HostProposer`
adapts it.

## Decode batches in your state machine

```go
func (s *MySM) Update(ctx context.Context, entries []sm.Entry, results []sm.Result) error {
	for i, e := range entries {
		cmds, err := batch.DecodeBatch(e.Cmd)
		if err != nil {
			// Committed on every replica: report it, do not fail the shard.
			results[i] = sm.Result{Value: sm.ResultInvalidCommand}
			continue
		}
		for _, cmd := range cmds {
			s.apply(cmd)
		}
		results[i] = sm.Result{Value: uint64(len(cmds))}
	}
	return nil
}
```

`ExampleDecodeBatch` in [`pkg/batch/example_test.go`](../../pkg/batch/example_test.go)
runs this decode and checks its output.

- An unbatched entry is not a batch, and `DecodeBatch` may fail on it or misread
  it. If a shard carries both kinds, `Update` must tell them apart. The
  aggregator adds no marker of its own: wrap the `Proposer` to prepend a type
  byte to each batch (and set `MaxBatchBytes` one byte below the entry limit),
  or reserve a shard for batched writes. `DecodeBatch` returns `nil, nil` for
  empty input.
- Decoded commands point into `e.Cmd`. Copy any you keep past `Update` when
  `ZeroCopyEntryCmd` is on.
- Keep `Update` all-or-nothing across the whole batch, as for any entry.

## Tune the latency/throughput trade

```go
cfg := batch.DefaultConfig()
cfg.FlushInterval = 20 * time.Millisecond
cfg.MaxBatchSize = 500
agg, err := batch.NewAggregator(batch.HostProposer{Host: host}, batch.WithConfig(cfg))
```

`FlushInterval` (default 50 ms) is the longest a command waits for its batch to
flush; raising it batches more. The batch then waits longer only if the same
shard still has an earlier batch in flight. A batch also flushes at `MaxBatchSize` commands
(default 1000) or `MaxBatchBytes` encoded bytes (default 8 MiB, the largest
entry). If you lowered the shard's `MaxEntrySize` or `MaxProposalPayloadSize`,
set `MaxBatchBytes` no higher than the smaller of the two; otherwise the host
rejects a full batch whole with `*quicraft.EntryTooLargeError`.

If most flushes are timer flushes (the `quicraft_batch_flush_reason_total`
metric with `reason="time"`), batches are not filling: each write waits for the
next timer tick, up to the full interval. Lower `MaxBatchSize` or `FlushInterval`.

`QueueSize` (default 10000) is the back-pressure point. `Submit` returns
`*QueueFullError` immediately when one shard has `QueueSize` commands without a
result, or all shards together have `QueueSize + MaxBatchSize`; nothing is
dropped silently.

## Handle errors

```go
err := agg.Submit(ctx, shardID, cmd)
var fe *batch.FlushError
switch {
case err == nil:
	// the batch was proposed and applied
case errors.As(err, &fe) && fe.Indeterminate:
	// the outcome is unknown: the command may or may not have been applied
case errors.Is(err, batch.ErrQueueFull):
	// back off and retry
default:
	// definite failure: the command was not applied
}
```

`ExampleFlushError` in [`pkg/batch/example_test.go`](../../pkg/batch/example_test.go)
runs this switch against a failing proposer: a plain rejection is definite, a
propose timeout is indeterminate, and both carry the shard ID.

An indeterminate failure is what you get when your own context ends while
waiting, the propose times out, or the host lost track of the proposal after
handing it to Raft, for example on a leader change. Retry it only if the command is safe to apply
twice.

## Avoid the copy

```go
buf := make([]byte, n) // allocated for this call only
encodeInto(buf, op)
err := agg.SubmitNoCopy(ctx, shardID, buf)
// never touch buf again
```

`Submit` copies your command. `SubmitNoCopy` does not: the aggregator reads the
slice later, on its own goroutine, possibly after your call returned. Changing
or reusing the buffer commits a wrong command on every replica, and nothing can
detect it afterwards. When in doubt, use `Submit`.

## Shut down

```go
agg.Close()
```

`Close` stops new submissions, flushes what is queued and waits for it. Call it
before `Host.Close`, or the final flush fails. It can take up to
`ProposeTimeout` (default 30 s) per batch waiting on a shard that has no leader
or quorum. Later
calls to `Submit` return `*ClosedError`. Unflushed commands live only in memory,
so a crash loses them; a short `FlushInterval` limits how many.

## Carry a durability mode in configuration

```go
// name is your application's own setting: "sync", "wal_durable", "batched", ...
m, err := writemode.FromString(name)
if err != nil {
	return err
}
```

`FromString` validates the name. Any `Mode` that reaches you some other way,
such as a number decoded from a file or a message, must be checked:

```go
if err := m.Validate(); err != nil {
	return err
}
```

An unknown `Mode` reports false from `IsSynchronous`, `IsAsync` and
`RequiresQuorum`, so code that branches on `RequiresQuorum` would treat it as
"no quorum needed". `Validate` is the only place that mistake can be caught.

`Batched` reports `RequiresQuorum() == true`: once its batch commits, a batched
write has the same durability as `Sync`.

`ExampleFromString` in [`pkg/writemode/example_test.go`](../../pkg/writemode/example_test.go)
checks each name, its predicates, and the `*writemode.InvalidModeError` for an
unknown name or `Mode`.

## Troubleshooting

**A command was applied twice.** You retried an indeterminate `*FlushError`.
Make the command idempotent, or move it off the batched path.

**`*QueueFullError`.** You are submitting faster than the cluster commits, or
one shard has stalled and used up its own `QueueSize`. Raise
`QueueSize` only for genuinely transient bursts; otherwise slow down.

**Latency went up after enabling batching.** That is `FlushInterval`, the price
of the throughput.

**Throughput did not improve.** Check the flush reasons. Timer flushes mean
batches are not filling.

**A definite `*FlushError`.** The propose failed for all of that shard's commands
in the batch, and every caller among them gets the same error. Inspect the wrapped cause: `errors.As` for a
`*quicraft.NotLeaderError`, or a `*quicraft.EntryTooLargeError` for a single
command too large for an entry; `errors.Is` for `quicraft.ErrBusy` or
`quicraft.ErrDiskFull`.

**Submit returned nil but the state machine rejected the command.** Expected:
the batch has one result. Use `Host.SyncPropose` when you need per-command
results.

**Commands applied in an unexpected order.** Commands in one batch keep their
submission order, and one shard's batches are proposed one after another. A
batch with an indeterminate outcome can still commit after a later one, and
shards are independent of each other.

**Garbage in a decoded command.** You reused a buffer passed to
`SubmitNoCopy`. The wrong bytes are now in the log on every replica.
