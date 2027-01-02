# Raft consensus: usage

> **Status: NORMATIVE** · Scope: consensus behavior as an embedder experiences
> it, through `pkg.Host` · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.
> Go blocks are fragments: they compile against the public API once `host`,
> `ctx`, `shardID` and the other variables they name are in scope.

This page covers proposing, reading, tuning timing, and reading the failures.
Starting and stopping shards is in
[`../multi-group-host/user.md`](../multi-group-host/user.md); adding replicas is
in [`../membership-changes/user.md`](../membership-changes/user.md).

## Before you start

- A running `Host` with at least one started shard.
- A deterministic state machine; see
  [`../state-machines/user.md`](../state-machines/user.md).
- A value for `RTTMillisecond` that matches your network. Every timeout is a
  multiple of it, so it is the one number that retunes a cluster. The default,
  200 ms, is sized for a WAN; on a LAN 1 to 5 ms is typical.

## Propose a command

```go
result, err := host.SyncPropose(ctx, shardID, cmd)
```

Or asynchronously:

```go
rs, err := host.Propose(ctx, shardID, cmd)
res, err := rs.Wait(ctx)   // then rs.Release() once
```

Proposals are rejected at once rather than left to time out: a done context, a
closed or draining host, an unknown shard, a witness replica, a full disk, a
paused shard, a sealed barrier, an oversized command, a memory limit, a failed
shard, a full proposal queue, and no known leader (`*NotLeaderError`). You may
propose on a follower: it forwards the command to the leader.

```go
if quicraft.MaybeApplied(err) {
    // The command may already be committed: see the next section first.
} else if leaderID, ok := quicraft.NotLeader(err); ok && leaderID != 0 {
    // redirect to leaderID
}
```

`NotLeader` returns leader 0 when no leader is known, both for a
`*NotLeaderError` and for the bare `ErrNotLeader` sentinel. Then wait for a
leader; do not redirect. The leader's address is in
`*NotLeaderError.LeaderAddress` through `errors.As`.
Checked by `ExampleNotLeader` in `pkg/example_raft_test.go`.

## Handle `MaybeApplied` correctly

Getting this wrong duplicates writes.

```go
result, err := host.SyncPropose(ctx, shardID, cmd)
if quicraft.MaybeApplied(err) {
    // The proposal MAY have been applied. Retrying a non-idempotent
    // command here applies it twice.
}
```

A failure after the shard's step worker took the proposal, such as its wait
timing out, is `MaybeApplied`; a definite rejection such as `ErrSystemBusy`, and
any read failure, is not. Checked by `ExampleMaybeApplied` in
`pkg/example_raft_test.go`.

After some failures the only honest answer is "unknown". If your command is not
idempotent, use a session
([`../client-sessions/user.md`](../client-sessions/user.md)): the shard
recognizes the retry and does not apply it twice.

`quicraft.Temporary(err)` tells you whether a retry can succeed, not whether it
is safe. A proposal's timeout is both `Temporary` and `MaybeApplied`, so check
`MaybeApplied` first.

## Choose a read

| You want | Use | Costs |
|---|---|---|
| linearizable | `SyncRead` | a heartbeat quorum round, or none under `LeaseRead` |
| everything this replica knew to be committed when the read started | `FollowerRead` | waits for local apply; no leadership check, so it can lag the leader at any time, and without bound during a partition |
| fast, may be stale | `StaleRead` | nothing |
| linearizable, pooled buffer | `SyncReadBuf` | as `SyncRead`, plus a `release` call you must make |

```go
val, err := host.SyncRead(ctx, shardID, query)

buf, release, err := host.SyncReadBuf(ctx, shardID, key)
defer release()   // do not skip this
```

`ExampleHost_SyncReadBuf` in `pkg/example_raft_test.go` runs this on a
single-node shard.

The `*Buf` forms skip the allocation when your state machine implements
`sm.NALookupInto`, and fall back to an ordinary lookup when it does not. That
lookup must return a `[]byte`: for any other value the `*Buf` forms return
`ErrInvalidOperation`, so use `SyncRead` or `StaleRead` then. An error that your
state machine's `Lookup` returns is passed through to the caller.

Concurrent linearizable readers on one shard already share a heartbeat round,
so you do not need to batch them yourself.

## Turn on `LeaseRead`

```go
cfg.LeaseRead   = true
cfg.ElectionRTT = 10         // every shard needs at least 5
```

Linearizable reads then resolve without a heartbeat round while the lease
holds. Validation refuses `LeaseRead` with a
`*config.LeaseReadRequiresCheckQuorumError` (matching
`config.ErrLeaseReadRequiresCheckQuorum`) if `CheckQuorum` is set to false.
Leave that field unset: the check is always on. Checked by
`ExampleHost_StartShard_leaseRead` in `pkg/example_raft_test.go`.

The lease is measured on the leader's monotonic clock, so a leader that is
paused or descheduled loses it and falls back to the heartbeat round. It
assumes no two nodes' clocks run at rates further apart than `MaxClockDrift`
(0 means 1%). Each follower
states in its acknowledgements how long it will withhold its vote, so replicas
configured differently stay safe; configure every replica with the same
`ElectionRTT`, `RTTMillisecond` and `LeaseRead` for reads to stay fast.

It costs availability after a restart. A restarted replica of a `LeaseRead`
shard, witnesses included, neither votes nor campaigns for about one election
timeout after it starts, because a leader may still be counting its
pre-restart acknowledgement toward a lease. This holds even if it restarts
with `LeaseRead` off. It keeps accepting replication meanwhile. After a
full-shard restart the first leader is elected about one election timeout
later than without `LeaseRead`.

## Tune timing

Everything is a multiple of `RTTMillisecond`. `ElectionRTT` must be at least 5
and at least twice `HeartbeatRTT`:

```go
hostCfg.RTTMillisecond = 200
cfg.ElectionRTT  = 10   // a follower campaigns after 2 to 4 s without a leader (randomized)
cfg.HeartbeatRTT = 1    // 200 ms heartbeats
```

If you see spurious elections, raise `ElectionRTT` first. `HeartbeatRTT` is 1 by
default, which is also its minimum. To detect a failed leader sooner, lower
`ElectionRTT` or `RTTMillisecond`; a lower `RTTMillisecond` sends more
heartbeats on every shard.

**Leave `CheckQuorum` and `PreVote` alone.** Both are `*bool`, and nil means
enabled. `CheckQuorum` makes a leader that lost its quorum step down, so callers
get `*NotLeaderError` instead of waiting out their deadlines. It is always on:
validation refuses `config.BoolPtr(false)` with a `*config.ValidationError`.
`PreVote` stops a rejoining node forcing an election in a healthy term. Use
`config.BoolPtr(false)` there only if you mean to disable it.

## Set the rate limiter

```go
hostCfg.MaxTotalInMemLogSize = 1 << 30   // whole host, in bytes; 0 means disabled
cfg.MaxInMemLogSize = 64 << 20           // one shard, in bytes; 0 means disabled
```

Set the host limit in production. Without it, a client that proposes faster than
the cluster commits grows the in-memory log until the process dies. With it,
proposals are rejected with `ErrSystemBusy`: back pressure instead of running out
of memory. The shard limit rejects with `*BusyError`. Both match `ErrBusy`.

## Size the worker pool

```go
hostCfg.NumWorkers        = uint64(runtime.NumCPU())   // step, commit and apply tiers
hostCfg.MaxApplyWorkers   = runtime.NumCPU()           // shards applying at once, per apply worker
hostCfg.CommitCBufferSize = 64
```

These are the defaults. The host runs at most `NumWorkers * MaxApplyWorkers`
state machine updates at once. Raise `MaxApplyWorkers` when state machines wait
on I/O and shards queue behind one another; lower it when they are CPU-bound. Shards are assigned to workers by
`shardID % NumWorkers`, so a worker count that divides badly into your shard
IDs leaves some workers busier than others.

## Quiesce idle shards

```go
cfg.Quiesce = true
```

Worth it with thousands of mostly idle shards. An idle shard's leader replaces
regular heartbeats with infrequent liveness probes, and its followers stretch
their election timeouts. The shard wakes on the next proposal, read, config
change or inbound replication, and a replica wakes when its role changes or
its leader is lost. A leader that wakes does not tell its followers: a
follower wakes when the leader next replicates to it, on its own client work,
or when its stretched election timeout lapses.

## React to leadership changes

```go
hostCfg.EventListener = &config.EventListener{
    OnLeaderUpdated: func(info config.LeaderInfo) { /* ... */ },
    OnLeaderReady:   func(info config.LeaderInfo) { /* ... */ },
    OnShardFailed:   func(info config.ShardFailedInfo) { /* ... */ },
}
```

`OnLeaderUpdated`, `OnLeaderReady`, `OnLeaderLost`, `OnCampaignLaunched`,
`OnShardFailed` and the snapshot and compaction notifications
(`OnSnapshotCreated`, `OnSnapshotCompacted`, `OnSnapshotRecovered`,
`OnLogCompacted`, `OnLogDBCompacted`, `OnSnapshotRejected`) run on a dedicated
goroutine that holds no engine lock, so your handler may call any `Host` API
except `Close`, including the synchronous `StopShard`. Move a call that waits
for a later notification to another goroutine: `ExecuteOnLeader` waits for the
next `OnLeaderUpdated` while no leader is known, and that cannot run until your
handler returns. The other `EventListener` callbacks run on
the goroutine that produced the event and must return quickly without calling
back into the `Host`. Do not assume any ordering
between the two groups.

### Wait for a shard to serve reads

A new leader may not serve `ReadIndex` until it has committed an entry of its
own term (Raft thesis §6.4); until then `ReadIndex` returns
`ErrReadIndexNotReady`. `OnLeaderReady` is the event for that moment: it fires
on the leader once its first entry of the term commits, and on a follower or
observer once its own commit index reaches an entry of the current term. It
arrives after the `OnLeaderUpdated` for the same leader and term, at most once
per announcement, and the next `OnLeaderUpdated` ends it. That covers the same
leader re-elected at a higher term, which `OnLeaderLost` does not. Witnesses
never receive it. `host.ShardReadReady(shardID)` returns the same
`(leaderID, term, ready, err)` without blocking; `err` is set on a closed or
draining host, on a witness, unknown, unloaded or failed shard, and on a replica
whose configured witness role disagrees with the membership. A paused shard
or a sealed barrier is not reported there: the read itself is refused.

## Diagnose a stuck shard

```go
rs, err := host.DiagRaftState(shardID)   // rs.Term, rs.Committed, rs.Processed, rs.LastIndex, rs.State
remotes, err := host.DiagRemotes(shardID) // remotes.Text: one entry per remote
```

Those two answer what this replica thinks the term and commit index are, and
which follower it is stuck on. `DiagPipelineState` and `DiagShardGates` add
queue depths and the recovering and saving gates.

## Troubleshooting

**`*NotLeaderError` with no leader ID**: no leader is known at all. The shard is
mid-election or has lost quorum.

**Frequent leader changes**: heartbeats are arriving later than the election
timeout. In order of likelihood: `ElectionRTT` too low for the network, a
CPU-starved process, or a slow disk backing up the commit worker. Check
send-queue depth ([`../quic-transport/user.md`](../quic-transport/user.md))
before assuming a node failed.

**`ErrSystemBusy` / `ErrBusy`**: the in-memory log limit was reached. This is
back pressure working; slow down, or raise `MaxTotalInMemLogSize`
(`ErrSystemBusy`) or the shard's `MaxInMemLogSize` (`*BusyError`, which carries
the shard, its size and the limit). On a read, `ErrSystemBusy` means too many
reads are waiting.

**`ErrDropped`**: the shard's proposal queue was full. Retry with back-off.

**`ErrInvalidOperation` on a propose or a read**: the replica is a witness.
Witnesses vote but store no application commands, so they cannot propose or serve a read.
A replica whose configured witness role disagrees with the membership refuses
both the same way.
From `SyncReadBuf` or `StaleReadBuf` on another replica, it means that the state
machine's `Lookup` returned something other than a `[]byte`.
See [`../membership-changes/user.md`](../membership-changes/user.md).

**`ErrTransferInProgress`**: a leadership transfer is running. It is temporary;
retry.

**`ErrShardPaused`**: `host.PauseShard` stopped the shard on this replica. It is
temporary; `host.ResumeShard` ends it.

**`ErrBarrierSealed`**: the shard's barrier is sealed. Unseal it; the calls then
work again.

**`ErrReadIndexNotReady`**: the leader has not committed an entry of its term
yet, or refused a forwarded read. It is temporary; wait as
[above](#wait-for-a-shard-to-serve-reads).

**`ErrDiskFull`**: use of the WAL's filesystem reached 90% of `MaxWALDiskSize`.
Proposals are refused rather than letting `fdatasync` hit ENOSPC and poison the
store. Free space or raise the limit.

**`ErrShardFailed`, or a shard that will not progress**: a failure took it
offline: an apply error, a state machine panic, a failed snapshot recovery, a
`LogDB.SaveState` that still failed after its retries, or a committed entry the
log could no longer read. (A shard that stops while its barrier is sealed has not
failed: it continues after the unseal.) There is no retry, by design. Check the
`OnShardFailed` notification (`ShardFailedInfo.Err` names the cause), then stop
and restart the shard.

**Reads are slower than writes**: a linearizable read costs a heartbeat quorum
round. Use `LeaseRead` if you can meet its requirements, or `StaleRead` if you
can accept its guarantee.

**A read hangs until the context deadline on a single-node shard**: this is a
defect; report it.

**Everything stalls after a listener callback, or `Host.Close` never returns**:
a callback that does not run on the dispatcher is blocking or calling back into the
`Host`. Only the dispatched callbacks listed above may do that, and even they must
not call `Host.Close`: it waits for the callback to return. `Host.Close` also waits for every `Update` in progress, so a state machine that blocks in
`Update` blocks `Close`.

**Two replicas disagree about applied state**: not a consensus bug. Consensus
guarantees the same entries in the same order; what a replica does with them is
your state machine's determinism. Compare `StateMachineHash` across replicas.
