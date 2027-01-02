# Observability: usage

> **Status: NORMATIVE** · Scope: go-quicraft metrics, logging and event
> notifications · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Everything here is opt-in. A host with no collector and no listener runs fine
and logs to stderr at info level.

## Before you start

- A Prometheus scrape target, or your own metrics backend behind the collector
  interface.
- An `slog` handler configured the way your service wants its logs.
- One decision: per-shard metrics or host aggregates. A host can run thousands
  of shards, so this is a cardinality decision.

## Turn on metrics

`cfg` is your `config.HostConfig`; building one is in
[`../multi-group-host/user.md`](../multi-group-host/user.md).

```go
import (
    "log"
    "net/http"

    quicraft "github.com/jeremyhahn/go-quicraft/pkg"
    "github.com/prometheus/client_golang/prometheus/promhttp"
)

c := quicraft.NewPrometheusMetricsCollector()
host, err := quicraft.NewHost(cfg, quicraft.WithMetrics(c), quicraft.WithoutEncryption())

// The library serves nothing. Expose the registry on your own HTTP server:
http.Handle("/metrics", promhttp.HandlerFor(c.Registry, promhttp.HandlerOpts{}))
go func() { log.Fatal(http.ListenAndServe("127.0.0.1:2112", nil)) }()
```

`ExampleNewPrometheusMetricsCollector` in
[`pkg/example_metrics_test.go`](../../pkg/example_metrics_test.go) runs this
setup and scrapes the registry.

The registry is dedicated, not the Prometheus default, so your own metrics are
untouched. Give each host in a process its own collector. (`WithoutEncryption`
stands in for whichever at-rest encryption choice your deployment makes.)

For a per-shard breakdown of latency, batch size and snapshot volume:

```go
c := quicraft.NewPrometheusMetricsCollectorWithConfig(config.MetricsConfig{
    PerShardMetrics: true,
})
```

`ExampleNewPrometheusMetricsCollectorWithConfig` runs this and reads the mode
back from `quicraft_metrics_per_shard_enabled`.

Know what this costs. With it off, each started shard adds 2 series; with it on,
116. Either way, each distinct `reason` a drop or security counter records for
the shard adds one more, at most 25. You lose no alerts by leaving it off: elections, dropped
proposals, transport drops and security counters keep their `shard_id` label in
both modes. The gauge `quicraft_metrics_per_shard_enabled` reports the active
mode.

## Reduce metric cost further

```go
s := quicraft.NewSampledMetricsCollector(c, 100) // record 1 in 100
```

This samples commit-latency and apply-latency observations only; counters stay
exact. Pass `s` to `WithMetrics`, as `ExampleNewSampledMetricsCollector`
does.

Do not enable per-message metrics in production:

```go
c.EnablePerMessageMetrics = true // set before NewHost; per shard, peer and message type. Debugging only.
```

## Write your own collector

```go
type myCollector struct {
    quicraft.NoOpMetricsCollector // override only what you need
}

func (m *myCollector) RegisterShard(shardID uint64) {
    // Pre-bind per-shard metrics here. A label lookup in the commit loop is measurable.
}

func (m *myCollector) UnregisterShard(shardID uint64) { /* release them */ }
```

`ExampleNoOpMetricsCollector` plugs such a collector, overriding only
`RegisterShard`, into a Host.

Your code runs on the hot path:

1. Don't panic. The library recovers and counts collector panics, but each one
   discards a metric.
2. Don't block. A stalled backend stalls the worker that called it.
3. Treat `reason` as a label from a closed set and never build new label values
   from it.

## Configure logging

```go
logger := config.NewLogger(config.LogConfig{
    Format: config.LogFormatJSON,
    Level:  config.LogLevelInfo,
})
host, err := quicraft.NewHost(cfg, quicraft.WithLogger(logger), quicraft.WithoutEncryption())
```

`ExampleWithLogger` runs this setup.

Without `WithLogger`, the host builds its logger from `cfg.LogConfig`.
`config.NewLogger` writes to stderr; for any other destination, pass your own
`*slog.Logger`. Lower layers log through `slog.Default()`, so call
`slog.SetDefault` with the same logger (or `config.SetDefaultLogger(cfg.LogConfig)`) if
you want every line in one place.

## Alert on the right things

| Signal | Why |
|---|---|
| `quicraft_security_unauthorized_messages_dropped_total{reason="identity_mismatch"}` | The connection presented a different node identity from the one committed for that replica, so the sender does not hold its private key: a forged sender or a stale identity after key rotation. Never routine. |
| `quicraft_security_unauthorized_messages_dropped_total{reason="removed_identity"}` | A removed node's identity claiming some other replica's ID. No accident produces this. |
| `quicraft_raft_elections_total` rising steadily | Heartbeats delayed past the election timeout. The counter counts rounds of vote requests a replica sent: a pre-vote round and a vote round each count one, and a single-voter shard sends none. Check [`../quic-transport/user.md`](../quic-transport/user.md) and [`../log-storage/user.md`](../log-storage/user.md) before concluding a node failed. |
| `quicraft_logdb_fsync_latency_seconds` p99 | Separates a slow disk from a slow pipeline. |
| `quicraft_transport_messages_dropped_total{reason="queue_full"}` | A peer that cannot keep up. |
| `quicraft_raft_proposals_dropped_total` | Back-pressure reaching clients: a proposal or a config change refused because the shard's proposal queue was full. A refusal by a memory limit (`MaxInMemLogSize`, `MaxTotalInMemLogSize`) is not counted; it only reaches the caller, as `ErrBusy` or `ErrSystemBusy`. |
| ERROR log "sealed root key was claimed by another loader" | Two processes on one data directory; this barrier may no longer encrypt. |
| `HealthStatus.DiagnosticsDropped` rising | Your `slog` handler is blocking or far slower than the process logs, so library log lines are being discarded. Fix the handler; the engine itself is not stalled by it. |
| ERROR log "worker panic recovered, restarting" | An engine worker ended by panic or `Goexit` and was restarted after 100 ms. If committed work was lost with it, the shard halts and `OnShardFailed` reports it. Otherwise the shards keep running and only this line, with its stack, records the panic: alert on the line itself. |
| ERROR log containing "notification dropped" | Your `EventListener` is not keeping up and a notification was lost. |

Don't page on these:

- `reason="unknown_member"`: the benign config-change window, a voter added by
  a change this replica has not applied yet. It rises and falls on its own. If
  it persists for the leader, this replica missed the change; restart it with a
  `Config.MemberIdentities` that names the leader.
- `reason="removed_replica"`: usually a removed replica that has not learned of
  its removal.
- Shards in quiesce on an idle cluster.

`reason="missing_identity"` is not an attack, but it does need action:
committed membership has no identity for a member. Wipe and re-bootstrap that
shard.

`reason="refused_entry"` appears only on a host with `WithMemberAdmission`: an
authenticated member forwarded an entry your check refuses. Alert on it if no
member should send one; the WARN line names the member and its role.

`reason="refused_leader"` also appears only there: your check does not let the
member lead, and it sent a message of a candidate or a leader, one with a higher
term, or a snapshot. If the shard has no leader at the same time, the check is
wrong: it refuses a member that must lead.

## React to events in code

```go
cfg.EventListener = &config.EventListener{
    OnShardFailed: func(info config.ShardFailedInfo) {
        // Runs on the listener dispatcher, which holds no engine lock,
        // so calling StopShard is safe here. Close is not: it waits for
        // the dispatcher, so for this handler.
        _ = host.StopShard(info.ShardID)
    },
}
```

Leader, campaign, shard-failure, snapshot save/recover/reject and
compaction notifications run on that dispatcher, one at a time and in order. A
handler may call any `Host` API except `Close`, but must not wait for a later notification:
`ExecuteOnLeader` does while no leader is known, and the next `OnLeaderUpdated`
cannot run until the handler returns. Move such work to another goroutine. Every other
callback (connections, snapshot transfers, disk usage, membership changes, node
lifecycle, dropped proposals and reads) runs inline, and the operation that
produced it waits for it: return quickly and don't stop or unload shards from it.

No event reports a refused election. Use `host.LeaderID` or
`ShardInfo.Health == ShardNoLeader` to detect a leaderless shard.

## Check health

```go
status := host.HealthCheck() // *HealthStatus
```

The library returns a value and serves nothing. Wire it into your own readiness
endpoint. `status.Status` is `"ok"`, `"degraded"` (a shard is in
`ShardError`), `"not-ready"`, `"sealed"` or `"unhealthy"` (no shard loaded).
`"not-ready"` means a started, unpaused shard has had no known leader for
longer than its election window (`3 * ElectionRTT * RTTMillisecond`: the
largest randomized election timeout plus one more for the campaign), so it
cannot commit a write: for example a node started with a peer list it cannot
reach. `status.NotReadyShards` lists those shard IDs. A shard that has just
started, just lost its leader or just been resumed is not counted until that
window passes, so
a normal election does not flip readiness; treat `"not-ready"` as failing a
readiness probe. `status.DiagnosticsDropped` counts library log records dropped
because your `slog` handler was not taking them; alert on it rising. It is
process-wide and is not exported as a metric, so copy it into your own gauge
if you want a graph. For incident response, `host.ShardInfo`,
`host.NodeHostInfo` and `host.DiagRaftState` give per-shard detail; see
[`../raft-consensus/cli.md`](../raft-consensus/cli.md).

## Troubleshooting

**No metrics appear.** You passed nil to `WithMetrics`, or you are scraping the
Prometheus default registry instead of `c.Registry`.

**Batch metrics are missing from the scrape.** The batch aggregator registers on
the Prometheus default registry unless you pass `batch.WithRegistry(c.Registry)`.
Aggregators that share a registry share one set of batch metrics.

**Cardinality blew up.** `PerShardMetrics` on with thousands of shards, or
`EnablePerMessageMetrics` left on. Both are off by default for this reason.

**A `shard_id` of 0 on a drop counter.** Expected for
`reason="protocol_violation"` (it counts a whole frame, or a peer refused by peer verification, not one
message), for a
snapshot rejected before its sender was authorized, and for an unauthorized
snapshot naming a shard this host has not loaded. It is not shard 0.

**Every shard reports the same latency.** Check
`quicraft_metrics_per_shard_enabled`; with it at 0, latency is host-level.

**A log line you need is missing.** The library never logs application
payloads, key material, nonces, passphrases, shares or certificate private keys.
Decryption failures surface as one generic error by design. Instrument your own
layer for richer context.

**The engine stalled with your collector or listener on the stack.** It
blocked. Observation and inline callbacks must return promptly.

**You want tracing.** There is none. `context.Context` is threaded through the
public API, so carry your own spans through it.
