# contrib/dragonboat

> **Status: REFERENCE** · Scope: the Dragonboat-compatible shim over QuicRaft in
> this directory · Last verified: 2026-12-27

A [Dragonboat](https://github.com/lni/dragonboat) v4 compatible layer for
[QuicRaft](../../README.md). Its `NodeHost` exposes Dragonboat's method names
and types over a `quicraft.Host`, so code written against Dragonboat can run on
QuicRaft's engine and QUIC transport with few call-site changes. It does not
depend on Dragonboat or on [Pebble](https://github.com/cockroachdb/pebble).

## What it is, and is not

- A nested Go module, `github.com/jeremyhahn/go-quicraft/contrib/dragonboat`.
  Every release tags it `contrib/dragonboat/vX.Y.Z` beside the root `vX.Y.Z`,
  so `go get github.com/jeremyhahn/go-quicraft/contrib/dragonboat@vX.Y.Z`
  works. A release commit pins its `require` of the root module to that same
  version; in an automatic `vX.Y.Z-alpha` pre-release the `require` still names
  the last release before it. Its `go.mod` also replaces the root module with
  `../..`; a consumer ignores that, and in-tree builds use it to build against
  the QuicRaft tree the module sits in. Applications written for QuicRaft use
  `pkg` directly.
- Packages: `config` (`NodeHostConfig`, `Config`), `statemachine` (the regular,
  concurrent and on-disk state machine interfaces and their adapters),
  `client` (`Session`), and `raftio` (event listener and LogDB interfaces and
  event types).
- Construction: `NewNodeHost` takes a `config.NodeHostConfig` and, like
  Dragonboat, stores the Raft log and snapshots as plaintext
  (`quicraft.WithoutEncryption`). `NewNodeHostWithOptions` also takes
  `quicraft.HostOption` values; they must state the at-rest encryption
  (`quicraft.WithBarrier`, `quicraft.WithShardBarriers` or
  `quicraft.WithoutEncryption`), and the constructor fails with a
  `NodeHostConstructionError` if they state none of them.
- The `NodeHost` surface, method by method, is in
  [NodeHost methods](#nodehost-methods) below.
- `NAReadLocalNode` behaves as in Dragonboat v4: after a completed
  `ReadIndex` it passes the byte-slice query to the state machine's
  `statemachine.IExtended.NALookup` and returns `statemachine.ErrNotImplemented`
  when the state machine does not implement `IExtended`. It runs under the same
  read guard and `QueryTimeout` as `ReadLocalNode`.
- Not supported:
  - `WriteHealthMetrics` writes nothing. Dragonboat writes its own
    process-wide metrics; QuicRaft's metrics are per `quicraft.Host`, through
    a `quicraft.MetricsCollector` (for example
    `quicraft.NewPrometheusMetricsCollector`) passed to
    `NewNodeHostWithOptions` with `quicraft.WithMetrics`, and are exposed by
    that collector. `config.NodeHostConfig.EnableMetrics` is accepted and
    ignored.
  - `config.NodeHostConfig.MaxSendQueueSize` and `MaxReceiveQueueSize` are
    accepted and ignored. QuicRaft sizes its transport queues itself.
  - `config.Config.CheckQuorum` has no effect. The check is always on: a leader
    that hears no majority within an election timeout steps down, also when the
    field is `false`, its default.
  - External snapshot files. A state machine that adds a file to the
    `ISnapshotFileCollection` during `SaveSnapshot` fails the snapshot with
    `statemachine.ErrSnapshotFilesNotSupported` rather than producing one
    without the file; keep all state in the snapshot stream.
- QuicRaft authorizes members by node identity. On a host with a transport,
  name the founding members' identities in `config.Config.MemberIdentities`
  (no Dragonboat counterpart) when the shard starts, and add later members
  with the `…WithIdentity` methods. The identity is the value the member's
  `NodeHost.NodeIdentity()` reports, which is its `quicraft.Host.NodeIdentity()`;
  it is empty on a host started with `quicraft.WithoutTransport`.
- Errors are translated to Dragonboat's sentinels. A QuicRaft
  `*MaybeAppliedError` survives the translation, so `quicraft.MaybeApplied`
  still distinguishes "refused before anything happened" from "accepted, then
  leadership was lost, so it may still commit". Errors with no Dragonboat
  equivalent are wrapped in `AdapterError`. `IsTempError` reports the
  retryable set: `ErrSystemBusy`, `ErrShardNotReady`, `ErrTimeout`,
  `ErrShardClosed`, `ErrShardNotInitialized`, `ErrClosed`, `ErrAborted`,
  `ErrNotLeader` and `quicraft.ErrShardPaused` (a paused shard, which reaches
  the caller wrapped in `AdapterError`). `quicraft.ErrTransferInProgress` (a
  leadership transfer in flight) is translated to `ErrShardNotReady`, so it is
  retryable too.
- Result codes. `Dropped()` means nothing was submitted, so a retry is safe.
  A request whose outcome is unknown (`quicraft.MaybeApplied` is true, for
  example a proposal whose leader was lost after it was accepted) reports
  `Timeout()`, never `Dropped()` or `Aborted()`, even when the cause would
  otherwise map to one of them: retry it only with a session. This covers a
  committed batch the engine discards unapplied because its shard is being
  unloaded: Dragonboat reports that as `Terminated()`, the shim as
  `Timeout()`, because the host's error for it does not say that the shard
  stopped. Two unknown outcomes keep another code: a request that `StopShard`
  or `Close` ended reports `Terminated()` and may still have been applied, and a session error (`quicraft.ErrSessionExpired`
  and the other session refusals) reports `Rejected()`. A config change
  refused as stale (`OrderedConfigChange`) or by the membership rules
  (`quicraft.ErrNodeAlreadyExists`, `quicraft.ErrNodeNotFound`,
  `quicraft.ErrRemoveLastVoter` and the other membership refusals), and a
  session registration the state machine refuses, report `Rejected()`. Most
  refused config changes never get that far: the shim checks the change
  against the current membership first, and the `Request…` call returns the
  refusal as an error with a nil `RequestState`, where Dragonboat returns a
  `RequestState` that resolves as `Rejected()`. A leadership transfer in
  flight reports `Dropped()`. A proposal, read or config change in flight
  when `StopShard` stops its shard or `Close` closes the host reports
  `Terminated()`, and its `Sync…` form returns `ErrShardClosed` after
  `StopShard` or `ErrClosed` after `Close`; such a
  proposal may still have been applied; a snapshot request reports `Aborted()`,
  because there `quicraft.ErrAborted` also means "retry". A `RequestState`
  still pending at its timeout gets `Timeout()` from the host's periodic sweep,
  which runs every 10 seconds, so up to that long after the deadline. A caller
  that needs the deadline itself selects on its own timer.
- `statemachine.Result.Value` has one reserved value, `math.MaxUint64 - 2`
  (QuicRaft's `sm.ResultSessionExpired`). An `Update` that returns it reaches
  the caller as a session-expired error (`Rejected()`, or `ErrRejected` from a
  `Sync…` call), not as a completed result; Dragonboat reserves no value.
- `config.Config.SnapshotEntries` 0 turns off only the entry-count trigger.
  The byte triggers stay on: a shard still snapshots when its log reaches half
  of `MaxInMemLogSize`, or when the host's logs pass half of the host-wide log
  limit. `NewNodeHost` never builds an in-memory log or skips the transport;
  use `NewNodeHostWithOptions` with `quicraft.WithMemoryLogDB` and
  `quicraft.WithoutTransport` for that.
- `Config.WaitReady` waits up to 30 seconds for a leader, and returns at once
  when the host is closed or the shard is stopped. A wait that times out logs
  a warning and the start still succeeds.
- The shim's `Get`-prefixed methods (`GetLeaderID`, `GetShardMembership`,
  `GetNoOPSession`, …) keep Dragonboat's names; the `quicraft.Host` methods
  behind them carry no prefix (`LeaderID`, `ShardMembership`, `NoOPSession`).
  See [docs/multi-group-host/api.md](../../docs/multi-group-host/api.md).

## NodeHost methods

Every exported method of this package's `NodeHost`, against the `NodeHost` of
Dragonboat v4 (v4.0.1). "Dragonboat" says whether Dragonboat has the method;
"Difference" is empty when the method behaves as Dragonboat's does. Every
method takes the same arguments as Dragonboat's; `Target` is an alias of
`string`. `readme_table_test.go` fails when an exported method is missing from
this table or the table names one the package does not export.

| Method | Dragonboat | Difference |
| --- | --- | --- |
| `Close` | yes | Logs a warning when the QuicRaft host's close returns an error. |
| `ExportSnapshot` | no | QuicRaft extension: streams the shard's latest snapshot to an `io.Writer`; the shard needs at least one snapshot. |
| `GetLeaderID` | yes | |
| `GetLogReader` | yes | |
| `GetNoOPSession` | yes | |
| `GetNodeHostInfo` | yes | |
| `GetNodeHostRegistry` | yes | Always `nil, false`: QuicRaft has no gossip registry. |
| `GetNodeUser` | yes | The shard must be running on this host. |
| `GetShardInfo` | no | QuicRaft extension: the shard's `ShardInfo`; a shard not loaded here returns false and `ErrShardNotFound`. |
| `GetShardMembership` | no | QuicRaft extension: the committed membership from the local replica, without the `ReadIndex` of `SyncGetShardMembership`. |
| `HasNodeInfo` | yes | |
| `ID` | yes | |
| `ImportSnapshot` | no | QuicRaft extension, in place of Dragonboat's `tools.ImportSnapshot`: imports a snapshot from an `io.Reader` into a stopped shard, which recovers from it at its next start. |
| `NAReadLocalNode` | yes | Also bounded by `QueryTimeout`. |
| `NodeHostConfig` | yes | |
| `NodeIdentity` | no | QuicRaft extension: the identity peers must commit for this host before they count its messages; empty without a transport. |
| `Propose` | yes | |
| `ProposeSession` | yes | Registration runs in its own goroutine, since QuicRaft registers synchronously; the result comes through the `RequestState`. |
| `QueryRaftLog` | yes | Runs synchronously; the returned `RequestState` is already resolved. Returns committed entries only, but bounds the range by the replica's last applied index, not its commit index: the host exposes no commit index, so an entry committed and not yet applied is left out. A range that starts above that index resolves as `RequestOutOfRange()`. |
| `QueryTimeout` | no | QuicRaft extension: the deadline `ReadLocalNode` and `NAReadLocalNode` put on `Lookup`; 0, no deadline, by default. |
| `RaftAddress` | yes | |
| `ReadIndex` | yes | |
| `ReadLocalNode` | yes | Before the `ReadIndex` completes it returns `ErrInvalidOperation`; after a failed one, that failure. Bounded by `QueryTimeout`. |
| `ReloadMutualTLS` | no | QuicRaft extension: re-reads the configured CA, certificate and key and uses them for new handshakes; the node identity must not change. |
| `RemoveData` | yes | Persists a removal marker, so the replica cannot restart on this host; a marker failure returns `RemovalMarkerError`. |
| `RequestAddNonVoting` | yes | A change invalid against the current membership fails at once, with a nil `RequestState`. Refused on a host with a transport, which needs `RequestAddNonVotingWithIdentity`. |
| `RequestAddNonVotingWithIdentity` | no | QuicRaft extension: `RequestAddNonVoting` with the identity the shard commits for the member. |
| `RequestAddReplica` | yes | A change invalid against the current membership fails at once, with a nil `RequestState`. Refused on a host with a transport (`quicraft.ErrMemberIdentityRequired`), which needs `RequestAddReplicaWithIdentity`. |
| `RequestAddReplicaWithIdentity` | no | QuicRaft extension: `RequestAddReplica` with the identity the shard commits for the member. |
| `RequestAddWitness` | yes | A change invalid against the current membership fails at once, with a nil `RequestState`. Refused on a host with a transport, which needs `RequestAddWitnessWithIdentity`. |
| `RequestAddWitnessWithIdentity` | no | QuicRaft extension: `RequestAddWitness` with the identity the shard commits for the member. |
| `RequestCompaction` | yes | Runs synchronously; the `SysOpState` is already complete. A shard that is not loaded is not compacted to `MaxUint64`: segment GC follows the existing compaction markers. |
| `RequestDeleteReplica` | yes | A change invalid against the current membership fails at once, with a nil `RequestState`. On a shard with `OrderedConfigChange`, a `configChangeIndex` of 0 is not ordered: the native remove call takes no config change option, so the delete is not refused as stale. |
| `RequestLeaderTransfer` | yes | |
| `RequestSnapshot` | yes | A non-zero `SnapshotOption.CompactionIndex` is refused with `CompactionIndexNotSupportedError`; use `CompactionOverhead`. An ordinary request that finds nothing new since the last snapshot resolves as `Rejected()`. An export (`Exported` set) that finds nothing new resolves as `Aborted()`, where Dragonboat exports the shard; an export of a shard that has applied nothing yet resolves as `Rejected()`. Asking again does not help until the shard has applied a new entry; `ExportSnapshot` streams the latest snapshot instead. |
| `SetQueryTimeout` | no | QuicRaft extension: sets `QueryTimeout`; zero or negative restores no deadline. |
| `StaleRead` | yes | |
| `StartConcurrentReplica` | yes | On a host with a transport, `config.Config.MemberIdentities` names the founding members' identities. With `config.Config.WaitReady` the call waits at most 30 seconds for a known leader, then logs a warning and returns nil: a nil error does not mean the shard is ready. |
| `StartOnDiskReplica` | yes | As `StartConcurrentReplica`. |
| `StartReplica` | yes | As `StartConcurrentReplica`. |
| `StopReplica` | yes | |
| `StopShard` | yes | |
| `SyncCloseSession` | yes | |
| `SyncGetSession` | yes | |
| `SyncGetShardMembership` | yes | |
| `SyncPropose` | yes | |
| `SyncRead` | yes | |
| `SyncRemoveData` | yes | As `RemoveData`. |
| `SyncRequestAddNonVoting` | yes | Refused on a host with a transport, which needs `SyncRequestAddNonVotingWithIdentity`. |
| `SyncRequestAddNonVotingWithIdentity` | no | QuicRaft extension: `SyncRequestAddNonVoting` with the member's identity. |
| `SyncRequestAddReplica` | yes | Refused on a host with a transport, which needs `SyncRequestAddReplicaWithIdentity`. |
| `SyncRequestAddReplicaWithIdentity` | no | QuicRaft extension: `SyncRequestAddReplica` with the member's identity. |
| `SyncRequestAddWitness` | yes | Refused on a host with a transport, which needs `SyncRequestAddWitnessWithIdentity`. |
| `SyncRequestAddWitnessWithIdentity` | no | QuicRaft extension: `SyncRequestAddWitness` with the member's identity. |
| `SyncRequestDeleteReplica` | yes | As `RequestDeleteReplica` for a `configChangeIndex` of 0. |
| `SyncRequestSnapshot` | yes | As `RequestSnapshot`: an ordinary request with nothing new since the last snapshot returns `ErrRejected`; an export with nothing new returns an `*AdapterError` wrapping `*quicraft.SnapshotFailedError`, and an export of a shard that has applied nothing yet returns `ErrRejected`. |

Dragonboat v4 `NodeHost` methods this package does not provide: none. The
package-level `WriteHealthMetrics` exists but writes nothing (see "Not
supported" above).

The performance comparison in `test/performance/dragonboat` does not use this
shim. It benchmarks a Dragonboat fork directly; see
[test/performance/dragonboat](../../test/performance/dragonboat/README.md).

## Testing

```sh
cd contrib/dragonboat
make test               # unit tests, race detector on
make ci-integration     # multi-node integration suite (-tags=integration)
```

CI runs both suites in a dedicated job, and the root `make ci-modules` builds,
vets and unit-tests every nested module, so a root change that breaks the shim
fails there. The integration helpers resolve the current leader before config
changes and leader-bound reads, so a retry against a stale leader cannot hide
the forwarding the suite is meant to exercise.
