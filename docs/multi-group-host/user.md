# Multi-Group Host — Usage

> **Status: NORMATIVE** · Scope: go-quicraft `pkg` — deploying, configuring,
> monitoring and operating a `Host` · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.
> Go blocks are fragments: they compile against the public API once `host`,
> `ctx`, `shardID` and the other variables they name are in scope.

How to run a `Host`: start it, form shards, change membership, read and write,
watch it, back it up and shut it down. Topics that belong to another feature
are linked rather than repeated: certificates and revocation in
[quic-transport](../quic-transport/user.md), encryption keys in
[seal-barrier](../seal-barrier/user.md).

Data directories written by v1.0.0-rc.2 or later are opened by the release
right after the one that wrote them. Older directories must be wiped and
restored. See [Upgrade](#upgrade).

## Before you start

You need Go 1.27.5 or later to build and, for every node:

- a WAL directory and a host directory, ideally on separate disks so WAL writes
  do not compete with snapshot reads;
- a certificate and key from a CA shared by the cluster, with SANs that cover
  only that node's host. A wildcard or shared certificate is refused at
  `StartShard`. See
  [issuing certificates](../quic-transport/user.md);
- the node's identity, which every other node needs at bootstrap. It is the
  value `Host.NodeIdentity()` returns once `NewHost` succeeds, before any shard
  is started: `spki:` and the hex SHA-256 of the certificate's public key
  (SubjectPublicKeyInfo). It stays the same as long as the key does;
- an at-rest encryption decision: a barrier (`WithBarrier`), or an explicit
  `WithoutEncryption()`. A host that states neither refuses to start with
  `ErrAtRestEncryptionUnspecified`, and one that states both with
  `ErrAtRestEncryptionConflict`. `WithShardBarriers` adds a barrier per shard to
  either choice, but over the default WAL it needs `WithBarrier` too
  (`ErrShardBarriersPlaintextWAL` otherwise).

`NewHost` creates `WALDir` and `NodeHostDir` if they do not exist. It requires
`WALDir`, `NodeHostDir`, `RaftAddress`, `ListenAddress` and a non-zero
`DeploymentID`, plus `TransportConfig.MTLSConfig` unless you pass
`WithoutTransport()`. Every other field has a default.

The examples use these imports:

```go
import (
    quicraft "github.com/jeremyhahn/go-quicraft/pkg"
    "github.com/jeremyhahn/go-quicraft/pkg/config"
    "github.com/jeremyhahn/go-quicraft/pkg/sm"    // interfaces for your own state machine
    "github.com/jeremyhahn/go-quicraft/pkg/sm/kv" // in-memory key-value state machine
)
```

## Run a single node

For development and tests, skip the transport:

```go
cfg := config.HostConfig{
    WALDir:        "/var/lib/quicraft/wal",
    NodeHostDir:   "/var/lib/quicraft/nodehost",
    RaftAddress:   "127.0.0.1:63001",
    ListenAddress: "127.0.0.1:63001",
    DeploymentID:  1,
}

host, err := quicraft.NewHost(cfg, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
if err != nil {
    return err
}
defer host.Close()

shardCfg := config.Config{ShardID: 1, ReplicaID: 1}
members := map[uint64]string{1: "127.0.0.1:63001"}
if err := host.StartShard(members, false, kv.NewMemoryCreateFunc(), shardCfg); err != nil {
    return err
}
```

`StartShard` returns before the shard has a leader. Wait until
`host.ShardReadReady(shardID)` reports `ready` (or for `OnLeaderReady`) before
you send work; [Read and write](#read-and-write) shows the calls.

Without a transport no identities are needed, and messages to other replicas
are dropped. One host runs any number of shards, each its own Raft group with
its own data: call `StartShard` once per `ShardID`. `Example_multipleShards`
in `pkg/example_multigroup_test.go` runs two shards on one host this way and
checks that each read returns its own shard's value.

### One host per data directory

A host owns its `NodeHostDir` and `WALDir` exclusively while it runs. `NewHost`
takes a non-blocking exclusive lock on each (`NodeHostDir/host.lock`, and
`WALDir/LOCK` for the default WAL) and holds them until `Close`; a second host
over either directory, in the same process or another, fails at once with
`ErrDirLocked`, which names the lock file. The locks are released by `Close`,
by a `NewHost` that fails, and by the kernel when the process dies, so a crash
never leaves a stale lock to clear by hand. Do not delete the lock files.

The first start also records the `DeploymentID` and `RaftAddress` in
`NodeHostDir/host.identity`. A later start under a different `DeploymentID`
fails with `ErrHostIdentityMismatch`, naming both IDs, before the log is
opened: the directory holds another deployment's Raft state. Configure the
recorded ID. If this host's data cannot be kept, replace each of its replicas
as [Replace a replica whose storage is lost](#replace-a-replica-whose-storage-is-lost)
describes. A changed `RaftAddress` is logged and allowed, since
a member may restart at a new address.

## Form a multi-node shard

The library takes an explicit member map; it does not discover peers. If you
want discovery (static, multicast, DNS SRV or token), quorum checks and
bootstrap orchestration, use go-qrdb's cluster formation (`cluster.BootstrapShard`
or its `qrdbd` daemon), which ends by calling `StartShard` for you.

A shard is founded with **one** node, and the others are added to it, one at a
time. A shard that runs on one node today and gets more nodes later takes the
same path. To do it yourself, for a three-node cluster:

1. Create one CA for the cluster. On each node, generate a key and have the CA
   issue a certificate for it whose SAN covers that node's `RaftAddress` host
   and no other node's.
2. On each node, initialize or unseal its barrier
   ([minimal setup](../seal-barrier/user.md#minimal-correct-setup)). A
   development cluster can pass `WithoutEncryption()` instead.
3. On each node, call `NewHost` and record what `host.NodeIdentity()` returns.
4. On node 1, found the shard: call `StartShard` with a member map that names
   node 1 alone. Wait for `host.ShardReadReady(shardID)` to report `ready`.
5. On node 2, start the shard with `join = true` and `IsObserver` set, and with
   node 1's identity in `MemberIdentities`.
6. On the leader, add node 2 as an observer, wait until its `Match` has reached
   the leader's last log index, and promote it
   ([Promote an observer to a voter](../membership-changes/user.md#promote-an-observer-to-a-voter)).
7. Do steps 5 and 6 for node 3, whose `MemberIdentities` names nodes 1 and 2.

Found the shard on a host with a transport, so that the shard records node 1's
identity. The shard survives the loss of no node until node 3 is a voter: with
one voter it needs that one, and with two it needs both.

On node 1:

```go
hostCfg := config.HostConfig{
    WALDir:        "/var/lib/quicraft/wal",
    NodeHostDir:   "/var/lib/quicraft/nodehost",
    RaftAddress:   "node1.example.com:63100",
    ListenAddress: "0.0.0.0:63100",
    DeploymentID:  42,
    TransportConfig: config.TransportConfig{
        MTLSConfig: &config.MTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM},
    },
}
host, err := quicraft.NewHost(hostCfg, quicraft.WithBarrier(barrier))
if err != nil {
    return err
}

founder := map[uint64]string{1: "node1.example.com:63100"}
shardCfg := config.Config{
    ShardID:          100,
    ReplicaID:        1,
    MemberIdentities: map[uint64]string{1: node1Identity}, // host.NodeIdentity()
}
if err := host.StartShard(founder, false, sm.NewCreateFunc(newStore), shardCfg); err != nil {
    return err
}
```

On node 2, with its own `hostCfg` and the same shard settings:

```go
shardCfg := config.Config{
    ShardID:          100,
    ReplicaID:        2,
    IsObserver:       true,
    MemberIdentities: map[uint64]string{1: node1Identity},
}
if err := host.StartShard(nil, true, sm.NewCreateFunc(newStore), shardCfg); err != nil {
    return err
}
```

On the leader, the add, and the promotion once node 2 has caught up:

```go
m, err := host.SyncGetShardMembership(ctx, 100)
if err != nil {
    return err
}
if err := host.SyncRequestAddObserverWithIdentity(ctx, 100, 2,
    "node2.example.com:63100", node2Identity, m.ConfigChangeID,
    quicraft.WithBoundConfigChangeIndex()); err != nil {
    return err
}
// Wait: ShardInfo(100).Replicas lists replica 2 with a Match at the last index.
if m, err = host.SyncGetShardMembership(ctx, 100); err != nil {
    return err
}
err = host.SyncRequestAddNodeWithIdentity(ctx, 100, 2,
    "node2.example.com:63100", node2Identity, m.ConfigChangeID,
    quicraft.WithBoundConfigChangeIndex())
```

**Name only the founder in the founding map.** The initial membership,
identities, witness policy and session limits are committed as the shard's first
log entry, which the founder writes. The other nodes learn them from the log.
Planned (#1463): a first
start whose founding map names more than one voter is refused with
`*MultipleFoundersError`, and the call that adds a voter does the observer step, the wait and the promotion
itself.

`DeploymentID` keeps clusters from talking to each other by accident. It is not a
security boundary; give each cluster its own CA for that.

**On a restart,** use the same `Config.DataDir`. Membership comes from the shard's
own log, not from the map you pass. Once the shard has a second member, start it
with `join = true` on every node, node 1 included, and name the other members in
`MemberIdentities`. A node whose directory was emptied then founds nothing. A
shard that has one member only restarts with `join = false` and its own entry in
the map.

## Change membership

Membership changes go through Raft and are refused on a non-leader
(`*NotLeaderError` names the leader). On a host with a transport, every add must
carry the new node's identity; the forms without one return
`ErrMemberIdentityRequired`.

Read the membership first and pass its `ConfigChangeID`, so a change made against
a configuration that has since moved is rejected instead of applied:

```go
m, err := host.SyncGetShardMembership(ctx, shardID)
if err != nil {
    return err
}
err = host.SyncRequestAddNodeWithIdentity(ctx, shardID, 4,
    "node4.example.com:63100", node4Identity, m.ConfigChangeID)
```

Pass 0 instead of `ConfigChangeID` to skip the check. One change is in flight
per shard at a time. A second one, or one made before the leader has committed an
entry of its own term, gets `ErrRejected`: retry it.

| Task | Call |
|---|---|
| add a voter | `SyncRequestAddNodeWithIdentity` |
| add an observer (replicates, does not vote) | `SyncRequestAddObserverWithIdentity` |
| add a witness (votes, stores no data) | `SyncRequestAddWitnessWithIdentity` |
| promote an observer to voter | `SyncRequestAddNodeWithIdentity` with the same replica ID, address and identity |
| remove a replica | `SyncRequestRemoveNode` (async form: `RequestRemoveNode`) |
| move leadership | `RequestLeaderTransfer(ctx, shardID, target)`; the target must be a voter |
| change witness policy | `SyncRequestUpdateWitnessPolicy` |

Each `Sync*` call has an async `Request*` form returning a `*RequestState`.

### Join a new replica

1. On the new node, `StartShard` with `join=true`. Its
   `Config.MemberIdentities` must name at least one existing replica (the
   anchor), which is who it will accept the shard's state from. Naming the
   current leader, or every member, is safest.
2. On the leader, add it with the matching `...WithIdentity` call.
3. `host.IsShardJoining(shardID)` on the new node turns false once it has
   received its first snapshot. A joiner that catches up from the log without a
   snapshot keeps reporting true, so do not wait on it alone: check the replica's
   `Match` in `ShardInfo` on the leader.

Start witnesses and observers this way too. The `members` map of a founding start
names the founder alone: that map is the voting set, and a witness or an observer
that is listed in it is refused (`*NonVotingRoleInMembersError`).
An observer you later promote becomes a voter in
place; nothing needs restarting, and restarting it with `IsObserver` still set is
harmless.

Give observers and witnesses a stable `RaftAddress`. A voter re-advertises a new
address by campaigning; a non-voter cannot, and needs a config change to be found
again.

### Remove a replica for good

1. Remove it from the shard and wait for the change to commit.
2. Stop it on its host with `host.StopShard(shardID)`, then call
   `host.RemoveData(shardID, replicaID)`. A running shard is refused with
   `*ShardNotStoppedError`, one still starting or unloading with `ErrShardNotReady`: retry.
3. If the shard uses an on-disk `sm.DiskStateMachine`, delete the state machine's
   own files. `RemoveData` does not: it removes the replica's log, snapshots and
   metadata. Every replica ID of the shard on this host gets the same directory in
   `Open`, so do this before you start a new replica ID of the shard here, or the
   new replica can open the old database.

`RemoveData` retires the replica ID on that host: `StartShard` refuses it
(`*ReplicaRetiredError`) from then on. The removal also tombstones the node's
identity in the shard, so the same keypair is refused under any replica ID
(`ErrRemovedMemberIdentity`). To bring the machine back, give it a new replica ID
and a new key. For a machine that stays and lost only its storage, see
[Replace a replica whose storage is lost](#replace-a-replica-whose-storage-is-lost).

### Replace a replica whose storage is lost

When a replica's storage is lost or damaged, or must be emptied, do not start
the replica again under its old replica ID. Bring it back as a new replica, with
a new replica ID, on empty storage. On another host it has that host's key:

1. Add the new replica as an observer
   ([Join a new replica](#join-a-new-replica)), wait until it has caught up from
   the leader, and promote it
   ([learner first, then promote](../membership-changes/user.md#replace-a-replica-learner-first-then-promote)).
2. Remove the lost replica
   ([Remove a replica for good](#remove-a-replica-for-good)).

Add before you remove, where the shard has its majority. After the promotion the
shard counts the lost replica and the new one: a shard of three then has four
voters and needs three of them, so remove the lost one at once. Remove first only
when the new replica takes the lost one's address: two members cannot hold one
address (`ErrDuplicateMemberAddress`).

**On the same host,** the plain removal of step 2 bans the host's key in this
shard, so the host needs a new key, and with it a new replica in every shard it
runs. Planned (#1463): a
replace call, `SyncRequestReplaceNode`, that keeps the key and the address.
While the shard has its
majority:

1. On the host, call `RemoveData` for the lost replica ID and delete an on-disk
   state machine's own files.
2. Start the shard there under the new replica ID, with `join = true`.
3. On the leader, make the replace call with the lost ID and the new one. It
   adds, catches up, promotes and removes. If it returns an error, make the same
   call again.

Use it only for a machine you still trust. To shut a machine out, remove its
replica: a plain removal bans the key
([what each call does](../membership-changes/user.md#replace-a-replica-learner-first-then-promote)).

When the shard has lost its majority, follow the
[quorum-loss runbook](engineering.md#runbook-recovering-a-shard-that-has-lost-quorum)
instead. A shard of two voters needs both, so the loss of either one is such a
case. When no voter is healthy, what a lost replica still holds is the source:
see [Recover a damaged segment](../log-storage/user.md#recover-a-damaged-segment).
Planned (#1463): a call for the operator, `ExportLostReplica`, makes the export
from the store of a
lost replica without starting it, up to the last entry the store proves, and
records who admitted the loss in `data-loss-admission.json` beside the export.

## Read and write

| You need | Use |
|---|---|
| a write | `SyncPropose`, or `Propose` and wait on the `RequestState` |
| a write applied at most once across retries | a session: `NewSession`, then `SyncProposeWithSession` |
| a read that sees every committed write | `SyncRead` (or `SyncReadBuf` for `[]byte` keys) |
| a cheaper read, current with what this replica knows is committed | `FollowerRead` |
| the fastest read, possibly stale | `StaleRead` |

```go
if _, err := host.SyncPropose(ctx, shardID, cmd); err != nil {
    return err
}
value, err := host.SyncRead(ctx, shardID, query)
```

**Retrying safely.** When a call fails, check `quicraft.MaybeApplied(err)` first:
if true, the write may still land, and retrying without a session can apply it
twice. Retry only when `quicraft.Temporary(err)` is true, and use
`quicraft.NotLeader(err)` to find where to send it. See
[api.md](api.md#classification-helpers).

**Sessions.** A session gives at-most-once delivery. It serves one proposal at a
time (`ErrSessionBusy` otherwise), and after each success you call
`session.ProposalCompleted()` (`SyncProposeWithSession` does it for you). Close
sessions you are done with, or they expire after `SessionExpiryEntries` applied
entries. To cap how many sessions one tenant can hold, open them with
`NewSessionWithOwner` and an owner ID you have authenticated yourself.
Shards whose state machine is an on-disk `sm.DiskStateMachine` support no
sessions: `NewSession` and `ProposeWithSession` return
`ErrSessionsUnsupportedOnDisk`. Use `Propose` or `SyncPropose` there and make the
operations idempotent. `ProposeWithSession` accepts a `NoOPSession` on no shard
(`ErrInvalidSession`).

`LeaseRead: true` lets the leader answer linearizable reads without a heartbeat
round while its lease holds. It needs `CheckQuorum` (always on) and clocks
whose rates differ by no more than `MaxClockDrift` (default 1%). Configure `ElectionRTT`, `RTTMillisecond` and
`LeaseRead` alike on every replica for lease reads to be fast: a follower that
promises a shorter vote window backs no lease, which is still safe, and reads
take the heartbeat round while too few followers back one. After a restart, a
replica of a lease-read shard does not vote or campaign for one election
timeout, so restarting the whole shard delays its first election by about that
long.

## Configure

Full field tables with defaults are in [api.md](api.md#configuration). The
decisions most deployments need to make:

| Setting | Default | Decide |
|---|---|---|
| `RTTMillisecond` | 200 | your network's round trip, but keep the election timeout (`ElectionRTT` × `RTTMillisecond`) at 100 ms or more on a small or loaded host |
| `ElectionRTT` / `HeartbeatRTT` | 10 / 1 | election timeout and heartbeat in RTT multiples; `ElectionRTT` must be at least 5 and at least twice `HeartbeatRTT` |
| `MaxTotalInMemLogSize` | 0 (off) | host-wide limit in bytes on the log the host holds: unapplied entries plus the entries the log store keeps. Set it, or one client can grow memory until the process dies. Reaching it refuses proposals with `ErrSystemBusy`; membership changes still pass |
| `MaxInMemLogSize` | 0 (off) | per-shard limit in bytes, counted the same way; reaching it refuses proposals with `*BusyError`. A limit below 32 MiB (two frames) is logged once at start. See [Log memory limits](#log-memory-limits) |
| `MaxWALDiskSize` | 0 (off) | in bytes, the used space allowed on the whole filesystem that holds the WAL; set it, or the WAL can fill the volume. See [Manage disk](#manage-disk) |
| `KeyRotationInterval` | 0 (off) | 24h is a reasonable production value with a barrier; the minimum is 1s. Set `MaxRetainedEpochs` with it: at 0 a rotation purges no old key, and only a saved snapshot does ([Purge old DEKs](../seal-barrier/user.md#purge-old-deks)) |
| `SnapshotEntries` | 100000 | entries between snapshots. Zero means the default; `config.SnapshotsDisabled` turns off this trigger only: `SnapshotLogBytes` (default half of `MaxInMemLogSize` when set) and `MaxTotalInMemLogSize` still trigger snapshots; manual only needs `SnapshotLogBytes = config.NoLimit` as well. Must exceed `CompactionOverhead` |
| `SessionExpiryEntries` | 100000 | idle-session expiry, in applied entries. `config.SessionExpiryDisabled` turns it off |
| `MaxTotalSessions` / `MaxSessionsPerOwner` | 16384 / 128 | session caps. Fixed when the shard is created |
| `NoSyncWAL` | false | tests only: `NewHost` refuses it outside a `go test` binary with `config.ErrNoSyncWALOutsideTest` |

The election timeout must exceed, with margin, the worst scheduling or GC
pause the host can see. With `RTTMillisecond` 1 and the default `ElectionRTT`
of 10, a 10 ms timeout, a loaded 2-CPU host was measured scheduling campaigns
10 to 30 ms apart: leaders lost quorum within milliseconds, the term climbed
into the hundreds in 30 s, and nothing committed. On a small or loaded host
(few CPUs, CPU-bound neighbours, containers with CPU quotas) keep the election
timeout at 100 ms or more. With the default `ElectionRTT`, that means
`RTTMillisecond` 10 or more, even on a LAN whose real round trip is 1 ms. A
low `RTTMillisecond` pays off only on a host with idle CPUs.

Witness policy and the four session settings (`SessionExpiryEntries`,
`MaxTotalSessions`, `MaxResponsesPerSession` and `MaxSessionsPerOwner`) are
committed into the shard when it is bootstrapped and then live in the shard
itself; read what a shard is actually using with `ShardMembership`. Witness
policy can be changed with `SyncRequestUpdateWitnessPolicy`. The session
settings cannot be changed after creation, so size `MaxTotalSessions` up front,
and every replica's `Config` must carry the shard's committed values. A
restarting replica whose session settings disagree is refused: `StartShard`
returns `ErrSessionPolicyMismatch`, wrapped with the first disagreeing
setting's name and both values. A joining replica learns the policy from the
log or an installed snapshot, so a mismatch there fails the shard with
`ErrSessionPolicyMismatch` (`ShardFailedInfo.Err`, through `OnShardFailed`).
To recover, set the node's `Config` back to the shard's committed values and
start the shard again. A shard bootstrapped before the policy was recorded has
none to compare against, and each replica applies its own `Config`.

`MaxResponsesPerSession` limits cached responses per session, not the number of
sessions.

### Log memory limits

A limit counts what is held, not only what is unapplied, so a shard whose log
store cannot compact is refused before memory grows. What is never refused:
replication, votes, snapshots and membership changes, so an operator can still
remove a dead replica from a full shard. The memory is freed by a snapshot,
which a shard requests when its stored log passes `SnapshotLogBytes` (default
half of `MaxInMemLogSize`); with that trigger off (`config.NoLimit`), a shard
that fills before `SnapshotEntries` more entries apply, or whose snapshots are
disabled, can stay full until `RequestSnapshot`. A shard that holds nothing
always takes one entry, however large.

One rule decides when a shard with a `MaxInMemLogSize` is full: it refuses
proposals once it holds more than the limit, and takes them again when it holds
less than 70 percent of it, the release level. The leader applies the rule to
its own log and to the size each follower reports, so one follower that cannot
compact makes the whole shard refuse. A follower reports once per election
timeout, and the leader forgets a report after two election timeouts without a
new one. In a quiesced shard only a follower that went above the limit reports:
it goes on until it holds less than the release level, sends that report twice
in case one is lost, and is then silent. These reports do not wake the shard.

`*BusyError` can still come for a short time after the size fell below
70 percent. The leader learns a follower's new size from its next report, which
is due within one election timeout, and if the reports are lost it waits until
the old one expires. A shard that has just begun to refuse also goes on for at
least ten ticks (`RTTMillisecond` each), unless nothing is held any more. Back
off and retry.

A follower forwards a proposal to the leader, and the leader checks it against
its own limits too. When the leader refuses it, the caller's `Propose` on the
follower ends at its deadline (`ErrTimeout`, which also matches
`context.DeadlineExceeded`), and the leader tells the
follower: if the follower's shard has a `MaxInMemLogSize`, its next proposals
are refused at once with `*BusyError` until two election timeouts pass without
a refusal. A follower without a shard limit is not told; each of its forwarded
proposals ends at its deadline.

### Tuning

| Environment | `RTTMillisecond` | `ElectionRTT` | Heartbeat | Election timeout |
|---|---|---|---|---|
| LAN, hosts with idle CPUs | 1 to 5 | 10 | 1 to 5 ms | 10 to 50 ms |
| LAN, small or loaded hosts | 10 or more | 10 | 10 ms or more | 100 ms or more |
| WAN, one region | 50 to 100 | 10 | 50 to 100 ms | 0.5 to 1 s |
| WAN, cross-region | 200 | 10 | 200 ms | 2 s |

- Raise `ElectionRTT` if GC pauses or disk stalls cause spurious elections.
- Raise `CommitCBufferSize` for write-heavy loads where commit lags the step
  tier.
- `NumWorkers` (default: CPU count) sets workers per pipeline tier;
  `MaxApplyWorkers` caps the state machine updates each apply worker runs at
  once, so the host runs at most `NumWorkers * MaxApplyWorkers`.
- `Quiesce: true` stops idle shards ticking until traffic returns, which saves
  CPU on hosts with many idle shards.
- `EntryCompressionType` / `SnapshotCompressionType` = `config.Snappy` trade a
  little CPU for bandwidth and disk.
- `ZeroCopyEntryCmd: true` saves a copy per entry, but your state machine must
  copy `Cmd` to keep it after `Update` returns.
- `CompactionOverhead` (5000) is how many entries stay after compaction for slow
  followers; raise it if followers often need full snapshots.
- Transport limits (`MaxSnapshotReceiveRate`, `MaxConcurrentSnapshotReceives`,
  connection limits) are covered in
  [quic-transport](../quic-transport/user.md). `MaxSnapshotReceiveRate` paces
  each inbound snapshot transfer on its own stream by sleeping after each
  chunk, and one sleep is capped at 5 s, so at a rate too low to take one chunk
  in 5 s the transfer runs faster than the rate set. The rate also sizes the
  transfer's deadline: 16 times the time the declared chunks, each taken at the
  largest chunk size, need at that rate, plus a grace period, kept between
  5 minutes and 1 hour.

## Encrypt at rest

Build a barrier, initialize it on first boot (or load its sealed root key and
unseal it on later boots), and pass it with `WithBarrier`. The setup, how to
persist the sealed key, and key custody options are in
[seal-barrier](../seal-barrier/user.md).

```go
host, err := quicraft.NewHost(cfg, quicraft.WithBarrier(barrier))
```

- **Rotation.** `KeyRotationInterval` rotates the `WithBarrier` barrier on a
  schedule, and per-shard barriers are yours to rotate; the barrier also
  rotates on its own when a key nears its AEAD usage budget.
- **Purging old keys.** Purging the key that decrypts a snapshot still on disk
  makes that snapshot unreadable for good, and nothing notices until a recovery
  tries. The purge floor is computed from the snapshot directories, which is one
  reason an import refuses to guess where a snapshot belongs.
- **Emergency seal.** `host.EmergencySeal()` seals the `WithBarrier` barrier at
  once, without draining (`ErrBarrierNotInit` if there is none). It does not seal
  per-shard barriers: seal those through their own objects.
  After the seal, client calls are refused with
  `ErrBarrierSealed`. A snapshot that needs the key fails with
  `ErrSnapshotBarrierSealed` or `ErrBarrierSealed`, which do not match each
  other: a save that had not started writing, or an import, gives the first.
  Replicated log writes wait (next items). The `Host` has no
  unseal call. Recovery goes through the barrier object you passed in, using its
  strategy and credentials, so keep those reachable by your incident tooling, or
  the seal lasts until a restart.
- **While a barrier is sealed.** A shard whose barrier is sealed (its own
  barrier from `WithShardBarriers`, else the host-wide one) refuses client work
  up front with `ErrBarrierSealed`: `Propose`, `SyncPropose`,
  `ProposeWithSession`, session create, register and close, membership changes,
  `ReadIndex`, `SyncRead`, `StaleRead`, `StaleReadBuf`, `FollowerRead`,
  `QueryLocalNode`, `RequestSnapshot` and `ExecuteOnLeader`. Local reads are
  refused too, because sealing withdraws access to the shard's data. The refusal
  is returned, not logged, so it does not flood the log. Shards under other,
  unsealed barriers keep serving. Once the barrier is unsealed the same calls
  work again.
- **Replicated writes while sealed.** The refusal covers client calls only.
  Raft keeps running: a follower still persists the entries its leader sends,
  and a leader still persists proposals other replicas forward to it. If such a
  write reaches the log while the barrier is sealed, the barrier refuses it and
  the commit worker holds the shard instead of failing it: the write waits,
  leaving the log as it was before the batch, and is retried when the shard's
  barrier is unsealed. The shard then carries on by itself; `OnShardFailed`
  does not fire and nothing needs a restart. Only the sealed refusal is held:
  a write that also hits a disk fault (a failed fsync, a poisoned log, a
  rollback that did not complete) still fails the shard. A snapshot recovery
  that needs the sealed key waits the same way and runs after the unseal, with
  one log line and no `OnSnapshotRejected`. A recovery refused for any other
  reason, also while the barrier is sealed, is reported and still fails the
  shard at the fifth attempt.
- **Planned seal.** To seal a running shard with no log, apply or snapshot work
  in flight, call `host.PauseShard(ctx, shardID)`, seal the barrier once it
  returns, unseal it, then call `host.ResumeShard(ctx, shardID)`. If other shards
  use the same barrier, as with `WithBarrier`, pause every one of them before you
  seal and resume each after you unseal. A paused
  replica refuses client calls with `ErrShardPaused` (`Temporary`), hands off
  leadership if it is the leader, and neither votes nor replicates; after
  `ResumeShard` it rejoins as a follower and applies what was committed
  meanwhile. A pause is not persisted: a restarted replica starts unpaused.
- **Per-tenant keys.** `WithShardBarriers` gives each shard its own barrier. The
  default WAL is still encrypted under the host-wide barrier, so for per-tenant
  log keys you need a LogDB that supports them, such as a multiplexing LogDB
  that reports `logdb.AtRestHostRouted`. That works with `WithBarrier` (even
  a plaintext-mode barrier, one initialized with the `None` strategy) and with `WithoutEncryption`; either way each
  tenant shard is checked against the LogDB at `StartShard`.

## Monitor

### Metrics

```go
collector := quicraft.NewPrometheusMetricsCollector()
host, err := quicraft.NewHost(cfg, quicraft.WithMetrics(collector), quicraft.WithoutEncryption())
if err != nil {
    return err
}
http.Handle("/metrics", promhttp.HandlerFor(collector.Registry, promhttp.HandlerOpts{}))
```

Metrics are on a dedicated registry under the `quicraft` namespace. The full
list is in [api.md](api.md#metrics).

#### Metrics cardinality

By default most metrics aggregate to host level. A histogram costs one series
per bucket plus two, so per-shard labels multiply quickly:

| Mode | Series per active shard | 10,000 shards |
|---|---:|---:|
| default (`PerShardMetrics: false`) | 2 | about 20,000 |
| `PerShardMetrics: true` | 116 | about 1,160,000 |

Each distinct `reason` a drop or security counter records for a shard adds one
more, at most 25. A million
series from one host can destabilize a shared Prometheus for every
tenant on it. Turn per-shard labels on for small deployments or while chasing one
shard's latency:

```go
collector := quicraft.NewPrometheusMetricsCollectorWithConfig(config.MetricsConfig{
    PerShardMetrics: true,
})
```

The mode is fixed when the collector is built. Turning it off never costs an
alert, because these keep `shard_id` in both modes:

- `quicraft_raft_elections_total`
- `quicraft_raft_proposals_dropped_total`
- `quicraft_transport_messages_dropped_total`
- `quicraft_transport_snapshots_rejected_total`
- `quicraft_security_unauthorized_messages_dropped_total`
- `quicraft_security_unauthorized_snapshots_dropped_total`

Aggregated series keep their names and drop only `shard_id`, so a rule written
as `sum without(shard_id) (...)` works in both modes. The gauge
`quicraft_metrics_per_shard_enabled` (1 or 0) tells a dashboard which mode it is
reading.

`EnablePerMessageMetrics` adds per-message counters labelled by shard, peer and
message type. It is the most expensive option; use it only briefly.

What to alert on:

- any `quicraft_security_*` increase, especially `reason="identity_mismatch"`,
  which means a peer presented the wrong key for the replica it claimed;
- `unknown_member` that does not clear after a membership change: the replica
  missed the change that added the sender. Restart it with
  `Config.MemberIdentities` naming the current leader;
- `quicraft_transport_messages_dropped_total` with `reason` `unsendable` or
  `peer_rejected`, which retries cannot fix (`peer_rejected` usually means
  version skew);
- a rising `quicraft_raft_elections_total`.

### Health

```go
status := host.HealthCheck()
// status.Status is one of:
//   "sealed"     the host-wide barrier is sealed
//   "unhealthy"  no shards
//   "degraded"   a shard is in error
//   "not-ready"  a shard has had no leader for too long
//   "ok"
// Map anything but "ok" to HTTP 503.
```

A shard counts as not ready once it has had no leader for longer than three
election timeouts (3 × `ElectionRTT` × `RTTMillisecond`); `status.NotReadyShards`
lists them. A paused shard does not count. Shards in `lagging`, `recovering` or
`snapshotting` leave the host `"ok"`, so alert on `status.Shards` yourself if you
care about them. A full disk also leaves the host `"ok"` while proposals are
refused, so alert on `status.DiskOK` being false.
`ShardInfo` gives one shard's state,
including its replicas' progress when asked on the leader.
`ExampleHost_HealthCheck` in `pkg/example_multigroup_test.go` runs this call
and prints `Status` and `ShardCount`.

### Events

Set callbacks on `HostConfig.EventListener`; leave the ones you do not need nil:

```go
cfg.EventListener = &config.EventListener{
    OnLeaderUpdated: func(info config.LeaderInfo) { /* ... */ },
    OnShardFailed: func(info config.ShardFailedInfo) {
        logger.Error("shard failed", "shard", info.ShardID, "err", info.Err)
    },
    OnLogDBDiskFull: func(info config.DiskInfo) { /* ... */ },
}
```

Leader, read-readiness, campaign, shard-failure, compaction, snapshot-created
and snapshot-rejected events arrive in order on one goroutine, and a handler may
call back into the host, even `StopShard`, but not `Close`. Move a call that
waits for a later event to another goroutine: `ExecuteOnLeader` waits for the
next leader event while no leader is known, and that event cannot arrive until
the handler returns. Every callback must return quickly. The full list is in
[api.md](api.md#event-listener).

`OnShardFailed` fires once each time a shard's failure latch trips, and the
shard stays offline until it is reloaded. A failed snapshot save does not fire
it: the shard keeps running, the host logs the failure, and
`RequestSnapshot` returns it. No event reports a refused election: to detect a
leaderless shard, watch for the `not-ready` [health](#health) status.

A freshly elected leader cannot serve linearizable reads until it has committed
an entry of its own term, and `ReadIndex` returns `ErrReadIndexNotReady` until
then. Wait for `OnLeaderReady` instead of retrying: it fires on every replica
except a witness (the leader, followers and observers) or one whose configured
witness role disagrees with the membership, once that commit is
known there, and from
then on reads issued on that replica are not refused for that reason. The next
`OnLeaderUpdated` ends it — including the same leader re-elected at a higher
term, which `OnLeaderLost` does not report. `ShardReadReady` gives the same
answer synchronously. The full contract is in
[api.md](api.md#event-listener).

## Run a request on the leader

Some state belongs to whichever replica leads a shard and needs no
replication, such as lease deadlines. `ExecuteOnLeader` sends a request to the
shard's leader for the current term, runs it there, and returns the reply. It
does not go through the Raft log. Register the handler on every replica that
can lead the shard, before or after `StartShard`:

```go
err := host.RegisterLeaderHandler(shardID,
    func(ctx context.Context, term uint64, req []byte) ([]byte, error) {
        return leases.Renew(term, req) // runs only on the leader of term
    })

reply, err := host.ExecuteOnLeader(ctx, shardID, []byte("renew client-7"))
```

`ExampleHost_ExecuteOnLeader` in `pkg/example_multigroup_test.go` registers a
handler and checks that `ExecuteOnLeader` returns its reply. A `ctx` without a
deadline is bounded to five minutes; pass your own deadline for a longer or
shorter wait.

You can call it on any replica. A follower forwards the request over the QUIC
transport, with the same mTLS and sender binding as a forwarded proposal. If
leadership moves while the request is in flight, the answer of the deposed
leader, reply or error, is discarded and the request runs again on the new leader under the new
term. It never runs twice under one term, but it can run once in each of two
terms, so make the handler idempotent across a leader change. If no leader
settles before `ctx` ends, the error matches `ErrNoLeader` or
`ErrLeadershipChanged`, both temporary. The guarantees and the full error list
are in [api.md](api.md#leader-executed-requests).

## Manage disk

Set `MaxWALDiskSize` to the number of bytes the whole filesystem holding the WAL
may use, normally its size. It is not a budget for the WAL alone: a value below
what the volume already uses refuses every proposal. A `NodeHostDir` or `DataDir`
on another filesystem is not watched. Three thresholds apply, each a share of
`MaxWALDiskSize` compared with that filesystem's used space:

- at 85% (sampled every 100 WAL writes) the host fires `OnLogDBDiskWarning`;
- at 90% (sampled every 10 proposals) it refuses proposals and snapshot
  imports with `ErrDiskFull`,
  fires `OnLogDBDiskFull` and reports `DiskOK: false`;
- at 95% (sampled every 100 WAL writes) the WAL refuses writes, and the shard
  that issued the write fails.

Callbacks fire on crossing a threshold, not on every check. Proposals are
accepted again once a sample sees usage below 90%, for example after
compaction or cleanup. [Log storage](../log-storage/user.md) describes when
the 95% limit is reached first.

Snapshots drive log compaction. Every `SnapshotEntries` applied entries a shard
takes a snapshot and drops log entries older than the snapshot minus
`CompactionOverhead`; fully unused WAL segments are then deleted. You can also
snapshot on demand:

```go
index, err := host.SyncRequestSnapshot(ctx, shardID, quicraft.SnapshotOption{})
```

One snapshot per shard runs at a time (`ErrSnapshotInProgress` otherwise). A
snapshot larger than `MaxSnapshotSize` (4 GiB) is discarded with an error. An
import accepts at most 4 GiB of state machine data whatever `MaxSnapshotSize` is
(`*SnapshotTooLargeError`), so do not raise the setting above that for a shard you
restore from exported snapshots.

Never delete WAL files by hand. The WAL directory carries a format marker that is
checked before any segment is read, and a WAL with segments but no marker is
refused.

### Move a replica's data

A replica's records name the directory its snapshots live in, so a copied or
moved directory is refused until the host is told about it. To move a replica's
data to another disk, or a host's `NodeHostDir` to another place, follow the
steps below. They move the snapshot directory only: the replica's log stays in
the host's `WALDir`, which this procedure never moves. A host reopened on a new
`NodeHostDir` is opened with the same `WALDir` as before, and the relocation is
recorded in that log.

1. Stop the replica (or close the host).
2. Copy its directory to the new place: the shard's `Config.DataDir`, or the
   `NodeHostDir` for a shard without one. Make an independent copy, not a
   move or a link, in a place that neither contains the old directory nor
   lies inside it, and keep the original.
3. Call `host.RelocateReplica(shardID, replicaID, newDataDir)` with the
   `DataDir` the replica will start with (`""` for a shard without one). It
   checks the copied snapshot against the original, flushes it, and switches
   the records in one write; it copies and deletes nothing.
4. Start the replica with the new `Config.DataDir`. Delete the original only
   once every replica whose records name it has been relocated, started and
   caught up with its shard. A `NodeHostDir` holds the snapshots of every
   shard without a `DataDir`, and `RelocateReplica` checks each copy against
   its original, so a shared directory deleted after the first replica moves
   leaves the others unable to relocate. If the `WALDir` lies inside the
   original directory, keep it in place: it is still the host's log.

The call returns `Changed: false` when the records already name that place, so
it is safe to make before every start. If it returns an error matching
`quicraft.ErrRelocateStale`, the copy lacks the snapshot the records name or
holds other content: copy again from the original and retry. An error matching
`quicraft.ErrInvalidOperation` that names the recorded snapshot means the
original is gone; restore it before retrying. One saying the host's log holds
no record of the replica means the host was opened on another `WALDir`: reopen
it on the one that holds the replica's records. A start on a moved directory without the call is refused and
reads nothing from either place. A process killed during the call leaves the
replica starting from the old place or the new one, never from a mix.

## Back up and restore

`ExportSnapshot` writes a self-checking artifact of a shard's latest snapshot,
decrypted, so it can be restored under different keys. If export returns an
error, delete what was written: it is incomplete and import will refuse it.

```go
f, err := os.Create("/var/backups/shard-100.snap")
if err != nil {
    return err
}
if err := host.ExportSnapshot(ctx, 100, f); err != nil {
    f.Close()
    os.Remove("/var/backups/shard-100.snap")
    return err
}
if err := f.Close(); err != nil {
    return err
}
```

The shard needs a snapshot to export: a new shard has none until
`SnapshotEntries` entries apply or you call `SyncRequestSnapshot`.
`ExampleHost_ExportSnapshot` in `pkg/example_multigroup_test.go` takes one on
demand and exports it to a file.

To restore a shard whose whole cluster was wiped, run these steps on every
replica. To replace one lost replica of a shard that still has its majority, do
not import: see
[Replace a replica whose storage is lost](#replace-a-replica-whose-storage-is-lost).

1. Keep the artifact outside every directory the restore empties or writes:
   the host's `WALDir` and `NodeHostDir`, and the shard's `Config.DataDir`,
   which can be an external path. Resolve the artifact's path and each of
   those directories with symbolic links followed (`realpath`) and confirm
   the artifact's path is none of them and lies beneath none of them, then
   confirm its contents are the copy you verified (for example by its
   SHA-256 digest) before you empty anything.
2. Give the host the replica's record, unless it already holds one. An import
   into a host that has never run the replica fails with `ErrShardNotFound`. On a fresh or wiped host, call
   `StartShard` as the shard was first started: the same replica ID, members,
   identities and `Config`, above all the same `Config.DataDir`. Do this one
   host at a time, with step 3 before the next host, so that no quorum runs and
   nothing commits before the import.
3. Stop the shard on that host with `StopShard`. A running shard refuses the
   import with `ErrInvalidOperation`.
4. Import the artifact, naming the shard's `Config.DataDir`, or `""` if it has
   none:

   ```go
   err := host.ImportSnapshot(ctx, 100, artifact,
       quicraft.WithImportDataDir("/var/lib/quicraft/data/shard-100"))
   ```

   The option is a check: the replica's record decides where the data goes, and
   a value that contradicts it fails with `ErrImportDataDirMismatch` before
   anything is written. Keep each shard's `DataDir` with your restore procedure.
5. When every replica holds the import, call `StartShard` on each with the same
   `Config`.
6. Confirm: `ShardInfo` shows `LastApplied` reaching the snapshot index and
   `Health` leaving `recovering`.

`ExampleHost_ImportSnapshot` in `pkg/example_snapshot_test.go` runs this
sequence on one host. If an artifact has no identity for a member, pass
`WithImportMemberIdentities`; behind a transport every member needs one.

An import refuses an artifact that is not newer than the shard's current
snapshot, a destination directory that already exists, and an artifact with a
damaged or missing trailer. It refuses a host that holds the shard's data for
more than one replica (`ErrInvalidOperation`): remove the stale replica's data
with `RemoveData` first. Artifacts exported by older builds have no trailer;
export them again. A replica that holds an import made with an earlier build,
started or not, and whose stored term is below the term of the snapshot its
log store records now, is started at that snapshot's term with its vote
cleared, and the start logs one warning naming the old and new term. A replica
that has since recorded a newer snapshot at a lower term is not raised.
When the shard has lost its majority, follow the [quorum-loss
runbook](engineering.md#runbook-recovering-a-shard-that-has-lost-quorum). An
import also refuses a snapshot whose term is at or above `proto.MaxTerm - 2^20`,
so that the replica keeps room to campaign.

If a shard has permanently lost a majority of its voters, follow the
[quorum-loss runbook](engineering.md#runbook-recovering-a-shard-that-has-lost-quorum).
It restores the shard on one replica, under a new replica ID as the only
member, and adds the others back one at a time; it can lose acknowledged
writes, so read it in full first. An import with a new member list naming more
than the importing replica, or on a replica whose log goes past the snapshot,
is refused with `ErrImportMembershipUnsafe`; 1.0.0-rc.2 does not refuse it.
Exactly one host restores: before trying again on another host, stop
the fresh replica this restore created on the first and remove that replica's
data (`SyncRemoveData`), including an on-disk state machine's own files
([Remove a replica for good](#remove-a-replica-for-good)). Never remove a
survivor's data.

## Upgrade

1. Choose the route in
   [Compatibility and upgrades](../compatibility/user.md#upgrade-path). It
   depends on the release that wrote the data directories: carry over (from
   v1.0.0-rc.2 or later to the release right after it), step through each
   skipped release, or wipe and restore.
2. Take a backup and prove that it restores. The wipe-and-restore route requires
   it; on the others it is your restore point.
3. On a carry-over boundary you can upgrade one node at a time: `Close` the host,
   replace the binary, start it with the same configuration, and wait until,
   for each of its shards, `ShardReadReady` on it reports ready (a witness never
   does), and `ShardInfo` on the shard's leader lists the replica in `Replicas`
   as `Active` with a `Match` close to the leader's `LastApplied`. The restarted
   node's own `HealthCheck` and `ShardInfo` are not enough: they cannot see how
   far behind the leader it is. On every other route stop the whole cluster first.
4. Finish the rollout. When every member of a shard runs a release with a new
   wire version, the leader commits the switch by itself, and
   `Membership.WireVersion` shows it. After that a node on the older release
   cannot rejoin the shard. `host.WireWindow()` returns the versions a host
   accepts.

## Relocate a host

- **New address, same storage.** Issue a certificate for the new host name on the
  same key, so the identity does not change, then restart the host with the new
  `RaftAddress` and `ListenAddress`. `NewHost` logs the change and continues. An
  observer or witness also needs a config change to be found again
  ([Join a new replica](#join-a-new-replica)).
- **New storage.** Add a new replica on the new host, wait for it to catch up,
  then remove the old one
  ([Remove a replica for good](#remove-a-replica-for-good)).
- **New directory, same host.** Follow
  [Move a replica's data](#move-a-replicas-data). `StartShard` refuses a changed
  `Config.DataDir` that `RelocateReplica` has not recorded.

## Shut down

```go
if err := host.Close(); err != nil {
    logger.Error("shutdown incomplete", "error", err)
}
```

`Close` refuses new work with `ErrClosed`, hands off the leadership of the
shards this host leads, and waits for in-flight work. Hand-off and wait share
`ShutdownTimeout` (30 s); if it runs out, `Close` still completes and its error
matches `ErrShutdownTimeout`. It then stops everything, closes the log, seals the
host-wide and per-shard barriers and releases the directory locks. A non-nil
error means something did not finish cleanly, possibly lost writes for an on-disk
state machine; do not ignore it.

Calling `Drain()` first is optional and cannot be undone. A draining host refuses
new proposals and `ReadIndex` with `ErrDraining`, and `StartShard` with
`ErrClosed`, until you call `Close`.

`Close` also waits for any state machine `Update` that is running, with no time
limit, so a state machine that blocks in `Update` blocks shutdown.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `NewHost` returns `ErrAtRestEncryptionUnspecified` | pass `WithBarrier` or `WithoutEncryption()` |
| `NewHost` returns `ErrAtRestEncryptionConflict` | `WithBarrier` and `WithoutEncryption()` were both passed; keep one |
| `NewHost` returns `ErrDirLocked` | another host, in this process or another, is using the directory |
| `NewHost` returns `config.ErrNoSyncWALOutsideTest` | remove `NoSyncWAL` |
| `NewHost` returns `ErrBarrierPlaintextLogDB` or `ErrShardBarriersPlaintextWAL` | your custom LogDB would store the log unencrypted; use the default WAL or an encrypting LogDB. A `host_routed` LogDB needs `WithoutEncryption`, or `WithBarrier` with the barrier its host-wide route writes through |
| `StartShard` returns `ErrShardBarrierLogDBMismatch` | the LogDB holds this shard under a different barrier than your resolver returned; return the same pointer the LogDB was given |
| `StartShard` returns `ErrBarrierSealed` | the shard's resolved barrier is sealed; unseal it before starting the shard |
| `Propose`, a read or another client call returns `ErrBarrierSealed` | the shard's barrier is sealed; unseal it and retry |
| A shard stops making progress while its barrier is sealed | a replicated write reached the log while sealed and is held; unseal the barrier and the shard resumes by itself |
| `StartShard` returns `ErrSessionPolicyMismatch` | this node's session settings differ from the shard's committed policy (the error names the setting and both values); set the `Config` back to the committed values |
| `NewHost` returns `config.ErrMTLSConfigRequired` | the transport needs `MTLSConfig` with `CACert`, and `Cert` and `Key` (or `Certificate` for a hardware key) |
| `ImportSnapshot` returns `ErrShardNotFound` | this host has no record of the replica; start and stop it once first ([Back up and restore](#back-up-and-restore)). If `RemoveData` retired the replica here, use a new replica ID |
| `HealthCheck` reports `not-ready` | the shards in `NotReadyShards` have no leader: check that a majority is running and that messages are not being dropped |
| `StartShard` or a membership add returns `ErrSharedPeerCertificate` | a node's certificate also covers another member's host; issue one certificate per node |
| `StartShard` returns `*InvalidMemberError` about identities | `MemberIdentities` is missing a member, binds one identity twice, names no other replica on a join, or contradicts the shard's recorded identities |
| a membership add returns `ErrMemberIdentityRequired` | use the `...WithIdentity` form |
| an add returns `ErrRemovedMemberIdentity` | that key was removed from the shard; issue a new key |
| an add returns `ErrDuplicateMemberAddress` or `ErrDuplicateMemberIdentity` | another active member already holds that address or key; remove it first, or use a different one |
| `StartShard` fails with "was started with DataDir ..., refusing DataDir ..." | the replica's records place its data under another `Config.DataDir`; restart with the recorded one the error names, or, if you moved the data, call `RelocateReplica` first ([Move a replica's data](#move-a-replicas-data)) |
| `StartShard` returns `*SnapshotOutsideDataDirError` | the replica's snapshot is recorded in another directory than its `DataDir` or `NodeHostDir` selects, usually after a move; call `RelocateReplica` ([Move a replica's data](#move-a-replicas-data)) |
| `StartShard` returns `*ReplicaRetiredError` | `RemoveData` retired the ID; use a new replica ID |
| `StartShard` returns `ErrImportInProgress` or `ErrShardNotReady` | an import, a `RemoveData`, another start or a stop of the shard is running; retry |
| `NewHost` fails opening the WAL with `waldb.ErrUnknownPayloadType` | usually an encrypted WAL opened without its barrier; otherwise data from an incompatible build: after an upgrade across a wipe boundary, wipe and restore the whole cluster ([Compatibility and upgrades](../compatibility/user.md#upgrade-path)); on a single node, replace the replica under a new replica ID ([Replace a replica whose storage is lost](#replace-a-replica-whose-storage-is-lost)) |
| new replica never catches up, `unknown_member` drops on it | its `MemberIdentities` anchor does not name the replica sending to it; name the leader |
| `ErrSystemBusy` or `*BusyError` from `Propose` | memory limits reached; back off and retry |
| `ErrDropped` from `Propose` | the shard's proposal queue is full; back off and retry |
| `ErrDiskFull` | usage of the WAL's filesystem reached 90% of `MaxWALDiskSize` (the WAL itself refuses writes at 95%); free space or raise the limit |
| `ErrShardFailed` | the state machine returned an error or panicked, or a log write failed (disk fault, or the 95% disk limit); read the cause in `OnShardFailed`. The shard is offline until restarted or recovered from a snapshot |
| `Close` does not return | a state machine `Update` or `Close` is blocked, or the reader given to `ImportSnapshot` is blocked in `Read` |
| `ShardHealth` JSON fails to decode | an unknown value is rejected, not read as `healthy` |

## FIPS builds

Build with `GOFIPS140` for FIPS 140-3 mode, and add `-tags fips` to compile the
non-approved algorithms out entirely. The boundary covers data at rest and the
QUIC transport; OCSP revocation checking is the one exempt path, and revocation
`Mode: "crl"` avoids it. `make verify-fips` is the check that can actually fail.
Details: [seal-barrier](../seal-barrier/user.md) and
[quic-transport](../quic-transport/user.md).

## Cross-references

- [API reference](api.md): every type, method, option and error
- [Lifecycle](engineering.md): startup, recovery, shutdown, quorum-loss runbook
- [Architecture](architecture.md): how a host, shards and the transport fit
- [Compatibility and upgrades](../compatibility/architecture.md)
- [QUIC transport usage](../quic-transport/user.md): certificates, identities,
  revocation, limits
- [Seal and barrier usage](../seal-barrier/user.md): keys, rotation, purging
- [Client sessions](../client-sessions/user.md)
- [Snapshots](../snapshots/user.md)
