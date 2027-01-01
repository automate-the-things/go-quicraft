# Membership changes: API

> **Status: NORMATIVE** · Scope: go-quicraft membership · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.
> Go blocks are excerpts: declarations quoted from the package, and fragments
> that compile against the public API once `host`, `ctx`, `shardID` and the
> other variables they name are in scope.

## Transport coverage

go-quicraft is a library. The Go API is the API.

| Transport | This feature |
|---|---|
| Embedded (Go call) | the `Host` methods below |
| QUIC | a committed `proto.ConfigChange` replicates like any other entry, and `proto.Membership` travels inside snapshots. There is no membership RPC. |
| Unix socket / REST / gRPC / MCP | n/a: this repository serves none of them |


## Go API

Import: `github.com/jeremyhahn/go-quicraft/pkg` (package `quicraft`).

Every change below is proposed to the shard's current leader and takes a
`configChangeIndex`: pass `Membership.ConfigChangeID` read immediately before
the call. A non-zero value that does not match the shard's current
configuration is refused with `*StaleConfigChangeError`; 0 skips the check,
unless an add passes `WithBoundConfigChangeIndex()`. The Host makes the check
when it takes the request, and the leader repeats it right before the change
enters the log. `Sync*` forms block until the change commits. A context without a deadline is
bounded by the host's 5-minute pending-request backstop, and by one hour for an
`AddNode`.

### Capability: add a voting member

```go
type ConfigChangeOption func(*configChangeOptions)
func WithBoundConfigChangeIndex() ConfigChangeOption // check configChangeIndex even when it is 0

func (h *Host) RequestAddNode(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) RequestAddNodeWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) SyncRequestAddNode(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) error
func (h *Host) SyncRequestAddNodeWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) error
```

| | |
|---|---|
| Request | the shard, the new replica ID, its advertised address, its node identity, and the `configChangeIndex` |
| Response | a `*RequestState`, or only an error from the `Sync` form |
| Errors | see [Errors](#errors); before validation also `ErrCanceled` / `ErrTimeout` (a context already done: nothing is submitted), `ErrClosed`, `ErrDraining`, `ErrShardNotFound` (the shard is not running on this host), `ErrShardPaused`, `ErrBarrierSealed`, `*NotLeaderError`, `ErrSystemBusy` (global rate limiter, or a full proposal queue), `ErrShardNotReady`, `ErrShardFailed` (the shard halted) |
| Permission | none in this library; the caller must be talking to the leader |

`identity` is the SPKI pin the transport derives from the peer's mTLS leaf,
`"spki:" + hex(sha256(leaf.RawSubjectPublicKeyInfo))`, which the node reports
from `Host.NodeIdentity()`. It is required on a host with a transport: the
identity-less forms, or an empty `identity`, return `ErrMemberIdentityRequired`
unless the configuration already holds an identity for the replica (a role
change such as promotion). The identity-less forms exist for transportless
hosts.

The new replica must be running, started with `join = true`. The leader adds it
as an observer, sends it the log in ten rounds and then promotes it to a voter
(Raft thesis 4.2.1). Each round ends when the replica has stored what was in the
leader's log when the round began; the promotion needs a last round shorter than
an election timeout. The call completes when the promotion has committed, and
`ctx` bounds all of it, also after `RequestAddNode` has returned. `AddNode` on
an existing observer goes on from there and promotes it in place.

The `configChangeIndex` guards the first change of the call. For a replica that
is no member that is the add of the observer, and the promotion follows whatever
has committed since. For an existing observer it is the promotion: a change that
commits during the catch-up ends the call with `*StaleConfigChangeError`, and
the replica stays an observer.

An observer is promoted under the identity it joined with. An `identity` that
differs is refused with `ErrNodeAlreadyExists`; an empty one keeps the committed
identity. A server with another key is another member: remove the observer and add
the server under a new replica ID.

The leader gives up with `*CatchUpError` when the replica stores
nothing for an election timeout and no snapshot is on its way to it
(`NoProgress` true), or when the last round takes an election timeout or longer.
The replica then stays an observer, as it does when `ctx` ends or the leader
changes before the promotion is in the log. Call again to go on, or remove it.

A shard that has had no config change reports `ConfigChangeID` 0. Pass
`WithBoundConfigChangeIndex()` with every add, so that the first one is guarded
like the rest. Removals and witness-policy changes take no option: with an
index of 0 they are not guarded.

### Capability: add an observer or a witness

```go
func (h *Host) RequestAddObserver(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) RequestAddObserverWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) SyncRequestAddObserver(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) error
func (h *Host) SyncRequestAddObserverWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) error

func (h *Host) RequestAddWitness(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) RequestAddWitnessWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) SyncRequestAddWitness(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) error
func (h *Host) SyncRequestAddWitnessWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) error
```

| Role | Votes | Stores log | Serves reads | Proposes |
|---|---|---|---|---|
| observer | no | yes | yes | yes |
| witness | yes | no | no (`ErrInvalidOperation`) | no (`ErrInvalidOperation`) |

The identity rules are the same as for `AddNode`. The voting set
(`voters + witnesses + self`) is capped at 64 (`ErrTooManyVotingMembers`).

The leader reports the new member's catch-up through `Host.ShardInfo`:
`ShardInfo.Replicas` holds a `ReplicaProgress` for every remote member it
tracks, observers and witnesses included, and `ReplicaProgress.Role` is one of
`ReplicaRoleVoter`, `ReplicaRoleObserver` or `ReplicaRoleWitness`. An embedder
replacing a replica by learner-then-promote can watch the observer's `Match`
reach the leader's index before the promoting `AddNode`. `Replicas` is empty on
a follower, on a paused replica, on a failed one, on one held on a log write the
sealed barrier refused, and for the first call on a shard; the full type is in
[`../multi-group-host/api.md`](../multi-group-host/api.md#replicaprogress).
`Host.DiagRemotes` renders the same state as text with a `role=` field.

### Capability: remove a replica

```go
func (h *Host) RequestRemoveNode(ctx context.Context, shardID, replicaID uint64, configChangeIndex uint64) (*RequestState, error)
func (h *Host) SyncRequestRemoveNode(ctx context.Context, shardID, replicaID uint64, configChangeIndex uint64) error
```

Removal is a consensus operation. Once it commits, the removed replica's
messages, and any connection presenting its committed identity, are refused for
that shard.

### Capability: change the witness policy

```go
func (h *Host) RequestUpdateWitnessPolicy(ctx context.Context, shardID uint64, policy config.WitnessConfig, configChangeIndex uint64) (*RequestState, error)
func (h *Host) SyncRequestUpdateWitnessPolicy(ctx context.Context, shardID uint64, policy config.WitnessConfig, configChangeIndex uint64) error

type config.WitnessConfig struct {
    MaxWitnesses               int   // 0 = no cap; negative is refused with *HostInitError
    RequireFullReplicaMajority *bool // nil = true
}
```

Proposes a `ConfigChange` of type `proto.UpdateWitnessPolicy`. The policy is
replicated state; `Config.Witness` is only the bootstrap seed. The new policy
must already hold for the current membership, or the change is refused with
`ErrTooManyWitnesses` or `ErrBreaksFullReplicaMajority`: reshape first, then
tighten.

### Capability: read the current membership

```go
func (h *Host) ShardMembership(shardID uint64) (*Membership, error)
func (h *Host) SyncGetShardMembership(ctx context.Context, shardID uint64) (*Membership, error)
func NewMembership() *Membership
func (m *Membership) ConfigChangeIndex() uint64 // alias for ConfigChangeID

type Membership struct {
    ConfigChangeID    uint64              // log index of the change that produced this
    Nodes             map[uint64]string   // voting members
    Observers         map[uint64]string
    Witnesses         map[uint64]string
    Removed           map[uint64]struct{}
    Identities        map[uint64]string   // committed node identity per replica
    RemovedIdentities map[uint64]string   // banned identities, never evicted

    // replicated witness policy
    MaxWitnesses               uint64
    RequireFullReplicaMajority bool

    // replicated session policy
    SessionExpiryEntries   uint64
    MaxTotalSessions       uint64
    MaxResponsesPerSession uint64
    MaxSessionsPerOwner    uint64

    // the shard's committed wire version, 0 before any switch
    WireVersion uint64
}
```

`ConfigChangeID` is what you pass as the next `configChangeIndex`. The `Sync`
form confirms through consensus; the plain form reads local state, which may be
behind.

### Capability: local, destructive replica operations

```go
func (h *Host) StopReplica(shardID, replicaID uint64) error
func (h *Host) RemoveData(shardID, replicaID uint64) error
func (h *Host) SyncRemoveData(ctx context.Context, shardID, replicaID uint64) error
func (h *Host) HasNodeInfo(shardID, replicaID uint64) bool
```

These do not reach consensus. They act on this node's own copy, and
`RemoveData` deletes it. Remove the replica from the cluster first, then stop
it, then remove its data.

- `RemoveData` on a running replica returns `*ShardNotStoppedError`, and so
  does one called before the stopped state machine's `Close` has returned.
  While the replica is still stopping, or a start holds the shard, it returns
  `ErrShardNotReady`; while an import, a `RelocateReplica` or another
  `RemoveData` does, `ErrImportInProgress`. Wait for the
  stop to finish and call it again.
- `RemoveData` returns an error matching `ErrInvalidOperation`, and changes
  nothing, when the replica's snapshot record lies in another directory than its
  bootstrap record selects.
- A removal that fails part-way has recorded its intent durably. Call
  `RemoveData` again to finish it.
- `RemoveData` retires the replica ID on this host. From then on `StartShard`
  refuses it with `*ReplicaRetiredError` (matches `ErrReplicaRetired`), and
  `ImportSnapshot` finds no data to import into (`ErrShardNotFound`). The
  deleted data held the replica's term, vote and owed lease vote window, and
  Raft never lets a removed replica return under the same ID. Rejoin under a
  new replica ID.
- `StopReplica` returns `*ReplicaNotFoundError` when this host runs a different
  replica of the shard, and `ErrShardNotFound` when it runs none.

### Capability: transfer leadership

```go
func (h *Host) RequestLeaderTransfer(ctx context.Context, shardID, targetReplicaID uint64) error
```

Not a membership change, but the operation you run before removing a leader. It
returns once the request is queued, before leadership has moved: poll
`Host.LeaderID` until it names the target. Naming the current leader is a no-op
that succeeds. A target that is 0, removed, an observer or a witness is refused
with `*InvalidMemberError`, and one the shard does not know with
`*ReplicaNotFoundError`. It also returns `*NotLeaderError`, `ErrShardFailed`
(whatever the target), `ErrShardPaused`, `ErrShardNotReady`, `ErrSystemBusy`, `ErrShardNotFound`, `ErrClosed`, and
`ErrCanceled` or `ErrTimeout` when `ctx` has ended.

### Errors

All are exported from `quicraft` and match with `errors.Is` / `errors.As`.

A failure delivered after the change was handed to Raft (leadership moved,
the caller's own wait ended, the shard stopped or halted while it was pending)
is wrapped in `*MaybeAppliedError`, so `MaybeApplied(err)` is true: the change
may still commit. Re-read the membership with `SyncGetShardMembership` before
proposing again; a retry against a configuration the change already altered is
refused with `*StaleConfigChangeError` when it carries the old
`configChangeIndex`. A refusal from the table below is definite (nothing
entered the log) and is never wrapped, except that an `AddNode` may have added
the replica as an observer before it (`ErrCatchUp` always means that).
`ErrRejected` and `ErrCatchUp` are delivered through the
`*RequestState` rather than returned by the call; `*StaleConfigChangeError` can
arrive either way, because the leader checks the index again.

| Error | Meaning |
|---|---|
| `*StaleConfigChangeError` (`ErrStaleConfigChange`) | the `configChangeIndex` did not match; another change landed first. Re-read `Membership.ConfigChangeID` and retry. An add bound at index 0 that reaches Raft after this replica lost the leadership matches `ErrStaleConfigChange` only, not the type. |
| `ErrRejected` | another config change is still uncommitted, or the leader has not committed an entry of its term yet. Retry once the change commits, or after `OnLeaderReady`. |
| `*CatchUpError` (`ErrCatchUp`) | the leader gave up on the replica an `AddNode` names, which is an observer now. `NoProgress`: it is not running or not reachable; otherwise it is too slow for the load. Not temporary: remove the cause, then call again |
| `ErrTransferInProgress` | a leadership transfer is running. It is temporary; retry. |
| `ErrMemberIdentityRequired` | an add without a node identity on a host with a transport |
| `ErrRemovedMemberIdentity` | the add binds an identity this shard has removed, under any replica ID; see `Membership.RemovedIdentities` |
| `ErrDuplicateMemberAddress` | the add names a new replica at an address another active member holds |
| `ErrDuplicateMemberIdentity` | the add binds an identity another active member holds |
| `ErrSharedPeerCertificate` / `*SharedPeerCertificateError` | this host's own certificate also covers the added replica's host |
| `ErrNodeAlreadyExists` | the add targets an existing member: `AddNode` on a voter or a witness (a witness cannot be promoted), or on an observer that joined with another identity; an observer or witness add on any member |
| `ErrNodeRemoved` | the replica ID was removed from this shard; IDs are never reused |
| `ErrNodeNotFound` | a removal targets a replica that is not a member |
| `ErrRemoveLastFullReplica`, `ErrRemoveLastVoter` | the removal would leave the shard unable to elect |
| `ErrTooManyVotingMembers` | the 64-voting-member cap |
| `ErrTooManyWitnesses` | the replicated `MaxWitnesses` cap |
| `ErrBreaksFullReplicaMajority` | the change violates `RequireFullReplicaMajority` |
| `ErrZeroReplicaID`, `ErrEmptyAddress` | malformed request |
| `ErrReplicaRetired` / `*ReplicaRetiredError` | `StartShard` for a replica ID `RemoveData` retired on this host |
| `*ReplicaNotFoundError` | no such replica of this shard on this host |
| `*ShardNotStoppedError` | a local data operation on a running replica |
| `*EmptyMembersError`, `*SelfNotInMembersError`, `*InvalidMemberError` | `StartShard` was given an unusable founding member map |
| `*NonVotingRoleInMembersError` (`ErrNonVotingRoleInMembers`) | `StartShard`, on a first start, for a replica configured as observer or witness that is also listed in the founding member map |
| `ErrCorruptConfigEntry`, `*BootstrapEntryMissingError` | inside a `*HostInitError` from `StartShard`: a membership record in the replica's own log is unreadable or absent; the shard cannot start |
| `*CorruptConfigEntryError`, or a `*CommitError` that matches `ErrCorruptConfigEntry` | on a running shard, through `OnShardFailed`: a committed membership record is unreadable; the shard has failed |
| `*UnauthorizedMessageError` | an inbound snapshot transfer from a sender not authorized for the shard. Ordinary Raft messages from such a sender are dropped and counted, not returned. |

### Wire types

```go
proto.ConfigChange                 // Type: AddNode | RemoveNode | AddNonVoting |
                                   //       AddWitness | UpdateWitnessPolicy |
                                   //       UpdateWireVersion (proposed by the leader
                                   //       itself, no Host method)
proto.Membership                   // replicated configuration
const proto.EntryInitialMembership uint64 = 4
const proto.MaxNodeIdentityLength = 256
func proto.ConfigChangeTypeName(t uint64) string
```

## Configuration

Per shard, on `config.Config`.

| Field | Default | Note |
|---|---|---|
| `OrderedConfigChange` | `*bool`, nil = true | not consulted outside `pkg/config`. One config change in flight is enforced unconditionally (`ErrRejected`); `BoolPtr(false)` only logs a warning from `Validate`. |
| `IsObserver` / `IsWitness` | false | mutually exclusive. `IsObserver` is an initial hint: the committed membership decides once it names the replica. `IsWitness` is binding. |
| `Witness` | `WitnessConfig{}` | bootstrap seed only |
| `MemberIdentities` | nil | required on a host with a transport: every founder's members (`join=false`), at least one anchor replica (`join=true`). Entries beyond the members map are the operator anchor the receive gate consults for a sender no configuration names. |

`Config.RequireMemberIdentities` is set by the Host from whether it has a
transport; whatever the caller puts there is overwritten.

## Versioning and deprecation

- `proto.Membership` carries a persisted-scoped version byte
  (`membershipFormatVersion` = 1), a separate namespace from
  `proto.WireVersion`. A decoder accepts the current and the previous revision
  (both 1 today) and refuses any other. It is stamped into the WAL,
  snapshot records, exported artifacts, and the `EntryInitialMembership` entry
  at log index 1. See
  [`../wire-protocol/architecture.md`](../wire-protocol/architecture.md).
- The WAL has a third discriminator on the same layout,
  `membershipSectionVersion`.
- Identities are required at admission and there is no address fallback; see
  [`../compatibility/`](../compatibility/architecture.md).
- Nothing here is deprecated.
