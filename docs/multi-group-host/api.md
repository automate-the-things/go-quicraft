# Multi-Group Host — API

> **Status: NORMATIVE** · Scope: go-quicraft `pkg` and `pkg/config` ·
> Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
> Go blocks are excerpts: declarations quoted from the package, and fragments
> that compile against the public API once `host`, `ctx`, `shardID` and the
> other variables they name are in scope.

## Transport coverage

go-quicraft is a library, so the Go API is the whole API.

| Transport | This feature |
|---|---|
| Embedded (Go call) | everything below |
| QUIC | a peer protocol between replicas of one shard, not a client surface: no external caller can issue a request over it. See [quic-transport/api.md](../quic-transport/api.md) |
| Unix socket | n/a: no socket is served |
| REST | n/a: no HTTP handler is exposed |
| gRPC | n/a: no gRPC service is defined |
| MCP | n/a: no MCP tools are registered |

These are not missing capabilities. The library is consumed by implementing its
interfaces and calling the `Host`; exposing a client transport is the embedding
application's job.

## Naming: the `Get` prefix

Getters do not take a `Get` prefix. The exceptions are
`Host.SyncGetShardMembership` and the accessors over `*bool` fields with
defaults: `Config.GetCheckQuorum`, `Config.GetPreVote`,
`Config.GetOrderedConfigChange` and
`WitnessConfig.GetRequireFullReplicaMajority`.

## Packages

Source: `github.com/jeremyhahn/go-quicraft/pkg` (package `quicraft`).

| Package | Import path | Contains |
|---|---|---|
| `quicraft` | `.../pkg` | `Host`, `RequestState`, `Session`, `Membership`, errors, metrics |
| `config` | `.../pkg/config` | `HostConfig`, `Config`, `TransportConfig`, `EventListener` |
| `sm` | `.../pkg/sm` | the three state machine interfaces and their factory helpers |
| `sm/kv` | `.../pkg/sm/kv` | the reference key-value state machines used by the examples |
| `logdb` | `.../pkg/logdb` | the `LogDB` interface behind `WithLogDB`, and its errors; see [log-storage](../log-storage/api.md) |
| `proto` | `.../pkg/proto` | wire types a caller sees: `Entry` (from `QueryRaftLog`), `WireWindow`, config-change type constants |
| `seal` | `.../pkg/seal` | the at-rest encryptor (`seal.Barrier`, alias `EpochBarrier`) behind `WithBarrier` |

Nothing under `pkg/internal/` can be imported. That matters in one place:
several membership validation errors originate there; see
[Membership validation errors](#membership-validation-errors).

The library has no peer discovery, no bootstrap orchestration and no cluster
manager. `Host.StartShard` takes the member set you give it.

## Host

One `Host` per process manages thousands of independent Raft shards.

### Start a host

A complete program: one node, one shard, the in-memory key-value state machine.
`NewHost` creates both directories. `WithoutTransport` limits it to one node;
[Start a shard and propose](#start-a-shard-and-propose) shows a replicated host.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. Create the host. The at-rest encryption choice is mandatory.
	host, err := quicraft.NewHost(config.HostConfig{
		WALDir:        "data/wal",
		NodeHostDir:   "data/host",
		RaftAddress:   "127.0.0.1:63100",
		ListenAddress: "127.0.0.1:63100",
		DeploymentID:  1,
	}, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, host.Close()) }()

	// 2. Start shard 1 as replica 1, its only member.
	members := map[uint64]string{1: "127.0.0.1:63100"}
	shardCfg := config.Config{ShardID: 1, ReplicaID: 1}
	if err := host.StartShard(members, false, kv.NewMemoryCreateFunc(), shardCfg); err != nil {
		return err
	}

	// 3. Wait until the shard has a leader that can serve requests.
	for {
		_, _, ready, err := host.ShardReadReady(1)
		if err != nil && !errors.Is(err, quicraft.ErrShardNotReady) {
			return err
		}
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}

	// 4. Write a key through Raft, then read it back linearizably.
	cmd, err := kv.EncodePut([]byte("hello"), []byte("world"))
	if err != nil {
		return err
	}
	if _, err := host.SyncPropose(ctx, 1, cmd); err != nil {
		return err
	}
	val, err := host.SyncRead(ctx, 1, []byte("hello"))
	if err != nil {
		return err
	}
	fmt.Printf("hello = %s\n", val.([]byte))
	return nil
}
```

### Constructor

```go
func NewHost(cfg config.HostConfig, opts ...HostOption) (*Host, error)

type HostOption func(*hostOptions)
```

Validates the config, creates or loads the host ID, opens the LogDB, and builds
the registry, QUIC transport and engine. The engine workers and then the
transport listener are running before it returns.

| Option | Argument | Description |
|---|---|---|
| `WithLogDB(l)` | `logdb.LogDB` | Custom LogDB. Default: the WAL in `HostConfig.WALDir` |
| `WithMemoryLogDB()` | | In-memory LogDB, for benchmarks, CI and ephemeral nodes |
| `WithBarrier(b)` | `Barrier` | Host-wide at-rest encryption. The barrier must already be initialized and unsealed |
| `WithShardBarriers(fn)` | `func(shardID uint64) Barrier` | Per-shard at-rest encryption; see below |
| `WithoutEncryption()` | | Declares the host-wide route plaintext at rest. Cannot be combined with `WithBarrier`; combines with `WithShardBarriers` |
| `WithMetrics(c)` | `MetricsCollector` | Metrics collection |
| `WithLogger(l)` | `*slog.Logger` | Custom logger. Default: built from `LogConfig` |
| `WithoutTransport()` | | No-op sender; messages are dropped. Single-node testing only |
| `WithPeerVerifier(v)` | `PeerVerifier` | The one peer-verification hook every transport connection runs, in both directions, before any Raft message; see [Peer verification](../quic-transport/api.md#peer-verification). `NewHost` refuses a nil `v` (`ErrNilPeerVerifier`) and the option with `WithoutTransport` (`ErrPeerVerifierWithoutTransport`) |
| `WithPeerAuthenticator(a)` | `PeerAuthenticator` | The hook of the second version of that exchange, with a request and an authenticator from each end; see [`PeerAuthenticator`](../quic-transport/api.md#peerauthenticator). A host takes this or `WithPeerVerifier`: `NewHost` refuses both (`ErrPeerHookConflict`), a nil `a` (`ErrNilPeerAuthenticator`) and the option with `WithoutTransport` (`ErrPeerAuthenticatorWithoutTransport`) |
| `WithMemberAdmission(a)` | `MemberAdmission` | The embedder's checks of what authenticated members send this host. `a.Entry` is asked for each entry another member forwards, a membership change included, after the sender binding; an error, a panic or a `runtime.Goexit` in the check refuses that entry alone (`refused_entry`). `a.Leader` is asked for each message only a candidate or a leader sends, for any message above this replica's term, and for a snapshot before anything of it is stored; a refusal drops it (`refused_leader`), so it raises no term, gets no vote and its sender is not followed. Neither is asked about what the host itself sends. Both run on the receive path from several goroutines, `a.Leader` for each heartbeat too, so they answer from memory and do not wait. **A wrong `a.Leader` can leave a shard without a leader**: it must admit every member that is a voter or is about to be one. Set the same checks on every host of a shard: a follower without `a.Entry` passes the entry on under its own replica ID, and a host without `a.Leader` still votes for the member. See [What a member may forward](../membership-changes/engineering.md#what-a-member-may-forward) and [Which members may lead](../membership-changes/engineering.md#which-members-may-lead) |
| `WithNextWireWindow()` | | Test binaries only. The host advertises the wire window of the next build, so an upgrade can be tested with one binary. `NewHost` refuses it in any other binary (`ErrNextWireWindowOutsideTest`) |

**At-rest encryption is stated, never defaulted.** Every host passes
`WithBarrier`, `WithShardBarriers` or `WithoutEncryption`. `NewHost` returns
`ErrAtRestEncryptionUnspecified` when none is passed and
`ErrAtRestEncryptionConflict` for `WithoutEncryption` with `WithBarrier`. Both
checks run before anything touches the disk. The LogDB checks below run after
the directories are created and locked.

```go
type PeerVerifier interface {
    Prove(ctx context.Context, binding []byte) (proof []byte, err error)
    Verify(ctx context.Context, chain []*x509.Certificate, binding, proof []byte) error
}

const MaxPeerProofSize = 65535 // largest proof, in bytes

type PeerAuthenticator interface {
    Begin(ctx context.Context, conn PeerConnection) (PeerAuthentication, error)
}

type PeerAuthentication interface {
    Request(ctx context.Context) ([]byte, error)
    Authenticate(ctx context.Context, request []byte) ([]byte, error)
    Verify(ctx context.Context, authenticator []byte) error
}

type PeerConnection struct {
    Dialer bool
    TLS    tls.ConnectionState
}

const (
    MaxPeerRequestSize       = 65535  // largest request, in bytes
    MaxPeerAuthenticatorSize = 262144 // largest authenticator, in bytes
)
```

A `PeerVerifier` proves this node to the peer and checks the peer's proof, both
over a 32-byte value exported from the TLS session. `chain` is the peer's
verified certificate chain, leaf first. A proof is never empty and never longer
than `MaxPeerProofSize`. Both calls are bounded by the 5-second dial timeout and
may run concurrently for different connections.

A `PeerAuthenticator` does the same with a request and an answer from each end.
`Begin` gets the connection's role and TLS state and returns the calls of that
one connection, which never overlap. The same timeout bounds all of them
together, and no request or authenticator is empty or longer than its limit.

**`WithShardBarriers`** seals each shard under its own barrier, so one tenant's
key purge can never remove an epoch another tenant's snapshots reference. It is
a per-shard axis, independent of the host-wide one: it combines with
`WithBarrier` (including a plaintext-mode barrier, one initialized with the
`None` strategy, for which `IsPlaintextMode` reports true) and with
`WithoutEncryption`, and a shard with its own
barrier has its snapshots encrypted under it in every posture. A resolver that
returns `nil` for a shard sends it down the host-wide route: the `WithBarrier`
barrier, or the plaintext route `WithoutEncryption` declared. With neither, the
miss fails closed with `ErrShardBarrierUnresolved` rather than writing that
tenant in plaintext. A shard whose resolved barrier is sealed does not start
(`ErrBarrierSealed`). Key rotation for per-shard barriers is the caller's job:
the host's rotation loop rotates only the `WithBarrier` barrier. `Close` seals
every barrier the resolver returned.

| Host-wide posture | Options | Result |
|---|---|---|
| Sealing disabled | `WithoutEncryption` + `WithLogDB(mux)` | accepted; no shard has a barrier, so nothing is encrypted |
| Sealing disabled | `WithoutEncryption` + `WithLogDB(mux)` + `WithShardBarriers` | accepted; barriered shards are encrypted under their own barriers and checked against the LogDB, `nil` shards take the plaintext route |
| None declared | `WithLogDB(mux)` + `WithShardBarriers` | `ErrShardBarriersPlaintextWAL`: the mux's plaintext route was never declared |
| Plaintext-mode host barrier | `WithBarrier(b)` + `WithLogDB(mux)` (with or without `WithShardBarriers`) | accepted when the mux's host-wide route writes through `b` itself, as the default WAL does; `ErrBarrierPlaintextLogDB` otherwise |

`mux` here is a multiplexing LogDB that reports `logdb.AtRestHostRouted`: each
tenant shard in a dedicated WAL under its own barrier, every other shard in one
shared WAL that is the host-wide route.

Barriers are matched by pointer identity (`logdb.SameBarrier`), never with `==`, because a `Barrier`'s
dynamic value need not be comparable. Two shards share a barrier when the
resolver returns the same pointer for both; `Close` seals it once. A barrier that
is not a pointer is distinct for every shard that resolves to it: `Close` seals
it per shard (an already-sealed result is not an error), the snapshot pool
declines the per-barrier DEK purges it cannot prove safe, and a per-barrier
LogDB reports that it does not own it, so `StartShard` refuses it with
`ErrShardBarrierLogDBMismatch` wherever the per-shard check runs (see below).
Return pointers.

A stated encryption choice must cover the log, so the LogDB is checked too:

| Error | Condition |
|---|---|
| `ErrBarrierPlaintextLogDB` | `WithBarrier` with a caller-supplied LogDB that reports neither `logdb.AtRestBarrierEncrypted` nor `logdb.AtRestNonDurable`, nor `logdb.AtRestHostRouted` with its host-wide route written through the `WithBarrier` barrier itself (by identity). The host-wide barrier is wired only into the default WAL, so every proposed command would be written in plaintext |
| `ErrShardBarriersPlaintextWAL` | `WithShardBarriers` with no `WithBarrier`, over a LogDB that reports neither of the first two values, nor `logdb.AtRestHostRouted` under `WithoutEncryption`. Snapshots would be encrypted while barriered shards' log entries stayed plaintext. The default WAL and a plain `waldb.Open(dir)` are refused under `WithoutEncryption` too |
| `ErrShardBarrierLogDBMismatch` | (at `StartShard`) the LogDB stores this shard's records under a different barrier than the resolver returned. Checked for every `AtRestHostRouted` LogDB, and for an `AtRestBarrierEncrypted` one when there is no `WithBarrier` |

Supplying `WithLogDB` does not by itself satisfy these: an unencrypted
`waldb.Open(dir)` is exactly the state they refuse. For genuine per-shard WAL
keys the LogDB must implement `logdb.PerBarrierEpochAwareLogDB`. A `waldb`
opened under a plaintext-mode barrier reports `AtRestHostRouted`, so it is
accepted under `WithBarrier` with that same barrier, as the default WAL is, and
refused under any other.

**Errors:** the option and encryption errors above; a `pkg/config` validation
error (see [Validation errors](#validation-errors)); otherwise `*HostInitError`
wrapping the cause, with `Field` naming the component: `NodeHostDir`, `WALDir`,
`host_identity`, `logdb`, `host_id`, `transport` or `transport_start`. Two
causes to match (`ErrHostIdentityMismatch` comes back without the
`*HostInitError`):

| Cause | Condition |
|---|---|
| `ErrDirLocked` | another live host holds `NodeHostDir` or `WALDir` |
| `ErrHostIdentityMismatch` | `NodeHostDir` records a different `DeploymentID`. Configure the recorded one, or use a fresh `NodeHostDir` and `WALDir` and re-sync from peers |

### Shard lifecycle

#### StartShard

```go
func (h *Host) StartShard(members map[uint64]string, join bool, create sm.CreateFunc, cfg config.Config) error
```

Starts a Raft shard on this host. `members` maps replica ID to address. `join`
is true when this replica joins a shard that already exists; its configuration
then arrives by replication. `create` is the state machine factory.
`cfg.ShardID` and `cfg.ReplicaID` must both be non-zero.

On a first start the member set is committed as an `EntryInitialMembership`
entry at log index 1, so membership is a function of the log from the first
entry. Every founder (`join=false`) must therefore be given an identical
`members` map, `cfg.Witness`, `cfg.MemberIdentities` and session policy:
founders that disagree produce different index-1 entries, and Log Matching never
reconciles them.

On a restart the membership comes from the recovered snapshot or the committed
log, and address routing is exactly that membership. `members` does not change
either one. With `join=false` it must still be non-empty and name this replica.

On a host with a transport, `cfg.MemberIdentities` is required: a founder must
name the identity of every member of `members`, a joiner must name at least one
other replica as its anchor, and no identity may be bound to two replicas. On a
first start, when `members` is not empty, every member in it must have an
identity in `cfg.MemberIdentities`, with `join=true` too; otherwise the start
fails with `*InvalidMemberError`. See
[Config changes with node identity](#config-changes-with-node-identity).

**Errors:**

| Error | Condition |
|---|---|
| `ErrClosed` | Host is closed or draining, or closed while the start ran, or `StopShard` stopped the shard during the start |
| `ErrInvalidConfig` | `ShardID == 0`, `ReplicaID == 0`, or `create` is nil |
| a `pkg/config` validation error | `cfg.Validate()` or `cfg.ValidateElectionTimeout` failed; see [Validation errors](#validation-errors) |
| `ErrShardAlreadyExists` | Shard already running on this host |
| `ErrShardNotReady` | A concurrent `StartShard` of the same shard is still in progress, or a stop of the shard is still closing its state machine (transient) |
| `ErrImportInProgress` | An `ImportSnapshot`, a `RemoveData` or a `RelocateReplica` of this shard is running (transient) |
| `*ReplicaRetiredError` | `RemoveData` retired this replica ID on this host. Rejoin under a new ID |
| `ErrInvalidOperation` (match with `errors.Is`; the message names the recorded and the requested `DataDir`) | `cfg.DataDir` differs from the `DataDir` this replica was first started with (its bootstrap record, or for a replica with none, a pending `RemoveData` removal intent or else its snapshot record). Its snapshots stay under the recorded tree: restart with the recorded `DataDir`, or [relocate the replica](#relocating-a-replica) first |
| `*SnapshotOutsideDataDirError` | The recorded snapshot lies outside the tree `cfg.DataDir` (or `NodeHostDir`) selects. Matches `ErrInvalidOperation`; see [Relocating a replica](#relocating-a-replica) |
| `*EmptyMembersError` | `join=false` with an empty `members` map (a restart too) |
| `*SelfNotInMembersError` | `cfg.ReplicaID` absent from `members` with `join=false` (a restart too) |
| `*InvalidMemberError` | A member has a zero replica ID or an empty or duplicate address; a required identity is missing or bound twice; on a host with a transport, `MemberIdentities` names replica 0, holds an empty identity, or gives this replica an identity other than this host's `NodeIdentity`; a joiner names no anchor; `MemberIdentities` contradicts the recovered membership; there are more than 64 voting members; or the map, an address or an identity exceeds its `pkg/proto` size limit (`MaxMembershipEntries`, `MaxAddressLength`). Matches `ErrInvalidMember` |
| `*NonVotingRoleInMembersError` | First start with `cfg.IsWitness` or `cfg.IsObserver` while this replica appears in `members` |
| `*SharedPeerCertificateError` (`ErrSharedPeerCertificate`) | This node's certificate also covers another member's host. `CoveredPeers` names those hosts |
| `ErrShardBarrierUnresolved`, `ErrShardBarrierLogDBMismatch` | Per-shard barrier problems; see [Constructor](#constructor) |
| `ErrBarrierSealed` | On a host with `WithShardBarriers`, the barrier resolved for the shard is sealed |
| `ErrSessionPolicyMismatch` | The session settings disagree with the policy the shard committed; see [Membership validation errors](#membership-validation-errors) |
| `*BootstrapEntryMissingError` (inside `*HostInitError`, `membership_reconstruct`) | The durable log holds something other than the founding configuration at the bootstrap index |
| `ErrInvalidSMType` | `CreateFunc` returned nil or a type implementing none of the three SM interfaces |
| `ErrSnapshotEncryptedBarrierUnavailable` (inside `*HostInitError`, `snapshot_decrypt`) | The recorded snapshot is encrypted and the shard has no barrier, or a sealed one, to read it with |
| `ErrRecoveredTermUnknown` (inside `*HostInitError`, `recovered_term`) | An on-disk SM recovered to an index whose Raft term cannot be resolved |
| `*HostInitError` | Log recovery, membership reconstruction, peer, state machine, snapshot recovery or bootstrap persistence failed. `Field` is one of `log_recovery`, `membership_reconstruct`, `config_replay`, `bootstrap_membership`, `bootstrap_persist`, `peer`, `wire_version`, `recovered_term`, `state_machine`, `state_machine_open`, `snapshot_dir`, `snapshot_open`, `snapshot_integrity`, `snapshot_decrypt`, `snapshot_compression`, `snapshot_recovery`, `snapshot_close` |
| `ErrLogDBWrite` | The bootstrap record could not be saved |

`*NonVotingRoleInMembersError` applies only to a first start. `members` seeds the
full voter set, so a witness or observer named there would be a full voter in
the configuration the whole shard agrees on: the leader replicates entry
payloads to it and it counts toward every quorum. Bootstrap the voters first,
then start the replica with `join=true` and add it with
`RequestAddWitnessWithIdentity` or `RequestAddObserverWithIdentity`.

Safe for concurrent calls with different shard IDs.

#### StopShard

```go
func (h *Host) StopShard(shardID uint64) error
```

Stops this host's replica of the shard: the engine node is unloaded, every
proposal, read and snapshot still pending completes with `ErrAborted`, and the
shard's registry entries are removed. Work that finishes while the node unloads
completes normally. A non-nil return after teardown began is the state
machine's `Close` error, which for an on-disk state machine is its backing
store's final flush.

**Errors:** `ErrClosed`, `ErrShardNotFound`. A shard already being torn down by a
concurrent `StopShard` or `Close` also returns `ErrShardNotFound`, since teardown
is claimed once.

### Proposals

A `ctx` without a deadline does not mean an unlimited wait. Proposals,
linearizable reads, session operations and membership changes then end with
`ErrTimeout` after 5 minutes, and snapshot requests after 1 hour. A write that
may have reached Raft reports the timeout as a maybe-applied error.

#### Propose

```go
func (h *Host) Propose(ctx context.Context, shardID uint64, cmd []byte) (*RequestState, error)
```

Submits a proposal asynchronously. The caller reads the outcome from the
returned `*RequestState` and must call `Release()`.

A proposal is not rejected because this replica is a follower: when a leader is
known, the engine forwards the entry. It fails fast only when no leader is known
at all. An empty `cmd` is legal and commits as a no-op entry that never reaches
the state machine, which is how you force a current-term committed entry after
an election (the ReadIndex warmup of Raft PhD §6.4).

**Errors:**

| Error | Condition |
|---|---|
| `ErrCanceled` / `ErrTimeout` | `ctx` was already done on entry |
| `ErrClosed` | Host closed |
| `ErrDraining` | Host in drain mode |
| `ErrShardNotFound` | Shard not loaded |
| `ErrInvalidOperation` | This replica is a witness, or a replica the membership lists as a witness although it was started as a full replica; neither stores the log data the write needs, so nothing is proposed |
| `ErrDiskFull` | usage of the WAL's filesystem reached the proposal threshold (90% of `MaxWALDiskSize`, sampled every 10 proposals); the WAL itself refuses writes at 95% |
| `ErrShardPaused` | The shard is paused by `PauseShard` |
| `ErrBarrierSealed` | The shard's barrier is sealed |
| `*EntryTooLargeError` | `len(cmd)` exceeds `min(MaxProposalPayloadSize, MaxEntrySize)` |
| `*NotLeaderError` | No leader is known. `LeaderID` is 0 and `LeaderAddress` empty |
| `ErrSystemBusy` | Global rate limit (`MaxTotalInMemLogSize`) exceeded |
| `ErrShardNotReady` | Engine node or peer not initialized |
| `ErrShardFailed` | The shard's state-machine failure latch has tripped |
| `*BusyError` | Per-shard rate limit (`MaxInMemLogSize`) exceeded |
| `ErrDropped` | The shard's proposal queue is full |

Safe for concurrent calls.

#### SyncPropose

```go
func (h *Host) SyncPropose(ctx context.Context, shardID uint64, cmd []byte) (sm.Result, error)
```

Calls `Propose` and waits for the result or `ctx`. Manages the `RequestState`
itself. Returns the state machine's `sm.Result{Value, Data}`.

#### ProposeWithSession

```go
func (h *Host) ProposeWithSession(ctx context.Context, session *Session, cmd []byte) (*RequestState, error)
```

Submits a session-managed proposal for at-most-once delivery. The session must
be registered and prepared for proposals (`NewSession` does both); one that
is not returns `ErrInvalidSession`. After a successful result the caller must
call `session.ProposalCompleted()`. Without it the next proposal on the session
returns `ErrSessionBusy`, or, once the `RequestState` is released, reuses the
series: its command does not run and it reports the earlier result.

On error the session state is unchanged, so the same session can retry the same
command. That is what the session is for.

A session serves one proposal at a time. The entry is stamped with the session's
current series number, and the state machine treats every entry with the same
`(ClientID, SeriesID)` as a retransmission of one command. That makes a retry
safe and a second concurrent proposal unsafe: only one of the two would run and
both would report success. The series is therefore reserved for the returned
`RequestState`, and a second call while it is held returns `ErrSessionBusy`
(`Temporary`). The reservation is released by `ProposalCompleted`, by an error
result, or by `RequestState.Release`, whichever comes first.

Returns `ErrSessionsUnsupportedOnDisk` on a shard whose state machine is an
`sm.DiskStateMachine`; see
[Sessions and on-disk state machines](#sessions-and-on-disk-state-machines). A nil
or no-op session returns `ErrInvalidSession`: use `Propose` for a proposal without
deduplication. The other errors are those of `Propose`.

#### SyncProposeWithSession

```go
func (h *Host) SyncProposeWithSession(ctx context.Context, session *Session, cmd []byte) (sm.Result, error)
```

Calls `ProposeWithSession`, waits for the result, and calls
`session.ProposalCompleted()` on success.

### Reads

#### ReadIndex

```go
func (h *Host) ReadIndex(ctx context.Context, shardID uint64) (*RequestState, error)
```

Confirms leadership through a heartbeat quorum. The returned `*RequestState`
resolves when the local state machine has applied up to the confirmed commit
index; its `Value` is that read index. Observers and followers forward the
request to the leader. Witnesses cannot serve reads.

**Errors:** `ErrCanceled` / `ErrTimeout` (context already done), `ErrClosed`,
`ErrDraining`, `ErrShardNotFound`, `ErrInvalidOperation` (a witness; on
a replica the membership lists as a witness although it was started as a full replica, the `RequestState`
completes with it), `ErrShardPaused`, `ErrBarrierSealed`, `ErrShardNotReady`, `ErrShardFailed`,
`ErrSystemBusy` (the shard's read queue is full; `OnReadIndexDropped` fires). `ErrShardFailed` is returned at once when the failure latch has
tripped, and is also delivered to a read already pending when it trips: a halted
shard never applies again, so the read could otherwise only time out. There is
no entry-size or rate-limit check on this path. `ErrReadIndexNotReady` arrives
on the `RequestState`, not from this call, when the leader has not yet committed
an entry in its current term. On a follower it also covers a leader that is
transferring leadership, is overloaded or has stepped down, and a follower that
has no committed entry of the current term itself. A follower that knows no
leader completes the read with `*NotLeaderError`. Retry it. On the
leader these arrive as `ErrTransferInProgress`, `ErrSystemBusy` and
`*NotLeaderError`.

#### SyncRead

```go
func (h *Host) SyncRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)
```

A linearizable read in one call:

1. Submit `ReadIndex` to confirm leadership.
2. Wait until `lastApplied >= readIndex`.
3. Run `SM.Lookup(query)` on the caught-up state machine, or `BytesLookup` when
   the query is a `[]byte` and the state machine implements `sm.NALookup`.

The result reflects every write committed before the call.

`ErrInvalidOperation` comes back from a witness and from a replica whose
configured role disagrees with the replicated membership (see
[StaleRead and QueryLocalNode](#staleread-and-querylocalnode)). The role is
checked again after the read index is applied and after the lookup, so an
answer read across a membership change that names the replica a witness is
dropped with the same error.

On a basic `sm.StateMachine`, step 3 waits for any in-flight `Apply`, which
holds the RSM adapter's read guard for writing. That wait observes `ctx`: the
adapter acquires the guard with a context-aware retry, so a deadline or
cancellation that fires while the read is queued behind `Apply` returns
`ErrTimeout` or `ErrCanceled` (wrapping `ctx.Err()`, so `errors.Is` sees both)
without running `Lookup`. Once the guard is held, the call hands `ctx` to the
embedder's `Lookup` and waits for it to return; whether a lookup that is already
running stops on cancellation is up to that implementation (`NALookup` and
`NALookupInto` take no context and always run to completion). The
same applies to `SyncReadBuf`, `FollowerRead`, `QueryLocalNode`, `StaleRead` and
`StaleReadBuf`. `ConcurrentStateMachine` and `DiskStateMachine` lookups run
alongside `Apply`, so they do not queue on the guard. See
[Lookup concurrency](../state-machines/engineering.md#concurrency).

#### SyncReadBuf

```go
func (h *Host) SyncReadBuf(ctx context.Context, shardID uint64, key []byte) (result []byte, release func(), err error)
```

Pooled-buffer variant of `SyncRead` for `[]byte` keys. You must call `release()`
when done, after which `result` must not be touched. Use it where the result is
consumed immediately, such as being written into a response.

The pooled-buffer path needs the state machine to implement
`sm.NALookupInto`. Without it the call uses `sm.NALookup` if implemented, else
`Lookup`, and the result is not pooled.
`ErrInvalidOperation` comes back when `Lookup` returns something other
than `[]byte` (such a query belongs on `SyncRead`), and, as from `SyncRead`,
from a witness and from a replica whose configured role disagrees with the
membership.

```go
result, release, err := host.SyncReadBuf(ctx, shardID, key)
if err != nil {
    return err
}
defer release()
// use result before returning
```

#### StaleRead and QueryLocalNode

```go
func (h *Host) StaleRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)
func (h *Host) QueryLocalNode(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)
```

Read this replica's state machine through `SM.Lookup` (`BytesLookup` for a
`[]byte` query when it implements `sm.NALookup`) with no consensus check.
Not linearizable: the result may be arbitrarily stale, and successive reads are
not guaranteed to be monotonic. The two are the same operation; `StaleRead`
names its guarantee, so prefer it.

**Errors:** `ErrClosed`, `ErrShardNotFound`, `ErrShardNotReady`,
`ErrShardPaused`, `ErrBarrierSealed`, `ErrInvalidOperation` (see below),
`ErrCanceled` / `ErrTimeout` from `ctx`. Every read path checks for an
already-done context before touching the state machine, so cancellation means
the read does not execute.

`ErrInvalidOperation` comes back, without a lookup, from a witness (it keeps
no state machine data) and from a replica whose configured role disagrees
with the replicated membership: a full replica the membership lists as a
witness, or a witness it lists as a full replica. Such a replica's state
machine does not hold what the membership says it holds, so it serves no
local read until the two agree. The disagreement survives a restart: it is
read from the recorded snapshot or, on a replica without one, from the log as
the first committed batch applies. Until that batch such a replica knows the
founding membership and the changes its state machine had applied, and a local
read answers from what the state machine held at the restart, as on every
replica restarted without a snapshot. A role change the
membership agrees with, such as an observer promoted to voter, does not
stop the replica serving. A lookup that started before the membership named
the replica a witness, and that the change overtook, has its answer dropped
with the same error.

#### StaleReadBuf

```go
func (h *Host) StaleReadBuf(ctx context.Context, shardID uint64, key []byte) (result []byte, release func(), err error)
```

Pooled-buffer variant of `StaleRead`, with the same buffer ownership and
`sm.NALookupInto` fallback as `SyncReadBuf`.

**Errors:** those of `StaleRead`, including `ErrInvalidOperation` on a
witness or a role-mismatched replica.

#### FollowerRead

```go
func (h *Host) FollowerRead(ctx context.Context, shardID uint64, query interface{}) (interface{}, error)
```

Waits for the local state machine to apply up to this replica's current
committed index, then reads. There is no quorum round-trip, so it is not
linearizable: the committed index may itself trail the leader during a
partition. It never reflects less than what this replica already knows is
committed, which is stronger than `StaleRead` and cheaper than `SyncRead`.

The wait polls every 1 ms for the first 50 attempts, then every 20 ms. It ends
on shard or host shutdown even when `ctx` has no deadline.

**Errors:** `ErrClosed`, `ErrShardNotFound`, `ErrShardNotReady`,
`ErrShardFailed` (at once, as for `ReadIndex`), `ErrInvalidOperation` (a
witness, or a role-mismatched replica as for `StaleRead`; also while the read
waits, if the mismatch is learned then),
`ErrShardPaused`, `ErrBarrierSealed`,
`ErrTimeout` / `ErrCanceled` from `ctx`.

### Leader transfer

```go
func (h *Host) RequestLeaderTransfer(ctx context.Context, shardID, targetReplicaID uint64) error
```

Asks for leadership to move to a specific replica. Once the target validates,
the call returns and the transfer completes asynchronously. Watch `LeaderID`
or `OnLeaderUpdated` for the outcome.

`targetReplicaID` must name a current voting member. It is checked here rather
than only in the Raft layer, whose rejection surfaces asynchronously in the step
worker where it can only be logged.

| `targetReplicaID` | Result |
|---|---|
| `0` | `*InvalidMemberError`. There is no automatic target selection |
| this replica, when it is the leader | `nil`: the requested end state already holds |
| an observer or witness | `*InvalidMemberError`: neither can lead |
| a removed replica | `*InvalidMemberError` |
| unknown to this shard | `*ReplicaNotFoundError` |

On a replica that is not the leader every target returns `*NotLeaderError`; on a
replica whose shard has failed, leader or not, `ErrShardFailed`.

**Errors:** the table above, plus `ErrClosed`, `ErrShardNotFound`,
`*NotLeaderError`, `ErrShardNotReady`, `ErrShardFailed`, `ErrSystemBusy`, `ErrShardPaused`, and `ErrCanceled` / `ErrTimeout` from `ctx`.

### Pause and resume

```go
func (h *Host) PauseShard(ctx context.Context, shardID uint64) error
func (h *Host) ResumeShard(ctx context.Context, shardID uint64) error
```

`PauseShard` stops the local replica of a shard without unloading it, so a
runtime seal can withdraw the shard's barrier key with none of the shard's work
in flight. `ResumeShard` restarts it. The replica keeps its log, state machine,
membership and persisted Raft state, and writes nothing to the log or the
snapshot store while paused. `ShardInfo` reports `Paused`.

While paused:

| Area | Behaviour |
|---|---|
| Client calls | Proposals, sessions, membership changes, `ExecuteOnLeader`, `RequestLeaderTransfer`, `RequestSnapshot`, `RequestCompaction`, `ImportSnapshot` and every read (`ReadIndex`, `SyncRead`, `SyncReadBuf`, LeaseRead, `StaleRead`, `StaleReadBuf`, `FollowerRead`) return `ErrShardPaused`, which is `Temporary`. A configured witness still answers proposals, session calls and reads with `ErrInvalidOperation`: that refusal is permanent, so it is checked first |
| Forwarded work | Proposals and reads forwarded by peers, like every inbound Raft message, are discarded. An `ExecuteOnLeader` request forwarded to a paused leader is refused before its handler runs, and the caller gets `ErrShardPaused` (`ErrBarrierSealed` from a leader whose barrier is sealed). A handler already running when the pause begins has its answer withheld, as a deposed leader's is: a caller on another replica retries on the next leader and gets its answer. A caller on the paused replica itself gets the next leader's answer when this replica learned of that leader before the pause took hold; otherwise it waits until `ResumeShard` or the end of its `ctx` |
| Raft | The replica neither campaigns, votes, replicates nor acknowledges |
| Applies | Nothing applies, including committed entries already handed to the apply worker. They apply in log order after `ResumeShard` |
| Snapshots | None is taken, sent, received, imported or recovered. A due snapshot or recovery runs after `ResumeShard`, and a refused recovery never counts toward the shard-failure limit |

A proposal accepted before the pause is never applied while paused: it
completes after `ResumeShard`, ends at its `ctx` deadline, or returns the
maybe-applied `*NotLeaderError` if leadership moves.

A paused leader first hands leadership to the active voter with the highest
replicated index, through the same path as `RequestLeaderTransfer`, and waits up
to one election timeout for it to take over. A replica counts as leader when its
host's leadership view or its Raft says so: the view, updated through the
listener dispatcher, can lag Raft. The same holds for the hand-off `Close` makes. If no voter can take over in time,
the pause proceeds and the old leader stops heartbeating, so the other voters
elect a leader of their own.

`PauseShard` returns once no log, apply or snapshot work of the shard is in
flight. If `ctx` ends first — always the case for a `ctx` already done on
entry, however quiet the shard, unless the shard has failed — it returns `ErrTimeout` or `ErrCanceled`
(wrapping `ctx.Err()`) and **the shard stays
paused**; calling `PauseShard` again waits for the remaining work. `ResumeShard`
rejoins the shard as a follower at its current term with a fresh election
timeout. Call it after the barrier is unsealed.

Both calls are idempotent, and on one shard they are serialized: a
`ResumeShard` issued while a `PauseShard` is handing leadership over waits for
that pause to take effect, then undoes it. A `ResumeShard` whose `ctx` ends
while it waits returns `ErrTimeout` or `ErrCanceled` and changes nothing. Calls on different
shards never wait on each other. A pause is not persisted: a restarted replica starts
unpaused. A barrier sealed without a pause still holds the shard's refused log
write until unseal (see [Serve requests while sealed](../seal-barrier/user.md#serve-requests-while-sealed)).

**Errors:** `ErrClosed` (also when the shard stops while `PauseShard` waits),
`ErrShardNotFound` (unknown shard), and `ErrTimeout` or `ErrCanceled` from
either call when `ctx` ends (each wraps `ctx.Err()`, so `errors.Is` matches
`context.DeadlineExceeded` or `context.Canceled` too).

### Membership changes

Membership changes are config changes proposed through Raft. Each async form
returns a `*RequestState` that resolves when the change is committed and
applied.

```go
func (h *Host) RequestAddNode(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) RequestRemoveNode(ctx context.Context, shardID, replicaID uint64, configChangeIndex uint64) (*RequestState, error)
func (h *Host) RequestAddObserver(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) RequestAddWitness(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
```

| Method | Config change type | Effect |
|---|---|---|
| `RequestAddNode` | `AddNode` | add a voter, or promote an existing observer in place |
| `RequestRemoveNode` | `RemoveNode` | remove a replica |
| `RequestAddObserver` | `AddNonVoting` | add a non-voting observer |
| `RequestAddWitness` | `AddWitness` | add a voting witness (no state machine) |

On a host with a transport, these identity-less forms return
`ErrMemberIdentityRequired`, unless the shard's configuration already holds an
identity for that replica, for example when promoting an observer; use the
`WithIdentity` forms below.

Each serializes a `proto.ConfigChange`, wraps it in an `EntryConfigChange`
entry and delivers it through the engine. The change takes effect at commit, not
at apply.

`configChangeIndex` is an optimistic concurrency guard. Pass 0 to skip it, or
the `ConfigChangeID` from `SyncGetShardMembership` so a request built against a
membership that has since moved is rejected instead of applied.

```go
type ConfigChangeOption func(*configChangeOptions)

func WithBoundConfigChangeIndex() ConfigChangeOption
```

`WithBoundConfigChangeIndex` makes an add check the index even when it is 0, so
an index read from a membership is always enforced. A membership that has moved
is refused with `*StaleConfigChangeError`. The leader checks the index of such
an add again, so the error can also arrive on the `RequestState`.

**Pre-validation.** The request is checked against the current membership before
it is proposed, so an invalid change fails the call instead of hanging the
`*RequestState` until its deadline. It has to happen here: the apply path does
not re-validate a committed entry, because a replica that refused one would
diverge from its peers. Validation reads a lock-free membership snapshot, so a
change committing concurrently can cause a false rejection; re-read the
membership and retry.

#### Membership validation errors

Match these with `errors.Is`; they match through any wrapping:

| Error | Condition |
|---|---|
| `ErrTooManyWitnesses` | A witness add would exceed the shard's replicated `MaxWitnesses` |
| `ErrBreaksFullReplicaMajority` | The change would leave the full replicas unable to form a quorum on their own, violating `RequireFullReplicaMajority` |
| `ErrRemoveLastFullReplica` | The change would remove the shard's only full replica. Witnesses cannot lead, so the shard would be permanently headless |
| `ErrZeroReplicaID` | `replicaID == 0` |
| `ErrEmptyAddress` | Add with an empty address |
| `ErrNodeNotFound` | Remove targets a replica that is not a current member |
| `ErrNodeAlreadyExists` | Add targets a replica that is already a member, in any role. Only promoting an observer with `RequestAddNode` is allowed |
| `ErrNodeRemoved` | Add targets a replica ID carrying a removal tombstone. Removing such a replica again returns `ErrNodeNotFound` |
| `ErrTooManyVotingMembers` | The add would exceed `raft.MaxVotingMembers` (64), the width of the ReadIndex quorum bitfield |
| `ErrRemoveLastVoter` | Remove targets a witness that is the last voting member. Removing the only full replica returns `ErrRemoveLastFullReplica` |
| `ErrMemberIdentityRequired` | An identity-less add on a host with a transport, unless the shard's configuration already holds an identity for that replica |
| `ErrRemovedMemberIdentity` | The add binds a node identity this shard has removed, under any replica ID. The tombstone is never evicted, so the remedy is a new keypair. `Membership.RemovedIdentities` lists these identities, so a host can classify a joiner before proposing it |
| `ErrSessionPolicyMismatch` | This node's `Config` session settings (`SessionExpiryEntries`, `MaxTotalSessions`, `MaxResponsesPerSession`, `MaxSessionsPerOwner`) disagree with the policy the shard committed at bootstrap; wrapped with the setting's name and both values. Returned by `StartShard` on a restart; a joiner that learns the policy later fails the shard with it (`ShardFailedInfo.Err`). Start the replica with the shard's values |
| `ErrDuplicateMemberAddress` | The add names a new replica at an address another active member already holds. Promoting an observer at its own address is allowed |
| `ErrDuplicateMemberIdentity` | The add binds a node identity another active member already holds. There is no co-location exception |
| `ErrSharedPeerCertificate` / `*SharedPeerCertificateError` | This node's own certificate also covers the host of the replica being added; issue one certificate per node |

**Other errors:** the delivery errors `Propose` returns (`ErrClosed`,
`ErrDraining`, `ErrShardNotFound`, `ErrShardPaused`, `ErrBarrierSealed`,
`ErrShardNotReady`, `ErrShardFailed`, `ErrSystemBusy`, `ErrCanceled` / `ErrTimeout` for an already-done context), plus
`*NotLeaderError`: unlike a proposal, a config change is refused on a
non-leader rather than forwarded. `*StaleConfigChangeError` when
`configChangeIndex` does not match. `*HostInitError` when serialization fails.

An add also checks certificate exclusivity for the address it introduces. That
is the only point where a grow-by-join deployment can be checked, since
`StartShard` sees only the initial members map.

At most one membership change is in flight per shard: a second one
while the first is uncommitted completes its `RequestState` with `ErrRejected`
(the `Sync*` form returns it). So does a change the leader gets before it has
committed an entry of its own term; retry it after `OnLeaderReady`. `OrderedConfigChange` does not change this;
`config.BoolPtr(false)` is accepted, logs a warning and has no effect.

#### Config changes with node identity

```go
func (h *Host) RequestAddNodeWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) RequestAddObserverWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) RequestAddWitnessWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) (*RequestState, error)
func (h *Host) SyncRequestAddNodeWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) error
func (h *Host) SyncRequestAddObserverWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) error
func (h *Host) SyncRequestAddWitnessWithIdentity(ctx context.Context, shardID, replicaID uint64, addr, identity string, configChangeIndex uint64, opts ...ConfigChangeOption) error
```

Commits a stable node identity for the replica alongside its address.
`identity` is what that node returns from `Host.NodeIdentity`: the SHA-256 of
its leaf certificate's SubjectPublicKeyInfo. Once committed, every replica
authorizes that replica's messages by comparing the identity against the
authenticated identity of the connection they arrive on. The address is routing
metadata only.

This means a wildcard or shared-SAN certificate cannot let one peer claim
another's `msg.From`, and a replica can change address without its votes and
acks going uncounted.

The identity has to come from outside the cluster: the operator, or the system
that issued the certificate. It is deliberately not captured from the joining
node's connection. At that point the only evidence is the certificate's address
coverage, so a holder of a promiscuous certificate could claim the target's
address and have its own identity committed for that replica ID, locking the
real node out. A node is also usually added before it is started, so there is
often no connection to capture.

An empty `identity` behaves like the non-identity form, and on a host with a
transport both are refused with `ErrMemberIdentityRequired`, unless the shard's
configuration already holds an identity for that replica: a member is
admitted with an identity or not at all (`config.Config.RequireMemberIdentities`,
which the Host sets from whether it has a transport). Bootstrap identities come
from `config.Config.MemberIdentities`. Entries beyond the members map, and the
whole map on a `join=true` start, are the operator anchor: the replicas this
host vouches for when no configuration it holds names the sender. That is what
admits the leader's bootstrap snapshot to a joiner.

#### Witness policy

```go
func (h *Host) RequestUpdateWitnessPolicy(ctx context.Context, shardID uint64, policy config.WitnessConfig, configChangeIndex uint64) (*RequestState, error)
func (h *Host) SyncRequestUpdateWitnessPolicy(ctx context.Context, shardID uint64, policy config.WitnessConfig, configChangeIndex uint64) error
```

Replaces the shard's witness policy. The policy is replicated state in
`proto.Membership`, changed through an `UpdateWitnessPolicy` config change so
every replica adopts it at the same log position. `config.Config.Witness` only
seeds it at bootstrap; editing it on a running node changes nothing.

The new policy must hold for the current membership. Tightening a policy the
shard already violates is rejected with `ErrTooManyWitnesses` or
`ErrBreaksFullReplicaMajority`; reshape the membership first. A negative
`MaxWitnesses` is refused with `*HostInitError` (`Field` `witness_policy`)
wrapping a `*config.ValidationError`.

#### Synchronous config changes

```go
func (h *Host) SyncRequestAddNode(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) error
func (h *Host) SyncRequestRemoveNode(ctx context.Context, shardID, replicaID uint64, configChangeIndex uint64) error
func (h *Host) SyncRequestAddObserver(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) error
func (h *Host) SyncRequestAddWitness(ctx context.Context, shardID, replicaID uint64, addr string, configChangeIndex uint64, opts ...ConfigChangeOption) error
```

Block until the change is applied. Each is the synchronous form of the
matching `Request*` call (`SyncRequestRemoveNode` of `RequestRemoveNode`).

#### Membership queries

```go
func (h *Host) SyncGetShardMembership(ctx context.Context, shardID uint64) (*Membership, error)
func (h *Host) ShardMembership(shardID uint64) (*Membership, error)
```

`SyncGetShardMembership` is a linearizable read (a ReadIndex round-trip); every
config change committed before the call is reflected. The call waits until `ctx`
ends, or 5 minutes when `ctx` has no deadline. `ShardMembership` returns the
local membership without a quorum check and may be stale. It returns `ErrClosed`
on a closed host and `ErrShardNotReady` when the shard is not loaded. Both return
deep copies.

### Snapshots

#### RequestSnapshot

```go
func (h *Host) RequestSnapshot(ctx context.Context, shardID uint64, opt SnapshotOption) (*RequestState, error)
```

Requests a snapshot now. On success the `RequestState`'s `Value` is the snapshot
index. A shard has one snapshot slot; a second concurrent request is refused, not
queued.

```go
type SnapshotOption struct {
    ExportPath                 string // absolute dir; makes the request an export
    CompactionOverhead         uint64 // used only when OverrideCompactionOverhead is true
    OverrideCompactionOverhead bool
    Exported                   bool   // implied by ExportPath; refused without one
}

func (o *SnapshotOption) IsExport() bool
func (o *SnapshotOption) Validate() error

var DefaultSnapshotOption = SnapshotOption{}
```

The zero value uses shard defaults. With `ExportPath` set, the snapshot is
written to that directory as well as the standard snapshot directory, so log
compaction still advances. `Validate` refuses a relative `ExportPath`, and
`Exported` without an `ExportPath`, with `*SnapshotOptionError`, which matches
`ErrInvalidSnapshotOption`.

When nothing was applied since the latest snapshot, no snapshot is taken and
`Value` is 0; with `ExportPath` set the request fails instead.

**Errors:** `ErrCanceled` / `ErrTimeout` (context already done), `ErrClosed`,
`ErrDraining`, `*SnapshotOptionError`, `ErrShardNotFound`, `ErrShardPaused`,
`ErrBarrierSealed`, `ErrShardNotReady`, `ErrSnapshotInProgress`, `ErrBusy` (the
snapshot pool is full).

#### SyncRequestSnapshot

```go
func (h *Host) SyncRequestSnapshot(ctx context.Context, shardID uint64, opt SnapshotOption) (uint64, error)
```

Waits for the snapshot and returns its index.

#### ExportSnapshot

```go
func (h *Host) ExportSnapshot(ctx context.Context, shardID uint64, w io.Writer) error
```

Streams a self-describing artifact for the shard's latest recorded snapshot to
`w`. The shard must have at least one snapshot in LogDB.

The artifact is a versioned header (magic, version, the original `Index`,
`Term`, `OnDiskIndex`, compression and `Membership`), the snapshot data, and a
trailer binding the data's length and xxhash64. The header preserves the
snapshot's identity, so `ImportSnapshot` reconstructs the same logical snapshot
rather than one that merely holds the same bytes.

The data section is always plaintext. With a barrier configured, the encrypted
`snapshot.dat` frames are decrypted on the way out, using the shard's own
barrier (a `WithShardBarriers` key exports correctly).

The on-disk bytes are checked against the length and hash in `snapshot.meta` as
they are read, and a mismatch returns `ErrSnapshotCorrupt`. The trailer is
written last, only once every check has passed. **On any error, discard what
`w` received**: it has no valid trailer, and `ImportSnapshot` refuses it.

**Errors:** `ErrClosed`, `ErrShardNotFound`, `ErrSnapshotNotFound`,
`ErrSnapshotCorrupt`, `ErrSnapshotSizeMismatch` (the snapshot record states a
nonzero size and the data file has another; nothing has been written to `w`),
`ErrSnapshotEncryptedBarrierUnavailable` (the snapshot is
encrypted but no barrier is configured or it is sealed; the export fails rather
than emitting ciphertext), `ErrShardBarrierUnresolved`, `ErrCanceled` /
`ErrTimeout` when `ctx` ends, plus barrier decryption, file and `w` errors.

#### ImportSnapshot

```go
func (h *Host) ImportSnapshot(ctx context.Context, shardID uint64, r io.Reader, opts ...ImportOption) error

func WithImportDataDir(dir string) ImportOption
func WithImportMembership(members map[uint64]string) ImportOption
func WithImportMemberIdentities(identities map[uint64]string) ImportOption
```

Imports an artifact produced by `ExportSnapshot`. The shard must be stopped on
this host. The header gives the original `Index`, `Term`, `OnDiskIndex` and
`Membership`; the data is written as `snapshot.dat` in this host's at-rest form;
and the snapshot is recorded in LogDB so the next `StartShard` recovers that
same snapshot.

The data is checked against the trailer's length and xxhash64 as it streams.
A mismatch, an early end of stream or a missing trailer fails the import before
anything is published, recorded or seen by Raft (`*SnapshotArtifactError`; a
length or hash mismatch also matches `ErrSnapshotCorrupt`). An artifact without
a trailer cannot be migrated; export it again.

While an import runs, `StartShard` of the same shard returns
`ErrImportInProgress`, as it does while a `RemoveData` or a `RelocateReplica` of the
shard runs. Concurrent imports of one shard are serialized.

The destination directory is named by the artifact's snapshot index, as every
snapshot writer names one, so the import takes its place in the shard's ordered
snapshot tree. It is written to the canonical snapshot path, which is what makes
it visible to snapshot garbage collection and to the scan that computes the DEK
purge floor. Because the path comes from the artifact, an import can resolve to
a path it does not own (an operator retry, a peer's artifact at an index this
replica also reached, a concurrent import), so it never writes through that
path. It stages into a temporary directory it created and renames it into place
once the artifact is complete and durable.

**Layout discovery.** The snapshot tree root comes from the `Config.DataDir`
that `StartShard` recorded in the LogDB bootstrap record. `StartShard` writes
that record for `join=true` as well, so a replica that joined on this host
after the record carried `DataDir` needs no option once stopped. A shard never
started on this host has no record at all: the import returns
`ErrShardNotFound`, whatever options you pass. When the host holds data for the
replica but no bootstrap record (a replica that joined before `StartShard`
recorded joins), the import fails closed with `ErrImportLayoutUnknown` unless
you state the layout with `WithImportDataDir`.
`WithImportDataDir("")` asserts the shard has no `DataDir`. A value that
contradicts the recorded one is refused.

**Identities.** On a host with a transport, every member of the imported
membership must have a node identity. `WithImportMemberIdentities` supplies or
overrides them (replica ID to `NodeIdentity()` value); the artifact's identity
is kept for any member left out. An entry for a replica the resulting membership
does not hold, or for an identity the artifact's tombstones hold, is refused.

**Errors:**

| Error | Condition |
|---|---|
| `ErrClosed` | Host closed, including a `Close` that began while the import ran: `Close` cancels the import, which rolls back, and waits for it. A reader blocked in `Read` holds `Close` until `Read` returns. An error the import met other than the cancellation is returned joined with `ErrClosed` (`errors.Is` reaches both); an import whose snapshot was already recorded is not rolled back, and is repeated with the same artifact |
| `ErrCanceled` / `ErrTimeout` | `ctx` had already ended, or ended while the call waited for the shard or read the artifact. Nothing is recorded by this call |
| `ErrDiskFull` | The WAL volume is reported full |
| `ErrShardPaused` | The shard is loaded and paused |
| `*ReplicaRetiredError` | `RemoveData` retired this host's replica while the import was starting. An import that begins after the removal returns `ErrShardNotFound` |
| `ErrSnapshotBarrierSealed`, `ErrShardBarrierUnresolved` | The shard's barrier is sealed, or cannot be resolved |
| `ErrInvalidOperation` (wrapped) | The shard is running (including one started while the import waited for its lock), there is no LogDB, or this host holds data for more than one replica of the shard. Remove the stale replica's data (`RemoveData`) first. Also returned while an earlier `RemoveData` of a replica that has no bootstrap record (one joined before joins were recorded) is pending (it failed or crashed after recording its intent): retry `RemoveData` to finish it. A replica with a bootstrap record imports into the tree that record names, which is the one a later `RemoveData` removes |
| `ErrShardNotFound` | This host has no record of the shard, or `RemoveData` removed it. Start it here once (after a removal, under a new replica ID), stop it, then import. No option replaces the record |
| `*ImportLayoutUnknownError` | Layout not discoverable and none supplied |
| `*ImportDataDirMismatchError` | `WithImportDataDir` disagrees with the recorded `DataDir` |
| `*ImportSnapshotOutOfDateError` | The artifact's index does not advance the recorded snapshot. Repeating an import that recorded its snapshot and then failed is not refused: with the same artifact and options it finishes the earlier one |
| `*ImportSnapshotDirExistsError` | The destination directory exists. Clearing it is an operator decision; an import never removes a directory it did not create. An import whose snapshot record failed with `waldb.ErrDBPoisoned` keeps its directory, because its record may be on disk: restart the process and repeat the import with the same artifact. It completes if the record survived; refused with this error after the restart, the record did not survive and the directory can be removed. An import that failed earlier, while storing the snapshot's term, removes its directory, as does one that the built-in `waldb` store, having already failed, refused before writing the record; repeat either after the restart. With any other log store (`WithLogDB`), one that wraps `waldb` included, an import whose snapshot record failed with `waldb.ErrDBPoisoned` always keeps its directory |
| `*ImportMembershipInvalidError` | `WithImportMembership` or `WithImportMemberIdentities` broke a rule, a member lacks a required identity, or the membership gives the importing replica an identity other than this host's `NodeIdentity` |
| `*ImportMembershipUnsafeError` | `WithImportMembership` names a replica other than the importing one, or this replica's log goes past the snapshot. Nothing is written |
| `*ImportWireVersionError` | The artifact's membership commits a wire version outside this host's `WireWindow`. Matches `proto.ErrUnsupportedVersion`. Nothing is written |
| `*SnapshotTooLargeError` | The artifact exceeds `config.DefaultMaxSnapshotSize` (4 GiB). The shard is stopped, so its own `MaxSnapshotSize` is not available |
| `*SnapshotArtifactError` | The header is malformed or states an index, term or membership no shard can hold, or the data fails the trailer check |

Each `Import*Error` matches its `ErrImport*` sentinel with `errors.Is`, except
`*ImportSnapshotOutOfDateError` (`logdb.ErrSnapshotOutOfDate`) and
`*ImportWireVersionError` (`proto.ErrUnsupportedVersion`).

**`WithImportMembership` is a disaster-recovery tool and unsafe by design.** It
replaces the membership the artifact carries, which is the only way to recover a
shard whose quorum is permanently lost: removing dead replicas is a config
change, a config change is a log entry, and committing it needs the quorum that
no longer exists. A snapshot does not help, because it carries the same
configuration.

Rewriting membership discards Raft's safety argument. Excluded replicas may
hold committed entries this snapshot lacks, and nothing will reconcile that, so
committed writes can be lost. Use it only when the alternative is losing the
shard, and only once you know the excluded replicas are permanently gone rather
than unreachable.

The member list may name only the importing replica, and that replica's log may
not go past the snapshot. Two replicas restarted from one rewritten list could
each elect a leader while holding different logs, so the import refuses both
cases with `*ImportMembershipUnsafeError`. If the refused replica is a survivor
of the lost shard, do not remove its data yet: its log may hold the last copy of
a committed write. Remove it only at step 6 of the runbook, after the artifact is
shown to cover every survivor's stored log and the restored data has been read
back.

Follow every step of the full
[quorum-loss runbook](engineering.md#runbook-recovering-a-shard-that-has-lost-quorum):
an import made without its checks can lose acknowledged writes. In summary:

1. Isolate the most up-to-date survivor from the others, take a snapshot and
   export it while the shard is still loaded. `ExportSnapshot` returns
   `ErrShardNotFound` for a stopped shard.
2. Stop every surviving replica. Do not start one again under its old replica ID.
3. Choose exactly one host that holds no data for the shard. Start the shard
   there once under a **new** replica ID, as its only member, then stop it.
   Without that record the import returns `ErrShardNotFound`.
4. Import there with a member list that names only that replica. Go on only after
   the import has returned nil.
5. Confirm that the artifact covers the boundary the runbook records, which is at
   or past the end of every survivor's stored log, then start the shard and check
   its data.
6. Only then, on each other host, remove the old replica's data and add the host
   back under a new replica ID, one at a time, with `RequestAddNodeWithIdentity`
   and `StartShard` with `join=true`.

The map is the complete new voting set. The artifact's observers and witnesses
are dropped; shard policy (session limits, witness policy) is kept. On a host
with a transport, supply this host's own identity (`Host.NodeIdentity`) for the
importing replica with `WithImportMemberIdentities`: the artifact has none for a
new replica ID, and without it the import is refused with
`*ImportMembershipInvalidError`.

### Leader-executed requests

```go
type LeaderHandler func(ctx context.Context, term uint64, request []byte) ([]byte, error)

func (h *Host) RegisterLeaderHandler(shardID uint64, handler LeaderHandler) error
func (h *Host) UnregisterLeaderHandler(shardID uint64)
func (h *Host) ExecuteOnLeader(ctx context.Context, shardID uint64, request []byte) ([]byte, error)
```

`ExecuteOnLeader` has the shard's current leader run `request` through its
registered `LeaderHandler` and returns the reply. The request is **not**
appended to the Raft log. It is for state the leader holds in memory for the
term it leads, such as lease deadlines, which must be decided by exactly one
replica at a time but need not be replicated. Called on the leader, it runs in
process. Called on any other replica, it is forwarded over the host's QUIC
transport to the replica this host knows as leader. It passes the same receive
gate as a forwarded proposal: mTLS, the removed-replica deny-lists, the
destination check, and `From` bound to the connection's authenticated identity.

Register the handler on **every** replica that can lead the shard. A
registration is host-level: it may precede `StartShard` and it outlives
`StopShard`. A leader without one answers `ErrLeaderHandlerNotRegistered`; only
the ready leader of the request's term gives that answer, and any other replica
refuses as not leading it.

Guarantees:

- **Executed only by the leader of the term.** Every attempt is sent under the
  `(leader, term)` the caller's replica sees. The receiving replica runs the
  handler only if it leads the shard in exactly that term and has committed an
  entry of it (`OnLeaderReady`), so everything committed in an earlier term is
  committed here too. A replica that does not lead in that term refuses without
  running the handler. Leading is judged on the replica's Raft state itself as
  well as on its cached leadership view, which the listener dispatcher updates
  asynchronously and which can still name a leader whose Raft has already
  stepped down. A new leader that is not yet ready holds the request until it
  is, within the request's deadline, and so does a leader whose Raft leads the
  request's term while its own view still trails it: at an earlier term, or at
  that term naming no leader yet, as a transfer target that campaigns at once
  publishes before it names itself. A view naming another leader in the term
  is refused.
- **A deposed leader's reply is rejected.** The executor checks the term again
  when the handler returns and withholds the answer, reply or handler failure,
  if it no longer leads, or if its shard was stopped, paused or its failure
  latch tripped meanwhile. A paused leader's frozen Raft still reports that it
  leads, so the pause alone marks it deposed: the pause hands leadership over,
  and a caller on another replica gets the next leader's answer. A caller on
  the paused replica itself gets the next leader's answer when this replica
  learned of that leader before the pause took hold; otherwise it waits until
  `ResumeShard` or the end of its `ctx`.
  A replica whose
  shard is stopped or failed never starts a handler: neither clears the cached
  leadership view, so it refuses as one that does not lead, and a caller on
  another replica retries on the leader the others elect. The caller discards
  every answer, reply, refusal or handler failure alike, for a term older than
  one it has already seen. Either way the request is retried on the new leader, under the new term.
- **Never executed twice under one term.** Each attempt is sent once. If the
  caller's view moves while an attempt is unanswered, it is abandoned, not
  resent, and its term is treated as spent. A later attempt is made only under
  a strictly later term, and a late answer for an abandoned attempt is dropped.
  Across terms a request can run more than once, at most once per term, so a
  handler must be idempotent across a leader change. This holds on the leader
  itself too: called there, the handler runs on its own goroutine while the
  caller watches leadership, so a handler still running when leadership moves
  is abandoned like a forwarded attempt and does not hold the request. The
  handler gets its own copy of the request on either path, so the caller may
  reuse its buffer once `ExecuteOnLeader` returns.

Leadership is the executing replica's own view, as for a leader-local read: a
leader cut off from its quorum keeps executing until it steps down.
`Config.CheckQuorum` bounds that to an election timeout.

The handler's `ctx` ends with the caller's deadline (forwarded with the
request, capped at five minutes) or when the host closes. A caller's `ctx`
without a deadline is bounded to five minutes over the whole call, waits and
retries included, as a proposal or a read is; a deadline of the caller's own
is kept, however long. The bound is released once the call has returned and
its last in-process execution has ended: a handler the call abandoned keeps
its `ctx` until it returns. `Close` waits for every execution it is running,
for remote and local callers, so a handler must honour `ctx`. A remote caller
whose handler returned its `ctx`'s error because its leader's host closed is
answered as by a deposed leader and retries on the next one. `Close` refuses
host calls with `ErrClosed` before it ends handler contexts, and hands
leadership over first: a handler result given after the replica stopped
leading the request's term is answered as by a deposed leader too. While that
replica still leads the term, a handler that returns another error, such as an
`ErrClosed` from a host call, gives a `*LeaderHandlerError` even after the
handler's `ctx` ended: to a remote caller, and to a local caller if the handler
has ended by the time the caller sees the close. A local caller that still
waits when the host closes gets `ErrStopped`, as does one whose handler
returned its `ctx`'s error because of the close.
Handlers run concurrently; one host executes at most 1024 remote requests at
once.

**Errors:**

| Error | Meaning |
|---|---|
| `*LeaderUnavailableError` | `ctx`, or the five-minute bound of a `ctx` without a deadline, ended while waiting for a leader. `errors.Is` matches `ErrNoLeader` (none known) or `ErrLeadershipChanged` (leadership moving), and `ErrTimeout` or `ErrCanceled`. Temporary. The handler may have run. |
| `ErrTimeout` / `ErrCanceled` | `ctx` had already ended when the call was made, or ended with an attempt still in flight to a leader the view still names. `ErrTimeout` also ends a call whose `ctx` has no deadline after five minutes. If `ctx` had already ended when the call was made, nothing was sent; otherwise the handler may have run. |
| `*LeaderHandlerError` | The handler ran and failed, panicked, ended its goroutine with `runtime.Goexit`, or returned a reply over the payload limit. Carries the leader, the term and the error text. |
| `ErrLeaderHandlerNotRegistered` | The leader has no handler for the shard. This leader did not run the request; an attempt under an earlier term may have. |
| `ErrBusy` | The leader is already executing 1024 remote requests. This leader ran nothing; an attempt under an earlier term may have run. |
| `ErrShardPaused` | This replica's shard, or the leader's, is paused by `PauseShard`. This replica's pause is checked before the first attempt, so nothing was sent. A leader that refuses did not run the request; an attempt under an earlier term may have. `Temporary` |
| `ErrBarrierSealed` | This replica's barrier, or the leader's, is sealed. This replica's barrier is checked before the first attempt, so nothing was sent. A leader that refuses did not run the request; an attempt under an earlier term may have. |
| `*EntryTooLargeError` | The request exceeds the shard's proposal payload limit on this replica or on the leader. This replica's limit is checked before the first attempt, so nothing was sent. A leader that refuses did not run the request; an attempt under an earlier term may have. 1.0.0-rc.2 checks only this replica's limit. |
| `ErrStopped` | The shard or the host stopped while the request waited. The handler may have run. |
| `ErrShardFailed` | This replica's failure latch tripped (an apply or persistence failure). Permanent until the shard is reloaded. The handler may have run. |
| `ErrClosed`, `ErrDraining`, `ErrShardNotFound` | Refused before anything was sent. |

`RegisterLeaderHandler` returns `ErrClosed` on a closed host and
`ErrInvalidOperation` for a nil handler.

On the wire the request is a `LeaderExec` message and the answer a
`LeaderExecResp`. Both are host traffic that never reaches Raft; see
[Message type constants](../wire-protocol/engineering.md#message-type-constants).

### Live mTLS reload

```go
func (h *Host) ReloadMTLS(mtls *config.MTLSConfig) error
```

`ReloadMTLS` replaces this node's certificate, key and CA pool without a
restart. The material is validated exactly as `NewHost` validates
`TransportConfig.MTLSConfig`, and two more rules apply:

- the leaf must carry the key in force, because peers committed the identity
  `NodeIdentity` derives from it (`*NodeIdentityChangedError`,
  `ErrNodeIdentityChanged`);
- the leaf must not cover the host of any peer in the address registry, the
  `StartShard` exclusivity rule (`*SharedPeerCertificateError`).

The material is swapped only when every check passes. Otherwise nothing
changes and the call returns a `*MTLSReloadError` (`ErrMTLSReload`) that wraps
the failed check, so `errors.Is` finds `ErrIncompleteMTLSConfig`,
`ErrInvalidCACert`, `ErrNodeIdentityChanged` and so on through it. Every
handshake that starts after the call returns uses the new material. Live
connections keep their session until they reconnect. It returns `ErrClosed`
on a closed host, and an `*MTLSReloadError` for `ErrNoLocalCertificate` under
`WithoutTransport`. The PEM buffers are read during the call and not retained.
Calls are serialised; it is safe alongside all other Host methods. The
procedure for replacing a CA is the
[CA rollover runbook](../quic-transport/ca-rollover.md).

### Close one member's connections

```go
func (h *Host) CloseMemberConnections(identity string) (int, error)
func NodeIdentityFromCertificate(leaf *x509.Certificate) string
```

`CloseMemberConnections` closes every connection this host holds with the
member presenting `identity`, in both directions, including a dial or an
inbound connection still in its peer-proof exchange, and leaves every other
connection alone. It returns how many open connections it closed. The member
stays a member: membership is not consulted or changed, the call does not
check that the identity belongs to any shard, and the member's next connection
runs the TLS handshake and the [peer proof](../quic-transport/api.md#peer-verification)
again. The call is local to this host; to cut a member off from a whole
cluster, call it on every host.

To refuse the member, change what the peer-verification hook answers for it
first, then call. A connection that was not yet registered when the call swept the
connections is not closed; its `Verify` starts after the sweep and sees the
new answer.

The identity is `"spki:"` followed by 64 hex digits, the form `NodeIdentity`
returns. Upper-case hex is accepted and lowered. Any other string returns
`ErrInvalidNodeIdentity`. A closed host returns `ErrClosed`. A host without a
transport, or one with no connection to that identity, returns `(0, nil)`.

`NodeIdentityFromCertificate` returns the identity of a leaf certificate, the
value a `PeerVerifier` compares against: in `Verify`,
`NodeIdentityFromCertificate(chain[0])` names the peer. A `PeerAuthenticator`
passes `conn.TLS.VerifiedChains[0][0]`. It returns `""` for a nil leaf.

The member that is cut off sees its connections close with application code
`0xB`. Its next send dials at once. If this host now refuses it, the refusal
is remembered and it dials again once a second. A snapshot being sent to it is
aborted and sent again on a new connection.

### Informational

```go
func (h *Host) ID() string
func (h *Host) RaftAddress() string
func (h *Host) NodeIdentity() string
func (h *Host) WireWindow() proto.WireWindow
func (h *Host) ShardCount() int
func (h *Host) LeaderID(shardID uint64) (uint64, bool, error)
func (h *Host) LeaderIDAndTerm(shardID uint64) (uint64, uint64, bool, error)
func (h *Host) ShardReadReady(shardID uint64) (leaderID, term uint64, ready bool, err error)
func (h *Host) ShardInfo(shardID uint64) (*ShardInfo, error)
func (h *Host) NodeHostInfo(opt NodeHostInfoOption) *NodeHostInfo
func (h *Host) IsShardJoining(shardID uint64) bool
func (h *Host) StateMachineHash(shardID uint64) (hash uint64, appliedIndex uint64, ok bool, err error)
```

`LeaderID` returns `(leaderID, known, err)` and `LeaderIDAndTerm`
`(leaderID, term, known, err)`. Both read local atomic state and may be stale.

`ShardReadReady` is the synchronous form of `OnLeaderReady`: `ready` is true
when the shard's leader for `term`, as this replica knows it, has committed an
entry of that term, which is the condition Raft requires before ReadIndex is
served (Raft thesis §6.4). It is the readiness most recently delivered to the
listener, never ahead of it, and it never blocks. A `ReadIndex` issued on the
replica while it reports ready is not refused with `ErrReadIndexNotReady` for
that term; a later leader change can still make it fail in the ordinary ways.
It refuses with `ErrClosed`, `ErrDraining`, `ErrShardNotFound`,
`ErrInvalidOperation` on a witness and on a replica whose configured witness role
disagrees with the membership, `ErrShardNotReady` before the shard is in the
engine, and `ErrShardFailed` once the failure latch has tripped. `ReadIndex`
refuses the same cases, but may deliver the role refusal on its `RequestState`.
`ShardReadReady` does not check for a paused shard or a sealed barrier, which
`ReadIndex` refuses with `ErrShardPaused` and `ErrBarrierSealed`.
`NodeHostInfo` returns a snapshot of all loaded shards; pass
`NodeHostInfoOption{SkipLogInfo: true}` to skip the per-shard log info, which is
the expensive part. `LogInfo` lists the replicas the log store holds data for,
loaded on this host or not, by shard and replica identifier only. It is nil with
`SkipLogInfo` and also nil when the log store's listing failed; the host logs a
failed listing at WARN.

`WireWindow` returns the wire versions this host speaks: `Current`, the newest it
advertises, and `Previous`, the oldest it still reads and sends.

`NodeIdentity` returns this host's stable identity: the SHA-256 of its leaf
certificate's SubjectPublicKeyInfo. It survives certificate renewal on the same
keypair and changes only when the keypair does. It is a hash of a public key, so
it is safe to log and copy. Feed it to `Config.MemberIdentities` or the
`WithIdentity` membership calls. It returns `""` under `WithoutTransport`, which
has no certificate.

`IsShardJoining` reports whether a shard started with `join=true` is still in
its bootstrap window. It reports true from any `StartShard` with `join=true`,
including a restart of an established replica, until a snapshot is accepted or
the shard is stopped. A replica that catches up from the log without a snapshot
keeps reporting true.

`StateMachineHash` detects the one failure Raft cannot: a state machine that is
not a deterministic function of the log. Consensus keeps agreeing on the entry
sequence while replicas derive different state, and the first symptom is usually
a linearizable read whose answer depends on which replica served it. `ok` is
false when the state machine does not implement `sm.Hasher`, which is an absent
facility rather than an error. Compare replicas at the same `appliedIndex`,
with writes paused and every compared replica applied through the same final
committed index. That no proposal is in flight is not enough: a follower can
apply a write after it was acknowledged. The hash must be order-independent or it reports divergence that does not exist. It
hashes the whole state machine, so treat it as a diagnostic.

### Health check

```go
func (h *Host) HealthCheck() *HealthStatus

type HealthStatus struct {
    Status        string      `json:"status"` // "ok", "not-ready", "degraded", "sealed", "unhealthy"
    BarrierSealed bool        `json:"barrier_sealed"`
    DiskOK        bool        `json:"disk_ok"`
    ShardCount    int         `json:"shard_count"`
    Shards        []ShardInfo `json:"shards,omitempty"`

    NotReadyShards []uint64 `json:"not_ready_shards,omitempty"`

    DiagnosticsDropped uint64 `json:"diagnostics_dropped"` // process-wide
}
```

A point-in-time assessment. Precedence is fixed, so a sealed barrier reports
`"sealed"` whatever the shards say:

| Status | Condition | HTTP code |
|---|---|---|
| `"sealed"` | barrier configured and sealed | 503 |
| `"unhealthy"` | no shards loaded | 503 |
| `"degraded"` | any shard has `ShardError` health | 503 |
| `"not-ready"` | a started, unpaused shard has had no leader for longer than three election timeouts (`3 * ElectionRTT * RTTMillisecond`). `NotReadyShards` lists them | 503 |
| `"ok"` | otherwise | 200 |

A shard in `ShardLagging`, `ShardRecovering` or `ShardSnapshotting`, or in
`ShardNoLeader` for less than that time, leaves the host `"ok"`; inspect `Shards`
to alert on those. A shard held on a log write its own sealed barrier refused
is reported without a leader (`LeaderID` 0, `ShardNoLeader`), but that does not
by itself make the host `"not-ready"`: the not-ready window follows the
replica's own view of the leader, which the hold freezes, so while the hold
lasts it opens no leaderless window. Each retry of the refused write lets the
replica step again and may change that view (to no leader, for one), and the
window then follows it as for any replica. `DiskOK` is
reported but does not affect `Status`.

`DiagnosticsDropped` counts the library's log records dropped since the
process started because the handler installed through `slog.SetDefault` was
not taking them. The library never blocks on its own diagnostics: they go
through one bounded queue, and a record that finds it full is dropped. The
count is process-wide, as the default handler is, so every `Host` in a process
reports the same value. It does not affect `Status`; a count that keeps rising
means the handler is blocking or far slower than the process logs.

### Encryption and the barrier

```go
func (h *Host) EmergencySeal() error
func (h *Host) IsSealed() bool
```

`EmergencySeal` seals the host-wide barrier immediately, without waiting for
in-flight work. Operations that need key material then fail with
`ErrBarrierSealed`. It is for incident response, so the abruptness is intended.
It does not seal per-shard barriers, and returns `ErrBarrierNotInit` when there
is no host-wide one. After `Close` has completed it returns `ErrClosed` if every
barrier is sealed; otherwise it seals them all again, per-shard ones included,
and returns the joined errors. `IsSealed` returns false when no barrier is
configured.

`*seal.Barrier` satisfies the `Barrier` interface. Its methods: `IsSealed`, `Seal`,
`Encrypt`, `Decrypt`, `DecryptWithContext`, `EncryptWithEpoch`,
`EncryptWithEpochContext`, `EncryptWithEpochPinnedContext`, `DecryptForEpoch`,
`IsHardwareMode`, `SupportsContextAAD`, `Rotate`, `PurgeEpochsBefore`,
`RegisterInFlightEpoch`, `DeregisterInFlightEpoch`, `CurrentEpoch`,
`ShouldRotateKey`.

`Rotate(ctx)` and `PurgeEpochsBefore(ctx, minEpoch)` take a context, so a custom
`Barrier` must accept one. The host's key-rotation loop passes a context it
cancels when `Close` stops the loop; the snapshot pool's purge passes one it
cancels when the pool stops.

`IsHardwareMode` says only that sealing is delegated to an external encryptor.
`SupportsContextAAD` says whether that encryptor can authenticate the caller
context that snapshot frames are bound to: true for a software barrier and for a
delegated encryptor that carries AAD end to end, false for one that cannot and
in no-encryption mode. It is a property of the deployment's barrier, never a
per-artifact choice. `DecryptWithContext` has no weaker retry: a different
context, or none where one was present, fails authentication.

#### ReencryptSnapshotFile

```go
func ReencryptSnapshotFile(srcPath, dstPath string, shardID, replicaID, index uint64,
    srcBarrier, dstBarrier Barrier) (epoch uint64, err error)
func ReencryptSnapshotFileSized(srcPath, dstPath string, shardID, replicaID, index uint64,
    srcBarrier, dstBarrier Barrier) (epoch, fileSize uint64, err error)
```

`ReencryptSnapshotFile` is `ReencryptSnapshotFileSized` without `fileSize`;
everything below applies to both.

Re-keys a snapshot data file: every frame is decrypted under `srcBarrier` and
re-encrypted under `dstBarrier`, streamed through an in-memory pipe so the
snapshot is never fully in memory and its plaintext never lands on disk. Epochs
referenced by the source are pinned on `srcBarrier` while it runs, so a
concurrent purge cannot remove a DEK mid-migration.

It returns the destination's minimum at-rest epoch across the written frames,
which is the value to record as the snapshot's `Epoch` so the purge floor
protects every frame. It is 0 for a plaintext destination; a sealed destination
always writes at least a terminal frame, so even an empty source yields a real
epoch.

`ReencryptSnapshotFileSized` also returns `fileSize`, the destination data
file's length as written.
Re-encryption changes the length whenever the framing differs (plaintext to
encrypted, encrypted to plaintext, or a different nonce size), so record
`fileSize`, not the source's length, as the snapshot's `FileSize`. A
`waldb.ReencryptSized` hook returns the epoch and size, and the migrated record
carries both. The committed-not-durable failure returns `fileSize` with the
epoch.

`shardID`, `replicaID` and `index` are required: frames are bound to their
position through the AEAD context AAD, and there is no fallback for a caller
that omits them.

A nil barrier means a plaintext side. A non-nil but sealed barrier does not: it
means encryption is configured but unavailable, and the call returns
`ErrSnapshotBarrierSealed`. Reading an encrypted source under a sealed barrier
would copy ciphertext and record it as plaintext; a sealed destination would
durably downgrade a snapshot that must be encrypted.

The write is atomic and crash-safe: output goes to a temporary file in the
destination directory, is fsynced, renamed, and the directory chain is fsynced
before success. Any failure before the rename removes the temp file and leaves
both paths untouched. The exception is a failure after the rename, either writing
the new `snapshot.meta` or the directory fsync, which returns
`*SnapshotCommittedNotDurableError` with the real epoch and the destination's
`fileSize`.

Some destinations are refused with `*SnapshotDestinationError` before anything
is written. `srcPath` or `dstPath` not in clean form (`filepath.Clean` would
change it) matches `fs.ErrInvalid`. When `dstPath` is named `snapshot.dat` and
the source has a `snapshot.meta` beside it, a `dstPath` that already exists
matches `fs.ErrExist`, and a lookup of `dstPath` that fails for any reason other
than not-exist returns that failure. In each case `Path` names the refused path.
Re-key into a fresh directory.

In that same case the source is checked against its `snapshot.meta`, and a new
`snapshot.meta` for the re-encrypted data is written beside `dstPath`. In every
other case an existing `dstPath` is replaced and no `snapshot.meta` is written.

### Data removal

```go
func (h *Host) RemoveData(shardID, replicaID uint64) error
func (h *Host) SyncRemoveData(ctx context.Context, shardID, replicaID uint64) error
```

Removes all persistent data for a replica (log, snapshots, metadata) and retires
its replica ID on this host, across restarts: `StartShard` refuses it with
`*ReplicaRetiredError`, because its term, vote and any lease vote window it owed
are gone with its data and it could otherwise vote twice in one term. Rejoin
under a new replica ID. If the replica is loaded on this host it must be stopped
first, and the stop finished: a replica whose `StopShard` has not yet returned
is still refused, with `ErrShardNotReady` until it is unloaded and then with
`*ShardNotStoppedError` until its state machine has closed. A shard that is not loaded needs
nothing. `SyncRemoveData` behaves
identically, except that it first returns `ErrTimeout` or `ErrCanceled` for a
`ctx` that has already ended, and exists for naming consistency.

`RemoveData` does not delete the files an `sm.DiskStateMachine` wrote itself. The
`initialDir` passed to its `Open` belongs to the shard, not to one replica ID, so
a new replica of the shard on this host gets the same directory. Delete the state
machine's files after `RemoveData` returns and before you start the new replica.

**Errors:** `ErrClosed`, `*ShardNotStoppedError`, `ErrShardNotReady` (a
`StartShard` or `StopShard` for the shard is in progress), `ErrImportInProgress` (an
`ImportSnapshot`, a `RelocateReplica` or another `RemoveData` for the shard is in
progress), an error
matching `ErrInvalidOperation` when the replica's snapshot record lies outside every
replica layout or disagrees with its bootstrap record (below), a storage-step
error (the removal intent, the snapshot directory or a directory sync failed;
it names the step and path and wraps the underlying error), and LogDB errors.
Retry the two transient refusals. After a storage-step error, retry
`RemoveData`: the durable removal intent, written before anything is retired or
deleted, tells the retry which snapshot directory to finish removing.

`RemoveData` removes the one snapshot directory the replica's records agree on.
A release before v1.0.0 let a replica that had snapshotted under one `DataDir`
restart under another: the bootstrap record then states the new `DataDir` while
the snapshot record still points into the old tree. `RemoveData` refuses that
replica with an error matching `ErrInvalidOperation` that names the shard,
replica, bootstrap and snapshot directories, before anything is retired, deleted or recorded,
rather than report success while a snapshot remains. `StartShard` refuses the
same replica with `*SnapshotOutsideDataDirError` and reads nothing from either
tree. To repair, copy the replica's tree from the directory holding the error's
`SnapshotDir` into the `DataDir` the bootstrap record states, call
`RelocateReplica` with that `DataDir`, and start the replica. To remove it
later, stop the replica and wait until the stop has finished (`StopShard` has
returned) before calling `RemoveData`, which then removes the one tree the
records name. No record references the old tree any
more, so it can be deleted.

### Relocating a replica

```go
func (h *Host) RelocateReplica(shardID, replicaID uint64, dataDir string) (RelocateResult, error)

type RelocateResult struct {
	Changed              bool   // false: the records already named dataDir; nothing was written
	PreviousDataDir      string // the bootstrap record's DataDir before the call (without one, the DataDir whose tree holds the snapshot)
	PreviousSnapshotPath string // the snapshot record's path before the call ("" without one)
	SnapshotPath         string // the snapshot record's path after the call
}
```

Records that a stopped replica's data now lives under `dataDir`, after the
operator has made an independent copy of it there. The original stays in
place until the relocated replica has started and caught up with the shard:
the call holds the copy's snapshot to the recorded one byte for byte, and
refuses with `ErrInvalidOperation` when the original is gone and with
`ErrRelocateStale` when the two differ. `dataDir` is the shard `Config.DataDir`
the replica will start with; `""` selects the snapshot tree under the host's
`NodeHostDir`, which is how a replica of a host whose `NodeHostDir` moved is
repaired. The call moves the snapshot directory's records only: the replica's
log stays in the host's `WALDir`, which is never copied or moved, and a host
reopened on a new `NodeHostDir` is opened with the same `WALDir` as before. The call finds the snapshot the record names at the same place under
`dataDir`, checks it as `StartShard` would (artifact checksum and recorded
size) and against the original, flushes it, its directories and every new
directory above `dataDir` to disk, and then rewrites the bootstrap
`DataDir` and the snapshot path in one atomic log record. Where the new path
passes symbolic links, it also flushes the directories between `dataDir` and the
first link, the directory that holds each link and the directories above the
link's target, up to the filesystem root for an
absolute target; a directory it cannot open or flush refuses the call. It copies, moves and
deletes nothing, apart from plaintext scratch files a crashed decrypt left in
the old tree. Remove the old directory only once every replica whose
records name it has been relocated, started from its new place and caught
up: a `NodeHostDir` holds the snapshots of every shard without a `DataDir`,
and each of their relocations needs its original. A `dataDir` (or, for `""`, a `NodeHostDir`)
inside the old one, or containing it, is refused with `ErrInvalidOperation`:
removing the original would remove the copy. The old directory is the one that
holds the recorded snapshot and, for a replica with a bootstrap record, also its
recorded `DataDir`; a recorded `DataDir` of `""` stands for the host's present
`NodeHostDir`, so a replica without a snapshot cannot move to a directory inside
it either. (No record names a `NodeHostDir` the host used before: with no
snapshot, do not choose a directory inside that one.) So is a change of the recorded
`DataDir` between `""` and the `snapshots` directory of that `NodeHostDir`, in
either direction: both select the same snapshot tree, nothing was copied, and
removing the old directory would remove the live data. Keep the recorded
`DataDir`, or copy to a separate directory. A separate directory whose snapshot
tree or snapshot files are symbolic links to the old one, into it, or through it
to a place outside is refused for the same reason: a link that lies in the old
directory is removed with it. A replica without a bootstrap
record has no recorded `DataDir` to change, so either name is accepted for the
tree it already lies in; there is then no old directory to remove. The same
holds for any replica when `dataDir` is only a second name of its old directory:
the records take the new name and nothing has moved, so do not remove the
directory. The check compares the path names and the directories they lead
to, and follows the new path link by link (at most 40 links), so a symbolic link or, on a filesystem that ignores case, another spelling does not
hide the old directory; a directory it cannot look up refuses the call. It does
not recognise a directory inside the old one that is mounted at a second place
(a bind mount): name such a directory by its place in the old one.

The call is idempotent: when the records already name `dataDir` and the same
replica directory it returns `Changed: false` and writes nothing, so a
deployment can make it before every start. Even then it refuses, with
`ErrInvalidOperation`, a path to the replica's files that has more than 40
symbolic links or a link cycle. A replica with neither a bootstrap
record nor a snapshot record naming a file is unchanged too (nothing is
written to a log that holds no record of the replica), unless the snapshot tree
under `dataDir` holds a snapshot of the replica: the host is then open on
another log than the replica's, and the call refuses with `ErrInvalidOperation`.
Unchanged too is a snapshot path in no layout this release writes that lies inside the shard's
snapshot tree under `dataDir` (or `NodeHostDir`), when `dataDir` equals the
recorded `DataDir` (or the replica has no bootstrap record): `StartShard`
accepts exactly those. The call never answers unchanged for a replica the
start refuses. A replica that
joined before joins were recorded has a snapshot record and no bootstrap
record: the call moves its snapshot path alone, reports the `DataDir` whose
tree held the snapshot as `PreviousDataDir`, and creates no bootstrap record. A process killed during the call
leaves either the old records or the new ones: the replica starts from the
directory the records name and `StartShard` refuses the other. A log I/O error
from the call does not say which: the record may have reached the disk before
the failure. Call again once the log is healthy (after a restart if it was
poisoned); `Changed: false` then means the first call took.

`StartShard` refuses a replica whose recorded snapshot lies in another tree than
its `Config.DataDir` (or `NodeHostDir`) selects with
`*SnapshotOutsideDataDirError`, which matches `ErrInvalidOperation`, and a
replica started under another `DataDir` than its bootstrap record states. Both
errors name `RelocateReplica`, and both refusals come before anything is read
from either directory. A `NodeHostDir` or `DataDir` that reaches the recorded
snapshot directory through a symbolic link or a bind mount is not a move and
starts, as long as `Config.DataDir` equals the `DataDir` in the bootstrap record;
one written differently is refused even when both name the same directory. A recorded snapshot path in no layout this
release writes starts only when it lies inside the shard's snapshot tree under
that `DataDir` (or `NodeHostDir`); elsewhere it is refused the same way.

**Errors:** `ErrClosed`; `ErrInvalidOperation` for a host without a LogDB;
`*ShardNotStoppedError` while the replica runs, or its state machine is still
closing after a stop; `ErrShardNotReady` while a `StartShard` for the shard is in
progress, or a `StopShard` has not yet unloaded the replica;
`ErrImportInProgress` while an `ImportSnapshot`, a `RemoveData` or another
`RelocateReplica` for the shard runs; `*ReplicaRetiredError`
for a replica `RemoveData` retired; LogDB errors; and `*RelocateReplicaError`,
which names the step and path and wraps the cause. It matches
`ErrInvalidOperation` for a pending `RemoveData`, a relative `dataDir`, a
snapshot of a replica the host's log has no record of, a
`dataDir` that is not a directory, old and new directories nested in each other
or sharing one snapshot tree, a new tree that links to the old directory, into it or through it, a new path
of more than 40 symbolic links, a
snapshot path in no known layout moved to another `DataDir`, or one outside the
shard's snapshot tree under `dataDir` (it then also wraps the
`*SnapshotOutsideDataDirError` `StartShard` would return). It matches
`ErrRelocateStale` when the recorded snapshot is not under `dataDir`, its
content differs from the original, or its `snapshot.meta` names another replica,
index or term than the log records, no encryption epoch, or one below the one the log records or
above one its frames are sealed under (copy the directory again and retry; a
snapshot the engine rebuilt under a newer epoch than its record relocates); otherwise it wraps the error of the integrity check,
the flush, or a `Stat` (for example `fs.ErrNotExist` for a missing `dataDir`).
No refusal changes any record.

### Replica management

```go
func (h *Host) StopReplica(shardID, replicaID uint64) error
func (h *Host) RequestCompaction(shardID, replicaID uint64) error
func (h *Host) HasNodeInfo(shardID, replicaID uint64) bool
```

`StopReplica` checks that `replicaID` is this host's replica of the shard (a
host runs at most one) and then stops the shard. `RequestCompaction` runs the
LogDB's segment garbage collection for the pair: it deletes WAL files that hold
only entries a snapshot has already released. It takes no snapshot and drops no
further entries. Both return `ErrClosed`, or `*ReplicaNotFoundError`
when the loaded replica has a different ID. `StopReplica` returns `ErrShardNotFound` for a shard that is not loaded, and
otherwise whatever `StopShard` returns. `RequestCompaction` returns
`ErrShardPaused` on a paused shard. On a shard that is
not loaded it is not an error: it runs segment garbage collection for the pair, so
the `StopShard`, `RemoveData`, `RequestCompaction` sequence succeeds. It never
compacts a stopped replica's live log.

`HasNodeInfo` reports whether LogDB holds bootstrap information for the pair. It
returns false when the host is closed, the lookup fails, or the replica was
never bootstrapped here or was removed. It asks for the bootstrap record, not
whether the store lists the pair: a store may list a pair it holds only a
compaction floor for, and lists one it holds only a snapshot or a stored state
for. A replica that joined and whose data is older than its bootstrap record
reads false until its first `StartShard` on this host writes the record.

### Log access

```go
func (h *Host) LogReader(shardID uint64) (ReadonlyLogReader, error)
func (h *Host) QueryRaftLog(ctx context.Context, shardID uint64, firstIndex uint64, lastIndex uint64, maxSize uint64) ([]proto.Entry, error)
func (h *Host) LogRange(shardID uint64) (LogRange, error)
```

`LogReader` returns a read-only view of the shard's log (range and node
state). `LogRange` returns the first and last available indices. Both return
`ErrClosed` or `ErrShardNotFound`.

`QueryRaftLog` returns entries from `firstIndex` on, in the half-open range
`[firstIndex, lastIndex)`, read from the local LogDB with no leadership
requirement. It stops before the entry that would take the total past `maxSize`,
but always returns at least one, and it returns at most 34,952 entries per call.
A short result is not an error: continue from the index after the last one
returned.

**Errors:** `ErrClosed` (the host is closed or the shard is stopping),
`ErrShardNotFound`, `ErrInvalidRange` (`firstIndex >= lastIndex` or
`maxSize == 0`), `ErrShardPaused`, `ErrBarrierSealed`, `ErrCanceled` /
`ErrTimeout` from `ctx`, and LogDB errors such as `logdb.ErrCompacted`
(`firstIndex` is compacted) and `logdb.ErrUnavailable` (`lastIndex` is past the
end of the log).

### Diagnostics

```go
func (h *Host) DiagPipelineState(shardID uint64) (PipelineDiag, error)
func (h *Host) DiagRaftState(shardID uint64) (RaftStateDiag, error)
func (h *Host) DiagRemotes(shardID uint64) (RemotesDiag, error)
func (h *Host) DiagShardGates(shardID uint64) (ShardGatesDiag, error)

type PipelineDiag struct {
	CommitPending    bool
	ProposalQueueLen int
	InboxLen         int
	PendingProposals int
}

type RaftStateDiag struct {
	Term, Committed, Processed, LastIndex uint64
	PendingMessages                       int
	State                                 string
}

type RemotesDiag struct {
	Text string
}

type ShardGatesDiag struct {
	Recovering, Saving bool
	ApplyInFlight      int64
}
```

For incident response, not monitoring. Each returns `ErrClosed` on a closed
host and `ErrShardNotReady` when the shard is not loaded on this host. The structs carry JSON tags, so they can be
logged or served as they are.

`DiagPipelineState` shows commit queuing, proposal queue depth, inbox backlog
and the proposals the host is still waiting to resolve; the four fields are read
one after another, not atomically together. `DiagRaftState` shows term, commit
index, processed index, last index, outbound message count and `State`, a
human-readable role with its timers (`leader(hb=1 et=4)`), followed by
`self-removed` or `unreadable-log-denials=N` when they apply. `DiagRaftState` and
`DiagRemotes` read the snapshot the step worker publishes each tick; the first
call enables publication, so it reports `(diagnostics warming up)`.
`RemotesDiag.Text` renders the leader's view of each remote, and is
`not leader` elsewhere, including on a paused replica, on a failed one and on
one held on a log write the sealed barrier refused; use `ShardInfo.Replicas` for
the same state structured. On a failed replica `DiagRaftState` keeps the last
state published before the failure. A failed replica publishes nothing more, so
when none was published before, it stays at `(diagnostics warming up)`.
Neither `State` nor `Text` is a format to parse.

`DiagShardGates` reports the two gates that suspend state machine work. While
`Recovering` is true the state machine is being replaced by a received
snapshot: the replica applies nothing, though it keeps voting and replicating.
While `Saving` is true a snapshot capture has quiesced applies. `ApplyInFlight`
is the drain counter both gates wait on. Both states also appear in
`ShardInfo.Health`.

### Shutdown

#### Drain

```go
func (h *Host) Drain() error
func (h *Host) IsDraining() bool
```

`Drain` enters drain mode: new proposals, reads, session operations and config
changes are rejected with `ErrDraining`, and in-flight work may finish. It blocks
until pending proposals, reads and snapshots complete, or returns
`ErrShutdownTimeout` when `ShutdownTimeout` expires. There is one drain attempt:
a concurrent caller waits for it and gets the same result, and a later call
returns the recorded result at once. A `Close` that starts during the wait
shortens it to its own deadline. Once `Close` has completed, `Drain` returns
`ErrClosed`.

Drain is irreversible; a host that must accept proposals again has to be
recreated. The wait is event-driven off a pending-operation counter.

#### Close

```go
func (h *Host) Close() error
```

Shuts the host down. Shutdown always runs to completion. The returned error is
the `errors.Join` of everything that failed: an incomplete drain, each state
machine's `Close`, the LogDB `Close`, each barrier `Seal` and the release of the
`NodeHostDir` lock. `errors.Is` reaches each cause.

Treat a non-nil return as a durability signal. For an on-disk state machine its
`Close` is the backing store's final flush, so this is the last chance to learn
that writes were lost.

A concurrent or repeated `Close` blocks until the running shutdown finishes, then
returns the same error.

`Close` waits for a `StopShard` or `StopReplica` already running when it began.
The stopped state machine's `Close` error is returned to the stop's caller and
joined into `Close`'s result. It also cancels an `ImportSnapshot` already
running, which returns `ErrClosed`, and waits for it before it releases
`NodeHostDir`. A reader blocked in `Read` holds `Close` until `Read` returns. A
snapshot send still running when the engine stops is waited for with no
timeout; it ends when it completes or a chunk deadline passes, so a large send
that keeps making progress holds `Close` for the whole transfer, and `Close`
logs a WARN once the wait passes 2 seconds.

Because `Close` waits for these, it must not be called from an
`OnNodeUnloaded` or `OnNodeDeleted` listener, from a state machine's `Close`, or
from an import's reader: each runs inside the stop, `RemoveData` or import that
`Close` waits for, so both wait for each other and neither returns.

Order: mark the host closed and fire `OnNodeHostShuttingDown` (first caller
only), hand off leadership of the shards this host leads that have another
voter and are not paused, drain (`ShutdownTimeout` bounds the hand-off and the
drain together), stop key rotation, stop the pending-request sweeper, end every
leader-executed request (a local caller that still waits gets `ErrStopped`,
one whose handler has already ended can still get its reply or a
`*LeaderHandlerError`, and every running handler, for local and remote callers,
sees its `ctx` end and is waited for), stop the engine, drain in-flight snapshot sends, stop the transport, fail pending
requests with `ErrClosed`, close state machines, wait for running `RemoveData`
calls, close LogDB, seal the host-wide barrier and every per-shard barrier the
resolver returned (each once), release the `NodeHostDir` lock.

A proposal or read that Raft has not taken yet when the hand-off begins ends
with `ErrTransferInProgress`, not `ErrClosed`. The same call made again on this
host returns `ErrClosed`; send it to the shard's new leader.

The engine stops before the transport because its step workers are the only
producers of snapshot sends; stopping them first means the send drain races no
new sends while the transport is still up.

## RequestState

```go
type RequestState struct { /* unexported fields */ }
```

Tracks one asynchronous request. Returned by `Propose`, `ProposeWithSession`,
`ReadIndex`, `RequestSnapshot`, `CloseSession` and the async membership calls.

Lifecycle:

1. taken from a `sync.Pool` with its result channel (capacity 1) allocated
2. registered in the shard's pending map under a random 64-bit request key
3. completed: an engine callback sends exactly one `RequestResult`
4. released: the caller calls `Release()`

A `RequestState` is for one goroutine; share it only with external
synchronization.

```go
func (rs *RequestState) Result() (RequestResult, error)
func (rs *RequestState) Wait(ctx context.Context) (RequestResult, error)
func (rs *RequestState) ResultC() <-chan RequestResult
func (rs *RequestState) CommittedC() <-chan RequestResult
func (rs *RequestState) ApplyResultC() <-chan RequestResult
func (rs *RequestState) Release()
func (rs *RequestState) Key() uint64
func (rs *RequestState) Deadline() time.Time
```

- `Result` blocks until completion or the request's deadline (`ErrTimeout`). The
  deadline is the one of the originating context; a context without one gets five
  minutes, or one hour for `RequestSnapshot`. Called after the deadline it returns
  `ErrTimeout` even if the result has arrived; read `ResultC` for it. After
  `Release` it returns `ErrReleased`.
- `Wait` blocks until completion or the end of `ctx`. When `ctx` ends first the
  error is `ErrTimeout` or `ErrCanceled`, wrapped in `*MaybeAppliedError` when the
  request may already have reached Raft. Prefer it to a `select` on `ResultC` and
  `ctx.Done()`, which loses that distinction. After `Release` it does not return
  `ErrReleased`; it waits until `ctx` ends.
- `ResultC` receives exactly one result, for `select`-based use. It is nil after
  release.
- `CommittedC` receives an early notification once the entry is durable in the
  local WAL, with `Value` 0 and nil `Data`, because the state machine has not
  applied it. It fires only when `HostConfig.NotifyCommit` is on. It is nil
  after release. A failure never sends on `CommittedC`: errors arrive only on
  `ResultC`, so a request that fails before its entry is persisted locally
  never signals `CommittedC`, and a `select` on `CommittedC` alone waits for
  it forever. A notification on `CommittedC` does not rule out a later error
  on `ResultC`.
- `ApplyResultC` returns the same channel as `ResultC`, for readability when both
  appear in one `select`.
- Call `Release` exactly once. The object is pooled, so a second call, later
  or concurrent, is a use-after-free: once the first call has recycled the
  object for a new request, nothing tells the stale call from that request's
  own. The object returns to the pool only once the
  caller has released it and every pending-map reference is gone, so a `Sync*` caller
  that times out and releases while the request is still registered cannot have
  a stale result delivered into a recycled object.

`NewRequestStatePool()` returns the `sync.Pool` each shard uses, exported so an
embedder building its own request plumbing can reuse the pooling. Ordinary
callers never need it.

## RequestResult

```go
type RequestResult struct {
    Value uint64 // from sm.Result
    Data  []byte // from sm.Result
    Err   error  // non-nil on failure
}
```

For proposals, `Value` and `Data` come from the state machine's `Update`. For
`ReadIndex`, `Value` is the confirmed read index. For snapshots, `Value` is the
snapshot index. On failure `Err` carries the error (`*NotLeaderError`,
`ErrAborted`, `ErrTimeout`, `ErrReadIndexNotReady`, `ErrSessionExpired`, ...).
Classify it with `MaybeApplied`, `Temporary` and `NotLeader`.

## Sessions

Sessions give at-most-once proposal semantics. The session manager keys on
`(clientID, seriesID)` to detect retransmissions, so a retry after an ambiguous
failure applies the command once. Session state is replicated, and expiry is
measured in applied log entries, so every replica expires the same session at
the same index.

Sessions are unavailable on shards backed by an `sm.DiskStateMachine`; see
[Sessions and on-disk state machines](#sessions-and-on-disk-state-machines).

### Session type

```go
type Session struct { /* unexported fields */ }

func NewSession(shardID, clientID uint64) *Session
func NewSessionWithOwner(shardID, clientID, ownerID uint64) *Session
func NewNoOPSession(shardID uint64) *Session

func (s *Session) ShardID() uint64
func (s *Session) ClientID() uint64
func (s *Session) SeriesID() uint64
func (s *Session) OwnerID() uint64
func (s *Session) RespondedTo() uint64
func (s *Session) IsNoOPSession() bool
```

Fields are unexported so deduplication cannot be broken by mutation.

`NewSession` creates a tracked session. The client ID must be neither zero, which
is reserved for no-op sessions, nor `sm.ResultSessionExpired`, which a
registration's apply answer would be mistaken for. The session must be
registered through Raft before use.

`NewSessionWithOwner` declares a principal, so the session counts against the
shard's replicated `MaxSessionsPerOwner`. An `ownerID` of zero is the same as
`NewSession`. The owner is whatever the embedder decides identifies a principal:
a tenant ID, an account number, a hash of an authenticated subject. This library
authenticates nodes, not clients, and cannot derive it. The cap is only as
trustworthy as the embedder's own authentication: a caller free to choose any
`ownerID` can evade it.

`NewNoOPSession` creates a session with client ID 0 that bypasses deduplication.

### Registration

```go
func (h *Host) NewSession(ctx context.Context, shardID uint64) (*Session, error)
func (h *Host) NewSessionWithOwner(ctx context.Context, shardID, ownerID uint64) (*Session, error)
```

1. Draw a client ID from `crypto/rand`, rejecting the reserved values zero and
   `sm.ResultSessionExpired`.
2. Set `seriesID = SeriesIDForRegister`.
3. Propose the registration through Raft and wait until it is applied.
4. Check the result carries the expected client ID.
5. Set `seriesID = SeriesIDFirstProposal`.

Zero is rejected because it is the "no session" marker on the wire. A session
minted with it would be a no-op session that looked registered, and at-most-once
delivery would be silently off. `sm.ResultSessionExpired` is rejected because a
registration answers with the client ID, so that ID would read as an expired
session. If the CSPRNG returns a rejected ID on every attempt, the call fails
with `ErrEntropyDegenerate` instead of looping.

**Errors:** `ErrClosed`, `ErrDraining`, `ErrShardNotFound`,
`ErrShardNotReady`, `ErrShardFailed`, `ErrShardPaused`, `ErrBarrierSealed`,
`ErrSessionsUnsupportedOnDisk`, `ErrInvalidOperation` (unwrapped, before anything
is proposed, on a witness or on a replica the membership lists as a witness although it was started as a full replica), `*NotLeaderError`, `ErrBusy` / `ErrSystemBusy`,
`ErrDropped`, `ErrTimeout` / `ErrCanceled` from `ctx`, `*HostInitError` (field
`session_rand`, wrapping `ErrEntropyDegenerate` or the random source's read
error), and
`*SessionError` wrapping `ErrInvalidOperation` when the
registration was refused (the owner, or the shard, is at its session cap).
The per-owner cap is a replicated refusal: every replica reaches it from the log.

```go
func (h *Host) RegisterSession(ctx context.Context, session *Session) (*Session, error)
```

Registers a pre-created session through Raft, keeping its client ID. Used by
adapters that choose client IDs themselves. The client ID must be neither of the
reserved values, zero and `sm.ResultSessionExpired`. On success it is ready for
proposals. **Errors:** those of `NewSession`, `ErrInvalidSession` for a nil
session, and `*SessionError` wrapping `ErrInvalidSession` for either reserved
client ID. The `ErrInvalidOperation` refusal on a witness or a mismatched replica
leaves the session as it was.

```go
func (h *Host) CloseSession(ctx context.Context, shardID uint64, session *Session) (*RequestState, error)
```

Proposes unregistration (`seriesID = SeriesIDForUnregister`). The
`RequestState` resolves when it is applied. **Errors:** `ErrClosed`,
`ErrDraining`, `ErrShardNotFound`, `ErrSessionsUnsupportedOnDisk`,
`ErrInvalidOperation` (nil session; or a witness, or a replica the membership lists as a witness although it was started as a full replica, with the session left as it was), `ErrInvalidSession` (wrong
shard, or a no-op session), `ErrShardPaused`, `ErrBarrierSealed`, `*NotLeaderError`, `ErrTimeout` /
`ErrCanceled` when `ctx` has already ended, and the other submission errors of
`Propose`.

```go
func (h *Host) NoOPSession(shardID uint64) *Session
```

Returns a no-op session (client ID 0). It bypasses deduplication, so use it only
for idempotent operations. It needs no registration. `ProposeWithSession`
refuses it with `ErrInvalidSession`: it stands for a sessionless `Propose` or
`SyncPropose`, and exists for callers that model a no-op session explicitly and
route it to that path themselves. On an `sm.DiskStateMachine` shard the
sessionless path is the only way to propose.

### Constants and methods

| Constant | Value | Use |
|---|---|---|
| `SeriesIDForRegister` | `math.MaxUint64 - 1` | register sentinel |
| `SeriesIDForUnregister` | `math.MaxUint64` | unregister sentinel |
| `SeriesIDFirstProposal` | `1` | first normal proposal |

```go
func (s *Session) PrepareForPropose()
func (s *Session) ProposalCompleted()
func (s *Session) PrepareForRegister()
func (s *Session) PrepareForUnregister()
func (s *Session) SetRespondedTo(seriesID uint64)
func (s *Session) ValidForSessionOp(shardID uint64) bool
func (s *Session) ValidForProposal(shardID uint64) bool
```

`PrepareForPropose` sets the series to `SeriesIDFirstProposal`.
`ProposalCompleted` advances the series and `respondedTo` after a proposal.
`PrepareForRegister` and `PrepareForUnregister` set the sentinel series.
`SetRespondedTo` raises the highest acknowledged series and never lowers it. The
host does not call it, and `ProposalCompleted` already advances the value; you
need it only when driving the lifecycle by hand.

`ValidForSessionOp` is true when the session belongs to the shard and is not a
no-op session. `ValidForProposal` additionally requires the series to be in the
normal range (at least `SeriesIDFirstProposal` and not a sentinel; a session
never registered, or not prepared, is still at 0) and `respondedTo <= seriesID`.

## Membership

```go
type Membership struct {
    ConfigChangeID uint64              // log index of the config change that produced this
    Nodes          map[uint64]string   // voters, replicaID -> address
    Observers      map[uint64]string   // non-voting
    Witnesses      map[uint64]string   // voting, no state machine
    Removed        map[uint64]struct{} // removal tombstones

    // Replicated witness policy. Changed via Host.RequestUpdateWitnessPolicy.
    MaxWitnesses               uint64 // 0 = no explicit cap
    RequireFullReplicaMajority bool

    // Replicated session policy, seeded from the founders' Config.
    // No config change alters these afterwards.
    SessionExpiryEntries uint64
    MaxTotalSessions     uint64
    MaxResponsesPerSession uint64
    MaxSessionsPerOwner  uint64

    // Committed wire version every replica sends at. 0 = never switched,
    // read as the previous version.
    WireVersion uint64

    // Committed node identities: replicaID -> NodeIdentity() value.
    Identities map[uint64]string

    // Identity deny-list: removed replicaID -> the identity it held.
    RemovedIdentities map[uint64]string
}

func NewMembership() *Membership
func (m *Membership) ConfigChangeIndex() uint64 // returns ConfigChangeID
```

The committed membership of a shard, returned by `SyncGetShardMembership` and
`ShardMembership`. `NewMembership` returns a value with every map
initialized.

**`WireVersion` only moves forward.** The leader switches it on its own once every
member runs a build that reads the newer version, and it never moves back.

**Session policy is replicated.** A replica evaluating the limits from its own
configuration would expire different sessions at different log indexes and
silently diverge, so the founders' values are committed at bootstrap and every
replica reads the shard's copy. They are exposed so you can see what the shard
committed. A replica whose `Config` disagrees with the committed policy does not
run: a restart gets `ErrSessionPolicyMismatch` from `StartShard`, naming the
setting and both values, and a joining replica that learns the policy later
fails its shard with it (`ShardFailedInfo.Err`). Set the `Config` back to the
committed values. All four fields are 0 on a shard bootstrapped before the
policy was recorded; there each replica applies its own `Config`.

`MaxResponsesPerSession` is the response-cache depth: how many cached results one
session keeps for duplicate detection. It does not limit sessions.
`MaxSessionsPerOwner` is the per-principal session cap and `MaxTotalSessions`
the shard-wide one.

**`RemovedIdentities` is the identity deny-list.** A committed removal tombstones
the identity the removed replica held, not only its replica ID, and nothing ever
evicts it. Every replica refuses traffic from that keypair whatever replica ID
it presents, and an add that would bind it again fails with
`ErrRemovedMemberIdentity`. A replica removed without a committed identity has
no entry.

**`Identities` is complete on any shard bootstrapped behind a transport**: every
member of `Nodes`, `Observers` and `Witnesses` appears, because admission
requires it. A member missing from the map has every message refused
(`missing_identity`); that configuration can only come from data written without
the requirement, or from a host started `WithoutTransport()`.

## Errors

### Classification helpers

Do not re-derive "is this retryable?" from the sentinel list; three helpers
answer it:

```go
func MaybeApplied(err error) bool
func Temporary(err error) bool
func NotLeader(err error) (replicaID uint64, ok bool)
```

All three use `errors.Is` / `errors.As`, so wrapped errors classify correctly. A
nil error is none of the three.

**Check `MaybeApplied` first.** It reports whether the request had already
been handed to Raft when it failed, so the entry may still commit and apply.
`Temporary` answers "is a retry reasonable?", not "did it happen?". Retrying
such a request without a client session can apply the command twice, because
an unsessioned proposal carries client ID 0 and nothing deduplicates it.

Every failure delivered to a proposal, config change or session operation
after the hand-off is wrapped in `*MaybeAppliedError`, which preserves every
`errors.Is`, `errors.As`, `Temporary` and `NotLeader` result:

- leadership moved after the step worker took it from the shard's proposal
  queue (`*NotLeaderError`); one still queued is left pending, and the step
  worker forwards it under the new leader or refuses it definitely;
- the caller's wait ended: its context's deadline or cancellation in a `Sync*`
  call (`ErrTimeout`, `ErrCanceled`), the request's own deadline in
  `RequestState.Result` (`ErrTimeout`), or the host's deadline sweep
  (`ErrTimeout`);
- the shard was stopped (`ErrAborted`), the host closed (`ErrClosed`), or the
  shard halted (`ErrShardFailed`) while it was pending;
- the leader could not persist it (`*SaveStateError`; Replicate is sent before
  the local persist, so followers may already hold it);
- its committed entry failed to commit or apply (`*CommitError`,
  `*ApplyError`, or a state-machine panic matching `ErrShardFailed`); a reload
  replays the committed entry.

A proposal is handed to Raft when the step worker takes it from the shard's
proposal queue. The caller's own wait (`Sync*`, `RequestState.Result`) is
classified by the same rule as every other failure. A failure that provably happened before that is definite and
never wrapped: the admission checks (`ErrShardFailed`, `ErrClosed`, `ErrBusy`
and the rest), a full proposal queue (`ErrDropped`), a proposal still queued
when its shard halted or stopped (the queue is closed first, so it can never
be taken), and a batch Raft refused before appending it (`*NotLeaderError` with no known leader,
`ErrTransferInProgress`, `ErrRejected` for a config change while another is
pending or before the leader has committed an entry of its own term). Reads append nothing and
are never wrapped.

**`Temporary`** reports whether the identical request can succeed on retry once
a transient condition clears, with no operator or caller action. It is true for
exactly: `ErrBusy` (and so `ErrSystemBusy`, which is a `*BusyError`),
`ErrTimeout`, `ErrAborted`, `ErrDropped`, `ErrShardNotStarted`,
`ErrShardNotReady`, `ErrNotLeader`, `ErrReadIndexNotReady`, `ErrNoLeader`,
`ErrLeadershipChanged`, `ErrSnapshotInProgress`, `ErrImportInProgress`, `ErrTransferInProgress`,
`ErrSessionBusy`, `ErrShardPaused`. A pause is an operator window that
`ResumeShard` ends, unlike a sealed barrier, which needs the operator to act.

**Everything else is permanent, including errors this package did not produce.**
Retrying a permanent failure turns one bad request into sustained load. Some
look retryable and are not:

| Excluded | Why |
|---|---|
| `ErrCanceled` | the caller's own decision. A deadline that elapses server-side surfaces as `ErrTimeout`, which is temporary |
| `ErrDraining` | a one-way move into shutdown. Retry a different host |
| `ErrStaleConfigChange` | the identical request fails forever. Re-read membership and build a new request |
| `ErrSessionLimitExceeded` | clearing depends on `SessionExpiryEntries` and on clients closing sessions; a retry loop against a leaking client spins forever |
| `ErrBarrierSealed` | needs an operator unseal |
| `ErrShardBarrierUnresolved` | may mean "tenant not provisioned yet" (clears) or "misconfigured" (never clears), and the error cannot tell which |
| `ErrDiskFull`, `ErrLogDBWrite` | storage faults needing operator action |
| `ErrShardFailed` | the failure latch does not reset on its own |

**`NotLeader`** returns `ok == true` for any not-leader error, the bare
`ErrNotLeader` or a `*NotLeaderError`. `replicaID` is the leader this replica
believes is current, or 0 when unknown: treat `(0, true)` as "retry, but find
the leader yourself". Every not-leader error is also `Temporary`, so gate the
retry loop on `Temporary` and use `NotLeader` only to pick a target.

```go
for {
    _, err := host.SyncPropose(ctx, shardID, cmd)
    if err == nil {
        return nil
    }
    if quicraft.MaybeApplied(err) {
        // The entry may already be in the log. Retrying an unsessioned
        // proposal here can double-apply it: use a session, or verify.
        return err
    }
    if !quicraft.Temporary(err) {
        return err
    }
    if leaderID, ok := quicraft.NotLeader(err); ok && leaderID != 0 {
        redirect(leaderID)
    }
    // back off, then retry
}
```

### Sentinel errors

Match with `errors.Is`. Sentinels declared in this package have the
`"quicraft:"` prefix; those re-exported from another package have that prefix
too or the package's own (`"raft:"`, `"engine:"`, `"transport:"`, `"fsutil:"`,
`"quicraft/seal:"`). A re-export is the
same value the internal package returns, so it matches through any wrapping.

Host and request lifecycle:

| Error | Returned when |
|---|---|
| `ErrClosed` | the Host is closed; `StartShard` during a drain; also a local read whose shard `StopShard` closed while it waited, or a proposal or membership change that found its shard stopped |
| `ErrDraining` | new work submitted during drain |
| `ErrStopped` | the shard or engine stopped underneath an in-progress snapshot save or recovery, the shard or host stopped while an `ExecuteOnLeader` request waited, or the shard stopped before a queued proposal reached Raft |
| `ErrShutdownTimeout` | drain exceeded `ShutdownTimeout` |
| `ErrAtRestEncryptionUnspecified` | `NewHost` was given no at-rest encryption choice |
| `ErrAtRestEncryptionConflict` | `WithoutEncryption` combined with `WithBarrier` |
| `ErrDirLocked` | `NewHost`: another live host holds `NodeHostDir` or `WALDir` |
| `ErrHostIdentityMismatch` | `NewHost`: `NodeHostDir` records a different `DeploymentID` |
| `ErrNextWireWindowOutsideTest` | `WithNextWireWindow` outside a test binary. Sentinel form of `*NextWireWindowOutsideTestError` |

Request outcome:

| Error | Returned when |
|---|---|
| `ErrTimeout` | the request deadline expired |
| `ErrCanceled` | the request was canceled through its context |
| `ErrRejected` | the proposal was rejected, for example a config change already in progress, or one asked of a leader that has not committed an entry of its term |
| `ErrAborted` | `StopShard` ended the pending request, or a snapshot save met a config change that is committed but not yet applied. A leadership change gives `*NotLeaderError` instead |
| `ErrDropped` | the request was dropped before it reached Raft: queue overflow or shutdown, or a proposal, ReadIndex or read result an engine worker took out of the shard and could not hand on because user code it ran (a metrics collector, a callback, a logger) panicked or called `runtime.Goexit`. Never `MaybeApplied` |
| `ErrReleased` | `Result` on a released `RequestState` |

Shard state:

| Error | Returned when |
|---|---|
| `ErrShardNotFound` | the shard is not loaded on this Host |
| `ErrShardNotStarted` | declared, and `Temporary`, but not returned by any `Host` method; a shard still starting answers `ErrShardNotReady` |
| `ErrShardNotReady` | the shard is initializing or starting, or `StartShard` or `RemoveData` came before `StopShard` had finished |
| `ErrShardAlreadyExists` | `StartShard` for a running shard |
| `ErrShardNotStopped` | `RemoveData` or `RelocateReplica` on a loaded shard, or one still stopping |
| `ErrReplicaRetired` | `StartShard` or `RelocateReplica` of a replica ID `RemoveData` retired; `ImportSnapshot` only when the removal ran while the import was starting |
| `ErrImportInProgress` | `StartShard`, `RemoveData` or `RelocateReplica` while an `ImportSnapshot`, a `RemoveData` or a `RelocateReplica` of the shard runs |
| `ErrRelocateStale` | `RelocateReplica` to a directory that does not hold the recorded snapshot |
| `ErrShardFailed` | the shard's failure latch tripped. A `*SMPanicError` matches it |
| `ErrReplicaNotFound` | the replica ID does not match the replica on this host, or the `RequestLeaderTransfer` target is not a member |
| `ErrInvalidShardHealth` | `ShardHealth.UnmarshalJSON` got an unrecognized value |

Backpressure and leadership:

| Error | Returned when |
|---|---|
| `ErrBusy` | the per-shard in-memory log exceeded `MaxInMemLogSize`, the snapshot pool is full, or the leader was already executing 1024 remote `ExecuteOnLeader` requests |
| `ErrSystemBusy` | the global limit `MaxTotalInMemLogSize` was exceeded, a read queue is full, or the shard's queue had no room for a membership change or a leadership transfer. It is a `*BusyError`, so `errors.Is(err, ErrBusy)` is also true |
| `ErrDiskFull` | usage of the WAL's filesystem reached 90% of `MaxWALDiskSize` |
| `ErrNotLeader` | sentinel form of `*NotLeaderError` |
| `ErrReadIndexNotReady` | the leader has no committed entry in its current term |
| `ErrTransferInProgress` | a leadership transfer is under way; raised before the entry enters the log |

Leader-executed requests (see [Leader-executed requests](#leader-executed-requests)):

| Error | Returned when |
|---|---|
| `ErrNoLeader` | cause inside a `*LeaderUnavailableError`: `ctx` ended while the shard had no known leader |
| `ErrLeadershipChanged` | cause inside a `*LeaderUnavailableError`: `ctx` ended while leadership was moving and no leader of a later term answered |
| `ErrLeaderHandlerNotRegistered` | the shard's leader has no `LeaderHandler` for the shard. That leader did not run the request; an attempt under an earlier term may have |

Validation:

| Error | Returned when |
|---|---|
| `ErrInvalidConfig` | `StartShard` with a zero `ShardID` or `ReplicaID`, or a nil `create`. Every other config failure is a typed error from `pkg/config`; see [Validation errors](#validation-errors) |
| `ErrInvalidOperation` | invalid for the current state, such as a witness read or propose |
| `ErrInvalidSMType` | `CreateFunc` returned a type implementing none of the SM interfaces |
| `ErrInvalidSession` | wrong shard, a no-op session used for a session operation, or a session not prepared for proposals |
| `ErrSessionBusy` | the session already has a proposal in flight |
| `ErrInvalidRange` | log query with `firstIndex >= lastIndex` or `maxSize == 0` |
| `ErrInvalidMember` | sentinel form of `*InvalidMemberError` |
| `ErrInvalidNodeIdentity` | `CloseMemberConnections` was given a string that is not `"spki:"` and 64 hex digits |
| `ErrEntryTooLarge` | sentinel form of `*EntryTooLargeError` |
| `ErrStaleConfigChange` | sentinel form of `*StaleConfigChangeError` |
| `ErrNonVotingRoleInMembers` | sentinel form of `*NonVotingRoleInMembersError` |
| `ErrInvalidSnapshotOption` | sentinel form of `*SnapshotOptionError` |
| `ErrRecoveredTermUnknown` | an on-disk SM's recovered applied index has no resolvable Raft term. Seeding term 0 would let the replica grant a vote to every candidate, so the start fails |

Membership policy (re-exported from the internal Raft package; the full set is
in [Membership validation errors](#membership-validation-errors)):
`ErrTooManyWitnesses`, `ErrBreaksFullReplicaMajority`,
`ErrRemoveLastFullReplica`, `ErrNodeNotFound`, `ErrNodeAlreadyExists`,
`ErrNodeRemoved`, `ErrRemoveLastVoter`, `ErrTooManyVotingMembers`,
`ErrZeroReplicaID`, `ErrEmptyAddress`, `ErrMemberIdentityRequired`,
`ErrRemovedMemberIdentity`, `ErrDuplicateMemberAddress`,
`ErrDuplicateMemberIdentity`.

Certificate exclusivity (re-exported from the internal transport package):
`ErrSharedPeerCertificate`, the sentinel form of `*SharedPeerCertificateError`.

Peer verification (`WithPeerVerifier`, `WithPeerAuthenticator`):

| Error | Returned when |
|---|---|
| `ErrNilPeerVerifier` | `NewHost` was given a nil verifier |
| `ErrPeerVerifierWithoutTransport` | the option combined with `WithoutTransport` |
| `ErrNilPeerAuthenticator` | `NewHost` was given a nil authenticator |
| `ErrPeerAuthenticatorWithoutTransport` | the option combined with `WithoutTransport` |
| `ErrPeerHookConflict` | `NewHost` was given both options |
| `ErrPeerVerification` | sentinel form of `*PeerVerificationError` |

`PeerVerificationReason` names the step that refused the peer. With a
`PeerAuthenticator`, a proof below is a request or an authenticator:

| Reason | Meaning |
|---|---|
| `PeerVerificationNoProof` | the peer sent no proof frame, another frame first, an empty proof or a malformed frame |
| `PeerVerificationHookRefused` | this node's `Verify` refused the peer's proof |
| `PeerVerificationProveFailed` | this node's `Prove`, `Begin`, `Request` or `Authenticate` returned an error, nothing, or a proof over its limit |
| `PeerVerificationProofTooLarge` | the peer's frame declares a proof over its limit |
| `PeerVerificationUnknownVersion` | the peer's proof carries another version than this node's hook: the other kind of hook, or a version this build does not know |
| `PeerVerificationTimedOut` | the exchange did not finish in time |
| `PeerVerificationRefusedByPeer` | the peer closed the connection because it refused this node's proof |
| `PeerVerificationNoBinding` | the TLS state gave no exporter value or no verified peer chain or, with a `PeerAuthenticator`, names no local certificate |

Sessions:

| Error | Returned when |
|---|---|
| `ErrSessionLimitExceeded` | declared but not returned by any `Host` method: a registration refused at the shard-wide or per-owner cap surfaces as a `*SessionError` wrapping `ErrInvalidOperation`. `ErrTooManySessions` is an alias for the same value |
| `ErrSessionNotFound` | declared but not returned by any `Host` method |
| `ErrSessionExpired` | sentinel form of `*SessionExpiredError` |
| `ErrSessionAlreadyExists` | declared but not returned by any `Host` method |
| `ErrResponseLimitExceeded` | declared but not returned by any `Host` method |
| `ErrSessionPolicyMismatch` | the replica's session settings disagree with the shard's committed policy (`StartShard`, or `ShardFailedInfo.Err` for a joining replica) |
| `ErrSessionsUnsupportedOnDisk` | any session entry point on an `sm.DiskStateMachine` shard |
| `ErrEntropyDegenerate` | the system CSPRNG returned the rejected value on every attempt while minting a client ID |

Snapshots:

| Error | Returned when |
|---|---|
| `ErrSnapshotNotFound` | no snapshot available |
| `ErrSnapshotInProgress` | the shard's snapshot slot is taken |
| `ErrSnapshotRecoveryFailed` | restoring a snapshot failed. Produced as `*SnapshotFailedError` with `Recovery` set |
| `ErrSnapshotTooLarge` | sentinel form of `*SnapshotTooLargeError` |
| `ErrSnapshotSizeMismatch` | the file size on disk does not match the `FileSize` in the message or in the snapshot's LogDB record |
| `ErrSnapshotCorrupt` | a corrupt or oversized frame length during decryption, or data that does not match the length and hash recorded in `snapshot.meta` or the export trailer. A `*SnapshotMetaInvalidError` matches it |
| `ErrSnapshotDestinationRecorded` | a received snapshot's directory is the one LogDB records as this replica's live snapshot |
| `ErrSnapshotBarrierSealed` | a snapshot could not be written because the shard's barrier is configured but sealed |
| `ErrSnapshotEncryptedBarrierUnavailable` | an encrypted snapshot could not be read because no barrier is configured for the shard or it is sealed |
| `ErrImportLayoutUnknown` | sentinel form of `*ImportLayoutUnknownError` |
| `ErrImportDataDirMismatch` | sentinel form of `*ImportDataDirMismatchError` |
| `ErrImportSnapshotDirExists` | sentinel form of `*ImportSnapshotDirExistsError` |
| `ErrImportMembershipInvalid` | sentinel form of `*ImportMembershipInvalidError` |
| `ErrImportMembershipUnsafe` | sentinel form of `*ImportMembershipUnsafeError` |

Encryption and storage:

| Error | Returned when |
|---|---|
| `ErrBarrierSealed` | encrypt or decrypt while the barrier is sealed. Re-exported from `pkg/seal` |
| `ErrShardPaused` | any client call on a shard paused by `PauseShard`. `Temporary` |
| `ErrBarrierNotInit` | the barrier has no sealing strategy, or `EmergencySeal` on a host with no host-wide barrier. Re-exported from `pkg/seal` |
| `ErrDecryptionFailed` | corrupted ciphertext or wrong key. Re-exported from `pkg/seal` |
| `ErrBarrierPlaintextLogDB` | `WithBarrier` over a supplied LogDB that would store plaintext |
| `ErrShardBarriersPlaintextWAL` | `WithShardBarriers` over a LogDB that would store plaintext |
| `ErrShardBarrierUnresolved` | the per-shard resolver returned nil and there is no declared host-wide route (`WithBarrier` or `WithoutEncryption`) |
| `ErrShardBarrierLogDBMismatch` | the LogDB stores this shard under a different barrier than the resolver returned |
| `ErrLogDBWrite` | `StartShard` could not save the shard's bootstrap record. A batch that could not be saved gives `*SaveStateError` |
| `ErrDecompressionBomb` | a decompressed payload exceeds `proto.MaxEntrySize` (8 MiB, not configurable). Proposals in the failed batch receive it; `ShardFailedInfo.Err` is a `*ApplyError` wrapping it |

Engine, Raft and transport causes. These reach a caller inside a failed
proposal's `*ApplyError` or `*CommitError`, inside `ShardFailedInfo.Err`, or
inside a `*HostInitError`, and are re-exported so they can be matched. The errors
of a certificate reload are listed under [Live mTLS reload](#live-mtls-reload):

| Error | Returned when |
|---|---|
| `ErrApplyGap` | a committed batch did not start at the entry after the last applied one. Cause inside `*ApplyError` |
| `ErrCorruptConfigEntry` | a committed config change or bootstrap membership entry does not decode. Cause inside `*CommitError`, or `HostInitError` `config_replay` / `membership_reconstruct` |
| `ErrSnapshotMetaCorrupt` | sentinel form of `*SnapshotMetaInvalidError` (which also matches `ErrSnapshotCorrupt`). `HostInitError` `snapshot_integrity`, or a failed recovery |
| `ErrScratchNotUnlinked` | sentinel form of `*ScratchUnlinkError`. `HostInitError` `snapshot_decrypt`, or a failed recovery |
| `ErrUnsupportedSnapshotCompression` | the snapshot record names a compression this binary cannot read. `HostInitError` `snapshot_compression`, or a failed recovery |
| `ErrEntropyUnavailable` | crypto/rand could not seed the Raft peer. `HostInitError` `peer` |
| `ErrCACertificateParse` | sentinel form of `*CACertificateParseError`. `HostInitError` `transport`; also inside `*MTLSReloadError` from `ReloadMTLS` |
| `ErrInvalidCertKeyPair` | a pre-built `MTLSConfig.Certificate` whose leaf does not parse. `HostInitError` `transport` |

### Structured error types

Each type below implements `error`; those with an `Err` field implement
`Unwrap()`.

| Type | Fields | Meaning |
|---|---|---|
| `NotLeaderError` | `ShardID`, `LeaderID` (0 if unknown), `LeaderAddress` (empty if unknown, and always when leadership moved while the request was pending) | Returned by membership calls and `RequestLeaderTransfer` on a non-leader, by `Propose` and `ReadIndex` when no leader is known, and to requests pending when leadership moves. Matches `ErrNotLeader`. Prefer `NotLeader(err)`, which also matches the bare sentinel |
| `LeaderUnavailableError` | `ShardID`, `Cause`, `Err` | `ExecuteOnLeader`'s `ctx`, or the five-minute bound of a `ctx` without a deadline, ended before a leader answered. `Unwrap() []error` returns `Cause` (`ErrNoLeader` or `ErrLeadershipChanged`) and `Err` (`ErrTimeout` or `ErrCanceled`), so `errors.Is` matches both and `Temporary` is true |
| `LeaderHandlerError` | `ShardID`, `LeaderID`, `Term`, `Message` | The leader's `LeaderHandler` ran and failed, panicked, ended its goroutine with `runtime.Goexit`, or returned a reply over the payload limit. The request was executed, by `LeaderID` under `Term`. `Message` is the error text, which is all that crosses the transport. No `Unwrap` |
| `EntryTooLargeError` | `Size`, `MaxSize` | `len(cmd)` exceeded the effective limit; `MaxSize` is that limit. Matches `ErrEntryTooLarge` |
| `BusyError` | `ShardID`, `CurrentSize`, `MaxSize`, unexported message | Per-shard rate limit. `ErrSystemBusy` is itself a `*BusyError`, so one `errors.Is(err, ErrBusy)` catches both limiters |
| `SessionError` | `ClientID`, `Op` (always "register"), `Err` | A session registration failed: `ErrInvalidOperation` when the shard refused the registration (shard full, owner at its cap, or the client ID already registered), `ErrInvalidSession` when `RegisterSession` was given a zero client ID or the reserved `sm.ResultSessionExpired`. A client ID that could not be minted is a `*HostInitError` wrapping `ErrEntropyDegenerate` instead. A witness, or a replica the membership lists as a witness although it was started as a full replica, refuses with a bare `ErrInvalidOperation` before anything is proposed, not a `SessionError` |
| `SessionExpiredError` | `ShardID`, `ClientID` | A session-managed proposal named a client ID whose session is no longer registered. Matches `ErrSessionExpired` |
| `ShardNotStoppedError` | `ShardID`, `ReplicaID` | `RemoveData` on a running shard. Matches `ErrShardNotStopped` |
| `ReplicaNotFoundError` | `ShardID`, `ReplicaID` | The replica ID does not match the local replica (`StopReplica`, `RequestCompaction`) or names no member (`RequestLeaderTransfer`). Matches `ErrReplicaNotFound` |
| `ReplicaRetiredError` | `ShardID`, `ReplicaID` | `StartShard` or `RelocateReplica` of a retired replica ID; `ImportSnapshot` only when the removal ran while the import was starting. Matches `ErrReplicaRetired` |
| `RelocateReplicaError` | `ShardID`, `ReplicaID`, `Op`, `Path`, `Err` | `RelocateReplica` could not check the new directory, or it does not qualify; see [Relocating a replica](#relocating-a-replica) |
| `SnapshotOutsideDataDirError` | `ShardID`, `ReplicaID`, `RecordedDir`, `ConfiguredDir` | `StartShard` of a replica whose recorded snapshot lies in another tree than the Config selects. Matches `ErrInvalidOperation` |
| `StaleConfigChangeError` | `ShardID`, `Expected`, `Got` | The `configChangeIndex` guard failed. Matches `ErrStaleConfigChange`. Re-read membership; the identical request fails forever |
| `HostInitError` | `Field`, `Err` | A component failed in `NewHost` or `StartShard`; `Field` names it. Session registration also returns one, `session_rand`, when no client ID could be drawn, and membership calls return one with `Field` `witness_policy` or `config_change_marshal`. `Err` is a public value: a stdlib or `pkg/logdb`/`pkg/proto`/`pkg/config` error, the state machine's own error, or one of the re-exports in this section (for example `snapshot_integrity` carries `*SnapshotMetaInvalidError` or `ErrSnapshotSizeMismatch`, `snapshot_decrypt` a `*SnapshotEncryptError`, `transport` a `*CACertificateParseError` or `ErrInvalidCertKeyPair`) |
| `SnapshotSendError` | `ShardID`, `ReplicaID`, `Op`, `Err` | A snapshot send failed; `Op` names the step |
| `SnapshotReceiveError` | `ShardID`, `ReplicaID`, `Op`, `Err` | A snapshot receive failed; `Op` names the step |
| `SnapshotChunkError` | `ChunkID`, `ChunkCount`, `Reason` | Cause inside a `SnapshotReceiveError` with `Op` "validate": the delivered chunks are not one snapshot |
| `SnapshotSizeMismatchError` | `Declared`, `Actual` | Cause inside a `SnapshotReceiveError` with `Op` "validate": the reassembled bytes do not add up to the declared `FileSize`. Matches `ErrSnapshotSizeMismatch` |
| `SnapshotFailedError` | `ShardID`, `ReplicaID`, `Recovery`, `Err` | A snapshot save or recovery failed. Matches `ErrSnapshotRecoveryFailed` when `Recovery` is true |
| `SnapshotTooLargeError` | `ShardID`, `MaxSize` | Matches `ErrSnapshotTooLarge` |
| `SnapshotArtifactError` | `Reason`, `Err` | An export artifact's header is malformed or its data fails the trailer check |
| `SnapshotOptionError` | `Field`, `Reason` | From `SnapshotOption.Validate`. Matches `ErrInvalidSnapshotOption` |
| `SnapshotCommittedNotDurableError` | `Path`, `Epoch`, `Err` | `ReencryptSnapshotFile` failed after the rename: writing the new `snapshot.meta` or the directory fsync. Record `Epoch` (dropping it lets the next purge orphan the artifact's key) and the `fileSize` returned beside it as the record's `FileSize`, and treat the migration as unverified |
| `SnapshotDestinationError` | `Path`, `Err` | `ReencryptSnapshotFile` refused a path before writing anything: `Err` is `fs.ErrExist` (the destination already exists beside a source `snapshot.meta`), `fs.ErrInvalid` (a path not in clean form), or the destination lookup's failure. See [ReencryptSnapshotFile](#reencryptsnapshotfile) |
| `UnauthorizedMessageError` | `ShardID`, `From`, `MsgType` | An inbound Raft message failed shard-membership authorization |
| `TypeAssertionError` | `Context`, `ExpectedType`, `ActualValue` | An internal type assertion failed |
| `LoopPanicError` | `LoopName`, `Value`, `Stack` | A recovered panic from a goroutine loop, with its stack |
| `EmptyMembersError` | `ShardID` | `join=false` with an empty `members` map, a restart too |
| `SelfNotInMembersError` | `ShardID`, `ReplicaID` | The local replica is not in the initial members |
| `InvalidMemberError` | `ShardID`, `ReplicaID`, `Address`, `Reason` | A member or identity failed validation; see `StartShard`. Matches `ErrInvalidMember` |
| `NonVotingRoleInMembersError` | `ShardID`, `ReplicaID`, `Role` ("witness" or "observer") | A witness or observer named in the bootstrap members. Matches `ErrNonVotingRoleInMembers` |
| `MaybeAppliedError` | `Err` | The request reached Raft before failing; see `MaybeApplied` |
| `BootstrapEntryMissingError` | `Index`, `EntryType` | The log holds something other than the founding configuration at the bootstrap index. The log is damaged. Do not restore this replica's data from a backup, and do not start it again under its old replica ID, on empty storage either: it may have acknowledged entries or cast votes that it no longer holds. Remove it from the shard and add a new replica with a new replica ID and a new key ([Replace a replica whose storage is lost](user.md#replace-a-replica-whose-storage-is-lost)). If the shard has lost its majority, use the [quorum-loss runbook](engineering.md#runbook-recovering-a-shard-that-has-lost-quorum). Rebuilding membership from the `members` map would drop witnesses, observers, tombstones, identities and replicated policy |
| `CorruptConfigEntryError` | `ShardID`, `Index`, `Kind`, `Err` | A committed configuration entry failed to decode. Surfaced through the shard's failure path, not returned from a call |
| `ApplyError` | `ShardID`, `ReplicaID`, `Err` | A batch failed to apply: the state machine's own error, a `*DecompressError`, `ErrDecompressionBomb` or `ErrApplyGap`. Returned to the batch's proposals and delivered as `ShardFailedInfo.Err`. Does not match `ErrShardFailed` |
| `SMPanicError` | `ShardID`, `ReplicaID`, `Value`, `Stack` | The state machine panicked during apply or snapshot recovery. `ShardFailedInfo.Err`; matches `ErrShardFailed`. An apply panic's batch proposals receive it, wrapped in `*MaybeAppliedError`, so `errors.As` reaches it and `errors.Is(err, ErrShardFailed)` holds |
| `SnapshotSavePanicError` | `ShardID`, `ReplicaID`, `Value`, `Stack` | The state machine panicked in `SaveSnapshot`. The shard is not failed (a save only reads the state machine), so it does not match `ErrShardFailed`. A `SyncRequestSnapshot` caller gets it as the `Err` of a save `*SnapshotFailedError`; `OnSnapshotRejected` fires |
| `SaveStateError` | `ShardID`, `ReplicaID`, `Err` | A batch could not be persisted to the LogDB. Returned to the batch's proposals and delivered as `ShardFailedInfo.Err` |
| `CommitError` | `ShardID`, `ReplicaID`, `Err` | A persisted batch could not be committed (log reader refusal, `ErrCorruptConfigEntry`). Returned to the batch's proposals and delivered as `ShardFailedInfo.Err` |
| `WorkerPanicError` | `WorkerID`, `WorkerType`, `Value`, `Stack` | A step worker panicked during a snapshot install. `ShardFailedInfo.Err` |
| `SnapshotError` | `ShardID`, `ReplicaID`, `Save`, `Err` | A snapshot save or recovery failed in the snapshot pool. `ShardFailedInfo.Err` for a recovery that failed once `RecoverFromSnapshot` was invoked; a recovery that failed before it is rejected (`OnSnapshotRejected`, with it as `SnapshotInfo.Err`) and re-driven, and only the last rejected attempt fails the shard, as the cause of a `*SnapshotRecoveryExhaustedError`; a failed save fires no `OnShardFailed`, and a `SyncRequestSnapshot` caller gets either failure as `*SnapshotFailedError` |
| `SnapshotRecoveryBehindError` | `ShardID`, `ReplicaID`, `SnapshotIndex`, `Committed`, `Processed` | A recovery was abandoned because the Raft log never reached the snapshot index. The state machine was not touched, so the recovery is rejected (`OnSnapshotRejected` with it as `SnapshotInfo.Err`) and re-driven |
| `SnapshotRecoveryPanicError` | `ShardID`, `ReplicaID`, `Value`, `Stack` | A recovery panicked before `RecoverFromSnapshot` was invoked. The state machine was not touched, so it does not match `ErrShardFailed`: the recovery is rejected (`OnSnapshotRejected` with it as `SnapshotInfo.Err`) and re-driven |
| `SnapshotRecoveryExhaustedError` | `ShardID`, `ReplicaID`, `SnapshotIndex`, `Attempts`, `Err` | Every attempt to recover a snapshot the Raft log adopted was rejected before the restore began, over one continuous episode of holding entries, so the shard was failed. `Attempts` counts the whole episode, whatever snapshot each attempt was made against; `SnapshotIndex` is the snapshot of the last attempt, and `Err` its cause, reachable with `errors.Is`/`errors.As`. `ShardFailedInfo.Err` |
| `SnapshotEncryptError` | `Op`, `Err` | A snapshot frame could not be encrypted or decrypted; `ErrSnapshotCorrupt` for a damaged artifact. `HostInitError` `snapshot_decrypt`, or inside `*SnapshotError` |
| `SnapshotMetaInvalidError` | `Dir`, `Err` | A recorded snapshot's `snapshot.meta` cannot vouch for its data. Matches `ErrSnapshotCorrupt` and `ErrSnapshotMetaCorrupt` |
| `ScratchUnlinkError` | `Path`, `Err` | A decrypt scratch file could not be unlinked. Matches `ErrScratchNotUnlinked` |
| `DecompressError` | `Err` | A committed entry's payload does not decode. Cause inside `*ApplyError` |
| `CACertificateParseError` | `Reason`, `Err` | With `RevocationConfig` set, the CA bundle has an unparseable block, no certificate, or no issuer. Matches `ErrCACertificateParse` |
| `InvalidShardHealthError` | `Value` | `ShardHealth.UnmarshalJSON` got an unrecognized string. Matches `ErrInvalidShardHealth` |
| `ImportLayoutUnknownError` | `ShardID`, `ReplicaID` | see [ImportSnapshot](#importsnapshot) |
| `ImportDataDirMismatchError` | `ShardID`, `ReplicaID`, `Declared`, `Recorded` | see [ImportSnapshot](#importsnapshot) |
| `ImportSnapshotDirExistsError` | `ShardID`, `ReplicaID`, `Index`, `Dir` | see [ImportSnapshot](#importsnapshot) |
| `ImportSnapshotOutOfDateError` | `ShardID`, `ReplicaID`, `Index`, `Recorded` | matches `logdb.ErrSnapshotOutOfDate` |
| `ImportMembershipInvalidError` | `ShardID`, `ReplicaID`, `Reason` | see [ImportSnapshot](#importsnapshot) |
| `ImportMembershipUnsafeError` | `ShardID`, `ReplicaID`, `Reason` | `WithImportMembership` named more replicas than the importing one, or the replica's log goes past the snapshot. Nothing is written. Matches `ErrImportMembershipUnsafe`; see [ImportSnapshot](#importsnapshot) |
| `ImportWireVersionError` | `ShardID`, `ReplicaID`, `WireVersion`, `Local` | The artifact's membership commits a wire version outside `Local`, this host's `WireWindow`. Nothing is written. Matches `proto.ErrUnsupportedVersion` |
| `WireVersionMismatchError` | `ShardID`, `From`, `PeerBinVer`, `PeerMaxBinVer`, `HasPeerMaxBinVer`, `Local`, `Source`, `Frame`, `PeerFrameVersion`, `LocalFrameCurrent`, `LocalFramePrevious` | A peer's wire versions are outside `Local`, this host's `WireWindow`, so its batches are dropped until it comes back inside. Logged at WARN; no `Host` method returns it. `HasPeerMaxBinVer` is false when the batch was too short to carry `PeerMaxBinVer`. When the transport refused the traffic, `Source` is the peer's address and `ShardID` and `From` are 0; `Frame` is true when the frame header's version was refused, and only then are the last three fields set. Matches `proto.ErrUnsupportedVersion` |
| `NextWireWindowOutsideTestError` | none | `NewHost` with `WithNextWireWindow` outside a test binary |
| `PeerVerificationError` | `Remote`, `Inbound`, `Reason`, `Err` | A peer refused by the [verification hook](../quic-transport/api.md#peer-verification) on one connection. `Inbound` is true when this node accepted the connection. Delivered as `ConnectionInfo.Err` of `OnPeerVerificationFailed`. Matches `ErrPeerVerification` |

## Metrics

### MetricsCollector

```go
type MetricsCollector interface {
    RaftMetrics
    LogDBMetrics
    TransportMetrics
    SecurityMetrics

    RegisterShard(shardID uint64)
    UnregisterShard(shardID uint64)
}
```

Passed to `WithMetrics`. Each component receives only its sub-interface:
`RaftMetrics` to the engine, `TransportMetrics` to the transport,
`LogDBMetrics` to the WAL `NewHost` opens (a LogDB you supply gets none from
`WithMetrics`). `RegisterShard` and `UnregisterShard` let an
implementation pre-bind per-shard metrics at shard start instead of looking up
labels on every hot-path call.

`RaftMetrics` (10 methods):

| Method | Signature |
|---|---|
| `ObserveProposalLatency` | `(shardID uint64, d time.Duration)` |
| `ObserveCommitLatency` | `(shardID uint64, d time.Duration)` |
| `ObserveApplyLatency` | `(shardID uint64, d time.Duration)` |
| `ObserveReadIndexLatency` | `(shardID uint64, d time.Duration)` |
| `IncProposalDropped` | `(shardID uint64)` |
| `ObserveProposalBatchSize` | `(shardID uint64, size int)` |
| `ObserveCommitBatchSize` | `(size int)` |
| `IncElection` | `(shardID uint64)` |
| `IncSnapshot` | `(shardID uint64)` |
| `IncPiggybackCommit` | `(shardID uint64)` |

`ObserveReadIndexLatency` covers the whole ReadIndex round-trip: the heartbeat
quorum plus any wait for the state machine. A piggyback commit is one the commit
worker detected and applied in the same cycle. `ObserveCommitLatency` covers the
step worker's hand-off to the end of the durable local log save, not the quorum
wait. `ObserveApplyLatency` covers the state machine's apply calls, not the wait
in the apply queue. `ObserveCommitBatchSize` counts the shard updates in one
commit-worker save, not log entries.

`LogDBMetrics` (4 methods): `ObserveWriteLatency(d time.Duration)`,
`ObserveFsyncLatency(d time.Duration)`, `ObserveCompactionLatency(d
time.Duration)`, `IncWriteBytes(n int64)`.

`TransportMetrics` (7 methods):

| Method | Signature |
|---|---|
| `ObserveSendLatency` | `(d time.Duration)` |
| `IncMessagesSent` | `(shardID, to uint64, msgType uint64)` |
| `IncMessagesReceived` | `(shardID, from uint64, msgType uint64)` |
| `IncSnapshotsSent` | `(shardID uint64, bytes int64, d time.Duration)` |
| `IncSnapshotsReceived` | `(shardID uint64, bytes int64, d time.Duration)` |
| `IncSnapshotsRejected` | `(shardID uint64, reason string)` |
| `IncMessagesDropped` | `(shardID, to uint64, reason string)` |

Both `reason` arguments come from closed sets fixed by the transport. Treat them
as labels and never derive new values from them.

| Method | `reason` values |
|---|---|
| `IncSnapshotsRejected` | `shutdown`, `concurrency_limit`, `memory_budget`, `liveness`, `malformed`, `io_error`, `policy`, `unauthorized`, `not_accepting` |
| `IncMessagesDropped` | `unresolved_target`, `queue_full`, `stream_unavailable`, `write_failed`, `marshal_failed`, `protocol_violation`, `unsendable`, `peer_rejected`, `identity_mismatch` |

A transfer cut short by the sender or the network counts as `io_error`, and one
cut short by a shutdown of this host as `shutdown`. Both fire
`OnSnapshotRejected` with a nil `Err`.

`shardID` is 0 for a snapshot rejected before its sender was authorized, since
until then the shard ID is whatever the peer wrote. `shardID` and `to` are both
0 for `protocol_violation`.

Alert on `unsendable` and `peer_rejected` separately. `unsendable` is a message
no peer can accept (more entries than `proto.MaxEntriesPerMessage`, or larger
alone than a frame), refused before it is written, so retrying it unchanged
never succeeds. `peer_rejected` is a batch the peer's decoder refused with a
stream reset: the connection is fine and only the frame was unacceptable, which
usually means version skew.

`SecurityMetrics` (2 methods):

| Method | Signature |
|---|---|
| `IncUnauthorizedMessageDropped` | `(shardID, from uint64, reason string)` |
| `IncUnauthorizedSnapshotDropped` | `(shardID, from uint64)` |

Every increment is either a misconfigured cluster or an injection attempt by an
authenticated peer, so both need an alerting rule. `shardID` is 0 for a snapshot
naming a shard this host has not loaded.

| `reason` | Meaning |
|---|---|
| `unknown_member` | no configuration this replica holds (committed, pending in its own log, or `Config.MemberIdentities`) names the sender. Transient during a membership change. Persistent means this replica missed the change that added the sender: restart it with a map that names the leader |
| `identity_mismatch` | the strongest signal. Committed membership records an identity for the claimed replica and the connection presented another, so the sender does not hold that replica's key: a forged `From`, or a stale identity after a key change. Never routine |
| `missing_identity` | the shard records no identity for a replica the configuration names. Admission requires one behind a transport, so this configuration was written without that requirement; wipe and re-bootstrap |
| `refused_entry` | an authenticated member forwarded an entry the `WithMemberAdmission` check refused, or, with a check set, one of a type no member may forward. Counted once for each entry |
| `refused_leader` | the `WithMemberAdmission` check does not let the sender lead, and it sent a message only a candidate or a leader sends, one above this replica's term, or a snapshot. Beside a shard without a leader, the check refuses a member that must lead |
| `removed_replica` | the sender was removed from the shard |
| `removed_identity` | the connection presents an identity the shard has removed |
| `misrouted` | the message is addressed (`To`) to a different replica of a shard this host serves. A message for a shard this host has not loaded is dropped at DEBUG and counts no reason |

The sender's replica ID is never a label: it arrives unauthenticated, so an
attacker could mint unbounded series. It is in the drop log line.

### LogMemoryMetrics

```go
type LogMemoryMetrics interface {
    SetLogMemorySource(total func() uint64)
}
```

Optional interface of a collector that reports the bytes of log entries held in
memory. `NewHost` calls `SetLogMemorySource` once when the LogDB implements
`logdb.LogMemoryReporter`; the default WAL does. When that host closes it calls
`SetLogMemorySource(nil)`, so an implementation must accept nil. `total` is safe for concurrent
use and reads 0 after the host closes. The first host that installs its source on
a collector owns the gauge until it closes, and a later host on the same
collector installs nothing, so use one collector per host.
`PrometheusMetricsCollector` and `SampledMetricsCollector` implement it.

### Provided collectors

```go
type NoOpMetricsCollector struct{}

type SampledMetricsCollector struct {
    MetricsCollector
    SampleRate uint64 // inverse rate: 100 records 1 observation in 100
    // Has unexported fields.
}
func NewSampledMetricsCollector(inner MetricsCollector, sampleRate uint64) *SampledMetricsCollector

func NewPrometheusMetricsCollector() *PrometheusMetricsCollector
func NewPrometheusMetricsCollectorWithConfig(cfg config.MetricsConfig) *PrometheusMetricsCollector
```

`NoOpMetricsCollector`, `PrometheusMetricsCollector` and
`SampledMetricsCollector` implement every method of `MetricsCollector`.

`NoOpMetricsCollector` does nothing. Embed it and override selectively, which
also keeps your type compiling when a method is added.

`SampledMetricsCollector` thins the two hottest histogram observations, commit
latency and apply latency, to 1 in `SampleRate`; a `sampleRate` of 0 becomes
100. Counters are never sampled, because a sampled counter would make every
`rate()` built on it wrong. Each sampled metric has its own counter, so the
sampling decision for one never depends on calls to the other.

A caller-supplied collector is wrapped so a panic inside it cannot unwind an
engine worker. Panics are counted and logged at the first occurrence and then at
powers of two. `NoOpMetricsCollector` and an already-wrapped collector pass
through unwrapped.

`PrometheusMetricsCollector` registers every metric on its own
`prometheus.Registry` (`collector.Registry`), not the global default.
`NewPrometheusMetricsCollector` uses the zero `config.MetricsConfig`, so
`PerShardMetrics` is off and volume and latency telemetry aggregates to one
host-level series per metric. `NewPrometheusMetricsCollectorWithConfig` opts in
to a `shard_id` breakdown. The mode is fixed at construction, because a
Prometheus vector's label set is decided when the vector is built. The two
`*_detailed_total` series are emitted only when `collector.EnablePerMessageMetrics`
is set to true after construction; they are per-message on the hot path and
their label set is shard x peer x message type.

Metric names (`shard_id*` marks a label present only with `PerShardMetrics`;
the cardinality budget is in [user.md](user.md#metrics-cardinality)):

| Subsystem | Metric | Type | Labels |
|---|---|---|---|
| raft | `quicraft_raft_proposal_latency_seconds` | Histogram | `shard_id*` |
| raft | `quicraft_raft_commit_latency_seconds` | Histogram | `shard_id*` |
| raft | `quicraft_raft_apply_latency_seconds` | Histogram | `shard_id*` |
| raft | `quicraft_raft_read_index_latency_seconds` | Histogram | `shard_id*` |
| raft | `quicraft_raft_proposal_batch_size` | Histogram | `shard_id*` |
| raft | `quicraft_raft_snapshots_total` | Counter | `shard_id*` |
| raft | `quicraft_raft_piggyback_commits_total` | Counter | `shard_id*` |
| raft | `quicraft_raft_proposals_dropped_total` | Counter | `shard_id` |
| raft | `quicraft_raft_elections_total` | Counter | `shard_id` |
| raft | `quicraft_raft_commit_batch_size` | Histogram | none |
| logdb | `quicraft_logdb_write_latency_seconds` | Histogram | none |
| logdb | `quicraft_logdb_fsync_latency_seconds` | Histogram | none |
| logdb | `quicraft_logdb_compaction_latency_seconds` | Histogram | none |
| logdb | `quicraft_logdb_write_bytes_total` | Counter | none |
| logdb | `quicraft_logdb_memory_bytes` | Gauge | none |
| transport | `quicraft_transport_send_latency_seconds` | Histogram | none |
| transport | `quicraft_transport_messages_sent_total` | Counter | none |
| transport | `quicraft_transport_messages_received_total` | Counter | none |
| transport | `quicraft_transport_messages_sent_detailed_total` | Counter | `shard_id`, `to`, `msg_type` |
| transport | `quicraft_transport_messages_received_detailed_total` | Counter | `shard_id`, `from`, `msg_type` |
| transport | `quicraft_transport_snapshots_sent_total` | Counter | `shard_id*` |
| transport | `quicraft_transport_snapshots_sent_bytes` | Histogram | `shard_id*` |
| transport | `quicraft_transport_snapshots_received_total` | Counter | `shard_id*` |
| transport | `quicraft_transport_snapshots_received_bytes` | Histogram | `shard_id*` |
| transport | `quicraft_transport_messages_dropped_total` | Counter | `shard_id`, `reason` |
| transport | `quicraft_transport_snapshots_rejected_total` | Counter | `shard_id`, `reason` |
| security | `quicraft_security_unauthorized_messages_dropped_total` | Counter | `shard_id`, `reason` |
| security | `quicraft_security_unauthorized_snapshots_dropped_total` | Counter | `shard_id` |
| metrics | `quicraft_metrics_per_shard_enabled` | Gauge | none |

Latency buckets run from 100µs to 10s, batch-size buckets from 1 to 1024 in
powers of two, and snapshot byte buckets from 1 KiB to 1 GiB.

## Configuration

Package `config` (`pkg/config`). `NewHost` and `StartShard` call `SetDefaults`
and then `Validate`. Zero selects the default unless a row says otherwise.

These defaults are exported constants, each named `Default` plus the field name
except `DefaultMaxConcurrentSnapshotRecv`:

| Set | Constants |
|---|---|
| `Config` | `DefaultElectionRTT`, `DefaultHeartbeatRTT`, `DefaultSnapshotEntries`, `DefaultCompactionOverhead`, `DefaultMaxInMemLogSize`, `DefaultMaxEntrySize`, `DefaultMaxApplyEntrySize`, `DefaultMaxSnapshotSize`, `DefaultMaxResponsesPerSession`, `DefaultMaxTotalSessions`, `DefaultMaxSessionsPerOwner`, `DefaultSessionExpiryEntries` |
| `HostConfig` | `DefaultRTTMillisecond`, `DefaultNumWorkers` and `DefaultMaxApplyWorkers` (both 0, meaning `runtime.NumCPU()`), `DefaultCommitCBufferSize`, `DefaultShutdownTimeout`, `DefaultMaxTotalInMemLogSize`, `DefaultMaxSendQueueSize` |
| `TransportConfig` | `DefaultStreamPoolSize`, `DefaultMaxStreamPoolSize`, `DefaultMaxStreamsPerConnection`, `DefaultStreamReadIdleTimeout`, `DefaultMaxSnapshotReceiveRate`, `DefaultMaxConcurrentSnapshotRecv`, `DefaultMaxSnapshotReceiveMemory`, `DefaultMessageReceiveBudgetFrames`, `DefaultMaxDecompressedSize`, `DefaultMaxConnectionsPerIP`, `DefaultMaxIncomingConnections`, `DefaultSendBatchMaxSize`, `DefaultUDPRecvBufSize`, `DefaultUDPSendBufSize` |

### HostConfig

Source: `pkg/config/hostconfig.go`.

| Field | Type | Default | Description |
|---|---|---|---|
| `WALDir` | `string` | required | write-ahead log directory; the default WAL holds an exclusive lock on it (`WALDir/LOCK`) until `Close` |
| `NodeHostDir` | `string` | required | metadata, snapshots, host ID; held under an exclusive lock (`NodeHostDir/host.lock`) until `Close`, and bound to the `DeploymentID` it was first started with (`NodeHostDir/host.identity`) |
| `RaftAddress` | `string` | required | address peers dial |
| `ListenAddress` | `string` | required | local bind address (`host:port`) |
| `RTTMillisecond` | `uint64` | `200` | estimated round-trip time in ms; 1 to 60000 |
| `DeploymentID` | `uint64` | required, non-zero | cluster identity token. Not cryptographic; use a separate CA per cluster for cryptographic isolation |
| `AllowZeroDeploymentID` | `bool` | `false` | permits `DeploymentID == 0`, for development and tests |
| `HostID` | `string` | `""` | when empty, the ID in `NodeHostDir/host.id` is used; if that file is absent, a random 128-bit hex ID is generated and published there; an unreadable or malformed file fails `NewHost` with `*HostInitError` |
| `NumWorkers` | `uint64` | `runtime.NumCPU()` | workers per tier; Validate refuses a value above 4096, since each worker is a goroutine per tier with its own queues and shard partition |
| `MaxApplyWorkers` | `int` | `runtime.NumCPU()` | state machine `Update` calls one apply worker runs at once, across its shards; the host-wide bound is `NumWorkers * MaxApplyWorkers`, and one shard's updates always run one at a time |
| `CommitCBufferSize` | `int` | `64` | commit channel buffer per worker |
| `ShutdownTimeout` | `time.Duration` | `30s` | bounds `Drain`, and the leadership hand-off and drain inside `Close`; see below |
| `MaxWALDiskSize` | `uint64` | `0` (unlimited) | disk ceiling in bytes, compared with the used space of the whole filesystem that holds `WALDir`, not with the WAL's own size; see `OnLogDBDiskWarning` and `OnLogDBDiskFull` under [Event listener](#event-listener) |
| `NoSyncWAL` | `bool` | `false` | skip WAL `fdatasync`; testing only: outside a test binary `Validate` refuses it with `ErrNoSyncWALOutsideTest`; in one it logs a warning |
| `MaxTotalInMemLogSize` | `uint64` | `0` (disabled) | global rate limiter threshold in bytes; `config.NoLimit` sets no limit. When the shards together hold half of it, the shard holding the most log memory is asked for a snapshot, whatever its `SnapshotEntries`, unless it sets `SnapshotLogBytes = config.NoLimit` |
| `MaxSendQueueSize` | `uint64` | `0` (no limit) | maximum bytes of Raft messages queued for one peer. A message that would pass it is dropped and counted as `queue_full`, and Raft sends it again. An empty queue always takes one message. Heartbeats have their own queue and are not counted. `config.NoLimit` also sets no limit |
| `NotifyCommit` | `bool` | `false` | enables `RequestState.CommittedC()` |
| `EventListener` | `*EventListener` | `nil` | event callbacks; nil costs nothing |
| `TransportConfig` | `TransportConfig` | see below | transport tuning |
| `KeyRotationInterval` | `time.Duration` | `0` | scheduled barrier rotation; a non-zero value must be at least 1s |
| `MaxRetainedEpochs` | `uint64` | `0` (no purge after a rotation) | old barrier epochs kept after a rotation; a saved snapshot purges the epochs no retained data needs whatever the value ([Purge old DEKs](../seal-barrier/user.md#purge-old-deks)) |
| `LogConfig` | `LogConfig` | text, info | log format and level; see [Logging and other helpers](#logging-and-other-helpers) |

`KeyRotationInterval` of 0 disables only scheduled rotation. Rotation at the
NIST SP 800-38D AEAD invocation budget still runs whenever a barrier is
configured. 24 hours is a reasonable production value. It applies to the
`WithBarrier` barrier and is ignored otherwise. `Validate` warns when it is set
and `MaxRetainedEpochs` is 0.

`ShutdownTimeout` bounds `Drain`. In `Close` it bounds the leadership hand-off
and the drain together, and nothing after them. `Close` also waits, with no timeout, for
every in-flight `SM.Apply` to return, so a state machine that blocks in `Apply`
blocks `Close` indefinitely. Abandoning that wait would let `Close` return while
an apply goroutine still touches state the caller is about to free.

Apply is fail-fast and nothing configures that. The first `SM.Update` or
decompression error marks the shard failed, and `lastApplied` does not pass the
last entry applied, because advancing past a failed entry would diverge this
replica from its peers.

### Config (per shard)

Source: `pkg/config/config.go`.

| Field | Type | Default | Description |
|---|---|---|---|
| `ShardID` | `uint64` | required | shard identifier |
| `ReplicaID` | `uint64` | required | replica identifier within the shard; at most `math.MaxUint32`, because the proposal key packs it |
| `IsObserver` | `bool` | `false` | non-voting. Initial hint only; the committed membership decides |
| `IsWitness` | `bool` | `false` | voting, no state machine. Binding; join-only |
| `Witness` | `WitnessConfig` | zero value | seeds the replicated witness policy at bootstrap |
| `MemberIdentities` | `map[uint64]string` | `nil` | founders: every member's identity, identical on each. Joiners: the anchor. Entries beyond the members map are operator trust for the receive gate. Required behind a transport |
| `RequireMemberIdentities` | `bool` | set by the Host | true on every shard behind a transport: admission refuses an identity-less member. Validate-only; a committed entry is never refused on apply |
| `CheckQuorum` | `*bool` | nil = on | leader steps down on quorum loss. Always on: `false` is refused with `*ValidationError` |
| `PreVote` | `*bool` | nil = on | pre-vote extension. Disabling is unsafe and logged |
| `OrderedConfigChange` | `*bool` | nil = on | no effect: membership changes are always serialised (one at a time). `false` is accepted and logged |
| `ElectionRTT` | `uint64` | `10` | election timeout in `RTTMillisecond` multiples; at least 5 and at least `2 * HeartbeatRTT` |
| `HeartbeatRTT` | `uint64` | `1` | heartbeat interval in `RTTMillisecond` multiples |
| `SnapshotEntries` | `uint64` | `100000` | applied entries between automatic snapshots; must be greater than `CompactionOverhead`. `config.SnapshotsDisabled` turns off this trigger only; for manual snapshots only, also set `SnapshotLogBytes` to `config.NoLimit`. `HostConfig.MaxTotalInMemLogSize` can stay on: its trigger skips such a shard |
| `CompactionOverhead` | `uint64` | `5000` | entries kept after compaction; fewer when the log store implements `logdb.LogMemoryReporter` and they would hold more bytes than the log limits leave for them |
| `MaxInMemLogSize` | `uint64` | `0` (disabled) | per-shard rate limit in bytes; `config.NoLimit` sets no limit |
| `SnapshotLogBytes` | `uint64` | half of `MaxInMemLogSize` when that is a limit, otherwise `0` (off) | bytes the log store holds for the shard at which it asks for a snapshot; checked on apply and on every tick. `config.NoLimit` is off; any other value must be below a set `MaxInMemLogSize`. It triggers nothing when the log store does not implement `logdb.LogMemoryReporter`; keep `SnapshotEntries` on with such a store |
| `MaxProposalPayloadSize` | `uint64` | `8 MiB` | user-facing proposal cap; may not exceed `proto.MaxEntrySize` |
| `MaxEntrySize` | `uint64` | `8 MiB` | entry cap checked when an entry is proposed; may not exceed `proto.MaxEntrySize`, which is what bounds decompression on apply on every replica |
| `MaxApplyEntrySize` | `uint64` | `16711672` | entry bytes one outbound replication message carries; may not exceed `config.MaxReplicationPayloadBytes`, the most a frame can carry. Despite the name it does not bound an `SM.Update` batch, which a fixed internal 64 MiB limit governs |
| `MaxSnapshotSize` | `uint64` | `4 GiB` | maximum size of a snapshot this replica saves, after compression and before encryption. A received snapshot is held in memory and must also fit one sending host's share of `MaxSnapshotReceiveMemory` (512 MiB at the defaults), or it is refused on every attempt |
| `MaxResponsesPerSession` | `uint64` | `128` | cached responses per session. Bootstrap seed; replicated |
| `MaxTotalSessions` | `uint64` | `16384` | shard-wide session cap. Bootstrap seed; replicated |
| `MaxSessionsPerOwner` | `uint64` | `128` | per-owner session cap; `config.SessionsPerOwnerUnlimited` removes it. Bootstrap seed; replicated |
| `SessionExpiryEntries` | `uint64` | `100000` | inactivity threshold in log entries; a non-zero value must be at least 100. `config.SessionExpiryDisabled` turns expiry off. Bootstrap seed; replicated |
| `SnapshotCompressionType` | `CompressionType` | `NoCompression` | `NoCompression` or `Snappy` |
| `EntryCompressionType` | `CompressionType` | `NoCompression` | `NoCompression` or `Snappy` |
| `Quiesce` | `bool` | `false` | quiescence for idle shards |
| `ZeroCopyEntryCmd` | `bool` | `false` | `sm.Entry.Cmd` aliases an internal buffer; unsafe to retain past `Update` |
| `LeaseRead` | `bool` | `false` | lease-based reads (Raft PhD §6.4). Requires `CheckQuorum` |
| `MaxClockDrift` | `float64` | `0` (= 1%) | clock-rate drift between replicas the lease tolerates, as a fraction; the leader shortens its lease by it. Non-zero must lie in `[MaxClockDriftMin, MaxClockDriftMax]` = `[1e-6, 0.5]` |
| `DataDir` | `string` | `""` | absolute root for this shard's on-disk state machine data; empty places it under `NodeHostDir`. The Raft log stays in the host-wide LogDB |

`Config` methods: `SetDefaults`, `Validate`, `ValidateElectionTimeout(rttMillisecond uint64) error`,
`GetCheckQuorum`, `GetPreVote`, `GetOrderedConfigChange`.
`ValidateElectionTimeout` refuses an `ElectionRTT` whose product with the tick
length overflows a `time.Duration`; `StartShard` calls it. Use
`config.BoolPtr(false)` to set a `*bool` field.

`config.NoLimit` (`math.MaxUint64`) in `MaxInMemLogSize` or
`MaxTotalInMemLogSize` creates no rate limiter: the in-memory log can grow without
bound while followers lag or snapshots fall behind.

**Zero does not mean "off" for `SnapshotEntries`, `SessionExpiryEntries` or
`MaxSessionsPerOwner`.** Each takes its default at zero and has a named sentinel
(all `math.MaxUint64`) for disabling. An unset field cannot mean both "I did not
choose" and "never do this", and each "off" is a poor default:

- A shard that never snapshots grows its log and restart replay without bound,
  and here also never reclaims a snapshot directory, never zeroes an old epoch's
  DEK and never asks its barrier to encrypt anything: the GC, the purge floor and
  the barrier all advance only inside a snapshot save.
- A client that registers a session and dies without `CloseSession` leaks an
  entry into every later snapshot and counts against `MaxTotalSessions` forever
  unless sessions expire.
- An owner able to register 16384 sessions can deny at-most-once delivery to
  every other tenant on the shard.

`SessionExpiryEntries` is measured in log entries, so the wall-clock window
shrinks as throughput grows: generous on a quiet shard, about ten seconds of
client silence on one sustaining 10k entries/s. `Validate` warns when it
exceeds a non-zero `SnapshotEntries`.

`MaxProposalPayloadSize` and `MaxEntrySize` are both enforced at `Propose`; the
effective limit is the smaller. Set the first to impose a tighter user-facing
cap.

`LeaseRead` does not need every replica configured alike to be safe: each
heartbeat acknowledgement carries the vote window its sender promises, and a
follower that promises less than the lease (a shorter `ElectionRTT` or
`RTTMillisecond`, or no `LeaseRead`) backs no lease, so reads take the
heartbeat round. Configure replicas alike for lease reads to be fast. Safety
does assume that clock rates differ by less than `MaxClockDrift` (1% by
default). See [raft-consensus](../raft-consensus/engineering.md#15-leaseread).

> **`IsObserver` is an initial hint; `IsWitness` is binding.** The authoritative
> role is in replicated membership (`Membership.Observers`,
> `Membership.Witnesses`). `IsObserver` is consulted only while the shard's
> configuration does not mention this replica; after that the committed
> membership decides, in either direction. An observer promoted with
> `RequestAddNodeWithIdentity` (same replica ID, address and identity) becomes a
> voter in place: it votes, campaigns and serves linearizable reads without a
> restart, and `ShardInfo.IsObserver` reports the effective role. A witness keeps
> no state machine, so a replica whose configured witness role contradicts the
> membership refuses to campaign or serve reads until the two agree, and a
> witness is never promoted.

### WitnessConfig

```go
type WitnessConfig struct {
    MaxWitnesses               int   // 0 = no explicit cap; negative is a validation error
    RequireFullReplicaMajority *bool // nil = true
}

func (w WitnessConfig) GetRequireFullReplicaMajority() bool
```

`Config.Witness` seeds the policy at bootstrap and does nothing more. From then
on the policy is replicated state, changed only through
`Host.RequestUpdateWitnessPolicy`; a restart recovers the replicated value.

`RequireFullReplicaMajority` rejects any config change (a witness add or a
full-replica removal) that would leave the full, data-bearing replicas unable to
form a quorum of the voting set. Adding a third witness to {3 full, 2 witnesses}
is rejected, because 3 full replicas are below the quorum of 4; {2 full, 1
witness} is allowed, because 2 >= 2. This bounds membership shape only: a commit
can still rest on the leader plus witnesses when the other full replicas lag.

### TransportConfig

Source: `pkg/config/transportconfig.go`. Behaviour is documented in
[quic-transport](../quic-transport/api.md).

| Field | Type | Default | Description |
|---|---|---|---|
| `MTLSConfig` | `*MTLSConfig` | `nil` | certificate material, below. Required unless `TransportDisabled` |
| `RevocationConfig` | `*RevocationConfig` | `nil` | certificate revocation checks, below. `nil` checks nothing |
| `StreamPoolSize` | `int` | `16` | QUIC streams per connection |
| `MaxStreamPoolSize` | `int` | `256` | upper bound for the stream pool |
| `MaxStreamsPerConnection` | `int` | `256` | inbound streams one connection serves at once, snapshot transfers not counted. The stream limit advertised to the peer adds `MaxConcurrentSnapshotReceives` and is never below `StreamPoolSize` plus 4 |
| `StreamReadIdleTimeout` | `time.Duration` | `30s` | how long a read waits for the next frame before it checks the connection again; an idle stream on a live connection stays open |
| `MaxSnapshotReceiveRate` | `int64` | `256 MiB/s` | bandwidth limit of each inbound snapshot transfer; transfers running at once (at most `MaxConcurrentSnapshotReceives`) each get the full rate; floor `MinMaxSnapshotReceiveRate` (64 KiB/s) |
| `MaxConcurrentSnapshotReceives` | `int` | `4` | concurrent inbound snapshots |
| `MaxSnapshotReceiveMemory` | `int64` | `1 GiB` | total snapshot receive buffer; a transfer is held in memory. One sending host gets ceil(n/2) of the n = `MaxConcurrentSnapshotReceives` slots and the same share of this budget (512 MiB at the defaults); a larger snapshot is refused on every attempt. Set it to more than n/ceil(n/2) (about 2) times your largest snapshot. Validate refuses a value above 0 but below one chunk (`proto.MaxSnapshotChunkDataLen` plus 64 KiB); `0` selects the default |
| `MaxMessageReceiveMemory` | `int64` | `512 MiB` (derived) | total inbound message-frame heap budget; zero derives `MessageReceiveBudgetFrames` maximum-size frame charges (128 MiB each), and an explicit value below one charge fails validation. One peer may hold at most a quarter of the budget, and never less than one maximum-size frame |
| `MessageReceiveBudgetFrames` | `int` | `4` | maximum-size frames the derived `MaxMessageReceiveMemory` default admits; ignored when the budget is set |
| `MaxDecompressedSize` | `uint32` | `16 MiB` | must equal `DefaultMaxDecompressedSize` (the frame size); any other value fails validation |
| `MaxConnectionsPerIP` | `int` | `16` | inbound connections per source IP |
| `MaxIncomingConnections` | `int` | `256` | total inbound connections |
| `SendBatchMaxSize` | `int` | `64 KiB` | initial capacity of each pooled send buffer. A sizing hint: it neither triggers a flush nor caps a batch |
| `UDPRecvBufSize` | `int` | `7 MiB` | UDP receive buffer; a negative value skips the `setsockopt`, but `quic-go` still tries to raise a smaller buffer to 7 MiB |
| `UDPSendBufSize` | `int` | `7 MiB` | UDP send buffer; a negative value skips the `setsockopt`, but `quic-go` still tries to raise a smaller buffer to 7 MiB |
| `DisableCompression` | `bool` | `false` | disable Snappy compression of message batches |
| `TransportDisabled` | `bool` | `false` | skip mTLS validation and transport construction; equivalent to `WithoutTransport()` |

```go
type MTLSConfig struct {
    CACert      []byte           // PEM CA bundle peers are verified against; always required
    Cert        []byte           // PEM certificate of this node
    Key         []byte           // PEM private key of this node
    Certificate *tls.Certificate // pre-built alternative to Cert and Key
}

type RevocationConfig struct {
    CRLPaths           []string            // PEM CRL files, reloaded every CheckInterval
    OCSPResponderURL   string              // empty: no OCSP
    OCSPCacheSeconds   int                 // default 300
    OCSPTimeoutSeconds int                 // default 5
    CheckInterval      time.Duration       // default 60s
    Mode               string              // "crl", "ocsp", "both" or "any" (default)
    AllowSoftFail      bool                // true admits a peer whose status is unknown
    OnCertRevoked      func(serial string) // lowercase hex serial; may be nil
}
```

`AllowSoftFail` is false by default, so an unknown revocation status refuses the
peer. A certificate found revoked is refused whatever its value.

`MaxDecompressedSize` is part of the wire contract, not a tuning knob: the send
path admits frames against the same constant, so a lower value would silently
reject frames every peer considers valid.

`MaxSnapshotReceiveRate` of 0 selects the default. A non-zero value below the
floor, or a negative one, fails validation, because a tiny rate would make the
receiver's proportional sleep run for days per chunk while holding the snapshot
semaphore and memory budget. Each per-chunk sleep is also capped at 5 s.

mTLS is mandatory whenever the transport is enabled, and `Validate` rejects
empty or malformed certificate material at the config boundary rather than as
an opaque handshake failure. A pre-built `Certificate` must carry a
`crypto.Signer` private key, which is what lets a TPM- or PKCS#11-backed key
work.

### Logging and other helpers

```go
func BoolPtr(v bool) *bool
func NewLogger(cfg LogConfig) *slog.Logger // text or JSON handler on os.Stderr
func SetDefaultLogger(cfg LogConfig)        // installs NewLogger(cfg) as the slog default

type LogConfig struct {
    Format LogFormat // LogFormatText (default) or LogFormatJSON
    Level  LogLevel  // LogLevelDebug, LogLevelInfo (default), LogLevelWarn or LogLevelError
}
type LogFormat string
type LogLevel string

func (lc *LogConfig) SetDefaults()
func (hc *HostConfig) SetDefaults()
func (tc *TransportConfig) SetDefaults()

type CompressionType uint16 // NoCompression, Snappy; IsValid(), String()
type MetricsConfig struct{ PerShardMetrics bool }
```

`MetricsConfig` is deliberately not a `HostConfig` field: a Prometheus vector's
label set is fixed when the collector is built, before the host sees its
config, so it is passed to `quicraft.NewPrometheusMetricsCollectorWithConfig`.

### Validation errors

`*ValidationError` (`Field`, `Message`) for most constraints, plus typed errors
for the ones a caller may want to match:

| Error | Fields | Raised when |
|---|---|---|
| `*LogValidationError` | `Field`, `Message`, `Value` | `LogConfig.Format` or `Level` is not recognized |
| `*MaxEntrySizeExceededError` | `Configured`, `ProtocolMaximum` | `MaxEntrySize` exceeds `proto.MaxEntrySize` |
| `*MaxApplyEntrySizeExceededError` | `Configured`, `FrameMaximum` | `MaxApplyEntrySize` exceeds `MaxReplicationPayloadBytes` |
| `*MaxProposalPayloadSizeExceededError` | `Configured`, `ProtocolMaximum` | `MaxProposalPayloadSize` exceeds `proto.MaxEntrySize` |
| `*SessionExpiryEntriesTooSmallError` | `Configured`, `Minimum` | `SessionExpiryEntries` is non-zero and below 100 |
| `*KeyRotationIntervalTooSmallError` | `Configured`, `Minimum` | `KeyRotationInterval` is non-zero and below 1s |
| `*MaxMessageReceiveMemoryTooSmallError` | `Configured`, `Minimum` | an explicit `TransportConfig.MaxMessageReceiveMemory` cannot hold one maximum-size frame |
| `*LeaseReadRequiresCheckQuorumError` (`ErrLeaseReadRequiresCheckQuorum`) | none | `LeaseRead` with `CheckQuorum` set to `false` |
| `*MTLSConfigRequiredError` (`ErrMTLSConfigRequired`) | none | transport enabled with no `MTLSConfig` |
| `*NoSyncWALOutsideTestError` (`ErrNoSyncWALOutsideTest`) | none | `NoSyncWAL` outside a test binary |

## State machine registration

Source: `pkg/sm/`.

```go
type CreateFunc func(shardID, replicaID uint64) interface{}

func NewCreateFunc(fn CreateStateMachineFunc) CreateFunc
func NewConcurrentCreateFunc(fn CreateConcurrentStateMachineFunc) CreateFunc
func NewDiskCreateFunc(fn CreateDiskStateMachineFunc) CreateFunc

type CreateStateMachineFunc func(shardID, replicaID uint64) StateMachine
type CreateConcurrentStateMachineFunc func(shardID, replicaID uint64) ConcurrentStateMachine
type CreateDiskStateMachineFunc func(shardID, replicaID uint64) DiskStateMachine
```

`CreateFunc` is the factory passed to `StartShard`; it must return one of the
three interfaces, detected by type assertion. The typed wrappers catch a wrong
type at compile time.

### Determinism is mandatory

`Update` must be a pure function of the current state and the entries. Every
replica applies the same entry sequence and must reach the same state. `Update`
must not read wall-clock time, `math/rand`, environment variables, host
identity, `GOMAXPROCS` or any other per-node value, and Go's randomized map
iteration order must not affect the state or the `Result`s.

Raft does not detect a violation. Replicas keep agreeing on the log while
silently diverging in state. Implement `sm.Hasher` and compare replicas with
`Host.StateMachineHash` to detect it.

### State machine interfaces

**`StateMachine`** (type code 0): all state in memory. `Update` and `Lookup`
never run concurrently; the RSM adapter's `readGuard` enforces it, so local reads
wait on an in-flight apply.

```go
type StateMachine interface {
    Update(ctx context.Context, entries []Entry, results []Result) error
    Lookup(ctx context.Context, query interface{}) (interface{}, error)
    SaveSnapshot(ctx context.Context, w io.Writer, stopper <-chan struct{}) error
    RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error
    Close(ctx context.Context) error
}
```

**`ConcurrentStateMachine`** (type code 1): `Lookup` and `GetHash` run
concurrently with `Update`, so the implementation must synchronize itself, and
`GetHash` should hash whole batches. Two-phase snapshotting.

```go
type ConcurrentStateMachine interface {
    Update(ctx context.Context, entries []Entry, results []Result) error
    Lookup(ctx context.Context, query interface{}) (interface{}, error)
    PrepareSnapshot() (interface{}, error)
    SaveSnapshot(ctx context.Context, snapshotCtx interface{}, w io.Writer, stopper <-chan struct{}) error
    RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error
    Close(ctx context.Context) error
}
```

**`DiskStateMachine`** (type code 2): backed by persistent storage, with the same
concurrency as tier 1. `Open` returns the last applied index, and replay after a
crash must be idempotent. `initialDir` is shared by every replica ID of the shard
on this host, and [`RemoveData`](#data-removal) leaves the state machine's own
files there: delete them before you start a replica under a new ID.

```go
type DiskStateMachine interface {
    Open(ctx context.Context, initialDir string, stopper <-chan struct{}) (uint64, error)
    Update(ctx context.Context, entries []Entry, results []Result) error
    Lookup(ctx context.Context, query interface{}) (interface{}, error)
    Sync() error
    PrepareSnapshot() (interface{}, error)
    SaveSnapshot(ctx context.Context, snapshotCtx interface{}, w io.Writer, stopper <-chan struct{}) error
    RecoverFromSnapshot(ctx context.Context, r io.Reader, stopper <-chan struct{}) error
    Close(ctx context.Context) error
}
```

On every tier `Update` must be all-or-nothing: either every entry is applied and
every `results[i]` written, or the state machine is left as it was and an error
is returned. An error is fatal to the shard (apply is fail-fast).

### Supporting types

```go
type Entry struct {
    Index uint64
    Cmd   []byte
}

type Result struct {
    Value uint64
    Data  []byte
}
```

`Entry.Cmd` is an owned copy by default. With `Config.ZeroCopyEntryCmd` it
aliases an internal buffer reused after `Update` returns; call `Entry.CopyCmd()`
for an owned copy.

Two `Result.Value` codes are reserved. Only the library sets
`ResultSessionExpired`. A state machine returns `ResultInvalidCommand`, and only
for an entry it cannot decode:

| Constant | Value | Meaning |
|---|---|---|
| `ResultSessionExpired` | `MaxUint64 - 2` | the entry named an unregistered client ID; the host turns it into `ErrSessionExpired` |
| `ResultInvalidCommand` | `MaxUint64 - 3` | the committed entry's payload could not be decoded |

`ResultInvalidCommand` exists because a committed entry must be applied the same
way on every replica. An `Update` error for a malformed payload would fail the
shard and wedge it on every replay, so the entry yields this result and leaves
the store unchanged.

### Sessions and on-disk state machines

A shard backed by an `sm.DiskStateMachine` has no client sessions.
`NewSession`, `NewSessionWithOwner`, `RegisterSession`,
`ProposeWithSession`, `SyncProposeWithSession` and `CloseSession` return
`ErrSessionsUnsupportedOnDisk` there. Use `Propose` or `SyncPropose` and make
operations idempotent.

The reason is `Open`. The session table travels only inside the snapshot
stream, so it is restored by `RecoverFromSnapshot`, and a `DiskStateMachine`
whose `Open` reports a non-zero applied index at or past the local snapshot skips
that path on restart (recovering would roll its database back to the snapshot).
The replica would have the right data and no sessions, then answer
`ResultSessionExpired` for entries its peers apply normally: permanent, silent
divergence.

When `Open` reports an index below the local snapshot, `StartShard` calls
`RecoverFromSnapshot`, which must replace the existing database.

### Optional interfaces

Detected by type assertion on the state machine:

| Interface | Method | Purpose |
|---|---|---|
| `Hasher` | `GetHash() (uint64, error)` | backs `Host.StateMachineHash` |
| `NALookup` | `BytesLookup(key []byte) ([]byte, error)` | byte-key reads without `interface{}` boxing |
| `NALookupInto` | `NALookup` plus `BytesLookupInto(key, dst []byte) ([]byte, error)` | the pooled-buffer path behind `SyncReadBuf` and `StaleReadBuf` |

These signatures must match exactly. Detection is by type assertion, so a wrong
signature compiles and is never called.

`BytesLookupInto` copies the value into `dst`, growing it with `append` if
needed, and returns the populated slice; the implementation must not keep a
reference to it. A `Hasher` must be order-independent (both reference stores in
`pkg/sm/kv` sort before hashing) or it reports divergence that does not exist.

### CachedDiskStateMachine

```go
func NewCachedDiskStateMachine(inner DiskStateMachine, cfg CacheConfig) (*CachedDiskStateMachine, error)

type CacheConfig struct {
    MaxEntries   int              // must be > 0
    ExtractKV    EntryKeyFunc     // required
    EntryApplied EntryAppliedFunc // optional, but see below
}

type EntryKeyFunc func(cmd []byte) (key string, value []byte)
type EntryAppliedFunc func(cmd []byte, result Result) bool
```

Wraps a `DiskStateMachine` with a write-through LRU cache in front of disk reads
and implements `NALookup`. `CacheStats()` returns cumulative hits and misses.
`Update`, `Lookup` and `BytesLookup` use the cache; `Open`, `Sync`,
`PrepareSnapshot`, `SaveSnapshot`, `RecoverFromSnapshot` and `Close` call the
wrapped machine. `GetHash` does too, and returns `*InvalidCacheConfigError` when
the wrapped machine is no `Hasher`.

`ExtractKV` returns `("", nil)` to skip an entry, and a key with a nil value to
signal a cache delete.

**Conditional writes need `EntryApplied`.** The cache is filled from the value
`ExtractKV` takes from the command, not from the store. For a compare-and-set,
put-if-absent or delete-if-match, the store may decline the value, and caching
it would let a later `Lookup` return a value the store never held. Only the
state machine knows its outcome encoding, so the predicate has to supply it.
`ResultInvalidCommand` is never cached.

Invalidation happens before the inner write, so a `Lookup` racing `Update` sees
a cache miss rather than the stale pre-write value. Cache hits return an owned
copy, so a caller that mutates the returned slice cannot corrupt the cache.

`Lookup` uses the cache only for a `string` or `[]byte` query, which it takes as
the key `ExtractKV` returns; any other query goes to the wrapped machine. A hit
returns `[]byte`, so the wrapped `Lookup` must return `[]byte` for those queries
too. A miss does not fill the cache; only `Update` does. `Open` and
`RecoverFromSnapshot` clear it.

`NewCachedDiskStateMachine` returns `*CacheMaxEntriesError` (`Value`, the refused
`MaxEntries`) or `*InvalidCacheConfigError` (`Reason`). `BytesLookup` returns
`*UnsupportedLookupResultError` (`Got`, the Go type of the result) when the wrapped `Lookup` returns a type the byte path cannot represent, rather
than `(nil, nil)`, which would look like an empty value or a missing key.

## Event listener

Source: `pkg/config/hostconfig.go`.

```go
type EventListener struct { /* 27 optional func fields */ }
```

Set only the callbacks you need; nil callbacks are not invoked. Engine events
(leader updates, leader read readiness, leader loss, campaign launches, shard failure, log and
LogDB compaction, snapshot creation, compaction and recovery, snapshot rejection) are delivered in FIFO order on one
dispatcher goroutine that holds no engine lock, so a handler may call any Host method
except `Close`, including `StopShard`. `Close` waits for the dispatcher, so a handler that calls it
waits for itself; close the host from another goroutine. A handler that waits for a later notification
also waits for itself: `ExecuteOnLeader` called from `OnLeaderUpdated` with `LeaderID == 0` waits for the
next `OnLeaderUpdated` until its context ends, or for five minutes when the context has no deadline. Move such work to another goroutine. `OnNodeDeleted` runs
inside `RemoveData`: its handler must not call `Close`, which waits for that `RemoveData`, nor start,
import or remove the same shard, which is locked until `RemoveData` returns. The dispatcher's queue is bounded: when it is full, a leader
change or readiness notification is re-published on the next tick, and any
other dispatched notification is dropped and logged at ERROR
(`listener notification dropped`, naming the event; `campaign notification dropped` for
`OnCampaignLaunched` and `shard failure notification dropped` for `OnShardFailed`). Other callbacks run synchronously with the operation that produced
them; connection and snapshot-transfer callbacks run on a helper goroutine that the
transport waits for. Every callback must return promptly. `OnNodeUnloaded` runs inside the
`StopShard` or `StopReplica` that `Close` waits for, and `OnNodeDeleted` inside
the `RemoveData` it waits for, so neither may call `Close`: the two calls would
wait for each other.

Raft events:

| Callback | Payload | Fired when |
|---|---|---|
| `OnLeaderUpdated` | `LeaderInfo` | a leader change is detected |
| `OnLeaderLost` | `EventShardInfo` | the local replica lost leadership |
| `OnLeaderReady` | `LeaderInfo` | the shard's leader for `Term` has committed an entry of that term, so ReadIndex is served; see below |
| `OnCampaignLaunched` | `EventShardInfo` | an election campaign started |
| `OnSnapshotRejected` | `SnapshotInfo` | a snapshot was rejected: a request refused or abandoned, a save that panicked, an inbound transfer refused or cut short, or a recovery that failed before the state machine's `RecoverFromSnapshot` was invoked (the engine re-drives it). `SnapshotInfo.Err` carries the cause when there is one |
| `OnProposalDropped` | `EventShardInfo` | a proposal could not be handed to the shard and was failed with `ErrDropped` |
| `OnReadIndexDropped` | `EventShardInfo` | a ReadIndex request could not be handed to the shard and was refused with `ErrSystemBusy` |

**`OnLeaderReady` and the end of readiness.** Raft lets a new leader serve
ReadIndex only after it has committed an entry of its own term (thesis §6.4);
before that, `ReadIndex` returns `ErrReadIndexNotReady`. `OnLeaderReady` is the
event for that moment, so a consumer waits on it instead of retrying:

- On the leader it fires once its first entry of the term commits. On a
  follower or observer it fires once its commit index reaches an entry of the
  current term, which proves the leader it forwards reads to is ready. A
  replica that does not yet know a leader is never ready.
- It is delivered after the `OnLeaderUpdated` with the same `LeaderID` and
  `Term`, with no other `OnLeaderUpdated` for the shard in between, and at most
  once per announcement. A restarted replica announces again.
- Readiness ends with the next `OnLeaderUpdated` for the shard, which always
  names a different pair: a new leader, no leader (a CheckQuorum step-down), or
  the **same leader re-elected at a higher term**. `OnLeaderLost` does not fire
  for that last case, so it cannot stand in for the end of readiness. Readiness
  also ends with `OnShardFailed` and when the replica is unloaded.
- A refused delivery (the listener queue is full) is retried on the next tick
  behind its own `OnLeaderUpdated`, never dropped.
- Witnesses store no log, cannot serve reads, and never receive it. Neither
  does a replica while its configured witness role disagrees with the
  membership. A disagreement that starts after the announcement also ends
  readiness, and no event reports it: `ReadIndex` and `ShardReadReady` then
  return `ErrInvalidOperation`.

`Host.ShardReadReady` answers the same question synchronously.

System events:

| Callback | Payload | Fired when |
|---|---|---|
| `OnNodeReady` | `EventShardInfo` | `StartShard` loaded a shard. It may have no leader yet; wait for `OnLeaderReady` before sending reads or proposals |
| `OnNodeUnloaded` | `EventShardInfo` | `StopShard` or `StopReplica` unloaded a shard. `Close` unloads every shard without firing it; use `OnNodeHostShuttingDown` |
| `OnMembershipChanged` | `EventShardInfo` | a membership entry from the log was applied. A change that reaches this replica inside a snapshot does not fire it; read the membership again on `OnSnapshotRecovered` |
| `OnNodeDeleted` | `EventShardInfo` | a replica's data was removed |
| `OnNodeHostShuttingDown` | none | host shutdown started |
| `OnConnectionEstablished` | `ConnectionInfo` | this host dialed a peer and the QUIC connection was established; an accepted inbound connection fires nothing |
| `OnConnectionFailed` | `ConnectionInfo` | a dial to a peer failed (`Err` is the cause), or the periodic sweep found a pooled outbound connection dead (`Err` is nil). A dead connection that a send or a receive replaces before the sweep is not reported, so do not count open connections from these events |
| `OnPeerVerificationFailed` | `ConnectionInfo` | the peer-verification exchange (`WithPeerVerifier` or `WithPeerAuthenticator`) refused a peer, inbound or outbound; `Err` is a `*PeerVerificationError` |
| `OnSnapshotSendStarted` | `SnapshotInfo` | a snapshot transfer started |
| `OnSnapshotSent` | `SnapshotInfo` | a snapshot transfer was sent |
| `OnSnapshotSendAborted` | `SnapshotInfo` | a snapshot transfer was abandoned |
| `OnSnapshotReceived` | `SnapshotInfo` | a snapshot transfer was received |
| `OnSnapshotRecovered` | `SnapshotInfo` | a snapshot recovery completed. `Index` is the restored snapshot's index, 0 when the replica had no snapshot to restore |
| `OnSnapshotCreated` | `SnapshotInfo` | an on-demand or automatic snapshot was written. A save with nothing new to capture writes none and fires nothing |
| `OnSnapshotCompacted` | `SnapshotInfo` | a snapshot was written; fires right after `OnSnapshotCreated`, with the same payload |
| `OnLogCompacted` | `EventShardInfo` | log compaction completed; `Index` is the compaction point |
| `OnLogDBCompacted` | `EventShardInfo` | LogDB compaction completed; `Index` is the compaction point |

Failure events:

| Callback | Payload | Fired when |
|---|---|---|
| `OnShardFailed` | `ShardFailedInfo` | the shard's failure latch tripped, once per shard incarnation, reporting the failure that tripped it; failures that race it are not reported again. Causes: SM error or panic, commit or save-state failure, a step-worker `GetUpdate` error, a step-worker panic while installing a received snapshot, a received snapshot the log store could not record, a snapshot recovery that failed or panicked once the state machine's `RecoverFromSnapshot` was invoked, a recovery whose every re-driven attempt was rejected before the restore (`*SnapshotRecoveryExhaustedError`), a corrupt committed config entry. The shard is offline until reloaded. Not fired for a failed snapshot save, which leaves the shard running (it is logged and returned to the `RequestSnapshot` caller), for a recovery that failed before `RecoverFromSnapshot` was invoked while attempts remain (rejected through `OnSnapshotRejected` and re-driven), nor when the engine declines a stale snapshot recovery, since the shard is already past that snapshot |
| `OnLogDBDiskWarning` | `DiskInfo` | usage of the WAL's filesystem crossed 85% of `HostConfig.MaxWALDiskSize`; requires `MaxWALDiskSize > 0` |
| `OnLogDBDiskFull` | `DiskInfo` | usage of the WAL's filesystem reached 90% of `MaxWALDiskSize` (the proposal gate, sampled every 10 proposals) or 95% (the WAL, sampled every 100 writes), whichever comes first; fires once per crossing. From 90% new proposals and snapshot imports are refused with `ErrDiskFull` and `HealthCheck` reports `DiskOK` false until a sample sees usage below 90%; at 95% the WAL refuses writes, and a shard whose write is refused fails (`OnShardFailed`) and stays offline until it is reloaded. Requires `MaxWALDiskSize > 0` |

Payload types:

```go
type LeaderInfo struct {
    ShardID, ReplicaID, Term, LeaderID uint64
}

type EventShardInfo struct {
    ShardID, ReplicaID, LeaderID, Term uint64
    Index uint64 // compaction index for OnLogCompacted / OnLogDBCompacted; 0 otherwise
}

type SnapshotInfo struct {
    ShardID, ReplicaID, Index, From uint64
    Err error // cause of an OnSnapshotRejected event when known; nil otherwise
}

type ShardFailedInfo struct {
    ShardID, ReplicaID uint64
    Err                error
}

type DiskInfo struct {
    WALDir    string
    UsedBytes uint64
    MaxBytes  uint64
    Shards    []uint64
}

type ConnectionInfo struct {
    Address string
    Err     error
}
```

`LeaderInfo` and `EventShardInfo` declare the same names in a different order, so
construct them with field names.

`DiskInfo.Shards` lists, in ascending order, the shards whose data is in the WAL
when the event fires: every loaded shard, and every stopped shard whose data
`RemoveData` has not purged. Every shard on a host shares the one WAL, so the
list is the set of shards a full disk affects. It is empty when the WAL holds no
shard data, when the event fires while `NewHost` is opening the WAL, or when the
shards cannot be listed; empty does not mean that no shard is affected.

`ShardFailedInfo.Err` is one of `*ApplyError`, `*SMPanicError` (matches
`ErrShardFailed`), `*SaveStateError`, `*CommitError`, `*WorkerPanicError`,
`*SnapshotError`, `*SnapshotRecoveryExhaustedError` or `*CorruptConfigEntryError`;
match it with `errors.As`. Their causes are listed under [Errors](#errors). A
step-worker `GetUpdate` failure delivers the Raft log's own error, such as
`logdb.ErrCompacted` or `logdb.ErrUnavailable`; match it with `errors.Is`. A
received snapshot the log store could not record delivers the log store's own error.

## Information types

### ShardHealth

```go
type ShardHealth uint8
```

`String()` and `MarshalJSON` render the lowercase name below. `UnmarshalJSON`
accepts those names and rejects anything else with `*InvalidShardHealthError`,
leaving the receiver unchanged: decoding a typo or an unknown state to
`ShardHealthy` would report a shard healthy on bad input.

| Constant | Name | Meaning |
|---|---|---|
| `ShardHealthy` | `healthy` | known leader, apply pipeline running. The zero value |
| `ShardNoLeader` | `no-leader` | no leader known: an election is running, a partition, or a paused shard, or one held on a log write the sealed barrier refused |
| `ShardLagging` | `lagging` | apply index well behind commit index |
| `ShardUnloaded` | `unloaded` | the shard is being unloaded; seen only while `StopShard` or `Close` tears it down |
| `ShardError` | `error` | fatal state machine or LogDB failure |
| `ShardRecovering` | `recovering` | `RecoverFromSnapshot` in progress: the replica votes and replicates but applies nothing and serves no current local read |
| `ShardSnapshotting` | `snapshotting` | snapshot capture in progress; applies are quiesced |

`ShardHealthy` is the zero value, so a `ShardInfo` you never filled reports
healthy. For a shard that is not loaded, `ShardInfo` returns `ErrShardNotFound`
and `NodeHostInfo` and `HealthCheck` omit it: check the error, not the health.

### ShardInfo

```go
type ShardInfo struct {
    ShardID              uint64            `json:"shard_id"`
    ReplicaID            uint64            `json:"replica_id"`
    LeaderID             uint64            `json:"leader_id"`
    Term                 uint64            `json:"term"`
    IsLeader             bool              `json:"is_leader"`
    IsObserver           bool              `json:"is_observer"`
    IsWitness            bool              `json:"is_witness"`
    StateMachineType     uint64            `json:"state_machine_type"`
    StateMachineTypeName string            `json:"state_machine_type_name"`
    Pending              uint64            `json:"pending"`
    Nodes                map[uint64]string `json:"nodes"`
    Health               ShardHealth       `json:"health"`
    LastApplied          uint64            `json:"last_applied"`
    ConfigChangeIndex    uint64            `json:"config_change_index"`
    Paused               bool              `json:"paused"`
    LogMemory            uint64            `json:"log_memory"`
    Replicas             []ReplicaProgress `json:"replicas,omitempty"`
}
```

A point-in-time copy returned by `ShardInfo`. `StateMachineType` is 0
regular, 1 concurrent, 2 on-disk. `IsObserver` is the effective role from the
applied membership (a promoted observer reports `false` without a restart);
`IsWitness` is the configured witness role. `Nodes` covers all known members;
use `SyncGetShardMembership` for observers and witnesses separately. After a
restart without a snapshot, `Nodes` and `IsObserver` follow the founding
membership until the first committed batch applies; a replica that membership
does not name reports its configured observer role. `Paused` is
true between `PauseShard` and `ResumeShard`. While paused the replica reports
`LeaderID` 0 and `IsLeader` false, and a healthy one reports `ShardNoLeader`.
`Term` is the term of the last leadership change this replica published, not its
current Raft term: it stands still while no leader is known. Use `DiagRaftState`
for the current term.

`Replicas` covers every remote member the leader tracks: voters, observers
(learners) and witnesses, each tagged with its `Role`. It is empty on a
follower, which tracks no such state, on a paused replica, on a failed one and
on one held on a log write the sealed barrier refused, which lead nothing, and
on the first call for a shard, because it is published on the next tick. A
failed replica reports `LeaderID` 0, `IsLeader` false and `Health` `ShardError`
until the shard is stopped and started again; `Term`, `LastApplied` and `Nodes`
keep their last values. A held replica, like a
paused one, reports `LeaderID` 0, `IsLeader` false and, unless a snapshot or the
failure latch says more, `Health` `ShardNoLeader` until the refused write is
retried after the unseal. A barrier that gives no unseal notification is retried
once a second, so the held report lasts at least until the next retry finds it
unsealed. During each retry the replica is briefly not held and reports its
own view until the write is refused again, so a single read can land in one.
Callers that want voters only, for quorum or
health arithmetic, filter on `Role`.

### ReplicaProgress

```go
type ReplicaProgress struct {
    ReplicaID  uint64      `json:"replica_id"`
    Role       ReplicaRole `json:"role"` // "voter", "observer", "witness"
    Match      uint64      `json:"match"`
    Next       uint64      `json:"next"`
    State      string      `json:"state"` // "probe", "replicate", "snapshot"
    Paused     bool        `json:"paused"`
    Active     bool        `json:"active"`
    Inflights  int         `json:"inflights"`
    IsWitness  bool        `json:"is_witness"`
    IsObserver bool        `json:"is_observer"`
}
```

One remote member's replication position as the leader sees it. `Role` is a
`ReplicaRole` (a string type), one of `ReplicaRoleVoter`, `ReplicaRoleObserver` or `ReplicaRoleWitness`; only voters
and witnesses count toward quorum. To replace a replica by learner-then-promote,
wait until the observer's `Match` reaches the leader's index, then promote it.
A follower stuck in
`probe` with a stale `Match` is a different problem from one that is merely
behind, and one pinned at the inflight limit is flow-controlled rather than
slow. Check `Active` before taking another replica down: an inactive follower
(no response within the election timeout) counts in the configuration but not
toward a live quorum.

### NodeHostInfo, LogRange, ReadonlyLogReader

```go
type NodeHostInfoOption struct {
    SkipLogInfo bool
}

type NodeHostInfo struct {
    RaftAddress   string           `json:"raft_address"`
    ShardInfoList []ShardInfo      `json:"shard_info_list"`
    LogInfo       []logdb.NodeInfo `json:"log_info,omitempty"` // nil with SkipLogInfo, and when the log store cannot list its replicas (the error is logged at WARN)
}

type LogRange struct {
    FirstIndex uint64 // inclusive
    LastIndex  uint64 // inclusive
}

type ReadonlyLogReader interface {
    GetRange() (firstIndex uint64, lastIndex uint64)
    NodeState() (lastIndex uint64, term uint64)
}
```

## Usage patterns

### Start a shard and propose

One founder of a three-node shard. Run the same code on each node with its own
`selfID`, addresses and certificate. Every founder must pass the same `members`
and `MemberIdentities`. A node's identity is what its `host.NodeIdentity()`
returns once `NewHost` succeeds; it depends only on the certificate's key pair, so
collect all three before the first `StartShard`.

```go
host, err := quicraft.NewHost(config.HostConfig{
    WALDir:        "/var/lib/app/wal",
    NodeHostDir:   "/var/lib/app/host",
    RaftAddress:   members[selfID],
    ListenAddress: "0.0.0.0:63100",
    DeploymentID:  42, // the same on every node
    TransportConfig: config.TransportConfig{
        MTLSConfig: &config.MTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM},
    },
}, quicraft.WithBarrier(barrier)) // or quicraft.WithoutEncryption()
if err != nil {
    return err
}
defer host.Close()

// members:    map[uint64]string{1: "node1.example.com:63100", 2: ..., 3: ...}
// identities: map[uint64]string{1: node1Identity, 2: ..., 3: ...}
shardCfg := config.Config{ShardID: 1, ReplicaID: selfID, MemberIdentities: identities}
if err := host.StartShard(members, false, kv.NewMemoryCreateFunc(), shardCfg); err != nil {
    return err
}

// Before the first election this returns a Temporary error; see
// Classification helpers for the retry loop.
result, err := host.SyncPropose(ctx, shardCfg.ShardID, cmd)
if err != nil {
    return err
}
_ = result // result.Value, result.Data
```

`barrier` is an initialized, unsealed `*seal.Barrier`; see
[key custody](../seal-barrier/user.md).

### Asynchronous propose

```go
rs, err := host.Propose(ctx, shardID, cmd)
if err != nil {
    return err
}
defer rs.Release()

result, err := rs.Wait(ctx)
if err != nil {
    return err // may be a *MaybeAppliedError
}
_ = result // result.Value, result.Data
```

### Linearizable read

```go
value, err := host.SyncRead(ctx, shardID, query)
if err != nil {
    return err
}
```

### At-most-once propose with a session

```go
session, err := host.NewSession(ctx, shardID)
if err != nil {
    return err
}

rs, err := host.ProposeWithSession(ctx, session, cmd)
if err != nil {
    return err
}
result, err := rs.Wait(ctx)
rs.Release()
if err != nil {
    return err // retry with the same session: the command applies once
}
session.ProposalCompleted()
_ = result.Value

// When the session is no longer needed:
closing, err := host.CloseSession(ctx, shardID, session)
if err != nil {
    return err
}
defer closing.Release()
_, err = closing.Wait(ctx)
return err
```

`SyncProposeWithSession` does the same in one call and advances the session.

### Membership change

Read the membership first so the change carries a `configChangeIndex` and a
concurrent change is rejected rather than merged blindly.

```go
mship, err := host.SyncGetShardMembership(ctx, shardID)
if err != nil {
    return err
}

err = host.SyncRequestAddNodeWithIdentity(ctx, shardID, newReplicaID,
    "node4.example.com:63100", newNodeIdentity, mship.ConfigChangeID)
if errors.Is(err, quicraft.ErrStaleConfigChange) {
    // the membership changed underneath; re-read and rebuild
}
return err
```

Pass 0 as the last argument to skip the guard.

### Graceful shutdown

```go
// Optional: Close drains first anyway.
if err := host.Drain(); err != nil {
    logger.Warn("drain incomplete", "error", err)
}
if err := host.Close(); err != nil {
    logger.Error("close failed", "error", err)
}
```

### Health endpoint

```go
status := host.HealthCheck()
if status.Status != "ok" {
    // respond 503
}
```

### Prometheus metrics

```go
metrics := quicraft.NewPrometheusMetricsCollectorWithConfig(config.MetricsConfig{
    PerShardMetrics: true,
})
host, err := quicraft.NewHost(hostCfg, quicraft.WithMetrics(metrics), quicraft.WithoutEncryption())
if err != nil {
    return err
}

http.Handle("/metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
```

### Snapshot export and import

```go
// Source host: the shard must be started; a stopped one returns ErrShardNotFound.
f, err := os.Create("/backup/shard-7.snap")
if err != nil {
    return err
}
if err := host.ExportSnapshot(ctx, 7, f); err != nil {
    f.Close()
    os.Remove("/backup/shard-7.snap") // a failed export is not an artifact
    return err
}
if err := f.Close(); err != nil {
    return err
}

// Destination host: the shard must have been started here before, and must be
// stopped now.
r, err := os.Open("/backup/shard-7.snap")
if err != nil {
    return err
}
defer r.Close()
if err := dest.ImportSnapshot(ctx, 7, r); err != nil {
    return err
}
// The next StartShard recovers from the imported snapshot.
```

## Cross-references

- [Architecture](architecture.md): system design, data flow, package structure
- [Lifecycle](engineering.md): start, join, drain, shutdown
- [Usage](user.md): deployment, metrics cardinality, alerting, sizing
- [Raft protocol](../raft-consensus/engineering.md): election and log safety,
  config-in-log, the engine pipeline
- [State machines](../state-machines/engineering.md): the three tiers, the RSM
  adapter, the `pkg/sm/kv` stores
- [Client sessions](../client-sessions/engineering.md): at-most-once semantics
  and index-based expiry
- [QUIC transport](../quic-transport/engineering.md): connections and frames
- [Wire protocol](../wire-protocol/engineering.md): the layouts behind `proto`
- [Log storage](../log-storage/engineering.md): LogDB and the WAL
- [Seal barrier](../seal-barrier/architecture.md) and
  [key custody](../seal-barrier/user.md)
- [Compatibility](../compatibility/architecture.md): on-disk and wire format compatibility
- [Testing](../testing/overview.md): test infrastructure and fault injection
