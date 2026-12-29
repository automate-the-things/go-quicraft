# Membership changes: architecture

> **Status: NORMATIVE** · Scope: go-quicraft membership: `pkg/membership.go`,
> the `Host` replica methods, `proto.ConfigChange`, `proto.Membership`,
> `config.WitnessConfig` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## The problem

Changing who is in a Raft group is the part of the algorithm most likely to
produce two leaders. Two replicas that disagree about the member set compute
different quorums, and two different quorums can both elect, which is exactly
the failure consensus exists to prevent.

## The shape chosen

One change at a time, applied on commit, proved by the log.

- **Config-in-log bootstrap.** `StartShard` commits an
  `EntryInitialMembership` (`proto.Entry.Type = 4`, `Cmd` = a marshaled
  `proto.Membership`) at log index 1, so the member set a replica believes in
  is the member set the log proves.
- **One at a time** (PhD §4.1): a single addition or removal per change, so
  successive configurations always overlap and no two can both elect. A leader
  accepts a change on three conditions: no earlier change is unfinished, no
  earlier change of the same batch was accepted, and the leader has committed an
  entry of its own term. The third is the author's correction to the thesis. Without it,
  the changes of two leaders in a row could both start from the same
  configuration, and their majorities need not overlap.
- **Applied on commit, not on append**, so a config change that is later
  truncated never took effect. Log truncation therefore needs no membership
  rollback.
- **A new voter has the log before it votes** (PhD §4.2.1). `AddNode` commits the
  replica as an observer first. The leader then sends it the log in ten rounds,
  each up to the end of its own log when the round began, and proposes the
  promotion when the last round was shorter than an election timeout. A replica
  that stores nothing for an election timeout, or is too slow, stays an
  observer. So no quorum waits for a voter that lacks the log. The rounds run
  on the leader that took the call; another leader starts none.
- **`configChangeIndex` is a replay guard.** A change names the configuration
  index it expects to follow; a stale one is refused with
  `*StaleConfigChangeError` rather than applied out of order. The leader checks
  it again right before the change enters its log. An index of 0 is not
  checked, unless an add passes `WithBoundConfigChangeIndex()`.
- **Two rules.** A replica never drops log entries it may have acknowledged
  unless it has read a conflict; a term it cannot read is not one. The
  membership is a fold over a gapless prefix of the committed log, and its end,
  the fold marker, is never above the commit index. One place in
  `pkg/internal/raft` (`config_fold.go`) writes the membership and the marker.
- **Proven changes count for a campaign only.** A config change followed by a
  later one in the same log is committed, because a leader accepts the second
  only after applying the first. Before a campaign, a replica whose commit
  index is behind applies such changes to a campaign view, a copy of the
  membership that raft's voting maps are built from. The view never reaches the
  membership, a snapshot or the commit index, and it is dropped when the fold
  catches up with it or the log under it is replaced.
- **A snapshot never records a membership behind or ahead of its index.** A save
  whose membership does not match the snapshot's index is refused, writes
  nothing, and can be retried; the Host reports it as `ErrAborted`.
- **A configuration fault fails the shard,** whichever path finds it.

Details in [`engineering.md`](engineering.md#the-configuration-fold).

### Rejected: joint consensus

Joint consensus (the paper's C-old,new) supports arbitrary configuration
changes in one step. It also needs two quorums live at once, a second
configuration in flight, and a state machine with more states to get wrong.
One-at-a-time reaches the same configurations by composition, at the cost of
more round trips on a rare operation.

### Rejected: membership as out-of-band seed state

A member map handed to each node at startup and never agreed on lets a node be
authorized against a configuration no quorum ratified. Committing it at index 1
makes the log the single source.

### Rejected: raising the commit index to what the log proves

A replica could take a proven change as committed and raise its commit index to
it. After a quorum-loss import (`ImportSnapshot` with `WithImportMembership`)
that is wrong: the survivors keep their log above the imported index, so an old
tail can prove a change committed by the OLD voters, while the new voters elect
a leader without it and commit something else at that index. A replica that
had raised its commit index would apply the old entry and report a commit index
that the new leader counts as an acknowledgement. The proof therefore only
shapes the voting set of one campaign.

### Rejected: folding proven changes into the membership

A membership change cannot be taken back. A proven change folded into the
membership stays there when the tail that proved it is replaced, and a snapshot
can then persist it. The campaign view holds it instead, and is dropped with
the tail.

### Rejected: per-node witness policy

`MaxWitnesses` and `RequireFullReplicaMajority` are replicated state, carried in
`proto.Membership` through the log, snapshots and the WAL. `Config.Witness` is
only the bootstrap seed. A per-node value would let replicas disagree about
which config changes are legal, the same class of bug as disagreeing about the
member set.

## Three roles, one voting set

| Role | Votes | Stores log data | Serves reads | Proposes |
|---|---|---|---|---|
| Voter (default) | yes | yes | yes | yes |
| Observer (`IsObserver`) | no | yes | yes | yes |
| Witness (`IsWitness`) | **yes** | no | no | no |

The role is replicated state. `IsObserver` only says what a replica starts as:
once the committed membership names the replica, the membership decides. An
observer promoted with `AddNode` becomes a voter in place, without a restart,
as etcd promotes a learner, once the leader has caught it up. `IsWitness`
cannot change in place, because a witness has no state machine; a disagreement between it and the membership is
latched and the replica refuses to campaign or serve reads.

The leader's progress view carries all three roles. `ShardInfo.Replicas` lists
every remote member the leader tracks, tagged with a `ReplicaRole`, so a
replacement by learner-then-promote is observable: the embedder watches the
observer's `Match` reach the leader's index, then promotes it. Only voters and
witnesses count toward a quorum, so a caller doing quorum arithmetic over the
list filters on the role.

A witness is a cheap tiebreaker: it takes part in elections and commit quorums
without storing the log. Proposing to one, or asking one for a ReadIndex,
returns `ErrInvalidOperation`.

**Witnesses use a unified quorum.** The same voting set (`remotes + witnesses +
self`) decides elections, commit, ReadIndex confirmation and lease reads. A
witness's heartbeat acknowledgement therefore counts toward the quorum that
confirms a linearizable read, even though the witness could not serve that read
itself.

That is required, not a loophole. The leadership-confirmation quorum has to
intersect every coalition that could win an election, and witnesses vote in
elections. A read quorum that excluded them would not intersect an electing
coalition that included them.

**The voting set is capped at 64** (`raft.MaxVotingMembers`), because
acknowledgements are tracked in a 64-bit word. `ErrTooManyVotingMembers` is the
refusal.

## Identity binding

A replica's address is not its identity. `RequestAddNodeWithIdentity` and its
observer and witness siblings commit a node identity alongside the address: the
SPKI pin the transport derives from the mTLS leaf.

```
"spki:" + hex(sha256(leaf.RawSubjectPublicKeyInfo))
```

Inbound messages are checked against that committed binding, and the address is
never an authorization input. A sender the committed configuration does not name
yet is checked against a pending config change in this replica's log, then
against `Config.MemberIdentities`. A sender the configuration names but holds no
identity for is dropped (`missing_identity`). Admission requires an identity on
every host with a transport, so only a shard on a transportless host can hold
such a configuration.

The pin is an SPKI hash rather than a SPIFFE URI SAN because the certificate
issuers this library is deployed with do not share a SAN naming scheme. A
certificate reissued with a new key changes the identity; renewal on the same
key does not.

## Trust boundary

- **Every inbound sender must prove which replica it is.** A removed member's
  messages, any connection presenting a removed identity, and a sender that no
  configuration this replica holds names are refused for that shard. Details in [`engineering.md`](engineering.md).
- **A config change is a proposal**, so an inbound one passes the same sender
  check as any other message: the connection must present the identity that the
  committed configuration, a config change pending in this replica's own log, or
  `Config.MemberIdentities` holds for the sender.
- **Membership travels inside snapshots**, so importing a snapshot changes who
  this replica believes the cluster is. That is why `ImportSnapshot` is an
  explicit offline operation; see
  [`../snapshots/architecture.md`](../snapshots/architecture.md).
- **`RemoveData` and `StopReplica` are local.** They do not reach consensus.
  `StopReplica` only stops this node's replica; its data stays and it can start
  again. `RemoveData` deletes this node's copy and also retires the replica ID
  on this host: the WAL's `RETIRED` registry (16 bytes per retired
  replica, carried across re-encryption) records it, `LogDB.NodeRemoved`
  reports it, every LogDB writer refuses it, and `StartShard` refuses it with
  `*ReplicaRetiredError`. The deleted data held the replica's term, vote and
  owed vote window, so starting it again could break election safety or a
  leader's read lease. `RemoveData` takes the shard's import lock, which a
  start holds throughout, so the two cannot interleave.

## Component boundaries

- `pkg/membership.go`: the exported `Membership` type.
- `pkg/host.go`: the `RequestAdd*`, `RequestRemoveNode` and
  `RequestUpdateWitnessPolicy` surface and their `Sync*` forms.
- `pkg/wireswitch.go`: the leader's wire-version switch.
- `pkg/proto`: `ConfigChange`, `Membership`, and the `EntryInitialMembership`
  entry type.
- `pkg/internal/raft`: the config-change state machine, the voting set, the
  64-member cap.
- `pkg/internal/registry`: `(shardID, replicaID) → address`, updated as
  membership changes.
- `pkg/internal/transport`: derives and checks node identities.
- `pkg/logdb/waldb`: the retired-replica registry.

Peer discovery and cluster-formation bootstrap live in go-qrdb and must not be
added here. This layer changes an already-formed group.

## What this feature deliberately does not do

- **No peer discovery, no bootstrap orchestration, no quorum validation before
  `StartShard`.** The caller supplies the member map. Discovery (static,
  multicast, DNS SRV, token) and the discover → quorum → `StartShard` sequence
  live in go-qrdb.
- **No automatic membership.** Nothing adds or removes a replica on its own: no
  failure detector that evicts, no autoscaler that joins. The leader proposes
  the promotion of a new voter only while the `AddNode` call for it waits. The
  one change it proposes by itself is the wire-version switch, which leaves the
  member set as it is; see
  [`../compatibility/architecture.md`](../compatibility/architecture.md).
- **No joint consensus**, so no multi-member reconfiguration in one step.
- **No certificate issuance or rotation.** Identity is a pin over a certificate
  someone else issued.
- **No self-advertisement.** An observer or witness that restarts at a new
  address cannot teach the leader its location; that needs an operator-issued
  config change. Use a stable advertised `RaftAddress`.
- **No cross-shard membership.** Each shard's configuration is its own.
