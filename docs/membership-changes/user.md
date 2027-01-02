# Membership changes: usage

> **Status: NORMATIVE** · Scope: go-quicraft membership · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
> Go blocks are fragments: they compile against the public API once `host`,
> `ctx`, `shardID` and the other variables they name are in scope.

This page covers adding, removing and re-roling replicas in a shard that
already exists. A shard is founded with one server, and all the others are added
as described here; see
[Form a multi-node shard](../multi-group-host/user.md#form-a-multi-node-shard).

## Before you start

- Send the change to the current leader (`LeaderID`).
- Read the current `ConfigChangeID` immediately before the change.
- Collect the new node's identity: the value its host reports from
  `NodeIdentity()`. It is a hash of the certificate's public key, safe to log
  and copy.
- The new node needs a certificate signed by the cluster's CA whose SAN covers
  the address you will advertise for it. See
  [`../quic-transport/user.md`](../quic-transport/user.md).

## The pattern every membership change follows

```go
m, err := host.SyncGetShardMembership(ctx, shardID)
if err != nil {
    return err
}
err = host.SyncRequestAddNodeWithIdentity(ctx, shardID,
    newReplicaID, newAddr, newIdentity, m.ConfigChangeID,
    quicraft.WithBoundConfigChangeIndex())
```

`quicraft` is the package `github.com/jeremyhahn/go-quicraft/pkg`. The shorter
examples below leave the option out; add it to every add you make.

Three rules:

1. **Use the `Sync` read.** `ShardMembership` reads local state, which may
   be behind, and a stale `ConfigChangeID` guarantees the change is refused.
2. **Pass `ConfigChangeID`.** It is the replay guard. If another change landed
   between your read and your write you get `*StaleConfigChangeError`; re-read
   and retry. Don't pass a literal 0.
3. **Pass `WithBoundConfigChangeIndex()` with every add.** A shard that has had
   no config change since it was formed reports `ConfigChangeID` 0, and without
   the option an index of 0 skips the guard. Removals and witness-policy changes
   do not take the option, so they are unguarded until the first change has
   been applied; every applied change advances the value.

`ExampleHost_SyncGetShardMembership` and
`ExampleHost_SyncRequestAddObserverWithIdentity` in
[`pkg/example_membership_test.go`](../../pkg/example_membership_test.go) run
this pattern, and show the value at 0 before the first change and non-zero
after it.

Only one change can be in flight. Adding three replicas is three sequential
changes, each with a fresh `ConfigChangeID`.

## Add a voting member

```go
err := host.SyncRequestAddNodeWithIdentity(ctx, shardID,
    replicaID, "node4.example.com:4001", identity, m.ConfigChangeID)
```

Then start the shard on the new node with `join = true` and an empty member
map, anchored to the replicas it may take its first configuration from (the
leader at least, or every member if leadership may move):

```go
cfg.MemberIdentities = map[uint64]string{leaderReplicaID: leaderIdentity}
err := newHost.StartShard(nil, true, createFn, cfg)
```

Add first, then start. A node started with `join = true` before the cluster
knows about it has nobody to catch up from.

**Growing a shard that has one voter** is how every shard of several nodes comes
about: the add commits at once and the quorum
becomes 2, so the shard commits nothing, not even a removal, until the new voter
runs with the identity you committed and is reachable. When the shard has one
voter, or cannot spare one, add the node as an observer, wait for its `Match`,
then promote it, as in
[Replace a replica](#replace-a-replica-learner-first-then-promote). An observer
that was added with a wrong value can still be removed.

The identity is required whenever the host has a transport. `RequestAddNode`
without one returns `ErrMemberIdentityRequired`, and a joiner started without
an anchor is refused. A member is authorized by its committed identity and by
nothing else, never by its address.

## Add an observer or a witness

```go
// Observer: replicates and serves reads, does not vote.
err := host.SyncRequestAddObserverWithIdentity(ctx, shardID, id, addr, identity, m.ConfigChangeID)

// Witness: votes, stores no log data, cannot propose or serve reads.
err = host.SyncRequestAddWitnessWithIdentity(ctx, shardID, id, addr, identity, m.ConfigChangeID)
```

`ExampleHost_SyncRequestAddObserverWithIdentity` in
[`pkg/example_membership_test.go`](../../pkg/example_membership_test.go) runs
the observer add: the membership then lists the observer and its committed
identity.

Choose by what you want:

- An **observer** is a read replica or a warm standby. It costs a full copy of
  the log.
- A **witness** is a tiebreaker. It stores no log data, so it is cheap to run, and it
  lets a two-node cluster elect. Proposing to a witness or reading from one
  returns `ErrInvalidOperation`. A witness counts toward the commit quorum
  without storing the payload, so a commit can rest on one full copy of it,
  the leader's, when the other full replicas lag. Losing that one copy for good
  loses the entry.

Start the new replica with `join = true`, as for a voter, with `IsObserver` or
`IsWitness` set in its own `Config` (never both). The founding member map names
the founder and nobody else: it seeds the voting set, and `StartShard` refuses an
observer or a witness that is listed in it with `*NonVotingRoleInMembersError`.

## Promote an observer to a voter

Once the observer has caught up, add it again as a voting member with the same
replica ID, address and identity:

```go
err := host.SyncRequestAddNodeWithIdentity(ctx, shardID,
    id, addr, identity, m.ConfigChangeID)
```

The running replica becomes a voter as soon as it applies the change: it votes,
can be elected leader, and serves linearizable reads. Do not restart it.
`ShardInfo.IsObserver` on its host turns `false` when the change is applied
there. Restarting it later with `IsObserver` still set is harmless; that bit is
only consulted while the membership does not name the replica.

A witness cannot be promoted; the add is refused with `ErrNodeAlreadyExists`.

### Know when the observer has caught up

The leader's `ShardInfo.Replicas` (from `Host.ShardInfo`) lists every remote member it tracks, observers
and witnesses included, each with a `Role` (`ReplicaRoleVoter`,
`ReplicaRoleObserver` or `ReplicaRoleWitness`) and its `Match` index. Read it
on the leader, not a follower (a follower's list is empty), and filter on `Role`
wherever you do quorum or health arithmetic: observers and witnesses appear in
the list but only voters and witnesses count toward a quorum. It is published
on the leader's next tick, so the first call after a leader change can be empty.

## Replace a replica: learner first, then promote

To swap a machine out without ever shrinking the voting set below what the
shard needs:

1. Add the new machine as an observer (`SyncRequestAddObserverWithIdentity`) and
   start it with `join = true` and `IsObserver` set.
2. Poll the leader's `ShardInfo.Replicas` until the observer's `Match` reaches
   the leader's last log index.
3. Promote it (the `AddNode` above), then remove the old replica, transferring
   leadership away first if the old replica leads.

Each step is a separate change with a fresh `ConfigChangeID`. Skipping the wait
in step 2 still works, since the observer is promoted in place and catches up
as a voter, but until it has caught up it counts toward every quorum without
holding the log.

**On the same host.** A host has one key for all its shards, and removing a
replica bans that key in the shard, so the steps above need another host or a new
key. Planned (#1463): a
replace call, `RequestReplaceNode` or its waiting form `SyncRequestReplaceNode`,
for a replica that lost its storage on a host that stays. It takes
the lost replica ID and a new one, adds the new ID as an observer under the same
key and address, catches it up, promotes it and removes the lost ID without
banning the key. If it gives up, or is interrupted, make the same call again.

| | Remove | Replace (planned) |
|---|---|---|
| Use it when | the member is not wanted any more | the machine is wanted and its replica lost its storage |
| The old replica ID | never used again | never used again |
| The key | banned in this shard, under every replica ID | stays the key of the new replica ID |

Give both calls to the same permission in your application. go-quicraft checks
none. To shut a machine out, use Remove, never Replace.

The voting set is capped at 64, counting voters, witnesses and self, because
acknowledgements are tracked in a 64-bit word.

## Remove a replica

Three steps, in this order:

```go
// 1. If it is the leader, move leadership first. The call returns before
//    leadership has moved: poll LeaderID until it names otherReplicaID.
if err := host.RequestLeaderTransfer(ctx, shardID, otherReplicaID); err != nil {
    return err
}

// 2. Remove it from the cluster. This is a consensus operation, sent to the
//    leader: after step 1 that is the host of otherReplicaID.
m, err := leaderHost.SyncGetShardMembership(ctx, shardID)
if err != nil {
    return err
}
removeErr := leaderHost.SyncRequestRemoveNode(ctx, shardID, replicaID, m.ConfigChangeID)
if removeErr != nil && !quicraft.MaybeApplied(removeErr) &&
    !errors.Is(removeErr, quicraft.ErrNodeNotFound) {
    return removeErr // refused: this call changed nothing
}
// ErrNodeNotFound: not a member, perhaps removed by an earlier attempt.
// The check below settles it.

// Confirm the committed membership before you delete anything. Use a new
// context: ctx may have expired while the removal was pending.
confirmCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
m, err = leaderHost.SyncGetShardMembership(confirmCtx, shardID)
if err != nil {
    return errors.Join(err, removeErr)
}
if _, removed := m.Removed[replicaID]; !removed {
    return errors.Join(errors.New("removal not committed; keep the replica"), removeErr)
}

// 3. On that node: stop the replica, then delete its data. ErrShardNotFound:
//    already stopped, perhaps by an earlier attempt. ErrReplicaNotFound: the
//    host now runs another replica of the shard, which is left running.
err = removedHost.StopReplica(shardID, replicaID)
if err != nil && !errors.Is(err, quicraft.ErrShardNotFound) &&
    !errors.Is(err, quicraft.ErrReplicaNotFound) {
    return err
}
if err := removedHost.RemoveData(shardID, replicaID); err != nil {
    return err
}
```

`ExampleHost_SyncRequestRemoveNode` in
[`pkg/example_membership_test.go`](../../pkg/example_membership_test.go) runs
step 2: afterwards the membership no longer lists the replica and `Removed`
names it.

When `MaybeApplied` is true for the removal's error, the outcome is unknown: the
change may have committed, or may still commit. Read the membership again with
`SyncGetShardMembership`. Until `Removed` names the replica, leave it running
and keep its data.

If you are interrupted during step 3, run it again once `Removed` names the
replica: a replica that is already stopped does not prevent `RemoveData`.

Step 3 does not reach consensus. It acts on the local copy, and `RemoveData`
deletes it. `*ShardNotStoppedError` catches deleting before stopping. Right
after a stop, `RemoveData` can still return `*ShardNotStoppedError` or
`ErrShardNotReady` while the state machine closes; call it again. `RemoveData`
does not check the shard's membership, so nothing catches running step 3 before
the removal has committed. That leaves a cluster that still counts the node as a
member.

`RemoveData` also retires the replica ID on that host: `StartShard` refuses it
from then on with `*ReplicaRetiredError`, because the deleted data held the
replica's term, vote and lease vote window. To bring the machine back, rejoin
it under a new replica ID and a new key: the removal banned the old one.

## Change the witness policy

```go
policy := config.WitnessConfig{
    MaxWitnesses:               2,
    RequireFullReplicaMajority: config.BoolPtr(true),
}
err := host.SyncRequestUpdateWitnessPolicy(ctx, shardID, policy, m.ConfigChangeID)
```

`Config.Witness` is only the bootstrap seed. Once the shard is running, the
policy is replicated state and changes only through this call, so every
replica agrees on which config changes are legal. The new policy must already
hold for the current membership; reshape the membership first, then tighten.

## Choose which members may lead

By default every authenticated member of a shard can become its leader if it
wins the votes. To refuse some, give every host of the shard the same check:

```go
admission := quicraft.MemberAdmission{
    Leader: func(c quicraft.LeadershipClaim) error {
        if !mayLead(c.Peer) { // your rule, from the certificate
            return errors.New("this member may not lead")
        }
        return nil
    },
}
host, err := quicraft.NewHost(cfg, quicraft.WithMemberAdmission(admission))
```

- **It runs on the receive path, for each heartbeat too.** Answer from memory.
  Do not wait, do no I/O and do not call the host: a slow check holds up the
  messages behind it.
- **A wrong check can leave a shard without a leader.** Admit every voter, and
  admit an observer before you promote it.
- **Answer from the certificate or from fixed configuration**, not from `Role`
  alone. A replica that lags still sees the role from before a promotion.

An error, a panic or a `runtime.Goexit` in the check refuses. What is refused is
counted under `refused_leader`. Details are in
[`engineering.md`](engineering.md#which-members-may-lead).

## Check who is in the shard

```go
m, err := host.SyncGetShardMembership(ctx, shardID)
// m.Nodes              voting members
// m.Observers          non-voting replicas
// m.Witnesses          voting, log-less replicas
// m.Removed            replica IDs that have been removed
// m.Identities         committed node identity per replica
// m.RemovedIdentities  identities banned from the shard
// m.ConfigChangeID     pass this as the next configChangeIndex (0 until the first change)
```

`ExampleHost_SyncGetShardMembership` in
[`pkg/example_membership_test.go`](../../pkg/example_membership_test.go) runs
this read on a running single-node shard.

## Troubleshooting

**A shard has no leader and `refused_leader` rises.** The `Leader` check of
`WithMemberAdmission` refuses a member that must lead. The rate-limited warning
names the member, its role and the check's error. Correct the check on every
host; the shard elects a leader at the next campaign.

**`*StaleConfigChangeError`**: another change landed between your read and
your write. Re-read `ConfigChangeID` and retry.

**`ErrRejected` on a config change**: an earlier change is still uncommitted, or
the leader was just elected and has not committed an entry of its term. Nothing
entered the log. Retry once the earlier change commits, or once the leader is
ready: `EventListener.OnLeaderReady` is called then, and `Host.ShardReadReady`
answers the same question at any time.

**An error for which `quicraft.MaybeApplied(err)` is true** (a timeout, a
leader change, the shard stopping while the change was pending): the change
reached Raft and may still commit. Re-read the membership before doing
anything else; the change may already be in it.

**`ErrTooManyVotingMembers`**: the voting set is capped at 64, shared by voters
and witnesses. **`ErrTooManyWitnesses`** is the shard's own `MaxWitnesses`
policy.

**`ErrInvalidOperation` on a propose or read**: you are talking to a witness.

**A newly added node never catches up.** Check, in order: was it added before
it was started with `join = true`; does its certificate SAN cover the address
you advertised; does the identity you committed for it match the one it
reports from `NodeIdentity()` (an `identity_mismatch` reason on the
unauthorized-drop counter says it does not). `host.DiagRemotes(shardID)` on
the leader shows whether it is replicating to the node at all.

**A removed node keeps sending messages.** It has not been stopped and does
not know it was removed. Its messages are refused and counted under
`removed_replica`, with a rate-limited warning. A steady stream means the node
was never stopped.

**`*NonVotingRoleInMembersError`**: the replica is configured as an observer or
witness and is also listed in the founding member map. Start it with
`join = true` and add it through a config change instead.

**`ErrRemovedMemberIdentity`**: the identity you are adding belongs to a
replica this shard removed. The ban is on the keypair, under any replica ID,
and is permanent; `Membership.RemovedIdentities` lists every banned identity.
Give the node a new keypair. Reusing its address under a new replica ID is
fine. The planned replace call lifts no ban: it is made instead of the removal, not
after it.

**`ErrCorruptConfigEntry` or `*BootstrapEntryMissingError` at startup**: a
membership record in the replica's own log is unreadable, or the one at index 1
is absent. The shard refuses to start, because a replica that cannot prove its
configuration must not guess one. On a running shard an unreadable committed
membership record fails the shard: `OnShardFailed` reports a
`*CorruptConfigEntryError`, or a `*CommitError` that matches
`ErrCorruptConfigEntry`.

**An observer or a witness restarted at a new address and the leader cannot find
it**: a member's new address is learned from its first message, if its
connection presents the committed identity and its certificate covers the
address. A voter sends one when it campaigns. A restarted observer or witness
knows no leader and does not campaign, so it has nothing to send. Adding it
again does not help (`ErrNodeAlreadyExists`): start it at its committed address,
or replace it under a new replica ID and a new keypair. The committed address
stays the old one in every case, so use a stable advertised `RaftAddress`.

**Nothing evicts a node that is down.** That is deliberate: an automatic
eviction during a partition is how a cluster loses quorum permanently.
