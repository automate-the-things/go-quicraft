# Raft consensus: engineering contract

> **Status: NORMATIVE** · Scope: go-quicraft `pkg/internal/raft`,
> `pkg/internal/engine`, `pkg/internal/queue`, `pkg/internal/server`,
> `pkg/internal/invariant` · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.
> Go blocks are excerpts: abridged from the source they describe, they do not
> compile on their own.

These packages are **internal** and not importable from outside the module.
This document is therefore the implementation contract for work inside this
repository; the surface an embedder drives it through is
[`../multi-group-host/api.md`](../multi-group-host/api.md).

Design rationale, rejected alternatives and the scope fence are in
[`architecture.md`](architecture.md). Membership changes have their own folder,
[`../membership-changes/`](../membership-changes/architecture.md); snapshots
have [`../snapshots/`](../snapshots/architecture.md).


This document describes the Raft consensus protocol as implemented in
QuicRaft. All code lives under `pkg/internal/raft/`. References to the
extended Raft paper (Ongaro & Ousterhout, 2014) are noted as "Paper X.Y"
and references to Ongaro's dissertation as "PhD X.Y". Both papers are in
`docs/references/`.

Source files:

    pkg/internal/raft/raft.go        Core state machine
    pkg/internal/raft/peer.go        Engine-to-raft boundary
    pkg/internal/raft/log.go         Composite log (inmem + LogDB)
    pkg/internal/raft/inmemory.go    In-memory entry buffer
    pkg/internal/raft/remote.go      Per-follower replication tracker
    pkg/internal/raft/inflights.go   Sliding-window flow control
    pkg/internal/raft/membership.go  Cluster membership management
    pkg/internal/raft/bootstrap.go   Config-in-log bootstrap entry
    pkg/internal/raft/config_fold.go Configuration fold and campaign view
    pkg/internal/raft/quiesce.go     Quiesce mode
    pkg/internal/raft/compress.go    Snappy entry payload compression
    pkg/internal/raft/util.go        Quorum math
    pkg/internal/raft/errors.go      Typed error definitions

Code is cited by file and symbol rather than by line number, because line
numbers rot faster than the doc is revised and a stale one is worse than none.

## Safety properties

The five Raft safety properties and where each is enforced:

1. **Election Safety** (at most one leader per term). One vote per term
   (`becomeFollower` clears `vote` only on a term change), the up-to-date
   check in `handleVoteRequest`, and a single quorum taken over one voting
   set in `tallyVotes`/`countVotes`.
2. **Leader Append-Only**. `raftLog.append` asserts
   `entries[0].Index > committed`; a leader never truncates its own log.
3. **Log Matching**. `raftLog.appendAt` (`tryAppend` is its wrapper) verifies
   that the term at `prevLogIndex` equals `prevLogTerm` before any mutation and
   rejects non-contiguous batches.
4. **Leader Completeness**. The up-to-date check plus the unified quorum
   (Section 6): every election-winning coalition intersects every commit
   quorum in a replica holding the entry.
5. **State Machine Safety**. `raftLog.appliedTo` asserts the processed marker
   is monotonic and never exceeds `committed`; committed entries are never
   truncated, so no index is ever applied twice with different content.

## 1. Overview

The `raft` struct (`raft.go`) is a deterministic state machine. It sends and
receives no network messages and writes nothing to disk; it reads the log
through the `LogReader` interface. Messages flow in via `step()`, messages flow
out via `drainMessages()`. The engine layer (through `Peer`) persists state,
sends network messages, and drives the clock.

```
Engine ──Tick/Handle/Propose──> Peer ──step()──> raft
                                                   |
                                          msgs []proto.Message
                                                   |
Engine <──GetUpdate/Commit──── Peer <──drainMessages()
```

The `raft` struct is owned by exactly one goroutine at a time and uses no
mutexes. A few `Peer` fields are readable from other goroutines (Section 13);
the pair callers reach for most is `leaderID` and `term`, both `atomic.Uint64`,
written together by `syncLeaderID()` under a seqlock (`leaderSeq`) so
`Peer.LeaderAndTerm()` returns a combination that actually held. Loading the
two words separately can observe one that never did, which would report that a
replica led in a term it never led.

### Function pointer dispatch

Role-specific behavior is dispatched through two function pointers set during
role transitions:

```go
stepFunc func(r *raft, msg proto.Message) error
tickFunc func(r *raft)
```

The concrete functions are `stepFollower`/`stepCandidate`/`stepLeader` and
`tickFollower`/`tickCandidate`/`tickLeader`. A pre-candidate uses
`stepCandidate` and `tickCandidate`; the two are distinguished by `r.state`.

### Double-buffered message output

Outbound messages accumulate in `r.msgs`. `drainMessages()` swaps `msgs` and
`msgsBuf` to return the current batch and prepare a fresh buffer, avoiding an
allocation on every drain cycle. `drainFreeOrderMessages()` and
`withholdOrderedMessages()` are the two partial drains; see Section 18.

## 2. Role transitions

Four roles are defined (`raft.go`, `roleState`):

    follower(0)   candidate(1)   preCandidate(2)   leader(3)

### State transition diagram

```
                 +--timeout--+
                 |           |
                 v           |
    +----------[PreCandidate]----------+
    |  preVote     |                   |
    |  won         | preVote lost      |
    |              v                   |
    |         [Follower] <----+--------+
    |              |          |
    |              | timeout  | AppendEntries / higher term
    |              v          |
    +-------> [Candidate]-----+
                   |
                   | election won
                   v
              [Leader]
                   |
                   | loses quorum / higher term / role mismatch
                   v
              [Follower]
```

### becomeFollower

- Sets `stepFunc = stepFollower`, `tickFunc = tickFollower`.
- Clears `vote` ONLY when the term changes. Preserving the vote within the
  same term prevents double-voting (Paper Figure 2).
- Resets `transferTarget`, `transferElapsed`, `pendingReadIndex`,
  `readIndexBroadcastPending`, `pendingConfigChange`.
- Sets `remoteLastAck = nil`, invalidating the read lease on the role change.
- Randomizes the election timeout and zeroes `electionTick`.

`stepDownToFollower` is the candidate-side wrapper. It clamps the term to
`max(msg.Term, r.term)` because a locally injected message carries no term:
passing `msg.Term == 0` straight through would set a candidate's term to 0 and
clear its vote, after which it would grant votes again in terms it had already
voted in. That is reachable whenever a follower catching up by snapshot has its
election timer fire mid-transfer. For the same reason a term-less
`InstallSnapshot` names no leader: it steps the candidate or pre-candidate down
at its own term with `leaderID = noLeader`, leaving the term and the vote as
they are. Every other message, and any message that carries a term, steps down
to `max(msg.Term, r.term)` with `msg.From` as the leader.

### becomeCandidate

- Asserts the caller is not already leader.
- Increments `term` unless `r.term >= maxAdoptableTerm`, votes for self.
- Resets the vote map and records the self-vote.

### becomePreCandidate

- Does NOT increment term or change vote (PhD 9.6).
- Uses `stepCandidate`/`tickCandidate`, with `r.state == preCandidate`.
- Records the self-vote in the vote map.

### becomeLeader

`becomeLeader` returns an error and can decline the promotion.

1. Refuses with `proto.ErrLogIndexOutOfRange` when the log has already reached
   `proto.MaxLogIndex` and has no room for the leadership no-op, and with
   `ErrTooManyVotingMembers` when `votingBitCount()` exceeds
   `MaxVotingMembers` (64). Both checks run FIRST, before any field is written,
   so a refused promotion leaves the replica exactly as it was.
   `checkElectionResult` then falls back to follower at this term.
2. Re-arms `pendingConfigChange` from `hasConfigChangeToApply()`, which covers
   config changes inherited uncommitted from the previous leader (PhD 4.3).
3. Resets every remote (voters, observers, witnesses) to probe with
   `match = 0`, `next = lastIndex + 1`, and **`active = false`**. Clearing the
   activity flag matters because `remote` structs survive leadership changes: a
   node that led at term T, stepped down, and regains leadership at T+k would
   otherwise open its first CheckQuorum window with flags earned during a
   previous tenure and survive an extra election timeout with no contact at all.
4. Rebuilds `replicaToBit` for ReadIndex ack tracking.
5. Appends a no-op entry at the current term to establish commit authority over
   entries from prior terms (Paper 5.4.2).
6. Calls `tryCommit()` (handles single-node shards) and `broadcastAppend()`.

### Derived campaign gates

Three latches, one derived role and the configuration fold, all taken from the
replicated configuration, suppress campaigning. None of them is ever proposed; each is
re-evaluated everywhere the configuration is (re)established (construction,
snapshot restore, commit-time config change).

- **`selfRemoved`**: this replica is in none of the configuration's voter,
  observer or witness sets. The surviving configuration computes its quorum
  without it, so a removed replica counting its own vote against its own stale
  voting set can win a term the real configuration also elects in (PhD 4.2.2).
  An empty configuration counts as "not a member".
- **`isObserver`**: the replica's EFFECTIVE non-voting role, derived
  (`checkSelfRole` / `setObserver`) from the replicated membership whenever the
  membership names the replica; `Config.IsObserver` is only the initial hint for
  a replica the membership does not yet mention. `votingMembers` counts a
  replica that is neither an observer nor `selfRemoved` as a voting member, so
  a replica the configuration lists as an observer that believed itself a voter
  would compute `quorumOf(V+1)` over a real voting set of V, and two such
  replicas could be elected in the same term; taking the role from the
  configuration closes that by construction. It also makes promotion take
  effect in place: when an observer applies the `AddNode` naming it, it stops
  being an observer and campaigns, is electable and serves ReadIndex with no
  restart (etcd's learner promotion). On promotion `setObserver` raises the
  persisted `VoteWindow` to the window its heartbeat acks now promise under
  `LeaseRead`, before any ack carries it. A leader or candidate that learns it
  is an observer steps down. The observer test runs after the configuration
  fold, so a replica restarted from a base that predates its promotion folds
  the committed promotion before deciding.
- **`roleMismatch`**: the locally configured WITNESS role contradicts the
  replicated membership (`checkSelfRole`). The two roles run different data
  paths: the leader strips entry payloads for a replica the configuration calls
  a witness, so a replica started with `IsWitness=false` applies stripped
  entries into a full state machine while every local gate believes it is a
  full replica, and a witness listed as a full replica would answer reads from
  an empty one. Unlike the observer role, nothing in place can repair that, so
  it is latched. The latch refuses campaigning and read serving; voting is
  deliberately still allowed, because a replica that stopped voting would
  remove itself from a quorum the rest of the cluster still counts it in. A
  leader that learns of the mismatch steps down immediately.
- **`joining`**: a replica started with `join=true` holds a known-incomplete
  membership and would win with a quorum of one. It gates CAMPAIGNING ONLY: the
  election clock keeps ticking, because freezing `electionTick` would leave
  `leaderID` permanently "active", so `handleVoteRequest` would deny every
  PreVote and `dropHighTermVote` would discard every higher-term RequestVote. A
  joining node that caught up by pure log replay would then withhold its vote
  forever and could hold a healthy quorum leaderless.
- **The configuration fold** (`configCurrentForCampaign`): see "Restart and the
  stale configuration tail" below.

Every refusing branch in `startElection`, the unreadable-last-log-term check
included, sets `leaderID = noLeader` before returning. (The `TimeoutNow`
refusal of an unreadable last log term is not one of them: there the leader is
live, having just sent the `TimeoutNow`, and stays recorded.) `tickFollower` has already
zeroed `electionTick` on the way in, so
leaving `leaderID` set keeps the shared leader-lease test
(`leaderID != noLeader && electionTick < electionTimeout`) true for most of
each tick cycle, and this replica would deny PreVotes and drop higher-term
RequestVotes while not campaigning itself.

### Restart and the stale configuration tail

Membership is config-in-log (Section 9) and is reconstructed asynchronously
after a restart. A restarting replica recovers only a BASE configuration: the
snapshot record's membership, or the `EntryInitialMembership` at index 1. It
learns every change above that base by re-applying committed entries through
the ordinary pipeline. It is live and ticking throughout that replay, so its
election timer can fire while its voting set is still the superseded one. A
replica restarted against a 3-voter base while the committed log says 5 wins on
2 votes, in a term the real 5-voter configuration can elect in as well.

`Peer.configFoldedThrough` records the index through which committed
configuration changes are folded into the membership. `NewPeer` seats it with
`rebaseConfigFold`: at the membership's `ConfigChangeID`, or at the snapshot
index when the snapshot holds that same `ConfigChangeID`, and never above the
commit index. `advanceConfigFold` then folds the committed entries in order.
It is called from:

- `processConfigChanges`, for each batch `Peer.Commit` settles: the free and
  overwhelmingly common case;
- `Peer.SetProcessedIndex`, for an on-disk state machine whose durable marker
  outruns the snapshot;
- `retryConfigFold`, after a fold stopped on a failed log read (on a
  `Heartbeat`, or at the next `Tick` after `Peer.RequestConfigFold`);
- `resolveStaleStartupConfig`, which folds the remainder ON DEMAND. The
  campaign gates call it through `raft.configCurrentForCampaign`.

It is NOT the processed marker: `SetProcessedIndex` advances `processed` even
when the fold it starts stops early, so resuming from `processed` would declare
an unread window empty.

Both campaign entry points call the resolver, because `handleTimeoutNow`
bypasses `startElection` entirely. It refuses the campaign, for THIS timeout
only, while:

- a committed entry above the marker cannot be read, or the fold has not
  reached the commit index because a committed batch is still in flight;
- the uncommitted tail cannot be read for the proof below.

Three faults do not clear: a committed or proven configuration entry that does
not decode (`ErrCorruptConfigEntry`), a wire-version switch outside this
build's window (`proto.ErrUnsupportedVersion`), and a configuration with more
voting members than the ReadIndex `ackBits` word holds
(`ErrTooManyVotingMembers`). The first one found latches, and `GetUpdate` and
`Commit` return it, so the shard fails rather than run on a membership it
cannot know or track.

**Proven configuration changes.** A leader has at most one configuration change
in flight, so when the uncommitted tail holds two or more, every one but the
newest is committed even though this replica's commit index does not say so yet
(`provenCommittedConfigIndex`). `buildCampaignView` installs the resulting
voting set for campaigning until the fold reaches it. The view is dropped when
a new leader replaces that part of the log (`dropViewOnReplacedLog`).

This gate is deliberately NOT `hasConfigChangeToApply`, and deliberately not a
"wait until the state machine catches up" gate. Blocking elections on
UNCOMMITTED log content is a liveness violation the specification calls out:
if a leader crashes after replicating an uncommitted config change to a
majority, no follower in that majority could ever start an election. Tying
campaigning to apply progress has the same shape and cannot self-clear on a
replica whose apply pipeline is not running at all. A replay-floor gate was
rejected for exactly this reason.

## 3. Elections

### PreVote protocol (PhD 9.6)

When `preVote` is enabled a node first enters the `preCandidate` state.
PreVote requests use `term + 1` as the prospective term without incrementing
the node's term (`campaign`). This prevents a partitioned node that kept
incrementing its term from forcing the cluster to advance when it rejoins.

### Election flow

```
startElection()
  |
  +-- gates: isWitness / selfRemoved / stale config fold /
  |          selfRemoved / isObserver (after the fold) /
  |          roleMismatch / joining /
  |          voteHeldDown / votePromised (LeaseRead, Section 15) /
  |          unreadable last log term
  |
  +-- preVote enabled?
  |     |
  |     +-- becomePreCandidate()
  |     +-- broadcastPreVote()     --> campaign(RequestPreVote)
  |     +-- checkElectionResult()
  |           |
  |           +-- voteWon --> becomeCandidate() --> broadcastVote()
  |           +-- voteLost --> becomeFollower()
  |
  +-- preVote disabled?
        |
        +-- becomeCandidate()
        +-- broadcastVote()        --> campaign(RequestVote)
        +-- checkElectionResult()
              |
              +-- voteWon --> becomeLeader()
              +-- voteLost --> becomeFollower()
```

Observers and witnesses never start elections.

`campaign` sends to `remotes` and `witnesses` only, never to observers. It
refuses to send anything at all when `log.lastTerm()` is unreadable: a vote
request advertising `LogTerm 0` is rejected by every peer holding a non-empty
log, so the round cannot be won. `startElection` and `handleTimeoutNow` check
the same condition BEFORE `becomeCandidate`, because by then the term has
already been incremented and `send()` stamps `r.term` on every reply, so the
raised term reaches the live leader through ordinary Replicate/Heartbeat
rejections and deposes it. One replica with a transient storage fault would
otherwise escalate into cluster-wide leader churn while emitting no election
traffic of its own.

### Vote granting (`handleVoteRequest`)

Two gates run before the grant decision.

1. **Log up-to-date** (Paper 5.4.1): the candidate's last log entry must have a
   higher term, or the same term with an equal-or-higher index.

   ```go
   func (l *raftLog) isUpToDate(lastIndex, lastTerm uint64) (upToDate, readable bool)
   ```

   The second return value separates "this candidate is behind us" from "we
   cannot tell". Both deny, but the second is a storage fault on THIS replica
   that denies every candidate for as long as it lasts; on a majority it makes
   the shard unelectable with quorum apparently intact. It is counted in
   `unreadableLogVoteDenials`, surfaced by `Peer.DiagRaftState`, and warned
   about at most once per 10 seconds. Failing open here (fabricating term 0)
   would grant to a candidate missing entries this replica has committed.

2. **Vote availability**:
   - Real vote: `logOK && (vote == msg.From || (vote == noNode && noCompetingLeader))`,
     where `noCompetingLeader` is `leaderID == noLeader || msg.Hint == msg.From`.
     The known-leader clause is not optional (etcd/raft `canVote`, Paper 5.2,
     PhD p.42). A follower can reach term T without voting, by learning T from
     the leader's Replicate or Heartbeat, which clears `vote` while setting
     `leaderID`. A stale candidate campaigning at that same T is not filtered by
     `dropHighTermVote`, so without the clause the follower gratuitously
     unseats a healthy leader. Granting also sets `electionTick = 0` while
     `leaderID` still names the old leader, which arms `dropHighTermVote` and
     makes the follower discard every higher-term RequestVote for a full
     election timeout.
   - PreVote: `logOK && !leaderActive && msg.Term > r.term`, where
     `leaderActive` is `leaderID != noLeader && electionTick < electionTimeout`.
     The `msg.Term > r.term` test closes `msg.Term == r.term`: a replica that
     already voted in T would otherwise grant a pre-vote for that decided term,
     and the real-vote round would deny every grant. Safety is not at stake
     (one vote per term is enforced on the real-vote path); wasted elections
     are.

   Leadership-transfer votes (`Hint == From`) are exempt from the known-leader
   clause, because the outgoing leader asked for the election.

   A vote that passes these tests is still withheld while `voteHeldDown()` or
   `votePromised()` holds: the replica owes a leader its vote window under
   `LeaseRead` (Section 15). The one exception is the promise only, not the
   hold-down: a transfer-hinted request at the term after the promise's, which
   only the promisee's transfer can produce (`transferReleasesPromise`). The
   refusal takes the ordinary rejection path.

The candidate's place in this replica's configuration is not a gate. A replica
that has not received a change does not list the server the change adds, or
still lists it as an observer, and the shard may need its vote for that server
(PhD 4.1, p. 36). The candidate's own configuration counts the votes: it says
which replies count and how many are needed. A candidate that is not a voter
does not campaign (`checkSelfRole`), and one that campaigns all the same cannot
unseat a working leader with ordinary requests: under CheckQuorum, a replica
that heard from its leader within the minimum election timeout changes neither
its term nor its vote (PhD 4.2.3, p. 42; `dropHighTermVote` and `leaderActive`).

A RequestVote with the transfer hint (`Hint == From`) at exactly `r.term + 1` is
not held off by a working leader. The replica moves to the new term and grants
the vote if the candidate's log is up to date and the `LeaseRead` rules above
allow it. The leader's `TimeoutNow` starts that campaign (`handleTimeoutNow`,
`campaign`).

A granted PreVote response echoes `msg.Term` (the prospective term) so the
pre-candidate counts it at the term it is campaigning for. A REJECTED PreVote
response carries the responder's own `r.term`. Echoing the prospective term on
a rejection is unsafe: `step` treats a rejected `RequestPreVoteResp` with
`msg.Term > r.term` as term-advancing, so the pre-candidate would step down at
T+1 and then force the legitimate leader down through its stale-term reply,
which is the disruption PreVote exists to prevent.

When granting a real vote the election tick is reset to zero, extending the
current leader's implicit lease window.

### CheckQuorum vote dropping

`dropHighTermVote` drops a higher-term `RequestVote` while this node heard from
a live leader within the last election timeout (Paper §6 last paragraph, PhD
p.42). Transfer-hinted votes are exempt, but only at exactly `r.term + 1`.
`Hint` is a value the SENDER chooses, and RequestVote is not bound to committed
membership on the receive path (a member that recovered at a new address has to
be able to campaign during quorum loss), so unbounded, a forged
`RequestVote{Hint: From, Term: r.term + 1000}` walks past the lease and steps
the live leader down repeatably. A legitimate transferee campaigns at leader
term + 1 and therefore arrives at exactly `r.term + 1`; a peer far enough
behind for a larger gap has by definition not heard from the leader within the
election timeout, so the lease clause is already false.

This removes the amplification, not the disruption: a plain RequestVote still
forces a term advance whenever no leader lease is live.

### Term ceiling

`maxAdoptableTerm` (= `proto.MaxTerm` = `math.MaxUint64 - 1024`) is an
exclusive upper bound on a term this replica will adopt from the wire
(`ErrTermCeilingExceeded`), with the same bound repeated in `becomeCandidate`
where the increment happens. Nothing
bounds `Term` in the wire encoding, and adopting one near the ceiling is
unrecoverable in two ways: `becomeCandidate` does `term++`, so a node parked at
the maximum WRAPS to term 0 on its next campaign, after which it can vote a
second time in a term it already voted in; and even without the wrap, a node
driven to the ceiling can never campaign again, so one message permanently
removes a voter. Terms advance by one per election, so no cluster reaches this
range by running.

The same bound, and its index twin `proto.MaxLogIndex`, govern **snapshot
admission and persisted state**. `InstallSnapshot` is delivered process-locally
once the artifact is on disk, so it never meets `step()`'s wire gate; unchecked,
a snapshot at `Index = MaxUint64` would restore cleanly and then wrap
`markerIndex`, `firstIndex` and every remote's `next` to 0, durably, because
LogDB had already recorded it. `proto.Snapshot.CheckBounds` is applied
at every door: the transport's chunk validation, both LogDB `SaveSnapshot`
implementations, `handleSnapshot` (`proto.ErrLogIndexOutOfRange` /
`proto.ErrTermOutOfRange`, logged at ERROR: a peer-chosen value fails the
message, never an invariant), both LogDBs' `SaveState` batch path, and a leader
refuses proposals once its log has reached `proto.MaxLogIndex`. `newRaft`
refuses to open persisted state only at the CEILING (`persistedCeiling`, a few
below `math.MaxUint64`, where `+1` wraps): state admitted just below the bounds
can be moved by local transitions, and an open check at the admission bound
would refuse state the replica produced itself.

### Randomized election timeout

The election timeout is randomized in `[electionTimeout, 2*electionTimeout)`
using a `math/rand` PRNG seeded from `crypto/rand`
(`newRaft`/`resetElectionTimeout`):

```go
r.randomizedElectionTimeout = r.electionTimeout + r.rng.Intn(r.electionTimeout)
```

### Quorum calculation

`tallyVotes` counts grants and rejections over the CURRENT configuration's
voting set. The election is decided early when `granted >= quorum` or
`rejected > total - quorum`.

```go
func (r *raft) votingMembers() (n int, self bool) {
    n = len(r.remotes) + len(r.witnesses)
    self = !r.selfRemoved && !r.isObserver
    if self {
        n++
    }
    return n, self
}

func quorumOf(n int) int { return n/2 + 1 }
```

`votingMembers` is the one place that says how many voters and witnesses the
configuration lists and whether this replica is one of them. Every majority is
`quorumOf(n)`, and this replica's own vote, match or acknowledgement counts
only when `self` is true. With no voting member listed there is no majority:
nothing commits, no election round is won or lost, and no read is answered.

Both the quorum and the tally are taken over the same configuration, so a
mid-election membership change cannot produce a win on fewer votes than that
configuration requires:

- `countVotes` ranges the configuration's voting set and looks each member up
  in `r.votes`, rather than ranging `r.votes` directly, so a grant from a
  replica no longer in the configuration is not counted. Self is tallied only
  when `votingMembers` lists it.
- `handleVoteResp` discards responses from replicas outside the voting set
  (`isVotingMember`).
- `purgeDepartedVotes` drops vote records whenever the configuration is
  reshaped, because `r.votes` is otherwise cleared only on the next campaign
  and a shrinking voting set lowers the quorum while stale grants remain
  countable.

Both full replicas and witnesses vote in elections. This is the same unified
quorum used for commit advancement (Section 6), for ReadIndex confirmation
(Section 8), for `hasQuorumActive`, and for the read lease (Section 15).

## 4. Log replication

### sendAppend

Called per-follower to send `Replicate` (AppendEntries) messages. In Replicate
state it PIPELINES: after each send `optimisticUpdate` advances `rm.next`, so
the loop continues while more entries exist and the inflight window has
capacity. This reduces catch-up from O(N/batch) round-trips to
O(N/batch/inflights). In Probe state exactly one message is sent.

1. Skip if `rm.isPaused()` (probe already sent, snapshot in progress, or
   inflights full).
2. Look up `prevLogTerm` at `rm.next - 1`. If unavailable (compacted), fall
   back to `sendSnapshot`.
3. Fetch entries from `rm.next` to `lastIndex + 1`, bounded by
   `maxReplicationPayload` bytes and then by `limitEntryCount`. If unavailable,
   fall back to `sendSnapshot`.
4. An empty entries slice is still sent in Probe state: the follower uses
   `prevLogIndex`/`prevLogTerm` to detect divergence and returns a hint. In
   Replicate state an empty slice means the peer is caught up and nothing is
   sent.
5. Send `Replicate` with `LogIndex` (prevLogIndex), `LogTerm`, entries, and the
   current `committed` index.
6. In Replicate state: advance `rm.next` optimistically and record the last
   entry index in inflights, then loop.
7. In Probe state: set `probeSent = true` to pause further sends. The first
   probe after a snapshot transfer also starts the wait described in "Snapshot
   status and the post-transfer wait" (Section 7).

### handleAppend

Follower processing of AppendEntries:

1. Refuse a `Replicate` from any replica but the known leader of the term
   (`ErrReplicateNotFromLeader`). Otherwise reset the election tick, record the
   leader ID, and `recordActivity()`.
2. If `msg.LogIndex < committed` the entries are stale. Answer immediately with
   `ReplicateResp{LogIndex: committed}` and return. This keeps `tryAppend` from
   ever seeing a conflict at or below the committed index.
3. Refuse the whole batch, before the log is touched and without a response,
   when its last entry would sit above `proto.MaxLogIndex`
   (`proto.ErrLogIndexOutOfRange`), or when any entry's term is 0 or above
   `msg.Term` (`proto.ErrTermOutOfRange`): no leader can have written such an
   entry, and persisting one would poison `lastTerm` across restarts.
4. Look up the term at `msg.LogIndex` once and call `appendAfter`, which runs
   `log.appendAt`: the checks of `tryAppend` (below) on that one result. One
   case differs:
   when `msg.LogIndex == committed` and the lookup of that entry's term fails
   with `ErrTermUnreadable`, the append goes ahead without the term lookup,
   because a committed entry matches in every later leader's log. It is refused
   if the log already holds a next entry whose term differs or cannot be read.
   Every other lookup error is refused, and no store in this repository returns
   `ErrTermUnreadable` today. An error returns without a response.
5. On success: advance commit to `min(msg.Commit, lastIdx)`, where `lastIdx` is
   the last index covered by the append, and respond with `ReplicateResp`
   carrying `lastIdx`.
6. On failure: respond with `Reject: true` and a backtracking hint (below).

### Rejection hints and term-based backtracking (Paper 5.3)

The follower builds one of two hint shapes:

- `msg.LogIndex > lastIndex` (the follower's log is shorter):
  `Hint = lastIndex`, `LogTerm = 0`.
- term mismatch at `msg.LogIndex`: `LogTerm = conflictTerm` and
  `Hint = firstIndexOfTerm(conflictTerm)`, so the leader can skip the entire
  conflicting term in one round-trip. If the entry at `msg.LogIndex` is
  compacted, it falls back to `Hint = msg.LogIndex`, `LogTerm = 0`; any other
  failed term lookup gets no response (step 4 above).

`raft.declineRemote` consumes it on the leader:

- `hintTerm == 0`: delegate to `remote.declineFrom` (index-based).
- Replicate state: fall back to `match + 1`, which is known safe. A rejection
  at or below `match` is stale and ignored.
- Probe/Snapshot state: a rejection whose index is not `rm.next - 1` is stale
  and ignored. Otherwise, if the leader holds entries at `hintTerm`, set
  `next = lastIndexOfTerm(hintTerm) + 1`; if it holds none, set
  `next = min(hintIndex, rejectedIndex)`.

The hint in that last branch is peer-supplied and is only ever meaningful as a
BACKTRACK, so it is clamped. Log matching guarantees an honest follower can
never name a higher index, but unclamped, a follower replying `Hint: 1<<62`
drives `next` past the end of the leader's log; `sendAppend`'s term lookup then
fails and falls through to `sendSnapshot`. On a shard with no snapshot,
`sendSnapshot` sends nothing and resets the peer to probe at `match + 1`, so
the peer recovers, but only after a wasted round. `remote.declineFrom` applies
the identical clamp.

### handleAppendResp

Leader processing of AppendEntries response:

1. Mark the remote active.
2. On **reject**: `declineRemote(rm, msg.LogIndex, msg.Hint, msg.LogTerm)`. If
   the next index actually moved, fall back to probe from replicate state and
   retry immediately with `sendAppend` (or `sendWitnessAppend` for a witness).
3. Refuse a match index beyond the leader's own log. A follower only ever
   echoes an index the leader sent it, so a higher one cannot be real, and
   accepting it would push `rm.match` past `lastIndex` and let `tryCommit`
   advance the commit index over entries that do not exist.
4. On **success**: `rm.update(msg.LogIndex)`, then `rm.respondedTo()` unless
   the remote still owes an answer to its first probe after a snapshot and this
   response is not that answer. If the match advanced: `tryCommit()`, followed
   by `broadcastAppend()` when it commits, and `TimeoutNow` when the remote is
   the leader transfer target and is now caught up.
5. In Replicate state, free inflights up to `msg.LogIndex` and send more if the
   window has capacity.

The commit broadcast in step 4 does NOT reach a follower that is fully caught
up in `remoteReplicate`, because `sendAppend` returns early when there is
nothing to send for such a peer. Those followers learn the new commit index
from the next heartbeat or the next real append. That early return is a
deliberate volume tradeoff; etcd/raft makes the opposite choice.

### tryAppend

The log matching check (Paper 5.3). It verifies
`matchTerm(prevLogIndex, prevLogTerm)`, then rejects a non-contiguous batch
with `ErrGappedEntryBatch` before any mutation (the offset arithmetic and
`inMemory.merge` both assume `ents[i].Index == prevLogIndex+1+i`, and a gapped
batch would corrupt the in-memory log). It then finds the first conflicting
entry via `getConflictIndex` and appends from the conflict point; already
matching prefix entries are preserved.

**Safety property**: `getConflictIndex` skips entries at or below the committed
index (Paper 5.1 guarantees committed entries match across all servers). This
prevents falsely identifying committed entries as conflicts when the same batch
drain advances the committed index partway through processing multiple
`Replicate` messages. A compacted index is skipped for the same reason; only
an index past the end of the log (above `lastIndex`) is reported as the append
point. A term inside the log that cannot be read is returned as an error:
nothing is truncated, and `handleAppend` drops the message without a response.

### Replication chunking

`sendAppend` bounds each `Replicate` message two ways.

**Bytes.** `maxReplicationPayload` is set from `Config.MaxApplyEntrySize`,
whose default is `config.MaxReplicationPayloadBytes` = 16,711,672 bytes
(~15.94 MiB). `Config.Validate` refuses any larger value, so the field cannot
legally exceed the replication bound.

```go
entries, err := r.log.entries(rm.next, r.log.lastIndex()+1, r.maxReplicationPayload)
```

`raftLog.entries(low, high, maxSize)` returns entries from `[low, high)` up to
`maxSize` total bytes, always returning at least one entry.

The default is derived from the transport rather than chosen for roundness:
`MaxReplicationPayloadBytes` is `transport.MaxFrameSize` minus frame and batch
framing overhead, so a single Replicate message fits in one frame. A batch that
does not is rejected at marshal time and DROPPED, and because the follower's
next index never advances, raft rebuilds the identical oversized batch forever.
The follower can never catch up and there is no snapshot fallback, since the
entries still exist. A value of 0 means unlimited and is not usable in
production for the same reason.

**Count.** `limitEntryCount` caps a message at `proto.MaxEntriesPerMessage`
(10000). The byte bound alone is not enough: a follower catching up on small
entries produces a message that exceeds the wire's entry-count limit, every
peer's decoder rejects it with `proto.ErrTooManyMessages` and resets the
stream, and the leader rebuilds the identical message on the next cycle. The
count bound has to be applied wherever the byte bound is. Truncating costs
nothing because `sendAppend` pipelines.

The follower acknowledges each batch with `ReplicateResp`, the leader advances
`rm.next` and sends again, so catch-up streams in bounded increments with no
explicit chunking state.

### Witness replication behavior

Witnesses are voting members that do not store full log entries. During
`broadcastAppend` the leader sends `Replicate` to remotes and observers, and
metadata-only `Replicate` to witnesses via `sendWitnessAppend`:

```go
func (r *raft) broadcastAppend() {
    for id := range r.remotes {
        r.sendAppend(id)
    }
    for id := range r.observers {
        r.sendAppend(id)
    }
    for id := range r.witnesses {
        r.sendWitnessAppend(id)
    }
}
```

`sendWitnessAppend` is `sendAppend` with `makeMetadataEntries` applied: each
entry is replaced by `proto.Entry{Index, Term, Type: EntryMetadata}` with no
`Cmd`. Config-change entries and the bootstrap `EntryInitialMembership` are
preserved intact, because a witness must apply membership changes to hold the
correct configuration, and the bootstrap entry is how a witness learns the
initial configuration at all. Witness `match` is tracked from these
metadata-only acks and counts toward the unified quorum (Section 6).

Observers receive the same full `Replicate` messages as voters. There is no
proactive catch-up mechanism for a lagging observer: `sendAppend` falls back to
`sendSnapshot` once the leader's log is compacted past the observer's next
index. Observers are non-voting, so their lag affects neither commit safety nor
election safety. Operators tune `CompactionOverhead` to retain enough history
for observer replication.

### Entry compression

When `Config.EntryCompressionType == config.Snappy`, `handleLeaderPropose`
compresses `EntryNormal` payloads with `CompressEntry` before append. Config
changes are never compressed, so they stay readable regardless of a replica's
compression configuration. The compressed flag rides in the entry type
(`proto.EntryCompressFlag`), so a type test on an entry in the log masks with
`proto.EntryTypeMask`. The leader's propose check runs before compression and
compares the whole type: it first refuses any bit outside the mask with
`ErrReservedEntryType`.

## 5. Remote state machine

Each peer tracked by the leader has a `remote` struct (`remote.go`) with three
states:

```
                     +---------- success -----------+
                     |                              |
  [Probe] ----respondedTo()----> [Replicate] -------+
    ^  ^                              |
    |  |               unreachable / reject / stalled window
    |  |                              |
    |  +--------- becomeProbe --------+
    |
    +-- follower ack (respondedTo, match >= snapshotIndex)
    |   or countdown expiry (tickSnapshotWait)
    |
  [Snapshot] <--- sendSnapshot --- [Probe/Replicate]
```

**Probe**: one message in flight, gated by `probeSent`. The leader waits for
the response to discover the follower's position. A `HeartbeatResp` repeats
the probe only when no `Replicate` of the current term to that peer still
waits to be sent.

**Replicate**: sliding window of up to `maxInflightMsgs` (256) messages in
flight. `rm.next` advances optimistically on send.

**Snapshot**: a snapshot is being transferred or awaiting the follower's
raft-level acknowledgment. `isPaused()` is unconditionally true for the whole
phase. `becomeSnapshot` arms a backstop countdown of `snapshotTransferTicks`
(60) so a peer cannot sit paused forever if the transfer's status report never
arrives. It also fires when a transfer is only slower than the bound; the
running stream is not cancelled. A real status report overwrites that value rather than adding
to it. The transfer outcome report (`SnapshotStatus`) does NOT un-pause the
peer either; it re-arms the countdown. The peer exits to probe via the
follower's `ReplicateResp` ack (`respondedTo` with `match >= snapshotIndex`) or
countdown expiry. See Section 7, "Snapshot status and the post-transfer wait".

`becomeProbe` from snapshot state sets `next = max(match+1, snapshotIndex+1)`,
since the peer holds the snapshot data through `snapshotIndex`.

### Inflights (`inflights.go`)

Circular buffer of in-flight entry indices, lazily allocated on the first
`add()`. `freeTo(index)` frees all entries at or below the given value.
`full()` returns true when `count >= size`.

The window therefore drains only from ABOVE, which a peer RESTART can make
impossible: the outstanding messages went to the peer's previous incarnation,
and every ack the returning peer can send reports a position BELOW the window,
so it frees nothing. Since a full window is what makes `isPaused` true, the
peer would never be sent another entry. `handleHeartbeatResp` breaks that cycle
with `freeFirstOne()`, which releases the oldest slot without its ack: the
heartbeat response proves the peer is alive, so exactly one message is let
through, acked normally if the window was merely busy and rejected if the peer
restarted, and the rejection drives `declineFrom` back to `match + 1`. This
mirrors etcd/raft's `MsgHeartbeatResp` handling. `handleHeartbeatResp` records
that it released a slot (`forceSend`) so the send is not skipped for a ReadIndex
heartbeat; under sustained ReadIndex load every heartbeat carries a context, so
a `Hint == 0` response may never arrive and the released slot would be leaked
window capacity. The stall is not detectable from leader state alone: a busy
peer and a wedged one have the same match, next and window shape.

`handleHeartbeatResp` also repairs the other stall shape: `remoteReplicate`
with `next > lastIndex` and `inflights > 0` means the leader has nothing more
to send yet entries remain unacknowledged, which happens when both the
Replicate messages and the follower's rejections were dropped. That falls back
to probe.

### declineFrom

Index-based backtracking, used when the follower supplied no term hint:

- **Replicate state**: fall back to `match + 1` (known safe).
- **Probe/Snapshot state**: `next = max(1, min(rejectedIndex, hintIndex + 1))`,
  matching the dragonboat reference's `decreaseTo(rejected, last)` formula.

Both forms return false for a stale rejection, which the caller reads as "do
not retry".

## 6. Commit calculation

### tryCommit

Uses a pre-allocated sort buffer (`r.matched`) to find the median match:

```go
func (r *raft) tryCommit() bool {
    n, self := r.votingMembers()
    if n == 0 {
        return false  // no voting member, no majority
    }
    r.matched = r.matched[:0]
    // The leader's own match is its DURABLE index, not lastIndex(): an
    // entry it has appended but not yet fsynced must not count toward the
    // commit quorum, or a leader crash could lose an entry it had already
    // reported committed. It counts only when the leader is listed.
    if self {
        r.matched = append(r.matched, r.log.inmem.savedTo)
    }
    for _, rm := range r.remotes {
        r.matched = append(r.matched, rm.match)
    }
    for _, wm := range r.witnesses {                  // unified quorum:
        r.matched = append(r.matched, wm.match)       // witness metadata
    }                                                 // acks count too
    slices.Sort(r.matched)
    mci := r.matched[n-quorumOf(n)]
    return r.log.tryCommit(mci, r.term)
}
```

The `N-quorum`-th element from the sorted match array is the highest index
replicated to a quorum. `log.tryCommit` additionally verifies the entry at that
index has the leader's current term (Paper 5.4.2: leaders only commit entries
from their own term).

Because the leader's own contribution is its DURABLE index, a commit can be
blocked purely on local durability. That case is re-evaluated at the
persistence edge: `Peer.Commit` calls `tryCommit()` again once `savedTo` has
advanced and broadcasts if the commit index moved. It does the same after a
batch that contains a committed configuration change, even when nothing was
saved: a removal can shrink the quorum, so entries that a majority of the new
configuration already holds become committable at that moment. This mirrors
etcd's async-storage-writes design.

A follower advances its commit index through the same term check.
`handleHeartbeat` calls `log.tryCommit(min(msg.Commit, lastIndex), r.term)`
rather than a bare `commitTo`. A heartbeat carries no log-matching proof, and an
entry from an older term is exactly the tail a new leader may still truncate;
an entry at `r.term` was appended through `handleAppend`, which log-matched the
prefix beneath it. The cost is at most one heartbeat interval for a follower
whose tail is behind the current term.

### Unified quorum (election == commit)

```go
// Single quorum over the voters and witnesses the configuration lists,
// used for BOTH elections and commit advancement.
n, self := r.votingMembers()
q := quorumOf(n)
```

Witnesses vote in elections, so they **must** also be counted toward the commit
quorum. `tryCommit` includes each witness's `match` (tracked via the
metadata-only Replicate acks of `sendWitnessAppend`) in the sorted match array
alongside the full replicas and, when the leader is listed, its own durable
index.

**Why a unified quorum is required (safety).** If the commit quorum excluded
witnesses (computing it over data nodes only) while the election quorum
included them, the two quorums would be taken over different member sets and
need not intersect in any node holding a committed entry. A commit could then
land on a data-node minority, and a candidate that never saw that entry could
win election on witness votes and truncate it, violating **Leader
Completeness** and silently losing committed data. Counting witnesses in both
quorums restores quorum intersection. This matches the dragonboat reference,
whose single `quorum()` spans `remotes + witnesses`.

**Why witness metadata is sufficient for safety.** A witness stores each
entry's `(Index, Term)` but not its `Cmd`. That is enough to gate commit via
its `match` index and to enforce the up-to-date check during elections, so a
candidate that never saw a committed entry can never win.

**Residual trade-off: durability under permanent storage loss.** A commit may
rest on a `{leader + witnesses}` quorum with its payload on the leader alone.
Committed data survives any minority of *crash-restart* failures: a full
replica holding the entry is required to win any subsequent election, so the
entry is at worst briefly unavailable until such a replica returns. But if
every full replica holding an entry suffers *permanent* storage loss (the
leader's disk is destroyed while the other full replicas lag), the entry is
unrecoverable, witnesses hold no payload, and the shard stalls: no surviving
replica can pass the witnesses' up-to-date vote check, and recovery requires
operator intervention (snapshot import at an earlier index). This is inherent
to the witness design and matches the dragonboat reference.

### Witness policy is replicated state

`WitnessConfig.RequireFullReplicaMajority` (default true) bounds membership
*shape*: it rejects any witness-add or full-replica-removal that would leave
the full replicas unable to form a quorum on their own. It does **not** prevent
an individual commit from resting on `{leader + witnesses}` when the other full
replicas lag; it only bounds how witness-dependent the membership can become.
Set it false for witness-heavy deployments that knowingly accept the exposure.
`WitnessConfig.MaxWitnesses` caps witness fan-out (0 = no cap).

The policy lives in `proto.Membership` (log, snapshots, WAL) alongside the
member maps. It is seeded at shard bootstrap from `config.WitnessConfig` and
changes only via an `UpdateWitnessPolicy` config change (type 4) committed
through Raft (`Host.RequestUpdateWitnessPolicy` /
`SyncRequestUpdateWitnessPolicy`). Every replica therefore enforces the same
policy regardless of local configuration, and the policy survives restarts from
the replicated state.

A policy update must be satisfied by the CURRENT membership at validate time
(tightening a cap below the current witness count is rejected with
`ErrTooManyWitnesses`); reshape first, then tighten. Apply is unconditional so
an already-committed policy change replays identically on every replica.

Enforcement happens at validate-time gates only, never on the deterministic
apply path:

- `Peer.ValidateConfigChange`, called by the Host membership API against the
  published membership snapshot, so a caller gets a prompt error instead of a
  hung `RequestState`.
- `Peer.ProposeConfigChange`, against the mutable step-worker-owned membership.
- `raft.handleLeaderPropose` -> `validateProposedConfigChange`, the leader's
  last gate before log append. `NewPeer` wires `raft.validateConfigChange` to
  `Peer.validateProposedConfigChange`, so this runs the FULL
  `membership.validate`. It closes the follower-forward path, where a wire
  `Propose` reaches the leader having run none of the other two.
  `raft.validateConfigChangePolicy` is the fallback for a bare `raft` with no
  membership installed (the unit tests and the adversarial harness); it
  enforces the subset of rules raft can answer from its own remote/witness
  tracking, and is deliberately not run alongside the full validator.

## 7. Snapshots

### Message admission: wire vs in-process injection

`raft.step` runs five admission gates before any role dispatch, in a fixed
order. Each gate's placement is a safety property.

**Process-local types from the wire.** `InstallSnapshot`, `SnapshotStatus`,
`Unreachable` and `LeaderTransfer` are refused at ANY term when the origin is
remote (`ErrWireLocalMessage`). None of them is ever exchanged between
replicas: a snapshot travels as a `SnapshotHeader` plus chunks
(`stepWorker.sendMessages` routes `InstallSnapshot` to `sender.SendSnapshot`),
and the other three are reports about work this host itself performed.

**Zero term.** Six message types carry no term, because nothing in this process
produces one for them: `Propose` and `ReadIndex` (built by the engine's
batching), `InstallSnapshot` (built by the snapshot receive path after the
artifact is persisted and verified), `SnapshotStatus` and `Unreachable`
(transport-local notifications), and `LeaderTransfer` (the host's admin API).
`Term == 0` is accepted only for a LOCAL-origin message of one of those six
types (`ErrZeroTermMessage` otherwise). Every type produced by `send()` carries
`r.term`, so a zero term on one of those would bypass every term comparison: a
`Replicate` could advance a follower's commit index over its uncommitted tail, a
vote response could escape the stale-term filter, and a `Heartbeat` could
install a leader at any term. `Propose` and `ReadIndex` are deliberately still
accepted from the wire WITH a term: followers forward both to the leader, and
`send()` stamps the sender's term on the forward.

**Term ceiling.** See Section 3.

**CheckQuorum vote dropping.** See Section 3.

**`TimeoutNow` sender.** A higher-term `TimeoutNow` from a replica other than
the known leader is refused (`ErrTimeoutNowNotFromLeader`) before its term is
adopted.

The zero-term exemption belongs to the DELIVERY PATH, not to the message type. All six
decode off the wire (`proto.Message.UnmarshalFrom` accepts any known type), the
transport hands whole batches to `hostMessageHandler.HandleMessage` with no
type filter, and the handler delivers into the SAME per-shard inbox the
in-process injectors use.

`proto.Message.Origin` (`proto.MessageOrigin`) makes the two distinguishable.
It is process-local: `MarshalTo` never writes it, and `UnmarshalFrom` and
`Reset` force it to `OriginRemote`, so no peer can express it and a pooled
message cannot leak a stale stamp. `Node.Deliver` / `Engine.DeliverMessage`
(the wire path) stamp `OriginRemote`; `Node.DeliverLocal` /
`Engine.DeliverLocal` (used by `deliverSnapshotControl` and the host's
`LeaderTransfer`) stamp `OriginLocal`. The step worker's deferred-snapshot
buffer re-injects through `Node.redeliver`, which preserves whatever the
message already carried.

`Peer.Handle` repeats the origin check at the membership-adoption site, because
that is the code that replaces the set every majority is computed over. A wire
`InstallSnapshot` carries a full `Membership` and its own `ConfigChangeID`,
both chosen by the sender, with no term, no log match and no committed entry
behind them; adopting one lets any authenticated shard member redefine the
voting set of every replica it can reach. `Handle` also refuses an
`InstallSnapshot` whose membership has a wire version this build does not
support (`proto.ErrUnsupportedVersion`).

### Snapshot membership persistence

Snapshots persist full membership information, including the config-change ID,
the witness policy, and all members (voting, observer, witness).
`LogDB.ReadState(shardID, replicaID)` returns that membership alongside the
hard state, so recovery restores the cluster topology without requiring
external configuration. It is the BASE configuration a restart starts from; the
committed tail above it is folded separately (Section 2, "Restart and the
stale configuration tail").

### handleSnapshot

Processes `InstallSnapshot` on a follower (Paper Figure 13).

1. **BOUNDS gate.** Refuse a snapshot whose position is outside the protocol
   range (`Snapshot.CheckBounds`): `proto.ErrLogIndexOutOfRange` at or above
   `proto.MaxLogIndex`, `proto.ErrTermOutOfRange` at or above `proto.MaxTerm`.
   The transport's chunk validation and LogDB admission apply the same
   predicate; this is the last gate before the position becomes the log's
   arithmetic base.
2. **SIZE gate.** Refuse with `ErrTooManyVotingMembers` when the snapshot's
   membership names more voting members than the ReadIndex `ackBits` word can
   address (`votingBitsFor > maxVotingMembers`). This is the one place
   a configuration enters the shard without having passed an admission check:
   proposals are bounded by the propose-time validators, bootstrap and import
   by the Host's `MaxVotingMembers` checks, and a snapshot's membership by
   nothing between the wire and `rebuildRemotesFromMembership` (proto decodes
   up to `MaxMembershipEntries`). Accepting one would restore the log to
   a configuration this replica cannot track: `Peer.Handle` would then fail in
   `syncRaftRemotes` with `ErrTooManyVotingMembers`, which latches and fails
   the shard. It is a REJECTION rather
   than a clamp because dropping members to make the configuration fit computes
   quorum over a set no committed entry put there, which is a split-brain, not
   a degradation.
3. **SENDER gate.** Refuse with `ErrSnapshotNotFromLeader` when
   `leaderID != noLeader && msg.From != leaderID`. This is the same gate
   `handleHeartbeat` applies, applied to the strictly more powerful message: a
   heartbeat carries no log-matching proof and may move the commit index, while
   an `InstallSnapshot` carries no proof either and may REPLACE the entire log
   and rebuild the voting set from a membership the sender chose. The gate has
   to come first rather than only guarding the accepting branches, because the
   writes in step 4 run even on the reject path: without it,
   any authenticated shard member could hold a healthy follower's election
   timer at zero indefinitely, and install itself as that follower's
   `leaderID`, simply by retransmitting one long-obsolete snapshot. Suppressing
   an election is not a lesser power than winning one. The term is not
   checked here or in `step`: both places that build an `InstallSnapshot` leave
   the message term at 0, so the lower-term and higher-term branches of `step`
   do not run for it. What bounds a stale install is its index: step 5 rejects
   one at or below the committed index.
4. Reset `electionTick`. Record `leaderID = msg.From` only when the message
   carries a term. The installs the host injects after receiving a snapshot
   carry none (message term 0) and are no evidence of who leads the current
   term: one arriving with no leader known installs the snapshot and answers
   the sender but leaves `leaderID` unset, and the next `Replicate` or
   `Heartbeat` of the current term records the leader. With a leader known the
   gate in step 3 has already established that the sender is that leader, so
   it stays recorded.
5. Reject if `ss.Index <= committed` (the snapshot is stale), answering with
   `ReplicateResp{LogIndex: committed}`.
6. **Term lookup.** If `ss.Index` is in the log but its term cannot be read,
   refuse with `ErrSnapshotLogUnreadable` and send no response: restoring would
   discard entries this replica may have acknowledged. At the log's last index
   there is nothing above to lose, so step 8 restores.
7. **Log matching optimization**: if the existing log has an entry at
   `ss.Index` with the same term **and no snapshot is pending persistence**,
   advance the commit index (`commitTo`) and the processed marker
   (`appliedTo`). Entries following the snapshot point are retained, and
   remotes are NOT rebuilt, because retained entries may carry config changes
   newer than the snapshot's membership.

   Advancing `processed` here is a deliberate divergence from dragonboat and
   etcd, which advance only `committed`. It is what makes the
   no-pending-snapshot precondition load-bearing rather than cosmetic: a
   pending snapshot is the one `GetUpdate` has yet to hand to the engine, and
   it is cleared only by the engine's persistence ack. Taking this branch while
   one is pending would fast-forward both markers past a snapshot the engine
   has never seen, so the next `GetUpdate` would emit the now-superseded
   pending snapshot, rewinding the `LogReader` range behind the apply frontier
   (or failing the shard outright in `Peer.Commit`, where `ApplySnapshot`
   rejects it with `logdb.ErrSnapshotOutOfDate`), and silently skipping apply
   for every entry in
   `(pending.Index, ss.Index]`.

   When the terms match and a snapshot IS pending, refuse with
   `ErrSnapshotPending` and send no response. Restoring instead would discard
   the retained entries above `ss.Index`. The leader sends the snapshot again
   after its wait, and by then the pending one is persisted.
8. Otherwise call `log.restore(ss)`, which discards all entries, sets
   `committed = processed = ss.Index`, and clears the pending config-change
   bound; then `rebuildRemotesFromMembership(ss.Membership)`.
9. Respond with `ReplicateResp` carrying the snapshot index.

On both accepting branches (steps 7 and 8) `Peer.Handle` then adopts the
snapshot's membership as the configuration at `ss.Index` (`rebaseConfigFold`),
brings the remotes into line with it (`syncRaftRemotes`) and clears `joining`.
Configuration changes retained above `ss.Index` are folded when they commit.

`handleSnapshot` is idempotent for an already-applied snapshot: step 5 rejects
it and answers with the committed index.

### Snapshot sending

When `sendAppend` cannot resolve `prevLogTerm` or entries (the log is
compacted), it calls `sendSnapshot`:

1. Get the latest snapshot from `log.snapshot()` (inmem first, then the
   LogReader's persisted snapshot). If there is none, log a warning and call
   `rm.becomeProbe()`. Returning without touching the remote would leave
   `next` wherever the caller had put it, including past the end of the
   leader's log, where `term()` fails on every retry and nothing is ever sent
   to that peer again. `becomeProbe` re-seats `next` at `match + 1`, which the
   leader can always read.
2. Increment `r.snapshotSeq` and transition the remote to `remoteSnapshot`
   (paused) with that sequence.
3. Send `InstallSnapshot` with `Hint = snapshotSeq`. For a witness target the
   file data is stripped (`Filepath = ""`, `FileSize = 0`); a witness needs only
   Index, Term and Membership. The empty `Filepath` IS the statement that the
   transfer carries no payload.

The engine and transport handle chunked streaming, and the receiver reassembles
chunks on disk before calling `LogDB.SaveSnapshot`. See
[`../snapshots/engineering.md`](../snapshots/engineering.md) and "Snapshot pool" below.

### Snapshot status and the post-transfer wait

The transport reports the transfer outcome to the leader's raft layer as a
`SnapshotStatus` message. `Hint` echoes the transfer sequence the leader
stamped on the `InstallSnapshot` (`raft.snapshotSeq`, monotonic per raft
instance, transport-local and never on the wire to the follower).
`handleSnapshotStatus` discards a status whose sequence does not match the
remote's current `snapshotSeq`: a late report from a superseded attempt,
including a re-send of the SAME snapshot index, must not affect a newer
in-flight one. Delivery is retried briefly on a transiently full inbox
(`deliverSnapshotControl`, 5 attempts at 100ms). The status is one-shot, and
losing it would leave the peer paused with only the `snapshotTransferTicks`
backstop.

Neither outcome un-pauses the peer directly. Both set the `snapshotWaitTicks`
countdown, decremented once per leader tick by `tickSnapshotWaits`, which runs
BEFORE any quiesce early-return since a snapshot cycle can run entirely under
quiesce:

- **Success** arms `snapshotAckWaitMultiplier` (3) election timeouts. Transfer
  completion only means the bytes arrived; the follower may still be
  reassembling, persisting, and processing the snapshot. Probing in that window
  draws a rejection whose hint backtracks `next` into compacted territory,
  re-streaming the entire snapshot redundantly. The peer normally exits earlier
  via its own `ReplicateResp{LogIndex: ss.Index}` ack (`update` +
  `respondedTo` with `match >= snapshotIndex`, which goes to probe).
- **Failure** arms one election timeout as a retry backoff, so a persistently
  failing transfer (unreachable peer, full receiver disk) cannot re-stream full
  snapshots back-to-back.

Countdown expiry falls back to probe, resuming the normal retry path including
a fresh snapshot send. The first probe after leaving the Snapshot state arms
its own wait of three election timeouts; if the follower does not answer it,
`tickSnapshotWaits` sends the latest snapshot again. If the only
acknowledgement was at the index an empty probe checks, which may be the
snapshot's own late one, the leader sends one more probe first. The host runs at
most one transfer per shard and replica. A request made while one runs opens no
second stream: it is reported rejected, the peer waits one election timeout, and
the first request after the running transfer ends starts a new one. The running
transfer's own report carries an older sequence and is ignored. On the receiver,
a re-sent snapshot that is already
persisted is deduplicated: persistence is skipped, but the `InstallSnapshot`
raft message is re-delivered from LogDB (`HandleSnapshot` dedup branch), so a
follower whose original install delivery was dropped still advances and acks.

This mirrors the dragonboat reference's wait state and delayed snapshot ack.

### rebuildRemotesFromMembership

After a snapshot restore the peer set may have changed. This rebuilds
`remotes`, `observers` and `witnesses` from the snapshot's membership with
fresh `remote` structs, mirrors the snapshot's replicated witness policy into
`maxWitnesses`/`requireFullReplicaMajority`, re-derives `selfRemoved` and
the observer role and `roleMismatch` (a snapshot can carry a configuration this
replica is no longer in, or one that promotes or demotes it), and calls
`purgeDepartedVotes`.

### Snapshot recovery vs apply race

The engine's per-node `recovering` atomic flag gates **state machine access
only**. When a snapshot is being restored:

1. The snapshot pool raises `recovering` before calling `RecoverFromSnapshot`.
2. The step worker keeps draining the node's inbox and stepping messages, but
   calls `GetUpdate` with `moreEntriesToApply = false`, so no committed entry
   is extracted for apply. The processed marker does not advance, so those
   entries are re-offered once the gate clears. It holds entries the same way
   while a snapshot the inbox drain just installed awaits adoption
   (`snapshotAdoptionPending`): that is the window BEFORE the pool can raise
   `recovering`, in which the log's processed marker already sits at the
   snapshot index while the state machine does not, and extracting there would
   hand the apply worker a gapped batch (`ErrApplyGap`). Client work (proposals and
   ReadIndex) stays queued, which lets the queues apply their own backpressure:
   a full proposal queue refuses a proposal with `ErrDropped`, and a full read
   queue refuses a ReadIndex with `ErrSystemBusy`.
3. The apply worker parks before touching the state machine, and the commit
   worker skips piggyback extraction (handing the apply worker a batch would
   park it holding `commitPending`).
4. `InstallSnapshot` is deferred via `stepWorker.deferredSnapshots` and
   re-delivered afterwards. Handling one mid-recovery would move the log's
   snapshot floor out from under the recovery and leave a permanent apply gap.
5. The pool clears `recovering` and notifies the work signal.

This prevents the state machine from applying entries that exist in both the
snapshot and the log.

**The gate deliberately does NOT suspend protocol participation.** Nothing in
`Handle(RequestVote)` or `Handle(Heartbeat)` touches the state machine; only
`GetUpdate`'s committed-entry extraction does. Skipping the node entirely,
inbox drain included, was rejected: a recovering replica would answer no votes
and no heartbeats while its tick kept campaigning, and because
`RecoverFromSnapshot` runs arbitrary state-machine code with no time bound, two
concurrent recoveries could dissolve quorum with every node up. A replica that
cannot apply must still vote.

Recovery is visible in `ShardInfo.Health` as `recovering` (and `snapshotting`
during a save) rather than `healthy`, and through `Host.DiagShardGates`.

## 8. ReadIndex

Linearizable reads without log writes (PhD 6.4, Figure 6.4). The leader
confirms it still holds authority via a heartbeat quorum round.

### Batch coalescing

Multiple concurrent ReadIndex requests are coalesced into a single heartbeat
round. Each node has a dedicated MPSC `readIndexQ`, separate from the proposal
inbox. On each ready cycle the step worker drains ALL pending ReadIndex keys at
once (`drainAndHandleReadIndex`) and submits one `Peer.Handle(ReadIndex)` with
the first key as `batchKey`; the rest are registered as aliases through
`OnReadIndexBatched` BEFORE the submit, so a single-node shard that resolves
immediately cannot complete the batch key before its aliases exist. All keys
complete when the `batchKey` heartbeat receives quorum confirmation. This
reduces heartbeat overhead from O(N) per caller to O(1) for N concurrent
callers.

Within the raft layer, `handleLeaderReadIndex` defers the heartbeat broadcast
by setting `readIndexBroadcastPending`; `Peer.FlushReadIndex` sends one
broadcast with the latest ctx after all inbox messages are processed.

### Flow

```
Client ---ReadIndex(key)---> Host.ReadIndex()
                              |
                        append to readIndexQ (MPSC, batched drain)
                              |
Step Worker (per ready cycle)
  |
  +-- drain ALL keys from readIndexQ
  +-- register aliases, submit one ReadIndex msg with first key as batchKey
  |
  +-- Peer.Handle(ReadIndex msg) -> raft leader/follower handler
  |
  +-- leader checks roleMismatch, hasCommittedEntryAtCurrentTerm(),
  |     transferTarget
  |     |
  |     +-- single voting member, or valid lease? --> respond immediately
  |     +-- else: append to pendingReadIndex[], defer broadcast
  |
  +-- Peer.FlushReadIndex() -> broadcastHeartbeatCtx(readIndexCtx)
  |
  +-- Peer.GetUpdate() -> update.ReadyToRead = raft.readStates
  |
  +-- callback.OnReadyToRead() triggers for all aliases of batchKey
  |     |
  |     +-- mark as confirmed, set readIndex
  |     +-- if lastApplied >= readIndex: complete immediately
  |
  +-- (ReadOnly bypass: skip commit/apply pipeline for read-only updates)
  |
Apply Worker / OnApplied callback
  |
  +-- for each confirmed read where lastApplied >= readIndex:
  |     complete RequestState with readIndex value
```

### Key design points

**PhD 6.4 guard** (`hasCommittedEntryAtCurrentTerm`): the leader must have
committed at least one entry from its own term (the no-op) before serving
reads, otherwise the committed index may not reflect the true commit state.
Rejected with `ErrReadIndexNotReady`. A follower applies the same guard to its
OWN local reads before it forwards them; a read forwarded to it is exempt.

**Refusing a forwarded read**: a leader that refuses a forwarded read answers
with a rejecting `ReadIndexResp`, and the follower fails the reads waiting on
it with `ErrReadIndexNotReady`.

**Leader transfer guard** (PhD 6.4.1): `ErrTransferInProgress` while a transfer
is active. The old leader must not serve reads because the transfer target may
begin committing writes at any moment. The sentinel is exported as
`quicraft.ErrTransferInProgress` and is `Temporary`, so a caller matches it
with `errors.Is` rather than by message text.

**A campaigning replica refuses, it does not drop**: `stepCandidate` answers a
`ReadIndex` with the same not-leader error it gives a `Propose`. Dropping it
would leave a read that arrived during the election window hanging to its
deadline and reporting a timeout for what is a `Temporary` not-leader
condition.

**Role-mismatch guard**: `ErrWitnessRoleMismatch` on both the leader and
follower paths. A replica the configuration lists as a witness has been
receiving metadata-only entries, so its state machine never saw the data the
read would return. The leader-side check is needed in addition to the step-down
in `checkSelfRole` because a ReadIndex already in the same inbox batch would
otherwise still be answered.

**Heartbeat context correlation**: each ReadIndex batch gets a unique
`readIndexCtx`, carried in the heartbeat `Hint` field and echoed back in
responses, so concurrent batches are tracked independently.

**Context reservation**: `readIndexCtx` is pre-incremented before use, so the
first ReadIndex ctx is 1 (and wraps to 1, never 0). Context 0 means
that no ReadIndex is pending: `broadcastHeartbeat` passes ctx=0 only while
`pendingReadIndex` is empty, so the response to such a heartbeat never counts
for a read. While reads are pending it passes the latest `readIndexCtx`, so
each regular heartbeat also repeats their confirmation round.

**Unissued context refusal**: `handleHeartbeatResp` refuses a response whose
`Hint` exceeds `r.readIndexCtx` (`ErrReadIndexContextNotIssued`). The `<=`
matching rule below is sound only for a context this leader ISSUED:
`becomeLeader` zeroes the counter, `handleLeaderReadIndex` is the only writer
and only increments, so the set of contexts this leader's heartbeats can have
carried is exactly `{0} ∪ [1, readIndexCtx]`. A response echoing anything above
that bound would ack EVERY pending read from one message, including reads whose
confirming heartbeat has not been broadcast yet, and with the leader's pre-set
self-ack that is already a quorum of two.

**Batch confirmation**: a heartbeat response confirms all pending entries with
`ctx <= Hint`, because ctx is monotonically increasing within a term. Entries
are appended in ctx order, so the scan breaks at the first entry above the
response context.

**Out-of-order resolution**: resolved requests are compacted from
`pendingReadIndex` regardless of position, so a slow heartbeat response for
batch N does not block batch N+1 that already has quorum.

**Follower forwarding** (`handleFollowerReadIndex`): followers forward ReadIndex
requests to `r.leaderID`. When the leader's quorum confirms, it emits
`ReadIndexResp` back to the originating follower, identified by `pending.from`.
`handleReadIndexResp` refuses a response from anyone but `r.leaderID`
(`ErrReadIndexRespNotFromLeader`). The correlation key is a random 64-bit
draw (`nextRequestKey`), but the check stands on its own: a response from
another sender would serve a read at an index of the sender's choosing with no
quorum ever run, whatever the key. It deliberately does NOT check `msg.LogIndex` against the
local committed index, because the leader answers with ITS committed index,
which is by construction at or ahead of the follower's; that gap is the point
of ReadIndex, and the follower waits for `lastApplied` to reach the returned
index before serving.

**Bitfield-based ack tracking**: each `readIndexStatus` tracks heartbeat acks
with a `uint64` bitfield instead of a map. Replica IDs are mapped to bit
positions 0..63 via `raft.replicaToBit`, built in `becomeLeader` and rebuilt by
`rebuildReplicaToBit` on every membership change during leadership. This gives
zero-allocation ack tracking on the hot path and is the reason for the hard
64-voting-member cap
([`../membership-changes/engineering.md`](../membership-changes/engineering.md#the-64-voting-member-cap)).

```go
type readIndexStatus struct {
    key      uint64  // client correlation key (first key in batch)
    index    uint64  // committed index at request time
    from     uint64  // originating replica (own ID for a local read)
    ctx      uint64  // heartbeat correlation context
    ackBits  uint64  // bitfield: bit i set when replica i acknowledged
    ackCount int     // popcount of ackBits (avoids recomputing)
}
```

A `rebuildReplicaToBit` re-bases every in-flight entry's `ackBits` to self-only
(empty when this replica holds no bit) and arms a fresh confirmation round. Their acks were recorded under the OLD
mapping, so a replica whose position moved could ack again into a fresh bit and
be counted twice, letting a sub-quorum set satisfy the check.

**ReadIndex quorum**: `checkReadIndexQuorum` uses the unified quorum over
`votingMembers`. A leader holds an ack bit, and acknowledges its own read, only
when the configuration lists it; the answer without a round is given only when
the leader is itself the single voting member. Witness heartbeat acks count toward confirmation;
`rebuildReplicaToBit` assigns witnesses ack bits and `handleHeartbeatResp`
records their acks. Since witnesses vote in elections, the confirmation quorum
must span the same voting set so it overlaps with every possible
election-winning coalition.

**Bounded pending state**: `maxPendingReadIndex` (4096) caps in-flight requests
awaiting confirmation and `maxReadStates` (4096) caps resolved results not yet
drained; both reject with `ErrReadIndexOverloaded`. A resolved local request
that cannot be added to `readStates` is RETAINED as pending rather than
dropped, because a caller waiting without a deadline would otherwise hang
forever.

**Witnesses cannot serve ReadIndex**: `Host.ReadIndex` refuses on a witness
with `ErrInvalidOperation` before any raft work happens. Witnesses lack the
full log needed to provide linearizable reads. Their acks still count toward
another replica's confirmation quorum.

### End-to-end host pipeline

The raft-level flow produces `readStates` on the raft struct. These flow
through the engine and Host layers to complete the caller's request:

```
Host.ReadIndex(ctx, shardID)
  |
  +-- refuse if the host is closed or draining (ErrClosed, ErrDraining)
  +-- reject if this replica is a witness (ErrInvalidOperation)
  +-- refuse a paused shard or a sealed barrier (ErrShardPaused, ErrBarrierSealed)
  +-- refuse if the shard has no engine node yet (ErrShardNotReady)
  +-- refuse at once with ErrShardFailed if the failure latch has tripped
  +-- count the operation for drain (ErrDraining if a drain began meanwhile)
  +-- generate readKey (nextRequestKey: a random 64-bit draw, never zero)
  +-- create pendingRead{rs: RequestState} in ns.pendingReads map
  +-- enqueue readKey on the node's readIndexQ (ErrSystemBusy if full)
  +-- wake step worker
  |
Step Worker (step.go)
  |
  +-- Peer.Handle(ReadIndex msg) -> raft ReadIndex handler
  +-- Peer.FlushReadIndex()
  +-- Peer.GetUpdate() -> update.ReadyToRead = raft.readStates
  +-- callback.OnReadyToRead(shardID, update.ReadyToRead)
  |     |
  |     +-- match readKey in ns.pendingReads
  |     +-- set pr.readIndex, pr.confirmed = true (and for every alias)
  |     +-- if lastApplied >= readIndex: complete immediately
  |
  +-- (ReadOnly bypass: skip commit/apply pipeline)
  |
Apply Worker / OnApplied callback
  |
  +-- on each batch of applied entries:
  |     for each confirmed pendingRead where lastApplied >= readIndex:
  |       complete RequestState with readIndex value
  |
Caller
  |
  +-- rs.Result() returns once readIndex is reached
```

The `pendingRead` struct (`host.go`) tracks the batch:

```go
type pendingRead struct {
    rs        *RequestState
    readIndex uint64   // set when OnReadyToRead confirms
    confirmed bool     // true once readIndex is known
    aliases   []uint64 // other readKeys that share this ReadIndex result
}
```

A read completes in one of two places:

1. **OnReadyToRead**: if `lastApplied >= readIndex` when the heartbeat quorum
   confirms, the read completes immediately. The `lastApplied` load happens
   under `pendingReadsMu` so it is consistent with the map state.
2. **OnApplied**: otherwise the read stays pending, and each `OnApplied`
   callback scans confirmed pending reads and completes those whose
   `readIndex` has been reached.

### SyncRead

`Host.SyncRead(ctx, shardID, query)` wraps the asynchronous pipeline into a
synchronous linearizable read:

1. Call `Host.ReadIndex()` to get a `RequestState`.
2. Wait for it to resolve (`lastApplied >= readIndex`).
3. Return if the context has ended or the shard has stopped.
4. Execute the state machine's `Lookup(ctx, query)`, which now sees every write
   the read index covers.

`Host.SyncReadBuf` is the byte-slice variant: a state machine that implements
`sm.NALookupInto` copies the value into a pooled buffer.

### ReadOnly bypass

ReadIndex-only updates carry no entries, state changes, or snapshots.
`Peer.GetUpdate` detects this and sets `update.ReadOnly`:

```go
update.ReadOnly = !stateChanged &&
    len(update.EntriesToSave) == 0 &&
    len(update.CommittedEntries) == 0 &&
    update.Snapshot.Index == 0
```

The step worker checks `ReadOnly` after invoking the callbacks, sends any
messages, and skips the commit/apply pipeline. This bypasses the commit worker
(LogDB persistence), the apply worker, and the `commitPending` blocking flag.
ReadIndex confirmations are delivered inline in the step worker via
`OnReadyToRead`, eliminating three goroutine hops.

`stateChanged` is forced true by `Peer.InvalidatePersistedState`, which the
engine calls when an extracted update is discarded without being persisted (a
panic between `GetUpdate` and the commit hand-off). Without it, `prevState`
would permanently claim a term and vote that never reached disk, the next
update would classify as ReadOnly, and a vote granted in the lost update would
be answered by a `RequestVoteResp` with no WAL write behind it.

With batch coalescing, ReadIndex latency on a healthy cluster is dominated by
one heartbeat round-trip: leader to followers to leader.

## 9. Membership changes

Membership has its own feature folder:
[`../membership-changes/`](../membership-changes/architecture.md). The protocol
detail is in
[`../membership-changes/engineering.md`](../membership-changes/engineering.md),
which is where a change to `ConfigChange` handling, witness policy or the
identity binding belongs.

## 10. Quiesce mode

Quiesce reduces resource consumption for idle shards by suppressing normal
heartbeats and extending election timeouts. Idle means no proposals, config
changes, or reads for an extended period.

### Configuration constants (`quiesce.go`)

    quiesceThresholdMultiplier         = 10   (threshold = 10 * electionTimeout ticks)
    quiesceLivenessMultiplier          = 10   (livenessInterval = 10 * electionTimeout)
    quiesceElectionTimeoutMultiplier   = 3    (follower timeout = 3 * livenessInterval)

### Entry and exit

```
Normal Operation
  |
  +-- no activity for (electionTimeout * 10) ticks
  |
  +-- tryEnter() returns true
  |     |
  |     +-- leader: reset lease + electionTick, broadcastQuiesce() to all peers,
  |     |           then one round of heartbeats
  |     +-- follower: enters via Quiesce message from its own leader
  |
  v
Quiesce Mode
  |
  +-- leader: liveness probes every (electionTimeout * 10) ticks
  +-- leader: CheckQuorum still runs, paced by the liveness interval
  +-- leader: tickSnapshotWaits still runs
  +-- follower: election timeout of (livenessInterval * 3)
  |
  +-- any proposal, config change, read index, or inbound Replicate
  |     |
  |     +-- recordActivity() --> exit()
  |
  +-- a role change, a new term (even under the same leader), or a
  |   leader that becomes unknown or another one
  |     |
  |     +-- become*() --> exitQuiesce()
  |
  v
Normal Operation
```

**Leader tick**: `tickSnapshotWaits()` runs FIRST, before the quiesce
early-return, because a lagging follower's catch-up runs entirely on response
messages, none of which reset the quiesce idle counter, so a snapshot cycle can
start and finish under quiesce. Skipping the countdown would strand the
follower paused in snapshot state until the next proposal.

During quiesce the leader sends liveness probes (plain `broadcastHeartbeat`)
instead of the normal heartbeat cadence, and **CheckQuorum keeps running**,
paced by `livenessInterval` rather than `electionTimeout`. Freezing
`electionTick` there would freeze the step-down: a leader cut off from its
peers must still find that it has lost its quorum and step down, or it would
stay leader, and keep the clients that reach it waiting, for the whole
partition. The read lease does not depend on it: `hasValidLease` ages each ack
by the time elapsed since its round was sent and does not read `electionTick`,
so the lease lapses between probes on its own (Section 15). Losing quorum
steps the leader down exactly as in the normal path, and out of quiesce (see
role changes below), so it campaigns after the normal election timeout.

The quiesced CheckQuorum counts only the acknowledgements recorded since the
last check, and the next liveness probe goes out on the same tick as the first
quiesced check, too late for its answers to count. So the leader sends one
round of heartbeats as it enters quiesce: with `HeartbeatRTT` above 1 the last
normal round can precede the last normal check, and without that round a
leader whose peers are all alive would find no quorum and step down.

Quiesce entry is BLOCKED while a leader transfer is active, because
`transferElapsed` would never increment and the transfer timer would stall
indefinitely, leaving the leader rejecting proposals with
`ErrTransferInProgress` until something woke it.

**Follower tick**: uses `quiesceElectionTimeout()`. If the timer expires while
quiesced, the follower exits quiesce and starts an election.

**Quiesce is leader-driven.** `handleQuiesceMessage` enters quiesce only when
the local `quiesce.enabled` flag is set, this replica is a follower, and the
message came from its own `leaderID`. Quiesce is a local configuration choice,
not replicated state, so a peer cannot impose it: entering it switches
`tickFollower` to a 30x election timeout, which on a node that never opted in
turns a leader failure into a multi-second leaderless window. A follower does
NOT self-quiesce: entering quiesce on its own election timeout would suppress
exactly the election a leaderless follower must run.

**Activity detection**: `raft.recordActivity()` resets the inactivity counter
and exits quiesce if active. Exiting also discards the acks that earned the
read lease, so the lease must be earned again, and zeroes `electionTick`, so the
quorum check starts a full window at the normal cadence. Activity is recorded in
five places:

1. **Follower proposals** (`stepFollower`): a `Propose` at a follower exits
   quiesce before it is forwarded, so its election timer runs at normal speed
   while client proposals wait. A follower with no leader is never quiesced
   (every path that clears the leader leaves quiesce first); for it the call
   restarts the idle count, and the exit is a second guard.
2. **Leader proposals** (`handleLeaderPropose`), which covers config-change
   proposals since they arrive as `Propose` entries. It is recorded first,
   before any refusal (a transfer in progress, a full log memory limit), as
   for a read: the follower that forwarded a refused proposal is awake, and a
   leader left asleep would see it campaign.
3. **Follower append** (`handleAppend`): inbound replication is client work
   reaching this replica.
4. **Leader ReadIndex** (`handleLeaderReadIndex`).
5. **Follower ReadIndex** (`handleFollowerReadIndex`): recorded before the
   read is forwarded or refused for want of a leader.

A leader that wakes does not tell its followers: there is no wake message.
A follower stays quiesced until its own activity, an inbound `Replicate`, a
`TimeoutNow` it accepts from its leader (a leadership transfer), its quiesced
election timeout, or a message with a higher term that names no leader or a new
one (a `RequestVote` it does not drop, for example) wakes it. A `RequestPreVote`
does not, because it advances no term.

The reverse also holds: a follower
woken by a read whose message to the leader is lost runs its normal election
timer while the leader stays quiesced and sends only liveness probes, so it
can campaign; an observer woken this way does not campaign, but it refuses
reads until the leader's next probe names the leader again.

**Role changes**: `becomeFollower` exits quiesce, and resets the idle count,
when the replica was not a follower, when the term changes (even under the
same leader), or when the leader becomes unknown or another one;
`becomePreCandidate`, `becomeCandidate` and `becomeLeader` always do. The
quiesced clock belongs to the leader that quiesced the shard in its term, so a
leader that steps down for lack of a quorum, or a follower whose leader is
gone, runs the normal election timeout, and a new leader counts its idle
ticks from its election.

`exitQuiesce` is also called explicitly by `handleLeaderTransfer` and
`handleTimeoutNow`, so a transfer never runs on the quiesced clock.

## 11. Leader transfer

### Flow

```
RequestLeaderTransfer(target)
  |
  handleLeaderTransfer()
  |
  +-- target == self? --> no-op
  +-- transfer already in progress? --> ErrTransferInProgress
  +-- exitQuiesce()
  +-- target not a voting remote?
  |     +-- witness or observer --> ErrTransferTargetNotVoter
  |     +-- otherwise            --> ErrNodeNotFound
  |
  +-- set transferTarget, clear remoteLastAck (expire the read lease)
  |
  +-- target caught up? (rm.match >= lastIndex)
  |     |
  |     +-- yes: sendTimeoutNow(target)
  |     +-- no:  probeSent = false, sendAppend(target) to catch up
  |
  +-- transferElapsed reaches electionTimeout
        |
        +-- cancel: transferTarget = noNode; restore lease tracking only if
            TimeoutNow was never sent in this term
```

The lease is expired at transfer start per PhD 6.4.1: the old leader must not
serve LeaseReads because the new leader may begin committing writes as soon as
it wins. Both the timeout path and `syncRaftRemotes` (when the target is
removed from membership mid-transfer) restore `remoteLastAck`, without which
the leader would silently degrade to heartbeat-based ReadIndex for the rest of
its term. Once `TimeoutNow` has been sent in this term, neither path restores
it (`resumeLeaseAfterTransfer`): the target may still campaign and win, so the
lease stays off until the term ends.

Proposals and ReadIndex are rejected with `ErrTransferInProgress` while a
transfer is active.

### TimeoutNow

The target campaigns IMMEDIATELY, bypassing PreVote, and its RequestVotes carry
`Hint = self` so peers with a fresh leader lease still grant them. Because it
is decided in a single round with no pre-vote to catch a stale voting set,
`handleTimeoutNow` repeats every campaign gate rather than delegating: witness
or `selfRemoved`, the on-demand configuration fold
(`ErrStaleConfigCannotCampaign`), `selfRemoved` and the observer role checked
after the fold,
`roleMismatch` (`ErrWitnessRoleMismatch`), `joining`
(`ErrJoiningNodeCannotCampaign`), the LeaseRead vote hold-down or a standing
vote promise (`ErrLeaseVoteHoldDown`; Section 15), already-leader, a sender
that is not the known leader (`ErrTimeoutNowNotFromLeader`), and an unreadable
last log term (`ErrUnreadableLogCannotCampaign`). A promise is
released only by a `TimeoutNow` from the leader it was made to, at the
promise's own term: that leader cleared its lease before sending it.
`Peer.Handle` additionally refuses a delivered `TimeoutNow` on a joining node
before it reaches `step`.

A `TimeoutNow` refused only because a committed batch is still in flight is
kept and replayed at the first tick after the batch settles
(`Peer.deferTimeoutNow`). `RejoinAfterPause` discards it.

### Catch-up replication

If the target is not caught up the leader clears `probeSent` and sends an
append immediately. Each successful `handleAppendResp` re-checks whether the
target has reached `lastIndex` and sends `TimeoutNow` when it has.

## 12. Rate limiting

Per-shard in-memory log growth is controlled by an `InMemRateLimiter`
configured at shard startup (`Config.MaxInMemLogSize`; nil when that is zero or
`config.NoLimit`). A
separate cross-shard `RateLimiter` is shared by every shard on the host.

`tickLimiter()` (`rl.Tick()` and `rateLimited()`) runs on every tick in every
role, quiesced or not, so a report expires and the limited state follows the
held bytes.

### Leader side

- `handleLeaderRateLimit` records follower in-memory sizes reported via
  `RateLimit` messages (`msg.Hint` carries the size). A report older than
  `server.ReportLifetime` (2) report intervals, which are election timeouts
  counted in the leader's own ticks, is dropped.
- `rateLimited()` applies one rule to the largest of the leader's own held bytes
  and every report: limited above 100% of the limit, released below the release
  level, 70% of the limit. `InMemRateLimiter.BelowRelease` is the one definition
  of that level, here and on the follower. It rounds up, so a size is released
  exactly when it is below 70%, also for a limit that is not divisible by ten.
  A change waits until the state has lasted more than `ChangeTickThreshold` (10)
  ticks, except that a shard that counts no bytes is released at once.
- `admitForwardedEntries` checks a proposal forwarded by a follower against this
  leader's shard and host limits. When either is reached it admits only
  membership changes, refuses the other entries, and sends the follower a
  `RateLimit` message with the largest possible size.

### Follower side

- `tickRateLimit()` runs every non-quiesced follower tick and sends the held log
  bytes, whatever they are, to the leader every `electionTimeout` ticks via a
  `RateLimit` message.
- `tickQuiescedRateLimit()` does the same in a quiesced shard, but only for a
  follower that is above its limit or has reported that it was. Such a follower
  keeps reporting until it has handed out `server.ReportLifetime` (2) reports in
  a row that name less than the release level, and is then silent. The first of
  them releases the leader. The second is for a first one that a full send queue
  dropped: no message acknowledges a report. Two is a limit on attempts, not a
  promise that one arrives. With both lost, the leader admits when the last
  report at or above the release level expires. The leader expires it by its own
  ticks, so the second report follows the first after half an election timeout,
  which leaves a margin for a leader that ticks ahead and for the way. A report
  at or above the release level in between starts the count again. The leader
  records these reports without leaving quiesce.
- A size report is an ordered message, so it waits in the outbound buffer while
  the step worker drains only free-order messages. It counts, and the time to
  the next one starts, when it is handed out. While one waits, a due report
  updates its size instead of adding a second to the same batch.
- `handleFollowerRateLimit` records the leader's refusal of a forwarded proposal
  when the message comes from the current leader and the shard has a limit. The
  follower then refuses its own proposals until the report expires, two report
  intervals after the last refusal. Without a shard limit nothing is recorded,
  and the refused caller learns at its deadline.

### InMemory tracking

The `inMemory` struct tracks both limiters:

- `rl`: the per-shard `InMemRateLimiter`.
- `globalRL`: the cross-shard `RateLimiter`, with `globalContribution`
  recording this shard's current share so the shared counter is adjusted by the
  delta rather than re-added.

Both are updated on `merge()` (entries appended) and `appliedLogTo()` (entries
truncated after apply).

Admission is asymmetric by design: `Host.proposeEntry` refuses with
`ErrSystemBusy` when the global limiter is engaged and with a `*BusyError` when
the shard's own limiter is, while `Host.ReadIndex` performs no rate-limit check
at all, so reads are not blocked during write backpressure. A read
sees backpressure only from a full `readIndexQ` or from raft's own caps on
pending and resolved reads (`ErrReadIndexOverloaded`); both reach the caller as
`ErrSystemBusy`.

## 13. Peer API and concurrency model

The `Peer` struct (`peer.go`) bridges the engine and the raft state machine. It
is owned by exactly one worker goroutine at a time:

1. **Step Worker**: `Tick()`, `Handle()`, `Propose()`, `ReadIndex()`,
   `FlushReadIndex()`, `GetUpdate()` in sequence each cycle.
2. **Commit Worker** (if entries need persist): `Commit()` after LogDB
   completes.
3. **Back to Step Worker**: next cycle.

The raft state machine has no internal locking. Synchronization is managed at
the engine layer by the per-node `raftMu` mutex together with atomic flags and
channels.

`raftMu` serializes `Peer.Tick()` against `Peer.Commit()`. `Tick()` runs
regardless of the `commitPending` flag, because the leader must keep advancing
its heartbeat timer while WAL fsync and apply are in progress. A failed, paused
or seal-held shard does not tick. `raftMu` also covers the step worker's
`commitPending` inbox processing, the requeue and invalidate paths after a
failed write, and pause and resume; several `Peer` methods document "the caller
must hold raftMu". Each hold is short: no fsync runs under it.

`raftMu` is **not reentrant**. Event callbacks are invoked outside it: a
callback running under `raftMu` blocks the commit worker's lock acquisition for
every shard that worker owns.

The fields safe for concurrent reads without the mutex are `leaderID` and
`term` (`atomic.Uint64`) and `readReady` (`atomic.Bool`), written together under
the `leaderSeq` seqlock by `syncLeaderID()`, plus `joining`, `foldRequested`
(`atomic.Bool`), `configFoldedPub` (`atomic.Uint64`), and the published
`membershipSnap` and `pendingSnap` pointers.

### Core methods

**Tick()**: ends a vote hold-down whose window has passed, retries a requested
configuration fold, replays a deferred `TimeoutNow`, advances the logical clock
via `r.tickFunc(r)`, then syncs `leaderID`/`term`.

**Handle(msg)**: routes an inbound message to `r.step(msg)`. It refuses any
`TimeoutNow` delivered through this path while `joining` is set, before
stepping. After stepping it is the
site that adopts a snapshot's membership. Adoption requires ALL of: message
type `InstallSnapshot`, `err == nil`, local origin, a non-stale message term,
and `r.log.committed > committedBefore` (the positive test that raft actually
TOOK the snapshot). That last test is what closes the two paths that return nil
without installing anything: `handleSnapshot` rejecting a snapshot at or below
the committed index, and `stepLeader` having no `InstallSnapshot` case at all.
On adoption the membership is replaced by the snapshot's, the configuration fold
restarts at the snapshot index, and `joining` is cleared.

**Propose(entries)**: returns `NotLeaderError` on a non-leader rather than a
fabricated index, wraps the entries in a `Propose` message, and returns the
last assigned log index.

**ProposeConfigChange(cc)**: validates against the mutable membership,
serializes to an `EntryConfigChange`, and steps a `Propose`. It does NOT mutate
membership; that happens at commit.

**ValidateConfigChange(cc)**: validates against the atomically published
membership snapshot, so it is safe from any goroutine. Conservative: a config
change that commits concurrently may cause a benign false rejection.

**ReadIndex(key)** / **FlushReadIndex()** / **DrainReadStatesOnly()**: the
ReadIndex entry points; see Section 8.

**HasUpdate(lastApplied)**: reports whether any state needs processing (a stored
configuration fault, messages, entries to apply, read states, a pending
snapshot, a hard-state change, entries to save), ordered cheapest-first. It also
reports true when applied entries up to `lastApplied` can be released from
memory.

**GetUpdate(moreEntriesToApply, lastApplied)**: collects the current delta into
a `proto.Update` (entries to save, committed entries to apply, messages, read
states, pending snapshot, hard state), classifies it `ReadOnly`, and advances
`prevState`.

**GetPiggybackUpdate(lastApplied)**: extracts committed entries and messages
onto an empty-commit cycle, clamped to the durable marker (`savedIndex()`) in
both the entries and the advertised `HardState.Commit`, so a crash cannot leave
`HardState.Commit` ahead of the last durable log entry. While `entriesToSave()`
is non-empty it withholds ORDERED messages (`withholdOrderedMessages`), because
the piggyback path fsyncs hard state only and releasing a `ReplicateResp` for a
RAM-only entry is the Figure 2 violation "updated on stable storage before
responding to RPCs" exists to prevent. It does not advance `prevState`;
`NotePiggybackPersisted(hs)` does that once the state is on disk.

**RequeueMessages(msgs)**: returns drained messages to the FRONT of the
outbound buffer after the engine failed to establish the durability they were
waiting on. Dropping them is not equivalent: a lost `RequestVoteResp` stalls an
election until the next timeout.

**Commit(update)**: acknowledges engine persistence, in this order. A
configuration fault stored earlier is returned at once.

1. `logReader.ApplySnapshot` and `logReader.Append`. These run FIRST so an
   error leaves the batch fully
   re-deliverable (the processed marker has not moved). `Append` also updates
   the term cache, without which the leader's `sendAppend` cannot resolve
   `term(prevLogIndex)` for slow followers after inmem truncation.
2. `log.appliedTo(lastProcessed)`, advancing the processed marker. From here
   on the only possible error is a configuration fault, which fails the shard.
3. `processConfigChanges(update.CommittedEntries)`: the point where membership
   takes effect. A fatal decode error is returned here, past `appliedTo`, which
   is correct: retrying would decode the same bytes.
4. For each committed `EntryConfigChange`: clear `pendingConfigChange` and run
   `checkLeaderSelfRemoval()`. A follower catching up can legitimately receive
   a batch with several config changes committed across separate leader rounds.
5. `log.commitUpdate()` to advance `savedTo` and release the entries applied up
   to `update.LastApplied` from the inmem buffer.
6. On a replica that is still leader, when entries just became durable or the
   batch held a committed configuration change, re-run `tryCommit()` and
   `broadcastAppend()` if the commit index moved (see Section 6). A leader
   removed by that change has already stepped down in step 4.

### Atomic LeaderID

`Peer.leaderID` and `Peer.term` are updated by `syncLeaderID()` after every
tick, step, propose, and GetUpdate. This enables lock-free `LeaderID()`,
`IsLeader()` and `LeaderAndTerm()` queries for routing decisions without
blocking the raft state machine.

## 14. Raft log architecture

The log is a two-tier structure: `raftLog` (`log.go`) composes `inMemory` and
`LogReader`.

```
  +---------- raftLog ----------+
  |                             |
  |   inmem (fast, volatile)    |  entries[0..N], markerIndex, savedTo
  |       |                     |
  |       v                     |
  |   LogReader (persistent)    |  LogDB on disk
  |                             |
  |   committed                 |  highest committed index
  |   processed                 |  highest index returned for apply
  |   confChangeIndex           |  upper bound on an unapplied config change
  +-----------------------------+
```

### Entry lifecycle

1. **Append**: `raft.log.append()` -> `inmem.merge()`. Entries are assigned
   term and index, then placed in the in-memory buffer. `append` asserts
   `entries[0].Index > committed` and raises `confChangeIndex` for any
   config-carrying entry.

2. **Save**: `entriesToSave()` returns entries with index > `savedTo`. The
   engine persists these to LogDB.

3. **Commit**: the leader calculates the quorum match index. A follower learns
   the commit from the leader's `Commit` field in `Replicate` or `Heartbeat`.

4. **Apply**: `entriesToApply()` returns entries in
   `[processed+1, committed+1)`, limited to `maxEntriesToApplySize`, a fixed
   64 MiB constant in `log.go`. This is NOT `Config.MaxApplyEntrySize`, which
   despite its name bounds only the REPLICATION payload
   (`raft.maxReplicationPayload`); the two are independent.
   `entriesToApplyUpTo(ceiling)` is the variant the piggyback path uses to
   withhold entries that are committed but not yet durable.

5. **Truncate**: after apply, `appliedLogTo()` truncates the inmem buffer from
   the front, caches the applied index and term, and decreases the rate limiter
   counters. The processed marker moved earlier, in `Peer.Commit`.

### Recovery clamps

`newRaftLog` seeds `committed` from the persisted hard state, raised to the
snapshot index (a snapshot's index is committed by construction, so it is a
lower bound on `committed` regardless of what HardState survived), then clamps
it DOWN to what the log actually holds.

The downward clamp is load-bearing. A recovered `HardState.Commit` ahead of the
last recovered entry (a torn batch that kept the state record but lost entries
behind it) would otherwise be trusted absolutely: `getConflictIndex` skips
every entry at or below `committed` as "cannot conflict", so `tryAppend`
reports success for indices this replica does not have, `handleAppend` sends a
NON-rejecting `ReplicateResp` for them, and the leader counts that phantom
match toward quorum, committing entries a majority does not hold. The total
loss case (`last == 0`: the state record survived but the log holds nothing at
all) clamps to 0, making the replica indistinguishable from a fresh one, and is
logged at ERROR because only an operator can tell a wiped volume from a restore
that was never finished.

`processed` is then clamped to `committed`, unconditionally. It is seeded from
`ss.Index` or `firstIdx-1`, neither of which is bounded by the recovered
`HardState.Commit`, so a log recovered with a gapped start and a lower commit
comes up with `processed > committed` and `handleSnapshot`'s matching branch
would trip `appliedTo`'s monotonicity assertion. `FuzzRaftLogRecovery` covers
this.

`confChangeIndex` is seeded conservatively at `lastIndex()`; see
[`../membership-changes/engineering.md`](../membership-changes/engineering.md#one-at-a-time-configuration-phd-41-paper-section-6).

### InMemory buffer (`inmemory.go`)

A rebuilt buffer has capacity for at least 512 entries (`entrySliceSize`).
`merge()` handles three cases:

- **Contiguous**: new entries follow existing, so a simple append.
- **Replace all**: new entries start at or before `markerIndex`, so reset.
- **Overlap**: keep the matching prefix, append the suffix. A guard against
  `offset > len(entries)` prevents a panic on nil slices after snapshot
  restore. An overlapping merge resets `savedTo` to `firstNewIndex - 1` so
  `entriesToSave()` re-emits the replaced tail.

Resize management: `shrunk`, `wastedPrefix` and `wastedCmdBytes` track
front-truncation. `resizeIfNeeded()` drops an empty buffer. Otherwise it copies
the live entries into a new array when the commands of the truncated entries
add up to at least 64 KiB and to at least the size of the live slots it copies,
so after each apply the array holds fewer bytes of applied commands than the
larger of the two, and the slot bytes such a copy moves never exceed the
command bytes it releases: over a log of large commands the copies together
are bounded by its command bytes, not by its entry count. The old slots are not cleared, because slices already handed out may still read them;
the old array is freed with the last such slice. Apart from commands, the copy
waits until the truncated prefix is at least 512 entries and at least twice the
live count, so such a copy moves at most half the slots dropped since the
last one. The new array has at least 128 slots and keeps
`minEntrySliceFreeSize` (64) free.

### Term resolution

`raftLog.term(index)` checks inmem first (O(1) index arithmetic), then falls
back to `LogReader.Term()`, whose `logdb.ErrCompacted`/`logdb.ErrUnavailable`
it returns unchanged. The inmem layer also caches a single `(appliedTo, appliedToTerm)` pair for lookups at the
truncation boundary.

`raftLog.lastTerm()` returns `(term, ok)` rather than fabricating 0. Term 0 is
Raft's "no term" sentinel, and a fabricated 0 is dangerous in BOTH directions:
fed to `isUpToDate` as our own last term it makes every candidate look up to
date, and advertised in a campaign it makes this node look empty so every peer
rejects it.

`firstIndexOfTerm` and `lastIndexOfTerm` binary-search the monotonically
non-decreasing term sequence in O(log N) for the term-based backtracking in
Section 4.

### LogDB fallback on recovery

After a restart the inmem buffer is empty. `firstIndex()` and `lastIndex()`
fall back to `LogReader.IndexRange()` to determine log bounds from persistent
LogDB state, which is required for correct term lookups during recovery before
the first append.

## 15. LeaseRead

Lease-based linearizable reads (PhD 6.4) skip the heartbeat quorum round when a
valid lease exists.

### Lease validity

`hasValidLease()` requires all of:

1. `Config.LeaseRead = true` (opt-in) and this replica is the leader with a
   non-nil `remoteLastAck`.
2. A quorum of ALL voting members (`votingMembers`: remotes, witnesses, and
   the leader itself, without an ack, only when the configuration lists it) acked a
   heartbeat round that the leader SENT less than `leaseDuration` ago by its
   monotonic clock. Witnesses vote, so the lease quorum must span the same set
   as the election quorum; otherwise a lease could be held by a coalition that
   a new leader's election coalition does not intersect.

`leaseTimeout` is `ElectionRTT - 2` ticks and `leaseDuration` is that many
tick intervals (`RTTMillisecond`) of real time, less `Config.MaxClockDrift` (1%
by default) for clock-rate drift.
The safety argument (PhD 6.4): a follower that acks a heartbeat sent at `T`
received it no earlier than `T`, reset its election timer then, and will not
grant a vote to another candidate until its election timeout has elapsed. Its
Go ticker can hand it one coalesced tick immediately and another just after the
reset, so that window is at least `ElectionRTT - 2` tick intervals, which is
what the 2-tick margin covers. A quorum of acks for rounds sent at or after `T`
therefore rules out another leader before `T + leaseDuration`, provided each
of those followers' election timeouts covers the lease, which the follower
states in its ack (below). A follower that restarts inside that window has lost
its election timer; the vote hold-down below carries the promise across the
restart.

The lease is measured in REAL MONOTONIC TIME from the round's send time, not in
ticks. Ticks would be unsound: a leader descheduled or paused for longer than
the election timeout resumes with its ticker's missed ticks coalesced into one, so its acks still look fresh by any
tick count while the followers have already elected a new leader and committed
past it. Anchoring at send time means a pause can only shorten the lease; on
resuming, the elapsed time already exceeds it and the read takes the heartbeat
quorum round. Anchoring at ack receipt would be wrong for the same reason: a
stall between an ack's arrival and its processing would be credited to the
lease.

**Each ack states the promise it makes, and the follower keeps it in real
time.** The window a follower keeps its vote is its OWN configuration (its
`ElectionRTT`, its host's `RTTMillisecond`, whether it runs `LeaseRead`), not
the leader's. So `HeartbeatResp.LogTerm`, which a heartbeat response otherwise
leaves unused, carries the follower's `voteWindow`: its `ElectionRTT` tick
intervals in nanoseconds when it runs `LeaseRead` and knows its tick, and 0
otherwise. On sending the ack the follower takes the promise on
(`promiseVotes`): until that window has passed on its monotonic clock it grants
no vote or pre-vote and starts no campaign (`votePromised`). The promise is
enforced in real time and nothing else, because the election timer and the
known-leader tests both end early: the ticker is not re-phased by a heartbeat,
so a minimum-length timer fires about one tick short of the window; and any
higher-term message (a delayed rejection from an old pre-vote, say) moves the
follower to a new term with no known leader, after which `dropHighTermVote` and
the leader-active test no longer refuse anything. Only a leadership transfer by
the leader the promise was made to releases it: its `TimeoutNow` at the
promise's term, and its candidate's transfer-hinted vote at the next term.
That is sound because the leader gives up lease reads for the rest of the term
the moment it sends a `TimeoutNow` (`timeoutNowSent`), not merely while the
transfer is active: the message can be delayed without bound and arrive after
the transfer has timed out and fresh heartbeats have renewed the followers'
promises, which it then releases. A transfer abandoned before its target caught
up sent no `TimeoutNow` and restores the lease (`resumeLeaseAfterTransfer`);
one that did send one leaves reads on the heartbeat quorum round until the next
term. A campaign that the promise declines retries on the next tick, so a timer
that fires just short of the window costs at most one tick, not another
election timeout. Observers promise nothing: no lease quorum counts their
acks. The leader records an ack for the lease only
when that window is at least its lease span, `leaseTimeout` tick intervals
before the drift bound is taken off (`ackBacksLease`). A follower configured to
promise less backs no lease, and while too few followers back one, reads take
the heartbeat quorum round: replicas need not be configured alike for lease
reads to be safe, only for them to be fast. An ack from a build that sends no
window carries 0 and backs nothing.

The lease assumes the clock RATES of any two nodes differ by less than
`Config.MaxClockDrift` (0 selects 1%; `leaseDriftPPMFor`); the kernel bounds `CLOCK_MONOTONIC` slew to
500 ppm. Clock offset between nodes is irrelevant. The host passes the engine's
tick interval to each peer (`Peer.SetTickInterval`); a peer that was never
given one never grants a lease, promises no window, and on a `LeaseRead` shard
never votes (see the vote hold-down below). `Host.StartShard` refuses an
`ElectionRTT` whose product with `RTTMillisecond` does not fit a
`time.Duration` (`Config.ValidateElectionTimeout`).

Rounds travel in the heartbeat's `LogIndex` field, which a heartbeat otherwise
leaves unused, and the follower echoes it in `HeartbeatResp.LogIndex`, so no wire
layout change. The leader remembers the send time of the last
`leaseRoundWindow` (32) rounds and opens a new round at most once per
1/16 of the lease, so every round sent within the lease is still in the window
even under sustained ReadIndex load, when every step cycle broadcasts. A
broadcast inside the current granule reuses its round and keeps the round's
first send time, which can only date an ack early. An ack naming round 0, a
round never issued, or one that has left the window renews nothing.

CheckQuorum is always on (`Config.Validate` refuses `false`), so the leader
periodically re-verifies quorum and `resetLeaseAcks` forces the lease to be
re-earned.

The lease is invalidated at every point the clock regime or the role changes:
`becomeFollower`, `exitQuiesce`, quiesce entry, `handleLeaderTransfer`, and the
`resetLeaseAcks` call at the end of each CheckQuorum cycle, which makes the
lease be re-earned at the cadence remote activity is re-proven. A write refused
under a sealed barrier also ends it (`Peer.InvalidateLease`), and no round sent
before that point can renew it. Heartbeats sent
during a leader transfer carry round 0, so no ack of one ever counts.
`syncLeaseAcks` drops entries for replicas that left the voting set and
deliberately does NOT seed new ones, because any seeded time would claim a
heartbeat round the member never answered and would let a member that is not
even running contribute to the lease.

### Vote hold-down after restart

The safety argument above rests on each acking follower's election timer, and a
restart discards it: the replica comes back with no known leader, so neither
`dropHighTermVote` nor the leader-active test in `handleVoteRequest` fires, and
it would grant the first up-to-date candidate at once. In a three-voter shard,
leader L holds a lease on its own ack and F1's; F1 restarts; F2, which has lost
L, campaigns at a higher term; F1 grants; F1 and F2 elect F2 while L still
counts F1's pre-restart ack and serves reads that miss F2's writes.

`voteHeldDown` closes it. A restarted replica withholds every vote and
pre-vote, transfer-hinted ones included, from the moment it is constructed, for
the longer of two windows: the one its previous incarnation recorded as owed,
and the one it now promises. On a `LeaseRead` shard it also lasts at least one
election span, whatever the role, once the tick interval is known. The refusal takes the ordinary rejection
path (a rejected `RequestVoteResp`, or a `RequestPreVoteResp` at the
responder's own term), and a refused higher-term `RequestVote` still advances
the replica's term in `step()`. Replication and heartbeats are accepted
throughout, so the leader's CheckQuorum sees the replica as active; acks sent in
the new incarnation are covered by the ordinary election-timer denial.

- **The promise is persisted.** The window a replica promises is recorded in its
  Raft hard state (`State.VoteWindow`, next to `Term` and `Vote`) as soon as it
  is known (`sizeVoteHoldDown`), and hard state is persisted before any ordered
  message (`HeartbeatResp` among them) leaves the replica, so no ack makes a
  promise the WAL does not hold. On restart the hold-down honours the recorded
  window whatever the replica restarted into: `LeaseRead` switched off, or a
  shorter `ElectionRTT` or `RTTMillisecond`, cannot shorten a promise already
  made. Once the hold-down has run, every earlier promise has been outlived and
  the record is lowered to the current promise (on the next vote request or
  tick, `Peer.Tick`, and persisted with the next update), so a replica moved
  off `LeaseRead` stops paying for it after one restart. While a promise this
  incarnation made still runs (`votePromised`) the record is lowered no
  further than one election span, which is how long each such promise lasts:
  a follower whose live leader renews its promise on every heartbeat still
  lowers a longer record left by an earlier incarnation, and a voter demoted
  to observer late in its hold-down, which promises nothing any more while
  the leader it acked still counts that ack, keeps its record until the
  promise has run out.
- **Window length.** Every pre-restart ack promised at most the recorded window,
  was sent before construction, and answered a round sent no later, so the
  hold-down ends at least that window, on the replica's clock, after any such
  round was sent; the leader counted the ack only if that window covers its
  lease span, and the lease is that span less the drift bound on the leader's
  clock, so the window needs no drift allowance of its own.
- **Real time, not ticks.** The window is measured on the injectable monotonic
  clock (`raft.now`), because ticks coalesce across a pause, the same reason
  the lease is measured in real time. Quiesce changes how
  often ticks arrive and therefore neither extends nor ends the window.
- **Anchored at construction.** A peer answers `RequestVote` from the moment it
  exists, before its first tick; a first-tick anchor would need a "not yet
  started" state that is held anyway, and would only start the window later.
- **Self-votes too.** A candidate counts its own grant, and a quorum holding
  F1's self-vote can miss the rest of the lease quorum just as one holding a
  vote F1 granted can. `startElection` and `handleTimeoutNow` both refuse
  inside the window (the latter with `ErrLeaseVoteHoldDown`), leader transfer
  included: the `Hint == From` exemption is chosen by the sender, and the
  replica cannot tell whether the transferring leader is the one whose lease its
  old ack backs. A transfer that needs the replica during the window times out
  and can be retried. A restarted replica's own election timer is randomized
  over `[ElectionRTT, 2*ElectionRTT)` ticks, so the self-campaign gate rarely
  delays anything.
- **Witnesses** vote and their acks count toward the lease, so the hold-down
  applies to them. An observer's ack backs no lease and records no window, but
  an observer still answers `RequestVote` (a promotion it has not yet learned
  makes its vote count), so on a `LeaseRead` shard its hold-down lasts one
  election span once the tick interval is known, like a voter's, and then
  ends; a restarted observer with a window recorded from before the restart
  holds for the longer of that window and one election span. A single-voter
  shard holds no lease (its reads are served without one), but its own
  campaign still waits out the window, which again is about its election
  timeout.
- **No tick interval.** Until `Peer.SetTickInterval` sizes the window it stays
  held: this peer's leader side grants no lease without the interval, but a
  leader on another host may, and it is that lease the old ack backs.
- **A replica that has never run `LeaseRead`** records no window, returns before
  reading the clock, and votes at once after a restart.

The cost is availability: after a restart a `LeaseRead` replica cannot help
elect a leader for about one election timeout, so a full-shard restart elects
its first leader about one election timeout later.

### Flow

**There is no `Host.LeaseRead` method.** Lease read is not a separate API; it
is an internal optimization inside the existing ReadIndex path, transparent to
callers. Enable it with `Config.LeaseRead = true` and keep calling
`Host.ReadIndex` / `Host.SyncRead`.

```
Host.ReadIndex(ctx, shardID)   (or Host.SyncRead)
  |
  +-- handleLeaderReadIndex checks (self is the single voter) || hasValidLease()
  |     |
  |     +-- yes: resolve at the current committed index, no heartbeat round
  |     +-- no:  standard ReadIndex (heartbeat quorum confirmation)
  |
  +-- either way the caller still waits for lastApplied >= readIndex
```

The leader tracks, per voting member, the send time of the newest heartbeat
round it acked in `remoteLastAck map[uint64]time.Time`.

### Failure mode

If the lease expires, `hasValidLease()` returns false and the request takes the
standard ReadIndex path. Callers see no difference beyond latency.

## 16. Client sessions

Sessions implement at-most-once delivery (PhD Figure 6.1). The full design is
in [`../client-sessions/engineering.md`](../client-sessions/engineering.md);
this section covers only the raft-visible parts.

- **Registration goes through the log.** Sessions are registered and
  unregistered by committed entries, not locally. The reserved series IDs
  `proto.SessionSeriesIDForRegister` (`math.MaxUint64 - 1`) and
  `proto.SessionSeriesIDForUnregister` (`math.MaxUint64`) mark them, and
  `Entry.IsNewSessionRequest()`, `IsEndOfSessionRequest()` and
  `IsSessionManaged()` classify an entry.
- **Deduplication happens at apply, not at propose.** The `rsm` apply layer
  keeps a `session.Manager` per shard. For each session-managed entry it calls
  `CheckDuplicate`; a hit returns the cached result without calling the user
  state machine. A new series whose result could not be cached
  (`Manager.CanRecord` reports `ErrResponseLimitExceeded`) is answered
  `SESSION_EXPIRED` before the state machine sees it, because applying it
  without a cached result would break at-most-once on a later retry.
- **Expiry is index-based.** `ExpireSessions(currentIndex, inactivityThreshold,
  maxExpire)` removes sessions inactive for longer than the threshold, measured
  in applied entries, so every replica expires the same sessions at the same
  index. Candidates are sorted by client ID before the per-call cap, so every
  replica picks the same subset.
- **The session policy is replicated.** The expiry threshold, the total session
  cap, the per-session response-cache depth (`MaxResponsesPerSession`, default
  128) and the per-owner cap are carried on `proto.Membership` as a
  `proto.SessionPolicy`, seeded at bootstrap from `config.Config`. No config
  change alters it after bootstrap, and that is load-bearing: the state machine
  reads the published value on the apply goroutine, which trails commit, so a
  value that changed mid-log would be observed at a replica-local point.

## 17. Error handling

Errors in `pkg/internal/raft/errors.go` are pre-allocated sentinel values, so
the hot path returns them with no allocation. Selected errors:

| Error                          | Condition                                                        |
|--------------------------------|------------------------------------------------------------------|
| `ErrGappedEntryBatch`          | Append batch is not index-contiguous                              |
| `ErrTransferInProgress`        | Proposal or ReadIndex rejected during leader transfer             |
| `ErrPendingConfigChange`       | Second config change proposed before the first commits            |
| `ErrConfigChangeLeaderNotReady` | Config change proposed before the leader commits an entry of its term |
| `ErrReadIndexNotReady`         | Leader has not committed an entry in the current term             |
| `ErrReadIndexOverloaded`       | Pending-read or read-state cap reached                            |
| `ErrReadIndexContextNotIssued` | HeartbeatResp echoed a context this leader never issued           |
| `ErrReadIndexRespNotFromLeader`| ReadIndexResp from a replica that is not this shard's leader       |
| `ErrHeartbeatNotFromLeader`    | Heartbeat from a second claimant at the current term              |
| `ErrReplicateNotFromLeader`    | Replicate from a second claimant at the current term              |
| `ErrTimeoutNowNotFromLeader`   | TimeoutNow from a replica that is not this shard's leader         |
| `ErrSnapshotNotFromLeader`     | InstallSnapshot from a second claimant at the current term        |
| `ErrSnapshotLogUnreadable`     | InstallSnapshot at an index whose local term cannot be read       |
| `ErrSnapshotPending`           | InstallSnapshot while another one is waiting to be saved          |
| `ErrWireLocalMessage`          | Process-local message type arrived from the wire                  |
| `ErrZeroTermMessage`           | Protocol message with no term and no local origin                 |
| `ErrTermCeilingExceeded`       | Message term inside the reserved ceiling band                     |
| `ErrReservedEntryType`         | Propose carried a reserved entry type                             |
| `ErrConfigChangeUnmarshal`     | Config change payload does not decode at propose time             |
| `ErrCorruptConfigEntry`        | COMMITTED config entry does not decode (fatal for the shard)      |
| `ErrTooManyVotingMembers`      | Voting set exceeds the 64-member ackBits cap                      |
| `ErrRemoveLastVoter`           | Attempt to remove the last voting member                          |
| `ErrRemoveLastFullReplica`     | Attempt to remove the last non-witness replica                    |
| `ErrNodeRemoved`               | Attempt to re-add a removed node                                  |
| `ErrDuplicateMemberAddress`    | Address already held by another active member                     |
| `ErrDuplicateMemberIdentity`   | Identity already bound to another active member                   |
| `ErrRemovedMemberIdentity`     | Identity carries a removal tombstone                              |
| `ErrMemberIdentityRequired`    | Admission carries no identity where `RequireMemberIdentities` is set |
| `ErrTooManyWitnesses`          | Witness policy cap would be exceeded                              |
| `ErrBreaksFullReplicaMajority` | Change would leave full replicas unable to form a quorum          |
| `ErrWitnessRoleMismatch`       | Local role contradicts the replicated membership                  |
| `ErrJoiningNodeCannotCampaign` | TimeoutNow on a replica with incomplete membership                |
| `ErrStaleConfigCannotCampaign` | Configuration tail unresolved at a TimeoutNow                     |
| `ErrUnreadableLogCannotCampaign` | Own last log term unreadable at a TimeoutNow                    |
| `ErrLeaseVoteHoldDown`         | TimeoutNow inside the lease vote hold-down or a standing promise   |
| `ErrInflightsFull`             | Inflight window at capacity (defensive backstop)                  |

The raft log has no compacted or unavailable sentinel of its own. Compaction
and an index past the end of the log are reported as `logdb.ErrCompacted` and
`logdb.ErrUnavailable`, whether the LogReader or the raft log's own bounds
check detects them, so an embedder matches them with the public `logdb` names.

`NotLeaderError` (`errors.go`) is a struct carrying `LeaderID` and
`LeaderAddress` so a client can redirect without an extra round-trip. The Host
layer translates it to a public error type.

Errors surfaced to Host callers rather than produced by this package include
`ErrInvalidOperation` (`pkg/errors.go`, returned by `Host.ReadIndex` on a
witness) and `ErrResponseLimitExceeded` (`pkg/internal/session/errors.go`).

## 18. Message ordering and partial drains

Some outbound messages may be released before the state they depend on is
durable, and some may not (Paper Figure 2: state is "updated on stable storage
before responding to RPCs"). `raft.IsFreeOrder` is the single predicate; it is
`proto.IsFreeOrderMessage` on the type, plus two cases the type cannot decide:

**Free-order** (may be released early): `Replicate`, `Ping`, `Heartbeat`,
`Quiesce`, `RequestPreVote`, `RequestPreVoteResp`. None of them acknowledges
anything about this replica's durable state, and PreVote never advances a term.
A `ReadIndexResp` with `Reject` set is free-order too: it refuses a forwarded
read, names no index and depends on nothing the leader persists. The same holds
for a leader's log-memory refusal, a `RateLimit` whose `Hint` is
`logMemoryFullHint`; a follower's own size report stays ordered.

**Ordered** (everything else, including `RequestVoteResp`, `HeartbeatResp`,
`ReplicateResp`, an accepted `ReadIndexResp`, `InstallSnapshot`): these either grant a vote
or acknowledge a log position, so releasing one before the corresponding WAL
write lets a leader count a match it may lose in a crash, or lets a vote be
answered with no record of it on disk.

**Conditionally free-order**: `HeartbeatResp`,
in `Peer.DrainFreeOrderMessages` only. A `HeartbeatResp` carries no log index
of the follower's — it echoes the ReadIndex ctx (`Hint`), the lease round
(`LogIndex`) and promises the vote window (`LogTerm`) — so what it vouches for
is the follower's term, its vote and the window it owes. `Peer` keeps the
last durable hard state (`durableState`, set by `Commit` and
`NotePiggybackPersisted`) and the log position at the last drain or update
(`markStep`). The drain releases a `HeartbeatResp` when term, vote and the
owed vote window equal the durable values, the log's last index and term are
unchanged since the mark, and no snapshot or lost update is pending. A commit
index advance does not hold it: the leader reads nothing commit-related from
the reply, and a follower that loses an undurable commit index re-learns it.
A reply held by an earlier drain stays held (`orderedHeld`), so a reply never
overtakes the ordered messages of the step that produced it. The decision is
in memory only: no wire field, no format change. The `GetUpdate`, piggyback
and memory-mode paths keep `HeartbeatResp` ordered.

**A `Replicate` of a term not yet durable is ordered.** Figure 2 has a server
save `currentTerm` and `votedFor` before it responds to RPCs; it says nothing of
the RPCs it sends. The reason a leader must not send entries of a term it has
not saved is Log Matching: a leader that forgets its term in a crash can win
the same term again and hand out a different entry at the same index and term.
A leader with two or more voters saved its term and vote before its
`RequestVote` left, but a replica that is the only voter wins inside the step
that raised its term, so its first `Replicate` messages exist before that save.
While the term or vote differs from `Peer.durableState` (`Peer.termDurable`),
every `Replicate` is therefore treated as ordered: it leaves only after the
`SaveState` that records the term: with the commit worker when it was split
from that update, otherwise in a later cycle. This holds on every path that splits
or drains messages (`Peer.FreeOrder` in `enqueueForCommit`,
`DrainFreeOrderMessages` while a commit is pending or the commit channel is
full, and the piggyback path). Held messages keep their order per target and
are neither lost nor sent twice. Once the term is durable a `Replicate` is
free-order again, so pipelining for a leader that already saved its term is
unchanged. Heartbeats stay free-order: they carry no entries.
`raft.IsFreeOrder` cannot decide this from the message, so the raft package
decides it (`releasable`).

Three drains apply the rule:

- `drainMessages()` takes everything (the normal `GetUpdate` path, which is
  followed by persistence).
- `drainFreeOrderMessages()` (`drainReleasable` with the `Replicate` rule
  above) takes only the free-order messages and leaves the ordered ones in
  `r.msgs`. The step worker uses it during `commitPending`
  ticks and when the output channel is full, so heartbeats keep flowing for
  leader liveness while ordered messages wait for the WAL. Without this,
  a SaveState retry backoff would silence every shard the worker owns and
  trigger elections against a live leader.
- `withholdOrderedMessages(msgs, holdOrdered, holdReplicate)` is the
  drain-first counterpart used by `GetPiggybackUpdate`: it compacts the
  releasable messages to the front of an ALREADY-DRAINED batch and pushes the
  rest back into `r.msgs`. `holdOrdered` is set while entries are unsaved,
  `holdReplicate` while the term is not durable. It
  exists separately because `drainFreeOrderMessages` returns `r.freeMsgBuf`, a
  single buffer owned by the step worker, and the commit worker calls this one
  while the step worker is concurrently inside `processCommitPendingInbox`.

Withheld messages are never dropped: `len(r.msgs) > 0` keeps `HasUpdate()`
true, and the next durability-bearing cycle emits them.

---

## The engine pipeline

Source: `pkg/internal/engine/`

### Overview

The engine drives Raft consensus through a three-stage pipeline: step worker (Raft logic), commit worker (persistence), apply worker (state machine). The design buys pipelining (free-order network I/O overlapped with disk I/O), batching, and one update in flight per shard, enforced by the `commitPending` atomic flag. The flag also decides who may call the shard's Peer. While it is clear, the step worker owns the Peer alone. While it is set, the step and commit workers share it under a per-shard mutex, `raftMu`. `Tick` always takes `raftMu`.

```
Host.Propose()  Host.ReadIndex()  transport
      |               |               |
   proposalQ      readIndexQ       inboxQ        (MPSC EntryQueues)
      \               |               /
       +--------------+--------------+
                      |
                 STEP WORKER  ── Peer.Handle() ── Peer.GetUpdate()
                      |                 |
                      |                 +──> QUIC send: FREE-ORDER msgs
                      |                      (Heartbeat, Replicate,
                      |                       RequestPreVote) BEFORE persist
                 commitPending = true
                      |
                   commitC
                      |
                COMMIT WORKER ── logdb.SaveState(batch)
                      |                 |
                      |                 +──> QUIC send: ORDERED msgs
                      |                      (RequestVoteResp, HeartbeatResp,
                      |                       ReplicateResp) AFTER persist
                      |                 +──> OnCommitted (if NotifyCommit)
                 Peer.Commit()
                      |
                   applyC
                      |
              APPLY DISPATCHER ──> per-shard goroutine
                                          |
                                     RSM adapter ──> user state machine
                                          |
                                     OnApplied ──> RequestState.complete()
                                          |
                                   commitPending = false
```

**Partitioning**: Shards hash to workers via `shardID % NumWorkers`. Shards in different partitions never contend; shards sharing a partition share one goroutine per tier.

**Message ordering is a safety boundary, not a tuning knob.** Free-order messages go out from the step worker before the WAL persist, which is what overlaps network and disk I/O. Ordered messages (a vote grant, a heartbeat or replicate acknowledgement) go out from the commit worker only after `SaveState` returns, because each of them promises a state change is durable. Sending a `RequestVoteResp` before the vote is on disk lets a crash-and-restart node vote twice in one term. Raft PhD §10.2.1.

**Batching**: The commit worker blocks on the first item, then non-blocking-drains whatever accumulated while the previous persist was in flight, and persists the lot in one `SaveState`.

**One update in flight**: while `commitPending` is set, the step worker extracts no new `Update` for that shard. It still ticks the shard and still steps its proposals, reads and messages, all under `raftMu`; see the Step worker section.


### Engine lifecycle

**Initialization**: `NumWorkers` (workers per tier: step/commit/apply, 0 means `runtime.NumCPU()`), `MaxApplyWorkers` (apply semaphore of each apply worker), `CommitCBufferSize` (commit channel, default 64) and a derived apply channel buffer of `max(CommitCBufferSize*4, 256)`, `RTTMillisecond` (tick interval). The snapshot pool gets `max(NumWorkers/2, 2)` workers. Tick interval derived from RTTMillisecond maps Raft election/heartbeat timeouts to real network latency.

**Memory mode**: when the LogDB is nil, step workers set `memoryMode` and inline `Peer.Commit`, forwarding straight to `applyC`. The commit worker goroutine is bypassed and the pipeline is two hops instead of three.

**Startup**: The listener dispatcher starts FIRST: until its goroutine is running, every notification would be invoked inline on the producing worker, which is exactly the reentrancy hazard it exists to remove. Then workers launch in reverse pipeline order (snapshot, apply, commit, step), so downstream consumers are ready before upstream producers emit. Each tier is tracked by a `sync.WaitGroup` for sequential shutdown.

**Restart on panic**: all three worker tiers run inside a restart loop. A panicking worker would otherwise stall every shard mapped to it permanently. The step-worker recovery clears `commitPending` for the single node that was mid-enqueue; the commit-worker recovery clears it for every node of the batch it was holding. Both re-enter after `supervise.RestartDelay` (100 ms) so a deterministic panic does not become a tight loop.

**Shutdown (ordered)**: Guarantees no in-flight items lost between tiers:
1. `Node.Stop()` for all (close stopC channels, unblock snapshot ops)
2. `close(stepStopC)` → wait (no new Updates)
3. `close(commitStopC)` → drainAndProcess → wait (persist remaining commitC items)
4. `close(applyStopC)` → drain remaining applyC → wait (all per-shard goroutines finish)
5. `close(snapshotStopC)` → wait
6. Stop the listener dispatcher → wait

The dispatcher is stopped LAST, once every tier that can produce a notification has exited, and it drains what they queued before returning. A leadership loss or shard failure observed during teardown therefore still reaches the listener. A listener that blocks here blocks `Stop`, but the dispatcher goroutine holds no engine lock, so it cannot deadlock a worker.

The commit worker's hand-off to apply is not cancelled by `commitStopC`: a persisted entry must be applied. It waits for room in `applyC` and gives up only once the apply workers have been told to stop, which ordered shutdown does after every commit worker has exited.

**Node management**: `LoadNode` tells the commit and apply workers of the reload, adds the node to the step worker at partition `shardID % NumWorkers`, and adds it to `allNodes` last. `UnloadNode` reverses it: it stops the node, waits for its snapshot write leases, removes it from the step worker, then sends an unload request on the commit and apply workers' `membershipC` channels and waits for each to take effect. `DeliverMessage` (transport boundary) looks up the node in the `allNodes` `sync.Map` and calls `node.Deliver(msg)`, which stamps the message `OriginRemote`.


### Step worker

**Source**: `step.go`

Drains proposals from the MPSC `EntryQueue` and ReadIndex requests from the dedicated `readIndexQ`. For each input, calls `Peer.Handle()` to process the Raft state change. It holds `raftMu` for that only while `commitPending` is set; otherwise the step worker owns the Peer alone. Also drives Raft logical clocks via `Tick()` at intervals derived from `RTTMillisecond`. Produces `Update` (entries to persist, messages to send, committed entries) forwarded to commit worker.

**Main loop**: Woken by WorkSignal (message arrival, apply completion) or ticker. For each ready shard `processReady` drains the proposals, updates the global rate limiter, drains the read requests, redelivers deferred snapshots, steps the inbox, calls `Peer.FlushReadIndex`, and re-drives a rejected snapshot recovery. While the shard is recovering, local proposals and reads stay queued; a proposal forwarded by another replica is dropped, and its caller learns at the deadline. If `Peer.HasUpdate` then reports work, it takes the `Update` and sends it to the commit worker via `commitC` (blocking with `stopC` escape). When `commitC` is already full (`applyC` in memory mode), it extracts nothing and sends only the free-order messages.

**ReadIndex batching**: ReadIndex requests accumulated in dedicated MPSC queue, drained as a batch with single key used as batchKey for coalescing. The other callers' keys are registered as aliases of the batch key through `OnReadIndexBatched`, before `Peer.Handle`; all of them complete when `OnReadyToRead` reports the batch key.

**ReadOnly bypass**: When `Update.ReadOnly` flag set (no entries/state/snapshot), skips commit/apply pipeline entirely, so a confirmed read completes inline instead of crossing three goroutine hops.

**Campaign detection**: Scans outbound `RequestVote`/`RequestPreVote` messages and dispatches `OnCampaignLaunched(shardID, replicaID, term)` once for the first one in an update: a cold path (elections are seconds apart).

**Message pipelining**: Separates `InstallSnapshot` messages (routed to `sender.SendSnapshot()` for chunked streaming) from regular protocol messages (batched through `sender.Send()`). Only free-order messages leave here, before the entries are persisted; that is what overlaps network and disk I/O. `Peer.FreeOrder` makes the split, so a `Replicate` of a term this update is the first to save waits for that save (Section 18). Ordered messages are carried on the `commitItem` and released by the commit worker after `SaveState`. `InstallSnapshot` is ordered, so the step worker sends it only where nothing is persisted: a read-only update, or memory mode, where it leaves after `Peer.Commit`.

**In-flight guard**: `processReady` checks `node.commitPending.Load()`. When it is set the step worker does not call `GetUpdate`; it runs `processCommitPendingInbox` instead. That steps the queued messages, reads and proposals into the Peer under `raftMu`, confirms reads first (a `HeartbeatResp` can complete one), sends the free-order messages that result, and leaves the ordered ones for the next `GetUpdate`. It does not run while the shard's batch is held by a sealed barrier.

`Tick()` runs whether or not `commitPending` is set. This is required for leader liveness: the leader must advance its heartbeat timer and send heartbeats even while a WAL fsync and a state machine apply are in progress. Without it, a long commit+apply cycle starves heartbeat delivery, followers time out and campaign, and the leader then fails `checkQuorum` and steps down. Before the tick the step worker steps the shard's queued inbox, so a message that has already arrived counts before a timeout fires. A shard that is failed, paused or held by a sealed barrier is not ticked.

What prevents `Tick()` racing `Commit()` is the per-node `raftMu` mutex. Contention is small: both are short counter and marker updates. `raftMu` is **not reentrant**: event callbacks such as `OnLeaderUpdated` are invoked outside it, because a callback running under `raftMu` would block the commit worker for every shard that worker owns.

`Peer.DrainFreeOrderMessages()` extracts only the free-order set (`Replicate`, `Ping`, `Heartbeat`, `Quiesce`, `RequestPreVote`, `RequestPreVoteResp`, a rejected `ReadIndexResp`, a log-memory refusal), plus a `HeartbeatResp` whose step left the hard state and log unchanged (Section 18); a `Replicate` stays while the leader's term is not yet durable (Section 18), and leaves ordered messages in the outbound buffer for the next `GetUpdate` cycle. Using the plain `DrainMessages()` here would silently drop a `RequestVoteResp` produced by `processCommitPendingInbox`, so elections could not complete during a commit+apply cycle. Nothing ordered is ever sent before the WAL persist completes.

**Deferred InstallSnapshot redelivery**: An `InstallSnapshot` that arrives while `commitPending` is set, or while the shard is recovering, is kept in `deferredSnapshots` rather than put back in the inbox (which would burn CPU in a drain-redeliver loop). Only the newest one per shard is kept; the sender of a superseded one is answered. When the shard becomes processable again, `redeliverDeferredSnapshots` puts it back in the inbox with its origin unchanged, and keeps it for a later retry if the inbox is full. Only an install the host itself submitted, after its chunked receive completed, is accepted: an `InstallSnapshot` of remote origin is dropped and logged at WARN. Pausing a shard discards its queued and deferred messages; the leader sends them again.

**Batched proposal queue**: `pkg/internal/queue.EntryQueue` is MPSC with a *brief* `sync.Mutex`, not lock-free. Multiple producers take the lock only for a slice append; the single consumer takes it once per drain cycle to `Swap` the write buffer with a caller-provided read buffer, regardless of item count. That amortization (one acquisition per drain rather than per item) is what reduces step worker contention versus a shared proposals map. `maxLen` provides bounded backpressure: `Add`/`AddOne` return false at capacity and add nothing. A refused proposal surfaces as `ErrDropped` (with `IncProposalDropped` and the `OnProposalDropped` event); a refused ReadIndex surfaces as `ErrSystemBusy`. A full proposal queue does not report `ErrSystemBusy`, because for a proposal that error means the `MaxTotalInMemLogSize` rate limiter. `SwapBatch` returns the id of the batch it took, and the step worker declares it handed off (`HandOff`) only as it enters `Peer.Handle`; `Taken` reports a tracked proposal handed off from then on, and `Close` (a failed or stopped node) refuses every later hand-off, so a batch taken but not yet handed on is final and untaken.

**Critical windows.** A worker runs user code — metrics collectors, callbacks that reach listeners, `slog` handlers, the state machine, the barrier, a user LogDB — and some of it runs after internal state has advanced but before the matching hand-off. Each such window is either free of user code (observability moved after the hand-off: the proposal batch-size, commit batch-size and latency, piggyback, apply-latency and election metrics) or tracked on the worker and settled by its recovery, for a panic and a `runtime.Goexit` alike (`supervise.ClassifyExit`):

| Window | Worker | Settled on an abnormal exit by |
|---|---|---|
| proposal batch taken from the queue, before `Peer.Handle` | step | refused definitely (`OnProposalRejected`: `ErrDropped` on a live shard, `ErrShardFailed` or `ErrStopped` once the closed queue refuses the hand-off); if `Peer.Handle` had begun, failed maybe-applied |
| ReadIndex keys drained, before `Peer.Handle`; read states taken by `GetUpdate` or phase 1/2, before `OnReadyToRead` | step | the reads failed (`OnReadIndexFailed`, `ErrDropped`) |
| update extracted by `GetUpdate`, before its hand-off | step | the hard-state claim given back (`discardExtractedUpdate`) |
| memory-mode `Peer.Commit`, before `applyC` | step | the shard failed (`CommitError`), its proposals maybe-applied |
| batch gathered, before `SaveState` completes | commit | each node's hard-state claim given back (`InvalidatePersistedState`); entries re-derived |
| `Peer.Commit` (batch or piggyback), before the apply hand-off | commit | the shard failed (`CommitError`), its proposals maybe-applied; an item already handed on is retired from the batch at its hand-off, so no recovery touches it again |
| item received from `applyC`, before a per-shard goroutine has it | apply dispatcher | the shard failed (`failInFlightItem`) |
| batch applying, before `lastApplied` records it | per-shard apply | the shard failed (`SMPanicError`) |
| snapshot request running | snapshot pool | `settlePanickedRequest` |

Every recovery settles first and logs last. All structural settlement, and every completion signal (a supervisor's restart, `supervise.RunResilient`'s outcome), happens from defers user code cannot skip before any diagnostic is emitted, and the diagnostic goes through `supervise.LogContained`, which runs it off the caller's goroutine: a `slog` handler, a host logger or a panic value's `String`/`Error` method that panics or calls `runtime.Goexit` cannot reach the code that logged.

`LogContained` hands each record, already carrying its stack and attributes, to one process-wide contained-diagnostics worker through a queue of `supervise.DiagnosticQueueCapacity` (256) records. It never blocks: when the queue is full the record is dropped and counted (`supervise.DiagnosticsDropped`, surfaced as `HealthStatus.DiagnosticsDropped`). The worker runs records one at a time in submission order; a handler panic is recovered and the worker goes on, and a handler `runtime.Goexit` ends the worker, which `supervise.Supervise` restarts after `RestartDelay`. A handler that never returns therefore holds one goroutine and a bounded queue, not a goroutine per record. The worker exits as soon as its queue is empty and the next record starts it again, so it holds no goroutine while idle and no shutdown waits for it. It is process-wide, not owned by a host or engine, because what it bounds is: the `slog` default handler is one per process, so a handler that blocks stalls every host in it alike. The host follows the same rule for its callbacks: callers are completed before the `MetricsCollector` observes their latency, and no lock is held while it does.

Shutdown paths that run user code are resilient: the listener dispatcher's final drain, the snapshot pool's request drain, the apply worker's stop path and a commit worker's shutdown drain run on helper goroutines restarted until they finish (`supervise.RunResilient`), and terminal closes (`doneC`, a shard's `exited`, `keyRotDone`) go through `sync.Once` on a path no user code can skip.


### Commit worker

**Source**: `commit.go`

Receives `Update` from step worker, persists entries to LogDB (sharded WAL with 16 shards), calls `Peer.Commit()` to advance internal state, forwards to apply worker. Uses drain-then-batch pattern: blocks on first item, non-blocking drains remaining items while previous persist completes, batches them together.

**Ordered-message send**: The commit worker holds back every ordered message the step worker produced (`commitItem.orderedMsgs`, accumulated per shard in `orderedMsgsBuf`) and sends them only after `SaveState` succeeds. `InstallSnapshot` is routed to `SendSnapshot` here as it is in the step worker. The overlap between network and disk I/O comes from the step worker sending free-order messages before the persist, not from sending these concurrently with it.

**Piggyback commit**: On a multi-node proposal, entries are persisted in cycle 1 and the commit index advances during the `commitPending` window via `processCommitPendingInbox`. Rather than making those entries wait for a second full pipeline traversal, `Peer.GetPiggybackUpdate(lastApplied)` extracts the newly committable entries, the commit worker persists the new commit index, and the entries go to apply in the same cycle. It is deliberately narrower than `GetUpdate`: it writes no `EntriesToSave` (the entries it applies are clamped to the durable marker), leaves `readStates` and pending snapshots alone, releases only the messages the durability rules permit, and does not advance `prevState`: the engine does that through `NotePiggybackPersisted` once the hard state is on disk, so a failed persist re-emits it. A piggyback persist that still fails after its retries does not fail the shard: its ordered messages are put back and the next cycle tries again.

**CommitNotify**: When `HostConfig.NotifyCommit` is enabled, the commit worker fires `Callback.OnCommitted(shardID, entries)` after `SaveState` succeeds and before the apply forward, once per update that saves entries, and once more for the entries a piggyback commit releases, so the same entry can be reported twice. Each call is scoped to one shard. This lets a caller learn an entry is WAL-durable before it is applied. The event means durable on this replica, not committed by a quorum.

**SaveState retry**: 5 attempts with 4 inter-attempt waits — 10ms, 50ms, 200ms, 500ms, for ~760ms of pre-failure grace. The final attempt is not followed by a wait, which is why the schedule has one fewer element than there are attempts. Both terminal outcomes — retry exhaustion AND shutdown cancellation (`stopC` fired during a retry backoff) — funnel through the shared `failBatchSaveState` helper. For every node in the batch it marks `failed = true`, fails the batch's pending proposals via `OnProposalFailed`, reports a `SaveStateError` via `handleError`, and then clears `commitPending`, so callers see an immediate error rather than blocking until their context deadline. The batch's entries were extracted but never persisted, so the node is left permanently failed (recover by reloading the shard) to avoid acknowledging unpersisted entries.

Two refusals are not retried. A store that refuses because the encryption barrier is **sealed** fails nothing: the commit worker holds the shard's update with its ordered messages (`holdSealed`) and saves it after the unseal; the shard makes no progress until then. A store that refuses **one shard's** update out of a batch fails that shard only: each remaining update is saved on its own.

**Peer.Commit()**: Advances internal Peer state (log truncation, stable storage markers). Populates the `LogReader`'s term cache (`termBuf`, a `termRingBuffer`: O(log n) binary search term lookups, zero GC pressure) so the leader can still resolve the term of an entry already truncated from the in-memory log. The cache is empty after a restart; those lookups read the log store.

**Forward to apply**: After a successful persist, sends the `applyItem` to the apply worker with a blocking send that `commitStopC` does not cancel, because dropping a persisted entry leaves committed-but-unapplied state. While it waits it still serves its own `membershipC`, so an unload cannot deadlock against a full `applyC`. It gives up, logging at WARN, only when the apply workers have been told to stop; ordered shutdown never does that before the commit workers have exited.


### Apply worker

**Source**: `apply.go`

Per-shard goroutines gated by the apply worker's own semaphore (`MaxApplyWorkers` slots per worker, so `NumWorkers * MaxApplyWorkers` on the host). Fan-out dispatcher reads from `applyC` and routes each item to per-shard goroutine via `shardChans[shardID]`. Each shard applies committed entries sequentially to RSM adapter.

**RSM adapter routing**: Session register/unregister entries routed to `session.Manager`, normal entries forwarded to state machine. Register/unregister proposed through Raft (not local-only stub). Routing is by the `proto.Entry.SeriesID` sentinels `proto.SessionSeriesIDForRegister` (`math.MaxUint64 - 1`) and `proto.SessionSeriesIDForUnregister` (`math.MaxUint64`).

**Entry decompression**: Before each `SM.Apply()` call, decompresses entries that were compressed on the propose path (Snappy). An entry whose decoded size exceeds `proto.MaxEntrySize` is refused, which stops a decompression bomb. A batch is applied in parts so that the decoded entries of one `SM.Apply()` call stay within 64 MiB.

**Semaphore per-call (not per-goroutine)**: Acquired for each `SM.Apply()` call, released after. Idle shard goroutines do not hold slots, preventing deadlock when a worker owns more shards than `MaxApplyWorkers`.

**Fail-fast on apply error**: Any `SM.Apply()` or decompression error is terminal. The shared `failApply` helper fails the batch's pending proposals via `OnProposalFailed`, sets `node.failed = true` immediately (on the FIRST error: no retry counting), and reports an `ApplyError` via `handleError`. `lastApplied` is deliberately NOT advanced over an entry that was not applied: skipping entries while advancing the watermark would silently diverge this state machine from its peers, violating Raft's state-machine safety property. When the error names a prefix of the batch that the state machine did apply, that prefix is completed normally and `lastApplied` moves to its end; the rest fail. The step worker then skips the shard (`IsFailed()` check) until the shard is reloaded: nothing clears `failed` on a loaded node, so a snapshot recovery does not bring it back. This mirrors the SM-panic recovery path, which already took the shard offline on the first panic.

**Post-apply flow**:
1. Callback delivers results to Host layer for completing pending proposals
2. Updates `node.lastApplied` to highest index in batch
3. Auto-snapshot trigger: if `SnapshotEntries > 0` and `lastApplied - lastSnapshotIndex >= SnapshotEntries`, requests a snapshot (concurrent requests prevented by CAS). `config.SnapshotsDisabled` (`math.MaxUint64`) needs no special case: it is a threshold the `>=` comparison never reaches. Note that a zero `SnapshotEntries` reaching the engine means the config was never passed through `SetDefaults`, which substitutes `DefaultSnapshotEntries` (100000). Two byte triggers also request a snapshot, when the log store reports its bytes: the shard's stored log reaching `SnapshotLogBytes` (checked here and on every tick), and the host's stored logs reaching half of `MaxTotalInMemLogSize` (checked once per tick, for the shard that holds the most bytes).
4. Clears `commitPending = false` (in defer) to return ownership to step worker
5. Wakes step worker via `workSignal.Notify()` for immediate re-processing without waiting for next tick

A batch waits, without holding a semaphore slot, while its shard is paused, recovering a snapshot, or saving one that excludes applies.

**UnloadNode cleanup**: When `engine.UnloadNode(shardID)` called, dispatcher receives the request on its `membershipC` channel, closes per-shard goroutine channel, allowing exit and resource cleanup. Prevents goroutine leak on node unload.

**Skip-apply**: An update whose first cycle carries no `CommittedEntries` bypasses the apply pipeline entirely rather than paying a dispatcher hop and a semaphore acquisition to apply nothing.


### Node struct and concurrency

Each shard has a `Node` containing Raft state, state machine instance, message inbox, and ownership atomics.

**Cache-line padding**: `commitPending` and `lastApplied` padded to at least 128 bytes (prefetch pair on x86/ARM) to prevent false sharing between step worker (reader) and apply worker (writer). Primary cross-worker communication path.

**`commitPending`**: the step worker sets it when it hands an `Update` to the commit worker. The commit or apply worker that finishes the cycle clears it and calls `workSignal.Notify()`. While it is set the step worker extracts no further `Update`. While it is clear, the step worker owns the Peer alone and calls it without a lock, except for `Tick`, which always takes `raftMu`. While it is set, every worker that calls the Peer holds `raftMu`.

**Three inbound queues**, all `pkg/internal/queue.EntryQueue` (MPSC, double-buffered, mutex-guarded):

| Queue | Element | maxLen | Producers |
|-------|---------|--------|-----------|
| `proposalQ` | `proto.Entry` | 256 | `Host.Propose` callers, via `DeliverProposal` |
| `inboxQ` | `proto.Message` | 4096 | transport delivery goroutines, via `Deliver`; local control messages, via `DeliverLocal` |
| `readIndexQ` | `uint64` (read key) | 4096 | `Host.ReadIndex` callers, via `DeliverReadIndex` |

The queues drain in batches via `Swap` and reuse their slices, so steady state is allocation-free. Backpressure is by refusal at `maxLen`: dropping a Raft message is safe because the sender retransmits, and a refused proposal surfaces as `ErrDropped` (a refused membership change as `ErrSystemBusy`) rather than a silent loss. Proposals have their own queue so concurrent proposers do not serialize behind transport traffic; `inboxQ` carries transport messages and the host's own control messages (a leader transfer request, a snapshot status).

**Message origin**: `Deliver` stamps `proto.OriginRemote`, `DeliverLocal` stamps `OriginLocal`. `OriginRemote` is the zero value, so a message decoded from the wire or recycled through the pool is untrusted by construction. Local-origin messages carry no term and are exempt from the term gate in `raft.step`, so the exemption must not be reachable from the network: which is why the marshaller never reads or writes the field.

**Failed shard gate**: On any SM.Apply or decompression error (and on SM panic), the apply worker sets `failed = true` immediately: there is no retry counting and no retry budget to configure. The step worker checks `IsFailed()` in both `tick()` and `processReady()` and skips the node entirely, removing it from the pipeline until the shard is reloaded.

**Snapshot adoption gate**: A received `InstallSnapshot` moves the raft log's committed AND processed markers to the snapshot index the instant the step worker steps it, but the state machine adopts that index only when the snapshot pool finishes `RecoverFromSnapshot` and seeds `lastApplied`. Between the two, raft offers committed entries from `snapshotIndex+1` over a `lastApplied` that is still behind — a batch the apply worker refuses as `ErrApplyGap`, taking a replica that had just finished joining permanently out of apply. The `recovering` flag does not cover that window: the pool raises it from its own goroutine and cannot do so until it has observed the install. So both extraction sites — `processReady`'s `GetUpdate` and the commit worker's piggyback — additionally check `snapshotAdoptionPending()` (raft `processed` > `lastApplied`) on the Peer's owning goroutine. Withholding cannot wedge the log: extraction is the only thing that advances `processed`, so the entries are re-offered once the marker is seeded.

**stopC channel**: Closed by `Stop()` to signal cancellation for snapshot operations (used in SaveSnapshot/RecoverFromSnapshot context).


### Work signaling

`WorkSignal` routes shard notifications to correct worker partition without contention.

**Notify fast path**: Atomic pre-filter `notified[workerID]` skips the channel send when the worker is already notified (most calls). Only sends to channel when transitioning from non-notified → notified state.

**ReadyMap (double-buffered)**: One `sync.Mutex` over one live map, plus a two-map rotation (`maps [2]`). `Set()` holds the lock for a single map insert; `Swap()` clears the alternate map outside the lock, then holds it only to exchange pointers, and returns the map that was live. Two-map rotation keeps the swap path at zero steady-state allocations. The returned map is owned by the caller only until the next `Swap()`, which recycles it.

**HasWork(workerID)**: Returns an atomic load of the worker's notified flag, for poll-based checks.


### Listener dispatcher

**Source**: `dispatch.go`

User-visible cold-path notifications run on one dedicated goroutine rather than on the worker that produced them. This is a correctness fix, not a throughput optimization.

The step worker holds `stepWorker.nodesMu.RLock` for the whole of `tick()` and `processReady()`, and `Host.StopShard` takes the same goroutine's `nodesMu.Lock()` via `Engine.UnloadNode` → `stepWorker.unloadNode`. Go's `RWMutex` is not reentrant, so a handler invoked inline that stopped the shard would deadlock permanently: every shard on that worker (`shardID % NumWorkers`) would stop ticking, and `Host.Close` would never return from `Engine.Stop`'s `stepWg.Wait()`. See [`architecture.md`](architecture.md#the-listener-dispatcher-prevents-a-deadlock).

Moving the notification off the worker goroutine removes the class rather than the instance. The dispatcher goroutine holds no engine lock, so a listener may call any Host API except `Close`, including the synchronous `StopShard`. `Close` waits for the dispatcher to finish, so a listener that calls it waits for itself. So does a listener that waits for a later notification, as `ExecuteOnLeader` does while no leader is known; that work belongs on another goroutine.

**Ordering**: notifications are consumed by exactly one goroutine from a FIFO channel, so delivery follows the order the engine produced them: a total order, and therefore a per-shard order. There is deliberately no ordering guarantee against the callbacks that stay synchronous; those were already unordered with respect to each other, since they run on three different worker tiers.

**Queue-full policy** (`listenerQueueSize` = 1024): `dispatch` never blocks the producing worker: a worker parked on a full queue still holds `nodesMu.RLock`, which would reintroduce the deadlock. It also never drops silently: `dispatch` reports acceptance and each caller picks a policy. `OnLeaderUpdated` leaves its bookkeeping uncommitted and re-publishes next tick; `OnLeaderReady` does the same, and is only attempted once its own leader change was accepted, because a consumer waiting on it has nothing else to wake it; `OnCampaignLaunched` and `OnShardFailed` drop, counted and logged at ERROR. The queue only fills when a listener violates the documented non-blocking contract.


### Snapshot pool

Asynchronous snapshot operations. Bounded pool (NumWorkers/2, minimum 2) with per-shard dedup via sync.Map.

**Per-shard dedup**: `LoadOrStore` ensures only one snapshot per shard in-flight. Returns `SnapshotDuplicateError` if shard already has snapshot in-flight, `SnapshotPoolBusyError` if request channel full.

**Save flow**:

1. Refuse with `ErrSnapshotBarrierSealed` when a barrier is configured but sealed: a snapshot is never written in plaintext because its barrier is unavailable.
2. Create a staging directory of the save's own and open `snapshot.dat` in it.
3. Call the state machine's `SaveSnapshot()`. Its output streams through compression (if configured) and then encryption (if there is a barrier) into the file, so with a barrier no plaintext reaches the disk.
4. Enforce `MaxSnapshotSize` on the size after compression and before encryption, and fsync.
5. Write `snapshot.meta`, and the export when one was requested.
6. Rename the staging directory onto the canonical `snapshot-<index>` directory and record the snapshot, with the full membership, in the LogDB.
7. Delete older snapshot directories, keeping `maxSnapshotsRetained` (3); update `lastSnapshotIndex`; compact the log; purge barrier epochs nothing references.

A save whose membership does not match its index is refused with `*SnapshotMembershipAheadError` or `*SnapshotMembershipBehindError`.

The state machine's `SaveSnapshot` runs without the node's write lease, the lease `UnloadNode` waits out; the publish runs under it. Unloading a shard therefore never waits for the user `SaveSnapshot`; a save whose node stops meanwhile is refused the lease and publishes nothing. (A state machine that ignores the stopper still delays its own `Close`, which must wait for an in-flight stream.)

#### snapshot.meta

A snapshot directory MUST describe itself: it outlives its LogDB record (up to `maxSnapshotsRetained` directories are retained while only the newest is recorded), and the DEK purge floor is computed by scanning these directories and reading the `Epoch` field back as fact.

The record is **self-describing**: a 16-byte header followed by a body of little-endian uint64 fields. The body at version 1 is 9 fields (72 bytes), so a record this binary writes is **88 bytes**.

```
 off  size  field
   0     8  magic "QRSNAPMD"
   8     2  version (uint16, format version of the BODY)
  10     2  reserved (uint16, 0)
  12     4  body length (uint32, bytes of body that follow)
  16     8  Index
  24     8  Term
  32     8  ShardID
  40     8  ReplicaID
  48     8  CreatedAt (unix seconds)
  56     8  Epoch
  64     8  Compression
  72     8  DataLen
  80     8  DataHash (xxhash64)
```

`DataLen` and `DataHash` cover `snapshot.dat` **as written**, after compression and after encryption. They are the only at-rest integrity check a snapshot has when no barrier is configured: with a barrier, per-frame AEAD covers it, but without one a single flipped byte inside a serialized value leaves the file length unchanged, so no structural check trips. The replica then recovers the corrupt value into its state machine and serves it, diverging from its peers at the same log index with every Raft invariant intact. Hashing the final bytes rather than the pre-encryption ones is what lets all three consumers (recovery, the streamed receive path and `ImportSnapshot`) verify one value without holding a key. A record that carries no `DataLen`/`DataHash` leaves `DataHashRecorded` false and cannot vouch for its artifact, so recovery refuses it with `*SnapshotMetaInvalidError`, which matches `ErrSnapshotCorrupt`. The purge-floor scan, which reads only `Epoch`, still accepts it. A record without the magic is refused by both.

**Evolution rule**: body fields are append-only: an existing field never moves and never changes meaning. A new field is appended and the version is incremented. Because the body length is recorded, a reader can always tell a field that is ABSENT (written by an older version) from one that is CORRUPT (a truncated or foreign record). Changing the meaning of an existing field is not permitted under this rule; that requires a new magic.

A record without the magic, or with a version this binary does not know, is refused with `ErrSnapshotMetaCorrupt`. A directory whose epoch cannot be read, because the record is refused, is missing, or is too short to hold `Epoch`, counts as UNKNOWN, not as plaintext, and blocks every DEK purge until it is gone.

The declared body length is bounded at 64 KiB before use, and the file size before it is read (`ErrSnapshotMetaTooLarge`). It is a `uint32` read from a file and is used to slice the body, so on a 32-bit GOARCH an unbounded declared length could become a negative int and panic inside the purge-floor scan, whose entire input is bytes on disk.

**Recover flow**: Gets latest snapshot metadata from LogDB, locates the directory, verifies the artifact against `DataLen`/`DataHash` from `snapshot.meta` before anything reads it, then opens the data file, calls the state machine's `RecoverFromSnapshot()`, and updates `lastApplied`, `lastAppliedTerm` and `lastSnapshotIndex`. Sets the `recovering` atomic flag gating all SM operations during recovery.

A recovery that fails before `RecoverFromSnapshot` is invoked leaves the shard running: it is reported through `OnSnapshotRejected` and the step worker re-drives it, up to `maxRecoveryAttempts` (5); the last failure fails the shard with `*SnapshotRecoveryExhaustedError`. A recovery that fails after that call began fails the shard at once, because the state machine may be half-restored.

When the LogDB record says `Epoch > 0`:

- If no barrier is available or the barrier is sealed, the attempt is rejected with `ErrSnapshotEncryptedBarrierUnavailable` and re-driven. Falling through would hand raw ciphertext to `RecoverFromSnapshot`.
- Otherwise the artifact is decrypted to a scratch file in the replica's snapshot directory that is unlinked before plaintext is written to it, and recovery reads that, leaving the canonical `snapshot.dat` untouched. Decrypting in place is not crash-safe: a failure or crash after the rewrite would leave plaintext on disk while LogDB still records `Epoch > 0`, so every later recovery would re-attempt decryption on plaintext and fail, permanently losing an otherwise valid snapshot.

**Compression**: When `Config.SnapshotCompressionType == config.Snappy`, the data passes through `snappy.NewBufferedWriter` on save and `DecompressingSnapshotReader` on recover. The state machine is unaware of compression.

**Encryption**: When a `SnapshotBarrier` is configured, the state machine's output is sealed as it is written. Frame format: `[ChunkLen:4 LE | EncryptedChunk]`..., one frame per 64 KiB of plaintext, each with the barrier's epoch, nonce and tag. Every frame is bound to its shard, replica, snapshot index, sequence number and whether it is the last, so frames cannot be reordered, moved or cut off. `DecryptForEpoch()` supports key rotation: old snapshots are decrypted with their epoch's DEK even after rotation.

**Epoch purge**: After garbage collection the pool takes the oldest epoch still referenced by any retained snapshot directory, by the recorded snapshot of any unloaded shard, or by the WAL, and calls `barrier.PurgeEpochsBefore(ctx, floor)` (under the snapshot pool's lifetime context, cancelled when the pool stops) to zero and remove the DEKs below it. It purges nothing while any of those epochs is unknown. This limits key material exposure in memory.

**Leader snapshot streaming**: The worker that sends an `InstallSnapshot` routes it to `MessageSender.SendSnapshot()`, a chunked streaming transfer to follower. At most one runs per shard and replica (Section 7). Receiver handles chunked reassembly on disk, saves to LogDB, triggers recovery. Prevents unbounded memory usage during snapshot transfer.


### Concurrency and safety

**Peer access**: the Raft Peer is not thread-safe. While `commitPending` is clear, the step worker owns it alone and calls `Handle`, `HasUpdate`, `GetUpdate` and, in memory mode, `Commit` without a lock. While `commitPending` is set, the step worker's inbox handling and the commit worker's `Commit` and `GetPiggybackUpdate` run under the node's `raftMu`. `Tick` always runs under it. The apply worker calls only the state machine.

`commitPending` also limits a shard to one update in flight. When it is set, `processReady` does not extract an update and does not re-enqueue the shard, which avoids a spin loop; the shard is looked at again on the next tick or WorkSignal notification.

**Happens-before proof (commitIndex safety)**: the `commitPending` flag blocks the step worker from producing a new Update until the cycle finishes, so the entries an Update carries are persisted, and its committed entries applied, before the next Update is produced. It also prevents duplicate CommittedEntries: when `commitPending` is cleared, `lastApplied` has advanced past the committed entries, so the next `GetUpdate(lastApplied)` does not reproduce them.

**Cross-worker atomics**: commitPending and lastApplied padded to 128B to prevent false sharing. Other fields (failed, snapshotting, lastSnapshotIndex) have specific reader/writer relationships enforced by pipeline topology.

**Channel topology**: `commitC` (step→commit, `CommitCBufferSize`, blocking with stopC escape), `applyC` (commit→apply, `max(CommitCBufferSize*4, 256)`, blocking; gives up only when the apply workers are told to stop), per-shard channels (apply dispatcher→goroutines, `defaultShardChanBuffer` = 64), `requestC` (snapshot workers), and the listener queue (1024, never blocking). Buffer sizes absorb normal bursts; sustained overload produces backpressure from apply through commit to step.

**Ordered shutdown**: Ensures no in-flight items lost between tiers:
1. `Node.Stop()` closes all stopC channels (unblocks snapshot ops)
2. `close(stepStopC)`, wait for step workers
3. `close(commitStopC)`, commit workers drain remaining commitC, wait
4. `close(applyStopC)`, apply workers drain remaining applyC, wait
5. `close(snapshotStopC)`, wait for snapshot workers
6. Stop the listener dispatcher, wait for it to drain


### End-to-end data flow

From client proposal to state machine apply:

```
Client Propose
   ↓
Host.Propose(shardID, cmd)
  • Validate, mint proposalKey, register in ns.pendingProposals
  • node.DeliverProposal(entry) → proposalQ (MPSC)
  • workSignal.Notify() → wakes step worker
   ↓
STEP WORKER (shardID % NumWorkers):
  • Drain proposalQ / inboxQ / readIndexQ → peer.Handle() (under raftMu while commitPending)
  • peer.HasUpdate(lastApplied)? (not while commitPending)
  • peer.GetUpdate() → Update{EntriesToSave, CommittedEntries, Messages, ...}
  • OnLeaderUpdated       → listener dispatcher (if leader changed)
  • OnLeaderReady         → listener dispatcher (once per announced pair, after it)
  • OnCampaignLaunched    → listener dispatcher (if vote messages)
  • OnReadyToRead         → inline (if reads confirmed)
  • sendMessages() [FREE-ORDER ONLY: send BEFORE persist]
    - Replicate/Heartbeat/PreVote → sender.Send()
    - Ordered msgs held on commitItem.orderedMsgs
  • ReadOnly? → skip commit/apply entirely
  • commitPending.Store(true)
  • commitC ← commitItem (blocking, with stopC escape)
   ↓
COMMIT WORKER (same partition):
  • Batch drain (non-blocking collect accumulated items)
  • protoUpdatesToLogDBReuse() → Convert batch
  • logdb.SaveState(batch) [5 attempts; waits 10ms, 50ms, 200ms, 500ms]
  • Send ORDERED msgs, InstallSnapshot via sender.SendSnapshot() among them:
    only now is the state they promise durable
  • OnCommitted (if NotifyCommit)
  • For each update:
    - peer.Commit() → Advance peer state, populate termRingBuffer
    - applyC ← applyItem (blocking)
   ↓
APPLY DISPATCHER (same partition):
  • Route applyItem to per-shard goroutine
  • Listen on membershipC (shard unload/reload)
   ↓
PER-SHARD GOROUTINE:
  • DecompressEntries() (if Snappy compressed)
  • sem ← (acquire, blocks if this worker's MaxApplyWorkers slots are taken)
  • sm.Apply(entries, results) → State machine update
  • ← sem (release)
  • OnApplied callback (deliver results, complete proposals)
  • lastApplied.Store(lastIdx) → Advance watermark
  • Auto-snapshot check (SnapshotEntries > 0?)
  • commitPending.Store(false) [defer] → Return ownership
  • workSignal.Notify() [defer] → Wake step worker
   ↓
Step worker re-processes shard (inner loop)
```

**Error paths**: every one goes through `failShard`, which trips the latch first, then fails the caller's own batch of proposals with its specific error (OnProposalFailed), then, once per shard, reports (handleError, OnShardFailed, with which the host fails every other pending proposal with `ErrShardFailed` wrapped as maybe-applied, and every pending read with the bare sentinel). Once a path wins the latch its reports are made from a deferred call, each isolated from the other, so a panic in the batch or in one report cannot suppress them; the panic is re-raised afterwards for the worker's recovery. Latch first, because failing a proposal wakes its caller, and a retry admitted before the latch would wait on a shard that never answers. The latch also closes the node's proposal queue (as `Node.Stop` does), so nothing still queued is handed to raft afterwards and a queued proposal's fate is final when the host drains it: taken from the queue means handed off (maybe-applied), never taken means definite. Each report is its own deferred call, so a `runtime.Goexit` in one, which `recover` cannot see, still lets the other run. Every long-lived goroutine that runs user code or callbacks — the apply, commit and step worker loops, each per-shard apply goroutine, the snapshot pool workers, the listener dispatcher, and the host's key-rotation and pending-sweep loops, as well as the transport's accept loop, connection cleanup and send-queue workers — runs under `supervise.Supervise` (`pkg/internal/supervise`, the standard-library-only package the engine, transport and host share), which restarts it on a fresh goroutine, after the panic-restart delay and with the same wait-group accounting, when a `runtime.Goexit` ends it. Each one's own recovery treats a run that neither returned nor panicked as such an exit (`supervise.ClassifyExit`, value `supervise.ErrGoexit`) and settles it as a panic: a per-shard apply fails the shard, and a snapshot recovery fails the shard too, since whether its restore began is unknown.
- SaveState exhausts retries OR shutdown cancels mid-backoff: `failBatchSaveState` fails the shard with SaveStateError, then clears commitPending
- Peer.Commit fails (log gap): `failCommit` fails the shard with CommitError, then clears commitPending
- DecompressEntries fails: fail-fast. `failApply` fails the shard with ApplyError; lastApplied NOT advanced; step worker skips shard until it is reloaded
- SM.Apply fails: fail-fast, the same `failApply` path as decompression (shard offline on first error, no retry counting)
- SM.Apply panics: recovered, node failed, SMPanicError to handleError, step worker skips node
- Peer.GetUpdate fails (the raft log cannot read committed entries it owes the state machine): node failed through `failShard`, the log's error reported once (handleError, OnShardFailed), step worker skips node
- Snapshot recovery fails or panics once `RecoverFromSnapshot` was invoked: node failed through `failShard` (a panic as an `SMPanicError`), since the state machine may be half-restored. Before that call, the attempt is rejected and re-driven, and only the last attempt fails the node. A save that fails or panics only read the state machine and leaves the node running


### Error types

| Type                      | Trigger                                 | Effect                    |
|---------------------------|-----------------------------------------|---------------------------|
| `SaveStateError`          | SaveState retries exhausted / shutdown  | node.failed = true        |
| `CommitError`             | Peer.Commit() fails (log gap)           | node.failed = true        |
| `ApplyError`              | SM.Apply or decompression fails         | node.failed = true        |
| `SMPanicError`            | SM.Apply or RecoverFromSnapshot panics  | node.failed = true        |
| `SnapshotSavePanicError`  | SaveSnapshot panics                     | Save failed; node runs    |
| `SnapshotRecoveryPanicError` | Panic before the restore began       | Attempt rejected, re-driven |
| `SnapshotRecoveryExhaustedError` | Every recovery attempt rejected  | node.failed = true        |
| `SnapshotDuplicateError`  | Snapshot already in-flight for shard    | Request rejected          |
| `SnapshotPoolBusyError`   | Snapshot pool request channel full      | Request rejected (retry)  |
| `SnapshotError`           | Snapshot save/recover fails             | Reported via callback     |
| `SnapshotTooLargeError`   | Snapshot exceeds MaxSnapshotSize        | Staging dir cleaned up    |

An error from `Peer.Handle` on an incoming message is logged at WARN and has no type of its own; a forwarded proposal refused for log memory (`ErrLogMemoryFull`) is logged at DEBUG.

Sentinels: `ErrShardFailed` (shard taken offline; `SMPanicError` matches it via `errors.Is`. `ApplyError`, `SaveStateError` and `CommitError` also set `node.failed` but are distinct typed errors), `ErrStopped` (stopped), `ErrSnapshotCorrupt` (corrupt frame).

Two different things reach a caller as the public `ErrShardFailed`. The proposal that was in flight when the latch tripped is completed with the error that tripped it: `SMPanicError` matches `ErrShardFailed`, while a *returned* `SM.Apply` error produces an `ApplyError`, which carries no `Is` method and reaches the caller wrapping the state machine's own error: the more specific answer. Its entry is committed and a reload replays it, so the error is wrapped in `*MaybeAppliedError` too, as is every failure delivered to a proposal after it was handed to raft (`OnProposalFailed`); a batch raft refused before appending it is reported through `OnProposalRejected` and stays definite. Every other proposal handed to raft and pending when the latch tripped is failed by the host's `OnShardFailed` with `ErrShardFailed` wrapped in `*MaybeAppliedError`: it reached raft and may already be committed (a recovery keeps the protocol running while it withholds applies), and a reload replays and applies it, so `MaybeApplied` reports true while `errors.Is(err, ErrShardFailed)` still holds. A proposal still in the proposal queue gets the bare sentinel, since it never reached raft, and so does a pending read, since it appended nothing. Every request that arrives AFTER the latch, whatever tripped it, is refused with the bare sentinel at the gate, since it never reached raft: `Propose` (and the session and config-change paths), `ReadIndex` (so `SyncRead`/`SyncReadBuf`) and `FollowerRead` all check `Node.IsFailed` first, and the registering paths check it again after registering, so a request racing the halt's drain rolls itself back. All failures latch identically; only the error the in-flight request sees differs.

### Interfaces

**MessageSender**: `Send(msgs []proto.Message)` (batched protocol messages), `SendSnapshot(msg proto.Message)` (chunked streaming for InstallSnapshot). Non-blocking, concurrent-safe from multiple step workers. Undeliverable messages silently dropped (Raft retransmits).

**Callback**: all methods must be non-blocking and concurrent-safe. Two delivery classes:

*Synchronous, on the producing worker*: these resolve pending client requests and have happens-before requirements against `Peer.Handle`, so they cannot be queued behind user code:

| Method | Producer |
|--------|----------|
| `OnApplied(shardID, entries, results)` | per-shard apply goroutine |
| `OnCommitted(shardID, entries)` | commit worker, only when `NotifyCommit` is on |
| `OnReadyToRead(shardID, readyToRead)` | step worker |
| `OnReadIndexBatched(shardID, batchKey, aliasKeys)` | step worker, BEFORE `Peer.Handle` |
| `OnReadIndexFailed(shardID, keys, err)` | step worker |
| `OnProposalRejected(shardID, entries, err)` | step worker, for a batch raft refused before appending it |
| `OnProposalFailed(shardID, entries, err)` | the step, commit or apply worker that failed the batch |
| `OnSnapshotCompleted(shardID, index, op, err)` | snapshot pool worker, while the shard's snapshot slots are held; `op` is `SnapshotSave` or `SnapshotRecover` |
| `OnLogCompacted(shardID, replicaID, compaction)` | snapshot pool worker, after a save that compacted the log |
| `OnSnapshotRequestCompleted(shardID, requestKey, index, err)` | snapshot pool worker, after the slots are released, for a save `RequestSnapshot` keyed, including one whose `SaveSnapshot` panicked |
| `OnSnapshotRejected(shardID, replicaID, err)` | snapshot pool worker, the per-shard apply goroutine (automatic snapshot), or the `RequestSnapshot` caller; `err` is the cause, delivered to the listener as `SnapshotInfo.Err` |
| `OnShardFailed(shardID, err)` | the worker that latched the failure |

The producer column is the goroutine that calls the engine callback. The
host's snapshot and log-compaction callbacks do not run user code there: they
queue the matching `EventListener` events (`OnSnapshotCreated`,
`OnSnapshotCompacted`, `OnSnapshotRecovered`, `OnLogCompacted`,
`OnLogDBCompacted`, `OnSnapshotRejected`) on the listener dispatcher, so a
listener may call `StopShard` from them. The completion's `op`, not its index,
decides between `OnSnapshotCreated` and `OnSnapshotRecovered`: a save that
wrote nothing (nothing applied, or no progress since the last snapshot)
completes at index 0 like a recovery, and queues no event. A failed completion
queues no event:
a recovery that failed once `RecoverFromSnapshot` was invoked latches the node,
and the latch's one report path fires `EventListener.OnShardFailed` once; one that
failed before it is rejected through `OnSnapshotRejected` without latching and
re-driven by the step worker, latching only once the attempts are exhausted
(`*SnapshotRecoveryExhaustedError`); a
failed save does not latch, and the pool
logs it at WARN (`snapshot save failed; the shard keeps running`) and hands it
to the `RequestSnapshot` caller.

The completion events run while the shard's single-flight snapshot slots
(`Node.snapshotting` and the pool's per-shard in-flight entry) are held, so no
later snapshot of the shard can be reported ahead of them. The
`RequestSnapshot` caller is resolved afterwards by
`OnSnapshotRequestCompleted`, matched by the request's key, once both slots are
released: a caller can issue its next request the moment the previous one
returns without being refused `ErrSnapshotInProgress`, and a request admitted
after the release is never handed the earlier snapshot's result.

The pool's in-flight slot is owned by node incarnation: a request releases it
only while its own node still holds it, and a slot held by a stopped
incarnation is taken over by the next one. A request abandoned because its node
stopped is fenced from shared state by the write lease, so it can neither
refuse the restarted shard nor clear the restarted shard's claim.

No callback reports a refused election: every campaign-refusal branch in `startElection` and `handleTimeoutNow` logs and returns without notifying the engine, so `selfRemoved`, `roleMismatch`, `joining`, a vote held down or promised to a read lease, an unresolved stale config tail and an unreadable own-log term all produce no event. Detect a leaderless shard from the leader ID or shard health.

*Via the listener dispatcher*: `OnLeaderUpdated(shardID, leaderID, term)`, `OnLeaderReady(shardID, replicaID, leaderID, term)`, `OnCampaignLaunched(shardID, replicaID, term)`, and the node-level `EventListener.OnShardFailed` (`Node.handleError`). Their queue-full policies differ: a refused `OnLeaderUpdated` leaves the step worker's published-leader bookkeeping uncommitted, so the change is re-published on the next tick and never lost. `OnLeaderReady` is read from the same `Peer.LeaderTermReady` triple as the leader change it follows, sent only after that change was accepted and at most once per announced pair (`prevReadyTerms`, cleared by every accepted leader change), and retried on refusal in the same way. `OnCampaignLaunched` is a cold path (elections are seconds apart), so a full queue drops it (counted and logged at ERROR) rather than reporting the election at the wrong time later. The election metric is incremented inline either way, so the counter stays exact.

**Applier**: `Apply(entries, results)`, the state machine integration. Decouples engine from concrete rsm.StateMachine for testability.

**Snapshotter**: `SaveSnapshot(ctx, writer, stopper)`, `RecoverFromSnapshot(ctx, reader, stopper)`, `LastApplied()`. rsm.StateMachine satisfies both.

**SnapshotBarrier**: AEAD encryption (algorithm-agile: AES-256-GCM or ChaCha20-Poly1305) for snapshot data at rest. Concrete implementation: `seal.Barrier`. Nil means plaintext. `DecryptForEpoch()` supports key rotation, decrypting an old snapshot with its epoch-specific DEK after the epoch has advanced. `PurgeEpochsBefore()` zeros key material for epochs no longer in use.

---

## Configuration

Per shard, on `config.Config`. Every value that affects consensus timing is a
multiple of `HostConfig.RTTMillisecond` (default 200 ms) rather than an absolute
duration, so one number retunes a cluster for its network.

| Field | Default | Effect |
|---|---|---|
| `ElectionRTT` | 10 | election timeout, in RTT multiples; at least 5 and at least twice `HeartbeatRTT` |
| `HeartbeatRTT` | 1 | heartbeat interval, in RTT multiples |
| `CheckQuorum` | `*bool`, nil = **on** | the leader steps down when quorum becomes unavailable. Always on: `false` is refused with `*config.ValidationError` |
| `PreVote` | `*bool`, nil = **enabled** | the pre-vote extension, which stops a partitioned node disrupting a healthy term |
| `OrderedConfigChange` | `*bool`, nil = **enabled** | no effect: membership changes are always serialised; `false` is accepted and logged |
| `LeaseRead` | `false` | lease-based linearizable reads (PhD §6.4). Requires `CheckQuorum` (`ErrLeaseReadRequiresCheckQuorum`). |
| `MaxClockDrift` | `0` = 1% | clock-RATE drift between replicas the lease tolerates, as a fraction (`leaseDriftDivisor` is the default). The leader shortens its lease by this fraction of the lease span; the bound is exact, as `lease_clock_rate_test.go` shows. Non-zero must be in `[1e-6, 0.5]` (`*config.ValidationError`). |
| `MaxEntrySize` | 8 MB | entry cap checked at propose. May not exceed `proto.MaxEntrySize`, which is the decompression ceiling on apply. |
| `MaxProposalPayloadSize` | 8 MB | user-facing cap; the effective limit at `Propose` is `min(MaxProposalPayloadSize, MaxEntrySize)` |
| `MaxApplyEntrySize` | `MaxReplicationPayloadBytes` = 16,711,672 | caps the entries in one outbound `Replicate` (`maxReplicationPayload`); despite the name it does not bound an `SM.Update` call, which `maxEntriesToApplySize` (64 MiB) does |
| `Quiesce` | `false` | an idle shard's leader sends liveness probes instead of heartbeats and its followers stretch their election timeout; ticks continue |
| `ZeroCopyEntryCmd` | `false` | `Entry.Cmd` aliases the internal buffer; the state machine must copy to retain it |

The three `*bool` fields are pointers so the **zero value means "unset, use the
default"** rather than "off". A plain `bool` would have made every hand-built
`Config` silently disable `PreVote`. Use `config.BoolPtr(false)` to disable
`PreVote` deliberately; `CheckQuorum` cannot be disabled.

Per host, on `config.HostConfig`:

| Field | Default | Effect |
|---|---|---|
| `RTTMillisecond` | 200 | the unit every timeout above is expressed in |
| `NumWorkers` | `runtime.NumCPU()` | goroutines per tier (step, commit, apply) |
| `MaxApplyWorkers` | `runtime.NumCPU()` | apply semaphore capacity of each apply worker, so the host runs at most `NumWorkers * MaxApplyWorkers` applies at once |
| `CommitCBufferSize` | 64 | commit channel buffer per worker |
| `MaxTotalInMemLogSize` | 0 = disabled | global in-memory-log rate limiter threshold |
| `NotifyCommit` | `false` | fire `OnCommitted` after the WAL persist, before apply |
| `ShutdownTimeout` | 30s | graceful shutdown budget |

**There is no apply-retry setting**, and adding one would be a defect: the apply
path is fail-fast, and a shard is marked failed on the **first** `SM.Apply`
error with no retry counting.

## Test strategy

Targets: `make test-raft`, `make test-engine`, `make test-queue`,
`make test-invariant`, `make test-server`, `make bench-raft`, `make bench-engine`,
`make fuzz-raft`, `make integration-test-raft`,
`make integration-test-linearizability`, `make ci-netfault`.

| Layer | Covers |
|---|---|
| **Unit** (`pkg/internal/raft`) | role transitions, elections, replication, commit calculation, ReadIndex, quiescence, leader transfer, the remote state machine; the cluster simulator, which also checks that each replica applies entries without an index gap and that random schedules make progress |
| **Unit** (`pkg/internal/engine`) | the three worker tiers, the ready map, panic recovery, ordered shutdown, the listener dispatcher |
| **Unit** (`pkg/*_test.go`) | the host-level regression suites, among them `host_hardening_regression_test.go`, `host_pending_lifecycle_test.go`, `host_state_regression_test.go`, `host_api_regression_test.go` and the `messagehandler_*_test.go` files |
| **Fuzz** (`make fuzz-raft`) | message handling against arbitrary inputs |
| **Integration** (`test/integration`) | real multi-node clusters, elections under real transport |
| **Linearizability** (`make integration-test-linearizability`) | that observed histories are actually linearizable: the only check that can falsify the whole feature |
| **Fault injection** (`test/netfault`, `make ci-netfault`) | partitions, delays and drops; where split-brain and spurious-election bugs surface |

**What a change here must not break**, and where the test lives:

1. **Election Safety**: at most one leader per term.
2. **Leader Append-Only**: a leader never overwrites or deletes its own entries.
3. **Log Matching**: same index and term implies identical prefixes.
4. **Leader Completeness**: an entry committed in a term is present in every
   later leader's log.
5. **State Machine Safety**: no two replicas apply different entries at the
   same index.

These are the five Raft safety properties. A test that fails on any of them is
never "flaky".

**Fault-injection seams**: `WithoutTransport()` for a single-node engine,
`memdb` for a store with no durability, and the netfault harness at the socket.
Election and heartbeat timing are tick counts, so a test controls them by
controlling ticks. The lease and the vote hold-down read `raft.now`, a
monotonic clock a test can replace.

**A test must never use `time.Sleep` to wait for consensus.** Use the request
completion channels, the listener notifications, or the diagnostic accessors.

## Observability

**Metrics.** The `RaftMetrics` collector, exposed through the host's
`MetricsCollector`. Names and the Prometheus implementation are in
[`../observability/engineering.md`](../observability/engineering.md).

The signals that matter, and what each one actually tells you:

| Signal | Reading |
|---|---|
| elections per shard | more than a trickle means elections are being triggered, usually by heartbeat delay rather than by node failure |
| commit latency | from the step worker's hand-off to the end of the WAL persist, fsync included; apply is not in it |
| apply latency | embedder code; the one number this library does not control |
| proposals dropped | a full proposal queue refused proposals with `ErrDropped` |

**Diagnostics.** `Host` exposes four accessors that exist for incident
response rather than for monitoring, and they are worth knowing about before you
need them: `DiagRaftState`, `DiagPipelineState`, `DiagShardGates` and
`DiagRemotes`. They report term, commit and processed indexes, queue depths, the
recovering/saving gates and per-remote replication state. The per-remote state
covers every member the leader tracks, voters, observers and witnesses, in
replica-ID order, each with its role (`role=` in `RemotesDiag.Text`,
`ReplicaProgress.Role` in `ShardInfo.Replicas`); it is nil on a non-leader
and on a replica that is paused or held on a sealed log write. The
step worker samples it once per tick into the diagnostic snapshot, once the
first diagnostic call has enabled publication (so that first call reads
nothing), and neither accessor takes the raft lock.

**Logging** (`log/slog`). Leadership changes are logged at DEBUG and are
better counted through the elections metric. Worth alerting on:

| Level | Event | Why |
|---|---|---|
| ERROR | `state machine panic recovered`; `step worker` / `commit worker` / `apply worker panic recovered, restarting` | a shard has been taken offline, or a worker tier is restarting |
| ERROR | `committed entry gap before apply` | the apply pipeline found a hole; the shard is failed |
| ERROR | `refusing leadership: ...` | the log reached the index bound, or the voting set exceeds the ackBits word |
| ERROR | `replica witness role contradicts the replicated membership` | the replica refuses to campaign or serve reads until fixed |
| ERROR | `campaign notification dropped` / `shard failure notification dropped: listener queue full` | a listener is blocking the dispatcher |
| WARN | `commit Peer.Commit failed, shard marked failed` | that shard has stopped; there is no retry |
| WARN | `replica is not in the current configuration and will not campaign` | a removed replica still running |
| INFO | `leader lost quorum, stepping down to follower` | CheckQuorum fired; a partition or overloaded followers |

`*LoopPanicError` is the typed error the host reports after recovering a
panic in a background loop (key rotation, pending sweep) or while completing a
membership-changing batch.

**No proposal payload is ever logged.** It is application data.

**User-visible notifications** go through `config.EventListener`.
`OnLeaderUpdated`, `OnLeaderReady`, `OnLeaderLost`, `OnCampaignLaunched`, the
engine's `OnShardFailed`, and the snapshot and compaction events
(`OnSnapshotCreated`, `OnSnapshotCompacted`, `OnSnapshotRecovered`,
`OnLogCompacted`, `OnLogDBCompacted`, `OnSnapshotRejected`) are delivered on the listener dispatcher, which holds no engine
lock, so a listener may call any `Host` API except `Close`, including the
synchronous `StopShard`, but must not wait for a later notification (see
[Listener dispatcher](#listener-dispatcher)). Payloads are `LeaderInfo`, `ShardFailedInfo`, `SnapshotInfo`,
`ConnectionInfo`, `DiskInfo` and `EventShardInfo`.

**There is deliberately no ordering guarantee** between dispatched
notifications and the engine callbacks that stay synchronous (`OnApplied`,
`OnCommitted`, `OnReadyToRead`, `OnProposalFailed`, `OnReadIndexBatched`,
`OnReadIndexFailed`): those resolve pending client requests and have
happens-before requirements against `Peer.Handle`, so they cannot queue behind
user code.

## Related documents

- [`../snapshots/engineering.md`](../snapshots/engineering.md): snapshot save,
  transfer and recovery.
- [`../wire-protocol/engineering.md`](../wire-protocol/engineering.md):
  `proto.Entry`, `proto.Message` and `proto.Membership` encodings.
- [`../log-storage/engineering.md`](../log-storage/engineering.md): LogDB and
  the WAL record layout.
- [`../client-sessions/engineering.md`](../client-sessions/engineering.md):
  client sessions in full.
- [`../multi-group-host/engineering.md`](../multi-group-host/engineering.md):
  shard start, join and recovery; the public `Host` API is in
  [`../multi-group-host/api.md`](../multi-group-host/api.md).
