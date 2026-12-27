# Testing infrastructure

> **Status: NORMATIVE** · Scope: go-quicraft's test suites, build tags, injectors
> and gates: `Makefile`, `test/`, `.github/workflows/` · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

What each suite is built from, which build tag gates it, and why the gates are
shaped as they are. Day-to-day commands, test patterns and the target reference
are in [Testing overview](overview.md).

## Two rules that outrank coverage

**A regression test must be seen to fail before the fix.** Write the test,
revert the fix hunk, watch it fail, then restore the fix. A regression test that
passes against unfixed code proves nothing, and an author's claim that it covers
the bug is not evidence; the observed failure is. If you cannot make a test
fail, say so in the pull request.

**Count passes, never the absence of failures.** A run that produced no FAIL
lines because it never compiled looks identical, in a grep, to a clean run.
Assert on the number of tests that ran.

Both rules are why several gates below fail closed on missing data instead of
passing quietly.

## Suites and their build tags

| Suite | Tag | Where | Runner |
|---|---|---|---|
| Unit | none | `pkg/...`, plus the untagged tests under `test/` | `make test`, `make test-<pkg>` |
| Integration | `integration` | `test/integration/{raft,host,e2e,linearizability}`, `test/clusterproof`, `test/durable` | `make integration-test`, `make ci-integration` |
| Process crashes | `integration` | `test/clusterproof` | `make test-clusterproof` |
| Rolling upgrade | `integration` | `test/upgrade` | `make test-upgrade` |
| Mixed wire versions | `quicraft_nextwire` | `./pkg/`, tests named `TestNextWire_` | `make ci-nextwire` |
| Network partition | `integration quicraft_netfault` | `test/integration/e2e`, `test/integration/host`, `pkg/internal/transport` | `make ci-netfault` |
| Linearizability under faults | `integration quicraft_netfault` | `test/integration/linearizability`, tests named `TestFaults_` | `make ci-fault-linearizability` |
| I/O fault injection | `quicraft_errfs` | `test/errfs` | `make errfs-waldb`, `make ci-errfs` |
| Fuzz | `quicraft_fuzz` | the packages listed under [Fuzzing](#fuzzing) | `make fuzz-<pkg>`, `make ci-fuzz-seeds`, `make ci-fuzz-mutation` |
| FIPS | `fips` | `./...` | `make build-fips`, `make verify-fips`, `make verify-fips-exempt` |

The Go toolchain does not warn when a build constraint excludes a file; it just
compiles a smaller program. `make ci` runs only the untagged suite. `make
ci-full` compiles and runs every tag. It leaves out `make test-upgrade`,
`make ci-fault-linearizability` and the WAL-sync pass; run those by name.

### Where each suite runs in CI

| Suite | `ci.yml` job | Other workflows |
|---|---|---|
| Unit | `unit` (4 shards), then `coverage` | `release-gates.yml` |
| Integration | `integration` (package shards, plus WAL-sync legs) | `release-gates.yml` (`test/integration/` only) |
| Process crashes | `toolchain-suites` | `consensus-nightly.yml`, 50 cycles; `release-gates.yml` (`process-crash`, with `test/durable/`) |
| Rolling upgrade | `toolchain-suites` | `release-gates.yml`, for a version after `v1.0.0-rc.2` that is not an alpha |
| Mixed wire versions | `toolchain-suites` | `release-gates.yml` |
| I/O fault injection | `toolchain-suites` | `release-gates.yml` |
| Network partition | `netfault` | `consensus-nightly.yml`, `release-gates.yml` |
| Linearizability under faults | none | `consensus-nightly.yml` |
| Simulated cluster | `unit` | `consensus-nightly.yml`, with fresh seeds; `release-gates.yml` |
| Fuzz seeds and corpus | `fuzz-seeds`, on the weekly schedule and by hand only | `release-gates.yml` |
| Fuzz mutation | none | `consensus-nightly.yml`, `release-gates.yml`, `fuzz.yml`, `batch.yml` |
| FIPS | `fips` | `release-gates.yml` |
| Soak | `soak`, on the weekly schedule and by hand only | `batch.yml` |

`release-gates.yml` holds the release gates and runs only when another workflow
calls it: `release.yml` for a candidate or final tag, and `release-on-push.yml`
for the commit an automatic alpha is made from.

`ci.yml` runs on pull requests, in the merge queue, on pushes to `main`, by
hand, and weekly (Thursday 05:00 UTC). On a pull request the `integration`,
`netfault`, `toolchain-suites`, `cross-arch`, `contrib-dragonboat` and `fips`
jobs start only with the `ci:full` label on a pull request that is not a draft;
`toolchain-suites` also starts when the change touches the clusterproof or
wire-version paths. Without the label the merge queue is the first run of these
suites.

`consensus-nightly.yml` runs daily at 02:35 UTC: fresh simulated-cluster seeds
for 30 minutes, `make ci-netfault`, `make ci-fault-linearizability`, each raft,
session and engine fuzz target alone for `FUZZ_TIME=360s`, and 50 cycles of
`make test-clusterproof` on a fresh seed. A failure opens or updates one issue,
with the commands that replay the failing seeds.
`nightly.yml` holds the dependency and vulnerability scans; it runs no test
suite.

### Integration tests

Six packages, all behind `//go:build integration`:

| Package | Covers |
|---|---|
| `test/integration/raft/` | elections, replication, failover, snapshots, read paths, multi-shard, stress, 3N and 5N |
| `test/integration/host/` | public Host API, LeaseRead, membership change, observer promotion, rolling restart, snapshot under load |
| `test/integration/e2e/` | cluster formation, partitions, quorum loss, barrier encryption, node replacement |
| `test/integration/linearizability/` | Porcupine verification, chaos soaks, read-your-writes, SIGKILL and restart, proposal-key incarnations |
| `test/clusterproof/` | replicas in their own processes, killed and restarted; see [the harness](../clusterproof-harness/engineering.md) |
| `test/durable/` | a host built from defaults syncs its WAL |

`make integration-test` runs them in the integration image and then repeats the
linearizability package and the e2e partition tests with the WAL fsync on
(`QUICRAFT_IT_WAL_SYNC=1`), which the harnesses otherwise skip.
`make ci-integration` runs the six packages on the host, without that second
pass. CI's `integration` job runs the same tests split into shards.

Both pass `-p 1`, and that is load-bearing. Each package stands up multi-node
QUIC clusters under `-race`; four at once starve the CPU enough that the
30-second snapshot catch-up waits expire. Every package is stable standalone.
Do not remove `-p 1` to shorten the job.

Because `-p 1` makes every package share one deadline, the timeout is large:
1800s, in the image and on the host. A smaller cap fails the suite with a
timeout panic and zero test failures, which reads as a product bug instead of a
budget.

### E2E in the devcontainer

`make integration-test-e2e` builds the `integration` stage of
`build/docker/devcontainer/Dockerfile` and runs `./test/integration/e2e/...`
under the hardened `integration` service of
`build/docker/devcontainer/compose.yaml`, as `make integration-test` does. The
e2e package builds its own clusters (`newTestCluster`: real `quicraft.Host`
instances over real QUIC with mTLS on loopback), so the container adds the
pinned toolchain, not topology. There is no node server binary; the only
`package main` in the tree that starts a replica is `test/upgrade/node`, which
the upgrade test builds.

The integration stage compiles `test/integration/` (`go vet -tags=integration`)
while the image builds, so a broken build fails the image instead of passing
with nothing tested. `test/buildgates/dockerfile_integration_test.go` pins that
shape.

### Network partition injection

`test/netfault` drops, delays, duplicates and reorders messages between live
replicas, behind the `quicraft_netfault` build tag.

A process kill (`stopNode`) cannot build the most dangerous configuration in
Raft: a live leader deposed by a quorum it can no longer reach. A killed node
holds no leadership belief and comes back with cold state. A suite with only
`stopNode` can pass with an election quorum of `n/2` instead of a strict
majority; the partition primitive catches that mutant.

| Primitive | Effect |
|---|---|
| `Isolate(replica)` / `Rejoin(replica)` | cuts one replica off in both directions without stopping it; it keeps its term, role and ticker |
| `Partition(groupA, groupB)` | blocks both directions across a cut; each side stays internally connected |
| `BlockLink(from, to)` / `HealLink(from, to)` | one directed edge, for asymmetric partitions |
| `SetSeed(seed)` / `Seed()` | sets the seed every link decision derives from and restarts the per-link sequences; log it to replay a schedule |
| `SetLinkFaults(from, to, LinkFaults{Loss, Duplicate, Delay, Jitter})` | seeded loss, duplication and delay on one directed edge; a non-zero `Jitter` reorders messages on that edge; the zero `LinkFaults` removes the plan |
| `Decide(shardID, from, to)` | the `Action` (drop, delay, duplicates) for the next message on an edge: a partition drop, else the edge's seeded plan; the transport calls it on every `Send` |
| `Injected()` | `Counters` of messages dropped, delayed and duplicated since the last `Heal` |
| `Heal()` | removes every fault, link plans, per-link sequences and the `Injected` counters; register it with `t.Cleanup`, because the state is process-global. `CutDropped`, `Holds` and the snapshot counts are kept for the life of the process, and a copy already held is still in flight until `Pending()` is 0 |
| `BlockedCount()` | number of installed faults, link plans included |

Drops apply on the sending side, which can express any directed cut, and they
are silent: connections stay up and no error surfaces, as on a real network.
A delayed message is enqueued from a timer after its deep copy, never by
blocking `Send`, and is discarded if the transport has stopped; a duplicate is
a second independent copy. `SendSnapshot` applies only partition drops.

Each link decision is a pure function of (seed, from, to, n), where n counts
the messages decided on that edge, so the same seed and the same per-edge send
sequence give the same decisions whatever the goroutine timing. The seed fixes
the fault schedule, not the timing: when a delayed message lands still depends
on the scheduler and the network.

Production cost is zero. `pkg/internal/transport/netfault_off.go` defines
`netFaultEnabled` as a false constant, so the compiler removes every
`if netFaultEnabled ...` site. `netfault_on.go`, itself behind the tag, is the
only production file that imports `test/netfault`.

Every cluster test that injects a fault asserts `netfault.BlockedCount()` before
it proceeds, so a fault that did not take effect fails loudly instead of
exercising a healthy cluster.

The cluster tests that `make ci-netfault` runs:

| Test | Package |
|---|---|
| `TestNetPartition_TwoOfFourCannotElect` | e2e |
| `TestNetPartition_DeposedLeaderStaysAliveAndCannotCommit` | e2e |
| `TestNetPartition_AsymmetricLeaderCannotBeHeard` | e2e |
| `TestElectionSafety_SpentTermCannotBeWonTwice` | e2e |
| `TestNetPartition_ProposeToLeader_ResolvesPastAnIsolatedIncumbent` | e2e |
| `TestNetPartition_ReadFromLeader_ResolvesPastAnIsolatedIncumbent` | host |
| `TestLeaderReady_SameLeaderReelectedAtHigherTerm` | host |

`make ci-netfault`, which is also CI's `netfault` job, runs the packages in
`NETFAULT_PKGS` whole: e2e, host and `pkg/internal/transport`, whose
`TestNetFault` cases cut snapshot streams. It then runs the `TestFaults_` checks
that start no cluster. The target fails if a package under `test/integration`
or `pkg/internal/transport` carries the `quicraft_netfault` tag and no netfault
target runs it.

`make ci-fault-linearizability` runs every `TestFaults_` case: partitions,
loss with delay and reordering, membership churn, snapshot recovery, leadership
transfer, and all of them at once, each under the Porcupine checker, plus the
harness checks that start no cluster. Replay a failure with
`QUICRAFT_FAULT_SEED=<logged seed>`.

`TestFaults_Partitions` runs once with ReadIndex reads and once with LeaseRead
on. Its plan runs each kind of cut (isolated leader, minority split, one
blocked link) once in a seeded order and draws only the fourth phase; every
cut outlasts the election timeout, so it outlasts any lease. From the moment
the leader is cut off, the case waits for a majority node to lead a later term,
writes a key through the majority and then reads it from the old leader for as
long as that one still reports that it leads, and once more after it steps
down. Every read is called after the write returned, so a stale answer fails
the checker, and a refused or timed-out read still counts. For each
read the case looks up what the old leader's lease check recorded for that
read's request key. A lease it still held fails the case, whatever value the read
returned, so a lease check forced to pass fails the LeaseRead run. A refused
lease is the evidence that the lease was tested. That the old leader still
reported that it led when the read was sent is not, because the read may never
have reached the check. With LeaseRead on, an isolated-leader phase repeats, up
to four runs of each, until the lease check has refused a probe read; a run in
which it never did is reported as skipped, and every run logs how often the
phase was repeated.

The tests in `partition_test.go`, `asymmetric_partition_test.go` and
`quorum_loss_test.go` use `stopNode`, so they do not cover the
deposed-live-leader case.

The injector's own tests in `test/netfault/netfault_test.go` are untagged and
run under `make test`.

### I/O fault injection

`test/errfs` wraps the filesystem the WAL and LogDB write through and fails
operations on demand: the Nth call, only a named operation, a bounded number of
times, or a short write that disturbs the delegate before returning an error.

Two tiers:

- 15 tests behind `quicraft_errfs` (`waldb_test.go`, 13; `durability_test.go`,
  2) drive the WAL and LogDB through injected failures: torn tails and repair,
  a failed fsync losing only unacknowledged data, sync failure, a state write
  failure and a clean reopen after it, a partial batch across shards, typed
  error wrappers through recovery, command payload integrity, `Stat` failure
  during replay, `OpenFile` and `MkdirAll` failure, compaction remove and
  readdir failure, `Reset` clearing state, and idempotent recovery.
- 10 untagged tests in `errfs_unit_test.go` and `harness_test.go` test the
  injector: the `injectAt` argument to `New` fires on exactly the Nth operation, `OnlyOps` restricts
  and rejects unknown operations, `Times` bounds the budget, a short write
  disturbs the delegate, and every non-injecting operation delegates. They run
  in `make test`, because an injector that silently stopped injecting would
  make the 15 tagged tests pass for the wrong reason.

`make errfs-waldb` runs the tagged suite with `-v`, which you want when one
fails: the test name is the only way to tell which injection point produced the
failure. `make ci-errfs` is the same without `-v`; CI runs it in the
`toolchain-suites` job and in the `errfs` gate of `release-gates.yml`. Both keep `-race`, because a torn
recovery path shows up as a race rather than a wrong answer.

### Fuzzing

Every package has a `make fuzz-<pkg>` target and the `quicraft_fuzz` tag:

| Package | Target | Surface |
|---|---|---|
| `pkg/proto` | `fuzz-proto` | Entry, Message, MessageBatch, State, Membership, ConfigChange, Snapshot, SnapshotChunk: round-trip and crash |
| `pkg/logdb/waldb` | `fuzz-waldb` | WAL record codec and recovery; the replayed record payloads, the COMPACTED and RETIRED files, the WAL format marker and the snapshot record's membership maps, each through its production decoder |
| `pkg/internal/transport` | `fuzz-transport` | frame headers, heartbeat detection, frames with payload, the message-frame receive path |
| `pkg/internal/transport/revocation` | `fuzz-revocation` | certificate revocation list parsing |
| `pkg/internal/session` | `fuzz-session` | session encoding boundaries |
| `pkg/seal` | `fuzz-seal` | AEAD encrypt and decrypt across epochs |
| `pkg/internal/raft` | `fuzz-raft` | adversarial step sequences, log recovery |
| `pkg/internal/engine` | `fuzz-engine` | snapshot metadata |
| `pkg/batch` | `fuzz-batch` | batch decoding |
| `pkg/crypto/shamir` | `fuzz-shamir` | secret sharing |
| `pkg/sm/kv` | `fuzz-kv` | KV command decoding, agreement between the two stores |
| `pkg/internal/rsm` | `fuzz-rsm` | client-session entries give the same results in any batch shape |
| `pkg` | `fuzz-host` | the host identity file and the snapshot artifact's header and trailer, each through its production decoder |

Every target has `f.Add` seeds. The committed corpus is under
`<pkg>/testdata/fuzz/<Target>/`. The nightly run and `fuzz.yml` upload the
inputs that failed as artifacts, and committing one makes it a permanent
regression test.

Three different things are called fuzzing here:

- `make fuzz-<pkg>` and `make fuzz-all` mutate each target for `FUZZ_TIME`
  (default 60s, or an execution count such as `20000x`), for local use.
  `go test -fuzz` accepts one package and one target per invocation, so each
  target lists its package's targets and runs them one at a time, stopping at
  the first failure. `ci-fuzz-mutation` uses the same helpers.
- `make ci-fuzz-seeds` runs `-run=Fuzz` without `-fuzz` over `./...`: each
  target once per seed and once per corpus file, deterministically. It walks
  `./...`, so a target in a new package cannot go unrun. CI runs it in the
  `fuzz-seeds` job, on the weekly schedule and by hand; it does not gate pull
  requests.
- `make ci-fuzz-mutation` is the release gate: a smoke check, not a search. Each
  target gets a fixed execution count (`-fuzztime=<N>x`), its calibrated
  budget divided by `FUZZ_MUT_DIVISOR` (6). A package
  without a calibrated budget fails the gate instead of running unbounded.

  The target covers the packages in `FUZZ_MUT_PKGS`; `release-gates.yml` runs it for
  every package in the table above, `pkg/internal/rsm` and `pkg` included.

The search stays off the pull-request path: a crash it finds depends on the RNG
schedule, and failing unrelated pull requests at random is how a gate stops
being trusted.

| Workflow | Starts | Targets | Budget per target |
|---|---|---|---|
| `consensus-nightly.yml` | daily | every raft, session and engine target, one at a time (`fuzz-one`) | 360s |
| `fuzz.yml` | by hand | the thirteen packages in the table above | a calibrated execution count, or the `execs` input |
| `batch.yml`, `fuzz` job | by hand, `jobs` set to `all` or `fuzz` | every target, over 8 shards | the `fuzztime` input, default 20m |

`fuzz.yml` and the release gate budget by execution count. With a duration
budget Go installs a deadline context, and its coordinator can report a bare
"context deadline exceeded" at shutdown that reads like a crash and is not one.
The two workflows that budget by duration report a target that failed on the
deadline with no failing input written separately, not as a finding.

### Linearizability

`test/integration/linearizability`, Porcupine-based. Clients issue
put/get operations against a KV state machine while faults are applied, and the
recorded history is checked for a valid sequential order.

Durations are for the default tick; they lengthen with the WAL fsync on.

| Test (`TestLinearizability_…`) | Nodes | Clients | Duration | Fault |
|---|---|---|---|---|
| `3Node_Normal` | 3 | 8 | 5s | none |
| `3Node_SingleKeyContention` | 3 | 8 | 5s | none, one key |
| `3Node_LeaseRead` | 3 | 8 | 5s | none, LeaseRead path |
| `3Node_SessionProposal` | 3 | 4 | 5s | none, at-most-once sessions; fails unless a duplicate under a reused series returned |
| `3Node_LeaderFailover` | 3 | 4 | 5s | leader stopped |
| `5Node_MinorityDown` | 5 | 8 | 8s | two followers stopped |
| `3Node_SnapshotDuringLoad` | 3 | 8 | 10s | snapshot under load; fails unless a snapshot save completed |
| `4Node_ElectionSafety` | 4 | 4 | 12s | leadership churn |
| `3Node_FollowerRestart` | 3 | 4 | 12s | follower restarted on its own WAL |
| `3Node_LeaderRestart` | 3 | 4 | 12s | leader restarted, rejoins as follower |
| `5Node_MultipleLeaderFailovers` | 5 | 4 | 15s | two leaders stopped in sequence |
| `5Node_MembershipAddRemove` | 5 | 4 | 15s | add then remove a node |
| `5Node_RollingRestart` | 5 | 4 | 20s | three followers restarted in turn, never two down; the leader is not restarted |
| `5Node_HighThroughput` | 5 | 16 | 30s | none |

The rest of the package: `TestRestartedReplicaResumesReplication`
(`catchup_probe_test.go`, a restarted replica starved by a full inflight
window); the soaks in `soak_chaos_test.go` (`TestSoak_ChaosUnderSustainedLoad`,
`TestSoak_RollingRestartUnderLoad`, `TestSoak_LeaderCloseDoesNotStallWrites`);
`TestSoak_RollingRestart_ReadYourWrites`; `kill_restart_test.go`, which kills a
child process with SIGKILL after acknowledgements, in mid-batch and during a
snapshot, and restarts it on the same data;
`TestRestart_ProposalKeysDoNotCollideAcrossIncarnations`, which pins that
proposal keys stay unique across restarts; the `TestFaults_` cases described
above; the history-pruning and partition-diagnosis tests behind the checker;
and the pin tests for the election budget and the WAL-sync mode.

A restarted or added node is waited for with `waitForCatchUp`, which needs
its applied index near the leader's, not only a running shard. The
leader/term guard keeps each term's leader for the whole test, so two
replicas leading one term fail it even when no single poll saw both. The
chaos soak picks its faults from sorted node indexes with its seed (the seed
replays the choices, not their timing) and, after the last heal, waits for
every replica to reach the same applied index and compares their state.

What makes the suite meaningful is the operation floor. An empty history, or
one with only writes or only reads, is trivially linearizable.
`checkLinearizability` fails unless the run recorded at least
`floorFor(numClients, active)` writes and as many reads: 30% of a measured
baseline of 5.4 completed writes per client-second. Chaos tests pass a reduced
`active` window, because elections and catch-up legitimately stall clients. At
30% the tightest test keeps a 3.3x margin, while a mutation that collapses
throughput lands one to three orders of magnitude below the floor. The checker
also fails on any client-observed protocol violation, independent of the
Porcupine verdict.

`TestLinearizability_4Node_ElectionSafety` exercises churn but does not prove
election safety. `TestElectionSafety_SpentTermCannotBeWonTwice`, under
`quicraft_netfault`, spends a term's votes on a candidate that cannot win and
asserts nothing else wins that term.

### Simulated cluster

`pkg/internal/raft/cluster_sim_test.go` (untagged, `make test-raft`) drives
three to seven real `Peer`s over an in-memory network from one seed: message
loss, duplication and reordering, partitions, crashes, torn persists, withheld
committed entries, membership changes and leadership transfer. It checks
election safety at every delivered message and tick, and log matching,
committed entries and state machine safety after every step. Each replica's
store is checked, up or down, against the highest commit index it ever
persisted, so a committed entry lost across a restart cannot hide behind a
lower recovered commit index.

A run has a seed and a gate mode: `gated` (the production stale configuration
gate), `prefix` (the startup watermark is resolved but never raised) and
`nogate` (no gate). A failure prints the seed, the mode, the step, the
invariant and its replay command:

```bash
go test ./pkg/internal/raft -run 'TestClusterSim_Replay$' -sim.seed=1376 -sim.mode=prefix
```

The known seeds also replay one at a time as subtests: `-run
'TestClusterSim_KnownSeeds/seed=1376$'` (gated), `-run
'TestClusterSim_KnownSeedsFailWithoutTheCampaignConfigFix/seed=1376$'` (prefix)
and `-run 'TestClusterSim_FindsTwoLeadersWithoutTheConfigGate/seed=1376$'`
(nogate). `TestClusterSim_RandomSchedules/seed=N` covers seeds 1 to 16 only;
the nightly run draws fresh seeds, numbered from its run ID, and stops after 30
minutes.

Gated, every known seed must commit entries and a membership change, and its
gate must meet a campaign whose log proves a config change committed above
the watermark `NewPeer` armed; a gate that refused every campaign fails there.
The earlier known seeds 1348, 2817, 3020, 3575 and 363 run there too; they no
longer break an invariant without the gate. A change of the schedule, in the
simulation or in what a `Peer` accepts, asks for a new choice of seeds.
The negative control is `prefix`, where every known seed must break an
invariant within 4000 steps:

| Seed | Failing step (prefix) | Invariant |
|---|---|---|
| 1376 | 2956 | election safety: replicas 1 and 3 both led term 8 |
| 4405 | 861 | election safety: replicas 4 and 3 both led term 4 |
| 5160 | 1172 | election safety: replicas 1 and 3 both led term 6 |
| 6990 | 1885 | election safety: replicas 3 and 1 both led term 6 |
| 8121 | 1333 | election safety: replicas 4 and 2 both led term 5 |
| 1021 | 785 | committed entries durable: leader 4 of term 3 lacks committed index 22 |
| 98 | 2579 | committed entries durable: leader 2 of term 8 lacks committed index 48 |
| 149 | 1873 | committed entries durable: leader 3 of term 8 lacks committed index 30 |
| 384 | 1015 | committed entries durable: leader 2 of term 5 lacks committed index 27 |
| 447 | 3432 | committed entries durable: leader 3 of term 8 lacks committed index 67 |
| 519 | 3231 | committed entries durable: leader 4 of term 7 lacks committed index 61 |

### Release candidate evidence

`make candidate-evidence` runs, in rounds until `EVIDENCE_SECONDS` have passed:
the linearizability suite under live faults (`make ci-fault-linearizability`),
fresh simulated cluster seeds, `make ci-netfault` and mutation fuzzing. The
first round always runs whole. `EVIDENCE_SEED` is the base of every seed and
`EVIDENCE_JOB` numbers the job, so parallel jobs need different values of both,
with the bases at least a million apart.
The logs and `job-<n>.json` go to `EVIDENCE_OUT`.

`candidate-evidence.yml` runs it for a candidate as 12 jobs of 5 hours, each on
seeds of its own. Start it by hand on the candidate's tag, which must contain
the workflow:

```sh
gh workflow run candidate-evidence.yml --ref vX.Y.Z-rc.N
```

It refuses any other ref. Each job uploads its result and logs, passed or
failed. The last job joins the results into the record, shows it in the run's
summary and uploads it as `<tag>.md`. The workflow commits nothing: a person
commits that file as `docs/testing/rc-evidence/<tag>.md`. "Re-run failed jobs"
may repeat a job that was lost without a result. Two results of one job fail
the record, and a run cannot be repeated as a whole: start a new one.

A run is evidence for one commit, so it refuses a tree with uncommitted
changes. It counts passes: a skipped suite, a fault case without a Porcupine
verdict, or zero operations fails the job, and so does a suite that hangs or a
fuzz target that ran for less than the time asked. The
two tests of the lease probe itself record no history and need no verdict. A
fault case may skip a round that could not test its property, but it must pass
in another round of the job.

`scripts/candidate-evidence.py record` joins the job files into
`docs/testing/rc-evidence/<tag>.md`. It writes a failing record when a job is
missing, doubled, unreadable, failed, ran another commit or shares a seed with
another job, and when the jobs add up to less than 60 machine-hours.

`make release` runs `scripts/check-rc-evidence.sh`. A stable version is refused
unless the newest `-rc.N` tag of that version has a passing record of at least
60 machine-hours for its own commit, and only `VERSION`, `CHANGELOG.md`,
`changelog.d/` and `docs/` changed since the tag. Pre-release versions need no
record.

#### The run with the `campaign-config-current` fix undone

The candidate run must fail when a known consensus fix is taken out. It was
checked once, on a commit made for the run and never merged, on top of
`1d9f7b6c5`. That commit changed one assignment in `NewPeer`
(`pkg/internal/raft/peer.go`): the campaign gate folds the configuration up to
the commit index the replica recovered at its start and no further, which is
what the simulation's `prefix` mode does:

```go
armed := r.log.committed
r.resolveStaleConfig = func() bool { // was: p.resolveStaleStartupConfig
	if p.configFoldedThrough >= armed {
		return true
	}
	complete, err := p.advanceConfigFold(armed, nil)
	return err == nil && complete
}
```

```bash
make candidate-evidence EVIDENCE_SECONDS=1 EVIDENCE_SEED=1376
```

The first round ran whole, in 31 minutes, and the job failed in the simulated
cluster, twice:

- **The fixed seeds.** `TestClusterSim_KnownSeeds` failed on the 11 seeds of the
  table above, each at the step and on the invariant given there. The five
  earlier known seeds and `TestClusterSim_RandomSchedules` passed.
- **The job's own seed.** `TestClusterSim_Replay` failed on seed 1376.

The log names the seed, the invariant that broke and the replay command. The
mode is `gated` because the production gate itself was changed:

```text
seed=1376 mode=gated step=2956: invariant violated: election safety: replicas 1 and 3 both led term 8
    replay: go test ./pkg/internal/raft -run 'TestClusterSim_Replay$' -sim.seed=1376 -sim.mode=gated
```

`job-1.json` has `"result": "fail"` and names the replay of each failure. The
entry of the fixed seeds replays them all; their log names each seed:

```json
{
  "suite": "simulated cluster, fixed seeds (exit 1)",
  "replay": "go test ./pkg/internal/raft/ -run '^TestClusterSim_'"
},
{
  "suite": "simulated cluster (exit 1)",
  "replay": "go test ./pkg/internal/raft/ -run '^TestClusterSim_Replay$' -sim.seed=1376"
}
```

On `1d9f7b6c5` itself, with the fix in place, both replay commands pass.

Only the simulated cluster saw the defect. The live-fault suites and the fuzz
targets reported no violation. The job listed a third failure that is not
evidence of the defect: `TestFaults_Partitions/LeaseRead` was skipped in its
only round, which fails a job of one round. It passed when
`make ci-fault-linearizability` was repeated on the same commit with the same
seed.

## Shared test packages

| Directory | What it is |
|---|---|
| `integration/` | the raft, host, e2e and linearizability suites |
| `clusterproof/` | the process-crash harness: replicas in their own processes, killed with SIGKILL |
| `durable/` | the test that a host built from defaults syncs its WAL |
| `upgrade/` | the rolling-upgrade test, its node program, and the script that picks the previous candidate |
| `errfs/` | the I/O fault-injecting filesystem and its suites |
| `netfault/` | the live-replica partition injector |
| `netport/` | reserves loopback UDP ports for hosts that do not exist yet, without the bind-close-rebind race of `127.0.0.1:0` |
| `testpki/` | one CA per cluster and one keypair per host, so every host has a distinct node identity |
| `electionbudget/` | the election wait budgets (`Round`, `LeaderElection`, `Failover`) every suite derives from its own `ElectionRTT` and `RTTMillisecond` |
| `proposer/` | submits proposals and linearizable reads to whichever replica leads at the moment of the call |
| `membership/` | applies membership changes through the current leader and treats the retry of an already committed change as success |
| `lockedmem/` | reads the kernel's view of this process's mappings (Linux), so tests can assert a page is locked or read-only |
| `buildgates/` | untagged tests for the parts of the build that are not Go: action SHA pins and analyser version pins, CI gate wiring, the integration Dockerfile, module downloads and their credentials, FIPS and fuzz budgets, release inputs and the tag guard, export-ignored private workflows, the remote staging guard; and two rules over the integration trees: route through the leader, never reserve port 0 |
| `releasability/` | the public-releasability gate; see [public-releasability.md](../release/public-releasability.md) |
| `performance/` | the cross-system benchmark framework (separate modules) |

Each suite keeps a small pin test (`TestBudgetsDescribeTheClusterTheyBudgetFor`)
asserting that its own config builders set the `ElectionRTT` the budgets were
derived from.

`pkg/internal/engine` has its own, unrelated `newTestCluster` for in-process
engine tests.

## Gates shaped by past failures

### The coverage gate fails closed

`COVER_MIN` is 91, from `COVERAGE_THRESHOLD`. Every `coverage-*` target and
`make coverage` (`./...`) fail below it, and `make coverage` also applies it to
every package under `pkg/` from the same profile.

CI's `unit` job runs `make coverage-shard` and its `coverage` job runs
`make coverage-merge`, the two halves of `make coverage`, with
`COVERAGE_THRESHOLD=90`. The one point of tolerance is the workflow's, not the
Makefile's: a single package's flaky test contributes no coverage when it
fails, and must not fail the gate twice. `release-gates.yml` holds the total to 91.

The gate fails on a missing or empty profile and on any value that is not a
number before it compares, because a comparison with an empty value can pass
exactly when there is no data. It reads the total with `awk '/^total:/'`,
because `grep total` also matches functions whose names contain "total".

`-coverpkg=./...` is not passed. An untested package is already in the
denominator at 0%; `-coverpkg` only adds credit for statements covered by
another package's tests. Against
an unchanged floor that loosens the gate, so adopting it is a threshold
decision, not a wiring fix.

### The mutation-marker guard

`make no-mutants` runs early in `make ci`. It greps `pkg/`, `test/` and
`contrib/` for `if false {`, `MUTANT` and `MUTATION` outside `_test.go` files
and fails on any hit.

Mutation testing is how a fix is verified here, and it edits production code. A
mutation that is never restored is invisible, because a disabled guard makes
tests pass. Test files are excluded: `if false` is legitimate there, and a
mutation in a test cannot weaken production behaviour.

### The nested-module gate

`make ci-modules` runs `go build` and `go vet` in every directory holding a
`go.mod`, and `go test` in the nested ones, skipping `tools/` and the
directories the go tool ignores (names starting with `.` or `_`, and
`testdata`), and collecting failures instead of stopping at the first, so one broken
module cannot hide a second.

`GOWORK=off` is exported at the bottom of the Makefile and set in the workflow
env. Inside a workspace, nested modules resolve the root through the workspace
instead of their own `require`/`replace` directives, and the `go` directive
mismatch this gate exists to catch does not reproduce.

It fails if it finds fewer than `MODULE_FLOOR` (6) modules, so a discovery that
returns nothing cannot read as clean. Lower the floor in the same commit that
removes a module on purpose. The floor checks only the count: `TestDependabotCoversEveryModule` and
`TestDepsCheckCoversEveryModule` (test/buildgates) hold the gomod entries of
`.github/dependabot.yml` and the Makefile's `DEPS_CHECK_MODULES` to every
directory in the tree holding a `go.mod`, `tools/` included and `testdata/`
left out, in both directions.

CI runs it in the `toolchain-suites` job.

The same discovery (`MODULE_DIRS` in the Makefile) drives two more gates.
`make lint` and the CI lint step run golangci-lint in every module with the
root's `.golangci.yml` and `-tags=benchmark`, which brings in the harness entry
points under `test/performance` (without it their helpers read as unused).
`make ci-cross` and the CI `cross-arch` job build and vet every module for
linux/arm64, linux/386, windows/amd64, darwin/arm64 and freebsd/amd64, so a
Unix-only syscall or a build constraint that leaves a symbol undefined on one
OS fails before merge.

## Running heavyweight suites off-box

`make remote-<target>` rsyncs the working tree to `REMOTE_HOST` (required, no
default; optional `REMOTE_USER` and `REMOTE_WORKDIR`, default
`~/ci/go-quicraft`) and runs `make <target>` there, streaming output back. It is
a pattern rule, so no target needs enrolling, but one that reads git
fails there; see [the overview](overview.md#running-heavyweight-suites-off-box).

Every target runs under `-race`, and the integration suites stand up multi-node
QUIC clusters. On a busy workstation that contention expires the 30-second
catch-up waits, and the failures read as Raft defects. Point `REMOTE_HOST` at
the machine CI runs on, so a local failure and a CI failure mean the same thing.

The sync uses `--delete`, so a file removed locally cannot linger remotely and
turn a broken build green. `.git` is excluded: the target ships the working
tree including uncommitted edits, so a target that reads git does not work on
the remote. Among the common testing targets, these fail:
`check-tool-versions` (and so `ci` and `ci-full`); `test`, `coverage` and
`coverage-shard`, which run `test/releasability`; `bench-compare` and
`bench-baseline`, which resolve revisions; `test-upgrade`; `integration-test-sbom`; and every target that names the
integration image (the container `integration-test` targets, `docker-build`,
`docker-build-it`, `docker-clean`, `docker-integration-down`, `it-image`,
`trivy-image`), whose tag hashes the files `git ls-files` lists. `api-check`
passes there without comparing anything, because it finds no release tag.
The build output under `build/` stays behind, but `build/docker`, which the
image targets build from, ships.

`make remote-tools` installs govulncheck, gosec, golangci-lint (pinned to
`GOLANGCI_VERSION`) and trivy on the remote host, and seeds `known_hosts` for
github.com and, when `FORGE_SSH_HOST` (with `FORGE_SSH_PORT`) names one, a
private module forge. The three analysers are always reinstalled at their pinned
versions: one of the wrong version gates on a different rule set from CI while
looking like it passed. trivy is installed only when the host has none, so check
its version there yourself. The target fails when an install fails or when any
of the tools is still missing from the remote `PATH` at the end.

## Benchmarking

`make bench-<pkg>` covers proto, raft, waldb, engine, registry, seal,
transport, quicraft, server, writemode, batch and crypto. They are single
unreplicated runs and cannot detect a regression. `make bench-compare` is the
gate: it interleaves baseline and current binaries across many rounds at a fixed
iteration count and compares the distributions with benchstat. See
[Benchmark regression testing](benchmarking.md).

## Cross-references

- [Testing overview](overview.md): commands, patterns, target reference
- [Benchmark regression testing](benchmarking.md): the `bench-compare` method
- [Contributing](../../CONTRIBUTING.md): what a change is expected to bring
- [Raft consensus engineering](../raft-consensus/engineering.md): the invariants the suites check
- [Log storage engineering](../log-storage/engineering.md): the WAL internals errfs drives
- [QUIC transport engineering](../quic-transport/engineering.md): where the netfault hook sits
