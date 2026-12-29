# clusterproof-harness

> **Status: REFERENCE** · Scope: the process-crash proof harness and its CI step · Last verified: 2026-12-23
>
> Requirements: rows `clusterproof-harness` and `clusterproof-ci` in [SPEC.md](../SPEC.md).

`test/clusterproof` proves, under process crashes, the guarantee an embedder
relies on: a write the cluster acknowledged is never lost, and a
linearizable read sees it.

## Run it

```sh
make test-clusterproof
make test-clusterproof CLUSTERPROOF_TIMEOUT=1500s CLUSTERPROOF_ARGS='-clusterproof.cycles=50 -clusterproof.seed=7'
```

You need Go and a C compiler (the race detector uses cgo); no container and no
network beyond loopback. The target runs
`go test -race -count=1 -v -tags=integration -timeout=600s ./test/clusterproof/...`.
`CLUSTERPROOF_TIMEOUT` sets the timeout, and a long `-clusterproof.cycles` run
needs a longer one. The default run (10 cycles) takes about a minute. The
consensus nightly (`.github/workflows/consensus-nightly.yml`) runs 50 cycles
with a timeout of 1500s, on a seed derived from the run.

| Flag | Default | Meaning |
|---|---|---|
| `-clusterproof.cycles` | 10 | SIGKILL-restart cycles; every fourth kills all three replicas |
| `-clusterproof.seed` | 0 (clock) | seed of the kill schedule and of the clients |
| `-clusterproof.writers` | 4 | concurrent writers |
| `-clusterproof.readers` | 2 | concurrent linearizable readers |
| `-clusterproof.rtt-ms` | 20 | `HostConfig.RTTMillisecond` (election timeout is 50 RTTs) |
| `-clusterproof.ack-before-commit` | false | negative check, see below |

A failure names the lost writes or the stale read, prints the tail of each
replica's log, and prints the `make test-clusterproof` command that reruns
the same kill schedule with the run's `CLUSTERPROOF_TIMEOUT` and its
`CLUSTERPROOF_ARGS` (the seed fixes which replica dies and for how long; timing still
varies between runs).

## What it does

1. Three replica processes. Each is the test binary re-executed as
   `TestClusterproof_Node`: one `Host` with mutual TLS and the WAL fsync on
   (`NoSyncWAL` false), a three-voter shard of a last-write-wins KV state
   machine (snapshot every 500 entries), and a loopback HTTP server the
   parent drives: `POST /put` commits a write through that replica (a
   follower forwards to the leader), `GET /get` and `GET /all` are
   linearizable `SyncRead`s, and `GET /snap` reports the index of the
   replica's last saved snapshot, of its last LogDB compaction
   (`OnLogDBCompacted`; `OnLogCompacted` alone, which fires when only the
   in-memory log reader advanced, does not count), and of the snapshot its
   state machine last recovered from. The parent keeps each replica
   process's exit status: an exit other than by a SIGKILL the parent sent
   fails the run, whenever the parent sees it, after the final `GET /all`
   included.
2. Writers put unique keys to random replicas, the dead one included. A
   write counts as acknowledged only after the replica answered it
   committed and the writer appended it to the ack log and fsynced the log.
   The state machine answers each put with an FNV-1a hash of its key and
   value, and the replica checks that hash against the put it proposed: a
   result delivered to another proposal is not answered at all but ends the
   replica process, which fails the run. The
   state machine also requires every entry's index to be above the last one
   it applied or restored from a snapshot; an entry applied twice or out of
   order ends the replica process, which fails the run.
3. Readers pick an acknowledged write and read it through a random replica;
   a read that answers must return the acknowledged value.
4. Each cycle picks a random replica and, through `GET /snap`, waits up
   to 2 min until it has saved a snapshot and compacted its log. It then
   SIGKILLs that replica and keeps it down for 300 ms to 1.5 s while the
   clients continue, and beyond that until at least one write and, with
   readers on, one read that were called after the kill have been answered
   by the other replicas; if that takes more than 60 s, the run fails. It
   then restarts the replica on the same WAL and NodeHost directories,
   and waits until it serves a linearizable read and `GET /snap` reports a
   recovery from a snapshot with a non-zero index; either wait timing out
   fails the run. The cycle log line prints the indices and the writes and
   reads answered while the replica was down. Every fourth cycle instead
   waits until all three replicas have saved a snapshot and compacted their
   logs, SIGKILLs all three at once, keeps them down for the cycle's time,
   restarts them and allows 60 s, counted from the first restart, for the
   whole recovery: every replica must serve a linearizable read and report a
   recovery from a snapshot, and the cluster must acknowledge a write called
   after the restart. If any of these is missing, the run fails and the error
   names it. The checker then reads the ack log back from disk and, after that, reads each
   replica's state through `GET /all`. That read is linearizable, so an
   answer that lacks an acknowledged write or holds another value for it
   is a stale read and fails at once; only an unavailable read (transport
   error, no leader) is retried, for up to 60 s, and every retried answer
   is checked the same way before it is kept.
5. At the end the clients stop, every acknowledged write must be on every
   replica, and the three replicas' states must be identical. With readers
   on, at least one linearizable read must have matched; with
   `-clusterproof.readers=0` that count is not checked.

## In CI

`./test/clusterproof` is an integration package: `make integration-test`,
`make ci-integration` and CI's integration shards (`make
it-shard-packages`) run it beside `test/integration`, with the default
flags. `TestClusterproof_CheckerReadersZero` runs the harness as a child
with `-clusterproof.readers=0`, twice: the baseline must pass, and
`-clusterproof.ack-before-commit` must fail on missing acknowledgements.

CI also runs `make test-clusterproof` in the toolchain image, as a step of the
`toolchain-suites` job ("Toolchain suites [errfs, modules, cluster
proof, toolchain image]"). The step runs in the merge queue, on the weekly
schedule, on a manual run on `main` or `ci/deps-bump`, and on a push to main,
unless the push is docs-only or its commit already has a green merge queue run. On a pull request
that is not a draft it runs with the `ci:full` label, or when a changed file
matches `CLUSTERPROOF_PATTERN` in `ci.yml`: `pkg/internal/raft/`,
`pkg/logdb/`, `pkg/internal/transport/`, `pkg/proto/`, `pkg/wireswitch*`,
`test/clusterproof/` or `test/upgrade/`. CI Gate requires the job; it accepts a
skip only on a docs-only change, on a push whose commit already has a green
merge queue run, or when no changed file selects the job. A failed run uploads the harness log, with its seed and reproduce line, as
the `clusterproof-log` artifact.

Every release runs the harness too: the process-crash gate of
`release-gates.yml`, which `release.yml` and `release-on-push.yml` call, runs
`make test-clusterproof` on the commit being released.
`make integration-test-clusterproof-ci` runs the `test/buildgates` tests that
pin this wiring, then the harness.

## Negative check

`-clusterproof.ack-before-commit` makes the writers record a write as
acknowledged before the cluster has committed (and so fsynced) it. Writes
sent to a killed replica are then recorded but never stored, and the
harness must fail: with readers on, a reader catches an acknowledged key
that is absent; with `-clusterproof.readers=0`, the cycle checker reports
the lost writes. The readers=0 case runs on every CI integration run
(`TestClusterproof_CheckerReadersZero`).
