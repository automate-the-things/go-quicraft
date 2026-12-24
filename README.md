<img src="assets/logo.svg" width="600">

[![Go](https://img.shields.io/badge/Go-1.27.5-blue.svg)](https://go.dev/)
[![License](https://img.shields.io/badge/License-Apache%202.0-green.svg)](LICENSE)
[![Version](https://img.shields.io/badge/Version-1.0.0--rc.2-orange.svg)](VERSION)

QuicRaft is a multi-group Raft consensus library for Go. One process hosts
many independent Raft groups (shards), replicas talk to each other over QUIC
with mandatory mutual TLS, and the log and snapshots can be encrypted at rest.

It started as a rewrite of [Dragonboat](https://github.com/lni/dragonboat), and
the host-and-shards model will look familiar if you know it. The main
differences:

- **QUIC instead of TCP.** All inter-node traffic, including snapshot
  streaming, runs over [quic-go](https://github.com/quic-go/quic-go), with
  multiplexed streams and TLS 1.3 built into the protocol. There is no TCP
  fallback. 0-RTT is not used: the dialer never sends early data, and frames
  that arrive as early data are refused because they are replayable.
- **Identity-bound membership.** Each member is authorized by its node
  identity, a hash of its certificate's public key, not by its address.
- **At-rest encryption.** WAL entries and snapshots are sealed by a barrier
  with per-epoch keys and key rotation. Running without it is an explicit
  choice (`WithoutEncryption`), never a default.
- **Its own storage and wire format.** A 16-shard write-ahead log with no
  embedded database, and a fixed-layout binary wire format (no protobuf).

The protocol follows the [extended Raft paper](docs/references/raft.pdf) and
[Diego Ongaro's PhD thesis](docs/references/OngaroPhD.pdf): leader election
with PreVote and CheckQuorum, log replication, membership changes, snapshots,
ReadIndex and lease-based reads, leadership transfer, observers, witnesses, and
client sessions for at-most-once proposals.

## Status

The current version is **1.0.0-rc.2**, a release candidate. QuicRaft has not had a
1.0 release, so:

- **API.** The public API may still change between minor versions.
- **Data directories.** Directories written by 1.0.0-rc.1 or earlier, or by
  any alpha, are not carried over: wipe them. From 1.0.0-rc.2 a layout change
  bumps that format's version, and each release opens directories written by
  the release right before it. Upgrade one release at a time.
- **Wire.** Since 1.0.0-rc.1 a layout change bumps the wire version, and a node
  accepts the current version and the one before it. A rolling upgrade, one
  node at a time, is supported from 1.0.0-rc.2 to the next release. Going from
  rc.1 to rc.2 means stopping and wiping the whole cluster.

Read [the upgrade path](docs/compatibility/user.md#upgrade-path) and
[CHANGELOG.md](CHANGELOG.md) before upgrading.

## Install

QuicRaft needs Go 1.27.5 or later. In your own module, name the version:

```sh
go get github.com/jeremyhahn/go-quicraft/pkg@v1.0.0-rc.2
```

Without a version, or with `@latest`, Go skips pre-releases and picks an older
0.x release with a different API and format. Do not pick the highest tag either: the
`v1.0.N-alpha` tags are automatic builds of `main` and sort above the release
candidates.

The public API is under `github.com/jeremyhahn/go-quicraft/pkg` (imported as
`quicraft` below).

## Quick start

This runs a single-node shard with the bundled in-memory key-value state
machine. One node has no peers, so it needs no certificates.

Create a module:

```sh
mkdir hello && cd hello
go mod init example.com/hello
go get github.com/jeremyhahn/go-quicraft/pkg@v1.0.0-rc.2
```

Save this as `main.go`:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/config"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"
)

func main() {
	leaderCh := make(chan struct{}, 1)

	hostCfg := config.HostConfig{
		WALDir:        "data/wal", // NewHost creates both directories
		NodeHostDir:   "data/host",
		RaftAddress:   "localhost:63100",
		ListenAddress: "0.0.0.0:63100",
		DeploymentID:  1,
		EventListener: &config.EventListener{
			// The shard has a leader that can serve reads and writes.
			OnLeaderReady: func(info config.LeaderInfo) {
				select {
				case leaderCh <- struct{}{}:
				default:
				}
			},
		},
	}

	// A single node needs no transport. WithoutEncryption declares that the
	// log and snapshots are stored in plaintext; NewHost refuses a host that
	// neither configures a barrier nor says this.
	host, err := quicraft.NewHost(hostCfg, quicraft.WithoutTransport(), quicraft.WithoutEncryption())
	if err != nil {
		log.Fatal(err)
	}
	defer host.Close()

	members := map[uint64]string{1: "localhost:63100"}
	shardCfg := config.Config{ShardID: 1, ReplicaID: 1}
	if err := host.StartShard(members, false, kv.NewMemoryCreateFunc(), shardCfg); err != nil {
		log.Fatal(err)
	}
	<-leaderCh

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cmd, err := kv.EncodePut([]byte("hello"), []byte("world"))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := host.SyncPropose(ctx, 1, cmd); err != nil {
		log.Fatal(err)
	}

	val, err := host.SyncRead(ctx, 1, []byte("hello")) // linearizable read
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("hello = %s\n", val.([]byte))
}
```

Run it:

```sh
go run .
```

Log lines go to standard error. After a few seconds the program prints this
line to standard output and exits:

```text
hello = world
```

The wait is the first election: `HostConfig.RTTMillisecond` defaults to 200 ms, a
WAN-sized value, and the election timeout is a multiple of it. Set it to 1–5 on
a LAN. The write-ahead log stays in `data/`; delete that directory to start
over.

### Going multi-node

A cluster needs the QUIC transport, and the transport always needs mutual TLS.
Three nodes, `node1.example.com` to `node3.example.com`, take these steps. Use
your own host names, and open UDP port 63100 between the nodes.

**1. Create one CA and one certificate per node.** Each certificate must cover
its own node's `RaftAddress` host and no other node's: wildcard and shared
certificates are refused. For a test cluster, OpenSSL is enough:

```sh
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -key ca.key -sha256 -days 365 -subj "/CN=raft-ca" -out ca.crt

for n in node1 node2 node3; do
  openssl ecparam -name prime256v1 -genkey -noout -out $n.key
  openssl req -new -key $n.key -subj "/CN=$n.example.com" -out $n.csr
  printf 'subjectAltName=DNS:%s.example.com\nkeyUsage=digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n' $n > $n.ext
  openssl x509 -req -in $n.csr -CA ca.crt -CAkey ca.key -CAcreateserial \
    -sha256 -days 365 -extfile $n.ext -out $n.crt
done
```

Copy `ca.crt` and the node's own `.crt` and `.key` to each node. Keep `ca.key`
off the nodes.

**2. Collect the node identities.** An identity is a hash of the certificate's
public key. `host.NodeIdentity()` reports it on a running host, and this prints
the same value from the certificate:

```sh
for n in node1 node2 node3; do
  echo "$n spki:$(openssl x509 -in $n.crt -noout -pubkey |
    openssl pkey -pubin -outform DER | openssl dgst -sha256 -r | cut -d' ' -f1)"
done
```

**3. Start the shard on every node.** In the quick start program, import
`os` and replace everything from `NewHost` to `StartShard` with this. It is node
1's version:

```go
caPEM, err := os.ReadFile("ca.crt")
if err != nil {
	log.Fatal(err)
}
certPEM, err := os.ReadFile("node1.crt")
if err != nil {
	log.Fatal(err)
}
keyPEM, err := os.ReadFile("node1.key")
if err != nil {
	log.Fatal(err)
}

hostCfg.RaftAddress = "node1.example.com:63100"
hostCfg.TransportConfig = config.TransportConfig{
	MTLSConfig: &config.MTLSConfig{CACert: caPEM, Cert: certPEM, Key: keyPEM},
}
host, err := quicraft.NewHost(hostCfg, quicraft.WithoutEncryption())
if err != nil {
	log.Fatal(err)
}
defer host.Close()

members := map[uint64]string{
	1: "node1.example.com:63100",
	2: "node2.example.com:63100",
	3: "node3.example.com:63100",
}
shardCfg := config.Config{
	ShardID:   1,
	ReplicaID: 1, // 2 on node2, 3 on node3
	MemberIdentities: map[uint64]string{
		1: "spki:…", // the three values from step 2
		2: "spki:…",
		3: "spki:…",
	},
}
if err := host.StartShard(members, false, kv.NewMemoryCreateFunc(), shardCfg); err != nil {
	log.Fatal(err)
}
```

Only `RaftAddress`, the certificate files and `ReplicaID` differ between nodes. Give
every founder the same `members` and `MemberIdentities`; founders that disagree
can never reconcile.

**4. Wait for a leader.** Two of the three nodes must be running.
`OnLeaderReady` fires then, and `host.ShardReadReady(1)` reports `ready`.
Keep each process running until it is told to stop: import `os/signal` and
`syscall`, and end `main` with a signal wait.

```go
sig, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
<-sig.Done()
```

`main` then returns and the deferred `host.Close()` runs.

A host with a transport refuses to start a shard that lacks an identity for any
member. Members added later go through `RequestAddNodeWithIdentity`. For the
directory layout and the configuration reference, see
[docs/multi-group-host/user.md](docs/multi-group-host/user.md); for certificate
rules, see
[docs/quic-transport/user.md](docs/quic-transport/user.md#task-issue-certificates-that-will-work).

QuicRaft starts shards from an explicit member map and does no peer discovery
of its own. Discovery and bootstrap orchestration belong to the application
that embeds it; in this project's own stack that is
[go-qrdb](https://github.com/jeremyhahn/go-qrdb).

## The API at a glance

| Task | Methods | Docs |
|---|---|---|
| Write, wait for apply | `SyncPropose` | [multi-group-host](docs/multi-group-host/user.md) |
| Write, asynchronous | `Propose`, then `RequestState.ResultC()`; with `HostConfig.NotifyCommit`, also `CommittedC()` / `ApplyResultC()` | [write-batching](docs/write-batching/user.md) |
| Batch many writes into one entry | `batch.NewAggregator` (at-least-once; no deduplication) | [write-batching](docs/write-batching/user.md) |
| At-most-once writes | `NewSession`, `SyncProposeWithSession`, `CloseSession` | [client-sessions](docs/client-sessions/user.md) |
| Linearizable read | `SyncRead` (ReadIndex; lease-based when `Config.LeaseRead` is set) | [multi-group-host](docs/multi-group-host/user.md) |
| Local reads | `StaleRead`, `QueryLocalNode`; `SyncReadBuf` / `StaleReadBuf` for pooled buffers | [multi-group-host](docs/multi-group-host/user.md) |
| Membership | `RequestAddNodeWithIdentity`, `RequestAddObserverWithIdentity`, `RequestAddWitnessWithIdentity`, `RequestRemoveNode` | [membership-changes](docs/membership-changes/user.md) |
| Snapshots | `RequestSnapshot`, `ExportSnapshot`, `ImportSnapshot` | [snapshots](docs/snapshots/user.md) |
| Your state machine | `sm.StateMachine`, `sm.ConcurrentStateMachine`, `sm.DiskStateMachine` | [state-machines](docs/state-machines/user.md) |
| Encryption at rest | `seal.NewBarrier`, `quicraft.WithBarrier` | [seal-barrier](docs/seal-barrier/user.md) |

## Durability

With the default `HostConfig` and the default write mode (`writemode.Sync`), a
write is acknowledged only after a quorum of voting members has fsynced it to
the WAL. Every setting that acknowledges earlier is opt-in and named:
`HostConfig.NoSyncWAL` (refused outside a `go test` binary),
`HostConfig.NotifyCommit` (`CommittedC()` fires on local WAL persistence) and
`writemode.WALDurable`, and two store options: `WithMemoryLogDB()` (the
Raft log is kept in memory only) and `WithLogDB(l)` (the store's own guarantee replaces the WAL's).
Witnesses vote in the commit quorum but store no log payload, so with a
witness in the shard a commit can rest on the leader's copy of the payload
alone. Tests in `pkg`, `pkg/config` and `pkg/writemode` fail if a
default weakens durability or a new setting is left unclassified.
[docs/durable-by-default/README.md](docs/durable-by-default/README.md) lists
what each setting gives up.

## Encryption at rest

Pass `quicraft.WithBarrier(barrier)` to `NewHost` and the WAL and snapshots are
encrypted with an AEAD: AES-256-GCM by default, or ChaCha20-Poly1305 on a
CPU without hardware AES. `BarrierConfig.Algorithm` also takes AES-128-GCM,
AES-192-GCM and XChaCha20-Poly1305; a `-tags fips` build compiles in only the
AES-GCM family. The barrier holds a random
root key, derives a data key per epoch, and supports rotation and purging of
old epochs. The root key is sealed by a `SealingStrategy`. This module ships
the passphrase strategy (`seal.NewSoftwareStrategy`, Argon2id, or PBKDF2 under
FIPS) and `StrategyNone`. Hardware and cloud KMS strategies plug into the same
interface from outside this module.

Two settings matter in every real deployment:

- Set `BarrierConfig.StatePersister`. The barrier stores nothing itself.
  Without a persister it cannot rotate (`ErrNoStatePersister`), and after a
  restart it can decrypt but refuses to encrypt.
- Pin `BarrierConfig.Algorithm` for any data that may move between machines.
  The automatic choice depends on the local CPU, and the algorithm is part of
  the key derivation.

[docs/seal-barrier/user.md](docs/seal-barrier/user.md) has complete
initialize, unseal, rotate and purge examples. FIPS 140-3 builds are covered in
[docs/quic-transport/user.md](docs/quic-transport/user.md#task-choose-a-fips-mode).

## Documentation

[docs/README.md](docs/README.md) is the index, and
[docs/SPEC.md](docs/SPEC.md) lists every feature and its status. Each feature has
its own folder. Its documents are drawn from `architecture.md`,
`engineering.md`, `cli.md`, `api.md` and `user.md`; one with nothing to say is
not written. Good places to start:

- [docs/multi-group-host/architecture.md](docs/multi-group-host/architecture.md):
  the system overview and the `Host`
- [docs/state-machines/user.md](docs/state-machines/user.md): writing a state
  machine
- [docs/multi-group-host/user.md](docs/multi-group-host/user.md): deploying and
  configuring
- [docs/compatibility/](docs/compatibility/architecture.md): format
  versioning and upgrades

## Performance

[test/performance/](test/performance/README.md) compares QuicRaft with
etcd-io/raft, Dragonboat and OpenRaft on single-node, 3-node and 5-node
configurations. Each result set is tied to the machine that measured it. The
most recent full run is the
[`bench-01` profile](test/performance/profiles/bench-01/), a dual-socket
Xeon Gold 6258R server, which measured QuicRaft 0.17.0 with every engine on one common
configuration (same timing, keys, warmup, durability and TLS; Dragonboat on its
Tan LogDB). QuicRaft led Dragonboat in 12 of 18 head-to-head scenarios,
etcd-io/raft in 10 of 16 and OpenRaft in 10 of 14. Dragonboat was ahead on
concurrent writes, multi-node linearizable reads and the single-node election; etcd-io/raft
on elections (all four within 5%, effectively even) and single-node in-memory
writes; and OpenRaft on single-node in-memory writes and 5-node sequential
proposals.
Treat these as one machine's numbers, and read the
[fairness rules](test/performance/README.md#fairness),
which list where an engine could not match the common configuration, before
drawing a conclusion from any row.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md). The short version:

```sh
make test      # unit tests, race detector on
make ci        # format, vet, lint, security scans, build, unit tests
make ci-full   # ci plus nested modules, cross builds, integration, fault injection, fuzz and FIPS
make test-clusterproof  # three replica processes, SIGKILLed at random; no acknowledged write lost
```

`make test-clusterproof` is the crash harness of
[docs/clusterproof-harness/](docs/clusterproof-harness/engineering.md): a failure
prints the seed and the `CLUSTERPROOF_ARGS` line that reruns it.

Report security issues privately as described in [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE)
