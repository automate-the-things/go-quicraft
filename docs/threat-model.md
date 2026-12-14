# go-quicraft threat model

go-quicraft is a multi-group Raft consensus library that runs over QUIC. An application embeds it to replicate a state machine across a cluster of nodes. go-qrdb is the main embedder.

This threat model is built from the product design. It covers the library as an operator deploys it inside an embedding application. A control marked **planned** is part of the design; do not rely on it until the release notes for your version say it is available.

## Security properties the product provides

- **Authenticated, encrypted replication.** Every node-to-node connection uses QUIC with TLS 1.3 and mutual certificate authentication. Log entries, votes, snapshots and membership changes never cross the network in the clear.
- **Barrier and sealing at rest.** The write-ahead log and the log store are encrypted with AES-GCM under a `Barrier` supplied by the embedder. The epoch-based barrier rotates its keys by epoch.
- **Guarded key memory.** Epoch keys are held in locked, guarded memory, not in ordinary heap memory.
- **FIPS-approved key exchange.** When FIPS mode is active, nodes offer only P-256 and P-384 key exchange.
- **Crash-consistent replicated log.** Committed entries survive the loss of any minority of nodes, under standard Raft safety.
- **Secret-sharing primitives.** The library provides GF(256) Shamir `Split` and `Combine`, a share splitter and a share accumulator. Embedders build their unseal ceremonies on these.

## Scope

### Deployment models

- An embedded library inside one process that hosts one or more Raft groups.
- A cluster of three or more nodes on separate hosts, which is the normal production shape.
- A single node, for development and for embedders that need no replication.

### Assets

| Asset | Why it matters |
|---|---|
| Committed log entries | The authoritative state of every group. |
| Epoch keys | They decrypt the write-ahead log and the log store. |
| Node TLS identity (certificate and private key) | It decides which hosts are cluster peers. |
| Membership configuration | It decides who votes and what a quorum is. |
| Snapshots, in transfer and at rest | Each one is a full copy of the state machine. |
| Correct Shamir primitives | Every unseal scheme built on them depends on `Split` and `Combine`. |

### Actors

- **Legitimate:** the embedding application, its operator, and the member nodes of the cluster.
- **Adversaries:**
  - a network attacker on the cluster network;
  - a host that holds a certificate from the same CA but is not a member;
  - a compromised member node;
  - an attacker with access to a stopped node's disk;
  - a peer that floods or sends oversized messages.

### Trust boundaries

1. **Node to node:** QUIC with TLS 1.3 and mutual authentication.
2. **Process to disk:** the write-ahead log and the log store, encrypted under the barrier.
3. **Embedder to library:** in-process. The library trusts the barrier, certificates and state machine that the embedder supplies.

### Entry points

- The QUIC listener of each Raft host.
- Snapshot receive.
- The membership-change API, which only the embedder calls.
- Replay of the write-ahead log at start.

## Threats

| ID | STRIDE | Threat | How the product mitigates it | Residual risk | What the operator must do |
|---|---|---|---|---|---|
| T1 | Spoofing | A host that is not a member joins the cluster or votes, using a certificate from the cluster's CA. | Mutual TLS: a peer must present a certificate that chains to the configured CA. **Planned:** each peer's certificate identity is bound to its replica ID and to the current membership set. | Where the CA also issues certificates to hosts that are not cluster members, a valid certificate alone is not proof of membership. | Use a dedicated CA, or a dedicated intermediate, for cluster node certificates. Issue them through go-xkms, after attestation. Keep the cluster listener on a private network. |
| T2 | Tampering | A compromised member injects or rewrites log entries. | Raft safety holds with a majority of honest members. Admission of a node to the cluster is the control: only nodes that are issued certificates join. | **By design**, Raft does not tolerate Byzantine faults, so a compromised member can corrupt the replicated state. | Admit a node only after platform attestation (go-trusted-platform). Monitor node integrity. Remove a suspect node from membership at once. |
| T3 | Information disclosure | The write-ahead log or the log store is read from a stolen disk or backup. | Both are encrypted with AES-GCM under the embedder's barrier, and epoch keys rotate. **Planned:** the barrier is bound when the host is built, and writes are refused until it is unsealed. | Data is only as safe as the barrier's unseal secret. | Always configure a barrier. Use full-disk encryption as defence in depth. Protect the unseal material (see go-qrdb). |
| T4 | Tampering | Records at rest are swapped, truncated or rolled back. | Each record is authenticated with AEAD. **Planned:** the associated data binds the group, index and term, so a moved or swapped record fails to decrypt. | A whole node restored from an older disk image falls behind. It catches up from the leader, but restoring a majority of nodes from old images can lose committed entries. | Never restore more than a minority of nodes from old images. Restore a cluster only from a consistent snapshot. |
| T5 | Information disclosure | AES-GCM nonce reuse under one epoch key. | Epoch-based key rotation. **Planned:** a documented nonce construction and a per-epoch record limit that forces rotation. | — | Leave epoch rotation enabled. |
| T6 | Information disclosure | A snapshot is exposed in transfer or at rest. | TLS in transfer. **Planned:** received snapshots are written through the barrier before install, and the temporary files from a failed transfer are removed. | — | Use full-disk encryption on nodes. |
| T7 | Denial of service | Election storms, amplification or oversized messages from a peer or an on-path host. | QUIC address validation limits amplification. **Planned:** limits on message size, snapshot chunk size and in-flight entries, enforced before authentication completes. | A peer that has authenticated can still cause elections, so availability depends on honest members. | Firewall the Raft listener so only cluster members can reach it. |
| T8 | Elevation of privilege | Membership is changed without authorisation. | The membership API is in-process and only the embedder calls it. go-qrdb authorises such changes at its single authorisation point. | An embedder that exposes membership changes without authorisation defeats this control. | Expose membership changes only through the embedder's administrative, authorised path. |
| T9 | Tampering | A FIPS deployment is downgraded to non-approved key exchange. | In FIPS mode, nodes offer only P-256 and P-384. **Planned:** a FIPS node refuses a peer that offers only non-approved groups. | A mixed cluster can negotiate outside the FIPS set. | Activate FIPS mode on every node of a FIPS deployment. |
| T10 | Tampering | A defect in the Shamir primitive, such as a zero or duplicate share index, breaks every unseal scheme built on it. | `Split` and `Combine` are pure, with no side effects. **Planned:** known-answer tests, and rejection of zero and duplicate indices. | — | None. |
| T11 | Repudiation | Membership changes and term transitions are not attributable. | **Planned:** these events are delivered to the embedder's chained audit log. | — | Keep the embedder's audit log enabled. |
| T12 | Information disclosure | Epoch keys are read from the memory of a running node. | Locked, guarded memory. **Planned:** the go-enclave memory seam. | An attacker with root on a running node can read process memory. | Disable core dumps, encrypt swap, and restrict root on cluster hosts. |

## Out of scope

- The contents of the state machine and access control to them; the embedder owns these (for example go-qrdb).
- Unseal custody and the key ceremony (go-qrdb) and hardware sealing strategies (go-xkms).
- Byzantine fault tolerance.
- Security of the host operating system and physical security of the nodes.
- The build and release process of the library.
