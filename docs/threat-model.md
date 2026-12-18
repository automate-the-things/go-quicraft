# go-quicraft threat model

go-quicraft is a multi-group Raft consensus library that runs over QUIC. An application embeds it to replicate a state machine across a cluster of nodes. go-qrdb is the main embedder.

This threat model describes the product design. The release notes for your version list the controls it contains.

## Security properties the product provides

- **Authenticated, encrypted replication.** Every node-to-node connection uses QUIC with TLS 1.3 and mutual certificate authentication. Log entries, votes, snapshots and membership changes never cross the network in the clear.
- **Encryption at rest under an embedder barrier.** Encryption and authentication at rest are not unconditional. When the embedder configures a barrier with an encrypting strategy, write-ahead log records and snapshot data are encrypted and authenticated under it. With no barrier, under `WithoutEncryption`, or with a `NoneStrategy` barrier, they are stored in plaintext and carry no cryptographic authentication. T3 lists the algorithms, the per-shard rules, key rotation and the configurations that store plaintext.
- **Guarded key memory.** Epoch keys are held in locked, guarded memory, not in ordinary heap memory.
- **FIPS-approved key exchange.** When FIPS mode is active, nodes offer only FIPS-approved key-exchange groups.
- **Crash-consistent replicated log.** Committed entries survive the loss of any minority of nodes, under standard Raft safety.
- **Durable term and vote that never go back.** The log store refuses a hard state whose term is lower than the stored one, or that changes a vote already cast in the same term, and the group stops rather than continue on it. Replay of the write-ahead log keeps the highest term, the last vote in that term and the commit index of the last record. Importing a snapshot makes at least the snapshot's term durable before the import returns.
- **Membership derived from the committed log.** Each group folds its membership only from committed entries, in log order with no gaps. A node whose membership has not caught up with its commit index does not campaign, and a configuration entry it cannot decode stops the group instead of being skipped.
- **Secret-sharing primitives.** Package `shamir` provides GF(256) `SplitBytes` and `CombineBytes`, the locked-memory `SplitProtected` and `CombineProtected` (with `SplitProtectedWith` and `CombineProtectedWith`, which take an allocator), `NewProtectedShare` and `NewProtectedShareWith`, `VerifyShare`, and `UnmarshalShareSet` and `UnmarshalShareSetWith` (the `With` forms take an allocator, which budgets the locked memory a share set may use). Embedders build their unseal ceremonies on these.

## Scope

### Deployment models

- An embedded library inside one process that hosts one or more Raft groups.
- A cluster of three or more nodes on separate hosts, which is the normal production shape.
- A single node, for development and for embedders that need no replication.

### Assets

| Asset | Why it matters |
|---|---|
| Committed log entries | The authoritative state of every group. |
| Epoch keys | They decrypt the write-ahead log and the snapshots stored under a barrier. |
| Node TLS identity (certificate and private key) | It decides which hosts are cluster peers. |
| Membership configuration | It decides who votes and what a quorum is. |
| Snapshots, in transfer and at rest | Each one is a full copy of the state machine. |
| Correct Shamir primitives | Every unseal scheme built on them depends on `SplitBytes`, `CombineBytes`, `SplitProtected` and `CombineProtected`. |

### Actors

- **Legitimate:** the embedding application, its operator, and the member nodes of the cluster.
- **Adversaries:**
  - a network attacker on the cluster network;
  - a host that holds a certificate from the same CA but is not a member;
  - a compromised member node;
  - an attacker with access to a stopped node's disk;
  - a peer that floods or sends oversized messages.

### Trust boundaries

1. **Node to node:** QUIC with TLS 1.3 and mutual authentication, with certificate revocation checked against the CRLs the embedder loads.
2. **Process to disk:** the write-ahead log and snapshots, encrypted and authenticated under the barrier that covers each shard when one with an encrypting strategy is configured. With no barrier, under `WithoutEncryption`, or with `NoneStrategy`, they cross this boundary in plaintext and unauthenticated, and the boundary rests on file-system permissions alone (see T3 and T4).
3. **Embedder to library:** in-process. The library trusts the barrier, certificates and state machine that the embedder supplies.

### Entry points

- The QUIC listener of each Raft host.
- Snapshot receive.
- Snapshot import by the embedder (`Host.ImportSnapshot`).
- The membership-change API, which only the embedder calls.
- Replay of the write-ahead log at start, which restores the hard state by the rule above.

## Threats

| ID | STRIDE | Threat | How the product mitigates it | Residual risk | What the operator must do |
|---|---|---|---|---|---|
| T1 | Spoofing | A host that is not a member joins the cluster or votes, using a certificate from the cluster's CA. | Mutual TLS, and each member is authorised by the SHA-256 of its certificate's public key. When revocation checking is enforced, a peer is refused if its certificate is revoked or if no loaded CRL was signed by its issuer, and live sessions are re-checked and closed. A CRL is matched to its CA by issuer name and signature, and a CRL whose form the checker does not support is refused at load. | — | Load a current CRL for every issuer the cluster trusts before you enforce revocation checking. Use a dedicated CA, or a dedicated intermediate, for cluster node certificates. Issue them through go-xkms, after attestation. Keep the cluster listener on a private network. |
| T2 | Tampering | A compromised member injects or rewrites log entries. | Raft safety holds against members that crash or stop, not against a compromised voter. A compromised voter can vote for any candidate, start elections, and, once it is leader, propose any entry and overwrite uncommitted entries on its followers; entries it proposes as leader commit when a quorum accepts them. Agreement and commitment hold only while the leader follows the protocol: a compromised leader can send different entries to different followers and report as committed an entry no quorum stored, even when a majority of the members are honest. A certificate is not proof of membership: a node joins only when the embedder adds it to the membership with its identity. Membership is folded only from committed entries, so an uncommitted configuration entry never changes who votes. | **By design**, Raft does not tolerate Byzantine faults, so a compromised voter can corrupt the replicated state and read every entry it receives. | Admit a node only after platform attestation (go-trusted-platform). Monitor node integrity. Remove a suspect node from membership at once. |
| T3 | Information disclosure | The write-ahead log or the log store is read from a stolen disk or backup. | Only a barrier the embedder configures encrypts data. `WithBarrier` encrypts every write-ahead log record and every shard's snapshot data. `WithShardBarriers` encrypts a shard's snapshot data under that shard's own barrier, but not its log records by itself. The default write-ahead log has one key: when `WithBarrier` and `WithShardBarriers` are combined over it, every shard's log records are encrypted under the host-wide `WithBarrier` barrier, not the shard's, and the host logs a warning at start; the per-shard keys then protect snapshots only. A shard's log records are under its own barrier only when the embedder supplies, through `WithLogDB`, a multiplexing log store that keeps a separate log per barrier. `NewHost` refuses per-shard barriers over a log store that would keep their log in plaintext only when no `WithBarrier` barrier is configured. That refusal does not ask whether the `WithBarrier` barrier encrypts, but the shard start does: the default write-ahead log under a `WithBarrier` barrier built on `NoneStrategy` reports itself host-routed, so `NewHost` accepts it as the host-wide route written through that barrier, and `StartShard` then refuses every shard that has a barrier of its own with `ErrShardBarrierLogDBMismatch`, because that log keeps no record under the shard's barrier. Only shards with no barrier of their own start, and their log records and snapshots are plaintext. A log store supplied through `WithLogDB` that reports itself barrier-encrypted is taken at its word: its records are under whatever barrier the embedder built it with, which need not be the `WithBarrier` barrier. Who holds which key: the `WithBarrier` barrier's key covers the default write-ahead log and the snapshots of shards with no barrier of their own, each per-shard barrier's key covers its shard's snapshots, and a supplied log store's records are under the key of the barrier the embedder built it with. A software barrier uses AES-GCM with a 128, 192 or 256-bit key, or ChaCha20-Poly1305 or XChaCha20-Poly1305 when FIPS 140 mode is off and the build is not a FIPS build. Those algorithms apply to software barriers only: a barrier whose strategy supplies its own encryptor (delegated mode) leaves the algorithm, keys, nonces and rotation to that encryptor, and `Barrier.Rotate` and `PurgeEpochsBefore` refuse it with `ErrHardwareMode`, so the host never rotates it. A barrier built on `NoneStrategy` encrypts nothing. Under `WithoutEncryption`, a shard with no barrier of its own is stored in plaintext. The host attempts to rotate only a software `WithBarrier` barrier: when the AEAD invocation budget nears its limit, and on a schedule when `KeyRotationInterval` is set. An attempt fails without a state persister and can fail with one; when no rotation succeeds, once the epoch key's AEAD invocation budget is spent every encrypting write fails with `ErrInvocationLimitExceeded` until a rotation succeeds. `Barrier.Rotate` refuses a software barrier that has no state persister with `ErrNoStatePersister` whoever calls it, so neither the host nor the embedder can rotate such a barrier. `Host.ExportSnapshot` always writes plaintext snapshot data. | With an encrypting barrier, data is only as safe as the barrier's unseal secret. A delegated barrier is only as strong as its encryptor's algorithm and key management. A software barrier with no state persister cannot be rotated, by the host or by the embedder, and stops accepting writes for good at its invocation limit. With no barrier, or with `NoneStrategy`, anyone who can read the data directories reads every entry and snapshot. With a `WithBarrier` barrier on `NoneStrategy` over the default write-ahead log, a shard with an encrypting barrier of its own does not start, and every shard that does start is readable. With the default write-ahead log, all shards' log records share the `WithBarrier` key even when each shard has its own barrier for snapshots. An exported snapshot is readable by anyone who can read the file. | In production, cover every shard with a barrier that has an encrypting strategy, never `NoneStrategy`. Give every software barrier, the `WithBarrier` barrier and each per-shard barrier, a state persister: rotation, automatic or manual, fails without one. Set `KeyRotationInterval` on the `WithBarrier` barrier. Rotate per-shard barriers yourself, through their persisters, before their invocation budget is spent. For a delegated barrier, choose an encryptor whose algorithm meets your requirements and rely on its own key rotation. Know which barrier a supplied log store encrypts under, and who holds its key. When shards must not share a log key, supply through `WithLogDB` a multiplexing log store that keeps a separate log per barrier: the default write-ahead log encrypts every shard's log under the `WithBarrier` key. Protect exported snapshots. Use full-disk encryption as defence in depth. Protect the unseal material (see go-qrdb). |
| T4 | Tampering | Records at rest are swapped, truncated or rolled back. | Under an encrypting barrier, each record is authenticated with AEAD. With no barrier, under `WithoutEncryption`, or with `NoneStrategy`, records carry only checksums, which catch accidental corruption but not a deliberate change. The log store refuses a hard state whose term goes back, or that changes a vote already cast in that term, and the group stops. A snapshot import makes the snapshot's term durable before it returns. | A whole older disk image replays to an older state that is consistent in itself, which these checks cannot tell from the current one. Without an encrypting barrier, anyone who can write the data directories can rewrite records undetected. | Cover every shard with an encrypting barrier when records must be authenticated at rest. Never restart a node from an older disk image. Remove it from membership and add it as a new replica. |
| T5 | Information disclosure | AEAD nonce reuse under one epoch key. | A software barrier counts AEAD invocations per epoch key and refuses to encrypt once the count reaches its limit. When counting is enabled, the host checks the `WithBarrier` barrier every 30 seconds and attempts a rotation once the count passes the rotation threshold (95% of the limit by default). The attempt fails without a state persister and can fail with one. A delegated encryptor manages its own nonces and keys, and the barrier refuses to rotate it. | The limit, not the rotation, is the hard bound: if the budget runs out before a rotation succeeds, encryption is refused and writes fail with `ErrInvocationLimitExceeded` until one does. The host does not rotate per-shard barriers or delegated barriers. | Configure a state persister for every software barrier, the `WithBarrier` barrier and each per-shard barrier, since no barrier rotates without one. Keep invocation counting enabled and alert on failed rotations. Rotate per-shard barriers before their budget is spent. |
| T6 | Information disclosure | A snapshot is exposed in transfer or at rest. | TLS in transfer. At rest, snapshot data is encrypted under the shard's barrier as T3 describes. | `Host.ExportSnapshot` writes plaintext. | Configure barriers as T3 describes. Protect exported snapshots. Use full-disk encryption on nodes. |
| T7 | Denial of service | Election storms, amplification or oversized messages from a peer or an on-path host. | QUIC address validation limits amplification. | A peer that has authenticated can still cause elections, so availability depends on honest members. | Firewall the Raft listener so only cluster members can reach it. |
| T8 | Elevation of privilege | Membership is changed without authorisation. | The membership API is in-process and only the embedder calls it. go-qrdb authorises such changes at its single authorisation point. | An embedder that exposes membership changes without authorisation defeats this control. | Expose membership changes only through the embedder's administrative, authorised path. |
| T9 | Tampering | A FIPS deployment is downgraded to non-approved key exchange. | In FIPS mode, nodes offer only FIPS-approved key-exchange groups. | — | Activate FIPS mode on every node of a FIPS deployment. |
| T10 | Tampering | A defect in the Shamir primitive, such as a zero or duplicate share index, breaks every unseal scheme built on it. | `SplitBytes` and `CombineBytes` keep no state between calls. `CombineBytes` refuses a zero or duplicate share index. | — | None. |
| T11 | Information disclosure | Epoch keys are read from the memory of a running node. | Locked, guarded memory. | An attacker with root on a running node can read process memory. | Disable core dumps, encrypt swap, and restrict root on cluster hosts. |

## Out of scope

- The contents of the state machine and access control to them; the embedder owns these (for example go-qrdb).
- Unseal custody and the key ceremony (go-qrdb) and hardware sealing strategies (go-xkms).
- Byzantine fault tolerance.
- Security of the host operating system and physical security of the nodes.
- The build and release process of the library.
