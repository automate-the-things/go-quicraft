### Documentation

- The threat model now says that Raft safety holds against crashed members,
  not against a compromised voter, and what such a voter can do (#1605).
- The threat model now says that under `WithoutEncryption` a shard with no
  barrier of its own gets no barrier from the host: its snapshots are
  plaintext, and so are its log records on the default write-ahead log, while
  a log store supplied through `WithLogDB` keeps them as that store does. A
  shard with its own encrypting barrier still encrypts under it as the threat
  model describes. It also says that both export paths, `Host.ExportSnapshot`
  and `SnapshotOption.ExportPath`, write plaintext snapshot data, and which
  plaintext temporaries each leaves (#1605).
- The threat model now says exactly when exhausted log-store retries fail
  shards, and that a stop and start restores them (#1605).
- The threat model now says which storage paths a `NoneStrategy`
  `WithBarrier` barrier or a supplied log store leaves under which key, and
  that key rotation is an attempt bounded by the invocation limit (#1605).
- The threat model names the Shamir functions the `shamir` package exports
  (#1605).
