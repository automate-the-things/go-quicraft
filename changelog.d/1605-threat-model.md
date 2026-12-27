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
  shards, and that a stop and start restores them only while the log store
  accepts writes: after the default write-ahead log fails an fsync, writes
  resume only when the host is closed and a new one reopens the log (#1605).
- The threat model now says which storage paths a `NoneStrategy`
  `WithBarrier` barrier or a supplied log store leaves under which key, and
  that key rotation is an attempt bounded by the invocation limit (#1605).
- The threat model names the Shamir functions the `shamir` package exports
  (#1605).
- The `MinEpoch` documentation no longer calls the epoch `Rotate` returns a
  trusted floor: it is the value to raise the protected record to after a
  rotation, and raising it does not detect or undo a replayed sealed blob at
  or above the floor (#1605).
- The threat model now says that the snapshot scratch and export leftover
  sweeps only attempt removal, and which leftovers stay when a removal fails,
  the shard does not start again, or no later export goes to that directory
  (#1605).
- The threat model now says that an `ExportPath` export of a snapshot written
  under a `NoneStrategy` barrier also makes the `.decrypt-*.tmp` scratch copy,
  that the next successful export deletes a backup directory a crash left
  holding the only complete previous export, and that a compromised leader can
  change the membership without the embedder (#1605).
