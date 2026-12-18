### Documentation

- The threat model now says that Raft safety holds against crashed members,
  not against a compromised voter, and what such a voter can do (#1605).
- The threat model now says that `WithoutEncryption` makes the host-wide
  route plaintext: a shard with no barrier of its own stores its log and
  snapshots in plaintext, while a shard with its own encrypting barrier still
  encrypts under it as the threat model describes. It also says that
  `Host.ExportSnapshot` always writes plaintext snapshot data (#1605).
- The threat model now says which storage paths a `NoneStrategy`
  `WithBarrier` barrier or a supplied log store leaves under which key, and
  that key rotation is an attempt bounded by the invocation limit (#1605).
- The threat model names the Shamir functions the `shamir` package exports
  (#1605).
